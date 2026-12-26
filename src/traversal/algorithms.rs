use std::{
    mem::size_of,
    sync::{
        Arc, Barrier,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use anyhow::{Context, Result, ensure};
use datafusion::{
    arrow::{
        array::{
            ArrayRef, AsArray, Float64Array, RecordBatch, StructArray, UInt32Array,
            types::Int64Type,
        },
        buffer::ScalarBuffer,
        compute::take,
        datatypes::{DataType, Field, Schema, SchemaRef},
    },
    execution::memory_pool::MemoryReservation,
};
use serde::Serialize;

use crate::{Engine, QueryOptions, QueryResult, engine::QueryScope};

use super::{Direction, Mode, Topology, TraversalExec, TraversalStrategy, row_converter};

#[derive(Clone, Copy, Debug)]
pub enum GraphAlgorithm {
    /// Directed, unweighted PageRank, with parallel relationships counted individually.
    PageRank {
        damping: f64,
        tolerance: f64,
        max_iterations: usize,
    },
    /// Ignore relationship direction and label each component with its lowest business key.
    WeaklyConnectedComponents,
}

#[derive(Clone, Debug, Serialize)]
pub struct GraphAlgorithmMetrics {
    pub name: &'static str,
    pub vertices: usize,
    pub edges: usize,
    pub iterations: Option<usize>,
    pub converged: Option<bool>,
    pub components: Option<usize>,
    pub execution: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace_bytes: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub projection_ready_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kernel_ms: Option<u64>,
}

#[derive(Serialize)]
pub struct AlgorithmCapability {
    pub name: &'static str,
    pub distributed_csr: bool,
    pub working_memory: &'static str,
    pub cooperative_cancellation: bool,
}

pub const ALGORITHM_CAPABILITIES: &[AlgorithmCapability] = &[
    capability("pagerank", true, "vertex rank vectors"),
    capability("weak_components", true, "vertex component vectors"),
    capability(
        "label_propagation",
        false,
        "adjacency and vertex label vectors",
    ),
    capability(
        "louvain",
        false,
        "projected topology plus vertex and link workspace",
    ),
    capability(
        "leiden",
        false,
        "projected topology plus vertex and link workspace",
    ),
    capability(
        "node2vec",
        false,
        "projected adjacency and two Float32 embedding matrices",
    ),
];

const fn capability(
    name: &'static str,
    distributed_csr: bool,
    working_memory: &'static str,
) -> AlgorithmCapability {
    AlgorithmCapability {
        name,
        distributed_csr,
        working_memory,
        cooperative_cancellation: true,
    }
}

impl Engine {
    /// Run an algorithm over one edge type on a single node type, including isolated vertices.
    pub async fn analyze_graph(
        &self,
        edge: &str,
        algorithm: GraphAlgorithm,
        options: QueryOptions,
        strategy: TraversalStrategy,
    ) -> Result<QueryResult> {
        algorithm.validate()?;
        ensure!(
            strategy != TraversalStrategy::Batch,
            "whole-graph algorithms require a scan or a published CSR"
        );
        let mapping = self
            .catalog
            .edges
            .get(edge)
            .with_context(|| format!("unknown edge type {edge}"))?;
        ensure!(
            mapping.from.node == mapping.to.node,
            "whole-graph algorithms require one endpoint node type"
        );
        let scope = self.scope(options).await?;
        scope
            .run(async {
                let context = scope.session();
                let (input, prepared) = self
                    .graph_input(edge, Direction::Outgoing, strategy, &scope, &context, true)
                    .await?;
                let plan = TraversalExec::new(
                    input,
                    Mode::Algorithm {
                        edge: edge.into(),
                        algorithm,
                        metrics: Arc::clone(&scope.algorithm),
                        scope: Arc::clone(&scope),
                    },
                    Arc::clone(&scope.visits_by_depth),
                );
                scope.execute(
                    &self.catalog.graph,
                    &context,
                    Arc::new(plan),
                    prepared,
                    None,
                )
            })
            .await
    }
}

impl GraphAlgorithm {
    pub(crate) fn validate(self) -> Result<()> {
        if let Self::PageRank {
            damping,
            tolerance,
            max_iterations,
        } = self
        {
            ensure!(
                damping.is_finite() && damping > 0.0 && damping < 1.0,
                "PageRank damping must be between 0 and 1"
            );
            ensure!(
                tolerance.is_finite() && tolerance > 0.0,
                "PageRank tolerance must be positive and finite"
            );
            ensure!(
                max_iterations > 0,
                "PageRank max_iterations must be positive"
            );
        }
        Ok(())
    }

    pub(super) fn field(self, keys: &Schema) -> Field {
        match self {
            Self::PageRank { .. } => Field::new("__graphlake_rank", DataType::Float64, false),
            Self::WeaklyConnectedComponents => Field::new(
                "__graphlake_component",
                DataType::Struct(keys.fields().clone()),
                false,
            ),
        }
    }

    pub(super) async fn run(
        self,
        graph: Arc<Topology>,
        scope: Arc<QueryScope>,
        budget: &MemoryReservation,
    ) -> Result<(Scores, GraphAlgorithmMetrics)> {
        let mut metrics = GraphAlgorithmMetrics {
            name: match self {
                Self::PageRank { .. } => "pagerank",
                Self::WeaklyConnectedComponents => "weak_components",
            },
            vertices: graph.keys.num_rows(),
            edges: graph.neighbors.len(),
            iterations: None,
            converged: None,
            components: None,
            execution: "local_topology",
            workspace_bytes: None,
            projection_ready_ms: None,
            kernel_ms: None,
        };
        let stop = crate::CancellationToken::new();
        let _stop_on_drop = stop.clone().drop_guard();
        let worker_budget = budget.new_empty();
        let scores = match self {
            Self::PageRank {
                damping,
                tolerance,
                max_iterations,
            } => {
                // Base buffers: inv_deg (8n) + ranks (8n) + next/contrib (8n) + dangling_nodes (<= 4n).
                budget.try_grow(
                    metrics
                        .vertices
                        .saturating_mul(3 * size_of::<f64>() + size_of::<u32>()),
                )?;
                let worker_scope = Arc::clone(&scope);
                let (ranks, iterations, converged) =
                    tokio::task::spawn_blocking(move || -> Result<_> {
                        let check = || -> Result<()> {
                            ensure!(!stop.is_cancelled(), "query cancelled");
                            worker_scope.check()
                        };
                        pagerank(
                            &graph,
                            damping,
                            tolerance,
                            max_iterations,
                            &check,
                            &worker_budget,
                        )
                    })
                    .await??;
                metrics.iterations = Some(iterations);
                metrics.converged = Some(converged);
                Scores::PageRank(ScalarBuffer::from(ranks))
            }
            Self::WeaklyConnectedComponents => {
                budget.try_grow(metrics.vertices.saturating_mul(3 * size_of::<u32>()))?;
                let worker_scope = Arc::clone(&scope);
                let (components, count) = tokio::task::spawn_blocking(move || -> Result<_> {
                    let check = || -> Result<()> {
                        ensure!(!stop.is_cancelled(), "query cancelled");
                        worker_scope.check()
                    };
                    weak_components(&graph, &check, &worker_budget)
                })
                .await??;
                metrics.components = Some(count);
                Scores::Components(components)
            }
        };
        Ok((scores, metrics))
    }
}

pub(super) enum Scores {
    PageRank(ScalarBuffer<f64>),
    Components(Vec<u32>),
}

impl Scores {
    pub(super) fn batch(
        &self,
        graph: &Topology,
        schema: SchemaRef,
        offset: usize,
        len: usize,
    ) -> datafusion::common::Result<RecordBatch> {
        let keys = graph.keys.slice(offset, len);
        let output: ArrayRef = match self {
            Self::PageRank(ranks) => Arc::new(Float64Array::new(ranks.slice(offset, len), None)),
            Self::Components(labels) => {
                let ids =
                    UInt32Array::from_iter_values(labels[offset..offset + len].iter().copied());
                let values = graph
                    .keys
                    .columns()
                    .iter()
                    .map(|column| take(column, &ids, None))
                    .collect::<Result<Vec<_>, _>>()?;
                let representatives = RecordBatch::try_new(graph.keys.schema(), values)?;
                Arc::new(StructArray::from(representatives))
            }
        };
        let mut columns = keys.columns().to_vec();
        columns.push(output);
        Ok(RecordBatch::try_new(schema, columns)?)
    }
}

fn pagerank(
    graph: &Topology,
    damping: f64,
    tolerance: f64,
    max_iterations: usize,
    check: &(impl Fn() -> Result<()> + Sync),
    scratch_budget: &MemoryReservation,
) -> Result<(Vec<f64>, usize, bool)> {
    let n = graph.keys.num_rows();
    if n == 0 {
        return Ok((Vec::new(), 0, true));
    }
    check()?;
    let mut inv_deg = vec![0.0_f64; n];
    let mut dangling_nodes = Vec::new();
    for (v, range) in graph.offsets.windows(2).enumerate() {
        if v.is_multiple_of(65536) {
            check()?;
        }
        let deg = range[1] - range[0];
        if deg > 0 {
            inv_deg[v] = damping / deg as f64;
        } else {
            dangling_nodes.push(v as u32);
        }
    }
    let m = graph.neighbors.len();
    let threads = std::thread::available_parallelism()
        .map(|p| p.get())
        .unwrap_or(1)
        .min(8);
    // Pull-based persistent-thread PageRank uses O(n + m) reverse CSR (independent of thread count),
    // eliminating per-iteration thread spawns and O(threads * n) scratch buffers.
    let rev_bytes = n
        .saturating_add(1)
        .saturating_mul(size_of::<usize>())
        .saturating_add(m.saturating_mul(size_of::<u32>()));
    if threads > 1
        && m >= 200_000
        && max_iterations >= 4
        && n <= u32::MAX as usize
        && scratch_budget.try_grow(rev_bytes).is_ok()
    {
        return pagerank_pull_parallel(
            graph,
            &inv_deg,
            damping,
            tolerance,
            max_iterations,
            threads,
            check,
        );
    }

    pagerank_push_serial(
        graph,
        &inv_deg,
        &dangling_nodes,
        damping,
        tolerance,
        max_iterations,
        check,
    )
}

fn pagerank_push_serial(
    graph: &Topology,
    inv_deg: &[f64],
    dangling_nodes: &[u32],
    damping: f64,
    tolerance: f64,
    max_iterations: usize,
    check: &impl Fn() -> Result<()>,
) -> Result<(Vec<f64>, usize, bool)> {
    let n = graph.keys.num_rows();
    let mut ranks = vec![1.0 / n as f64; n];
    let mut next = vec![0.0; n];
    for iteration in 1..=max_iterations {
        check()?;
        let dangling: f64 = dangling_nodes.iter().map(|&v| ranks[v as usize]).sum();
        let base = (1.0 - damping + damping * dangling) / n as f64;
        next.fill(base);
        for (vertex, range) in graph.offsets.windows(2).enumerate() {
            if vertex.is_multiple_of(65536) {
                check()?;
            }
            let scale = inv_deg[vertex];
            if scale > 0.0 {
                let share = ranks[vertex] * scale;
                for nb in &graph.neighbors[range[0]..range[1]] {
                    next[nb.vertex] += share;
                }
            }
        }
        let delta: f64 = ranks.iter().zip(&next).map(|(a, b)| (a - b).abs()).sum();
        std::mem::swap(&mut ranks, &mut next);
        if delta <= tolerance {
            return Ok((ranks, iteration, true));
        }
    }
    Ok((ranks, max_iterations, false))
}

fn pagerank_pull_parallel(
    graph: &Topology,
    inv_deg: &[f64],
    damping: f64,
    tolerance: f64,
    max_iterations: usize,
    threads: usize,
    check: &(impl Fn() -> Result<()> + Sync),
) -> Result<(Vec<f64>, usize, bool)> {
    let n = graph.keys.num_rows();
    let m = graph.neighbors.len();
    let mut in_offsets = vec![0usize; n + 1];
    for (idx, nb) in graph.neighbors.iter().enumerate() {
        if idx.is_multiple_of(65536) {
            check()?;
        }
        in_offsets[nb.vertex + 1] += 1;
    }
    for i in 1..=n {
        in_offsets[i] += in_offsets[i - 1];
    }
    let mut in_sources = vec![0u32; m];
    let mut cursor = in_offsets[..n].to_vec();
    for (src, range) in graph.offsets.windows(2).enumerate() {
        if src.is_multiple_of(65536) {
            check()?;
        }
        let src_u32 = src as u32;
        for nb in &graph.neighbors[range[0]..range[1]] {
            let pos = cursor[nb.vertex];
            cursor[nb.vertex] = pos + 1;
            in_sources[pos] = src_u32;
        }
    }
    drop(cursor);

    let mut ranks = vec![1.0 / n as f64; n];
    let contrib: Vec<AtomicU64> = (0..n).map(|_| AtomicU64::new(0)).collect();
    let chunk = n.div_ceil(threads);
    let active_threads = n.div_ceil(chunk);
    let barrier = Barrier::new(active_threads);
    let thread_dangling: Vec<AtomicU64> = (0..active_threads).map(|_| AtomicU64::new(0)).collect();
    let thread_delta: Vec<AtomicU64> = (0..active_threads).map(|_| AtomicU64::new(0)).collect();
    let cancelled = AtomicBool::new(false);
    let finished_iters = AtomicU64::new(max_iterations as u64);
    let converged_flag = AtomicBool::new(false);

    let in_offsets_ref = &in_offsets;
    let in_sources_ref = &in_sources;
    let contrib_ref = &contrib;
    let barrier_ref = &barrier;
    let dangling_ref = &thread_dangling;
    let delta_ref = &thread_delta;
    let cancelled_ref = &cancelled;
    let finished_ref = &finished_iters;
    let converged_ref = &converged_flag;

    let mut first_error: Option<anyhow::Error> = None;
    let mut errors = Vec::with_capacity(active_threads);
    std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(active_threads);
        for (t, (my_ranks, my_inv)) in ranks
            .chunks_mut(chunk)
            .zip(inv_deg.chunks(chunk))
            .enumerate()
        {
            let lo = t * chunk;
            handles.push(s.spawn(move || -> Result<()> {
                let mut err: Option<anyhow::Error> = None;
                for iteration in 1..=max_iterations {
                    if let Err(e) = check() {
                        cancelled_ref.store(true, Ordering::Release);
                        err = Some(e);
                    } else {
                        let mut local_dangling = 0.0_f64;
                        for (i, (&r, &inv)) in my_ranks.iter().zip(my_inv.iter()).enumerate() {
                            if inv > 0.0 {
                                contrib_ref[lo + i].store((r * inv).to_bits(), Ordering::Relaxed);
                            } else {
                                local_dangling += r;
                            }
                        }
                        dangling_ref[t].store(local_dangling.to_bits(), Ordering::Relaxed);
                    }
                    barrier_ref.wait();
                    if cancelled_ref.load(Ordering::Acquire) {
                        return match err {
                            Some(e) => Err(e),
                            None => check(),
                        };
                    }
                    let mut total_dangling = 0.0_f64;
                    for slot in dangling_ref {
                        total_dangling += f64::from_bits(slot.load(Ordering::Relaxed));
                    }
                    let base = (1.0 - damping + damping * total_dangling) / n as f64;
                    let mut local_delta = 0.0_f64;
                    for (i, slot) in my_ranks.iter_mut().enumerate() {
                        if i.is_multiple_of(16384) {
                            if cancelled_ref.load(Ordering::Relaxed) {
                                break;
                            }
                            if let Err(e) = check() {
                                cancelled_ref.store(true, Ordering::Release);
                                err = Some(e);
                                break;
                            }
                        }
                        let v = lo + i;
                        let mut sum = base;
                        for &src in &in_sources_ref[in_offsets_ref[v]..in_offsets_ref[v + 1]] {
                            sum +=
                                f64::from_bits(contrib_ref[src as usize].load(Ordering::Relaxed));
                        }
                        local_delta += (*slot - sum).abs();
                        *slot = sum;
                    }
                    delta_ref[t].store(local_delta.to_bits(), Ordering::Relaxed);
                    barrier_ref.wait();
                    if cancelled_ref.load(Ordering::Acquire) {
                        return match err {
                            Some(e) => Err(e),
                            None => check(),
                        };
                    }
                    let mut delta = 0.0_f64;
                    for slot in delta_ref {
                        delta += f64::from_bits(slot.load(Ordering::Relaxed));
                    }
                    if delta <= tolerance {
                        if t == 0 {
                            finished_ref.store(iteration as u64, Ordering::Relaxed);
                            converged_ref.store(true, Ordering::Relaxed);
                        }
                        break;
                    }
                }
                Ok(())
            }));
        }
        for h in handles {
            errors.push(h.join().expect("PageRank worker panic"));
        }
    });
    for res in errors {
        if let Err(e) = res
            && first_error.is_none()
        {
            first_error = Some(e);
        }
    }
    if let Some(e) = first_error {
        return Err(e);
    }
    check()?;
    Ok((
        ranks,
        finished_iters.load(Ordering::Relaxed) as usize,
        converged_flag.load(Ordering::Relaxed),
    ))
}

fn weak_components(
    graph: &Topology,
    check: &impl Fn() -> Result<()>,
    scratch_budget: &MemoryReservation,
) -> Result<(Vec<u32>, usize)> {
    check()?;
    let n = graph.keys.num_rows();
    let mut parents: Vec<u32> = (0..n as u32).collect();
    let mut sizes = vec![1_u32; n];
    let mut work = 0usize;
    for (from, range) in graph.offsets.windows(2).enumerate() {
        for neighbor in &graph.neighbors[range[0]..range[1]] {
            work += 1;
            if work.is_multiple_of(65536) {
                check()?;
            }
            let mut a = root_u32(&mut parents, from as u32);
            let mut b = root_u32(&mut parents, neighbor.vertex as u32);
            if a != b {
                if sizes[a as usize] < sizes[b as usize] {
                    std::mem::swap(&mut a, &mut b);
                }
                parents[b as usize] = a;
                sizes[a as usize] += sizes[b as usize];
            }
        }
    }

    let mut best = vec![u32::MAX; n];
    let mut count = 0usize;
    let schema = graph.keys.schema();
    if schema.fields().len() == 1 && *schema.field(0).data_type() == DataType::Int64 {
        let vals = graph.keys.column(0).as_primitive::<Int64Type>().values();
        for vertex in 0..n {
            if vertex.is_multiple_of(65536) {
                check()?;
            }
            let component = root_u32(&mut parents, vertex as u32) as usize;
            let current = &mut best[component];
            if *current == u32::MAX {
                count += 1;
                *current = vertex as u32;
            } else if vals[vertex] < vals[*current as usize] {
                *current = vertex as u32;
            }
        }
    } else {
        let converter = row_converter(&schema)?;
        let rows = converter.convert_columns(graph.keys.columns())?;
        scratch_budget.try_grow(rows.size())?;
        for vertex in 0..n {
            if vertex.is_multiple_of(65536) {
                check()?;
            }
            let component = root_u32(&mut parents, vertex as u32) as usize;
            let current = &mut best[component];
            if *current == u32::MAX {
                count += 1;
                *current = vertex as u32;
            } else if rows.row(vertex).data() < rows.row(*current as usize).data() {
                *current = vertex as u32;
            }
        }
    }
    for (vertex, label) in sizes.iter_mut().enumerate() {
        if vertex.is_multiple_of(65536) {
            check()?;
        }
        let component = root_u32(&mut parents, vertex as u32) as usize;
        *label = best[component];
    }
    Ok((sizes, count))
}

#[inline(always)]
fn root_u32(parents: &mut [u32], mut vertex: u32) -> u32 {
    while parents[vertex as usize] != vertex {
        let gp = parents[parents[vertex as usize] as usize];
        parents[vertex as usize] = gp;
        vertex = gp;
    }
    vertex
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::traversal::topology::Neighbor;
    use datafusion::{
        arrow::array::Int64Array,
        execution::memory_pool::{FairSpillPool, MemoryConsumer, MemoryPool},
    };

    fn ring_topology(n: usize) -> Topology {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let keys = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(0..n as i64))],
        )
        .unwrap();
        let identities = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from_iter_values(0..n as i64))],
        )
        .unwrap();
        let mut offsets = Vec::with_capacity(n + 1);
        let mut neighbors = Vec::with_capacity(n);
        offsets.push(0);
        for v in 0..n {
            // Mix ring edges and a chord + dangling sink on last vertex.
            if v + 1 < n {
                neighbors.push(Neighbor {
                    vertex: (v + 1) % n,
                    edge: v,
                });
                if v % 3 == 0 {
                    neighbors.push(Neighbor {
                        vertex: (v + 5) % n,
                        edge: n + v,
                    });
                }
            }
            offsets.push(neighbors.len());
        }
        Topology::from_parts(keys, identities, offsets, neighbors, None)
    }

    #[test]
    fn pagerank_pull_parallel_matches_serial_push() -> Result<()> {
        let graph = ring_topology(200);
        let mut inv_deg = vec![0.0_f64; 200];
        let mut dangling = Vec::new();
        for (v, range) in graph.offsets.windows(2).enumerate() {
            let deg = range[1] - range[0];
            if deg > 0 {
                inv_deg[v] = 0.85 / deg as f64;
            } else {
                dangling.push(v as u32);
            }
        }
        let ok = || Ok(());
        let (serial, it_s, conv_s) =
            pagerank_push_serial(&graph, &inv_deg, &dangling, 0.85, 1e-10, 50, &ok)?;
        let (parallel, it_p, conv_p) =
            pagerank_pull_parallel(&graph, &inv_deg, 0.85, 1e-10, 50, 4, &ok)?;
        assert_eq!(conv_s, conv_p);
        assert_eq!(it_s, it_p);
        for (a, b) in serial.iter().zip(&parallel) {
            assert!((a - b).abs() < 1e-12, "mismatch {a} vs {b}");
        }
        Ok(())
    }

    #[test]
    fn pagerank_and_wcc_respect_cooperative_cancellation() {
        let graph = ring_topology(128);
        let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(16 * 1024 * 1024));
        let budget = MemoryConsumer::new("test").register(&pool);
        let cancel = || anyhow::bail!("cancelled");
        assert!(pagerank(&graph, 0.85, 1e-12, 100, &cancel, &budget).is_err());
        assert!(weak_components(&graph, &cancel, &budget).is_err());
    }
}
