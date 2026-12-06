use std::{mem::size_of, sync::Arc};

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

use crate::{Engine, QueryOptions, QueryResult};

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
        graph: &Topology,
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
        let scores = match self {
            Self::PageRank {
                damping,
                tolerance,
                max_iterations,
            } => {
                budget.try_grow(metrics.vertices.saturating_mul(2 * size_of::<f64>()))?;
                let (ranks, iterations, converged) =
                    crate::blocking(|| pagerank(graph, damping, tolerance, max_iterations));
                metrics.iterations = Some(iterations);
                metrics.converged = Some(converged);
                Scores::PageRank(ScalarBuffer::from(ranks))
            }
            Self::WeaklyConnectedComponents => {
                budget.try_grow(metrics.vertices.saturating_mul(3 * size_of::<u32>()))?;
                let (components, count) = crate::blocking(|| weak_components(graph))?;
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
) -> (Vec<f64>, usize, bool) {
    let n = graph.keys.num_rows();
    if n == 0 {
        return (Vec::new(), 0, true);
    }
    let mut inv_deg = vec![0.0_f64; n];
    let mut dangling_nodes = Vec::new();
    for (v, range) in graph.offsets.windows(2).enumerate() {
        let deg = range[1] - range[0];
        if deg > 0 {
            inv_deg[v] = damping / deg as f64;
        } else {
            dangling_nodes.push(v as u32);
        }
    }
    let mut ranks = vec![1.0 / n as f64; n];
    let mut next = vec![0.0; n];

    let threads = std::thread::available_parallelism()
        .map(|p| p.get())
        .unwrap_or(1)
        .min(8);
    // Use parallel deterministic push when graph is large enough to amortize threads
    // and scratch buffers fit comfortably in L3 cache.
    let use_parallel = threads > 1 && graph.neighbors.len() >= 100_000 && n <= 250_000;
    let mut locals: Vec<Vec<f64>> = if use_parallel {
        (0..threads).map(|_| vec![0.0; n]).collect()
    } else {
        Vec::new()
    };

    for iteration in 1..=max_iterations {
        let dangling: f64 = dangling_nodes.iter().map(|&v| ranks[v as usize]).sum();
        let base = (1.0 - damping + damping * dangling) / n as f64;

        if use_parallel {
            let chunk = n.div_ceil(threads);
            let offsets = &graph.offsets;
            let neighbors = &graph.neighbors;
            let ranks_ref = &ranks;
            let inv_deg_ref = &inv_deg;
            std::thread::scope(|s| {
                for (t, local) in locals.iter_mut().enumerate() {
                    let lo = t * chunk;
                    let hi = (lo + chunk).min(n);
                    s.spawn(move || {
                        local.fill(0.0);
                        for v in lo..hi {
                            let scale = inv_deg_ref[v];
                            if scale > 0.0 {
                                let share = ranks_ref[v] * scale;
                                for nb in &neighbors[offsets[v]..offsets[v + 1]] {
                                    local[nb.vertex] += share;
                                }
                            }
                        }
                    });
                }
            });
            let mut delta = 0.0_f64;
            for v in 0..n {
                let mut sum = base;
                for local in &locals {
                    sum += local[v];
                }
                delta += (ranks[v] - sum).abs();
                next[v] = sum;
            }
            std::mem::swap(&mut ranks, &mut next);
            if delta <= tolerance {
                return (ranks, iteration, true);
            }
        } else {
            next.fill(base);
            for (vertex, range) in graph.offsets.windows(2).enumerate() {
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
                return (ranks, iteration, true);
            }
        }
    }
    (ranks, max_iterations, false)
}

fn weak_components(graph: &Topology) -> Result<(Vec<u32>, usize)> {
    let n = graph.keys.num_rows();
    let mut parents: Vec<u32> = (0..n as u32).collect();
    let mut sizes = vec![1_u32; n];
    for (from, range) in graph.offsets.windows(2).enumerate() {
        for neighbor in &graph.neighbors[range[0]..range[1]] {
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
        for vertex in 0..n {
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
