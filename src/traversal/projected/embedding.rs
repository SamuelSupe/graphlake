use std::sync::LazyLock;

use anyhow::{Result, ensure};
use datafusion::execution::memory_pool::MemoryReservation;
use rand::{Rng, SeedableRng, rngs::SmallRng};
use rustc_hash::FxHashMap;

use super::{Node2VecOptions, graph::Graph};
use crate::engine::QueryScope;

const MAX_WALK_LENGTH: usize = 256;
const MAX_WALKS_PER_NODE: usize = 64;
const MAX_WINDOW: usize = 32;
const MAX_EPOCHS: usize = 50;
const MAX_NEGATIVE_SAMPLES: usize = 64;
const MIN_BIAS: f64 = 1e-6;
const MAX_BIAS: f64 = 1e6;
const MAX_REJECTIONS: usize = 64;

const SIGMOID_SIZE: usize = 1024;
const MAX_EXP: f32 = 8.0;
const SIGMOID_SCALE: f32 = SIGMOID_SIZE as f32 / (2.0 * MAX_EXP);

static SIGMOID_LUT: LazyLock<[f32; SIGMOID_SIZE]> = LazyLock::new(|| {
    let mut table = [0.0_f32; SIGMOID_SIZE];
    for (i, slot) in table.iter_mut().enumerate() {
        let x = (i as f32 / SIGMOID_SIZE as f32) * (2.0 * MAX_EXP) - MAX_EXP;
        *slot = 1.0 / (1.0 + (-x).exp());
    }
    table
});

#[inline(always)]
fn fast_sigmoid(x: f32, lut: &[f32; SIGMOID_SIZE]) -> f32 {
    if x <= -MAX_EXP {
        0.0
    } else if x >= MAX_EXP {
        1.0
    } else {
        let idx = ((x + MAX_EXP) * SIGMOID_SCALE) as usize;
        lut[idx.min(SIGMOID_SIZE - 1)]
    }
}

#[inline(always)]
fn mix_seed(seed: u64, a: u64, b: u64) -> u64 {
    let mut z = seed
        .wrapping_add(a.wrapping_mul(0x9E37_79B9_7F4A_7C15))
        .wrapping_add(b.wrapping_mul(0xBF58_476D_1CE4_E5B9));
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Vose alias table for O(1) discrete weighted sampling.
struct AliasTable {
    prob: Vec<f32>,
    alias: Vec<u32>,
}

impl AliasTable {
    fn build(weights: &[f64]) -> Option<Self> {
        let n = weights.len();
        if n == 0 {
            return None;
        }
        let total: f64 = weights.iter().copied().sum();
        if total <= 0.0 || !total.is_finite() {
            return None;
        }
        let mut prob = vec![1.0_f32; n];
        let mut alias = (0..n as u32).collect::<Vec<_>>();
        let mut scaled = Vec::with_capacity(n);
        let mut small = Vec::new();
        let mut large = Vec::new();
        for (i, &w) in weights.iter().enumerate() {
            // Divide by total before multiplying by n so tiny positive totals cannot overflow to Inf/NaN.
            let s = (w / total) * n as f64;
            scaled.push(s);
            if s < 1.0 {
                small.push(i);
            } else {
                large.push(i);
            }
        }
        while let (Some(s), Some(l)) = (small.pop(), large.pop()) {
            prob[s] = scaled[s] as f32;
            alias[s] = l as u32;
            scaled[l] = (scaled[l] + scaled[s]) - 1.0;
            if scaled[l] < 1.0 {
                small.push(l);
            } else {
                large.push(l);
            }
        }
        Some(Self { prob, alias })
    }

    #[inline(always)]
    fn sample(&self, rng: &mut SmallRng) -> usize {
        let n = self.prob.len();
        let u = rng.random::<f32>() * n as f32;
        let idx = (u as usize).min(n - 1);
        if (u - idx as f32) < self.prob[idx] {
            idx
        } else {
            self.alias[idx] as usize
        }
    }
}

struct EdgeSampler {
    offsets: Vec<usize>,
    targets: Vec<u32>,
    /// Present only when graph has non-unit weights; per-vertex concatenated Vose tables.
    prob: Vec<f32>,
    alias: Vec<u32>,
    /// True if vertex has at least one strictly positive outgoing weight.
    has_positive: Vec<bool>,
    weighted: bool,
}

impl EdgeSampler {
    fn build(graph: &Graph) -> Result<Self> {
        let n = graph.vertices.len();
        let m = graph.adj_neighbors.len();
        let mut targets = Vec::with_capacity(m);
        for nb in &graph.adj_neighbors {
            targets.push(nb.vertex as u32);
        }
        let weighted = !graph.unweighted;
        let mut has_positive = vec![false; n];
        let mut prob = Vec::new();
        let mut alias = Vec::new();
        if weighted {
            prob.resize(m, 1.0);
            alias.resize(m, 0);
            let mut scaled = Vec::new();
            let mut small = Vec::new();
            let mut large = Vec::new();
            for u in 0..n {
                let start = graph.adj_offsets[u];
                let end = graph.adj_offsets[u + 1];
                let deg = end - start;
                if deg == 0 {
                    continue;
                }
                let ws = &graph.adj_weights[start..end];
                let mut total = 0.0;
                for &w in ws {
                    total += w;
                    ensure!(
                        total.is_finite(),
                        "Node2Vec transition weight exceeds Float64"
                    );
                }
                if total <= 0.0 {
                    continue;
                }
                has_positive[u] = true;
                scaled.clear();
                small.clear();
                large.clear();
                for (i, &w) in ws.iter().enumerate() {
                    // Divide by total before multiplying by deg so tiny positive totals cannot overflow to Inf/NaN.
                    let s = (w / total) * deg as f64;
                    scaled.push(s);
                    alias[start + i] = i as u32;
                    if s < 1.0 {
                        small.push(i);
                    } else {
                        large.push(i);
                    }
                }
                while let (Some(s), Some(l)) = (small.pop(), large.pop()) {
                    prob[start + s] = scaled[s] as f32;
                    alias[start + s] = l as u32;
                    scaled[l] = (scaled[l] + scaled[s]) - 1.0;
                    if scaled[l] < 1.0 {
                        small.push(l);
                    } else {
                        large.push(l);
                    }
                }
            }
        } else {
            for u in 0..n {
                has_positive[u] = graph.adj_offsets[u] < graph.adj_offsets[u + 1];
            }
        }
        Ok(Self {
            offsets: graph.adj_offsets.clone(),
            targets,
            prob,
            alias,
            has_positive,
            weighted,
        })
    }

    #[inline(always)]
    fn sample_unbiased(&self, u: usize, rng: &mut SmallRng) -> u32 {
        let start = self.offsets[u];
        let end = self.offsets[u + 1];
        let deg = end - start;
        let offset = if !self.weighted {
            rng.random_range(0..deg)
        } else {
            let r = rng.random::<f32>() * deg as f32;
            let idx = (r as usize).min(deg - 1);
            if (r - idx as f32) < self.prob[start + idx] {
                idx
            } else {
                self.alias[start + idx] as usize
            }
        };
        self.targets[start + offset]
    }

    #[inline]
    #[allow(clippy::too_many_arguments)]
    fn step(
        &self,
        previous: Option<u32>,
        current: u32,
        inv_p: f64,
        inv_q: f64,
        max_bias: f64,
        biased: bool,
        adj_weights: &[f64],
        rng: &mut SmallRng,
        check: &impl Fn() -> Result<()>,
    ) -> Result<Option<u32>> {
        let cur = current as usize;
        if !self.has_positive[cur] {
            return Ok(None);
        }
        let Some(prev) = previous.filter(|_| biased) else {
            return Ok(Some(self.sample_unbiased(cur, rng)));
        };
        let prev_slice =
            &self.targets[self.offsets[prev as usize]..self.offsets[prev as usize + 1]];
        let check_q = (inv_q - 1.0).abs() > 0.0;
        for _ in 0..MAX_REJECTIONS {
            let cand = self.sample_unbiased(cur, rng);
            let mult = if cand == prev {
                inv_p
            } else if check_q && prev_slice.binary_search(&cand).is_err() {
                inv_q
            } else {
                1.0
            };
            if mult >= max_bias || rng.random::<f64>() * max_bias < mult {
                return Ok(Some(cand));
            }
        }
        check()?;
        Ok(Some(self.sample_biased_exact(
            cur,
            prev,
            inv_p,
            inv_q,
            check_q,
            prev_slice,
            adj_weights,
            rng,
        )))
    }

    #[allow(clippy::too_many_arguments)]
    fn sample_biased_exact(
        &self,
        cur: usize,
        prev: u32,
        inv_p: f64,
        inv_q: f64,
        check_q: bool,
        prev_slice: &[u32],
        adj_weights: &[f64],
        rng: &mut SmallRng,
    ) -> u32 {
        let start = self.offsets[cur];
        let end = self.offsets[cur + 1];
        let max_w = if self.weighted {
            adj_weights[start..end]
                .iter()
                .copied()
                .fold(0.0_f64, f64::max)
        } else {
            1.0
        };
        let mut total = 0.0_f64;
        let mut last_pos = self.targets[start];
        for idx in start..end {
            let w = if self.weighted { adj_weights[idx] } else { 1.0 };
            if w <= 0.0 {
                continue;
            }
            let cand = self.targets[idx];
            let mult = if cand == prev {
                inv_p
            } else if check_q && prev_slice.binary_search(&cand).is_err() {
                inv_q
            } else {
                1.0
            };
            let eff = (w / max_w) * mult;
            if eff > 0.0 {
                total += eff;
                last_pos = cand;
            }
        }
        let target = rng.random::<f64>() * total;
        let mut acc = 0.0_f64;
        for idx in start..end {
            let w = if self.weighted { adj_weights[idx] } else { 1.0 };
            if w <= 0.0 {
                continue;
            }
            let cand = self.targets[idx];
            let mult = if cand == prev {
                inv_p
            } else if check_q && prev_slice.binary_search(&cand).is_err() {
                inv_q
            } else {
                1.0
            };
            let eff = (w / max_w) * mult;
            if eff > 0.0 {
                acc += eff;
                if acc > target {
                    return cand;
                }
            }
        }
        last_pos
    }
}

impl Node2VecOptions {
    pub(super) fn validate(&self) -> Result<()> {
        ensure!(
            self.dimensions <= 1024,
            "Node2Vec supports at most 1024 dimensions"
        );
        ensure!(
            self.walk_length <= MAX_WALK_LENGTH,
            "Node2Vec supports walk_length at most {MAX_WALK_LENGTH}"
        );
        ensure!(
            self.walks_per_node <= MAX_WALKS_PER_NODE,
            "Node2Vec supports walks_per_node at most {MAX_WALKS_PER_NODE}"
        );
        ensure!(
            self.window <= MAX_WINDOW,
            "Node2Vec supports window at most {MAX_WINDOW}"
        );
        ensure!(
            self.epochs <= MAX_EPOCHS,
            "Node2Vec supports epochs at most {MAX_EPOCHS}"
        );
        ensure!(
            self.negative_samples <= MAX_NEGATIVE_SAMPLES,
            "Node2Vec supports negative_samples at most {MAX_NEGATIVE_SAMPLES}"
        );
        ensure!(
            self.dimensions > 0
                && self.walk_length > 1
                && self.walks_per_node > 0
                && self.window > 0
                && self.epochs > 0
                && self.negative_samples > 0,
            "Node2Vec needs positive dimensions, walk counts, window, epochs and negative samples"
        );
        ensure!(
            [self.return_bias, self.explore_bias]
                .into_iter()
                .all(|value| value.is_finite() && (MIN_BIAS..=MAX_BIAS).contains(&value)),
            "Node2Vec return_bias and explore_bias must be finite and within {MIN_BIAS}..={MAX_BIAS}"
        );
        ensure!(
            self.learning_rate.is_finite() && self.learning_rate > 0.0 && self.learning_rate <= 1.0,
            "Node2Vec learning rate must be finite, positive and at most one"
        );
        Ok(())
    }
}

fn worker_threads() -> usize {
    std::thread::available_parallelism()
        .map(|p| p.get())
        .unwrap_or(1)
        .min(16)
}

pub(super) fn train(
    graph: &Graph,
    options: Node2VecOptions,
    scope: &QueryScope,
    stop: &crate::CancellationToken,
    budget: &MemoryReservation,
) -> Result<Vec<f32>> {
    let check = || {
        ensure!(!stop.is_cancelled(), "query cancelled");
        scope.check()
    };
    check()?;
    let vertices = graph.vertices.len();
    let dim = options.dimensions;
    let size = vertices
        .checked_mul(dim)
        .ok_or_else(|| anyhow::anyhow!("Node2Vec embedding size overflow"))?;
    let mut rng = SmallRng::seed_from_u64(options.seed);
    let initial = 0.5 / dim as f32;
    let mut input = Vec::with_capacity(size);
    for index in 0..size {
        input.push(rng.random_range(-initial..initial));
        if index.is_multiple_of(65536) {
            check()?;
        }
    }
    let mut output = vec![0.0_f32; size];
    if vertices == 0 {
        return Ok(input);
    }

    let sampler = EdgeSampler::build(graph)?;
    // Negative samples follow the usual degree^0.75 distribution via O(1) Vose alias table.
    let deg_weights: Vec<f64> = (0..vertices)
        .map(|u| ((graph.adj_offsets[u + 1] - graph.adj_offsets[u]) as f64).powf(0.75))
        .collect();
    let neg_table = AliasTable::build(&deg_weights);
    let lut = &*SIGMOID_LUT;

    let inv_p = 1.0 / options.return_bias;
    let inv_q = 1.0 / options.explore_bias;
    let max_bias = inv_p.max(inv_q).max(1.0);
    let biased =
        (options.return_bias - 1.0).abs() > 0.0 || (options.explore_bias - 1.0).abs() > 0.0;

    let threads = worker_threads();
    let use_parallel = threads > 1 && vertices >= 256;
    let dense_limit = (scope.options.memory_bytes / 4).min(64 * 1024 * 1024);
    let per_thread_dense_bytes = size.saturating_mul(2 * std::mem::size_of::<f32>());
    let mut dense_threads = if per_thread_dense_bytes > 0 {
        (dense_limit / per_thread_dense_bytes).min(threads)
    } else {
        0
    };
    let dense_budget = budget.new_empty();
    let mut use_dense_parallel = false;
    if use_parallel {
        while dense_threads >= 2 {
            let needed = dense_threads.saturating_mul(per_thread_dense_bytes);
            if dense_budget.try_grow(needed).is_ok() {
                use_dense_parallel = true;
                break;
            }
            dense_threads /= 2;
        }
    }

    let mut dense_bufs: Vec<(Vec<f32>, Vec<f32>)> = if use_dense_parallel {
        (0..dense_threads)
            .map(|_| (vec![0.0_f32; size], vec![0.0_f32; size]))
            .collect()
    } else {
        Vec::new()
    };

    for epoch in 0..options.epochs {
        check()?;
        let lr = (options.learning_rate * (1.0 - epoch as f64 / options.epochs as f64)) as f32;
        if !use_parallel {
            let mut walk = Vec::with_capacity(options.walk_length);
            let mut neu1e = vec![0.0_f32; dim];
            for start in 0..vertices {
                let mut vrng =
                    SmallRng::seed_from_u64(mix_seed(options.seed, epoch as u64, start as u64));
                for _ in 0..options.walks_per_node {
                    check()?;
                    walk.clear();
                    walk.push(start as u32);
                    while walk.len() < options.walk_length {
                        let prev = walk.len().checked_sub(2).map(|i| walk[i]);
                        let cur = *walk.last().unwrap();
                        let Some(next) = sampler.step(
                            prev,
                            cur,
                            inv_p,
                            inv_q,
                            max_bias,
                            biased,
                            &graph.adj_weights,
                            &mut vrng,
                            &check,
                        )?
                        else {
                            break;
                        };
                        walk.push(next);
                    }
                    sgd_walk_inplace(
                        &walk,
                        &mut input,
                        &mut output,
                        &mut neu1e,
                        dim,
                        options.window,
                        options.negative_samples,
                        lr,
                        vertices,
                        neg_table.as_ref(),
                        &mut vrng,
                        lut,
                        &check,
                    )?;
                }
            }
            continue;
        }

        if use_dense_parallel {
            // Fast dense gradient path: reused thread-local buffers (zero page faults),
            // zero hash lookups, pure NEON/SIMD FMA, parallel reduction.
            let batch_vertices = (vertices / 2).clamp(1024, 4096);
            for batch_start in (0..vertices).step_by(batch_vertices) {
                check()?;
                let batch_end = (batch_start + batch_vertices).min(vertices);
                let chunk = (batch_end - batch_start).div_ceil(dense_threads);
                let input_ref = &input;
                let output_ref = &output;
                let sampler_ref = &sampler;
                let adj_weights_ref = &graph.adj_weights;
                let neg_ref = neg_table.as_ref();
                let mut errors: Vec<Result<()>> = Vec::with_capacity(dense_threads);
                std::thread::scope(|s| {
                    let mut handles = Vec::with_capacity(dense_threads);
                    for (t, (d_in, d_out)) in dense_bufs.iter_mut().enumerate() {
                        let lo = batch_start + t * chunk;
                        let hi = (lo + chunk).min(batch_end);
                        if lo >= hi {
                            d_in.fill(0.0);
                            d_out.fill(0.0);
                            continue;
                        }
                        handles.push(s.spawn(move || -> Result<()> {
                            d_in.fill(0.0);
                            d_out.fill(0.0);
                            let mut walk = Vec::with_capacity(options.walk_length);
                            for start in lo..hi {
                                let mut vrng = SmallRng::seed_from_u64(mix_seed(
                                    options.seed,
                                    epoch as u64,
                                    start as u64,
                                ));
                                for _ in 0..options.walks_per_node {
                                    check()?;
                                    walk.clear();
                                    walk.push(start as u32);
                                    while walk.len() < options.walk_length {
                                        let prev = walk.len().checked_sub(2).map(|i| walk[i]);
                                        let cur = *walk.last().unwrap();
                                        let Some(next) = sampler_ref.step(
                                            prev,
                                            cur,
                                            inv_p,
                                            inv_q,
                                            max_bias,
                                            biased,
                                            adj_weights_ref,
                                            &mut vrng,
                                            &check,
                                        )?
                                        else {
                                            break;
                                        };
                                        walk.push(next);
                                    }
                                    sgd_walk_dense(
                                        &walk,
                                        input_ref,
                                        output_ref,
                                        d_in,
                                        d_out,
                                        dim,
                                        options.window,
                                        options.negative_samples,
                                        lr,
                                        vertices,
                                        neg_ref,
                                        &mut vrng,
                                        lut,
                                        &check,
                                    )?;
                                }
                            }
                            Ok(())
                        }));
                    }
                    for h in handles {
                        errors.push(h.join().expect("Node2Vec worker panic"));
                    }
                });
                for err in errors {
                    err?;
                }
                // Parallel reduction of dense deltas into input & output.
                let slice_chunk = size.div_ceil(dense_threads);
                let bufs_ref = &dense_bufs;
                std::thread::scope(|s| {
                    for (t, (in_chunk, out_chunk)) in input
                        .chunks_mut(slice_chunk)
                        .zip(output.chunks_mut(slice_chunk))
                        .enumerate()
                    {
                        let off = t * slice_chunk;
                        let len = in_chunk.len();
                        s.spawn(move || {
                            for (d_in, d_out) in bufs_ref {
                                for (dst, &s) in in_chunk.iter_mut().zip(&d_in[off..off + len]) {
                                    *dst += s;
                                }
                                for (dst, &s) in out_chunk.iter_mut().zip(&d_out[off..off + len]) {
                                    *dst += s;
                                }
                            }
                        });
                    }
                });
            }
            continue;
        }

        // Parallel deterministic mini-batch walks + sparse gradient reduction for huge graphs.
        let batch_vertices = (threads * 64).max(512);
        for batch_start in (0..vertices).step_by(batch_vertices) {
            check()?;
            let batch_end = (batch_start + batch_vertices).min(vertices);
            let batch_len = batch_end - batch_start;
            let chunk = batch_len.div_ceil(threads);
            let mut thread_deltas: Vec<Result<(SparseDelta, SparseDelta, MemoryReservation)>> =
                Vec::with_capacity(threads);
            let input_ref = &input;
            let output_ref = &output;
            let sampler_ref = &sampler;
            let adj_weights_ref = &graph.adj_weights;
            let neg_ref = neg_table.as_ref();
            std::thread::scope(|s| {
                let mut handles = Vec::with_capacity(threads);
                for t in 0..threads {
                    let lo = batch_start + t * chunk;
                    let hi = (lo + chunk).min(batch_end);
                    if lo >= hi {
                        break;
                    }
                    let worker_budget = budget.new_empty();
                    handles.push(s.spawn(
                        move || -> Result<(SparseDelta, SparseDelta, MemoryReservation)> {
                            let mut d_in = SparseDelta::new(dim);
                            let mut d_out = SparseDelta::new(dim);
                            let mut walk = Vec::with_capacity(options.walk_length);
                            let mut neu1e = vec![0.0_f32; dim];
                            for start in lo..hi {
                                let mut vrng = SmallRng::seed_from_u64(mix_seed(
                                    options.seed,
                                    epoch as u64,
                                    start as u64,
                                ));
                                for _ in 0..options.walks_per_node {
                                    check()?;
                                    walk.clear();
                                    walk.push(start as u32);
                                    while walk.len() < options.walk_length {
                                        let prev = walk.len().checked_sub(2).map(|i| walk[i]);
                                        let cur = *walk.last().unwrap();
                                        let Some(next) = sampler_ref.step(
                                            prev,
                                            cur,
                                            inv_p,
                                            inv_q,
                                            max_bias,
                                            biased,
                                            adj_weights_ref,
                                            &mut vrng,
                                            &check,
                                        )?
                                        else {
                                            break;
                                        };
                                        walk.push(next);
                                    }
                                    sgd_walk_delta(
                                        &walk,
                                        input_ref,
                                        output_ref,
                                        &mut d_in,
                                        &mut d_out,
                                        &mut neu1e,
                                        dim,
                                        options.window,
                                        options.negative_samples,
                                        lr,
                                        vertices,
                                        neg_ref,
                                        &mut vrng,
                                        lut,
                                        &check,
                                        &worker_budget,
                                    )?;
                                }
                            }
                            Ok((d_in, d_out, worker_budget))
                        },
                    ));
                }
                for h in handles {
                    thread_deltas.push(h.join().expect("Node2Vec worker panic"));
                }
            });
            for res in thread_deltas {
                let (d_in, d_out, _worker_budget) = res?;
                d_in.apply(&mut input);
                d_out.apply(&mut output);
            }
        }
    }

    drop(dense_bufs);
    drop(dense_budget);
    ensure!(
        input.iter().all(|value| value.is_finite()),
        "Node2Vec produced non-finite embeddings"
    );
    Ok(input)
}

pub(super) fn workspace(
    vertices: usize,
    edges: usize,
    unweighted: bool,
    options: Node2VecOptions,
) -> usize {
    let threads = worker_threads();
    let sampler_edge_bytes = if unweighted {
        std::mem::size_of::<u32>()
    } else {
        2 * std::mem::size_of::<u32>() + std::mem::size_of::<f32>()
    };
    vertices
        .saturating_mul(options.dimensions)
        .saturating_mul(2 * std::mem::size_of::<f32>())
        .saturating_add(vertices.saturating_mul(
            2 * std::mem::size_of::<f64>()
                + std::mem::size_of::<usize>()
                + std::mem::size_of::<bool>(),
        ))
        .saturating_add(edges.saturating_mul(sampler_edge_bytes))
        .saturating_add(
            threads.saturating_mul(
                options
                    .walk_length
                    .saturating_mul(std::mem::size_of::<u32>())
                    .saturating_add(
                        options
                            .dimensions
                            .saturating_mul(std::mem::size_of::<f32>()),
                    ),
            ),
        )
}

struct SparseDelta {
    dim: usize,
    index: FxHashMap<u32, usize>,
    keys: Vec<u32>,
    values: Vec<f32>,
}

impl SparseDelta {
    fn new(dim: usize) -> Self {
        Self {
            dim,
            index: FxHashMap::default(),
            keys: Vec::new(),
            values: Vec::new(),
        }
    }

    #[inline]
    fn slice_mut(&mut self, vertex: u32, budget: &MemoryReservation) -> Result<&mut [f32]> {
        let dim = self.dim;
        let offset = match self.index.get(&vertex) {
            Some(&off) => off,
            None => {
                budget.try_grow(
                    dim.saturating_mul(std::mem::size_of::<f32>())
                        .saturating_add(32),
                )?;
                let off = self.values.len();
                self.index.insert(vertex, off);
                self.keys.push(vertex);
                self.values.resize(off + dim, 0.0);
                off
            }
        };
        Ok(&mut self.values[offset..offset + dim])
    }

    fn apply(self, target: &mut [f32]) {
        let dim = self.dim;
        for (i, &v) in self.keys.iter().enumerate() {
            let dst = &mut target[v as usize * dim..(v as usize + 1) * dim];
            let src = &self.values[i * dim..(i + 1) * dim];
            for (d, &s) in dst.iter_mut().zip(src) {
                *d += s;
            }
        }
    }
}

#[inline(always)]
fn dot_f32(a: &[f32], b: &[f32]) -> f32 {
    let mut s0 = 0.0_f32;
    let mut s1 = 0.0_f32;
    let mut s2 = 0.0_f32;
    let mut s3 = 0.0_f32;
    let mut ca = a.chunks_exact(4);
    let mut cb = b.chunks_exact(4);
    for (xa, xb) in ca.by_ref().zip(cb.by_ref()) {
        s0 += xa[0] * xb[0];
        s1 += xa[1] * xb[1];
        s2 += xa[2] * xb[2];
        s3 += xa[3] * xb[3];
    }
    let mut sum = (s0 + s1) + (s2 + s3);
    for (&x, &y) in ca.remainder().iter().zip(cb.remainder()) {
        sum += x * y;
    }
    sum
}

#[inline(always)]
fn axpy2_f32(dl: &mut [f32], dr: &mut [f32], right: &[f32], left: &[f32], g: f32) {
    for (((d_l, d_r), &r), &l) in dl.iter_mut().zip(dr.iter_mut()).zip(right).zip(left) {
        *d_l += g * r;
        *d_r += g * l;
    }
}

#[allow(clippy::too_many_arguments)]
fn sgd_walk_dense(
    walk: &[u32],
    input: &[f32],
    output: &[f32],
    d_in: &mut [f32],
    d_out: &mut [f32],
    dim: usize,
    window: usize,
    negative_samples: usize,
    lr: f32,
    vertices: usize,
    neg_table: Option<&AliasTable>,
    rng: &mut SmallRng,
    lut: &[f32; SIGMOID_SIZE],
    check: &impl Fn() -> Result<()>,
) -> Result<()> {
    let mut ops = 0usize;
    for (pos, &center) in walk.iter().enumerate() {
        let lo = pos.saturating_sub(window);
        let hi = (pos + window + 1).min(walk.len());
        let c_off = center as usize * dim;
        let left = &input[c_off..c_off + dim];
        let dl = &mut d_in[c_off..c_off + dim];
        for (other, &context) in walk[lo..hi].iter().enumerate() {
            if lo + other == pos {
                continue;
            }
            {
                let r_off = context as usize * dim;
                let right = &output[r_off..r_off + dim];
                let g = (1.0 - fast_sigmoid(dot_f32(left, right), lut)) * lr;
                let dr = &mut d_out[r_off..r_off + dim];
                axpy2_f32(dl, dr, right, left, g);
            }
            ops += 1;
            if ops.is_multiple_of(1024) {
                check()?;
            }
            for _ in 0..negative_samples {
                let target = match neg_table {
                    Some(t) => t.sample(rng) as u32,
                    None => rng.random_range(0..vertices) as u32,
                };
                if target != context {
                    let r_off = target as usize * dim;
                    let right = &output[r_off..r_off + dim];
                    let g = -fast_sigmoid(dot_f32(left, right), lut) * lr;
                    let dr = &mut d_out[r_off..r_off + dim];
                    axpy2_f32(dl, dr, right, left, g);
                }
                ops += 1;
                if ops.is_multiple_of(1024) {
                    check()?;
                }
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn sgd_walk_inplace(
    walk: &[u32],
    input: &mut [f32],
    output: &mut [f32],
    neu1e: &mut [f32],
    dim: usize,
    window: usize,
    negative_samples: usize,
    lr: f32,
    vertices: usize,
    neg_table: Option<&AliasTable>,
    rng: &mut SmallRng,
    lut: &[f32; SIGMOID_SIZE],
    check: &impl Fn() -> Result<()>,
) -> Result<()> {
    let mut ops = 0usize;
    for (pos, &center) in walk.iter().enumerate() {
        let lo = pos.saturating_sub(window);
        let hi = (pos + window + 1).min(walk.len());
        let c_off = center as usize * dim;
        for (other, &context) in walk[lo..hi].iter().enumerate() {
            if lo + other == pos {
                continue;
            }
            neu1e.fill(0.0);
            let left = &input[c_off..c_off + dim];
            {
                let r_off = context as usize * dim;
                let right = &mut output[r_off..r_off + dim];
                let dot: f32 = left.iter().zip(right.iter()).map(|(&x, &y)| x * y).sum();
                let g = (1.0 - fast_sigmoid(dot, lut)) * lr;
                for ((e, r), &l) in neu1e.iter_mut().zip(right.iter_mut()).zip(left.iter()) {
                    *e += g * *r;
                    *r += g * l;
                }
            }
            ops += 1;
            if ops.is_multiple_of(1024) {
                check()?;
            }
            for _ in 0..negative_samples {
                let target = match neg_table {
                    Some(t) => t.sample(rng) as u32,
                    None => rng.random_range(0..vertices) as u32,
                };
                if target != context {
                    let r_off = target as usize * dim;
                    let right = &mut output[r_off..r_off + dim];
                    let dot: f32 = left.iter().zip(right.iter()).map(|(&x, &y)| x * y).sum();
                    let g = -fast_sigmoid(dot, lut) * lr;
                    for ((e, r), &l) in neu1e.iter_mut().zip(right.iter_mut()).zip(left.iter()) {
                        *e += g * *r;
                        *r += g * l;
                    }
                }
                ops += 1;
                if ops.is_multiple_of(1024) {
                    check()?;
                }
            }
            let left_mut = &mut input[c_off..c_off + dim];
            for (l, &e) in left_mut.iter_mut().zip(neu1e.iter()) {
                *l += e;
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn sgd_walk_delta(
    walk: &[u32],
    input: &[f32],
    output: &[f32],
    d_in: &mut SparseDelta,
    d_out: &mut SparseDelta,
    neu1e: &mut [f32],
    dim: usize,
    window: usize,
    negative_samples: usize,
    lr: f32,
    vertices: usize,
    neg_table: Option<&AliasTable>,
    rng: &mut SmallRng,
    lut: &[f32; SIGMOID_SIZE],
    check: &impl Fn() -> Result<()>,
    budget: &MemoryReservation,
) -> Result<()> {
    let mut ops = 0usize;
    for (pos, &center) in walk.iter().enumerate() {
        let lo = pos.saturating_sub(window);
        let hi = (pos + window + 1).min(walk.len());
        let c_off = center as usize * dim;
        let left = &input[c_off..c_off + dim];
        for (other, &context) in walk[lo..hi].iter().enumerate() {
            if lo + other == pos {
                continue;
            }
            neu1e.fill(0.0);
            {
                let r_off = context as usize * dim;
                let right = &output[r_off..r_off + dim];
                let dot: f32 = left.iter().zip(right.iter()).map(|(&x, &y)| x * y).sum();
                let g = (1.0 - fast_sigmoid(dot, lut)) * lr;
                for (e, &r) in neu1e.iter_mut().zip(right.iter()) {
                    *e += g * r;
                }
                let dr = d_out.slice_mut(context, budget)?;
                for (d, &l) in dr.iter_mut().zip(left.iter()) {
                    *d += g * l;
                }
            }
            ops += 1;
            if ops.is_multiple_of(1024) {
                check()?;
            }
            for _ in 0..negative_samples {
                let target = match neg_table {
                    Some(t) => t.sample(rng) as u32,
                    None => rng.random_range(0..vertices) as u32,
                };
                if target != context {
                    let r_off = target as usize * dim;
                    let right = &output[r_off..r_off + dim];
                    let dot: f32 = left.iter().zip(right.iter()).map(|(&x, &y)| x * y).sum();
                    let g = -fast_sigmoid(dot, lut) * lr;
                    for (e, &r) in neu1e.iter_mut().zip(right.iter()) {
                        *e += g * r;
                    }
                    let dr = d_out.slice_mut(target, budget)?;
                    for (d, &l) in dr.iter_mut().zip(left.iter()) {
                        *d += g * l;
                    }
                }
                ops += 1;
                if ops.is_multiple_of(1024) {
                    check()?;
                }
            }
            let dl = d_in.slice_mut(center, budget)?;
            for (d, &e) in dl.iter_mut().zip(neu1e.iter()) {
                *d += e;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::traversal::{projected::graph::Identity, topology::Neighbor};

    fn tiny_graph(weights: Vec<f64>, targets: Vec<usize>) -> Graph {
        let n = 1 + targets.len();
        let mut vertices = Vec::with_capacity(n);
        for i in 0..n {
            vertices.push(Identity {
                label: "N".into(),
                key: vec![i.to_string()],
            });
        }
        let mut adj_offsets = vec![0usize; n + 1];
        adj_offsets[1] = targets.len();
        for slot in &mut adj_offsets[2..] {
            *slot = targets.len();
        }
        let adj_neighbors = targets
            .into_iter()
            .enumerate()
            .map(|(edge, vertex)| Neighbor { vertex, edge })
            .collect();
        let mut graph = Graph::default();
        graph.vertices = vertices;
        graph.adj_offsets = adj_offsets;
        graph.adj_neighbors = adj_neighbors;
        graph.adj_weights = weights;
        graph.unweighted = false;
        graph
    }

    #[test]
    fn node2vec_validate_enforces_upper_and_bias_bounds() {
        assert!(Node2VecOptions::default().validate().is_ok());

        for bad in [
            Node2VecOptions {
                walk_length: MAX_WALK_LENGTH + 1,
                ..Default::default()
            },
            Node2VecOptions {
                walks_per_node: MAX_WALKS_PER_NODE + 1,
                ..Default::default()
            },
            Node2VecOptions {
                window: MAX_WINDOW + 1,
                ..Default::default()
            },
            Node2VecOptions {
                epochs: MAX_EPOCHS + 1,
                ..Default::default()
            },
            Node2VecOptions {
                negative_samples: MAX_NEGATIVE_SAMPLES + 1,
                ..Default::default()
            },
            Node2VecOptions {
                return_bias: 1e-309,
                ..Default::default()
            },
            Node2VecOptions {
                return_bias: 1e20,
                ..Default::default()
            },
            Node2VecOptions {
                explore_bias: 1e-7,
                ..Default::default()
            },
            Node2VecOptions {
                explore_bias: 1e7,
                ..Default::default()
            },
        ] {
            assert!(
                bad.validate().is_err(),
                "expected validation failure for {bad:?}"
            );
        }
    }

    #[test]
    fn alias_and_edge_sampler_handle_tiny_weights_without_sampling_zero() -> Result<()> {
        let mut weights = vec![0.0_f64; 10];
        weights[0] = 3e-308;
        let table = AliasTable::build(&weights).expect("alias table");
        let mut rng = SmallRng::seed_from_u64(7);
        for _ in 0..200 {
            assert_eq!(table.sample(&mut rng), 0);
        }

        let graph = tiny_graph(weights, (1..=10).collect());
        let sampler = EdgeSampler::build(&graph)?;
        for _ in 0..200 {
            assert_eq!(sampler.sample_unbiased(0, &mut rng), 1);
        }
        Ok(())
    }

    #[test]
    fn edge_sampler_step_falls_back_cleanly_under_extreme_bias() -> Result<()> {
        // Leaf 0 -- 1 where returning to prev has tiny inv_p relative to max_bias.
        let mut graph = Graph::default();
        for i in 0..2 {
            graph.vertices.push(Identity {
                label: "N".into(),
                key: vec![i.to_string()],
            });
        }
        graph.adj_offsets = vec![0, 1, 2];
        graph.adj_neighbors = vec![
            Neighbor { vertex: 1, edge: 0 },
            Neighbor { vertex: 0, edge: 0 },
        ];
        graph.unweighted = true;
        let sampler = EdgeSampler::build(&graph)?;
        let mut rng = SmallRng::seed_from_u64(11);
        let ok = || Ok(());
        let next = sampler.step(
            Some(0),
            1,
            1e-20,
            1.0,
            1.0,
            true,
            &graph.adj_weights,
            &mut rng,
            &ok,
        )?;
        assert_eq!(next, Some(0));
        Ok(())
    }

    #[test]
    fn sgd_walk_checks_cancellation() {
        let walk = vec![0u32, 1, 0, 1, 0, 1, 0, 1, 0, 1];
        let mut input = vec![0.1_f32; 16];
        let mut output = vec![0.1_f32; 16];
        let mut neu1e = vec![0.0_f32; 8];
        let mut rng = SmallRng::seed_from_u64(1);
        let calls = std::cell::Cell::new(0usize);
        let cancel = || {
            let n = calls.get() + 1;
            calls.set(n);
            anyhow::bail!("cancelled at check {n}")
        };
        let err = sgd_walk_inplace(
            &walk,
            &mut input,
            &mut output,
            &mut neu1e,
            8,
            4,
            64,
            0.025,
            2,
            None,
            &mut rng,
            &SIGMOID_LUT,
            &cancel,
        );
        assert!(err.is_err());
        assert_eq!(calls.get(), 1);
    }
}
