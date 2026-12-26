use std::{
    cmp::{Ordering, Reverse},
    collections::{BinaryHeap, HashSet},
    mem::size_of,
};

use anyhow::Result;
use bigdecimal::{BigDecimal, Zero};
use datafusion::execution::memory_pool::MemoryReservation;
use rustc_hash::FxHashSet;

use super::graph::{Graph, RouteWeights};
use crate::engine::QueryScope;

pub(super) struct Path {
    pub(super) vertices: Vec<usize>,
    pub(super) edges: Vec<usize>,
    pub(super) cost: BigDecimal,
}

struct Candidate(Path, usize);

impl PartialEq for Candidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Candidate {}
impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .0
            .cost
            .cmp(&self.0.cost)
            .then_with(|| other.0.edges.cmp(&self.0.edges))
    }
}

struct FastPath {
    vertices: Vec<usize>,
    edges: Vec<usize>,
    cost: i128,
    spur_index: usize,
}

struct FastCandidate(FastPath);

impl PartialEq for FastCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for FastCandidate {}
impl PartialOrd for FastCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for FastCandidate {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .0
            .cost
            .cmp(&self.0.cost)
            .then_with(|| other.0.edges.cmp(&self.0.edges))
    }
}

pub(super) struct FastWorkspace {
    dist: Vec<i128>,
    dist_gen: Vec<u32>,
    parent: Vec<(usize, usize)>,
    ban_v: Vec<u32>,
    ban_e: Vec<u32>,
    heap: BinaryHeap<Reverse<(i128, usize)>>,
    epoch: u32,
    ban_epoch: u32,
}

impl FastWorkspace {
    pub(super) fn new(n: usize, budget: &MemoryReservation) -> Result<Self> {
        budget.try_grow(
            n.saturating_mul(size_of::<i128>() + size_of::<u32>() + 2 * size_of::<usize>()),
        )?;
        Ok(Self {
            dist: vec![0; n],
            dist_gen: vec![0; n],
            parent: vec![(0, 0); n],
            ban_v: Vec::new(),
            ban_e: Vec::new(),
            heap: BinaryHeap::new(),
            epoch: 0,
            ban_epoch: 0,
        })
    }

    fn ensure_bans(&mut self, n: usize, m: usize, budget: &MemoryReservation) -> Result<()> {
        if self.ban_v.is_empty() && (n > 0 || m > 0) {
            budget.try_grow(n.saturating_add(m).saturating_mul(size_of::<u32>()))?;
            self.ban_v.resize(n, 0);
            self.ban_e.resize(m, 0);
        }
        Ok(())
    }

    fn next_gen(&mut self) -> u32 {
        self.epoch = self.epoch.wrapping_add(1);
        if self.epoch == 0 {
            self.dist_gen.fill(0);
            self.epoch = 1;
        }
        self.epoch
    }

    fn next_ban_gen(&mut self) -> u32 {
        self.ban_epoch = self.ban_epoch.wrapping_add(1);
        if self.ban_epoch == 0 {
            self.ban_v.fill(0);
            self.ban_e.fill(0);
            self.ban_epoch = 1;
        }
        self.ban_epoch
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn shortest_i128(
        &mut self,
        graph: &Graph,
        weights: &[i128],
        start: usize,
        target: usize,
        initial_cost: i128,
        potentials: Option<&[i128]>,
        ban_gen: u32,
        scope: &QueryScope,
    ) -> Result<Option<(Vec<usize>, Vec<usize>, i128)>> {
        let g = self.next_gen();
        self.heap.clear();
        self.dist[start] = initial_cost;
        self.dist_gen[start] = g;
        self.parent[start] = (usize::MAX, 0);
        self.heap.push(Reverse((initial_cost, start)));
        let mut work = 0usize;
        while let Some(Reverse((cost, vertex))) = self.heap.pop() {
            work += 1;
            if work.is_multiple_of(4096) {
                scope.check()?;
            }
            if cost > self.dist[vertex] {
                continue;
            }
            if vertex == target {
                let final_cost = match potentials {
                    Some(pot) => cost - pot[start] + pot[target],
                    None => cost,
                };
                let (vertices, edges) = reconstruct_i128(start, target, &self.parent)?;
                return Ok(Some((vertices, edges, final_cost)));
            }
            for nb in graph.neighbors(vertex) {
                let v = nb.vertex;
                let e = nb.edge;
                if ban_gen != 0 && (self.ban_v[v] == ban_gen || self.ban_e[e] == ban_gen) {
                    continue;
                }
                let mut next = cost + weights[e];
                if let Some(pot) = potentials {
                    next += pot[vertex] - pot[v];
                }
                if self.dist_gen[v] != g || next < self.dist[v] {
                    self.dist[v] = next;
                    self.dist_gen[v] = g;
                    self.parent[v] = (vertex, e);
                    self.heap.push(Reverse((next, v)));
                }
            }
        }
        Ok(None)
    }
}

fn reconstruct_i128(
    start: usize,
    target: usize,
    parent: &[(usize, usize)],
) -> Result<(Vec<usize>, Vec<usize>)> {
    let mut vertices = vec![target];
    let mut edges = Vec::new();
    let mut cursor = target;
    while cursor != start {
        let (from, edge) = parent[cursor];
        anyhow::ensure!(
            from != usize::MAX && edges.len() < parent.len(),
            "cycle in computed path"
        );
        edges.push(edge);
        vertices.push(from);
        cursor = from;
    }
    vertices.reverse();
    edges.reverse();
    Ok((vertices, edges))
}

pub(super) fn k_shortest(
    graph: &Graph,
    start: usize,
    target: usize,
    k: usize,
    scope: &QueryScope,
    budget: &MemoryReservation,
) -> Result<Vec<Path>> {
    match &graph.route_weights {
        RouteWeights::FixedI128 { scale, weights } => {
            k_shortest_i128(graph, weights, *scale, start, target, k, scope, budget)
        }
        RouteWeights::Decimal(weights) => {
            k_shortest_decimal(graph, weights, start, target, k, scope, budget)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn k_shortest_i128(
    graph: &Graph,
    weights: &[i128],
    scale: i64,
    start: usize,
    target: usize,
    k: usize,
    scope: &QueryScope,
    budget: &MemoryReservation,
) -> Result<Vec<Path>> {
    let search = budget.new_empty();
    let mut ws = FastWorkspace::new(graph.vertices.len(), &search)?;
    let Some((vertices, edges, cost)) =
        ws.shortest_i128(graph, weights, start, target, 0, None, 0, scope)?
    else {
        return Ok(Vec::new());
    };
    let mut accepted: Vec<FastPath> = Vec::with_capacity(k);
    let mut queue = BinaryHeap::<FastCandidate>::new();
    let mut seen: FxHashSet<Vec<usize>> = FxHashSet::default();
    let first = FastPath {
        vertices,
        edges,
        cost,
        spur_index: 0,
    };
    budget.try_grow(fast_path_bytes(&first))?;
    seen.insert(first.edges.clone());
    accepted.push(first);

    if accepted.len() < k {
        ws.ensure_bans(graph.vertices.len(), weights.len(), &search)?;
    }

    while accepted.len() < k {
        let prev_idx = accepted.len() - 1;
        let spur_start = accepted[prev_idx].spur_index;
        let prev_edges_len = accepted[prev_idx].edges.len();
        let mut root_cost: i128 = accepted[prev_idx].edges[..spur_start]
            .iter()
            .map(|&e| weights[e])
            .sum();

        for index in spur_start..prev_edges_len {
            scope.check()?;
            let ban_gen = ws.next_ban_gen();
            for &v in &accepted[prev_idx].vertices[..index] {
                ws.ban_v[v] = ban_gen;
            }
            let prefix = &accepted[prev_idx].edges[..index];
            for path in &accepted {
                if path.edges.len() > index && path.edges[..index] == *prefix {
                    ws.ban_e[path.edges[index]] = ban_gen;
                }
            }
            let spur = accepted[prev_idx].vertices[index];
            if let Some((mut suffix_v, suffix_e, total_cost)) = ws.shortest_i128(
                graph, weights, spur, target, root_cost, None, ban_gen, scope,
            )? {
                let mut edges = Vec::with_capacity(index + suffix_e.len());
                edges.extend_from_slice(prefix);
                edges.extend_from_slice(&suffix_e);
                if !seen.contains(&edges) {
                    let mut vertices = Vec::with_capacity(index + suffix_v.len());
                    vertices.extend_from_slice(&accepted[prev_idx].vertices[..index]);
                    vertices.append(&mut suffix_v);
                    let path = FastPath {
                        vertices,
                        edges,
                        cost: total_cost,
                        spur_index: index,
                    };
                    budget.try_grow(fast_path_bytes(&path))?;
                    seen.insert(path.edges.clone());
                    queue.push(FastCandidate(path));
                }
            }
            root_cost += weights[accepted[prev_idx].edges[index]];
        }
        let Some(FastCandidate(next)) = queue.pop() else {
            break;
        };
        accepted.push(next);
    }

    Ok(accepted
        .into_iter()
        .map(|p| Path {
            vertices: p.vertices,
            edges: p.edges,
            cost: RouteWeights::to_decimal(p.cost, scale),
        })
        .collect())
}

fn fast_path_bytes(path: &FastPath) -> usize {
    path.vertices
        .len()
        .saturating_add(path.edges.len().saturating_mul(2))
        .saturating_mul(size_of::<usize>())
        .saturating_add(128)
}

fn k_shortest_decimal(
    graph: &Graph,
    weights: &[BigDecimal],
    start: usize,
    target: usize,
    k: usize,
    scope: &QueryScope,
    budget: &MemoryReservation,
) -> Result<Vec<Path>> {
    let mut accepted: Vec<(Path, usize)> = Vec::new();
    let mut queue = BinaryHeap::<Candidate>::new();
    let mut seen = FxHashSet::default();
    let search = budget.new_empty();
    let empty = HashSet::new();
    let Some(first) = shortest_decimal(
        graph,
        weights,
        start,
        target,
        (&BigDecimal::zero(), &empty, &empty, None),
        scope,
        &search,
    )?
    else {
        return Ok(Vec::new());
    };
    budget.try_grow(path_bytes(&first, graph))?;
    seen.insert(first.edges.clone());
    accepted.push((first, 0usize));
    while accepted.len() < k {
        let (previous, spur_start) = accepted.last().expect("first path");
        let spur_start = *spur_start;
        let mut banned_vertices: HashSet<usize> =
            previous.vertices[..spur_start].iter().copied().collect();
        let mut root_cost = previous.edges[..spur_start]
            .iter()
            .fold(BigDecimal::zero(), |acc, &e| acc + &weights[e]);
        let prev_len = previous.edges.len();
        for index in spur_start..prev_len {
            scope.check()?;
            let previous = &accepted.last().unwrap().0;
            let prefix = &previous.edges[..index];
            let banned_edges = accepted
                .iter()
                .filter(|(path, _)| path.edges.starts_with(prefix))
                .filter_map(|(path, _)| path.edges.get(index).copied())
                .collect();
            let spur = previous.vertices[index];
            let edge = previous.edges[index];
            if let Some(mut suffix) = shortest_decimal(
                graph,
                weights,
                spur,
                target,
                (&root_cost, &banned_vertices, &banned_edges, None),
                scope,
                &search,
            )? {
                let edges = prefix
                    .iter()
                    .copied()
                    .chain(suffix.edges)
                    .collect::<Vec<_>>();
                if !seen.contains(&edges) {
                    let mut vertices = previous.vertices[..index].to_vec();
                    vertices.append(&mut suffix.vertices);
                    let path = Path {
                        vertices,
                        edges,
                        cost: suffix.cost,
                    };
                    budget.try_grow(path_bytes(&path, graph))?;
                    seen.insert(path.edges.clone());
                    queue.push(Candidate(path, index));
                }
            }
            banned_vertices.insert(spur);
            root_cost += &weights[edge];
        }
        let Some(Candidate(next, spur_index)) = queue.pop() else {
            break;
        };
        accepted.push((next, spur_index));
    }
    Ok(accepted.into_iter().map(|(p, _)| p).collect())
}

fn path_bytes(path: &Path, graph: &Graph) -> usize {
    path.vertices
        .len()
        .saturating_add(path.edges.len().saturating_mul(2))
        .saturating_mul(size_of::<usize>())
        .saturating_add(128)
        .saturating_add(graph.route_cost_bytes)
}

#[allow(clippy::type_complexity)]
pub(super) fn shortest_decimal(
    graph: &Graph,
    weights: &[BigDecimal],
    start: usize,
    target: usize,
    (initial_cost, banned_vertices, banned_edges, potentials): (
        &BigDecimal,
        &HashSet<usize>,
        &HashSet<usize>,
        Option<&[BigDecimal]>,
    ),
    scope: &QueryScope,
    reservation: &MemoryReservation,
) -> Result<Option<Path>> {
    let budget = reservation.new_empty();
    let n = graph.vertices.len();
    let cost_bytes = graph.route_cost_bytes;
    budget.try_grow(
        n.saturating_mul(3 * size_of::<usize>() + size_of::<Option<BigDecimal>>() + cost_bytes),
    )?;
    let mut distances = vec![None; n];
    let mut parent = vec![None; n];
    let mut heap: BinaryHeap<Reverse<(BigDecimal, usize)>> = BinaryHeap::new();
    distances[start] = Some(initial_cost.clone());
    budget.try_grow(4 * (size_of::<(BigDecimal, usize)>() + cost_bytes))?;
    heap.push(Reverse((initial_cost.clone(), start)));
    let mut work = 0usize;
    while let Some(Reverse((cost, vertex))) = heap.pop() {
        work += 1;
        if work.is_multiple_of(4096) {
            scope.check()?;
        }
        if distances[vertex]
            .as_ref()
            .is_some_and(|known| &cost > known)
        {
            continue;
        }
        if vertex == target {
            let cost = match potentials {
                Some(potentials) => cost - &potentials[start] + &potentials[target],
                None => cost,
            };
            return path_to(target, cost, &parent).map(Some);
        }
        for neighbor in graph.neighbors(vertex) {
            if banned_vertices.contains(&neighbor.vertex) || banned_edges.contains(&neighbor.edge) {
                continue;
            }
            let mut distance = &cost + &weights[neighbor.edge];
            if let Some(potentials) = potentials {
                distance += &potentials[vertex];
                distance -= &potentials[neighbor.vertex];
            }
            if distances[neighbor.vertex]
                .as_ref()
                .is_none_or(|known| &distance < known)
            {
                if heap.len() == heap.capacity() {
                    budget.try_grow(
                        heap.capacity()
                            .max(4)
                            .saturating_mul(size_of::<(BigDecimal, usize)>() + cost_bytes),
                    )?;
                }
                distances[neighbor.vertex] = Some(distance.clone());
                parent[neighbor.vertex] = Some((vertex, neighbor.edge));
                heap.push(Reverse((distance, neighbor.vertex)));
            }
        }
    }
    Ok(None)
}

pub(super) fn path_to(
    target: usize,
    cost: BigDecimal,
    parent: &[Option<(usize, usize)>],
) -> Result<Path> {
    let mut vertices = vec![target];
    let mut edges = Vec::new();
    let mut cursor = target;
    while let Some((from, edge)) = parent[cursor] {
        anyhow::ensure!(edges.len() < parent.len(), "cycle in computed path");
        edges.push(edge);
        vertices.push(from);
        cursor = from;
    }
    vertices.reverse();
    edges.reverse();
    Ok(Path {
        vertices,
        edges,
        cost,
    })
}
