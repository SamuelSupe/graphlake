use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    mem::size_of,
};

use anyhow::{Context, Result, bail};
use bigdecimal::{BigDecimal, Zero};
use datafusion::execution::memory_pool::MemoryReservation;

use crate::engine::QueryScope;

use super::{
    RouteStrategy,
    graph::{Graph, RouteWeights},
    routes::{self, FastWorkspace, Path},
};

pub(super) fn find(
    graph: &Graph,
    start: usize,
    target: usize,
    k: usize,
    strategy: RouteStrategy,
    scope: &QueryScope,
    budget: &MemoryReservation,
) -> Result<(Vec<Path>, &'static str)> {
    if matches!(strategy, RouteStrategy::Auto) {
        return Ok((
            routes::k_shortest(graph, start, target, k, scope, budget)?,
            if k == 1 { "dijkstra" } else { "yen" },
        ));
    }
    match &graph.route_weights {
        RouteWeights::FixedI128 { scale, weights } => find_i128(
            graph, weights, *scale, start, target, strategy, scope, budget,
        ),
        RouteWeights::Decimal(weights) => {
            find_decimal(graph, weights, start, target, strategy, scope, budget)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn find_i128(
    graph: &Graph,
    weights: &[i128],
    scale: i64,
    start: usize,
    target: usize,
    strategy: RouteStrategy,
    scope: &QueryScope,
    budget: &MemoryReservation,
) -> Result<(Vec<Path>, &'static str)> {
    let n = graph.vertices.len();
    budget.try_grow(
        n.saturating_mul(size_of::<Option<i128>>() + size_of::<Option<(usize, usize)>>() + 32),
    )?;
    let mut distance: Vec<Option<i128>> = vec![None; n];
    let mut parent: Vec<Option<(usize, usize)>> = vec![None; n];
    distance[start] = Some(0);
    let name = match strategy {
        RouteStrategy::Auto => unreachable!(),
        RouteStrategy::BellmanFord => {
            spfa_i128(graph, weights, &[start], &mut distance, &mut parent, scope)?;
            "bellman_ford"
        }
        RouteStrategy::Johnson => {
            distance.fill(Some(0));
            let all: Vec<usize> = (0..n).collect();
            spfa_i128(graph, weights, &all, &mut distance, &mut parent, scope)?;
            let potentials: Vec<i128> = distance.into_iter().map(|d| d.unwrap()).collect();
            let mut ws = FastWorkspace::new(n, weights.len(), budget)?;
            let path = ws
                .shortest_i128(
                    graph,
                    weights,
                    start,
                    target,
                    0,
                    Some(&potentials),
                    0,
                    scope,
                )?
                .map(|(vertices, edges, cost)| Path {
                    vertices,
                    edges,
                    cost: RouteWeights::to_decimal(cost, scale),
                });
            return Ok((path.into_iter().collect(), "johnson"));
        }
        RouteStrategy::DagLongest => {
            dag_i128(graph, weights, &mut distance, &mut parent, scope)?;
            "dag_longest"
        }
        RouteStrategy::DeltaStepping => {
            delta_stepping_i128(
                graph,
                weights,
                start,
                target,
                &mut distance,
                &mut parent,
                scope,
            )?;
            "delta_stepping"
        }
    };
    let path = match distance[target] {
        Some(cost) => vec![routes::path_to(
            target,
            RouteWeights::to_decimal(cost, scale),
            &parent,
        )?],
        None => Vec::new(),
    };
    Ok((path, name))
}

fn spfa_i128(
    graph: &Graph,
    weights: &[i128],
    seeds: &[usize],
    distance: &mut [Option<i128>],
    parent: &mut [Option<(usize, usize)>],
    scope: &QueryScope,
) -> Result<()> {
    let n = distance.len();
    let mut queue = VecDeque::with_capacity(seeds.len());
    let mut in_queue = vec![false; n];
    let mut hops = vec![0usize; n];
    for &s in seeds {
        queue.push_back(s);
        in_queue[s] = true;
    }
    let mut work = 0usize;
    while let Some(from) = queue.pop_front() {
        in_queue[from] = false;
        let cost = distance[from].unwrap();
        let next_hops = hops[from] + 1;
        for nb in graph.neighbors(from) {
            work += 1;
            if work.is_multiple_of(8192) {
                scope.check()?;
            }
            // Simple path costs fit the fixed-point budget. Only repeated
            // relaxation through a negative cycle can underflow here.
            let next = cost
                .checked_add(weights[nb.edge])
                .context("negative-weight cycle in the route graph")?;
            if distance[nb.vertex].is_none_or(|old| next < old) {
                if next_hops >= n {
                    bail!("negative-weight cycle in the route graph");
                }
                hops[nb.vertex] = next_hops;
                distance[nb.vertex] = Some(next);
                parent[nb.vertex] = Some((from, nb.edge));
                if !in_queue[nb.vertex] {
                    in_queue[nb.vertex] = true;
                    queue.push_back(nb.vertex);
                }
            }
        }
    }
    Ok(())
}

fn dag_i128(
    graph: &Graph,
    weights: &[i128],
    distance: &mut [Option<i128>],
    parent: &mut [Option<(usize, usize)>],
    scope: &QueryScope,
) -> Result<()> {
    let n = distance.len();
    let mut indegree = vec![0usize; n];
    for nb in &graph.adj_neighbors {
        indegree[nb.vertex] += 1;
    }
    let mut ready: VecDeque<usize> = indegree
        .iter()
        .enumerate()
        .filter_map(|(v, &d)| (d == 0).then_some(v))
        .collect();
    let mut visited = 0usize;
    while let Some(from) = ready.pop_front() {
        visited += 1;
        if visited.is_multiple_of(8192) {
            scope.check()?;
        }
        let cost = distance[from];
        for nb in graph.neighbors(from) {
            let to = nb.vertex;
            if let Some(c) = cost {
                let next = c + weights[nb.edge];
                if distance[to].is_none_or(|old| next > old) {
                    distance[to] = Some(next);
                    parent[to] = Some((from, nb.edge));
                }
            }
            indegree[to] -= 1;
            if indegree[to] == 0 {
                ready.push_back(to);
            }
        }
    }
    anyhow::ensure!(
        visited == n,
        "DAG longest path requires an acyclic projection"
    );
    Ok(())
}

fn delta_stepping_i128(
    graph: &Graph,
    weights: &[i128],
    start: usize,
    target: usize,
    distance: &mut [Option<i128>],
    parent: &mut [Option<(usize, usize)>],
    scope: &QueryScope,
) -> Result<()> {
    // Choose an adaptive integer delta based on average positive edge weight.
    let mut sum = 0u128;
    let mut pos_count = 0u128;
    for &w in weights {
        if w > 0 {
            sum = sum.saturating_add(w as u128);
            pos_count += 1;
        }
    }
    let delta: i128 = if pos_count > 0 {
        ((sum / pos_count) as i128).max(1)
    } else {
        1
    };
    let n = distance.len();
    let mut settled_mark = vec![0u32; n];
    let mut mark = 0u32;
    let mut settled_list = Vec::new();
    let mut buckets: BTreeMap<i128, Vec<usize>> = BTreeMap::from([(0, vec![start])]);
    let mut work = 0usize;

    while let Some((bucket, mut pending)) = buckets.pop_first() {
        mark = mark.wrapping_add(1);
        if mark == 0 {
            settled_mark.fill(0);
            mark = 1;
        }
        settled_list.clear();
        // Light phase
        loop {
            for from in pending.drain(..) {
                work += 1;
                if work.is_multiple_of(8192) {
                    scope.check()?;
                }
                let cost = distance[from].unwrap();
                if cost / delta != bucket {
                    continue;
                }
                if settled_mark[from] != mark {
                    settled_mark[from] = mark;
                    settled_list.push(from);
                }
                for nb in graph.neighbors(from) {
                    let w = weights[nb.edge];
                    if w > delta {
                        continue;
                    }
                    let next = cost + w;
                    if distance[nb.vertex].is_none_or(|old| next < old) {
                        distance[nb.vertex] = Some(next);
                        parent[nb.vertex] = Some((from, nb.edge));
                        buckets.entry(next / delta).or_default().push(nb.vertex);
                    }
                }
            }
            let Some(more) = buckets.remove(&bucket) else {
                break;
            };
            pending = more;
        }
        // Heavy phase
        for &from in &settled_list {
            work += 1;
            if work.is_multiple_of(8192) {
                scope.check()?;
            }
            let cost = distance[from].unwrap();
            if cost / delta != bucket {
                continue;
            }
            for nb in graph.neighbors(from) {
                let w = weights[nb.edge];
                if w <= delta {
                    continue;
                }
                let next = cost + w;
                if distance[nb.vertex].is_none_or(|old| next < old) {
                    distance[nb.vertex] = Some(next);
                    parent[nb.vertex] = Some((from, nb.edge));
                    buckets.entry(next / delta).or_default().push(nb.vertex);
                }
            }
        }
        if settled_mark[target] == mark {
            break;
        }
    }
    Ok(())
}

fn find_decimal(
    graph: &Graph,
    weights: &[BigDecimal],
    start: usize,
    target: usize,
    strategy: RouteStrategy,
    scope: &QueryScope,
    budget: &MemoryReservation,
) -> Result<(Vec<Path>, &'static str)> {
    let n = graph.vertices.len();
    budget.try_grow(n.saturating_mul(graph.route_cost_bytes.saturating_mul(2) + 128))?;
    let mut distance = vec![None; n];
    let mut parent = vec![None; n];
    distance[start] = Some(BigDecimal::zero());
    let name = match strategy {
        RouteStrategy::Auto => unreachable!(),
        RouteStrategy::BellmanFord => {
            spfa_decimal(graph, weights, &[start], &mut distance, &mut parent, scope)?;
            "bellman_ford"
        }
        RouteStrategy::Johnson => {
            distance.fill(Some(BigDecimal::zero()));
            let all: Vec<usize> = (0..n).collect();
            spfa_decimal(graph, weights, &all, &mut distance, &mut parent, scope)?;
            let potentials = distance
                .into_iter()
                .map(|cost| cost.expect("all potentials were initialized"))
                .collect::<Vec<_>>();
            let empty = HashSet::new();
            let path = routes::shortest_decimal(
                graph,
                weights,
                start,
                target,
                (&BigDecimal::zero(), &empty, &empty, Some(&potentials)),
                scope,
                budget,
            )?;
            return Ok((path.into_iter().collect(), "johnson"));
        }
        RouteStrategy::DagLongest => {
            dag_decimal(graph, weights, &mut distance, &mut parent, scope)?;
            "dag_longest"
        }
        RouteStrategy::DeltaStepping => {
            delta_stepping_decimal(
                graph,
                weights,
                start,
                target,
                &mut distance,
                &mut parent,
                scope,
                budget,
            )?;
            "delta_stepping"
        }
    };
    let path = match distance[target].take() {
        Some(cost) => vec![routes::path_to(target, cost, &parent)?],
        None => Vec::new(),
    };
    Ok((path, name))
}

fn spfa_decimal(
    graph: &Graph,
    weights: &[BigDecimal],
    seeds: &[usize],
    distance: &mut [Option<BigDecimal>],
    parent: &mut [Option<(usize, usize)>],
    scope: &QueryScope,
) -> Result<()> {
    let n = distance.len();
    let mut queue = VecDeque::with_capacity(seeds.len());
    let mut in_queue = vec![false; n];
    let mut hops = vec![0usize; n];
    for &s in seeds {
        queue.push_back(s);
        in_queue[s] = true;
    }
    let mut work = 0usize;
    while let Some(from) = queue.pop_front() {
        in_queue[from] = false;
        let cost = distance[from].clone().unwrap();
        let next_hops = hops[from] + 1;
        for nb in graph.neighbors(from) {
            work += 1;
            if work.is_multiple_of(4096) {
                scope.check()?;
            }
            let next = &cost + &weights[nb.edge];
            if distance[nb.vertex].as_ref().is_none_or(|old| &next < old) {
                if next_hops >= n {
                    bail!("negative-weight cycle in the route graph");
                }
                hops[nb.vertex] = next_hops;
                distance[nb.vertex] = Some(next);
                parent[nb.vertex] = Some((from, nb.edge));
                if !in_queue[nb.vertex] {
                    in_queue[nb.vertex] = true;
                    queue.push_back(nb.vertex);
                }
            }
        }
    }
    Ok(())
}

fn dag_decimal(
    graph: &Graph,
    weights: &[BigDecimal],
    distance: &mut [Option<BigDecimal>],
    parent: &mut [Option<(usize, usize)>],
    scope: &QueryScope,
) -> Result<()> {
    let n = distance.len();
    let mut indegree = vec![0usize; n];
    for nb in &graph.adj_neighbors {
        indegree[nb.vertex] += 1;
    }
    let mut ready: VecDeque<usize> = indegree
        .iter()
        .enumerate()
        .filter_map(|(v, &d)| (d == 0).then_some(v))
        .collect();
    let mut visited = 0usize;
    while let Some(from) = ready.pop_front() {
        visited += 1;
        if visited.is_multiple_of(4096) {
            scope.check()?;
        }
        let cost = distance[from].clone();
        for nb in graph.neighbors(from) {
            let to = nb.vertex;
            if let Some(cost) = &cost {
                let next = cost + &weights[nb.edge];
                if distance[to].as_ref().is_none_or(|old| &next > old) {
                    distance[to] = Some(next);
                    parent[to] = Some((from, nb.edge));
                }
            }
            indegree[to] -= 1;
            if indegree[to] == 0 {
                ready.push_back(to);
            }
        }
    }
    anyhow::ensure!(
        visited == n,
        "DAG longest path requires an acyclic projection"
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn delta_stepping_decimal(
    graph: &Graph,
    weights: &[BigDecimal],
    start: usize,
    target: usize,
    distance: &mut [Option<BigDecimal>],
    parent: &mut [Option<(usize, usize)>],
    scope: &QueryScope,
    budget: &MemoryReservation,
) -> Result<()> {
    let delta = BigDecimal::from(1);
    let entry_bytes = graph.route_cost_bytes + size_of::<[usize; 8]>();
    let buckets_budget = budget.new_empty();
    buckets_budget.try_grow(entry_bytes)?;
    let mut buckets = BTreeMap::from([(BigDecimal::zero(), vec![start])]);
    let mut settled_mark = vec![0u32; distance.len()];
    let mut mark = 0u32;
    let mut settled_list = Vec::new();
    let mut work = 0usize;
    while let Some((bucket, initial)) = buckets.pop_first() {
        mark = mark.wrapping_add(1);
        if mark == 0 {
            settled_mark.fill(0);
            mark = 1;
        }
        settled_list.clear();
        let mut pending = initial;
        for light in [true, false] {
            if !light {
                pending.extend(settled_list.iter().copied());
            }
            loop {
                for from in pending.drain(..) {
                    if light {
                        buckets_budget.shrink(entry_bytes);
                    }
                    work += 1;
                    if work.is_multiple_of(4096) {
                        scope.check()?;
                    }
                    let cost = distance[from].as_ref().expect("queued distance").clone();
                    if cost.with_scale(0) != bucket {
                        continue;
                    }
                    if light && settled_mark[from] != mark {
                        settled_mark[from] = mark;
                        settled_list.push(from);
                    }
                    for neighbor in graph.neighbors(from) {
                        let weight = &weights[neighbor.edge];
                        if (weight <= &delta) != light {
                            continue;
                        }
                        let next = &cost + weight;
                        if distance[neighbor.vertex]
                            .as_ref()
                            .is_none_or(|old| &next < old)
                        {
                            buckets_budget.try_grow(entry_bytes)?;
                            buckets
                                .entry(next.with_scale(0))
                                .or_default()
                                .push(neighbor.vertex);
                            distance[neighbor.vertex] = Some(next);
                            parent[neighbor.vertex] = Some((from, neighbor.edge));
                        }
                    }
                }
                if !light {
                    break;
                }
                let Some(next) = buckets.remove(&bucket) else {
                    break;
                };
                pending = next;
            }
        }
        if settled_mark[target] == mark {
            break;
        }
    }
    Ok(())
}
