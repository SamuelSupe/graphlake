use std::collections::{HashSet, VecDeque};

use super::{Neighbor, Topology, TraversalKind};
use crate::cypher::paths::Shortest;

pub(super) struct Hit {
    pub(super) vertex: usize,
    pub(super) depth: usize,
    pub(super) edges: Vec<usize>,
    pub(super) vertices: Vec<usize>,
}

pub(super) enum Step {
    Continue,
    Visit { depth: usize, hit: Option<Hit> },
    Done,
}

pub(super) struct Walk(WalkState);

enum WalkState {
    BreadthFirst(BreadthFirst),
    Trails(Trails),
}

impl Walk {
    pub(super) fn new(
        graph: &Topology,
        start: usize,
        target: Target,
        kind: TraversalKind,
        shortest: Option<(Shortest, usize)>,
        track_vertices: bool,
        undirected: bool,
    ) -> Self {
        if let Some(shortest) = shortest {
            return Self(WalkState::BreadthFirst(BreadthFirst::new(
                graph,
                start,
                target,
                Some(shortest),
                track_vertices,
                undirected,
            )));
        }
        Self(match kind {
            TraversalKind::Paths { min_hops } => {
                WalkState::Trails(Trails::new(graph, start, target, min_hops, track_vertices))
            }
            TraversalKind::Reachable | TraversalKind::Shortest { .. } => WalkState::BreadthFirst(
                BreadthFirst::new(graph, start, target, None, false, undirected),
            ),
        })
    }

    pub(super) fn restart(&mut self, graph: &Topology, start: usize) {
        match &mut self.0 {
            WalkState::BreadthFirst(bfs) => bfs.restart(start),
            WalkState::Trails(trails) => {
                if !trails.target.is_empty() {
                    trails.stack.push(Trails::frame(graph, start));
                }
                debug_assert!(trails.path.is_empty());
            }
        }
    }

    pub(super) fn step(&mut self, graph: &Topology, max_hops: usize) -> Step {
        match &mut self.0 {
            WalkState::BreadthFirst(bfs) => bfs.step(graph, max_hops),
            WalkState::Trails(trails) => trails.step(graph, max_hops),
        }
    }
}

#[derive(Clone)]
pub(super) enum Target {
    All,
    Vertex(Option<usize>),
    Set { bits: Vec<u64>, count: usize },
}

impl Target {
    pub(super) fn from_vertices(vertex_count: usize, vertices: &[usize]) -> Self {
        match vertices {
            [] => Self::Vertex(None),
            [v] => Self::Vertex(Some(*v)),
            many => {
                let mut bits = vec![0u64; vertex_count.div_ceil(64)];
                let mut count = 0usize;
                let mut last = 0usize;
                for &v in many {
                    if v < vertex_count {
                        let word = &mut bits[v >> 6];
                        let mask = 1u64 << (v & 63);
                        if (*word & mask) == 0 {
                            *word |= mask;
                            count += 1;
                            last = v;
                        }
                    }
                }
                match count {
                    0 => Self::Vertex(None),
                    1 => Self::Vertex(Some(last)),
                    _ => Self::Set { bits, count },
                }
            }
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        matches!(self, Self::Vertex(None) | Self::Set { count: 0, .. })
    }

    #[inline]
    fn contains(&self, vertex: usize) -> bool {
        match self {
            Self::All => true,
            Self::Vertex(Some(target)) => *target == vertex,
            Self::Vertex(None) => false,
            Self::Set { bits, .. } => {
                let word = vertex >> 6;
                word < bits.len() && (bits[word] & (1u64 << (vertex & 63))) != 0
            }
        }
    }

    #[inline]
    fn count(&self) -> usize {
        match self {
            Self::All => usize::MAX,
            Self::Vertex(Some(_)) => 1,
            Self::Vertex(None) => 0,
            Self::Set { count, .. } => *count,
        }
    }
}

struct BreadthFirst {
    start: usize,
    target: Target,
    remaining_targets: usize,
    queue: VecDeque<(usize, usize)>,
    predecessor: Vec<Option<Neighbor>>,
    touched: Vec<usize>,
    expansion: Option<(usize, usize, std::ops::Range<usize>)>,
    shortest: Option<(Shortest, usize)>,
    ties: Option<Ties>,
    emit: Option<EmitPaths>,
    track_vertices: bool,
    undirected: bool,
    undirected_cycle: Option<UndirectedCycle>,
}

struct UndirectedCycle {
    depths: Vec<usize>,
    /// Up to two distinct root edges (incident to `start`) reaching each vertex at shortest depth.
    /// Used both to detect distinct-branch cycles and to prune same-root subtrees in `EmitPaths`.
    root1: Vec<usize>,
    root2: Vec<usize>,
    best_len: Option<usize>,
    witnesses: Vec<CycleWitness>,
    stream: Option<CycleStream>,
    emitted: bool,
}

struct CycleStream {
    best_len: usize,
    all: bool,
    witnesses: std::vec::IntoIter<CycleWitness>,
    seen_meets: HashSet<usize>,
    active: Option<ActiveCycleWitness>,
}

enum ActiveCycleWitness {
    Odd {
        w: usize,
        edge: usize,
        depth: usize,
        left: EmitPaths,
        cur_left: Option<(Vec<usize>, Vec<usize>)>,
        right: Option<EmitPaths>,
    },
    Even {
        meet: usize,
        depth: usize,
        left: EmitPaths,
        cur_left: Option<(Vec<usize>, Vec<usize>)>,
        right: Option<EmitPaths>,
    },
}

#[derive(Clone, Copy)]
enum CycleWitness {
    SelfLoop {
        edge: usize,
    },
    Odd {
        u: usize,
        w: usize,
        edge: usize,
        depth: usize,
    },
    Even {
        meet: usize,
        u: usize,
        edge: usize,
        depth: usize,
    },
}

impl UndirectedCycle {
    fn new(size: usize, start: usize) -> Self {
        let mut depths = vec![usize::MAX; size];
        let root1 = vec![usize::MAX; size];
        let root2 = vec![usize::MAX; size];
        depths[start] = 0;
        Self {
            depths,
            root1,
            root2,
            best_len: None,
            witnesses: Vec::new(),
            stream: None,
            emitted: false,
        }
    }

    fn reset(&mut self, touched: &[usize], start: usize) {
        for &vertex in touched {
            self.depths[vertex] = usize::MAX;
            self.root1[vertex] = usize::MAX;
            self.root2[vertex] = usize::MAX;
        }
        self.depths[start] = 0;
        self.root1[start] = usize::MAX;
        self.root2[start] = usize::MAX;
        self.best_len = None;
        self.witnesses.clear();
        self.stream = None;
        self.emitted = false;
    }

    #[inline]
    fn add_root(&mut self, vertex: usize, root: usize) {
        if root == usize::MAX {
            return;
        }
        if self.root1[vertex] == usize::MAX {
            self.root1[vertex] = root;
        } else if self.root1[vertex] != root && self.root2[vertex] == usize::MAX {
            self.root2[vertex] = root;
        }
    }

    #[inline]
    fn has_other_root(&self, vertex: usize, forbidden: usize) -> bool {
        let r1 = self.root1[vertex];
        r1 != usize::MAX && (r1 != forbidden || self.root2[vertex] != usize::MAX)
    }

    fn record(&mut self, len: usize, witness: CycleWitness, keep_all: bool) {
        match self.best_len {
            None => {
                self.best_len = Some(len);
                self.witnesses.push(witness);
            }
            Some(best) if len < best => {
                self.best_len = Some(len);
                self.witnesses.clear();
                self.witnesses.push(witness);
            }
            Some(best) if len == best && keep_all => {
                match witness {
                    CycleWitness::SelfLoop { edge }
                        if self.witnesses.iter().any(
                            |w| matches!(w, CycleWitness::SelfLoop { edge: e } if *e == edge),
                        ) =>
                    {
                        return;
                    }
                    CycleWitness::Odd { u, w, edge, .. }
                        if u == w
                            && self.witnesses.iter().any(|existing| {
                                matches!(
                                    existing,
                                    CycleWitness::Odd { u: eu, w: ew, edge: ee, .. }
                                        if *eu == u && *ew == w && *ee == edge
                                )
                            }) =>
                    {
                        return;
                    }
                    _ => {}
                }
                self.witnesses.push(witness);
            }
            _ => {}
        }
    }
}

impl BreadthFirst {
    fn allow_directed_return(
        undirected: bool,
        shortest: Option<(Shortest, usize)>,
        target: &Target,
        start: usize,
    ) -> bool {
        !undirected && matches!(shortest, Some((_, min)) if min >= 1) && target.contains(start)
    }

    fn track_undirected_cycle(
        undirected: bool,
        shortest: Option<(Shortest, usize)>,
        target: &Target,
        start: usize,
    ) -> bool {
        undirected && matches!(shortest, Some((_, min)) if min >= 1) && target.contains(start)
    }

    fn new(
        graph: &Topology,
        start: usize,
        target: Target,
        shortest: Option<(Shortest, usize)>,
        track_vertices: bool,
        undirected: bool,
    ) -> Self {
        let size = graph.keys.num_rows();
        let allow_return = Self::allow_directed_return(undirected, shortest, &target, start);
        let mut predecessor = vec![None; size];
        let mut touched = Vec::new();
        if !allow_return {
            predecessor[start] = Some(Neighbor {
                vertex: start,
                edge: 0,
            });
            touched.push(start);
        }
        let queue = if target.is_empty() {
            VecDeque::new()
        } else {
            VecDeque::from([(start, 0)])
        };
        let track_cycle = Self::track_undirected_cycle(undirected, shortest, &target, start);
        let remaining_targets = target.count();
        Self {
            start,
            target,
            remaining_targets,
            queue,
            predecessor,
            touched,
            expansion: None,
            shortest,
            ties: matches!(shortest, Some((Shortest::All, _))).then(|| {
                let mut depths = vec![usize::MAX; size];
                if !allow_return {
                    depths[start] = 0;
                }
                Ties {
                    depths,
                    parents: vec![Vec::new(); size],
                }
            }),
            emit: None,
            track_vertices,
            undirected,
            undirected_cycle: track_cycle.then(|| UndirectedCycle::new(size, start)),
        }
    }

    fn restart(&mut self, start: usize) {
        let allow_return =
            Self::allow_directed_return(self.undirected, self.shortest, &self.target, start);
        if let Some(cycle) = &mut self.undirected_cycle {
            cycle.reset(&self.touched, start);
        }
        for vertex in self.touched.drain(..) {
            self.predecessor[vertex] = None;
            if let Some(ties) = &mut self.ties {
                ties.depths[vertex] = usize::MAX;
                // Do not retain a different start's predecessor allocations.
                ties.parents[vertex] = Vec::new();
            }
        }
        self.start = start;
        self.remaining_targets = self.target.count();
        self.expansion = None;
        self.emit = None;
        self.queue.clear();
        if !self.target.is_empty() {
            self.queue.push_back((start, 0));
        }
        if !allow_return {
            self.predecessor[start] = Some(Neighbor {
                vertex: start,
                edge: 0,
            });
            self.touched.push(start);
            if let Some(ties) = &mut self.ties {
                ties.depths[start] = 0;
            }
        }
        if Self::track_undirected_cycle(self.undirected, self.shortest, &self.target, start) {
            if self.undirected_cycle.is_none() {
                self.undirected_cycle = Some(UndirectedCycle::new(self.predecessor.len(), start));
            }
        } else {
            self.undirected_cycle = None;
        }
    }

    fn reconstruct_single(&self, target: usize, depth: usize) -> (Vec<usize>, Vec<usize>) {
        let mut edges = Vec::with_capacity(depth);
        let mut vertices = if self.track_vertices {
            let mut v = Vec::with_capacity(depth + 1);
            v.push(target);
            v
        } else {
            Vec::new()
        };
        let mut cursor = target;
        let mut remaining = depth;
        while remaining > 0 {
            let parent = self.predecessor[cursor].expect("BFS predecessor");
            edges.push(parent.edge);
            cursor = parent.vertex;
            if self.track_vertices {
                vertices.push(cursor);
            }
            remaining -= 1;
        }
        edges.reverse();
        vertices.reverse();
        (edges, vertices)
    }

    fn begin_cycle_stream(&mut self) {
        let Some(cycle) = &mut self.undirected_cycle else {
            return;
        };
        if cycle.emitted {
            return;
        }
        cycle.emitted = true;
        let Some(best_len) = cycle.best_len else {
            return;
        };
        let witnesses = std::mem::take(&mut cycle.witnesses);
        cycle.stream = Some(CycleStream {
            best_len,
            all: self.ties.is_some(),
            witnesses: witnesses.into_iter(),
            seen_meets: HashSet::new(),
            active: None,
        });
    }

    fn next_cycle_step(&mut self) -> Option<Step> {
        let mut stream = self.undirected_cycle.as_mut()?.stream.take()?;
        let result = self.advance_cycle_stream(&mut stream);
        if result.is_some()
            && let Some(cycle) = &mut self.undirected_cycle
        {
            cycle.stream = Some(stream);
        }
        result
    }

    fn advance_cycle_stream(&self, stream: &mut CycleStream) -> Option<Step> {
        let cycle = self.undirected_cycle.as_ref()?;
        let best_len = stream.best_len;
        if let Some(active) = stream.active.as_mut() {
            let extra = &self.ties.as_ref().expect("ties").parents;
            match active {
                ActiveCycleWitness::Odd {
                    w,
                    edge,
                    depth,
                    left,
                    cur_left,
                    right,
                } => {
                    if let Some(right_emit) = right.as_mut() {
                        match right_emit.step_pruned(
                            self.start,
                            &self.predecessor,
                            extra,
                            Some(cycle),
                        ) {
                            Some(Step::Visit {
                                hit: Some(rhit), ..
                            }) => {
                                let (le, lv) = cur_left.as_ref().expect("left path");
                                if le.first() == rhit.edges.first()
                                    || le.iter().any(|e| rhit.edges.contains(e))
                                {
                                    return Some(Step::Continue);
                                }
                                let mut edges = Vec::with_capacity(best_len);
                                edges.extend_from_slice(le);
                                edges.push(*edge);
                                edges.extend(rhit.edges.iter().rev().copied());
                                let vertices = if self.track_vertices {
                                    let mut v = Vec::with_capacity(best_len + 1);
                                    v.extend_from_slice(lv);
                                    v.extend(rhit.vertices.iter().rev().copied());
                                    v
                                } else {
                                    Vec::new()
                                };
                                return Some(Step::Visit {
                                    depth: best_len,
                                    hit: Some(Hit {
                                        vertex: self.start,
                                        depth: best_len,
                                        edges,
                                        vertices,
                                    }),
                                });
                            }
                            Some(_) => return Some(Step::Continue),
                            None => {
                                *right = None;
                                *cur_left = None;
                                return Some(Step::Continue);
                            }
                        }
                    }
                    match left.step_pruned(self.start, &self.predecessor, extra, None) {
                        Some(Step::Visit {
                            hit: Some(lhit), ..
                        }) => {
                            let left_root = lhit.edges.first().copied();
                            *cur_left = Some((lhit.edges, lhit.vertices));
                            *right = Some(EmitPaths::new_pruned(
                                *w,
                                *depth,
                                self.track_vertices,
                                left_root,
                            ));
                            return Some(Step::Continue);
                        }
                        Some(_) => return Some(Step::Continue),
                        None => {
                            stream.active = None;
                            return Some(Step::Continue);
                        }
                    }
                }
                ActiveCycleWitness::Even {
                    meet,
                    depth,
                    left,
                    cur_left,
                    right,
                } => {
                    if let Some(right_emit) = right.as_mut() {
                        match right_emit.step_pruned(
                            self.start,
                            &self.predecessor,
                            extra,
                            Some(cycle),
                        ) {
                            Some(Step::Visit {
                                hit: Some(rhit), ..
                            }) => {
                                let (le, lv) = cur_left.as_ref().expect("left path");
                                if le.first() == rhit.edges.first()
                                    || le.iter().any(|e| rhit.edges.contains(e))
                                {
                                    return Some(Step::Continue);
                                }
                                let mut edges = Vec::with_capacity(best_len);
                                edges.extend_from_slice(le);
                                edges.extend(rhit.edges.iter().rev().copied());
                                let vertices = if self.track_vertices {
                                    let mut v = Vec::with_capacity(best_len + 1);
                                    v.extend_from_slice(lv);
                                    // `rhit.vertices` ends with `meet`, which is already the last item of `lv`.
                                    v.extend(rhit.vertices.iter().rev().skip(1).copied());
                                    v
                                } else {
                                    Vec::new()
                                };
                                return Some(Step::Visit {
                                    depth: best_len,
                                    hit: Some(Hit {
                                        vertex: self.start,
                                        depth: best_len,
                                        edges,
                                        vertices,
                                    }),
                                });
                            }
                            Some(_) => return Some(Step::Continue),
                            None => {
                                *right = None;
                                *cur_left = None;
                                return Some(Step::Continue);
                            }
                        }
                    }
                    match left.step_pruned(self.start, &self.predecessor, extra, None) {
                        Some(Step::Visit {
                            hit: Some(lhit), ..
                        }) => {
                            let left_root = lhit.edges.first().copied();
                            *cur_left = Some((lhit.edges, lhit.vertices));
                            *right = Some(EmitPaths::new_pruned(
                                *meet,
                                *depth,
                                self.track_vertices,
                                left_root,
                            ));
                            return Some(Step::Continue);
                        }
                        Some(_) => return Some(Step::Continue),
                        None => {
                            stream.active = None;
                            return Some(Step::Continue);
                        }
                    }
                }
            }
        }

        let witness = stream.witnesses.next()?;
        match witness {
            CycleWitness::SelfLoop { edge } => {
                if !stream.all {
                    stream.witnesses = Vec::new().into_iter();
                }
                let vertices = if self.track_vertices {
                    vec![self.start, self.start]
                } else {
                    Vec::new()
                };
                Some(Step::Visit {
                    depth: best_len,
                    hit: Some(Hit {
                        vertex: self.start,
                        depth: best_len,
                        edges: vec![edge],
                        vertices,
                    }),
                })
            }
            CycleWitness::Odd { u, w, edge, depth } => {
                if !stream.all {
                    let (le, lv) = self.reconstruct_single(u, depth);
                    let (re, rv) = self.reconstruct_single(w, depth);
                    if le.first() == re.first() || le.iter().any(|e| re.contains(e)) {
                        return Some(Step::Continue);
                    }
                    stream.witnesses = Vec::new().into_iter();
                    let mut edges = Vec::with_capacity(best_len);
                    edges.extend_from_slice(&le);
                    edges.push(edge);
                    edges.extend(re.iter().rev().copied());
                    let vertices = if self.track_vertices {
                        let mut v = Vec::with_capacity(best_len + 1);
                        v.extend_from_slice(&lv);
                        v.extend(rv.iter().rev().copied());
                        v
                    } else {
                        Vec::new()
                    };
                    return Some(Step::Visit {
                        depth: best_len,
                        hit: Some(Hit {
                            vertex: self.start,
                            depth: best_len,
                            edges,
                            vertices,
                        }),
                    });
                }
                stream.active = Some(ActiveCycleWitness::Odd {
                    w,
                    edge,
                    depth,
                    left: EmitPaths::new_pruned(u, depth, self.track_vertices, None),
                    cur_left: None,
                    right: None,
                });
                Some(Step::Continue)
            }
            CycleWitness::Even {
                meet,
                u,
                edge,
                depth,
            } => {
                if !stream.all {
                    stream.witnesses = Vec::new().into_iter();
                    let (mut edges, mut vertices) = self.reconstruct_single(meet, depth);
                    let (re, rv) = self.reconstruct_single(u, depth - 1);
                    edges.push(edge);
                    edges.extend(re.iter().rev().copied());
                    if self.track_vertices {
                        vertices.extend(rv.iter().rev().copied());
                    }
                    return Some(Step::Visit {
                        depth: best_len,
                        hit: Some(Hit {
                            vertex: self.start,
                            depth: best_len,
                            edges,
                            vertices,
                        }),
                    });
                }
                if !stream.seen_meets.insert(meet) {
                    return Some(Step::Continue);
                }
                stream.active = Some(ActiveCycleWitness::Even {
                    meet,
                    depth,
                    left: EmitPaths::new_pruned(meet, depth, self.track_vertices, None),
                    cur_left: None,
                    right: None,
                });
                Some(Step::Continue)
            }
        }
    }

    fn step(&mut self, graph: &Topology, max_hops: usize) -> Step {
        if let Some(step) = self.next_cycle_step() {
            return step;
        }
        if let Some(emit) = &mut self.emit {
            match emit.step_pruned(
                self.start,
                &self.predecessor,
                &self.ties.as_ref().expect("ties").parents,
                None,
            ) {
                Some(step) => return step,
                None => self.emit = None,
            }
        }
        if let Some((vertex, depth, range)) = &mut self.expansion {
            if let Some(index) = range.next() {
                let edge = graph.neighbors[index];
                let min_hops = self.shortest.map_or(0, |(_, min)| min);
                let keep_all = self.ties.is_some();
                if let Some(cycle) = &mut self.undirected_cycle {
                    if *depth == 0 && edge.vertex == self.start {
                        if 1 >= min_hops && 1 <= max_hops {
                            cycle.record(1, CycleWitness::SelfLoop { edge: edge.edge }, keep_all);
                        }
                        return Step::Continue;
                    }
                    if edge.vertex != self.start {
                        let parent = Neighbor {
                            vertex: *vertex,
                            edge: edge.edge,
                        };
                        let (my_r1, my_r2) = if *depth == 0 {
                            (edge.edge, usize::MAX)
                        } else {
                            (cycle.root1[*vertex], cycle.root2[*vertex])
                        };
                        if self.predecessor[edge.vertex].is_none() {
                            self.predecessor[edge.vertex] = Some(parent);
                            self.touched.push(edge.vertex);
                            cycle.depths[edge.vertex] = *depth + 1;
                            cycle.add_root(edge.vertex, my_r1);
                            cycle.add_root(edge.vertex, my_r2);
                            if let Some(ties) = &mut self.ties {
                                ties.depths[edge.vertex] = *depth + 1;
                            }
                            self.queue.push_back((edge.vertex, *depth + 1));
                        } else {
                            let w_depth = cycle.depths[edge.vertex];
                            if w_depth == *depth + 1 {
                                let w_r1 = cycle.root1[edge.vertex];
                                let w_r2 = cycle.root2[edge.vertex];
                                let roots_differ = if keep_all {
                                    my_r1 != w_r1 || my_r2 != usize::MAX || w_r2 != usize::MAX
                                } else {
                                    my_r1 != w_r1
                                };
                                if let Some(ties) = &mut self.ties {
                                    ties.parents[edge.vertex].push(parent);
                                    cycle.add_root(edge.vertex, my_r1);
                                    cycle.add_root(edge.vertex, my_r2);
                                }
                                let len = 2 * (*depth + 1);
                                if len >= min_hops && len <= max_hops && roots_differ {
                                    cycle.record(
                                        len,
                                        CycleWitness::Even {
                                            meet: edge.vertex,
                                            u: *vertex,
                                            edge: edge.edge,
                                            depth: *depth + 1,
                                        },
                                        keep_all,
                                    );
                                }
                            } else if *depth >= 1 && w_depth == *depth {
                                let w_r1 = cycle.root1[edge.vertex];
                                let w_r2 = cycle.root2[edge.vertex];
                                let roots_differ = if keep_all {
                                    my_r1 != w_r1 || my_r2 != usize::MAX || w_r2 != usize::MAX
                                } else {
                                    my_r1 != w_r1
                                };
                                let len = 2 * (*depth) + 1;
                                if len >= min_hops && len <= max_hops && roots_differ {
                                    cycle.record(
                                        len,
                                        CycleWitness::Odd {
                                            u: *vertex,
                                            w: edge.vertex,
                                            edge: edge.edge,
                                            depth: *depth,
                                        },
                                        keep_all,
                                    );
                                }
                            }
                        }
                    }
                    return Step::Continue;
                }
                if edge.vertex == self.start && *depth + 1 < min_hops {
                    return Step::Continue;
                }
                let parent = Neighbor {
                    vertex: *vertex,
                    edge: edge.edge,
                };
                if self.predecessor[edge.vertex].is_none() {
                    self.predecessor[edge.vertex] = Some(parent);
                    self.touched.push(edge.vertex);
                    if let Some(ties) = &mut self.ties {
                        ties.depths[edge.vertex] = *depth + 1;
                    }
                    self.queue.push_back((edge.vertex, *depth + 1));
                } else if let Some(ties) = &mut self.ties
                    && ties.depths[edge.vertex] == *depth + 1
                {
                    ties.parents[edge.vertex].push(parent);
                }
                return Step::Continue;
            }
            self.expansion = None;
        }
        let Some((vertex, depth)) = self.queue.pop_front() else {
            if self
                .undirected_cycle
                .as_ref()
                .is_some_and(|c| !c.emitted && c.best_len.is_some())
            {
                self.begin_cycle_stream();
                if let Some(step) = self.next_cycle_step() {
                    return step;
                }
            }
            return Step::Done;
        };
        if self.remaining_targets == 1
            && let Some(cycle) = &self.undirected_cycle
            && (2 * depth + 1 > max_hops || cycle.best_len.is_some_and(|best| 2 * depth + 1 > best))
        {
            self.queue.clear();
            self.begin_cycle_stream();
            return self.next_cycle_step().unwrap_or(Step::Done);
        }
        let meets_min = self.shortest.is_none_or(|(_, min)| depth >= min);
        let is_target = self.target.contains(vertex);
        let eligible = is_target && meets_min;
        let settles_target = is_target
            && (depth > 0
                || (self.undirected_cycle.is_none()
                    && !Self::allow_directed_return(
                        self.undirected,
                        self.shortest,
                        &self.target,
                        self.start,
                    )));
        if settles_target && self.remaining_targets != usize::MAX {
            self.remaining_targets = self.remaining_targets.saturating_sub(1);
        }
        let stop_bfs = settles_target && self.remaining_targets == 0;
        if stop_bfs {
            self.queue.clear();
        } else if depth < max_hops && !(depth > 0 && vertex == self.start) {
            self.expansion = Some((
                vertex,
                depth,
                graph.offsets[vertex]..graph.offsets[vertex + 1],
            ));
        }
        if !eligible {
            return Step::Visit { depth, hit: None };
        }
        if self.ties.is_some() {
            self.emit = Some(EmitPaths::new_pruned(
                vertex,
                depth,
                self.track_vertices,
                None,
            ));
            return Step::Continue;
        }
        let (edges, vertices) =
            if self.shortest.is_some() || matches!(self.target, Target::Vertex(Some(_))) {
                self.reconstruct_single(vertex, depth)
            } else {
                (
                    Vec::new(),
                    if self.track_vertices {
                        vec![vertex]
                    } else {
                        Vec::new()
                    },
                )
            };
        Step::Visit {
            depth,
            hit: Some(Hit {
                vertex,
                depth,
                edges,
                vertices,
            }),
        }
    }
}

struct Ties {
    depths: Vec<usize>,
    parents: Vec<Vec<Neighbor>>,
}

struct EmitPaths {
    vertex: usize,
    depth: usize,
    stack: Vec<(usize, usize)>,
    edges: Vec<usize>,
    track_vertices: bool,
    forbidden_root: Option<usize>,
}

impl EmitPaths {
    fn new_pruned(
        vertex: usize,
        depth: usize,
        track_vertices: bool,
        forbidden_root: Option<usize>,
    ) -> Self {
        Self {
            vertex,
            depth,
            stack: vec![(vertex, 0)],
            edges: Vec::with_capacity(depth),
            track_vertices,
            forbidden_root,
        }
    }

    fn step_pruned(
        &mut self,
        start: usize,
        first: &[Option<Neighbor>],
        extra: &[Vec<Neighbor>],
        cycle: Option<&UndirectedCycle>,
    ) -> Option<Step> {
        let (vertex, index) = self.stack.last_mut()?;
        if *vertex == start && self.edges.len() == self.depth {
            let hit = Hit {
                vertex: self.vertex,
                depth: self.depth,
                edges: self.edges.iter().rev().copied().collect(),
                vertices: if self.track_vertices {
                    self.stack.iter().rev().map(|(vertex, _)| *vertex).collect()
                } else {
                    Vec::new()
                },
            };
            self.stack.pop();
            self.edges.pop();
            return Some(Step::Visit {
                depth: self.depth,
                hit: Some(hit),
            });
        }
        let next = if *index == 0 {
            first[*vertex]
        } else {
            extra[*vertex].get(*index - 1).copied()
        };
        if let Some(parent) = next {
            *index += 1;
            if let Some(forbidden) = self.forbidden_root {
                let allowed = if parent.vertex == start {
                    parent.edge != forbidden
                } else {
                    cycle.is_none_or(|c| c.has_other_root(parent.vertex, forbidden))
                };
                if !allowed {
                    return Some(Step::Continue);
                }
            }
            self.stack.push((parent.vertex, 0));
            self.edges.push(parent.edge);
        } else {
            self.stack.pop();
            self.edges.pop();
        }
        Some(Step::Continue)
    }
}

struct Trails {
    stack: Vec<TrailFrame>,
    path: Vec<usize>,
    used_bits: Vec<u64>,
    target: Target,
    min_hops: usize,
    track_vertices: bool,
}

struct TrailFrame {
    vertex: usize,
    range: std::ops::Range<usize>,
    visited: bool,
}

impl Trails {
    fn new(
        graph: &Topology,
        start: usize,
        target: Target,
        min_hops: usize,
        track_vertices: bool,
    ) -> Self {
        let stack = if target.is_empty() {
            Vec::new()
        } else {
            vec![Self::frame(graph, start)]
        };
        Self {
            stack,
            path: Vec::new(),
            used_bits: Vec::new(),
            target,
            min_hops,
            track_vertices,
        }
    }

    fn frame(graph: &Topology, vertex: usize) -> TrailFrame {
        TrailFrame {
            vertex,
            range: graph.offsets[vertex]..graph.offsets[vertex + 1],
            visited: false,
        }
    }

    fn step(&mut self, graph: &Topology, max_hops: usize) -> Step {
        let Some(frame) = self.stack.last_mut() else {
            return Step::Done;
        };
        let depth = self.path.len();
        if !frame.visited {
            frame.visited = true;
            let vertex = frame.vertex;
            let hit = (depth >= self.min_hops && self.target.contains(vertex)).then(|| Hit {
                vertex,
                depth,
                edges: self.path.clone(),
                vertices: if self.track_vertices {
                    self.stack.iter().map(|frame| frame.vertex).collect()
                } else {
                    Vec::new()
                },
            });
            return Step::Visit { depth, hit };
        }
        if depth < max_hops
            && let Some(index) = frame.range.next()
        {
            let edge = graph.neighbors[index];
            let fresh = if max_hops <= 24 {
                !self.path.contains(&edge.edge)
            } else {
                let word = edge.edge >> 6;
                let mask = 1u64 << (edge.edge & 63);
                if word >= self.used_bits.len() {
                    self.used_bits.resize(word + 1, 0);
                }
                let seen = (self.used_bits[word] & mask) != 0;
                if !seen {
                    self.used_bits[word] |= mask;
                }
                !seen
            };
            if fresh {
                self.path.push(edge.edge);
                self.stack.push(Self::frame(graph, edge.vertex));
            }
            return Step::Continue;
        }
        self.stack.pop();
        if let Some(edge) = self.path.pop()
            && !self.used_bits.is_empty()
        {
            self.used_bits[edge >> 6] &= !(1u64 << (edge & 63));
        }
        Step::Continue
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::{
        array::{Int64Array, RecordBatch},
        datatypes::{DataType, Field, Schema},
    };
    use std::sync::Arc;

    fn build_topology(n: usize, edges: &[(usize, usize)], undirected: bool) -> Topology {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let keys = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(0..n as i64))],
        )
        .unwrap();
        let identities = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from_iter_values(
                0..edges.len() as i64,
            ))],
        )
        .unwrap();
        let mut adj = vec![Vec::new(); n];
        for (edge_id, &(u, v)) in edges.iter().enumerate() {
            adj[u].push(Neighbor {
                vertex: v,
                edge: edge_id,
            });
            if undirected && u != v {
                adj[v].push(Neighbor {
                    vertex: u,
                    edge: edge_id,
                });
            }
        }
        let mut offsets = Vec::with_capacity(n + 1);
        let mut neighbors = Vec::new();
        offsets.push(0);
        for list in adj {
            neighbors.extend(list);
            offsets.push(neighbors.len());
        }
        Topology::from_parts(keys, identities, offsets, neighbors, None)
    }

    #[test]
    fn undirected_all_shortest_cycles_streams_diamond_chain_without_blowup() {
        // Construct start=0 connected to:
        // - Left branch: single bridge edge 0 -- d0 followed by 10 chained diamonds
        //   (length 2*diamonds + 1 = 21, 2^10 = 1024 shortest paths to `meet`, all sharing root edge 0--d0)
        // - Right branch: single simple path of length 2*diamonds + 1 = 21 to the same `meet`
        // Shortest edge-unique cycles from 0 to 0 have length 4*diamonds + 2 = 42, exact count 2 * 1024 = 2048.
        // Without root-pruning in EmitPaths, enumerating left x left pairs would inspect 1024^2 = 1M pairs.
        let diamonds = 10usize;
        let mut edges = Vec::new();
        let d0 = 1usize;
        edges.push((0, d0));
        let mut next_v = 2usize;
        let mut cur = d0;
        for _ in 0..diamonds {
            let a = next_v;
            let b = next_v + 1;
            let c = next_v + 2;
            next_v += 3;
            edges.push((cur, a));
            edges.push((cur, b));
            edges.push((a, c));
            edges.push((b, c));
            cur = c;
        }
        let meet = cur;
        let mut rcur = 0usize;
        for _ in 0..(2 * diamonds) {
            let v = next_v;
            next_v += 1;
            edges.push((rcur, v));
            rcur = v;
        }
        edges.push((rcur, meet));

        let cycle_len = 4 * diamonds + 2;
        let graph = build_topology(next_v, &edges, true);
        let mut walk = Walk::new(
            &graph,
            0,
            Target::Vertex(Some(0)),
            TraversalKind::Paths { min_hops: 1 },
            Some((Shortest::All, 1)),
            true,
            true,
        );
        let mut seen = HashSet::new();
        let mut steps = 0usize;
        loop {
            steps += 1;
            match walk.step(&graph, 60) {
                Step::Done => break,
                Step::Continue => {}
                Step::Visit { hit: Some(hit), .. } => {
                    assert_eq!(hit.vertex, 0);
                    assert_eq!(hit.depth, cycle_len);
                    assert_eq!(hit.edges.len(), cycle_len);
                    assert_eq!(hit.vertices.len(), cycle_len + 1);
                    assert_eq!(hit.vertices[0], 0);
                    assert_eq!(*hit.vertices.last().unwrap(), 0);
                    assert!(seen.insert(hit.edges), "duplicate undirected cycle emitted");
                }
                Step::Visit { hit: None, .. } => {}
            }
        }
        let expected = 2 * (1usize << diamonds);
        assert_eq!(seen.len(), expected);
        // Linear in output size (each emitted cycle takes O(depth) EmitPaths steps),
        // strictly below the O(P^2) = 1,048,576 quadratic blowup.
        assert!(
            steps < 300_000,
            "root pruning failed to prevent quadratic blowup: {steps} steps"
        );
    }

    #[test]
    fn target_vertex_and_set_stop_bfs_early_and_filter_trails() {
        // Chain 0 -> 1 -> 2 -> 3 -> 4 -> 5 plus parallel path 0 -> 6 -> 2 (tied shortest to 2).
        let edges = vec![(0, 1), (1, 2), (2, 3), (3, 4), (4, 5), (0, 6), (6, 2)];
        let graph = build_topology(7, &edges, false);

        // Single target at depth 2 with Shortest::All emits both tied paths and stops at depth 2.
        let mut walk = Walk::new(
            &graph,
            0,
            Target::Vertex(Some(2)),
            TraversalKind::Paths { min_hops: 1 },
            Some((Shortest::All, 1)),
            true,
            false,
        );
        let mut hits = Vec::new();
        let mut max_visited_depth = 0usize;
        loop {
            match walk.step(&graph, 10) {
                Step::Done => break,
                Step::Continue => {}
                Step::Visit { depth, hit } => {
                    max_visited_depth = max_visited_depth.max(depth);
                    if let Some(hit) = hit {
                        hits.push(hit.vertices);
                    }
                }
            }
        }
        assert_eq!(max_visited_depth, 2, "BFS must stop once target is settled");
        hits.sort();
        assert_eq!(hits, vec![vec![0, 1, 2], vec![0, 6, 2]]);

        // Multi-target Target::Set {2, 3} settles both and stops at depth 3 (never visits 4 or 5).
        let mut walk = Walk::new(
            &graph,
            0,
            Target::from_vertices(7, &[2, 3, 2]),
            TraversalKind::Paths { min_hops: 1 },
            Some((Shortest::One, 1)),
            false,
            false,
        );
        let mut found = Vec::new();
        let mut max_depth = 0usize;
        loop {
            match walk.step(&graph, 10) {
                Step::Done => break,
                Step::Continue => {}
                Step::Visit { depth, hit } => {
                    max_depth = max_depth.max(depth);
                    if let Some(hit) = hit {
                        found.push((hit.vertex, hit.depth));
                    }
                }
            }
        }
        assert_eq!(max_depth, 3);
        assert_eq!(found, vec![(2, 2), (3, 3)]);

        // Trails filters hits to Target::Set {2, 4} and skips non-targets; empty target stops immediately.
        let mut trails = Walk::new(
            &graph,
            0,
            Target::from_vertices(7, &[2, 4]),
            TraversalKind::Paths { min_hops: 1 },
            None,
            false,
            false,
        );
        let mut trail_targets = Vec::new();
        loop {
            match trails.step(&graph, 5) {
                Step::Done => break,
                Step::Continue => {}
                Step::Visit { hit: Some(hit), .. } => trail_targets.push(hit.vertex),
                Step::Visit { hit: None, .. } => {}
            }
        }
        trail_targets.sort();
        assert_eq!(trail_targets, vec![2, 2, 4, 4]);

        let mut empty = Walk::new(
            &graph,
            0,
            Target::from_vertices(7, &[]),
            TraversalKind::Paths { min_hops: 1 },
            None,
            false,
            false,
        );
        assert!(matches!(empty.step(&graph, 5), Step::Done));
    }
}
