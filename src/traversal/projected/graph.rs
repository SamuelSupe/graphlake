use std::{
    collections::{BTreeMap, BTreeSet},
    mem::size_of,
    sync::Arc,
};

use ahash::{AHashMap, AHashSet};
use anyhow::{Context, Result, ensure};
use bigdecimal::{BigDecimal, Signed};
use datafusion::{
    arrow::{
        array::{
            Array, ArrayRef, AsArray, Float64Array, Int64Array,
            types::{
                Decimal32Type, Decimal64Type, Decimal128Type, Int8Type, Int16Type, Int32Type,
                Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
            },
        },
        datatypes::{DataType, SchemaRef},
        row::RowConverter,
    },
    common::TableReference,
    execution::memory_pool::MemoryReservation,
    prelude::SessionContext,
};
use futures::TryStreamExt;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::traversal::{
    Direction,
    topology::{Neighbor, coerce_key, encode_coerced_key, row_converter},
};
use crate::{
    Catalog, ScalarValue,
    catalog::{ident, qualified},
    engine::QueryScope,
};

use super::{GraphProjection, VertexKey};

pub(super) struct Identity {
    pub(super) label: Arc<str>,
    pub(super) key: Vec<String>,
}

pub(super) struct Link {
    pub(super) from: usize,
    pub(super) to: usize,
    pub(super) weight: f64,
}

pub(super) enum RouteWeights {
    FixedI128 { scale: i64, weights: Vec<i128> },
    Decimal(Vec<BigDecimal>),
}

impl Default for RouteWeights {
    fn default() -> Self {
        Self::FixedI128 {
            scale: 0,
            weights: Vec::new(),
        }
    }
}

impl RouteWeights {
    pub(super) fn to_decimal(value: i128, scale: i64) -> BigDecimal {
        BigDecimal::from((value, scale))
    }
}

#[derive(Default)]
pub(super) struct Graph {
    pub(super) vertices: Vec<Identity>,
    pub(super) links: Vec<Link>,
    pub(super) edge_count: usize,
    pub(super) adj_offsets: Vec<usize>,
    pub(super) adj_neighbors: Vec<Neighbor>,
    pub(super) adj_weights: Vec<f64>,
    pub(super) unweighted: bool,
    pub(super) route_weights: RouteWeights,
    pub(super) route_cost_bytes: usize,
    route_edge_batches: Vec<(Arc<str>, RecordBatch)>,
    route_edge_locs: Vec<(u32, u32)>,
    indexes: BTreeMap<String, Index>,
}

use datafusion::arrow::array::RecordBatch;

pub(super) enum GraphRead {
    Edges,
    Adjacency,
    Routes { signed: bool },
}

enum KeyMap {
    Int64(FxHashMap<i64, usize>),
    Bytes {
        converter: RowConverter,
        ids: AHashMap<Box<[u8]>, usize>,
    },
}

struct Index {
    schema: SchemaRef,
    map: KeyMap,
}

enum EdgeKeySet {
    Int64(FxHashSet<i64>),
    Bytes {
        converter: RowConverter,
        seen: AHashSet<Box<[u8]>>,
    },
}

pub(super) struct Labels {
    pub(super) nodes: BTreeSet<String>,
    pub(super) edges: BTreeSet<String>,
}

impl Labels {
    pub(super) fn new(catalog: &Catalog, projection: &GraphProjection) -> Result<Self> {
        let mut nodes: BTreeSet<_> = projection.nodes.iter().cloned().collect();
        let edges: BTreeSet<_> = projection.edges.iter().cloned().collect();
        ensure!(
            !edges.is_empty() || !nodes.is_empty(),
            "select at least one node or edge label"
        );
        for node in &nodes {
            ensure!(
                catalog.nodes.contains_key(node),
                "unknown projected node {node}"
            );
        }
        for name in &edges {
            let edge = catalog
                .edges
                .get(name)
                .with_context(|| format!("unknown projected edge {name}"))?;
            nodes.extend([edge.from.node.clone(), edge.to.node.clone()]);
            if let Some(weight) = &projection.weight {
                ensure!(
                    edge.properties.contains(weight) || edge.key.contains(weight),
                    "projected edge {name} has no mapped weight column {weight}"
                );
            }
        }
        Ok(Self { nodes, edges })
    }

    pub(super) fn all(&self) -> BTreeSet<String> {
        self.nodes.union(&self.edges).cloned().collect()
    }
}

struct RouteWeightAcc {
    scale: i64,
    fixed: Option<(Vec<i128>, u128)>,
    decimals: Vec<BigDecimal>,
    largest_integer_bits: u64,
    largest_scale: i64,
}

impl RouteWeightAcc {
    fn new() -> Self {
        Self {
            scale: 0,
            fixed: Some((Vec::new(), 0)),
            decimals: Vec::new(),
            largest_integer_bits: 0,
            largest_scale: 0,
        }
    }

    fn promote_to_decimal(&mut self) {
        if let Some((weights, _)) = self.fixed.take() {
            let scale = self.scale;
            self.decimals.reserve(weights.len());
            for w in weights {
                let d = BigDecimal::from((w, scale));
                let (coeff, sc) = d.as_bigint_and_scale();
                let bits = coeff.bits();
                self.largest_integer_bits = self
                    .largest_integer_bits
                    .max(bits + (-sc).max(0) as u64 * 4);
                self.largest_scale = self.largest_scale.max(sc);
                self.decimals.push(d);
            }
        }
    }

    fn push_fixed(&mut self, value: i128, scale: i64) {
        if let Some((weights, abs_sum)) = &mut self.fixed {
            let (v_scaled, ok) = if weights.is_empty() {
                self.scale = scale;
                (value, true)
            } else if scale == self.scale {
                (value, true)
            } else if scale < self.scale {
                let diff = (self.scale - scale) as u32;
                match 10_i128.checked_pow(diff).and_then(|f| value.checked_mul(f)) {
                    Some(v) => (v, true),
                    None => (0, false),
                }
            } else {
                let diff = (scale - self.scale) as u32;
                if let Some(factor) = 10_i128.checked_pow(diff)
                    && let Some(new_sum) = abs_sum.checked_mul(factor as u128)
                    && new_sum <= (i128::MAX as u128) / 8
                {
                    // The sum bounds every weight. Check it before changing any
                    // weight so decimal fallback can still use the original scale.
                    for w in weights.iter_mut() {
                        *w *= factor;
                    }
                    *abs_sum = new_sum;
                    self.scale = scale;
                    (value, true)
                } else {
                    (0, false)
                }
            };
            if ok {
                let mag = v_scaled.unsigned_abs();
                if let Some(new_sum) = abs_sum.checked_add(mag)
                    && new_sum <= (i128::MAX as u128) / 8
                {
                    *abs_sum = new_sum;
                    weights.push(v_scaled);
                    self.largest_scale = self.largest_scale.max(self.scale);
                    return;
                }
            }
            self.promote_to_decimal();
        }
        let d = BigDecimal::from((value, scale));
        self.push_decimal_inner(d);
    }

    fn push_decimal(&mut self, value: BigDecimal) {
        self.promote_to_decimal();
        self.push_decimal_inner(value);
    }

    fn push_decimal_inner(&mut self, value: BigDecimal) {
        let (coefficient, scale) = value.as_bigint_and_scale();
        let bits = coefficient.bits();
        self.largest_integer_bits = self
            .largest_integer_bits
            .max(bits + (-scale).max(0) as u64 * 4);
        self.largest_scale = self.largest_scale.max(scale);
        self.decimals.push(value);
    }

    fn finish(self) -> (RouteWeights, usize) {
        match self.fixed {
            Some((weights, _)) => (
                RouteWeights::FixedI128 {
                    scale: self.scale,
                    weights,
                },
                size_of::<i128>(),
            ),
            None => (
                RouteWeights::Decimal(self.decimals),
                64 + (self.largest_integer_bits + self.largest_scale.max(0) as u64 * 4 + 64)
                    .div_ceil(8) as usize,
            ),
        }
    }
}

impl Graph {
    #[inline]
    pub(super) fn neighbors(&self, vertex: usize) -> &[Neighbor] {
        &self.adj_neighbors[self.adj_offsets[vertex]..self.adj_offsets[vertex + 1]]
    }

    #[inline]
    pub(super) fn neighbor_weights(&self, vertex: usize) -> &[f64] {
        &self.adj_weights[self.adj_offsets[vertex]..self.adj_offsets[vertex + 1]]
    }

    pub(super) fn route_edge_identity(&self, edge: usize) -> Result<Identity> {
        let (batch_idx, row_idx) = self.route_edge_locs[edge];
        let (label, batch) = &self.route_edge_batches[batch_idx as usize];
        let mut buf = itoa::Buffer::new();
        let key = key_text_fast(batch.columns(), row_idx as usize, &mut buf)?;
        Ok(Identity {
            label: Arc::clone(label),
            key,
        })
    }

    pub(super) async fn read(
        catalog: &Catalog,
        projection: &GraphProjection,
        labels: &Labels,
        context: &SessionContext,
        scope: &QueryScope,
        budget: &MemoryReservation,
        read: GraphRead,
    ) -> Result<Self> {
        let routes = matches!(read, GraphRead::Routes { .. });
        let needs_adjacency = !matches!(read, GraphRead::Edges);
        let transient_ids = budget.new_empty();
        let mut vertices = Vec::new();
        let mut indexes = BTreeMap::new();
        let mut int_buf = itoa::Buffer::new();

        for name in &labels.nodes {
            let label: Arc<str> = Arc::from(name.as_str());
            let columns = catalog.nodes[name]
                .key
                .iter()
                .map(|key| qualified("v", key))
                .collect::<Vec<_>>()
                .join(", ");
            let mut rows = context
                .sql(&format!(
                    "SELECT {columns} FROM {} AS v ORDER BY {columns}",
                    ident(name)
                ))
                .await?
                .execute_stream()
                .await?;
            let schema = rows.schema();
            let single_int64 =
                schema.fields().len() == 1 && *schema.field(0).data_type() == DataType::Int64;
            let mut map = if single_int64 {
                KeyMap::Int64(FxHashMap::default())
            } else {
                KeyMap::Bytes {
                    converter: row_converter(&schema)?,
                    ids: AHashMap::new(),
                }
            };
            while let Some(batch) = rows.try_next().await? {
                scope.check()?;
                let n_rows = batch.num_rows();
                if n_rows == 0 {
                    continue;
                }
                for col in batch.columns() {
                    ensure!(
                        col.null_count() == 0,
                        "projected business keys must be non-NULL"
                    );
                }
                let mut batch_identity_bytes = 0usize;
                match &mut map {
                    KeyMap::Int64(ids) => {
                        let col = batch.column(0).as_primitive::<Int64Type>();
                        let index_bytes = n_rows.saturating_mul(32);
                        if routes {
                            budget.try_grow(index_bytes)?;
                        } else {
                            transient_ids.try_grow(index_bytes)?;
                        }
                        ids.reserve(n_rows);
                        vertices.reserve(n_rows);
                        for &val in col.values() {
                            let s = int_buf.format(val).to_owned();
                            batch_identity_bytes = batch_identity_bytes
                                .saturating_add(s.capacity() + size_of::<String>() + 64);
                            ensure!(
                                ids.insert(val, vertices.len()).is_none(),
                                "duplicate business key in {name}"
                            );
                            vertices.push(Identity {
                                label: Arc::clone(&label),
                                key: vec![s],
                            });
                        }
                    }
                    KeyMap::Bytes { converter, ids } => {
                        let encoded = converter.convert_columns(batch.columns())?;
                        let index_bytes = encoded.size().saturating_add(n_rows.saturating_mul(64));
                        if routes {
                            budget.try_grow(index_bytes)?;
                        } else {
                            transient_ids.try_grow(index_bytes)?;
                        }
                        ids.reserve(n_rows);
                        vertices.reserve(n_rows);
                        for (i, row) in encoded.iter().enumerate() {
                            let key = key_text_fast(batch.columns(), i, &mut int_buf)?;
                            batch_identity_bytes = batch_identity_bytes
                                .saturating_add(identity_bytes(&key).saturating_add(64));
                            ensure!(
                                ids.insert(row.data().into(), vertices.len()).is_none(),
                                "duplicate business key in {name}"
                            );
                            vertices.push(Identity {
                                label: Arc::clone(&label),
                                key,
                            });
                        }
                    }
                }
                budget.try_grow(batch_identity_bytes)?;
            }
            indexes.insert(name.clone(), Index { schema, map });
        }

        let n_vertices = vertices.len();
        let mut links = Vec::new();
        let mut raw_arcs: Vec<(usize, Neighbor, f64)> = Vec::new();
        let mut edge_count = 0usize;
        let mut route_acc = RouteWeightAcc::new();
        let mut route_edge_batches = Vec::new();
        let mut route_edge_locs = Vec::new();
        let mut all_unit_weights = projection.weight.is_none();

        for name in &labels.edges {
            let label: Arc<str> = Arc::from(name.as_str());
            let edge = &catalog.edges[name];
            let from_index = &indexes[&edge.from.node];
            let to_index = &indexes[&edge.to.node];
            let from = edge.from.columns.iter().map(|key| qualified("e", key));
            let to = edge.to.columns.iter().map(|key| qualified("e", key));
            let identity = edge.identity();
            let keys = identity
                .iter()
                .map(|key| qualified("e", key))
                .collect::<Vec<_>>();
            let weight_expr = if let Some(field) = &projection.weight {
                let table = context.table(TableReference::bare(name.as_str())).await?;
                let kind = table
                    .schema()
                    .field_with_unqualified_name(field)?
                    .data_type();
                let kind = match kind {
                    DataType::Dictionary(_, values) => values.as_ref(),
                    kind => kind,
                };
                ensure!(
                    kind.is_numeric(),
                    "edge {name} weight {field} must be numeric"
                );
                qualified("e", field)
            } else {
                "1".into()
            };
            let weight_sql = if routes {
                weight_expr
            } else {
                format!("CAST({weight_expr} AS DOUBLE)")
            };
            let columns = from
                .chain(to)
                .chain(keys.iter().cloned())
                .enumerate()
                .map(|(i, col)| format!("{col} AS __graphlake_project_{i}"))
                .collect::<Vec<_>>();
            let sql = if routes {
                let order = keys.join(", ");
                format!(
                    "SELECT {}, {weight_sql} AS __graphlake_weight FROM {} AS e ORDER BY {order}",
                    columns.join(", "),
                    ident(name)
                )
            } else {
                format!(
                    "SELECT {}, {weight_sql} AS __graphlake_weight FROM {} AS e",
                    columns.join(", "),
                    ident(name)
                )
            };
            let mut rows = context.sql(&sql).await?.execute_stream().await?;
            let from_width = edge.from.columns.len();
            let to_width = from_width + edge.to.columns.len();
            let id_width = to_width + identity.len();
            let id_schema = Arc::new(
                rows.schema()
                    .project(&(to_width..id_width).collect::<Vec<_>>())?,
            );
            let single_int64_id =
                id_schema.fields().len() == 1 && *id_schema.field(0).data_type() == DataType::Int64;
            let mut id_converter = if routes {
                Some(row_converter(&id_schema)?)
            } else {
                None
            };
            let mut previous_id = Vec::new();
            let mut edge_seen = if routes {
                None
            } else if single_int64_id {
                Some(EdgeKeySet::Int64(FxHashSet::default()))
            } else {
                Some(EdgeKeySet::Bytes {
                    converter: row_converter(&id_schema)?,
                    seen: AHashSet::new(),
                })
            };
            let edge_seen_budget = budget.new_empty();

            while let Some(batch) = rows.try_next().await? {
                scope.check()?;
                let n_rows = batch.num_rows();
                if n_rows == 0 {
                    continue;
                }
                let cols = batch.columns();

                // Validate edge key uniqueness.
                if let Some(conv) = &mut id_converter {
                    let edge_ids = conv.convert_columns(&cols[to_width..id_width])?;
                    for id in edge_ids.iter() {
                        ensure!(
                            previous_id.as_slice() != id.data(),
                            "duplicate business key in edge {name}"
                        );
                        previous_id.clear();
                        previous_id.extend_from_slice(id.data());
                    }
                } else if let Some(seen) = &mut edge_seen {
                    match seen {
                        EdgeKeySet::Int64(set) => {
                            let id_col = cols[to_width].as_primitive::<Int64Type>();
                            ensure!(
                                id_col.null_count() == 0,
                                "projected business keys must be non-NULL"
                            );
                            edge_seen_budget.try_grow(n_rows.saturating_mul(16))?;
                            set.reserve(n_rows);
                            for &v in id_col.values() {
                                ensure!(set.insert(v), "duplicate business key in edge {name}");
                            }
                        }
                        EdgeKeySet::Bytes { converter, seen } => {
                            let edge_ids = converter.convert_columns(&cols[to_width..id_width])?;
                            edge_seen_budget.try_grow(
                                edge_ids.size().saturating_add(n_rows.saturating_mul(48)),
                            )?;
                            seen.reserve(n_rows);
                            for id in edge_ids.iter() {
                                ensure!(
                                    seen.insert(id.data().into()),
                                    "duplicate business key in edge {name}"
                                );
                            }
                        }
                    }
                }

                // Resolve endpoint vertex IDs in bulk.
                let from_ids = resolve_endpoints(from_index, &cols[..from_width], n_rows)?;
                let to_ids = resolve_endpoints(to_index, &cols[from_width..to_width], n_rows)?;

                if let GraphRead::Routes { signed } = read {
                    for col in &cols[to_width..id_width] {
                        ensure!(
                            col.null_count() == 0,
                            "projected business keys must be non-NULL"
                        );
                    }
                    let id_batch = RecordBatch::try_new(
                        Arc::clone(&id_schema),
                        cols[to_width..id_width].to_vec(),
                    )?;
                    let batch_idx = route_edge_batches.len() as u32;
                    let weight_col = &cols[id_width];
                    let mut batch_kept = 0usize;
                    let mut pushed_any = false;
                    for i in 0..n_rows {
                        let (Some(u), Some(v)) = (from_ids[i], to_ids[i]) else {
                            continue;
                        };
                        pushed_any = true;
                        push_route_weight(&mut route_acc, weight_col, i, signed, name)?;
                        let eid = edge_count;
                        edge_count += 1;
                        route_edge_locs.push((batch_idx, i as u32));
                        match projection.direction {
                            Direction::Outgoing => {
                                raw_arcs.push((
                                    u,
                                    Neighbor {
                                        vertex: v,
                                        edge: eid,
                                    },
                                    0.0,
                                ));
                                batch_kept += 1;
                            }
                            Direction::Incoming => {
                                raw_arcs.push((
                                    v,
                                    Neighbor {
                                        vertex: u,
                                        edge: eid,
                                    },
                                    0.0,
                                ));
                                batch_kept += 1;
                            }
                            Direction::Undirected => {
                                raw_arcs.push((
                                    u,
                                    Neighbor {
                                        vertex: v,
                                        edge: eid,
                                    },
                                    0.0,
                                ));
                                batch_kept += 1;
                                if u != v {
                                    raw_arcs.push((
                                        v,
                                        Neighbor {
                                            vertex: u,
                                            edge: eid,
                                        },
                                        0.0,
                                    ));
                                    batch_kept += 1;
                                }
                            }
                        }
                    }
                    if pushed_any {
                        budget.try_grow(
                            id_batch
                                .get_array_memory_size()
                                .saturating_add(batch_kept.saturating_mul(64)),
                        )?;
                        route_edge_batches.push((Arc::clone(&label), id_batch));
                    }
                } else {
                    let weights = cols[id_width]
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .context("invalid projected weight array")?;
                    let has_nulls = weights.null_count() > 0;
                    let w_vals = weights.values();
                    let mut batch_added = 0usize;
                    if !needs_adjacency {
                        links.reserve(n_rows);
                        for i in 0..n_rows {
                            let (Some(u), Some(v)) = (from_ids[i], to_ids[i]) else {
                                continue;
                            };
                            let w = w_vals[i];
                            ensure!(
                                (!has_nulls || weights.is_valid(i)) && w.is_finite() && w >= 0.0,
                                "edge {name} weight must be finite, non-negative and non-NULL"
                            );
                            links.push(Link {
                                from: u,
                                to: v,
                                weight: w,
                            });
                            edge_count += 1;
                            batch_added += 1;
                        }
                        if batch_added > 0 {
                            budget.try_grow(batch_added.saturating_mul(2 * size_of::<Link>()))?;
                        }
                    } else {
                        let mult = if matches!(projection.direction, Direction::Undirected) {
                            2
                        } else {
                            1
                        };
                        raw_arcs.reserve(n_rows * mult);
                        for i in 0..n_rows {
                            let (Some(u), Some(v)) = (from_ids[i], to_ids[i]) else {
                                continue;
                            };
                            let w = w_vals[i];
                            ensure!(
                                (!has_nulls || weights.is_valid(i)) && w.is_finite() && w >= 0.0,
                                "edge {name} weight must be finite, non-negative and non-NULL"
                            );
                            if w != 1.0 {
                                all_unit_weights = false;
                            }
                            let eid = edge_count;
                            edge_count += 1;
                            match projection.direction {
                                Direction::Outgoing => {
                                    raw_arcs.push((
                                        u,
                                        Neighbor {
                                            vertex: v,
                                            edge: eid,
                                        },
                                        w,
                                    ));
                                    batch_added += 1;
                                }
                                Direction::Incoming => {
                                    raw_arcs.push((
                                        v,
                                        Neighbor {
                                            vertex: u,
                                            edge: eid,
                                        },
                                        w,
                                    ));
                                    batch_added += 1;
                                }
                                Direction::Undirected => {
                                    raw_arcs.push((
                                        u,
                                        Neighbor {
                                            vertex: v,
                                            edge: eid,
                                        },
                                        w,
                                    ));
                                    batch_added += 1;
                                    if u != v {
                                        raw_arcs.push((
                                            v,
                                            Neighbor {
                                                vertex: u,
                                                edge: eid,
                                            },
                                            w,
                                        ));
                                        batch_added += 1;
                                    }
                                }
                            }
                        }
                        if batch_added > 0 {
                            budget.try_grow(
                                batch_added
                                    .saturating_mul(size_of::<Neighbor>() + size_of::<f64>()),
                            )?;
                        }
                    }
                }
            }
        }

        let mut adj_offsets = Vec::new();
        let mut adj_neighbors = Vec::new();
        let mut adj_weights = Vec::new();
        if needs_adjacency {
            budget.try_grow((n_vertices + 1).saturating_mul(size_of::<usize>()))?;
            let (offsets, neighbors, weights) = build_csr(n_vertices, raw_arcs, !routes);
            adj_offsets = offsets;
            adj_neighbors = neighbors;
            adj_weights = weights;
        }
        let (route_weights, route_cost_bytes) = route_acc.finish();
        if !routes {
            indexes.clear();
        }
        Ok(Self {
            vertices,
            links,
            edge_count,
            adj_offsets,
            adj_neighbors,
            adj_weights,
            unweighted: all_unit_weights,
            route_weights,
            route_cost_bytes,
            route_edge_batches,
            route_edge_locs,
            indexes,
        })
    }

    pub(super) fn vertex(&self, key: &VertexKey) -> Result<usize> {
        let index = self
            .indexes
            .get(&key.label)
            .with_context(|| format!("node label {} is outside the projection", key.label))?;
        let values = coerce_key(&key.key, &index.schema)?;
        let found = match &index.map {
            KeyMap::Int64(ids) => {
                let ScalarValue::Int64(Some(v)) = values[0] else {
                    anyhow::bail!("business key expects Int64");
                };
                ids.get(&v).copied()
            }
            KeyMap::Bytes { converter, ids } => {
                let encoded = encode_coerced_key(&values, converter)?;
                ids.get(encoded.as_slice()).copied()
            }
        };
        found.with_context(|| format!("vertex {} does not exist in the projection", key.label))
    }
}

fn resolve_endpoints(
    index: &Index,
    cols: &[ArrayRef],
    n_rows: usize,
) -> Result<Vec<Option<usize>>> {
    let mut out = Vec::with_capacity(n_rows);
    match &index.map {
        KeyMap::Int64(ids) if cols.len() == 1 && *cols[0].data_type() == DataType::Int64 => {
            let arr = cols[0].as_any().downcast_ref::<Int64Array>().unwrap();
            if arr.null_count() == 0 {
                for &v in arr.values() {
                    out.push(ids.get(&v).copied());
                }
            } else {
                for i in 0..n_rows {
                    out.push(if arr.is_valid(i) {
                        ids.get(&arr.value(i)).copied()
                    } else {
                        None
                    });
                }
            }
        }
        KeyMap::Int64(ids) => {
            // Fallback when edge endpoint column type differs slightly from node Int64
            let cast = datafusion::arrow::compute::cast(&cols[0], &DataType::Int64)?;
            let arr = cast.as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..n_rows {
                out.push(if arr.is_valid(i) {
                    ids.get(&arr.value(i)).copied()
                } else {
                    None
                });
            }
        }
        KeyMap::Bytes { converter, ids } => {
            let encoded = converter.convert_columns(cols)?;
            for row in encoded.iter() {
                out.push(ids.get(row.data()).copied());
            }
        }
    }
    Ok(out)
}

fn build_csr(
    n: usize,
    raw_arcs: Vec<(usize, Neighbor, f64)>,
    store_weights: bool,
) -> (Vec<usize>, Vec<Neighbor>, Vec<f64>) {
    let m = raw_arcs.len();
    let mut offsets = vec![0usize; n + 1];
    for &(u, _, _) in &raw_arcs {
        offsets[u + 1] += 1;
    }
    for i in 1..=n {
        offsets[i] += offsets[i - 1];
    }
    let mut positions = offsets[..n].to_vec();
    let mut neighbors = vec![Neighbor { vertex: 0, edge: 0 }; m];
    let mut weights = if store_weights {
        vec![0.0f64; m]
    } else {
        Vec::new()
    };
    for (u, nb, w) in raw_arcs {
        let pos = positions[u];
        positions[u] = pos + 1;
        neighbors[pos] = nb;
        if store_weights {
            weights[pos] = w;
        }
    }
    // Sort each vertex's adjacency slice by (vertex, edge) in parallel for deterministic behavior.
    let threads = std::thread::available_parallelism()
        .map(|p| p.get())
        .unwrap_or(1)
        .min(8);
    if n >= 4096 && threads > 1 {
        let chunk = n.div_ceil(threads);
        if store_weights {
            let mut combined: Vec<(Neighbor, f64)> = neighbors.into_iter().zip(weights).collect();
            let ptr = combined.as_mut_ptr() as usize;
            std::thread::scope(|s| {
                for t in 0..threads {
                    let lo = t * chunk;
                    let hi = (lo + chunk).min(n);
                    if lo >= hi {
                        break;
                    }
                    let offsets_ref = &offsets;
                    s.spawn(move || {
                        let base = ptr as *mut (Neighbor, f64);
                        for v in lo..hi {
                            let start = offsets_ref[v];
                            let len = offsets_ref[v + 1] - start;
                            if len > 1 {
                                // SAFETY: disjoint ranges [offsets[v]..offsets[v+1]] across threads.
                                let slice =
                                    unsafe { std::slice::from_raw_parts_mut(base.add(start), len) };
                                slice.sort_unstable_by_key(|(nb, _)| (nb.vertex, nb.edge));
                            }
                        }
                    });
                }
            });
            neighbors = Vec::with_capacity(m);
            weights = Vec::with_capacity(m);
            for (nb, w) in combined {
                neighbors.push(nb);
                weights.push(w);
            }
        } else {
            let ptr = neighbors.as_mut_ptr() as usize;
            std::thread::scope(|s| {
                for t in 0..threads {
                    let lo = t * chunk;
                    let hi = (lo + chunk).min(n);
                    if lo >= hi {
                        break;
                    }
                    let offsets_ref = &offsets;
                    s.spawn(move || {
                        let base = ptr as *mut Neighbor;
                        for v in lo..hi {
                            let start = offsets_ref[v];
                            let len = offsets_ref[v + 1] - start;
                            if len > 1 {
                                // SAFETY: disjoint ranges [offsets[v]..offsets[v+1]] across threads.
                                let slice =
                                    unsafe { std::slice::from_raw_parts_mut(base.add(start), len) };
                                slice.sort_unstable_by_key(|nb| (nb.vertex, nb.edge));
                            }
                        }
                    });
                }
            });
        }
    } else if store_weights {
        let mut combined: Vec<(Neighbor, f64)> = neighbors.into_iter().zip(weights).collect();
        for v in 0..n {
            let slice = &mut combined[offsets[v]..offsets[v + 1]];
            if slice.len() > 1 {
                slice.sort_unstable_by_key(|(nb, _)| (nb.vertex, nb.edge));
            }
        }
        neighbors = Vec::with_capacity(m);
        weights = Vec::with_capacity(m);
        for (nb, w) in combined {
            neighbors.push(nb);
            weights.push(w);
        }
    } else {
        for v in 0..n {
            let slice = &mut neighbors[offsets[v]..offsets[v + 1]];
            if slice.len() > 1 {
                slice.sort_unstable_by_key(|nb| (nb.vertex, nb.edge));
            }
        }
    }
    (offsets, neighbors, weights)
}

fn push_route_weight(
    acc: &mut RouteWeightAcc,
    col: &ArrayRef,
    row: usize,
    signed: bool,
    edge_name: &str,
) -> Result<()> {
    ensure!(
        col.is_valid(row),
        "invalid route weight on edge {edge_name}: weight must be a finite, non-NULL number"
    );
    let fixed: Option<(i128, i64)> = match col.data_type() {
        DataType::Int8 => Some((i128::from(col.as_primitive::<Int8Type>().value(row)), 0)),
        DataType::Int16 => Some((i128::from(col.as_primitive::<Int16Type>().value(row)), 0)),
        DataType::Int32 => Some((i128::from(col.as_primitive::<Int32Type>().value(row)), 0)),
        DataType::Int64 => Some((i128::from(col.as_primitive::<Int64Type>().value(row)), 0)),
        DataType::UInt8 => Some((i128::from(col.as_primitive::<UInt8Type>().value(row)), 0)),
        DataType::UInt16 => Some((i128::from(col.as_primitive::<UInt16Type>().value(row)), 0)),
        DataType::UInt32 => Some((i128::from(col.as_primitive::<UInt32Type>().value(row)), 0)),
        DataType::UInt64 => Some((i128::from(col.as_primitive::<UInt64Type>().value(row)), 0)),
        DataType::Decimal32(_, s) => Some((
            i128::from(col.as_primitive::<Decimal32Type>().value(row)),
            i64::from(*s),
        )),
        DataType::Decimal64(_, s) => Some((
            i128::from(col.as_primitive::<Decimal64Type>().value(row)),
            i64::from(*s),
        )),
        DataType::Decimal128(_, s) => Some((
            col.as_primitive::<Decimal128Type>().value(row),
            i64::from(*s),
        )),
        _ => None,
    };
    if let Some((val, scale)) = fixed {
        ensure!(
            signed || val >= 0,
            "invalid route weight on edge {edge_name}: weight must be non-negative"
        );
        acc.push_fixed(val, scale);
        return Ok(());
    }
    let value = route_weight(ScalarValue::try_from_array(col, row)?, signed)
        .with_context(|| format!("invalid route weight on edge {edge_name}"))?;
    acc.push_decimal(value);
    Ok(())
}

fn route_weight(value: ScalarValue, signed: bool) -> Result<BigDecimal> {
    let weight = crate::scalar::finite_decimal(&value)
        .context("weight must be a finite, non-NULL number")?;
    ensure!(
        signed || !weight.is_negative(),
        "weight must be non-negative"
    );
    Ok(weight)
}

fn key_text_fast(
    columns: &[ArrayRef],
    row: usize,
    int_buf: &mut itoa::Buffer,
) -> Result<Vec<String>> {
    columns
        .iter()
        .map(|column| {
            ensure!(
                column.is_valid(row),
                "projected business keys must be non-NULL"
            );
            Ok(match column.data_type() {
                DataType::Int64 => int_buf
                    .format(column.as_primitive::<Int64Type>().value(row))
                    .to_owned(),
                DataType::Int32 => int_buf
                    .format(column.as_primitive::<Int32Type>().value(row))
                    .to_owned(),
                DataType::UInt64 => int_buf
                    .format(column.as_primitive::<UInt64Type>().value(row))
                    .to_owned(),
                DataType::UInt32 => int_buf
                    .format(column.as_primitive::<UInt32Type>().value(row))
                    .to_owned(),
                DataType::Utf8 => column.as_string::<i32>().value(row).to_owned(),
                DataType::LargeUtf8 => column.as_string::<i64>().value(row).to_owned(),
                DataType::Utf8View => column.as_string_view().value(row).to_owned(),
                _ => ScalarValue::try_from_array(column, row)?.to_string(),
            })
        })
        .collect()
}

fn identity_bytes(key: &[String]) -> usize {
    key.iter().fold(0_usize, |bytes, value| {
        bytes.saturating_add(value.capacity() + size_of::<String>())
    })
}
