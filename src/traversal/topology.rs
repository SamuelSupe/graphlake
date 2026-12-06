use std::sync::{Arc, OnceLock};

use ahash::{AHashMap, AHashSet};
use anyhow::{Result, ensure};
use datafusion::{
    arrow::{
        array::{
            Array, AsArray, Int64Array, ListArray, RecordBatch, StructArray, UInt32Array,
            types::Int64Type,
        },
        buffer::{OffsetBuffer, ScalarBuffer},
        compute::{concat_batches, take},
        datatypes::{DataType, Field, FieldRef, Schema, SchemaRef},
        row::{RowConverter, SortField},
    },
    common::{DataFusionError, ScalarValue},
    execution::{SendableRecordBatchStream, memory_pool::MemoryReservation},
};
use futures::TryStreamExt;
use rustc_hash::{FxHashMap, FxHashSet};

use super::Hit;

#[derive(Clone, Copy, Debug)]
pub(super) struct Neighbor {
    pub(super) vertex: usize,
    pub(super) edge: usize,
}

#[derive(Debug)]
pub(super) enum KeyMap {
    Int64(FxHashMap<i64, usize>),
    Bytes(AHashMap<Box<[u8]>, usize>),
}

#[derive(Debug)]
pub(super) struct Topology {
    pub(super) keys: RecordBatch,
    pub(super) identities: RecordBatch,
    pub(super) offsets: Vec<usize>,
    pub(super) neighbors: Vec<Neighbor>,
    index: OnceLock<KeyMap>,
}

impl Topology {
    pub(super) fn from_parts(
        keys: RecordBatch,
        identities: RecordBatch,
        offsets: Vec<usize>,
        neighbors: Vec<Neighbor>,
        index: Option<KeyMap>,
    ) -> Self {
        let cell = OnceLock::new();
        if let Some(map) = index {
            let _ = cell.set(map);
        }
        Self {
            keys,
            identities,
            offsets,
            neighbors,
            index: cell,
        }
    }

    pub(super) fn key_map(&self) -> Result<&KeyMap> {
        if let Some(map) = self.index.get() {
            return Ok(map);
        }
        let built = build_key_map(&self.keys)?;
        Ok(self.index.get_or_init(|| built))
    }

    pub(super) async fn load(
        mut nodes: SendableRecordBatchStream,
        mut edges: SendableRecordBatchStream,
        identity: SchemaRef,
        undirected: bool,
        reservation: &MemoryReservation,
    ) -> Result<Self> {
        let node_schema = nodes.schema();
        let width = node_schema.fields().len();
        let single_int64_node = width == 1 && *node_schema.field(0).data_type() == DataType::Int64;
        let single_int64_edge =
            identity.fields().len() == 1 && *identity.field(0).data_type() == DataType::Int64;
        let node_converter = (!single_int64_node)
            .then(|| row_converter(&node_schema))
            .transpose()?;
        let edge_id_converter = (!single_int64_edge)
            .then(|| row_converter(&identity))
            .transpose()?;

        let mut int_index: FxHashMap<i64, usize> = FxHashMap::default();
        let mut byte_index: AHashMap<Box<[u8]>, usize> = AHashMap::new();
        let mut key_batches = Vec::new();
        while let Some(batch) = nodes.try_next().await? {
            let n_rows = batch.num_rows();
            if n_rows == 0 {
                continue;
            }
            if single_int64_node {
                let col = batch.column(0).as_primitive::<Int64Type>();
                ensure!(col.null_count() == 0, "null node business key");
                reservation.try_grow(
                    batch
                        .get_array_memory_size()
                        .saturating_mul(2)
                        .saturating_add(n_rows.saturating_mul(32)),
                )?;
                int_index.reserve(n_rows);
                for &val in col.values() {
                    let id = int_index.len();
                    ensure!(
                        int_index.insert(val, id).is_none(),
                        "duplicate node business key"
                    );
                }
            } else {
                let converter = node_converter.as_ref().unwrap();
                let rows = converter.convert_columns(batch.columns())?;
                reservation.try_grow(
                    batch
                        .get_array_memory_size()
                        .saturating_mul(2)
                        .saturating_add(rows.size())
                        .saturating_add(n_rows.saturating_mul(160)),
                )?;
                byte_index.reserve(n_rows);
                for row in rows.iter() {
                    let id = byte_index.len();
                    ensure!(
                        byte_index
                            .insert(Box::<[u8]>::from(row.data()), id)
                            .is_none(),
                        "duplicate node business key"
                    );
                }
            }
            key_batches.push(batch);
        }
        let n = if single_int64_node {
            int_index.len()
        } else {
            byte_index.len()
        };

        let mut arcs = Vec::new();
        let mut unique_int: FxHashSet<i64> = FxHashSet::default();
        let mut unique_bytes: AHashSet<Box<[u8]>> = AHashSet::new();
        let unique_budget = reservation.new_empty();
        let mut edge_batches = Vec::new();
        let mut row_offset = 0usize;

        while let Some(batch) = edges.try_next().await? {
            let n_rows = batch.num_rows();
            if n_rows == 0 {
                continue;
            }
            reservation.try_grow(batch.get_array_memory_size().saturating_mul(2))?;
            let columns = batch.columns();

            // Check relationship business key uniqueness.
            if single_int64_edge {
                let id_col = columns[2 * width].as_primitive::<Int64Type>();
                ensure!(id_col.null_count() == 0, "null relationship business key");
                unique_budget.try_grow(n_rows.saturating_mul(16))?;
                unique_int.reserve(n_rows);
                for &v in id_col.values() {
                    ensure!(unique_int.insert(v), "duplicate relationship business key");
                }
            } else {
                let keys = edge_id_converter
                    .as_ref()
                    .unwrap()
                    .convert_columns(&columns[2 * width..])?;
                unique_budget.try_grow(keys.size().saturating_add(n_rows.saturating_mul(128)))?;
                unique_bytes.reserve(n_rows);
                for key in keys.iter() {
                    ensure!(
                        unique_bytes.insert(Box::<[u8]>::from(key.data())),
                        "duplicate relationship business key"
                    );
                }
            }

            let mut batch_arcs = 0usize;
            if single_int64_node
                && *columns[0].data_type() == DataType::Int64
                && *columns[1].data_type() == DataType::Int64
            {
                let from_col = columns[0].as_primitive::<Int64Type>();
                let to_col = columns[1].as_primitive::<Int64Type>();
                let from_vals = from_col.values();
                let to_vals = to_col.values();
                let check_nulls = from_col.null_count() > 0 || to_col.null_count() > 0;
                arcs.reserve(n_rows * if undirected { 2 } else { 1 });
                for i in 0..n_rows {
                    if check_nulls && (from_col.is_null(i) || to_col.is_null(i)) {
                        continue;
                    }
                    let (Some(&from), Some(&to)) =
                        (int_index.get(&from_vals[i]), int_index.get(&to_vals[i]))
                    else {
                        continue;
                    };
                    if undirected && from != to {
                        batch_arcs += 1;
                        arcs.push((
                            to,
                            Neighbor {
                                vertex: from,
                                edge: row_offset + i,
                            },
                        ));
                    }
                    batch_arcs += 1;
                    arcs.push((
                        from,
                        Neighbor {
                            vertex: to,
                            edge: row_offset + i,
                        },
                    ));
                }
            } else {
                let converter = match &node_converter {
                    Some(c) => c,
                    None => {
                        // Edge endpoint type differs from single Int64 node key; fall back.
                        unreachable!("node/edge key schemas validated")
                    }
                };
                let from = converter.convert_columns(&columns[..width])?;
                let to = converter.convert_columns(&columns[width..2 * width])?;
                arcs.reserve(n_rows * if undirected { 2 } else { 1 });
                for (i, (from, to)) in from.iter().zip(to.iter()).enumerate() {
                    let (Some(&from), Some(&to)) =
                        (byte_index.get(from.data()), byte_index.get(to.data()))
                    else {
                        continue;
                    };
                    if undirected && from != to {
                        batch_arcs += 1;
                        arcs.push((
                            to,
                            Neighbor {
                                vertex: from,
                                edge: row_offset + i,
                            },
                        ));
                    }
                    batch_arcs += 1;
                    arcs.push((
                        from,
                        Neighbor {
                            vertex: to,
                            edge: row_offset + i,
                        },
                    ));
                }
            }
            if batch_arcs > 0 {
                reservation.try_grow(batch_arcs.saturating_mul(
                    std::mem::size_of::<(usize, Neighbor)>() + std::mem::size_of::<Neighbor>(),
                ))?;
            }
            row_offset += n_rows;
            edge_batches.push(RecordBatch::try_new(
                Arc::clone(&identity),
                columns[2 * width..].to_vec(),
            )?);
        }

        drop(unique_int);
        drop(unique_bytes);
        drop(unique_budget);

        reservation.try_grow((n + 1).saturating_mul(2 * std::mem::size_of::<usize>()))?;
        let arcs_bytes = arcs
            .len()
            .saturating_mul(std::mem::size_of::<(usize, Neighbor)>());
        let (offsets, neighbors) = crate::blocking(move || build_csr_from_arcs(n, arcs));
        reservation
            .shrink(arcs_bytes.saturating_add(n.saturating_mul(std::mem::size_of::<usize>())));
        let keys = concat_batches(&node_schema, &key_batches)?;
        drop(key_batches);
        let identities = concat_batches(&identity, &edge_batches)?;
        drop(edge_batches);
        let key_map = if single_int64_node {
            KeyMap::Int64(int_index)
        } else {
            KeyMap::Bytes(byte_index)
        };
        Ok(Self::from_parts(
            keys,
            identities,
            offsets,
            neighbors,
            Some(key_map),
        ))
    }

    pub(super) fn node_id(&self, key: &[ScalarValue]) -> Result<Option<usize>> {
        let schema = self.keys.schema();
        let values = coerce_key(key, &schema)?;
        match self.key_map()? {
            KeyMap::Int64(map) => {
                let ScalarValue::Int64(Some(v)) = values[0] else {
                    anyhow::bail!("business key expects Int64");
                };
                Ok(map.get(&v).copied())
            }
            KeyMap::Bytes(map) => {
                let converter = row_converter(&schema)?;
                let encoded = encode_coerced_key(&values, &converter)?;
                Ok(map.get(encoded.as_slice()).copied())
            }
        }
    }

    pub(super) fn lookup_batch_ids(
        &self,
        columns: &[datafusion::arrow::array::ArrayRef],
    ) -> Result<Vec<usize>> {
        let mut out = Vec::new();
        match self.key_map()? {
            KeyMap::Int64(map)
                if columns.len() == 1 && *columns[0].data_type() == DataType::Int64 =>
            {
                let arr = columns[0].as_any().downcast_ref::<Int64Array>().unwrap();
                out.reserve(arr.len());
                if arr.null_count() == 0 {
                    for &v in arr.values() {
                        if let Some(&id) = map.get(&v) {
                            out.push(id);
                        }
                    }
                } else {
                    for i in 0..arr.len() {
                        if arr.is_valid(i)
                            && let Some(&id) = map.get(&arr.value(i))
                        {
                            out.push(id);
                        }
                    }
                }
            }
            KeyMap::Int64(map) => {
                let cast = datafusion::arrow::compute::cast(&columns[0], &DataType::Int64)?;
                let arr = cast.as_any().downcast_ref::<Int64Array>().unwrap();
                for i in 0..arr.len() {
                    if arr.is_valid(i)
                        && let Some(&id) = map.get(&arr.value(i))
                    {
                        out.push(id);
                    }
                }
            }
            KeyMap::Bytes(map) => {
                let converter = row_converter(&self.keys.schema())?;
                for row in converter.convert_columns(columns)?.iter() {
                    if let Some(&id) = map.get(row.data()) {
                        out.push(id);
                    }
                }
            }
        }
        Ok(out)
    }

    pub(super) fn batch(
        &self,
        hits: &[(usize, Hit)],
        schema: SchemaRef,
        include_start: bool,
    ) -> datafusion::common::Result<RecordBatch> {
        let mut columns = Vec::with_capacity(schema.fields().len());
        if include_start {
            let starts = UInt32Array::from_iter_values(hits.iter().map(|(start, _)| *start as u32));
            for col in self.keys.columns() {
                columns.push(take(col, &starts, None)?);
            }
        }
        let nodes = UInt32Array::from_iter_values(hits.iter().map(|(_, hit)| hit.vertex as u32));
        for col in self.keys.columns() {
            columns.push(take(col, &nodes, None)?);
        }
        columns.push(Arc::new(UInt32Array::from_iter_values(
            hits.iter().map(|(_, hit)| hit.depth as u32),
        )));
        if schema.fields().len() > columns.len() {
            columns.push(Arc::new(path_list(&self.identities, hits, |hit| {
                &hit.edges
            })?));
        }
        if schema.fields().len() > columns.len() {
            columns.push(Arc::new(path_list(&self.keys, hits, |hit| &hit.vertices)?));
        }
        Ok(RecordBatch::try_new(schema, columns)?)
    }
}

fn build_csr_from_arcs(n: usize, arcs: Vec<(usize, Neighbor)>) -> (Vec<usize>, Vec<Neighbor>) {
    let mut offsets = vec![0usize; n + 1];
    for &(source, _) in &arcs {
        offsets[source + 1] += 1;
    }
    for i in 1..=n {
        offsets[i] += offsets[i - 1];
    }
    let mut positions = offsets[..n].to_vec();
    let mut neighbors = vec![Neighbor { vertex: 0, edge: 0 }; arcs.len()];
    for (from, neighbor) in arcs {
        let pos = positions[from];
        positions[from] = pos + 1;
        neighbors[pos] = neighbor;
    }
    (offsets, neighbors)
}

pub(super) fn build_key_map(keys: &RecordBatch) -> Result<KeyMap> {
    let schema = keys.schema();
    if schema.fields().len() == 1 && *schema.field(0).data_type() == DataType::Int64 {
        let col = keys.column(0).as_primitive::<Int64Type>();
        ensure!(col.null_count() == 0, "null node key in CSR generation");
        let mut map = FxHashMap::with_capacity_and_hasher(keys.num_rows(), Default::default());
        for (id, &v) in col.values().iter().enumerate() {
            ensure!(
                map.insert(v, id).is_none(),
                "duplicate node key in CSR generation"
            );
        }
        return Ok(KeyMap::Int64(map));
    }
    ensure!(
        keys.columns().iter().all(|c| c.null_count() == 0),
        "null node key in CSR generation"
    );
    let converter = row_converter(&schema)?;
    let mut map = AHashMap::with_capacity(keys.num_rows());
    let rows = converter.convert_columns(keys.columns())?;
    for (id, row) in rows.iter().enumerate() {
        ensure!(
            map.insert(Box::<[u8]>::from(row.data()), id).is_none(),
            "duplicate node key in CSR generation"
        );
    }
    Ok(KeyMap::Bytes(map))
}

fn path_list(
    batch: &RecordBatch,
    hits: &[(usize, Hit)],
    indices: impl Fn(&Hit) -> &[usize],
) -> datafusion::common::Result<ListArray> {
    let total_items: usize = hits.iter().map(|(_, hit)| indices(hit).len()).sum();
    let mut offsets = Vec::with_capacity(hits.len() + 1);
    let mut rows = Vec::with_capacity(total_items);
    offsets.push(0_i32);
    for (_, hit) in hits {
        rows.extend(indices(hit).iter().map(|&index| index as u32));
        offsets.push(i32::try_from(rows.len()).map_err(|_| {
            DataFusionError::Execution("path batch exceeds Arrow List capacity".into())
        })?);
    }
    let rows = UInt32Array::from(rows);
    let values = batch
        .columns()
        .iter()
        .map(|column| take(column, &rows, None))
        .collect::<Result<Vec<_>, _>>()?;
    let values = StructArray::from(RecordBatch::try_new(batch.schema(), values)?);
    Ok(ListArray::try_new(
        path_item(&batch.schema()),
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        Arc::new(values),
        None,
    )?)
}

pub(super) fn path_item(identity: &Schema) -> FieldRef {
    Arc::new(Field::new(
        "edge",
        DataType::Struct(identity.fields().clone()),
        false,
    ))
}

pub(crate) fn row_converter(schema: &Schema) -> Result<RowConverter> {
    Ok(RowConverter::new(
        schema
            .fields()
            .iter()
            .map(|field| SortField::new(field.data_type().clone()))
            .collect(),
    )?)
}

pub(crate) fn encode_coerced_key(
    values: &[ScalarValue],
    converter: &RowConverter,
) -> Result<Vec<u8>> {
    let arrays = values
        .iter()
        .map(ScalarValue::to_array)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(converter.convert_columns(&arrays)?.row(0).data().to_vec())
}

pub(crate) fn encode_key(
    key: &[ScalarValue],
    schema: &Schema,
    converter: &RowConverter,
) -> Result<Vec<u8>> {
    let values = coerce_key(key, schema)?;
    encode_coerced_key(&values, converter)
}

pub(crate) fn coerce_key(key: &[ScalarValue], schema: &Schema) -> Result<Vec<ScalarValue>> {
    ensure!(
        key.len() == schema.fields().len(),
        "wrong number of business key values"
    );
    key.iter()
        .zip(schema.fields())
        .map(|(value, field)| {
            let ty = field.data_type();
            let value = if value.data_type() == *ty {
                value.clone()
            } else if let ScalarValue::Utf8(Some(text)) = value {
                ScalarValue::try_from_string(text.clone(), ty)?
            } else {
                anyhow::bail!(
                    "business key {} expects {ty}, got {}",
                    field.name(),
                    value.data_type()
                );
            };
            ensure!(
                !value.is_null(),
                "business key {} cannot be null",
                field.name()
            );
            Ok(value)
        })
        .collect()
}
