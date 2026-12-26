use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::Arc,
};

use anyhow::{Context, Result, ensure};
use datafusion::{
    arrow::{
        array::{RecordBatch, UInt32Array},
        compute::{take, take_record_batch},
        datatypes::SchemaRef,
        row::{RowConverter, SortField},
    },
    catalog::TableProvider,
    common::{Column, TableReference},
    dataframe::DataFrame,
    execution::memory_pool::MemoryReservation,
    physical_plan::execute_stream,
    prelude::{SessionContext, col, lit},
};
use futures::TryStreamExt;

use super::{Apply, Buffer, Catalog, QueryScope, replace, replay};
use crate::engine::graph_frame;

pub(crate) const SINGLE_KEY_PAGE: usize = 64;

pub(crate) struct Batch {
    pub(crate) order: Vec<String>,
    pub(crate) keys: String,
    pub(crate) groups: String,
    pub(crate) group_key: String,
    pub(crate) group_rank: Option<(String, u64)>,
    pub(crate) single_key_only: bool,
    pub(crate) push_group_limit: bool,
    pub(crate) table: String,
    pub(crate) uses_traversal_seed: bool,
}

struct CachedBatch {
    keys: HashSet<Vec<u8>>,
    table: Arc<dyn TableProvider>,
    budget: MemoryReservation,
    bytes: usize,
}

impl Apply {
    pub(super) async fn apply_batches(
        &self,
        catalog: &Catalog,
        context: &SessionContext,
        scope: &QueryScope,
        outer: DataFrame,
        output: &mut Buffer,
        (plan, group_schema): (&Batch, &SchemaRef),
    ) -> Result<()> {
        let mut remaining = self.limit.unwrap_or(usize::MAX);
        if remaining == 0 {
            return Ok(());
        }
        let seed = TableReference::bare(self.seed.as_str());
        let groups = TableReference::bare(plan.table.as_str());
        let reusable = self.nested.is_empty() && self.lookups.is_empty();
        if self.limit.is_none() && !plan.uses_traversal_seed {
            // A full CALL can share one spillable set of outer rows between
            // the grouped inner scan and the join that restores multiplicity.
            let mut input = Buffer::new(
                &scope.runtime.memory_pool,
                Some(&scope.runtime.disk_manager),
            );
            let schema = Arc::clone(outer.schema().inner());
            let mut stream = outer.execute_stream().await?;
            while let Some(batch) = stream.try_next().await? {
                scope.check()?;
                input.push(batch)?;
            }
            let (input, _budget) = input.finish(schema, &scope.reads)?;
            context.deregister_table(seed.clone())?;
            context.register_table(seed.clone(), input)?;
            let _nested_budget = self
                .prepare_inner(catalog, context, scope, super::lookup::LookupMode::Set)
                .await?;
            let group = graph_frame(context, &plan.groups).await?;
            context.deregister_table(groups.clone())?;
            context.register_table(groups.clone(), group.into_view())?;
            let frame = graph_frame(context, &self.inner).await?;
            let physical = frame.create_physical_plan().await?;
            let mut stream = execute_stream(physical.clone(), context.task_ctx())?;
            while let Some(batch) = stream.try_next().await? {
                scope.check()?;
                output.push(batch)?;
            }
            scope.record_spill(physical.as_ref());
            self.remove_nested(context)?;
            context.deregister_table(groups)?;
            return Ok(());
        }
        let cache_limit = (scope.options.memory_bytes / 8).min(8 * 1024 * 1024);
        let mut memo = VecDeque::<CachedBatch>::new();
        let mut cached_bytes = 0usize;
        let mut empty_batches = 0;
        let outer_schema = Arc::clone(outer.schema().inner());
        context.deregister_table(seed.clone())?;
        replay::register_seed(context, seed.clone(), outer_schema)?;
        let keys = graph_frame(context, &plan.keys).await?;
        let key_plan = replay::Plan::new(context, &keys, seed.clone()).await?;
        let group_plan = if reusable {
            let mut groups = graph_frame(context, &plan.groups).await?;
            if self.limit.is_some()
                && let Some((rank, _)) = &plan.group_rank
            {
                let rank = col(Column::from_name(rank));
                groups = groups.sort(vec![rank.sort(true, false)])?;
            }
            Some(replay::Plan::new(context, &groups, seed.clone()).await?)
        } else {
            None
        };
        let converter = RowConverter::new(vec![SortField::new(
            keys.schema().field(0).data_type().clone(),
        )])?;
        let mut outer = outer.execute_stream().await?;
        while let Some(batch) = outer.try_next().await? {
            let mut offset = 0;
            while offset < batch.num_rows() {
                scope.check()?;
                let mut rows = if self.limit.is_none() {
                    scope.options.batch_size.clamp(16, 1024)
                } else {
                    16
                }
                .min(batch.num_rows() - offset);
                let mut input = batch.slice(offset, rows);
                let keys = key_plan
                    .execute(input.clone())?
                    .try_collect::<Vec<_>>()
                    .await?;
                ensure!(
                    keys.iter().map(RecordBatch::num_rows).sum::<usize>() == rows,
                    "CALL batch key projection changed the input row count"
                );
                let keys = keys
                    .iter()
                    .map(|batch| converter.convert_columns(batch.columns()))
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                let keys = keys.iter().flat_map(|rows| rows.iter()).collect::<Vec<_>>();
                let cached = |key: &[u8]| memo.iter().any(|cached| cached.keys.contains(key));
                if self.limit.is_some()
                    && (plan.single_key_only || remaining <= SINGLE_KEY_PAGE && empty_batches < 3)
                    && let Some(first_miss) = keys.iter().position(|key| !cached(key.as_ref()))
                {
                    // A fresh group can satisfy the whole remaining limit.
                    // Reused groups can still be replayed as a batch.
                    rows = first_miss.max(1);
                    input = input.slice(0, rows);
                }
                let mut needed = HashSet::new();
                let mut missing = HashSet::new();
                let mut indexes = Vec::new();
                for (index, key) in keys.iter().take(rows).enumerate() {
                    let key = key.as_ref();
                    if !needed.insert(key.to_vec()) {
                        continue;
                    }
                    if !cached(key) {
                        missing.insert(key.to_vec());
                        indexes.push(index as u32);
                    }
                }
                let mut tables = memo
                    .iter()
                    .filter(|cached| !cached.keys.is_disjoint(&needed))
                    .map(|cached| Arc::clone(&cached.table))
                    .collect::<Vec<_>>();
                let fresh = if indexes.is_empty() {
                    None
                } else {
                    let single_key = indexes.len() == 1;
                    let indexes = UInt32Array::from(indexes);
                    let fields = input
                        .columns()
                        .iter()
                        .map(|column| take(column, &indexes, None))
                        .collect::<std::result::Result<Vec<_>, _>>()?;
                    let selected = RecordBatch::try_new(input.schema(), fields)?;
                    let prefix = self.limit.map(|_| remaining);
                    let stream_prefix = prefix.filter(|_| single_key);
                    let _nested_budget;
                    let (mut stream, physical) = if let Some(group_plan) = &group_plan {
                        group_plan.execute_with_plan(selected)?
                    } else {
                        replace(
                            context,
                            seed.clone(),
                            selected.schema(),
                            vec![selected.clone()],
                        )?;
                        _nested_budget = self
                            .prepare_inner(
                                catalog,
                                context,
                                scope,
                                super::lookup::LookupMode::Batch {
                                    bounded: plan.push_group_limit
                                        && single_key
                                        && prefix.is_some_and(|n| n <= SINGLE_KEY_PAGE),
                                },
                            )
                            .await?;
                        let mut frame = graph_frame(context, &plan.groups).await?;
                        if let Some(left) = prefix {
                            if let Some((rank, skip)) = &plan.group_rank {
                                let rank = col(Column::from_name(rank));
                                frame = if single_key {
                                    // A bounded sort cannot spill. Read the ordered
                                    // prefix from a spillable sort instead.
                                    frame.sort(vec![rank.sort(true, false)])?
                                } else {
                                    frame
                                        .filter(rank.lt_eq(lit(skip.saturating_add(left as u64))))?
                                };
                            } else if single_key && plan.push_group_limit {
                                frame = frame.limit(0, Some(left))?;
                            }
                        }
                        let task = replay::with_seed(frame.task_ctx(), seed.clone(), selected);
                        let physical = frame.create_physical_plan().await?;
                        (execute_stream(physical.clone(), task)?, physical)
                    };
                    let mut buffer = Buffer::new(
                        &scope.runtime.memory_pool,
                        Some(&scope.runtime.disk_manager),
                    );
                    let mut bytes = missing
                        .iter()
                        .map(|key| key.len().saturating_add(64))
                        .sum::<usize>();
                    let mut left = stream_prefix.unwrap_or(usize::MAX);
                    let group_prefix = prefix.filter(|_| !single_key && plan.group_rank.is_none());
                    let group_converter = if group_prefix.is_some() {
                        let field = stream.schema().field_with_name(&plan.group_key)?.clone();
                        Some(RowConverter::new(vec![SortField::new(
                            field.data_type().clone(),
                        )])?)
                    } else {
                        None
                    };
                    let mut group_counts = HashMap::<Vec<u8>, usize>::new();
                    let mut full_groups = 0;
                    while let Some(result) = stream.try_next().await? {
                        scope.check()?;
                        let result = if let (Some(cap), Some(converter)) =
                            (group_prefix, &group_converter)
                        {
                            let key = result
                                .column_by_name(&plan.group_key)
                                .context("missing CALL group key")?;
                            let encoded = converter.convert_columns(std::slice::from_ref(key))?;
                            let mut keep = Vec::new();
                            for (index, key) in encoded.iter().enumerate() {
                                let count = match group_counts.get_mut(key.as_ref()) {
                                    Some(c) => c,
                                    None => group_counts.entry(key.as_ref().to_vec()).or_default(),
                                };
                                if *count < cap {
                                    keep.push(index as u32);
                                    *count += 1;
                                    if *count == cap {
                                        full_groups += 1;
                                    }
                                }
                            }
                            take_record_batch(&result, &UInt32Array::from(keep))?
                        } else {
                            let result = result.slice(0, result.num_rows().min(left));
                            left -= result.num_rows();
                            result
                        };
                        bytes = bytes.saturating_add(result.get_array_memory_size());
                        buffer.push(result)?;
                        if left == 0 || full_groups == missing.len() {
                            break;
                        }
                    }
                    drop(stream);
                    scope.record_spill(physical.as_ref());
                    self.remove_nested(context)?;
                    let (table, budget) = buffer.finish(Arc::clone(group_schema), &scope.reads)?;
                    tables.push(Arc::clone(&table));
                    Some(CachedBatch {
                        keys: missing,
                        table,
                        budget,
                        bytes,
                    })
                };
                let mut tables = tables.into_iter().map(|table| context.read_table(table));
                let mut group = tables.next().context("missing CALL batch result")??;
                for table in tables {
                    group = group.union(table?)?;
                }
                context.deregister_table(groups.clone())?;
                context.register_table(groups.clone(), group.into_view())?;
                replace(context, seed.clone(), batch.schema(), vec![input])?;
                // DataFusion's TopK sort cannot spill wide rows. Keep the
                // chunk's sort spillable and cap the stream after sorting.
                let frame = graph_frame(context, &self.inner).await?;
                let mut inner = frame.execute_stream().await?;
                let before = remaining;
                while let Some(result) = inner.try_next().await? {
                    scope.check()?;
                    let rows = remaining.min(result.num_rows());
                    output.push(result.slice(0, rows))?;
                    remaining -= rows;
                    if remaining == 0 {
                        return Ok(());
                    }
                }
                drop(inner);
                empty_batches = if remaining == before {
                    (empty_batches + 1).min(3)
                } else {
                    0
                };
                context.deregister_table(groups.clone())?;
                if let Some(fresh) = fresh
                    && fresh.bytes <= cache_limit
                {
                    while memo.len() >= 8 || cached_bytes.saturating_add(fresh.bytes) > cache_limit
                    {
                        cached_bytes -= memo.pop_front().expect("pop CALL cache").bytes;
                    }
                    let key_bytes = fresh
                        .keys
                        .iter()
                        .map(|key| key.len().saturating_add(64))
                        .sum();
                    if fresh.budget.try_grow(key_bytes).is_ok() {
                        cached_bytes += fresh.bytes;
                        memo.push_back(fresh);
                    }
                }
                offset += rows;
                tokio::task::yield_now().await;
            }
        }
        Ok(())
    }
}
