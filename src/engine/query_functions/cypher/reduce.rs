use std::{cell::RefCell, sync::Arc};

thread_local! {
    static REDUCE_ACC_STACK: RefCell<Vec<DataType>> = const { RefCell::new(Vec::new()) };
}

use datafusion::{
    arrow::{
        array::{
            Array, ArrayRef, AsArray, UInt32Array, make_array, new_empty_array, new_null_array,
        },
        buffer::NullBuffer,
        compute::{CastOptions, cast_with_options, interleave, take},
        datatypes::{DataType, Field, FieldRef},
    },
    common::{Result, exec_err, plan_err},
    execution::memory_pool::MemoryConsumer,
    logical_expr::{
        ColumnarValue, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature,
        HigherOrderUDF, HigherOrderUDFImpl, LambdaParametersProgress, ValueOrLambda, Volatility,
    },
    prelude::SessionContext,
};

use super::{ScopeGuard, common_value_type, flatten_value, merge_values, value_types};
use crate::engine::query::allocation::slice_bytes;

pub(in crate::engine) fn register(
    context: &SessionContext,
    scope: &crate::engine::query::QueryScope,
) {
    let mut signature = HigherOrderSignature::exact(
        vec![
            ValueOrLambda::Value(()),
            ValueOrLambda::Value(()),
            ValueOrLambda::Lambda(()),
        ],
        Volatility::Volatile,
    );
    signature.lambda_parameters_max_iterations = 8;
    context.register_higher_order_function(Arc::new(HigherOrderUDF::from(Reduce {
        signature,
        guard: ScopeGuard::from_scope(scope),
        memory: scope.options.memory_bytes,
    })));
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Reduce {
    signature: HigherOrderSignature,
    guard: ScopeGuard,
    memory: usize,
}

fn accumulator(initial: &DataType, body: &DataType) -> DataType {
    // Keep an exact decimal accumulator at its maximum precision so repeated
    // decimal addition does not widen the type on every planning pass.
    let mut types = Vec::new();
    value_types(initial, &mut types);
    value_types(body, &mut types);
    for ty in &mut types {
        if let DataType::Decimal128(precision, _) = ty {
            *precision = 38;
        }
    }
    common_value_type(types.iter())
}

impl HigherOrderUDFImpl for Reduce {
    fn name(&self) -> &str {
        "__graphlake_cypher_reduce"
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn coerce_value_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        Ok(args.to_vec())
    }

    fn lambda_parameters(
        &self,
        step: usize,
        args: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
    ) -> Result<LambdaParametersProgress> {
        let [
            ValueOrLambda::Value(list),
            ValueOrLambda::Value(initial),
            ValueOrLambda::Lambda(body),
        ] = args
        else {
            return plan_err!("invalid reduce() arguments");
        };
        let element = match list.data_type() {
            DataType::List(element)
            | DataType::LargeList(element)
            | DataType::FixedSizeList(element, _) => Arc::clone(element),
            DataType::Null => Arc::new(Field::new("", DataType::Null, true)),
            _ => return plan_err!("reduce() expects a list"),
        };
        if step == 0 {
            if let Some(body) = body {
                let data_type = accumulator(initial.data_type(), body.data_type());
                return Ok(LambdaParametersProgress::Complete(vec![vec![
                    Arc::new(Field::new("", data_type, true)),
                    element,
                ]]));
            }
            let data_type = initial.data_type().clone();
            REDUCE_ACC_STACK.with(|stack| {
                let mut stack = stack.borrow_mut();
                if stack.len() >= 64 {
                    let drop_count = stack.len() - 63;
                    stack.drain(..drop_count);
                }
                stack.push(data_type.clone());
            });
            return Ok(LambdaParametersProgress::Partial(vec![Some(vec![
                Arc::new(Field::new("", data_type, true)),
                element,
            ])]));
        }
        let Some(body) = body else {
            let data_type = initial.data_type().clone();
            return Ok(LambdaParametersProgress::Complete(vec![vec![
                Arc::new(Field::new("", data_type, true)),
                element,
            ]]));
        };
        let next_type = accumulator(initial.data_type(), body.data_type());
        let converged = REDUCE_ACC_STACK.with(|stack| {
            let mut stack = stack.borrow_mut();
            if stack.last() == Some(&next_type) {
                stack.pop();
                true
            } else {
                if step >= self.signature.lambda_parameters_max_iterations {
                    stack.pop();
                } else if let Some(last) = stack.last_mut() {
                    *last = next_type.clone();
                } else {
                    stack.push(next_type.clone());
                }
                false
            }
        });
        let params = vec![Arc::new(Field::new("", next_type.clone(), true)), element];
        if converged {
            Ok(LambdaParametersProgress::Complete(vec![params]))
        } else if step >= self.signature.lambda_parameters_max_iterations {
            plan_err!("reduce() accumulator type did not converge (reached {next_type})")
        } else {
            Ok(LambdaParametersProgress::Partial(vec![Some(params)]))
        }
    }

    fn return_field_from_args(&self, args: HigherOrderReturnFieldArgs) -> Result<FieldRef> {
        let [
            ValueOrLambda::Value(_),
            ValueOrLambda::Value(initial),
            ValueOrLambda::Lambda(body),
        ] = args.arg_fields
        else {
            return plan_err!("invalid reduce() arguments");
        };
        Ok(Arc::new(Field::new(
            "",
            accumulator(initial.data_type(), body.data_type()),
            true,
        )))
    }

    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
        let [
            ValueOrLambda::Value(lists),
            ValueOrLambda::Value(initial),
            ValueOrLambda::Lambda(body),
        ] = args.args.as_slice()
        else {
            return exec_err!("invalid reduce() arguments");
        };
        let n = args.number_rows;
        let ty = args.return_type();
        if n == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(ty)));
        }
        let lists_scalar = matches!(lists, ColumnarValue::Scalar(_));
        let lists = match lists {
            ColumnarValue::Scalar(scalar) => scalar.to_array_of_size(1)?,
            ColumnarValue::Array(array) => Arc::clone(array),
        };
        if lists.data_type().is_null()
            || (lists_scalar && lists.is_null(0))
            || (!lists_scalar && lists.null_count() == n)
        {
            return Ok(ColumnarValue::Array(new_null_array(ty, n)));
        }

        let reservation =
            MemoryConsumer::new("GraphLake reduce()").register(&self.guard.runtime.memory_pool);
        let check_mem = |bytes: usize| -> Result<()> {
            if bytes > self.memory || reservation.try_resize(bytes).is_err() {
                return exec_err!("reduce() exceeds the query memory budget");
            }
            Ok(())
        };

        // Initialize full-batch accumulator array of length `n` fit to `ty`.
        let init_arr = match initial {
            ColumnarValue::Scalar(scalar) => {
                let one = fit_batch(scalar.to_array_of_size(1)?, ty, 1)?;
                let one_bytes = slice_bytes(one.as_ref())?;
                check_mem(one_bytes.saturating_mul(n))?;
                let zeros = UInt32Array::from(vec![0u32; n]);
                take(one.as_ref(), &zeros, None)?
            }
            ColumnarValue::Array(array) => fit_batch(Arc::clone(array), ty, n)?,
        };
        let mut acc = if !lists_scalar && lists.null_count() > 0 {
            mask_nulls(init_arr, lists.nulls())?
        } else {
            init_arr
        };
        check_mem(slice_bytes(acc.as_ref())?)?;

        // Fast lockstep path when the list argument is a scalar: all N rows have identical length.
        if lists_scalar {
            let items = list_value_at(lists.as_ref(), 0)?;
            let len = items.len();
            for step in 0..len {
                self.guard.check()?;
                let step_item = items.slice(step, 1);
                let step_arr = take(step_item.as_ref(), &UInt32Array::from(vec![0u32; n]), None)?;
                let update = body
                    .evaluate(
                        &[&|| Ok(Arc::clone(&acc)), &|| Ok(Arc::clone(&step_arr))],
                        |columns| Ok(columns.to_vec()),
                    )?
                    .into_array(n)?;
                acc = fit_batch(update, ty, n)?;
                check_mem(slice_bytes(acc.as_ref())?)?;
            }
            return Ok(ColumnarValue::Array(acc));
        }

        // General columnar lockstep path for per-row lists.
        let (values_arr, starts, lens) = extract_list_layout(lists.as_ref())?;
        let max_len = lens.iter().copied().max().unwrap_or(0);
        if max_len == 0 {
            return Ok(ColumnarValue::Array(acc));
        }
        // Check if every row is valid and has the exact same length `max_len` (zero scatter!).
        let uniform = lists.null_count() == 0 && lens.iter().all(|&l| l == max_len);
        if uniform {
            let mut elem_idx = Vec::with_capacity(n);
            for step in 0..max_len {
                self.guard.check()?;
                elem_idx.clear();
                for &s in &starts {
                    elem_idx.push((s + step) as u32);
                }
                let idx_arr = UInt32Array::from(elem_idx.clone());
                let step_arr = take(values_arr.as_ref(), &idx_arr, None)?;
                let update = body
                    .evaluate(
                        &[&|| Ok(Arc::clone(&acc)), &|| Ok(Arc::clone(&step_arr))],
                        |columns| Ok(columns.to_vec()),
                    )?
                    .into_array(n)?;
                acc = fit_batch(update, ty, n)?;
                check_mem(slice_bytes(acc.as_ref())?)?;
            }
            return Ok(ColumnarValue::Array(acc));
        }

        // Variable-length lists: compact active rows as shorter lists complete so total
        // work is O(sum(len_i)) instead of O(n * max_len), with a single interleave at the end.
        let mut active: Vec<u32> = (0..n as u32)
            .filter(|&r| lists.is_valid(r as usize) && lens[r as usize] > 0)
            .collect();
        if active.is_empty() {
            return Ok(ColumnarValue::Array(acc));
        }
        let mut finished_chunks: Vec<ArrayRef> = Vec::new();
        let mut final_pos: Vec<(usize, usize)> = (0..n).map(|r| (0, r)).collect();
        let mut finished_bytes = 0usize;
        let mut active_acc = if active.len() == n {
            acc
        } else {
            finished_bytes = slice_bytes(acc.as_ref())?;
            finished_chunks.push(acc);
            let init_idx = UInt32Array::from(active.clone());
            take(finished_chunks[0].as_ref(), &init_idx, None)?
        };
        let mut active_arr = UInt32Array::from(active.clone());
        let mut elem_idx = Vec::with_capacity(active.len());
        let mut done_pos = Vec::new();
        let mut keep_pos = Vec::new();
        let mut next_active = Vec::new();
        for step in 0..max_len {
            self.guard.check()?;
            if active.is_empty() {
                break;
            }
            let m = active.len();
            elem_idx.clear();
            for &r in &active {
                elem_idx.push((starts[r as usize] + step) as u32);
            }
            let elem_arr = take(
                values_arr.as_ref(),
                &UInt32Array::from(elem_idx.clone()),
                None,
            )?;
            let update = body
                .evaluate(
                    &[&|| Ok(Arc::clone(&active_acc)), &|| {
                        Ok(Arc::clone(&elem_arr))
                    }],
                    |columns| {
                        columns
                            .iter()
                            .map(|col| take(col.as_ref(), &active_arr, None))
                            .collect::<std::result::Result<Vec<_>, _>>()
                            .map_err(Into::into)
                    },
                )?
                .into_array(m)?;
            let fitted = fit_batch(update, ty, m)?;
            let next_step = step + 1;
            done_pos.clear();
            keep_pos.clear();
            next_active.clear();
            for (pos, &row) in active.iter().enumerate() {
                if lens[row as usize] > next_step {
                    keep_pos.push(pos as u32);
                    next_active.push(row);
                } else {
                    done_pos.push(pos as u32);
                }
            }
            if done_pos.is_empty() {
                active_acc = fitted;
            } else if keep_pos.is_empty() {
                let chunk_idx = finished_chunks.len();
                for (pos, &row) in active.iter().enumerate() {
                    final_pos[row as usize] = (chunk_idx, pos);
                }
                finished_bytes = finished_bytes.saturating_add(slice_bytes(fitted.as_ref())?);
                finished_chunks.push(fitted);
                active.clear();
                check_mem(finished_bytes)?;
                break;
            } else {
                let done_chunk = take(fitted.as_ref(), &UInt32Array::from(done_pos.clone()), None)?;
                let chunk_idx = finished_chunks.len();
                for (done_i, &pos) in done_pos.iter().enumerate() {
                    let row = active[pos as usize];
                    final_pos[row as usize] = (chunk_idx, done_i);
                }
                finished_bytes = finished_bytes.saturating_add(slice_bytes(done_chunk.as_ref())?);
                finished_chunks.push(done_chunk);
                active_acc = take(fitted.as_ref(), &UInt32Array::from(keep_pos.clone()), None)?;
                std::mem::swap(&mut active, &mut next_active);
                active_arr = UInt32Array::from(active.clone());
            }
            check_mem(finished_bytes.saturating_add(slice_bytes(active_acc.as_ref())?))?;
        }
        let result = if finished_chunks.len() == 1
            && final_pos
                .iter()
                .enumerate()
                .all(|(i, &(chunk, pos))| chunk == 0 && pos == i)
        {
            finished_chunks.pop().expect("single chunk")
        } else {
            let refs: Vec<&dyn Array> = finished_chunks.iter().map(ArrayRef::as_ref).collect();
            interleave(&refs, &final_pos)?
        };
        check_mem(slice_bytes(result.as_ref())?)?;
        Ok(ColumnarValue::Array(result))
    }
}

fn list_value_at(list: &dyn Array, row: usize) -> Result<ArrayRef> {
    Ok(match list.data_type() {
        DataType::List(_) => list.as_list::<i32>().value(row),
        DataType::LargeList(_) => list.as_list::<i64>().value(row),
        DataType::FixedSizeList(_, _) => list.as_fixed_size_list().value(row),
        _ => return exec_err!("reduce() expects a list"),
    })
}

fn extract_list_layout(list: &dyn Array) -> Result<(ArrayRef, Vec<usize>, Vec<usize>)> {
    let n = list.len();
    let mut starts = Vec::with_capacity(n);
    let mut lens = Vec::with_capacity(n);
    match list.data_type() {
        DataType::List(_) => {
            let l = list.as_list::<i32>();
            let offsets = l.value_offsets();
            for row in 0..n {
                let s = offsets[row] as usize;
                let e = offsets[row + 1] as usize;
                starts.push(s);
                lens.push(if l.is_valid(row) { e - s } else { 0 });
            }
            Ok((Arc::clone(l.values()), starts, lens))
        }
        DataType::LargeList(_) => {
            let l = list.as_list::<i64>();
            let offsets = l.value_offsets();
            for row in 0..n {
                let s = offsets[row] as usize;
                let e = offsets[row + 1] as usize;
                starts.push(s);
                lens.push(if l.is_valid(row) { e - s } else { 0 });
            }
            Ok((Arc::clone(l.values()), starts, lens))
        }
        DataType::FixedSizeList(_, size) => {
            let l = list.as_fixed_size_list();
            let sz = *size as usize;
            let base_offset = l.offset();
            for row in 0..n {
                starts.push((base_offset + row) * sz);
                lens.push(if l.is_valid(row) { sz } else { 0 });
            }
            Ok((Arc::clone(l.values()), starts, lens))
        }
        _ => exec_err!("reduce() expects a list"),
    }
}

fn mask_nulls(array: ArrayRef, mask: Option<&NullBuffer>) -> Result<ArrayRef> {
    let Some(mask) = mask else {
        return Ok(array);
    };
    if array.data_type().is_null() || matches!(array.data_type(), DataType::Union(..)) {
        return Ok(array);
    }
    let nulls = NullBuffer::union(array.nulls(), Some(mask));
    let data = array.to_data().into_builder().nulls(nulls).build()?;
    Ok(make_array(data))
}

fn fit_batch(value: ArrayRef, ty: &DataType, rows: usize) -> Result<ArrayRef> {
    if value.data_type() == ty {
        return Ok(value);
    }
    let mut lanes = Vec::new();
    flatten_value(Arc::clone(&value), &mut lanes);
    for lane in &mut lanes {
        if let DataType::Decimal128(precision, scale) = lane.data_type()
            && *precision != 38
        {
            *lane = cast_with_options(
                lane,
                &DataType::Decimal128(38, *scale),
                &CastOptions {
                    safe: false,
                    ..Default::default()
                },
            )?;
        }
    }
    let result = merge_values(lanes, ty, rows)?;
    if !value.data_type().is_null() {
        let value_nulls = value.logical_nulls();
        let result_nulls = result.logical_nulls();
        for row in 0..rows {
            let value_valid = value_nulls.as_ref().is_none_or(|n| n.is_valid(row));
            let result_null = result_nulls.as_ref().is_some_and(|n| n.is_null(row));
            if value_valid && result_null {
                return exec_err!(
                    "reduce() cannot keep an accumulator of type {} as {ty}",
                    value.data_type()
                );
            }
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{
        DictionaryArray, Int32Array, Int64Array, ListArray, StringArray,
    };
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{Int32Type, Schema};

    #[test]
    fn mask_nulls_and_fit_batch_handle_null_and_dictionary_value_nulls() -> Result<()> {
        let nulls = new_null_array(&DataType::Null, 3);
        let mask = NullBuffer::from(vec![true, false, true]);
        let masked = mask_nulls(nulls, Some(&mask))?;
        assert_eq!(masked.len(), 3);
        assert!(masked.data_type().is_null());

        let dict = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 1]),
            Arc::new(StringArray::from(vec![Some("ok"), None])) as ArrayRef,
        )?) as ArrayRef;
        let fitted = fit_batch(dict, &DataType::Utf8View, 2)?;
        assert!(fitted.is_valid(0));
        assert!(fitted.is_null(1));
        Ok(())
    }

    #[tokio::test]
    async fn reduce_converges_or_errors_cleanly_and_handles_null_and_skewed_lists()
    -> anyhow::Result<()> {
        use crate::engine::query::{Admission, QueryScope};
        use crate::engine::{EngineLimits, QueryOptions};

        let admission = Arc::new(Admission::new(EngineLimits::default())?);
        let scope = Arc::new(QueryScope::new(QueryOptions::default(), &admission).await?);
        let ctx = scope.graph_session();

        // Mixed NULL / non-NULL lists with DataType::Null accumulator must not crash.
        let list_arr = Arc::new(ListArray::try_new(
            Arc::new(Field::new("item", DataType::Int64, true)),
            OffsetBuffer::from_lengths([2, 0, 3, 1]),
            Arc::new(Int64Array::from(vec![1, 2, 10, 20, 30, 5])),
            Some(NullBuffer::from(vec![true, false, true, true])),
        )?) as ArrayRef;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "xs",
            list_arr.data_type().clone(),
            true,
        )]));
        ctx.register_batch(
            "t",
            datafusion::arrow::array::RecordBatch::try_new(schema, vec![list_arr])?,
        )?;

        let batches = ctx
            .sql("SELECT __graphlake_cypher_reduce(xs, NULL, (acc, x) -> NULL) AS r FROM t")
            .await?
            .collect()
            .await?;
        assert_eq!(batches[0].num_rows(), 4);
        assert!(batches[0].column(0).data_type().is_null());

        // Variable-length lists with empty, null, and differing lengths produce exact sums.
        let batches = ctx
            .sql("SELECT __graphlake_cypher_reduce(xs, 0, (acc, x) -> acc + x) AS s FROM t")
            .await?
            .collect()
            .await?;
        let s = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(s.value(0), 3);
        assert!(s.is_null(1));
        assert_eq!(s.value(2), 60);
        assert_eq!(s.value(3), 5);

        // Non-converging accumulator (`reduce(acc = 1, x IN [1, 2] | [acc])`) must return a plan error.
        let err = ctx
            .sql("SELECT __graphlake_cypher_reduce(make_array(1, 2), 1, (acc, x) -> make_array(acc))")
            .await
            .expect_err("non-converging reduce() must fail during planning");
        assert!(
            err.to_string().contains("converge"),
            "unexpected error: {err}"
        );
        Ok(())
    }
}
