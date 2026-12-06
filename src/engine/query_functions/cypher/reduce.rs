use std::sync::Arc;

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
        let data_type = body.as_ref().map_or_else(
            || initial.data_type().clone(),
            |body| accumulator(initial.data_type(), body.data_type()),
        );
        let params = vec![Arc::new(Field::new("", data_type, true)), element];
        Ok(if step == 0 && body.is_none() {
            LambdaParametersProgress::Partial(vec![Some(params)])
        } else {
            LambdaParametersProgress::Complete(vec![params])
        })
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

        // Variable-length lists: step k evaluates only currently active rows, then interleaves back.
        let mut active: Vec<u32> = (0..n as u32)
            .filter(|&r| lists.is_valid(r as usize) && lens[r as usize] > 0)
            .collect();
        let mut elem_idx = Vec::with_capacity(active.len());
        let mut merge_indices = Vec::with_capacity(n);
        for step in 0..max_len {
            self.guard.check()?;
            if step > 0 {
                active.retain(|&r| lens[r as usize] > step);
            }
            if active.is_empty() {
                break;
            }
            let m = active.len();
            let active_arr = UInt32Array::from(active.clone());
            elem_idx.clear();
            for &r in &active {
                elem_idx.push((starts[r as usize] + step) as u32);
            }
            let elem_arr = take(
                values_arr.as_ref(),
                &UInt32Array::from(elem_idx.clone()),
                None,
            )?;
            let active_acc = take(acc.as_ref(), &active_arr, None)?;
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
            // Scatter updated active rows back into `acc` via arrow::compute::interleave.
            merge_indices.clear();
            merge_indices.resize(n, (0usize, 0usize));
            for (row, slot) in merge_indices.iter_mut().enumerate() {
                *slot = (0, row);
            }
            for (pos, &row) in active.iter().enumerate() {
                merge_indices[row as usize] = (1, pos);
            }
            acc = interleave(&[acc.as_ref(), fitted.as_ref()], &merge_indices)?;
            check_mem(slice_bytes(acc.as_ref())?.saturating_mul(2))?;
        }
        Ok(ColumnarValue::Array(acc))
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
        for row in 0..rows {
            if value.is_valid(row) && result.is_null(row) {
                return exec_err!(
                    "reduce() cannot keep an accumulator of type {} as {ty}",
                    value.data_type()
                );
            }
        }
    }
    Ok(result)
}
