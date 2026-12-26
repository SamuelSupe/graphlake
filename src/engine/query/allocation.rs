use std::{
    collections::HashMap,
    hash::{Hash, Hasher},
    sync::Arc,
};

use datafusion::{
    arrow::{
        array::{Array, ArrayRef, AsArray, LargeListArray, ListArray},
        compute::take_arrays,
        datatypes::{
            DataType, FieldRef, Int8Type, Int16Type, Int32Type, Int64Type,
            IntervalMonthDayNanoType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
        },
    },
    common::{
        Result, ScalarValue, exec_err, plan_err,
        utils::{adjust_offsets_for_slice, list_values, list_values_row_number},
    },
    execution::{memory_pool::MemoryConsumer, runtime_env::RuntimeEnv},
    logical_expr::{
        ColumnarValue, Documentation, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs,
        HigherOrderSignature, HigherOrderUDF, HigherOrderUDFImpl, LambdaParametersProgress,
        ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, ValueOrLambda,
        Volatility,
    },
    prelude::SessionContext,
};
use tokio::time::Instant;

use super::QueryScope;

pub(super) const BUILT_INS: &[&str] = &[
    "repeat",
    "lpad",
    "rpad",
    "replace",
    "regexp_replace",
    "concat",
    "concat_ws",
    "array_repeat",
    "array_resize",
    "array_concat",
    "array_cat",
    "list_concat",
    "list_cat",
    "array_to_string",
    "list_to_string",
    "array_join",
    "list_join",
    "array_replace_all",
    "list_replace_all",
    "array_replace_n",
    "list_replace_n",
    "make_array",
    "make_list",
    "range",
    "generate_series",
];

pub(super) fn register(context: &SessionContext, scope: &QueryScope, names: &[&str]) {
    let state = context.state();
    for &name in names {
        if let Some(function) = state.scalar_functions().get(name) {
            let mut signature = function.signature().clone();
            // DataFusion does not retain a memory reservation with a folded literal.
            signature.volatility = Volatility::Volatile;
            context.register_udf(ScalarUDF::from(CheckedFunction {
                function: Arc::clone(function),
                signature,
                runtime: Arc::clone(&scope.runtime),
                cancelled: scope.options.cancellation.clone(),
                deadline: scope.deadline,
            }));
        }
    }
}

pub(super) fn register_higher_order(context: &SessionContext, scope: &QueryScope) {
    let state = context.state();
    if let Some(function) = state.higher_order_functions().get("array_transform") {
        let mut signature = function.signature().clone();
        // Prevent constant-folding from bypassing memory pool reservations.
        signature.volatility = Volatility::Volatile;
        context.register_higher_order_function(Arc::new(HigherOrderUDF::from(
            CheckedArrayTransform {
                function: Arc::clone(function),
                signature,
                runtime: Arc::clone(&scope.runtime),
                cancelled: scope.options.cancellation.clone(),
                deadline: scope.deadline,
            },
        )));
    }
}

#[derive(Debug)]
struct CheckedArrayTransform {
    function: Arc<HigherOrderUDF>,
    signature: HigherOrderSignature,
    runtime: Arc<RuntimeEnv>,
    cancelled: crate::CancellationToken,
    deadline: Instant,
}

impl PartialEq for CheckedArrayTransform {
    fn eq(&self, other: &Self) -> bool {
        self.function == other.function
            && self.deadline == other.deadline
            && Arc::ptr_eq(&self.runtime, &other.runtime)
    }
}

impl Eq for CheckedArrayTransform {}

impl Hash for CheckedArrayTransform {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.function.hash(state);
        self.deadline.hash(state);
        Arc::as_ptr(&self.runtime).hash(state);
    }
}

impl CheckedArrayTransform {
    fn check(&self) -> Result<()> {
        if self.cancelled.is_cancelled() {
            return exec_err!("query cancelled");
        }
        if Instant::now() >= self.deadline {
            return exec_err!("query deadline exceeded");
        }
        Ok(())
    }
}

impl HigherOrderUDFImpl for CheckedArrayTransform {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn aliases(&self) -> &[String] {
        self.function.aliases()
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn coerce_value_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.function.coerce_value_types(arg_types)
    }

    fn lambda_parameters(
        &self,
        step: usize,
        fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
    ) -> Result<LambdaParametersProgress> {
        self.function.lambda_parameters(step, fields)
    }

    fn coerce_values_for_lambdas(
        &self,
        fields: &[ValueOrLambda<DataType, DataType>],
    ) -> Result<Option<Vec<DataType>>> {
        self.function.coerce_values_for_lambdas(fields)
    }

    fn return_field_from_args(&self, args: HigherOrderReturnFieldArgs) -> Result<FieldRef> {
        self.function.return_field_from_args(args)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.function.documentation()
    }

    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
        self.check()?;
        let [ValueOrLambda::Value(list), ValueOrLambda::Lambda(lambda)] = args.args.as_slice()
        else {
            return plan_err!("{} expects a value followed by a lambda", self.name());
        };
        let memory = MemoryConsumer::new(format!("{} scalar allocation", self.name()))
            .register(&self.runtime.memory_pool);
        if matches!(list, ColumnarValue::Scalar(_)) {
            let broadcast = value_bytes(list, 0)?.saturating_mul(args.number_rows.max(1));
            memory.try_grow(broadcast.saturating_mul(2))?;
        }
        let list_array = list.to_array(args.number_rows)?;
        if list_array.null_count() == list_array.len() {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_new_null(
                args.return_type(),
            )?));
        }
        let values = list_values(list_array.as_ref())?;
        if values.is_empty()
            && list_array.null_count() == 0
            && matches!(
                args.return_type(),
                DataType::List(_) | DataType::LargeList(_)
            )
        {
            return Ok(ColumnarValue::Scalar(ScalarValue::new_default(
                args.return_type(),
            )?));
        }
        let values_param = || Ok(Arc::clone(&values));
        let evaluated = lambda.evaluate(&[&values_param], |arrays| {
            self.check()?;
            let indices = list_values_row_number(list_array.as_ref())?;
            let mut counts = vec![0usize; list_array.len()];
            match indices.data_type() {
                DataType::Int32 => {
                    for &row in indices.as_primitive::<Int32Type>().values() {
                        if let Ok(row) = usize::try_from(row)
                            && let Some(slot) = counts.get_mut(row)
                        {
                            *slot += 1;
                        }
                    }
                }
                DataType::Int64 => {
                    for &row in indices.as_primitive::<Int64Type>().values() {
                        if let Ok(row) = usize::try_from(row)
                            && let Some(slot) = counts.get_mut(row)
                        {
                            *slot += 1;
                        }
                    }
                }
                DataType::UInt32 => {
                    for &row in indices.as_primitive::<UInt32Type>().values() {
                        if let Some(slot) = counts.get_mut(row as usize) {
                            *slot += 1;
                        }
                    }
                }
                DataType::UInt64 => {
                    for &row in indices.as_primitive::<UInt64Type>().values() {
                        if let Ok(row) = usize::try_from(row)
                            && let Some(slot) = counts.get_mut(row)
                        {
                            *slot += 1;
                        }
                    }
                }
                _ => {}
            }
            let mut capture_bytes = 0usize;
            for array in arrays {
                if let Some(width) = array.data_type().primitive_width() {
                    capture_bytes =
                        capture_bytes.saturating_add(indices.len().saturating_mul(width));
                } else {
                    for (row, &count) in counts.iter().enumerate() {
                        if count == 0 {
                            continue;
                        }
                        if row.is_multiple_of(256) {
                            self.check()?;
                        }
                        capture_bytes = capture_bytes.saturating_add(
                            slice_bytes(array.slice(row, 1).as_ref())?.saturating_mul(count),
                        );
                    }
                }
            }
            memory.try_grow(capture_bytes.saturating_mul(3))?;
            Ok(take_arrays(arrays, indices.as_ref(), None)?)
        })?;
        self.check()?;
        let output_bytes = match &evaluated {
            ColumnarValue::Scalar(_) => value_bytes(&evaluated, 0)?.saturating_mul(values.len()),
            ColumnarValue::Array(array) => slice_bytes(array.as_ref())?,
        };
        memory.try_grow(
            output_bytes
                .saturating_add(list_array.len().saturating_mul(16))
                .saturating_mul(2),
        )?;
        let transformed_values = evaluated.into_array(values.len())?;
        let field = match args.return_field.data_type() {
            DataType::List(field) | DataType::LargeList(field) => Arc::clone(field),
            _ => {
                return exec_err!(
                    "{} expected return_field to be a list, got {}",
                    self.name(),
                    args.return_field
                );
            }
        };
        let transformed_list = match list_array.data_type() {
            DataType::List(_) => {
                let list = list_array.as_list::<i32>();
                let adjusted_offsets = adjust_offsets_for_slice(list);
                Arc::new(ListArray::new(
                    field,
                    adjusted_offsets,
                    transformed_values,
                    list.nulls().cloned(),
                )) as ArrayRef
            }
            DataType::LargeList(_) => {
                let large_list = list_array.as_list::<i64>();
                let adjusted_offsets = adjust_offsets_for_slice(large_list);
                Arc::new(LargeListArray::new(
                    field,
                    adjusted_offsets,
                    transformed_values,
                    large_list.nulls().cloned(),
                )) as ArrayRef
            }
            other => return exec_err!("expected list, got {other}"),
        };
        self.check()?;
        Ok(ColumnarValue::Array(transformed_list))
    }
}

#[derive(Debug)]
struct CheckedFunction {
    function: Arc<ScalarUDF>,
    signature: Signature,
    runtime: Arc<RuntimeEnv>,
    cancelled: crate::CancellationToken,
    deadline: Instant,
}

impl PartialEq for CheckedFunction {
    fn eq(&self, other: &Self) -> bool {
        self.function == other.function
            && self.deadline == other.deadline
            && Arc::ptr_eq(&self.runtime, &other.runtime)
    }
}

impl Eq for CheckedFunction {}

impl Hash for CheckedFunction {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.function.hash(state);
        self.deadline.hash(state);
        Arc::as_ptr(&self.runtime).hash(state);
    }
}

impl CheckedFunction {
    fn check(&self) -> Result<()> {
        if self.cancelled.is_cancelled() {
            return exec_err!("query cancelled");
        }
        if Instant::now() >= self.deadline {
            return exec_err!("query deadline exceeded");
        }
        Ok(())
    }
}

impl ScalarUDFImpl for CheckedFunction {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn aliases(&self) -> &[String] {
        self.function.aliases()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        self.function.return_type(types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        self.function.return_field_from_args(args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.function.coerce_types(arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.check()?;
        let rows = args.number_rows;
        let scalar = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let scalar_sizes: Vec<Option<usize>> = args
            .args
            .iter()
            .map(|arg| match arg {
                ColumnarValue::Scalar(_) => value_bytes(arg, 0).map(Some),
                ColumnarValue::Array(_) => Ok(None),
            })
            .collect::<Result<_>>()?;
        let (bytes, reserve_bytes) = if matches!(
            self.name(),
            "array_concat" | "array_cat" | "list_concat" | "list_cat" | "make_array" | "make_list"
        ) {
            let mut single_or_total = 0usize;
            for (arg, cached) in args.args.iter().zip(&scalar_sizes) {
                match (arg, cached) {
                    (_, Some(sz)) => {
                        single_or_total = single_or_total.saturating_add(if scalar {
                            *sz
                        } else {
                            sz.saturating_mul(rows)
                        });
                    }
                    (ColumnarValue::Array(array), None) => {
                        single_or_total =
                            single_or_total.saturating_add(slice_bytes(array.as_ref())?);
                    }
                    _ => {}
                }
            }
            if scalar {
                let per_row = single_or_total.saturating_add(16);
                let total = per_row.saturating_mul(rows.max(1));
                // 3x scratch for the single scalar evaluation plus 1x broadcast if projected.
                let reserve = per_row.saturating_mul(rows.max(1).saturating_add(2));
                (total, reserve)
            } else {
                let total = single_or_total.saturating_add(rows.saturating_mul(16));
                (total, total.saturating_mul(3))
            }
        } else {
            let mut per_batch = 0usize;
            for row in 0..if scalar { 1 } else { rows } {
                if row.is_multiple_of(256) {
                    self.check()?;
                }
                per_batch = per_batch.saturating_add(row_bytes(
                    self.name(),
                    &args.args,
                    &scalar_sizes,
                    row,
                )?);
            }
            if scalar {
                let total = per_batch.saturating_mul(rows.max(1));
                let reserve = per_batch.saturating_mul(rows.max(1).saturating_add(2));
                (total, reserve)
            } else {
                (per_batch, per_batch.saturating_mul(3))
            }
        };
        // Include scratch space and Arrow's output builders.
        let memory = MemoryConsumer::new(format!("{} scalar allocation", self.name()))
            .register(&self.runtime.memory_pool);
        memory.try_grow(reserve_bytes)?;
        let result = if bytes >= 256 * 1024 {
            crate::blocking(|| self.function.invoke_with_args(args))
        } else {
            self.function.invoke_with_args(args)
        }?;
        self.check()?;
        Ok(result)
    }
}

fn text(value: &ColumnarValue, row: usize) -> Option<&str> {
    match value {
        ColumnarValue::Scalar(
            ScalarValue::Utf8(text) | ScalarValue::Utf8View(text) | ScalarValue::LargeUtf8(text),
        ) => text.as_deref(),
        ColumnarValue::Array(array) if row < array.len() && array.is_valid(row) => {
            match array.data_type() {
                DataType::Utf8 => Some(array.as_string::<i32>().value(row)),
                DataType::LargeUtf8 => Some(array.as_string::<i64>().value(row)),
                DataType::Utf8View => Some(array.as_string_view().value(row)),
                _ => None,
            }
        }
        _ => None,
    }
}

fn byte_len(value: &ColumnarValue, row: usize) -> usize {
    if let Some(value) = text(value, row) {
        return value.len();
    }
    match value {
        ColumnarValue::Scalar(
            ScalarValue::Binary(bytes)
            | ScalarValue::LargeBinary(bytes)
            | ScalarValue::BinaryView(bytes)
            | ScalarValue::FixedSizeBinary(_, bytes),
        ) => bytes.as_ref().map_or(0, Vec::len),
        ColumnarValue::Scalar(ScalarValue::Dictionary(_, inner)) => {
            byte_len(&ColumnarValue::Scalar(inner.as_ref().clone()), 0)
        }
        ColumnarValue::Array(array) if row < array.len() && array.is_valid(row) => {
            match array.data_type() {
                DataType::Binary => array.as_binary::<i32>().value(row).len(),
                DataType::LargeBinary => array.as_binary::<i64>().value(row).len(),
                DataType::BinaryView => array.as_binary_view().value(row).len(),
                DataType::FixedSizeBinary(size) => usize::try_from(*size).unwrap_or(0),
                DataType::Dictionary(_, _) => {
                    let dict = array.as_any_dictionary();
                    dict_key(dict.keys(), row)
                        .filter(|&index| index < dict.values().len())
                        .map_or(0, |index| {
                            byte_len(&ColumnarValue::Array(Arc::clone(dict.values())), index)
                        })
                }
                _ => 0,
            }
        }
        _ => 0,
    }
}

fn list_row_slice(value: &ColumnarValue, row: usize) -> Option<ArrayRef> {
    let (array, row): (&dyn Array, usize) = match value {
        ColumnarValue::Scalar(ScalarValue::List(array)) => (array.as_ref(), 0),
        ColumnarValue::Scalar(ScalarValue::LargeList(array)) => (array.as_ref(), 0),
        ColumnarValue::Scalar(ScalarValue::FixedSizeList(array)) => (array.as_ref(), 0),
        ColumnarValue::Scalar(ScalarValue::ListView(array)) => (array.as_ref(), 0),
        ColumnarValue::Scalar(ScalarValue::LargeListView(array)) => (array.as_ref(), 0),
        ColumnarValue::Array(array) => (array.as_ref(), row),
        _ => return None,
    };
    if row >= array.len() || !array.is_valid(row) {
        return None;
    }
    match array.data_type() {
        DataType::List(_) => Some(array.as_list::<i32>().value(row)),
        DataType::LargeList(_) => Some(array.as_list::<i64>().value(row)),
        DataType::FixedSizeList(_, _) => Some(array.as_fixed_size_list().value(row)),
        DataType::ListView(_) => Some(array.as_list_view::<i32>().value(row)),
        DataType::LargeListView(_) => Some(array.as_list_view::<i64>().value(row)),
        _ => None,
    }
}

fn array_leaf_count(array: &dyn Array) -> usize {
    match array.data_type() {
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            if array.is_empty() {
                0
            } else if array.null_count() == 0 {
                let offsets = list.value_offsets();
                let start = offsets[0] as usize;
                let end = offsets[list.len()] as usize;
                array_leaf_count(list.values().slice(start, end - start).as_ref())
            } else {
                (0..list.len())
                    .filter(|&i| list.is_valid(i))
                    .fold(0usize, |n, i| {
                        n.saturating_add(array_leaf_count(list.value(i).as_ref()))
                    })
            }
        }
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>();
            if array.is_empty() {
                0
            } else if array.null_count() == 0 {
                let offsets = list.value_offsets();
                let start = offsets[0] as usize;
                let end = offsets[list.len()] as usize;
                array_leaf_count(list.values().slice(start, end - start).as_ref())
            } else {
                (0..list.len())
                    .filter(|&i| list.is_valid(i))
                    .fold(0usize, |n, i| {
                        n.saturating_add(array_leaf_count(list.value(i).as_ref()))
                    })
            }
        }
        DataType::FixedSizeList(_, size) => {
            let list = array.as_fixed_size_list();
            if array.is_empty() {
                0
            } else if array.null_count() == 0 {
                let total = array.len().saturating_mul(*size as usize);
                array_leaf_count(list.values().slice(0, total).as_ref())
            } else {
                (0..list.len())
                    .filter(|&i| list.is_valid(i))
                    .fold(0usize, |n, i| {
                        n.saturating_add(array_leaf_count(list.value(i).as_ref()))
                    })
            }
        }
        DataType::ListView(_) => {
            let list = array.as_list_view::<i32>();
            (0..list.len())
                .filter(|&i| list.is_valid(i))
                .fold(0usize, |n, i| {
                    n.saturating_add(array_leaf_count(list.value(i).as_ref()))
                })
        }
        DataType::LargeListView(_) => {
            let list = array.as_list_view::<i64>();
            (0..list.len())
                .filter(|&i| list.is_valid(i))
                .fold(0usize, |n, i| {
                    n.saturating_add(array_leaf_count(list.value(i).as_ref()))
                })
        }
        _ => array.len(),
    }
}

fn integer(value: &ColumnarValue, row: usize) -> Option<i64> {
    match value {
        ColumnarValue::Scalar(ScalarValue::Int64(value)) => *value,
        ColumnarValue::Array(array)
            if array.data_type() == &DataType::Int64 && array.is_valid(row) =>
        {
            Some(array.as_primitive::<Int64Type>().value(row))
        }
        _ => None,
    }
}

fn dict_key(keys: &dyn Array, row: usize) -> Option<usize> {
    if !keys.is_valid(row) {
        return None;
    }
    match keys.data_type() {
        DataType::Int8 => usize::try_from(keys.as_primitive::<Int8Type>().value(row)).ok(),
        DataType::Int16 => usize::try_from(keys.as_primitive::<Int16Type>().value(row)).ok(),
        DataType::Int32 => usize::try_from(keys.as_primitive::<Int32Type>().value(row)).ok(),
        DataType::Int64 => usize::try_from(keys.as_primitive::<Int64Type>().value(row)).ok(),
        DataType::UInt8 => Some(usize::from(keys.as_primitive::<UInt8Type>().value(row))),
        DataType::UInt16 => Some(usize::from(keys.as_primitive::<UInt16Type>().value(row))),
        DataType::UInt32 => usize::try_from(keys.as_primitive::<UInt32Type>().value(row)).ok(),
        DataType::UInt64 => usize::try_from(keys.as_primitive::<UInt64Type>().value(row)).ok(),
        _ => None,
    }
}

// List slices share their child buffers. Follow the offsets before estimating
// the bytes copied into an output, including nested lists, structs, and dictionaries.
pub(crate) fn slice_bytes(array: &dyn Array) -> Result<usize> {
    if let Some(width) = array.data_type().primitive_width() {
        return Ok(array.len().saturating_mul(width));
    }
    let nested = |value: &dyn Fn(usize) -> ArrayRef| -> Result<usize> {
        let mut bytes = array.len().saturating_mul(16);
        for row in 0..array.len() {
            if array.is_valid(row) {
                bytes = bytes.saturating_add(slice_bytes(value(row).as_ref())?);
            }
        }
        Ok(bytes)
    };
    let total = match array.data_type() {
        DataType::Dictionary(key_type, _) => {
            let dict = array.as_any_dictionary();
            let keys = dict.keys();
            let values = dict.values();
            let mut bytes = array
                .len()
                .saturating_mul(key_type.primitive_width().unwrap_or(4));
            if let Some(width) = values.data_type().primitive_width() {
                bytes = bytes.saturating_add(
                    array
                        .len()
                        .saturating_sub(array.null_count())
                        .saturating_mul(width),
                );
            } else if array.len() <= 16 {
                for row in 0..array.len() {
                    if let Some(index) = dict_key(keys, row)
                        && index < values.len()
                    {
                        bytes = bytes.saturating_add(slice_bytes(values.slice(index, 1).as_ref())?);
                    }
                }
            } else {
                let mut seen: HashMap<usize, usize> = HashMap::new();
                for row in 0..array.len() {
                    if let Some(index) = dict_key(keys, row)
                        && index < values.len()
                    {
                        let entry = match seen.get(&index) {
                            Some(&size) => size,
                            None => {
                                let size = slice_bytes(values.slice(index, 1).as_ref())?;
                                seen.insert(index, size);
                                size
                            }
                        };
                        bytes = bytes.saturating_add(entry);
                    }
                }
            }
            bytes
        }
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            if array.is_empty() {
                0
            } else if array.null_count() == 0 {
                let offsets = list.value_offsets();
                let start = offsets[0] as usize;
                let end = offsets[list.len()] as usize;
                array.len().saturating_mul(16).saturating_add(slice_bytes(
                    list.values().slice(start, end - start).as_ref(),
                )?)
            } else {
                nested(&|i| list.value(i))?
            }
        }
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>();
            if array.is_empty() {
                0
            } else if array.null_count() == 0 {
                let offsets = list.value_offsets();
                let start = offsets[0] as usize;
                let end = offsets[list.len()] as usize;
                array.len().saturating_mul(16).saturating_add(slice_bytes(
                    list.values().slice(start, end - start).as_ref(),
                )?)
            } else {
                nested(&|i| list.value(i))?
            }
        }
        DataType::FixedSizeList(_, size) => {
            let list = array.as_fixed_size_list();
            if array.is_empty() {
                0
            } else if array.null_count() == 0 {
                let total_len = array.len().saturating_mul(*size as usize);
                array
                    .len()
                    .saturating_mul(16)
                    .saturating_add(slice_bytes(list.values().slice(0, total_len).as_ref())?)
            } else {
                nested(&|i| list.value(i))?
            }
        }
        DataType::ListView(_) => nested(&|i| array.as_list_view::<i32>().value(i))?,
        DataType::LargeListView(_) => nested(&|i| array.as_list_view::<i64>().value(i))?,
        DataType::Map(_, _) => {
            let map = array.as_map();
            if array.is_empty() {
                0
            } else if array.null_count() == 0 {
                let offsets = map.value_offsets();
                let start = offsets[0] as usize;
                let end = offsets[map.len()] as usize;
                array
                    .len()
                    .saturating_mul(16)
                    .saturating_add(slice_bytes(&map.entries().slice(start, end - start))?)
            } else {
                nested(&|i| Arc::new(map.value(i)))?
            }
        }
        DataType::Struct(_) => {
            let mut bytes = array.len();
            for column in array.as_struct().columns() {
                bytes = bytes.saturating_add(slice_bytes(column.as_ref())?);
            }
            bytes
        }
        DataType::Utf8View => {
            let view = array.as_string_view();
            let base = 16usize.saturating_mul(array.len());
            if view.null_count() == 0 {
                view.views()
                    .iter()
                    .fold(base, |n, &v| n.saturating_add((v as u32) as usize))
            } else {
                view.views().iter().enumerate().fold(base, |n, (i, &v)| {
                    if view.is_valid(i) {
                        n.saturating_add((v as u32) as usize)
                    } else {
                        n
                    }
                })
            }
        }
        DataType::BinaryView => {
            let view = array.as_binary_view();
            let base = 16usize.saturating_mul(array.len());
            if view.null_count() == 0 {
                view.views()
                    .iter()
                    .fold(base, |n, &v| n.saturating_add((v as u32) as usize))
            } else {
                view.views().iter().enumerate().fold(base, |n, (i, &v)| {
                    if view.is_valid(i) {
                        n.saturating_add((v as u32) as usize)
                    } else {
                        n
                    }
                })
            }
        }
        _ => array.to_data().get_slice_memory_size()?,
    };
    Ok(total)
}

fn value_bytes(value: &ColumnarValue, row: usize) -> Result<usize> {
    if let Some(value) = text(value, row) {
        return Ok(value.len().saturating_add(16));
    }
    match value {
        ColumnarValue::Scalar(ScalarValue::List(array)) => slice_bytes(array.as_ref()),
        ColumnarValue::Scalar(ScalarValue::LargeList(array)) => slice_bytes(array.as_ref()),
        ColumnarValue::Scalar(ScalarValue::FixedSizeList(array)) => slice_bytes(array.as_ref()),
        ColumnarValue::Scalar(ScalarValue::ListView(array)) => slice_bytes(array.as_ref()),
        ColumnarValue::Scalar(ScalarValue::LargeListView(array)) => slice_bytes(array.as_ref()),
        ColumnarValue::Scalar(ScalarValue::Struct(array)) => slice_bytes(array.as_ref()),
        ColumnarValue::Scalar(ScalarValue::Map(array)) => slice_bytes(array.as_ref()),
        ColumnarValue::Scalar(value) => Ok(value.size()),
        ColumnarValue::Array(array) => {
            if let Some(width) = array.data_type().primitive_width() {
                return Ok(width);
            }
            slice_bytes(array.slice(row, 1).as_ref())
        }
    }
}

fn scalar(value: &ColumnarValue, row: usize) -> Result<ScalarValue> {
    match value {
        ColumnarValue::Scalar(value) => Ok(value.clone()),
        ColumnarValue::Array(array) => ScalarValue::try_from_array(array, row),
    }
}

const DAY: i128 = 86_400_000_000_000;

fn time_coordinate(value: &ScalarValue) -> Option<i128> {
    match value {
        ScalarValue::Date32(Some(v)) => Some(i128::from(*v) * DAY),
        ScalarValue::Date64(Some(v)) | ScalarValue::TimestampMillisecond(Some(v), _) => {
            Some(i128::from(*v) * 1_000_000)
        }
        ScalarValue::TimestampSecond(Some(v), _) => Some(i128::from(*v) * 1_000_000_000),
        ScalarValue::TimestampMicrosecond(Some(v), _) => Some(i128::from(*v) * 1_000),
        ScalarValue::TimestampNanosecond(Some(v), _) => Some(i128::from(*v)),
        _ => None,
    }
}

fn range_bytes(args: &[ColumnarValue], row: usize, inclusive: bool) -> Result<usize> {
    let (distance, step) = if args[0].data_type() == DataType::Int64 {
        let start = if args.len() == 1 {
            Some(0)
        } else {
            integer(&args[0], row)
        };
        let stop = integer(&args[usize::from(args.len() > 1)], row);
        let step = args.get(2).map_or(Some(1), |step| integer(step, row));
        let (Some(start), Some(stop), Some(step)) = (start, stop, step) else {
            return Ok(0);
        };
        (
            (i128::from(stop) - i128::from(start)) * i128::from(step.signum()),
            i128::from(step).abs(),
        )
    } else {
        if args.len() != 3 {
            return Ok(0);
        }
        let start = scalar(&args[0], row)?;
        let stop = scalar(&args[1], row)?;
        let (Some(begin), Some(end)) = (time_coordinate(&start), time_coordinate(&stop)) else {
            return Ok(0);
        };
        let ScalarValue::IntervalMonthDayNano(Some(interval)) = scalar(&args[2], row)? else {
            return Ok(0);
        };
        let (months, days, nanos) = IntervalMonthDayNanoType::to_parts(interval);
        let fixed = i128::from(days) * DAY + i128::from(nanos);
        let mut short = i128::from(months) * 28 * DAY + fixed;
        let mut long = i128::from(months) * 31 * DAY + fixed;
        let date = matches!(start.data_type(), DataType::Date32 | DataType::Date64);
        if date {
            // Truncate sub-day nanos toward zero so e.g. `1 month - 1 day` (+27..+30 days)
            // remains strictly monotonic instead of failing on mixed component signs.
            short = (short / DAY) * DAY;
            long = (long / DAY) * DAY;
        }
        if short == 0 || short.signum() != long.signum() {
            return exec_err!("range step must advance monotonically");
        }
        let step = short.abs().min(long.abs());
        (
            (end - begin) * short.signum() + if date { DAY } else { 0 },
            step,
        )
    };
    if step == 0 || distance < 0 {
        return Ok(0);
    }
    let count = if inclusive {
        distance / step + 1
    } else {
        (distance + step - 1) / step
    };
    Ok(usize::try_from(count)
        .unwrap_or(usize::MAX)
        .saturating_mul(8))
}

fn row_bytes(
    name: &str,
    args: &[ColumnarValue],
    scalar_sizes: &[Option<usize>],
    row: usize,
) -> Result<usize> {
    let string = |index| args.get(index).and_then(|arg| text(arg, row));
    let len = |index| string(index).map_or(0, str::len);
    let item_bytes = |index: usize| -> Result<usize> {
        if let Some(size) = scalar_sizes[index] {
            Ok(size)
        } else {
            value_bytes(&args[index], row)
        }
    };
    let count =
        || usize::try_from(integer(&args[1], row).unwrap_or_default().max(0)).unwrap_or(usize::MAX);
    let bytes = match name {
        "repeat" => len(0).saturating_mul(count()),
        "lpad" | "rpad" => {
            let fill = if args.len() == 2 {
                " "
            } else {
                string(2).unwrap_or_default()
            };
            let width = fill.chars().map(char::len_utf8).max().unwrap_or(0);
            count().saturating_mul(width).saturating_add(len(0))
        }
        "replace" => {
            let increase = len(2).saturating_sub(len(1));
            let occurrences = if len(1) == 0 {
                len(0).saturating_add(1)
            } else {
                len(0) / len(1)
            };
            len(0).saturating_add(occurrences.saturating_mul(increase))
        }
        "regexp_replace" => {
            let input = len(0);
            let replacement = string(2).unwrap_or_default();
            // Each capture reference can copy at most the input across disjoint matches.
            input
                .saturating_add(input.saturating_add(1).saturating_mul(replacement.len()))
                .saturating_add(
                    input.saturating_mul(replacement.bytes().filter(|&b| b == b'$').count()),
                )
        }
        "concat" => args.iter().fold(0usize, |total, arg| {
            total.saturating_add(byte_len(arg, row))
        }),
        "concat_ws" => {
            let separator = args.first().map_or(0, |arg| byte_len(arg, row));
            args.iter().skip(1).fold(0usize, |total, arg| {
                total
                    .saturating_add(byte_len(arg, row))
                    .saturating_add(separator)
            })
        }
        "array_repeat" => count().saturating_mul(item_bytes(0)?.saturating_add(8)),
        "array_resize" => {
            let fill = if args.len() > 2 {
                item_bytes(2)?.saturating_add(8)
            } else {
                8
            };
            item_bytes(0)?.saturating_add(count().saturating_mul(fill))
        }
        "array_to_string" | "list_to_string" | "array_join" | "list_join" => {
            let leaves =
                list_row_slice(&args[0], row).map_or(0, |slice| array_leaf_count(slice.as_ref()));
            let delimiter = args.get(1).map_or(0, |arg| byte_len(arg, row));
            let null_text = args.get(2).map_or(0, |arg| byte_len(arg, row));
            item_bytes(0)?
                .saturating_add(leaves.saturating_mul(16))
                .saturating_add(leaves.saturating_sub(1).saturating_mul(delimiter))
                .saturating_add(leaves.saturating_mul(null_text))
        }
        "array_replace_all" | "list_replace_all" | "array_replace_n" | "list_replace_n" => {
            let elements = list_row_slice(&args[0], row).map_or(0, |slice| slice.len());
            let replacements = if matches!(name, "array_replace_n" | "list_replace_n") {
                let limit = args
                    .get(3)
                    .and_then(|arg| integer(arg, row))
                    .unwrap_or_default()
                    .max(0);
                elements.min(usize::try_from(limit).unwrap_or(usize::MAX))
            } else {
                elements
            };
            let replacement = if args.len() > 2 {
                item_bytes(2)?.saturating_add(8)
            } else {
                0
            };
            item_bytes(0)?.saturating_add(replacements.saturating_mul(replacement))
        }
        "range" | "generate_series" | "__graphlake_cypher_range" => {
            range_bytes(args, row, name != "range")?
        }
        _ => unreachable!("only registered expanding functions use the allocation guard"),
    };
    // Builders may broadcast scalar inputs (including lists/structs) into a batch
    // before allocating output.
    let input = args.iter().enumerate().fold(0usize, |total, (i, _)| {
        total.saturating_add(scalar_sizes[i].unwrap_or(0))
    });
    Ok(bytes.saturating_add(input).saturating_add(16))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{DictionaryArray, Int32Array, StringArray, StringViewArray};

    #[test]
    fn slice_bytes_handles_dictionaries_without_false_oom_or_view_bypass() -> Result<()> {
        // Large dictionary (1000 * 1 KiB = ~1 MiB) where row 0 references a 4-byte entry.
        let mut dict_values = vec!["a".repeat(1024); 1000];
        dict_values[0] = "tiny".into();
        let values = Arc::new(StringArray::from(dict_values));
        let keys = Int32Array::from(vec![0; 16]);
        let dict = DictionaryArray::try_new(keys, values)?;
        let one_row = dict.slice(0, 1);
        let one_row_bytes = slice_bytes(&one_row)?;
        assert!(
            one_row_bytes < 4096,
            "1-row dictionary slice should not count whole dictionary: {one_row_bytes}"
        );

        // Dictionary(_, Utf8View) must count out-of-line string view buffers.
        let big = "x".repeat(4096);
        let view_values = Arc::new(StringViewArray::from(vec![big.as_str()]));
        let view_keys = Int32Array::from(vec![0; 32]);
        let view_dict = DictionaryArray::try_new(view_keys, view_values)?;
        let expanded = slice_bytes(&view_dict)?;
        assert!(
            expanded >= 32 * 4096,
            "Dictionary(_, Utf8View) must account for out-of-line bytes: {expanded}"
        );
        Ok(())
    }

    #[test]
    fn range_bytes_allows_mixed_sign_monotonic_date_intervals() -> Result<()> {
        let interval = IntervalMonthDayNanoType::make_value(1, -1, 0);
        let args = [
            ColumnarValue::Scalar(ScalarValue::Date32(Some(0))),
            ColumnarValue::Scalar(ScalarValue::Date32(Some(365))),
            ColumnarValue::Scalar(ScalarValue::IntervalMonthDayNano(Some(interval))),
        ];
        let bytes = range_bytes(&args, 0, true)?;
        assert!(bytes > 0 && bytes < 10_000, "unexpected bytes: {bytes}");
        Ok(())
    }

    #[test]
    fn binary_concat_and_array_expanders_account_for_output_bytes() -> Result<()> {
        use datafusion::arrow::array::{BinaryArray, Int64Array, ListArray};
        use datafusion::arrow::buffer::OffsetBuffer;
        use datafusion::arrow::datatypes::Field;

        let bin = Arc::new(BinaryArray::from(vec![vec![0u8; 4096].as_slice()]));
        let concat_args = [
            ColumnarValue::Array(bin.clone()),
            ColumnarValue::Array(bin.clone()),
        ];
        let concat_bytes = row_bytes("concat", &concat_args, &[None, None], 0)?;
        assert!(concat_bytes >= 8192, "expected >= 8192, got {concat_bytes}");

        let ws_args = [
            ColumnarValue::Scalar(ScalarValue::Binary(Some(vec![1u8; 1024]))),
            ColumnarValue::Array(bin.clone()),
            ColumnarValue::Array(bin),
        ];
        let ws_bytes = row_bytes("concat_ws", &ws_args, &[Some(1024), None, None], 0)?;
        assert!(ws_bytes >= 10240, "expected >= 10240, got {ws_bytes}");

        let elems = Arc::new(Int64Array::from((0..1000).collect::<Vec<i64>>()));
        let list = Arc::new(ListArray::new(
            Arc::new(Field::new("item", DataType::Int64, true)),
            OffsetBuffer::from_lengths([1000]),
            elems,
            None,
        ));
        let sep = ColumnarValue::Scalar(ScalarValue::Utf8(Some("x".repeat(500))));
        let join_args = [ColumnarValue::Array(list.clone()), sep];
        let join_bytes = row_bytes("array_to_string", &join_args, &[None, Some(516)], 0)?;
        assert!(
            join_bytes >= 999 * 500,
            "unexpected join bytes: {join_bytes}"
        );

        let rep_args = [
            ColumnarValue::Array(list),
            ColumnarValue::Scalar(ScalarValue::Int64(Some(1))),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("y".repeat(500)))),
        ];
        let rep_bytes = row_bytes(
            "array_replace_all",
            &rep_args,
            &[None, Some(8), Some(516)],
            0,
        )?;
        assert!(
            rep_bytes >= 1000 * 500,
            "unexpected replace bytes: {rep_bytes}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn array_transform_enforces_memory_budget() -> anyhow::Result<()> {
        use crate::engine::query::{Admission, EngineLimits, QueryOptions};
        let admission = Arc::new(Admission::new(EngineLimits::default())?);
        let options = QueryOptions {
            memory_bytes: 1024 * 1024,
            spill_bytes: 0,
            ..Default::default()
        };
        let scope = Arc::new(QueryScope::new(options, &admission).await?);
        let ctx = scope.graph_session();
        let df = ctx
            .sql("SELECT array_transform(range(1, 50000), x -> s) FROM (SELECT repeat('a', 10000) AS s)")
            .await?;
        let err = df
            .collect()
            .await
            .expect_err("over-budget array_transform must fail");
        assert!(
            format!("{err:#}").contains("scalar allocation"),
            "unexpected error: {err:#}"
        );
        Ok(())
    }
}
