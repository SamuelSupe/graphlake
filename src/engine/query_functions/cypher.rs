mod arithmetic;
pub(in crate::engine) mod collect;
mod entity;
mod hydrate;
mod map;
mod numeric_distinct;
mod range;
pub(in crate::engine) mod reduce;
mod sum;

use std::{
    cmp::Ordering,
    hash::{Hash, Hasher},
    sync::Arc,
};

use datafusion::{
    arrow::{
        array::{
            Array, ArrayRef, AsArray, BinaryBuilder, BooleanArray, BooleanBuilder, Float64Array,
            Int64Array, ListArray, MutableArrayData, StructArray, make_array, new_null_array,
            types::{Float32Type, Float64Type, Int64Type},
        },
        buffer::{NullBuffer, OffsetBuffer},
        compute::{cast, interleave, kernels::zip::zip, take},
        datatypes::{DataType, Field, Fields},
        row::{RowConverter, SortField},
    },
    common::{Result, ScalarValue, exec_err},
    execution::{
        memory_pool::{MemoryConsumer, MemoryReservation},
        runtime_env::RuntimeEnv,
    },
    logical_expr::{
        BinaryExpr, ColumnarValue, Expr, Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
        Signature, Volatility,
        expr::InList,
        expr_fn,
        simplify::{ExprSimplifyResult, SimplifyContext},
        type_coercion::binary::BinaryTypeCoercer,
    },
    prelude::SessionContext,
};
use rustc_hash::FxHashSet;

#[derive(Clone, Debug)]
pub(super) struct ScopeGuard {
    pub(super) runtime: Arc<RuntimeEnv>,
    pub(super) cancelled: crate::CancellationToken,
    pub(super) deadline: tokio::time::Instant,
}

impl ScopeGuard {
    pub(super) fn from_scope(scope: &crate::engine::query::QueryScope) -> Self {
        Self {
            runtime: Arc::clone(&scope.runtime),
            cancelled: scope.options.cancellation.clone(),
            deadline: scope.deadline,
        }
    }

    pub(super) fn check(&self) -> Result<()> {
        if self.cancelled.is_cancelled() {
            return exec_err!("query cancelled");
        }
        if tokio::time::Instant::now() >= self.deadline {
            return exec_err!("query deadline exceeded");
        }
        Ok(())
    }

    pub(super) fn reserve(&self, label: &str, bytes: usize) -> Result<Option<MemoryReservation>> {
        self.check()?;
        if bytes == 0 {
            return Ok(None);
        }
        let reservation = MemoryConsumer::new(label).register(&self.runtime.memory_pool);
        reservation.try_grow(bytes)?;
        Ok(Some(reservation))
    }

    pub(super) fn reserve_arrays(
        &self,
        label: &str,
        arrays: &[ArrayRef],
    ) -> Result<Option<MemoryReservation>> {
        self.check()?;
        let mut bytes = 0usize;
        for array in arrays {
            bytes = bytes.saturating_add(crate::engine::query::allocation::slice_bytes(
                array.as_ref(),
            )?);
        }
        self.reserve(label, bytes)
    }
}

impl PartialEq for ScopeGuard {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.runtime, &other.runtime) && self.deadline == other.deadline
    }
}

impl Eq for ScopeGuard {}

impl Hash for ScopeGuard {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.runtime).hash(state);
        self.deadline.hash(state);
    }
}

pub(super) fn reserve_scalar_broadcast(
    args: &[ColumnarValue],
    number_rows: usize,
    label: &str,
    guard: Option<&ScopeGuard>,
) -> Result<Option<MemoryReservation>> {
    let Some(guard) = guard else {
        return Ok(None);
    };
    guard.check()?;
    if number_rows <= 1 {
        return Ok(None);
    }
    let mut bytes = 0usize;
    for arg in args {
        if let ColumnarValue::Scalar(scalar) = arg {
            let one = crate::engine::query::allocation::slice_bytes(
                scalar.to_array_of_size(1)?.as_ref(),
            )?;
            bytes = bytes.saturating_add(one.saturating_mul(number_rows));
        }
    }
    if bytes == 0 {
        return Ok(None);
    }
    let reservation = MemoryConsumer::new(label).register(&guard.runtime.memory_pool);
    reservation.try_grow(bytes)?;
    Ok(Some(reservation))
}

#[cfg(test)]
fn register_inner(context: &SessionContext, scope: Option<&crate::engine::query::QueryScope>) {
    register_stateless(context);
    register_scoped(context, scope);
}

pub(super) fn register_stateless(context: &SessionContext) {
    context.register_udf(ScalarUDF::from(Size(Signature::any(
        1,
        Volatility::Immutable,
    ))));
    sum::register(context);
    range::register(context);
}

pub(super) fn register_scoped(
    context: &SessionContext,
    scope: Option<&crate::engine::query::QueryScope>,
) {
    let guard = scope.map(ScopeGuard::from_scope);
    for (name, signature) in [
        (
            "__graphlake_cypher_property",
            Signature::variadic_any(Volatility::Immutable),
        ),
        (
            "__graphlake_cypher_case",
            Signature::any(2, Volatility::Immutable),
        ),
    ] {
        context.register_udf(ScalarUDF::from(Property {
            name,
            signature,
            guard: guard.clone(),
        }));
    }
    context.register_udf(ScalarUDF::from(CypherList {
        signature: Signature::variadic_any(Volatility::Immutable),
        guard: guard.clone(),
    }));
    entity::register(context, guard.clone());
    hydrate::register(context, guard.clone());
    arithmetic::register(context, guard.clone());
    map::register(context, guard.clone());
    numeric_distinct::register(context, guard.clone());
    for mode in [
        KeyMode::Equivalence,
        KeyMode::Order,
        KeyMode::GremlinOrder,
        KeyMode::Capture,
    ] {
        context.register_udf(ScalarUDF::from(ValueKey {
            mode,
            signature: Signature::any(1, Volatility::Immutable),
            guard: guard.clone(),
        }));
    }
    for (name, arity) in [
        ("__graphlake_cypher_equals", 2),
        ("__graphlake_cypher_in", 2),
        ("__graphlake_cypher_compare", 3),
    ] {
        context.register_udf(ScalarUDF::from(Predicate {
            name,
            signature: Signature::any(arity, Volatility::Immutable),
            guard: guard.clone(),
        }));
    }
}

const VARIANT: &str = "graphlake.cypher.variant";

#[derive(Debug, PartialEq, Eq, Hash)]
struct Property {
    name: &'static str,
    signature: Signature,
    guard: Option<ScopeGuard>,
}

fn normalized(ty: &DataType) -> DataType {
    match ty {
        DataType::Dictionary(_, value) => normalized(value),
        ty if text_type(ty) => DataType::Utf8View,
        ty => ty.clone(),
    }
}

pub(super) fn value_types(ty: &DataType, types: &mut Vec<DataType>) {
    if let DataType::Struct(fields) = ty
        && is_variant(fields)
    {
        for field in fields {
            value_types(field.data_type(), types);
        }
    } else if !ty.is_null() {
        types.push(normalized(ty));
    }
}

fn common_value_type<'a>(inputs: impl Iterator<Item = &'a DataType>) -> DataType {
    let mut types = Vec::new();
    for ty in inputs {
        value_types(ty, &mut types);
    }
    let items = types
        .iter()
        .filter_map(|ty| match ty {
            DataType::List(item) => Some(item.data_type()),
            _ => None,
        })
        .collect::<Vec<_>>();
    if items.len() > 1 {
        let list = DataType::new_list(common_value_type(items.into_iter()), true);
        types.retain(|ty| !matches!(ty, DataType::List(_)));
        types.push(list);
    }
    types.sort_by_cached_key(|ty| (ty.to_string(), ty.clone()));
    types.dedup();
    match types.as_slice() {
        [] => DataType::Null,
        [ty] => ty.clone(),
        types => {
            // Each slot has a native Arrow type. Slots have a stable order even
            // when a CASE or a later UNION adds types to an existing value.
            let fields = types
                .iter()
                .enumerate()
                .map(|(index, ty)| {
                    let name = if types[..index]
                        .iter()
                        .any(|previous| previous.to_string() == ty.to_string())
                    {
                        format!("{ty}_{index}")
                    } else {
                        ty.to_string()
                    };
                    Field::new(name, ty.clone(), true)
                        .with_metadata([(VARIANT.into(), "1".into())].into())
                })
                .collect::<Fields>();
            DataType::Struct(fields)
        }
    }
}

pub(super) fn flatten_value(array: ArrayRef, lanes: &mut Vec<ArrayRef>) {
    if let Some(record) = array.as_any().downcast_ref::<StructArray>()
        && is_variant(record.fields())
    {
        for child in record.flatten().1 {
            flatten_value(child, lanes);
        }
    } else if !array.data_type().is_null() {
        lanes.push(array);
    }
}

fn merge_values(arrays: Vec<ArrayRef>, ty: &DataType, rows: usize) -> Result<ArrayRef> {
    let mut lanes = Vec::new();
    for array in arrays {
        flatten_value(array, &mut lanes);
    }
    if let DataType::Struct(fields) = ty
        && is_variant(fields)
    {
        let columns = fields
            .iter()
            .map(|field| merge_lanes(&lanes, field.data_type(), rows))
            .collect::<Result<Vec<_>>>()?;
        let nulls = if columns.iter().any(|c| c.null_count() == 0) {
            None
        } else {
            let mut present = vec![false; rows];
            for col in &columns {
                if let Some(n) = col.nulls() {
                    for (i, slot) in present.iter_mut().enumerate() {
                        *slot |= n.is_valid(i);
                    }
                }
            }
            Some(NullBuffer::from(present))
        };
        Ok(Arc::new(StructArray::try_new(
            fields.clone(),
            columns,
            nulls,
        )?))
    } else {
        merge_lanes(&lanes, ty, rows)
    }
}

impl ScalarUDFImpl for Property {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        if self.name == "__graphlake_cypher_case" {
            if !matches!(&args[0], DataType::Struct(_) | DataType::Null) {
                return datafusion::common::plan_err!("CASE value must be a record");
            }
            let DataType::Struct(fields) = &args[1] else {
                return exec_err!("CASE branches must be a record");
            };
            return Ok(common_value_type(
                fields.iter().map(|field| field.data_type()),
            ));
        }
        Ok(common_value_type(args.iter()))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let _broadcast = reserve_scalar_broadcast(
            if self.name == "__graphlake_cypher_case" {
                &args.args[..1]
            } else {
                &args.args
            },
            args.number_rows,
            self.name,
            self.guard.as_ref(),
        )?;
        if self.name == "__graphlake_cypher_case" {
            if args.args[0].data_type().is_null() {
                return Ok(ColumnarValue::Array(new_null_array(
                    args.return_field.data_type(),
                    args.number_rows,
                )));
            }
            let input = args.args[0].to_array(args.number_rows)?;
            let Some(record) = input.as_any().downcast_ref::<StructArray>() else {
                return exec_err!("CASE value must be a record");
            };
            let _output_mem = match &self.guard {
                Some(guard) => {
                    guard.reserve_arrays("__graphlake_cypher_case output", &[Arc::clone(&input)])?
                }
                None => None,
            };
            let arrays = record.flatten().1;
            return Ok(ColumnarValue::Array(merge_values(
                arrays,
                args.return_field.data_type(),
                args.number_rows,
            )?));
        }
        let arrays = args
            .args
            .iter()
            .map(|arg| arg.to_array(args.number_rows))
            .collect::<Result<Vec<_>>>()?;
        if arrays.len() == 1 && arrays[0].data_type() == args.return_field.data_type() {
            return Ok(ColumnarValue::Array(arrays.into_iter().next().unwrap()));
        }
        let _output_mem = match &self.guard {
            Some(guard) => guard.reserve_arrays("__graphlake_cypher_property output", &arrays)?,
            None => None,
        };
        Ok(ColumnarValue::Array(merge_values(
            arrays,
            args.return_field.data_type(),
            args.number_rows,
        )?))
    }
}

fn cast_preserving_dict_nulls(array: &ArrayRef, ty: &DataType) -> Result<ArrayRef> {
    // Arrow 59.3.2's fast-path `Dictionary(_, Utf8|Binary) -> Utf8View|BinaryView`
    // (`view_from_dict_values`) ignores null entries in `dict.values()`.
    if let DataType::Dictionary(_, _) = array.data_type()
        && matches!(ty, DataType::Utf8View | DataType::BinaryView)
    {
        let dict = array.as_any_dictionary();
        if dict.values().logical_null_count() > 0 {
            let values = cast_preserving_dict_nulls(dict.values(), ty)?;
            return Ok(take(values.as_ref(), dict.keys(), None)?);
        }
    }
    Ok(cast(array, ty)?)
}

pub(super) fn merge_lanes(arrays: &[ArrayRef], ty: &DataType, rows: usize) -> Result<ArrayRef> {
    let arrays = arrays
        .iter()
        .filter_map(|a| {
            if a.data_type() == ty {
                return Some(Ok(Arc::clone(a)));
            }
            if let (DataType::List(item), Some(list)) = (ty, a.as_any().downcast_ref::<ListArray>())
            {
                return Some(
                    merge_values(
                        vec![Arc::clone(list.values())],
                        item.data_type(),
                        list.values().len(),
                    )
                    .and_then(|values| {
                        Ok(Arc::new(ListArray::try_new(
                            Arc::clone(item),
                            list.offsets().clone(),
                            values,
                            list.nulls().cloned(),
                        )?) as ArrayRef)
                    }),
                );
            }
            (!a.data_type().is_null() && normalized(a.data_type()) == *ty)
                .then(|| cast_preserving_dict_nulls(a, ty))
        })
        .collect::<Result<Vec<_>>>()?;
    if arrays.is_empty() {
        return Ok(new_null_array(ty, rows));
    }
    if arrays.len() == 1 {
        return Ok(arrays.into_iter().next().expect("single property lane"));
    }
    if arrays.len() == 2 {
        if arrays[0].null_count() == 0 {
            return Ok(Arc::clone(&arrays[0]));
        }
        if arrays[0].null_count() == rows {
            return Ok(Arc::clone(&arrays[1]));
        }
        let mask = datafusion::arrow::compute::is_not_null(arrays[0].as_ref())?;
        return Ok(zip(&mask, &arrays[0], &arrays[1])?);
    }
    let data = arrays
        .iter()
        .map(|array| array.to_data())
        .collect::<Vec<_>>();
    let mut merged = MutableArrayData::new(data.iter().collect(), true, rows);
    for index in 0..rows {
        if let Some(lane) = arrays.iter().position(|array| array.is_valid(index)) {
            merged.try_extend(lane, index, index + 1)?;
        } else {
            merged.try_extend_nulls(1)?;
        }
    }
    Ok(make_array(merged.freeze()))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct CypherList {
    signature: Signature,
    guard: Option<ScopeGuard>,
}

impl ScalarUDFImpl for CypherList {
    fn name(&self) -> &str {
        "__graphlake_cypher_list"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(DataType::new_list(common_value_type(args.iter()), true))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let _broadcast = reserve_scalar_broadcast(
            &args.args,
            args.number_rows,
            "__graphlake_cypher_list broadcast",
            self.guard.as_ref(),
        )?;
        let arrays = args
            .args
            .iter()
            .map(|arg| arg.to_array(args.number_rows))
            .collect::<Result<Vec<_>>>()?;
        let _output_mem = match &self.guard {
            Some(guard) => guard.reserve_arrays("__graphlake_cypher_list output", &arrays)?,
            None => None,
        };
        let types = arrays
            .iter()
            .map(|array| array.data_type().clone())
            .collect::<Vec<_>>();
        let width = arrays.len();
        let rows = args.number_rows;
        if width
            .checked_mul(rows)
            .is_none_or(|len| len > i32::MAX as usize)
        {
            return exec_err!("Cypher list exceeds the Arrow offset range");
        }
        let DataType::List(item) = self.return_type(&types)? else {
            unreachable!()
        };
        let arrays = arrays
            .into_iter()
            .map(|array| merge_values(vec![array], item.data_type(), rows))
            .collect::<Result<Vec<_>>>()?;
        let values = interleave_list(&arrays, item.data_type(), rows, self.guard.as_ref())?;
        let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(width, rows));
        Ok(ColumnarValue::Array(Arc::new(ListArray::try_new(
            item, offsets, values, None,
        )?)))
    }
}

fn interleave_list(
    arrays: &[ArrayRef],
    ty: &DataType,
    rows: usize,
    _guard: Option<&ScopeGuard>,
) -> Result<ArrayRef> {
    if arrays.is_empty() {
        return Ok(new_null_array(ty, 0));
    }
    if arrays.len() == 1 {
        return Ok(Arc::clone(&arrays[0]));
    }
    let width = arrays.len();
    let refs: Vec<&dyn Array> = arrays.iter().map(Arc::as_ref).collect();
    let mut indices = Vec::with_capacity(rows * width);
    for row in 0..rows {
        for lane in 0..width {
            indices.push((lane, row));
        }
    }
    Ok(interleave(&refs, &indices)?)
}

pub(in crate::engine) fn is_variant(fields: &Fields) -> bool {
    fields
        .first()
        .is_some_and(|field| field.metadata().contains_key(VARIANT))
}

#[cfg(test)]
mod memory_tests {
    use super::*;
    use datafusion::arrow::{array::Int64Array, datatypes::Int64Type};

    async fn scope(bytes: usize) -> anyhow::Result<crate::engine::query::QueryScope> {
        let admission = Arc::new(crate::engine::query::Admission::new(
            crate::EngineLimits::default(),
        )?);
        crate::engine::query::QueryScope::new(
            crate::QueryOptions {
                memory_bytes: bytes,
                ..Default::default()
            },
            &admission,
        )
        .await
    }

    #[tokio::test]
    async fn distinct_numeric_groups_reuse_set_budget() -> anyhow::Result<()> {
        let scope = scope(128 * 1024).await?;
        let guard = ScopeGuard::from_scope(&scope);
        let input = ListArray::from_iter_primitive::<Int64Type, _, _>(
            (0..128).map(|_| Some((0..64).map(Some))),
        );
        let result = distinct_list(Arc::new(input.clone()), Some(&guard))?;
        assert_eq!(result.as_any().downcast_ref::<ListArray>().unwrap(), &input);
        Ok(())
    }

    #[tokio::test]
    async fn scalar_in_duplicate_values_only_reserve_unique_keys() -> anyhow::Result<()> {
        use datafusion::arrow::array::BooleanArray;
        let scope = scope(4096).await?;
        let predicate = Predicate {
            name: "__graphlake_cypher_in",
            signature: Signature::any(2, Volatility::Immutable),
            guard: Some(ScopeGuard::from_scope(&scope)),
        };
        let list =
            ListArray::from_iter_primitive::<Int64Type, _, _>([Some((0..8192).map(|_| Some(7)))]);
        let input = Arc::new(Int64Array::from(vec![7, 8])) as ArrayRef;
        let result = predicate
            .invoke_scalar_in(&input, &ScalarValue::List(Arc::new(list)), 2)?
            .into_array(2)?;
        assert_eq!(
            result.as_any().downcast_ref::<BooleanArray>().unwrap(),
            &BooleanArray::from(vec![true, false])
        );
        Ok(())
    }

    #[tokio::test]
    async fn cypher_udf_edge_cases_and_dictionary_text_do_not_panic() -> anyhow::Result<()> {
        let scope = scope(4 * 1024 * 1024).await?;
        let context = scope.session();
        register_inner(&context, Some(&scope));

        let case_null = context
            .sql("SELECT __graphlake_cypher_case(NULL, named_struct('a', 1)) AS v")
            .await?
            .collect()
            .await?;
        assert_eq!(case_null.len(), 1);
        assert!(case_null[0].column(0).is_null(0));

        let bad_cmp = async {
            context
                .sql("SELECT __graphlake_cypher_compare(1, 2, 'bad') AS v")
                .await?
                .collect()
                .await
        }
        .await;
        assert!(bad_cmp.is_err(), "invalid compare operator must return Err");

        let dict_ops = context
            .sql(
                "SELECT \
                 __graphlake_cypher_add(arrow_cast('hi', 'Dictionary(Int32, Utf8)'), '_x') AS joined, \
                 __graphlake_cypher_size(arrow_cast('hello', 'Dictionary(Int32, Utf8)')) AS len",
            )
            .await?
            .collect()
            .await?;
        assert_eq!(dict_ops.len(), 1);
        assert_eq!(
            ScalarValue::try_from_array(dict_ops[0].column(0), 0)?,
            ScalarValue::Utf8View(Some("hi_x".into()))
        );
        assert_eq!(
            ScalarValue::try_from_array(dict_ops[0].column(1), 0)?,
            ScalarValue::UInt64(Some(5))
        );
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Predicate {
    name: &'static str,
    signature: Signature,
    guard: Option<ScopeGuard>,
}

impl ScalarUDFImpl for Predicate {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        if self.name == "__graphlake_cypher_in" && args.len() == 2 {
            if let Some(in_list) = simplify_cypher_in(&args[0], &args[1], info)? {
                return Ok(ExprSimplifyResult::Simplified(in_list));
            }
            return Ok(ExprSimplifyResult::Original(args));
        }
        let operator = match (self.name, args.as_slice()) {
            ("__graphlake_cypher_equals", [_, _]) => Some(Operator::Eq),
            (
                "__graphlake_cypher_compare",
                [
                    _,
                    _,
                    Expr::Literal(ScalarValue::Utf8(Some(op)) | ScalarValue::Utf8View(Some(op)), _),
                ],
            ) => sql_operator(op),
            _ => None,
        };
        if let Some(operator) = operator {
            let left = info.get_data_type(&args[0])?;
            let right = info.get_data_type(&args[1])?;
            if (plain_text_type(&left) && plain_text_type(&right))
                || (left == right && simple_comparable_type(&left))
            {
                return Ok(ExprSimplifyResult::Simplified(Expr::BinaryExpr(
                    BinaryExpr::new(
                        Box::new(args[0].clone()),
                        operator,
                        Box::new(args[1].clone()),
                    ),
                )));
            }
            // Float column vs finite float (or exact int) literal with exact IEEE NaN & -0.0 semantics.
            if let Some(simplified) =
                simplify_float_comparison(&args[0], &left, operator, &args[1], &right)
            {
                return Ok(ExprSimplifyResult::Simplified(simplified));
            }
            // Prefer narrowing an exact literal for predicate pushdown.
            // Otherwise widen both integers to DataFusion's lossless common type.
            if left.is_integer() && right.is_integer() {
                let operands = if left == right {
                    Some((args[0].clone(), args[1].clone()))
                } else if let Some(value) = integer_literal_as(&args[1], &left)? {
                    Some((args[0].clone(), value))
                } else if let Some(value) = integer_literal_as(&args[0], &right)? {
                    Some((value, args[1].clone()))
                } else if left.is_signed_integer() == right.is_signed_integer() {
                    let (lhs, rhs) =
                        BinaryTypeCoercer::new(&left, &operator, &right).get_input_types()?;
                    let widen = |expr: &Expr, actual: DataType, target: DataType| {
                        if actual == target {
                            expr.clone()
                        } else {
                            expr_fn::cast(expr.clone(), target)
                        }
                    };
                    Some((widen(&args[0], left, lhs), widen(&args[1], right, rhs)))
                } else {
                    None
                };
                if let Some((left, right)) = operands {
                    return Ok(ExprSimplifyResult::Simplified(Expr::BinaryExpr(
                        BinaryExpr::new(Box::new(left), operator, Box::new(right)),
                    )));
                }
            }
        }
        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let _left_broadcast = reserve_scalar_broadcast(
            &args.args[..1],
            args.number_rows,
            self.name,
            self.guard.as_ref(),
        )?;
        // Fast path: Cypher quantifiers (any/all/none) compile to `__graphlake_cypher_in(TRUE/FALSE, List<Boolean>)`.
        if self.name == "__graphlake_cypher_in"
            && let (
                ColumnarValue::Scalar(ScalarValue::Boolean(needle)),
                ColumnarValue::Array(list_arr),
            ) = (&args.args[0], &args.args[1])
            && let Some(list) = list_arr.as_any().downcast_ref::<ListArray>()
            && let Some(values) = list.values().as_any().downcast_ref::<BooleanArray>()
        {
            return Ok(ColumnarValue::Array(fast_bool_in_list(
                *needle, list, values,
            )));
        }
        let input = args.args[0].to_array(args.number_rows)?;
        if self.name == "__graphlake_cypher_in"
            && let ColumnarValue::Scalar(ref right_scalar) = args.args[1]
        {
            return self.invoke_scalar_in(&input, right_scalar, args.number_rows);
        }
        let _right_broadcast = reserve_scalar_broadcast(
            &args.args[1..2],
            args.number_rows,
            self.name,
            self.guard.as_ref(),
        )?;
        let right = args.args[1].to_array(args.number_rows)?;
        let scalar_op = if self.name == "__graphlake_cypher_compare"
            && let ColumnarValue::Scalar(scalar) = &args.args[2]
        {
            let ScalarValue::Utf8(Some(op)) = scalar.cast_to(&DataType::Utf8)? else {
                return exec_err!("missing comparison operator");
            };
            Some(op)
        } else {
            None
        };
        let eff_op = match self.name {
            "__graphlake_cypher_equals" => Some("="),
            "__graphlake_cypher_compare" => scalar_op.as_deref(),
            _ => None,
        };
        if let Some(op_str) = eff_op {
            if let Some(arr) = fast_columnar_compare(&input, &right, op_str)? {
                return Ok(ColumnarValue::Array(arr));
            }
        }
        let op = if self.name == "__graphlake_cypher_compare" && scalar_op.is_none() {
            Some(args.args[2].to_array(args.number_rows)?)
        } else {
            None
        };
        let mut output = BooleanBuilder::with_capacity(args.number_rows);
        for row in 0..args.number_rows {
            if row.is_multiple_of(256)
                && let Some(guard) = &self.guard
            {
                guard.check()?;
            }
            let left = unpack(ScalarValue::try_from_array(&input, row)?)?;
            let right = unpack(ScalarValue::try_from_array(&right, row)?)?;
            let result = match self.name {
                "__graphlake_cypher_in" => membership(&left, &right, self.guard.as_ref())?,
                "__graphlake_cypher_equals" => equal(&left, &right)?,
                _ => {
                    let row_op;
                    let op = if let Some(op) = scalar_op.as_deref() {
                        op
                    } else {
                        let op_array = op.as_ref().expect("comparison operator column");
                        let value =
                            ScalarValue::try_from_array(op_array, row)?.cast_to(&DataType::Utf8)?;
                        let ScalarValue::Utf8(Some(text)) = value else {
                            return exec_err!("missing comparison operator");
                        };
                        row_op = text;
                        row_op.as_str()
                    };
                    match op {
                        "=" => equal(&left, &right)?,
                        "<>" => equal(&left, &right)?.map(|same| !same),
                        _ if left.is_null() || right.is_null() => None,
                        _ if float(&left).is_some_and(f64::is_nan)
                            || float(&right).is_some_and(f64::is_nan) =>
                        {
                            Some(false)
                        }
                        _ => ordering(&left, &right)?
                            .map(|order| match op {
                                "<" => Ok(order.is_lt()),
                                "<=" => Ok(!order.is_gt()),
                                ">" => Ok(order.is_gt()),
                                ">=" => Ok(!order.is_lt()),
                                other => exec_err!("unsupported comparison operator {other}"),
                            })
                            .transpose()?,
                    }
                }
            };
            output.append_option(result);
        }
        Ok(ColumnarValue::Array(Arc::new(output.finish())))
    }
}

impl Predicate {
    fn invoke_scalar_in(
        &self,
        input: &ArrayRef,
        right_scalar: &ScalarValue,
        number_rows: usize,
    ) -> Result<ColumnarValue> {
        let right = unpack(right_scalar.clone())?;
        let mut output = BooleanBuilder::with_capacity(number_rows);
        if right.is_null() {
            for _ in 0..number_rows {
                output.append_null();
            }
            return Ok(ColumnarValue::Array(Arc::new(output.finish())));
        }
        let Some(items) = list_items(&right) else {
            return exec_err!("Cypher IN expects a list");
        };
        if items.is_empty() {
            for _ in 0..number_rows {
                output.append_value(false);
            }
            return Ok(ColumnarValue::Array(Arc::new(output.finish())));
        }
        // Fast typed Int64 -> Int64 set membership (zero ScalarValue / BigDecimal!).
        if *input.data_type() == DataType::Int64 && *items.data_type() == DataType::Int64 {
            let reservation = self.guard.as_ref().map(|guard| {
                MemoryConsumer::new("__graphlake_cypher_in set")
                    .register(&guard.runtime.memory_pool)
            });
            let rhs = items.as_primitive::<Int64Type>();
            let mut seen = FxHashSet::default();
            let mut has_null = false;
            let mut pending = 0usize;
            for i in 0..rhs.len() {
                if rhs.is_null(i) {
                    has_null = true;
                } else if seen.insert(rhs.value(i)) {
                    pending += 16;
                    if pending >= 4096
                        && let Some(res) = &reservation
                    {
                        res.try_grow(pending)?;
                        pending = 0;
                    }
                }
            }
            if pending > 0
                && let Some(res) = &reservation
            {
                res.try_grow(pending)?;
            }
            let lhs = input.as_primitive::<Int64Type>();
            let has_lhs_null = lhs.null_count() > 0;
            let vals = lhs.values();
            for row in 0..number_rows {
                if has_lhs_null && lhs.is_null(row) {
                    output.append_null();
                } else if seen.contains(&vals[row]) {
                    output.append_value(true);
                } else if has_null {
                    output.append_null();
                } else {
                    output.append_value(false);
                }
            }
            return Ok(ColumnarValue::Array(Arc::new(output.finish())));
        }
        // Fast typed text -> text set membership.
        if plain_text_type(input.data_type()) && plain_text_type(items.data_type()) {
            let reservation = self.guard.as_ref().map(|guard| {
                MemoryConsumer::new("__graphlake_cypher_in set")
                    .register(&guard.runtime.memory_pool)
            });
            let mut seen: ahash::AHashSet<&str> = ahash::AHashSet::new();
            let mut has_null = false;
            let mut pending = 0usize;
            for i in 0..items.len() {
                if items.is_null(i) {
                    has_null = true;
                } else {
                    let s = str_at(items.as_ref(), i);
                    if seen.insert(s) {
                        pending += s.len().saturating_add(32);
                        if pending >= 4096
                            && let Some(res) = &reservation
                        {
                            res.try_grow(pending)?;
                            pending = 0;
                        }
                    }
                }
            }
            if pending > 0
                && let Some(res) = &reservation
            {
                res.try_grow(pending)?;
            }
            let has_lhs_null = input.null_count() > 0;
            for row in 0..number_rows {
                if has_lhs_null && input.is_null(row) {
                    output.append_null();
                } else if seen.contains(str_at(input.as_ref(), row)) {
                    output.append_value(true);
                } else if has_null {
                    output.append_null();
                } else {
                    output.append_value(false);
                }
            }
            return Ok(ColumnarValue::Array(Arc::new(output.finish())));
        }
        let item_type = match items.data_type() {
            DataType::Dictionary(_, value) => value.as_ref(),
            other => other,
        };
        let flat_rhs = !item_type.is_nested();
        if flat_rhs && number_rows > 1 {
            let reservation = self.guard.as_ref().map(|guard| {
                MemoryConsumer::new("__graphlake_cypher_in set")
                    .register(&guard.runtime.memory_pool)
            });
            let mut seen = ahash::AHashSet::new();
            let mut has_null = false;
            let mut pending = 0usize;
            let mut encoders = FallbackEncoders::default();
            for index in 0..items.len() {
                if index.is_multiple_of(256)
                    && let Some(guard) = &self.guard
                {
                    guard.check()?;
                }
                let item = unpack(ScalarValue::try_from_array(&items, index)?)?;
                if item.is_null() {
                    has_null = true;
                    continue;
                }
                if float(&item).is_some_and(f64::is_nan) {
                    continue;
                }
                let mut key = Vec::new();
                encode_equivalence_with(item, &mut key, &mut encoders)?;
                if !seen.contains(&key) {
                    pending = pending.saturating_add(key.capacity().saturating_add(32));
                    if pending >= 4096
                        && let Some(reservation) = &reservation
                    {
                        reservation.try_grow(pending)?;
                        pending = 0;
                    }
                    seen.insert(key);
                }
            }
            if pending > 0
                && let Some(reservation) = &reservation
            {
                reservation.try_grow(pending)?;
            }
            let mut key = Vec::new();
            for row in 0..number_rows {
                if row.is_multiple_of(256)
                    && let Some(guard) = &self.guard
                {
                    guard.check()?;
                }
                let left = unpack(ScalarValue::try_from_array(input, row)?)?;
                let result = if left.is_null() {
                    None
                } else if float(&left).is_some_and(f64::is_nan) || left.data_type().is_nested() {
                    if has_null { None } else { Some(false) }
                } else {
                    key.clear();
                    encode_equivalence_with(left, &mut key, &mut encoders)?;
                    if seen.contains(&key) {
                        Some(true)
                    } else if has_null {
                        None
                    } else {
                        Some(false)
                    }
                };
                output.append_option(result);
            }
            return Ok(ColumnarValue::Array(Arc::new(output.finish())));
        }
        for row in 0..number_rows {
            if row.is_multiple_of(256)
                && let Some(guard) = &self.guard
            {
                guard.check()?;
            }
            let left = unpack(ScalarValue::try_from_array(input, row)?)?;
            output.append_option(membership(&left, &right, self.guard.as_ref())?);
        }
        Ok(ColumnarValue::Array(Arc::new(output.finish())))
    }
}

#[inline]
fn str_at(array: &dyn Array, row: usize) -> &str {
    match array.data_type() {
        DataType::Utf8 => array.as_string::<i32>().value(row),
        DataType::LargeUtf8 => array.as_string::<i64>().value(row),
        DataType::Utf8View => array.as_string_view().value(row),
        _ => unreachable!("plain text type"),
    }
}

fn simple_comparable_type(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Boolean
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(..)
            | DataType::Time32(..)
            | DataType::Time64(..)
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_)
            | DataType::Decimal128(..)
            | DataType::Decimal256(..)
    )
}

fn finite_float_literal(expr: &Expr, target_ty: &DataType) -> Option<f64> {
    let Expr::Literal(val, _) = expr else {
        return None;
    };
    let f = match val {
        ScalarValue::Float64(Some(v)) if *target_ty == DataType::Float64 => *v,
        ScalarValue::Float32(Some(v)) if *target_ty == DataType::Float32 => f64::from(*v),
        ScalarValue::Float32(Some(v)) if *target_ty == DataType::Float64 => f64::from(*v),
        ScalarValue::Int64(Some(v))
            if *target_ty == DataType::Float64 && v.unsigned_abs() <= (1u64 << 53) =>
        {
            *v as f64
        }
        ScalarValue::Int32(Some(v)) if *target_ty == DataType::Float64 => f64::from(*v),
        ScalarValue::UInt64(Some(v)) if *target_ty == DataType::Float64 && *v <= (1u64 << 53) => {
            *v as f64
        }
        ScalarValue::UInt32(Some(v)) if *target_ty == DataType::Float64 => f64::from(*v),
        _ => return None,
    };
    f.is_finite().then_some(f)
}

fn float_lit(ty: &DataType, v: f64) -> Expr {
    match ty {
        DataType::Float32 => Expr::Literal(ScalarValue::Float32(Some(v as f32)), None),
        _ => Expr::Literal(ScalarValue::Float64(Some(v)), None),
    }
}

fn flip_op(op: Operator) -> Option<Operator> {
    Some(match op {
        Operator::Eq => Operator::Eq,
        Operator::NotEq => Operator::NotEq,
        Operator::Lt => Operator::Gt,
        Operator::LtEq => Operator::GtEq,
        Operator::Gt => Operator::Lt,
        Operator::GtEq => Operator::LtEq,
        _ => return None,
    })
}

fn simplify_float_comparison(
    left: &Expr,
    left_ty: &DataType,
    op: Operator,
    right: &Expr,
    right_ty: &DataType,
) -> Option<Expr> {
    let (col, ty, op, c) = if matches!(left_ty, DataType::Float64 | DataType::Float32)
        && let Some(c) = finite_float_literal(right, left_ty)
    {
        (left.clone(), left_ty, op, c)
    } else if matches!(right_ty, DataType::Float64 | DataType::Float32)
        && let Some(c) = finite_float_literal(left, right_ty)
    {
        (right.clone(), right_ty, flip_op(op)?, c)
    } else {
        return None;
    };
    if col.is_volatile() {
        return None;
    }
    let bin = |lhs: Expr, o: Operator, rhs: Expr| {
        Expr::BinaryExpr(BinaryExpr::new(Box::new(lhs), o, Box::new(rhs)))
    };
    let pos_inf = float_lit(ty, f64::INFINITY);
    let neg_inf = float_lit(ty, f64::NEG_INFINITY);
    let pos_zero = float_lit(ty, 0.0);
    let neg_zero = float_lit(ty, -0.0);
    let lit = float_lit(ty, c);
    // Arrow total_cmp orders: -NaN < -Inf < neg < -0.0 < +0.0 < pos < +Inf < +NaN.
    // Combining bounds with ±Inf (and ±0.0 for zero) is 100% identical to IEEE/Cypher
    // semantics while enabling Parquet min/max row-group pruning and Arrow SIMD.
    Some(match op {
        Operator::Eq if c == 0.0 => bin(
            bin(col.clone(), Operator::GtEq, neg_zero),
            Operator::And,
            bin(col, Operator::LtEq, pos_zero),
        ),
        Operator::Eq => bin(col, Operator::Eq, lit),
        Operator::NotEq if c == 0.0 => bin(
            bin(col.clone(), Operator::Lt, neg_zero),
            Operator::Or,
            bin(col, Operator::Gt, pos_zero),
        ),
        Operator::NotEq => bin(col, Operator::NotEq, lit),
        Operator::Gt => bin(
            bin(
                col.clone(),
                Operator::Gt,
                if c == 0.0 { pos_zero } else { lit },
            ),
            Operator::And,
            bin(col, Operator::LtEq, pos_inf),
        ),
        Operator::GtEq => bin(
            bin(
                col.clone(),
                Operator::GtEq,
                if c == 0.0 { neg_zero } else { lit },
            ),
            Operator::And,
            bin(col, Operator::LtEq, pos_inf),
        ),
        Operator::Lt => bin(
            bin(col.clone(), Operator::GtEq, neg_inf),
            Operator::And,
            bin(col, Operator::Lt, if c == 0.0 { neg_zero } else { lit }),
        ),
        Operator::LtEq => bin(
            bin(col.clone(), Operator::GtEq, neg_inf),
            Operator::And,
            bin(col, Operator::LtEq, if c == 0.0 { pos_zero } else { lit }),
        ),
        _ => return None,
    })
}

fn simplify_cypher_in(left: &Expr, right: &Expr, info: &SimplifyContext) -> Result<Option<Expr>> {
    let left_ty = info.get_data_type(left)?;
    let supported =
        left_ty.is_integer() || plain_text_type(&left_ty) || simple_comparable_type(&left_ty);
    if !supported {
        return Ok(None);
    }
    let raw_items: Vec<Expr> = match right {
        Expr::ScalarFunction(func)
            if matches!(func.name(), "__graphlake_cypher_list" | "make_array") =>
        {
            if func.args.is_empty() || !func.args.iter().all(|e| matches!(e, Expr::Literal(..))) {
                return Ok(None);
            }
            func.args.clone()
        }
        Expr::Literal(val, _) => {
            if val.is_null() {
                return Ok(None);
            }
            let Some(arr) = list_items(val) else {
                return Ok(None);
            };
            if arr.is_empty() {
                return Ok(None);
            }
            let mut out = Vec::with_capacity(arr.len());
            for i in 0..arr.len() {
                out.push(Expr::Literal(ScalarValue::try_from_array(&arr, i)?, None));
            }
            out
        }
        _ => return Ok(None),
    };
    let mut coerced = Vec::with_capacity(raw_items.len());
    for item in raw_items {
        let Expr::Literal(val, meta) = item else {
            return Ok(None);
        };
        if val.is_null() {
            coerced.push(Expr::Literal(ScalarValue::try_from(&left_ty)?, meta));
            continue;
        }
        let item_ty = val.data_type();
        if item_ty == left_ty {
            coerced.push(Expr::Literal(val, meta));
        } else if plain_text_type(&left_ty) && plain_text_type(&item_ty) {
            coerced.push(Expr::Literal(val.cast_to(&left_ty)?, meta));
        } else if left_ty.is_integer() && item_ty.is_integer() {
            if let Some(expr) = integer_literal_as(&Expr::Literal(val, meta), &left_ty)? {
                coerced.push(expr);
            } else {
                return Ok(None);
            }
        } else {
            return Ok(None);
        }
    }
    Ok(Some(Expr::InList(InList {
        expr: Box::new(left.clone()),
        list: coerced,
        negated: false,
    })))
}

fn fast_bool_in_list(needle: Option<bool>, list: &ListArray, values: &BooleanArray) -> ArrayRef {
    let n = list.len();
    let offsets = list.value_offsets();
    let list_has_nulls = list.null_count() > 0;
    let vals_has_nulls = values.null_count() > 0;
    let mut out = BooleanBuilder::with_capacity(n);
    for row in 0..n {
        if list_has_nulls && list.is_null(row) {
            out.append_null();
            continue;
        }
        let start = offsets[row] as usize;
        let end = offsets[row + 1] as usize;
        if start == end {
            out.append_value(false);
            continue;
        }
        let Some(target) = needle else {
            out.append_null();
            continue;
        };
        let mut found = Some(false);
        for idx in start..end {
            if vals_has_nulls && values.is_null(idx) {
                found = None;
            } else if values.value(idx) == target {
                found = Some(true);
                break;
            }
        }
        out.append_option(found);
    }
    Arc::new(out.finish())
}

#[inline(always)]
fn cmp_f64_i64(f: f64, i: i64) -> Option<Ordering> {
    if f.is_nan() {
        return None;
    }
    if !f.is_finite() {
        return Some(if f.is_sign_positive() {
            Ordering::Greater
        } else {
            Ordering::Less
        });
    }
    // 2^63 = 9223372036854775808.0 is exactly representable in f64.
    const TWO_POW_63: f64 = 9_223_372_036_854_775_808.0;
    if f >= TWO_POW_63 {
        return Some(Ordering::Greater);
    }
    if f < -TWO_POW_63 {
        return Some(Ordering::Less);
    }
    let trunc = f.trunc();
    let fi = trunc as i64;
    match fi.cmp(&i) {
        Ordering::Equal => {
            if f > trunc {
                Some(Ordering::Greater)
            } else if f < trunc {
                Some(Ordering::Less)
            } else {
                Some(Ordering::Equal)
            }
        }
        ord => Some(ord),
    }
}

fn fast_columnar_compare(left: &ArrayRef, right: &ArrayRef, op: &str) -> Result<Option<ArrayRef>> {
    if left.len() != right.len() {
        return exec_err!("comparison inputs have mismatched lengths");
    }
    let n = left.len();
    // Fast Float64 vs Float64
    if let (Some(l), Some(r)) = (
        left.as_any().downcast_ref::<Float64Array>(),
        right.as_any().downcast_ref::<Float64Array>(),
    ) {
        let mut out = BooleanBuilder::with_capacity(n);
        let l_null = l.null_count() > 0;
        let r_null = r.null_count() > 0;
        let lv = l.values();
        let rv = r.values();
        for i in 0..n {
            if (l_null && l.is_null(i)) || (r_null && r.is_null(i)) {
                out.append_null();
                continue;
            }
            let a = lv[i];
            let b = rv[i];
            let res = match op {
                "=" => a == b,
                "<>" => a != b,
                "<" => a < b,
                "<=" => a <= b,
                ">" => a > b,
                ">=" => a >= b,
                other => return exec_err!("unsupported comparison operator {other}"),
            };
            out.append_value(res);
        }
        return Ok(Some(Arc::new(out.finish())));
    }
    // Fast Float64 vs Int64 (and reverse)
    if let (Some(l), Some(r)) = (
        left.as_any().downcast_ref::<Float64Array>(),
        right.as_any().downcast_ref::<Int64Array>(),
    ) {
        let mut out = BooleanBuilder::with_capacity(n);
        let l_null = l.null_count() > 0;
        let r_null = r.null_count() > 0;
        let lv = l.values();
        let rv = r.values();
        for i in 0..n {
            if (l_null && l.is_null(i)) || (r_null && r.is_null(i)) {
                out.append_null();
                continue;
            }
            let res = match (op, cmp_f64_i64(lv[i], rv[i])) {
                ("=", ord) => ord == Some(Ordering::Equal),
                ("<>", ord) => ord != Some(Ordering::Equal),
                ("<", Some(ord)) => ord.is_lt(),
                ("<=", Some(ord)) => !ord.is_gt(),
                (">", Some(ord)) => ord.is_gt(),
                (">=", Some(ord)) => !ord.is_lt(),
                ("<" | "<=" | ">" | ">=", None) => false,
                (other, _) => return exec_err!("unsupported comparison operator {other}"),
            };
            out.append_value(res);
        }
        return Ok(Some(Arc::new(out.finish())));
    }
    if left.as_any().is::<Int64Array>() && right.as_any().is::<Float64Array>() {
        let flipped = match op {
            "=" => "=",
            "<>" => "<>",
            "<" => ">",
            "<=" => ">=",
            ">" => "<",
            ">=" => "<=",
            other => return exec_err!("unsupported comparison operator {other}"),
        };
        return fast_columnar_compare(right, left, flipped);
    }
    // Fast Entity vs Entity (`=` and `<>`) without cloning properties!
    if matches!(op, "=" | "<>")
        && let (Some(ls), Some(rs)) = (
            left.as_any().downcast_ref::<StructArray>(),
            right.as_any().downcast_ref::<StructArray>(),
        )
        && entity::is_entity(ls.fields())
        && entity::is_entity(rs.fields())
        && plain_text_type(ls.column(0).data_type())
        && plain_text_type(rs.column(0).data_type())
        && plain_text_type(ls.column(1).data_type())
        && plain_text_type(rs.column(1).data_type())
        && let (Some(lk), Some(rk)) = (
            ls.column(2).as_any().downcast_ref::<ListArray>(),
            rs.column(2).as_any().downcast_ref::<ListArray>(),
        )
        && plain_text_type(lk.values().data_type())
        && plain_text_type(rk.values().data_type())
    {
        let invert = op == "<>";
        let l_null = ls.null_count() > 0;
        let r_null = rs.null_count() > 0;
        let l_kind = ls.column(0).as_ref();
        let r_kind = rs.column(0).as_ref();
        let l_label = ls.column(1).as_ref();
        let r_label = rs.column(1).as_ref();
        let l_off = lk.value_offsets();
        let r_off = rk.value_offsets();
        let l_vals = lk.values().as_ref();
        let r_vals = rk.values().as_ref();
        let mut out = BooleanBuilder::with_capacity(n);
        for i in 0..n {
            if (l_null && ls.is_null(i)) || (r_null && rs.is_null(i)) {
                out.append_null();
                continue;
            }
            let same = if str_at(l_kind, i) != str_at(r_kind, i)
                || str_at(l_label, i) != str_at(r_label, i)
            {
                false
            } else {
                let (ls0, le0) = (l_off[i] as usize, l_off[i + 1] as usize);
                let (rs0, re0) = (r_off[i] as usize, r_off[i + 1] as usize);
                if le0 - ls0 != re0 - rs0 {
                    false
                } else {
                    (0..le0 - ls0).all(|j| str_at(l_vals, ls0 + j) == str_at(r_vals, rs0 + j))
                }
            };
            out.append_value(if invert { !same } else { same });
        }
        return Ok(Some(Arc::new(out.finish())));
    }
    Ok(None)
}

fn unpack(value: ScalarValue) -> Result<ScalarValue> {
    if let ScalarValue::Dictionary(_, inner) = value {
        return unpack(*inner);
    }
    if let ScalarValue::Struct(values) = &value
        && is_variant(values.fields())
    {
        return values
            .columns()
            .iter()
            .find(|array| array.is_valid(0) && values.is_valid(0))
            .map_or(Ok(ScalarValue::Null), |array| {
                unpack(ScalarValue::try_from_array(array, 0)?)
            });
    }
    Ok(value)
}

fn list_items(value: &ScalarValue) -> Option<ArrayRef> {
    if value.is_null() {
        return None;
    }
    match value {
        ScalarValue::List(array) => Some(array.value(0)),
        ScalarValue::LargeList(array) => Some(array.value(0)),
        ScalarValue::FixedSizeList(array) => Some(array.value(0)),
        ScalarValue::ListView(array) => Some(array.value(0)),
        ScalarValue::LargeListView(array) => Some(array.value(0)),
        _ => None,
    }
}

fn membership(
    left: &ScalarValue,
    right: &ScalarValue,
    guard: Option<&ScopeGuard>,
) -> Result<Option<bool>> {
    if right.is_null() {
        return Ok(None);
    }
    let Some(items) = list_items(right) else {
        return exec_err!("Cypher IN expects a list");
    };
    let mut found = Some(false);
    for index in 0..items.len() {
        if index.is_multiple_of(256)
            && let Some(guard) = guard
        {
            guard.check()?;
        }
        match equal(left, &unpack(ScalarValue::try_from_array(&items, index)?)?)? {
            Some(true) => return Ok(Some(true)),
            None => found = None,
            Some(false) => {}
        }
    }
    Ok(found)
}

fn plain_text_type(value: &DataType) -> bool {
    matches!(
        value,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

pub(super) fn text_type(value: &DataType) -> bool {
    match value {
        DataType::Dictionary(_, inner) => text_type(inner),
        other => plain_text_type(other),
    }
}

fn integer_literal_as(expr: &Expr, ty: &DataType) -> Result<Option<Expr>> {
    let Expr::Literal(value, metadata) = expr else {
        return Ok(None);
    };
    let Ok(converted) = value.cast_to(ty) else {
        return Ok(None);
    };
    Ok((converted.cast_to(&value.data_type())? == *value)
        .then(|| Expr::Literal(converted, metadata.clone())))
}

fn sql_operator(op: &str) -> Option<Operator> {
    Some(match op {
        "=" => Operator::Eq,
        "<>" => Operator::NotEq,
        "<" => Operator::Lt,
        "<=" => Operator::LtEq,
        ">" => Operator::Gt,
        ">=" => Operator::GtEq,
        _ => return None,
    })
}

fn float(value: &ScalarValue) -> Option<f64> {
    match value {
        ScalarValue::Float16(value) => value.map(|value| f64::from(value.to_f32())),
        ScalarValue::Float32(value) => value.map(f64::from),
        ScalarValue::Float64(value) => *value,
        _ => None,
    }
}

fn numeric_order(left: &ScalarValue, right: &ScalarValue) -> Option<Ordering> {
    let a = float(left);
    let b = float(right);
    if let (Some(a), Some(b)) = (a, b) {
        return a.partial_cmp(&b);
    }
    if let Some(a) = a.filter(|n| !n.is_finite()) {
        return a.partial_cmp(&0.0);
    }
    if let Some(b) = b.filter(|n| !n.is_finite()) {
        return 0.0f64.partial_cmp(&b);
    }
    if left.data_type() == right.data_type() {
        return left.partial_cmp(right);
    }
    Some(crate::scalar::finite_decimal(left)?.cmp(&crate::scalar::finite_decimal(right)?))
}

fn ordering(left: &ScalarValue, right: &ScalarValue) -> Result<Option<Ordering>> {
    if let (Some(left), Some(right)) = (list_items(left), list_items(right)) {
        for index in 0..left.len().min(right.len()) {
            let a = unpack(ScalarValue::try_from_array(&left, index)?)?;
            let b = unpack(ScalarValue::try_from_array(&right, index)?)?;
            if a.is_null() || b.is_null() {
                return Ok(None);
            }
            let result = ordering(&a, &b)?;
            if result != Some(Ordering::Equal) {
                return Ok(result);
            }
        }
        return Ok(Some(left.len().cmp(&right.len())));
    }
    let left_id = entity::identity(left)?;
    let right_id = entity::identity(right)?;
    if left_id.is_some() || right_id.is_some() {
        return match (left_id, right_id) {
            (Some([left_kind, ..]), Some([right_kind, ..]))
                if equal(&left_kind, &right_kind)? == Some(true) =>
            {
                let mut a = Vec::new();
                let mut b = Vec::new();
                encode_order(left.clone(), &mut a, false)?;
                encode_order(right.clone(), &mut b, false)?;
                Ok(Some(a.cmp(&b)))
            }
            _ => Ok(None),
        };
    }
    let a = left.data_type();
    let b = right.data_type();
    Ok(if a.is_numeric() && b.is_numeric() {
        numeric_order(left, right)
    } else if text_type(&a) && text_type(&b) {
        left.cast_to(&DataType::Utf8)?
            .partial_cmp(&right.cast_to(&DataType::Utf8)?)
    } else if a == b {
        left.partial_cmp(right)
    } else {
        None
    })
}

fn equal(left: &ScalarValue, right: &ScalarValue) -> Result<Option<bool>> {
    if left.is_null() || right.is_null() {
        return Ok(None);
    }
    let left_id = entity::identity(left)?;
    let right_id = entity::identity(right)?;
    if left_id.is_some() || right_id.is_some() {
        return match (left_id, right_id) {
            (Some(left), Some(right)) => equal_items(left.into_iter().zip(right).map(Ok)),
            _ => Ok(Some(false)),
        };
    }
    if let (Some(left), Some(right)) = (list_items(left), list_items(right)) {
        if left.len() != right.len() {
            return Ok(Some(false));
        }
        return equal_items((0..left.len()).map(|index| {
            Ok((
                ScalarValue::try_from_array(&left, index)?,
                ScalarValue::try_from_array(&right, index)?,
            ))
        }));
    }
    if let (ScalarValue::Struct(left), ScalarValue::Struct(right)) = (left, right) {
        if left.num_columns() != right.num_columns()
            || left
                .fields()
                .iter()
                .any(|field| right.column_by_name(field.name()).is_none())
        {
            return Ok(Some(false));
        }
        return equal_items(
            left.fields()
                .iter()
                .zip(left.columns())
                .map(|(field, column)| {
                    let other = right.column_by_name(field.name()).expect("same map keys");
                    Ok((
                        ScalarValue::try_from_array(column, 0)?,
                        ScalarValue::try_from_array(other, 0)?,
                    ))
                }),
        );
    }
    if left.data_type() == right.data_type() && !left.data_type().is_numeric() {
        return Ok(Some(left == right));
    }
    Ok(Some(ordering(left, right)? == Some(Ordering::Equal)))
}

fn equal_items(
    items: impl Iterator<Item = Result<(ScalarValue, ScalarValue)>>,
) -> Result<Option<bool>> {
    let mut result = Some(true);
    for item in items {
        let (a, b) = item?;
        match equal(&unpack(a)?, &unpack(b)?)? {
            Some(false) => return Ok(Some(false)),
            None => result = None,
            Some(true) => {}
        }
    }
    Ok(result)
}

#[derive(Debug, PartialEq, Eq, Hash)]
enum KeyMode {
    Equivalence,
    Order,
    GremlinOrder,
    Capture,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ValueKey {
    mode: KeyMode,
    signature: Signature,
    guard: Option<ScopeGuard>,
}

impl ValueKey {
    fn encodes(&self, ty: &DataType) -> bool {
        self.mode == KeyMode::GremlinOrder || needs_equivalence_key(ty)
    }
}

impl ScalarUDFImpl for ValueKey {
    fn name(&self) -> &str {
        match self.mode {
            KeyMode::Equivalence => "__graphlake_cypher_equivalence",
            KeyMode::Order => "__graphlake_cypher_order",
            KeyMode::GremlinOrder => "__graphlake_gremlin_order",
            KeyMode::Capture => "__graphlake_cypher_capture_key",
        }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let ty = &args[0];
        Ok(if self.encodes(ty) {
            DataType::Binary
        } else {
            ty.clone()
        })
    }

    fn simplify(&self, mut args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        if !self.encodes(&info.get_data_type(&args[0])?) {
            return Ok(ExprSimplifyResult::Simplified(args.remove(0)));
        }
        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let _broadcast = reserve_scalar_broadcast(
            &args.args[..1],
            args.number_rows,
            self.name(),
            self.guard.as_ref(),
        )?;
        let input = args.args.remove(0);
        if !self.encodes(&input.data_type()) {
            return Ok(input);
        }
        let input = input.to_array(args.number_rows)?;
        Ok(ColumnarValue::Array(
            self.encode_array(input, self.mode != KeyMode::GremlinOrder)?,
        ))
    }
}

impl ValueKey {
    fn encode_array(&self, input: ArrayRef, allow_untagged_float: bool) -> Result<ArrayRef> {
        let reservation = self
            .guard
            .as_ref()
            .map(|guard| MemoryConsumer::new(self.name()).register(&guard.runtime.memory_pool));
        if self.mode == KeyMode::Capture {
            // A reusable CALL input must preserve values that compare equal
            // but behave differently in expressions, such as 1 and 1.0.
            let converter = RowConverter::new(vec![SortField::new(input.data_type().clone())])?;
            let rows = converter.convert_columns(&[input])?;
            if let Some(reservation) = &reservation {
                reservation.try_grow(rows.size().saturating_mul(2))?;
            }
            let mut keys = BinaryBuilder::with_capacity(rows.num_rows(), rows.size());
            for (index, row) in rows.iter().enumerate() {
                if index.is_multiple_of(1024)
                    && let Some(guard) = &self.guard
                {
                    guard.check()?;
                }
                keys.append_value(row.as_ref());
            }
            return Ok(Arc::new(keys.finish()));
        }
        let order_mode = matches!(self.mode, KeyMode::Order | KeyMode::GremlinOrder);
        let gremlin = self.mode == KeyMode::GremlinOrder;
        let ty = input.data_type();
        // Fast vectorized Float64 / Float32 path (only when untagged binary floats are compatible).
        if allow_untagged_float && *ty == DataType::Float64 {
            let arr = input.as_primitive::<Float64Type>();
            let n = arr.len();
            if let Some(reservation) = &reservation {
                reservation.try_grow(n.saturating_mul(12))?;
            }
            let mut keys = BinaryBuilder::with_capacity(n, n.saturating_mul(8));
            let has_nulls = arr.null_count() > 0;
            let vals = arr.values();
            if order_mode {
                for i in 0..n {
                    if has_nulls && arr.is_null(i) {
                        keys.append_null();
                    } else {
                        keys.append_value(f64_order_bytes(vals[i]));
                    }
                }
            } else {
                for i in 0..n {
                    if has_nulls && arr.is_null(i) {
                        keys.append_value([0u8]);
                    } else {
                        keys.append_value(f64_equiv_bytes(vals[i]));
                    }
                }
            }
            return Ok(Arc::new(keys.finish()));
        }
        if allow_untagged_float && *ty == DataType::Float32 {
            let arr = input.as_primitive::<Float32Type>();
            let n = arr.len();
            if let Some(reservation) = &reservation {
                reservation.try_grow(n.saturating_mul(8))?;
            }
            let mut keys = BinaryBuilder::with_capacity(n, n.saturating_mul(4));
            let has_nulls = arr.null_count() > 0;
            let vals = arr.values();
            if order_mode {
                for i in 0..n {
                    if has_nulls && arr.is_null(i) {
                        keys.append_null();
                    } else {
                        keys.append_value(f32_order_bytes(vals[i]));
                    }
                }
            } else {
                for i in 0..n {
                    if has_nulls && arr.is_null(i) {
                        keys.append_value([0u8]);
                    } else {
                        keys.append_value(f32_equiv_bytes(vals[i]));
                    }
                }
            }
            return Ok(Arc::new(keys.finish()));
        }
        // Fast columnar Entity StructArray path — never touches or clones column 3 (`properties`)!
        if let Some(record) = input.as_any().downcast_ref::<StructArray>()
            && entity::is_entity(record.fields())
            && plain_text_type(record.column(0).data_type())
            && plain_text_type(record.column(1).data_type())
            && let Some(id_list) = record.column(2).as_any().downcast_ref::<ListArray>()
            && plain_text_type(id_list.values().data_type())
        {
            let n = record.len();
            let has_nulls = record.null_count() > 0;
            let kind_col = record.column(0).as_ref();
            let label_col = record.column(1).as_ref();
            let offsets = id_list.value_offsets();
            let id_vals = id_list.values().as_ref();
            let id_vals_null = id_vals.null_count() > 0;
            let mut keys = BinaryBuilder::with_capacity(n, n.saturating_mul(24));
            let mut key = Vec::with_capacity(64);
            let mut pending = 0usize;
            for i in 0..n {
                if i.is_multiple_of(1024)
                    && let Some(guard) = &self.guard
                {
                    guard.check()?;
                }
                if has_nulls && record.is_null(i) {
                    if order_mode {
                        keys.append_null();
                    } else {
                        keys.append_value([0u8]);
                    }
                    continue;
                }
                key.clear();
                let kind = str_at(kind_col, i);
                let label = str_at(label_col, i);
                let start = offsets[i] as usize;
                let end = offsets[i + 1] as usize;
                if order_mode {
                    key.push(if kind == "node" { 2 } else { 3 });
                    key.push(if gremlin { 5 } else { 6 });
                    encode_order_bytes(label.as_bytes(), &mut key);
                    key.push(if gremlin { 9 } else { 4 });
                    for idx in start..end {
                        if id_vals_null && id_vals.is_null(idx) {
                            key.push(if gremlin { 1 } else { 255 });
                        } else {
                            key.push(if gremlin { 5 } else { 6 });
                            encode_order_bytes(str_at(id_vals, idx).as_bytes(), &mut key);
                        }
                    }
                    key.push(0);
                } else {
                    key.push(8);
                    key.push(2);
                    encode_bytes(kind.as_bytes(), &mut key);
                    key.push(2);
                    encode_bytes(label.as_bytes(), &mut key);
                    key.push(3);
                    key.extend_from_slice(&(end - start).to_le_bytes());
                    for idx in start..end {
                        if id_vals_null && id_vals.is_null(idx) {
                            key.push(0);
                        } else {
                            key.push(2);
                            encode_bytes(str_at(id_vals, idx).as_bytes(), &mut key);
                        }
                    }
                }
                pending = pending.saturating_add(key.len().saturating_add(4));
                if pending >= 16384
                    && let Some(res) = &reservation
                {
                    res.try_grow(pending)?;
                    pending = 0;
                }
                keys.append_value(&key);
            }
            if pending > 0
                && let Some(res) = &reservation
            {
                res.try_grow(pending)?;
            }
            return Ok(Arc::new(keys.finish()));
        }
        // Fast Dictionary path: unconditionally encode unique values to Binary, then take by keys.
        // In order_mode key nulls map directly to NULL; in Equivalence mode key nulls must encode as [0u8].
        if let DataType::Dictionary(_, _) = ty
            && (order_mode || input.null_count() == 0)
        {
            let dict = input.as_any_dictionary();
            let values = dict.values();
            if values.len() < input.len() {
                let encoded_vals = self.encode_array(Arc::clone(values), false)?;
                return Ok(take(encoded_vals.as_ref(), dict.keys(), None)?);
            }
        }
        // Vectorized batch path for fallback scalar types (Date, Timestamp, Binary, etc.)
        // to avoid per-row RowConverter::new + ty.to_string() + to_array() allocations.
        let is_fallback_scalar = !ty.is_null()
            && !ty.is_numeric()
            && !text_type(ty)
            && *ty != DataType::Boolean
            && !ty.is_nested()
            && !matches!(ty, DataType::Dictionary(..));
        if is_fallback_scalar {
            let ty_name = ty.to_string();
            let converter = RowConverter::new(vec![SortField::new(ty.clone())])?;
            let rows = converter.convert_columns(&[Arc::clone(&input)])?;
            if let Some(reservation) = &reservation {
                reservation.try_grow(rows.size())?;
            }
            let mut keys = BinaryBuilder::with_capacity(input.len(), input.len() * 16);
            let mut key = Vec::new();
            let order_tag = if gremlin {
                match ty {
                    DataType::Date32 | DataType::Date64 | DataType::Timestamp(..) => 4,
                    _ => 12,
                }
            } else {
                9
            };
            let mut pending = 0usize;
            for index in 0..input.len() {
                if index.is_multiple_of(1024)
                    && let Some(guard) = &self.guard
                {
                    guard.check()?;
                }
                if input.is_null(index) {
                    if order_mode {
                        keys.append_null();
                    } else {
                        keys.append_value([0u8]);
                    }
                    continue;
                }
                key.clear();
                if order_mode {
                    key.push(order_tag);
                    encode_order_bytes(ty_name.as_bytes(), &mut key);
                    encode_order_bytes(rows.row(index).as_ref(), &mut key);
                } else {
                    key.push(5);
                    encode_bytes(ty_name.as_bytes(), &mut key);
                    encode_bytes(rows.row(index).as_ref(), &mut key);
                }
                pending = pending.saturating_add(key.len().saturating_add(4));
                if pending >= 16384
                    && let Some(res) = &reservation
                {
                    res.try_grow(pending)?;
                    pending = 0;
                }
                keys.append_value(&key);
            }
            if pending > 0
                && let Some(res) = &reservation
            {
                res.try_grow(pending)?;
            }
            return Ok(Arc::new(keys.finish()));
        }
        let mut keys = BinaryBuilder::new();
        let mut key = Vec::new();
        let mut encoders = FallbackEncoders::default();
        let mut pending = 0usize;
        for index in 0..input.len() {
            if index.is_multiple_of(256)
                && let Some(guard) = &self.guard
            {
                guard.check()?;
            }
            key.clear();
            let value = ScalarValue::try_from_array(&input, index)?;
            if order_mode {
                let value = unpack(value)?;
                if value.is_null() {
                    keys.append_null();
                    continue;
                }
                encode_order_with(value, &mut key, gremlin, &mut encoders)?;
            } else {
                encode_equivalence_with(value, &mut key, &mut encoders)?;
            }
            pending = pending.saturating_add(key.len().saturating_add(4));
            if pending >= 16384
                && let Some(res) = &reservation
            {
                res.try_grow(pending)?;
                pending = 0;
            }
            keys.append_value(&key);
        }
        if pending > 0
            && let Some(res) = &reservation
        {
            res.try_grow(pending)?;
        }
        Ok(Arc::new(keys.finish()))
    }
}

#[inline(always)]
fn f64_equiv_bytes(v: f64) -> [u8; 8] {
    let c = if v == 0.0 {
        0.0_f64
    } else if v.is_nan() {
        f64::from_bits(0x7FF8_0000_0000_0000)
    } else {
        v
    };
    c.to_le_bytes()
}

#[inline(always)]
fn f64_order_bytes(v: f64) -> [u8; 8] {
    let c = if v == 0.0 {
        0.0_f64
    } else if v.is_nan() {
        f64::from_bits(0x7FF8_0000_0000_0000)
    } else {
        v
    };
    let bits = c.to_bits();
    let ord = if (bits >> 63) != 0 {
        !bits
    } else {
        bits ^ (1u64 << 63)
    };
    ord.to_be_bytes()
}

#[inline(always)]
fn f32_equiv_bytes(v: f32) -> [u8; 4] {
    let c = if v == 0.0 {
        0.0_f32
    } else if v.is_nan() {
        f32::from_bits(0x7FC0_0000)
    } else {
        v
    };
    c.to_le_bytes()
}

#[inline(always)]
fn f32_order_bytes(v: f32) -> [u8; 4] {
    let c = if v == 0.0 {
        0.0_f32
    } else if v.is_nan() {
        f32::from_bits(0x7FC0_0000)
    } else {
        v
    };
    let bits = c.to_bits();
    let ord = if (bits >> 31) != 0 {
        !bits
    } else {
        bits ^ (1u32 << 31)
    };
    ord.to_be_bytes()
}

fn distinct_list(input: ArrayRef, guard: Option<&ScopeGuard>) -> Result<ArrayRef> {
    let Some(list) = input.as_any().downcast_ref::<ListArray>() else {
        return exec_err!("collect(DISTINCT) requires a list");
    };
    let DataType::List(field) = list.data_type() else {
        unreachable!("collect list type")
    };
    let reservation = guard.map(|guard| {
        MemoryConsumer::new("GraphLake DISTINCT numeric aggregate")
            .register(&guard.runtime.memory_pool)
    });
    if let Some(reservation) = &reservation {
        let estimated = crate::engine::query::allocation::slice_bytes(list.values().as_ref())?;
        reservation.try_grow(estimated)?;
    }
    // Fast typed Int64 & Float64 paths — zero ScalarValue, zero BigDecimal!
    if let Some(vals) = list.values().as_any().downcast_ref::<Int64Array>() {
        let mut out_vals = Vec::with_capacity(vals.len());
        let mut out_nulls = Vec::with_capacity(vals.len());
        let mut any_null = false;
        let mut lengths = Vec::with_capacity(list.len());
        let mut seen = FxHashSet::default();
        let has_nulls = vals.null_count() > 0;
        let raw = vals.values();
        for window in list.value_offsets().windows(2) {
            seen.clear();
            let mut saw_null = false;
            let start_len = out_vals.len();
            for index in window[0] as usize..window[1] as usize {
                if has_nulls && vals.is_null(index) {
                    if !saw_null {
                        saw_null = true;
                        any_null = true;
                        out_vals.push(0);
                        out_nulls.push(false);
                    }
                } else if seen.insert(raw[index]) {
                    out_vals.push(raw[index]);
                    out_nulls.push(true);
                }
            }
            lengths.push(out_vals.len() - start_len);
        }
        let array = Int64Array::new(
            out_vals.into(),
            any_null.then(|| NullBuffer::from(out_nulls)),
        );
        return Ok(Arc::new(ListArray::try_new(
            field.clone(),
            OffsetBuffer::from_lengths(lengths),
            Arc::new(array),
            list.nulls().cloned(),
        )?));
    }
    if let Some(vals) = list.values().as_any().downcast_ref::<Float64Array>() {
        let mut out_vals = Vec::with_capacity(vals.len());
        let mut out_nulls = Vec::with_capacity(vals.len());
        let mut any_null = false;
        let mut lengths = Vec::with_capacity(list.len());
        let mut seen = FxHashSet::default();
        let has_nulls = vals.null_count() > 0;
        let raw = vals.values();
        for window in list.value_offsets().windows(2) {
            seen.clear();
            let mut saw_null = false;
            let start_len = out_vals.len();
            for index in window[0] as usize..window[1] as usize {
                if has_nulls && vals.is_null(index) {
                    if !saw_null {
                        saw_null = true;
                        any_null = true;
                        out_vals.push(0.0);
                        out_nulls.push(false);
                    }
                } else {
                    let v = raw[index];
                    let k = u64::from_le_bytes(f64_equiv_bytes(v));
                    if seen.insert(k) {
                        out_vals.push(v);
                        out_nulls.push(true);
                    }
                }
            }
            lengths.push(out_vals.len() - start_len);
        }
        let array = Float64Array::new(
            out_vals.into(),
            any_null.then(|| NullBuffer::from(out_nulls)),
        );
        return Ok(Arc::new(ListArray::try_new(
            field.clone(),
            OffsetBuffer::from_lengths(lengths),
            Arc::new(array),
            list.nulls().cloned(),
        )?));
    }
    let data = list.values().to_data();
    let mut values = MutableArrayData::new(vec![&data], true, list.values().len());
    let mut lengths = Vec::with_capacity(list.len());
    let mut visited = 0usize;
    let mut scratch = Vec::new();
    let mut encoders = FallbackEncoders::default();
    for window in list.value_offsets().windows(2) {
        let set_memory = reservation
            .as_ref()
            .map(|reservation| reservation.new_empty());
        let mut seen: ahash::AHashSet<Vec<u8>> = ahash::AHashSet::new();
        let mut pending = 0usize;
        for index in window[0] as usize..window[1] as usize {
            visited += 1;
            if visited.is_multiple_of(256)
                && let Some(guard) = guard
            {
                guard.check()?;
            }
            scratch.clear();
            encode_equivalence_with(
                ScalarValue::try_from_array(list.values(), index)?,
                &mut scratch,
                &mut encoders,
            )?;
            if !seen.contains(&scratch) {
                let owned = scratch.clone();
                pending = pending.saturating_add(owned.capacity().saturating_add(32));
                if pending >= 4096
                    && let Some(memory) = &set_memory
                {
                    memory.try_grow(pending)?;
                    pending = 0;
                }
                seen.insert(owned);
                values.try_extend(0, index, index + 1)?;
            }
        }
        if pending > 0
            && let Some(memory) = &set_memory
        {
            memory.try_grow(pending)?;
        }
        lengths.push(seen.len());
    }
    Ok(Arc::new(ListArray::try_new(
        field.clone(),
        OffsetBuffer::from_lengths(lengths),
        make_array(values.freeze()),
        list.nulls().cloned(),
    )?))
}

fn needs_equivalence_key(ty: &DataType) -> bool {
    ty.is_nested() || ty.is_floating() || matches!(ty, DataType::Dictionary(..))
}

#[derive(Debug, Default)]
pub(super) struct FallbackEncoders(ahash::AHashMap<DataType, (String, RowConverter)>);

impl FallbackEncoders {
    fn get_or_insert(&mut self, ty: &DataType) -> Result<&(String, RowConverter)> {
        if !self.0.contains_key(ty) {
            let entry = (
                ty.to_string(),
                RowConverter::new(vec![SortField::new(ty.clone())])?,
            );
            self.0.insert(ty.clone(), entry);
        }
        Ok(self.0.get(ty).expect("inserted fallback encoder"))
    }
}

pub(super) fn encode_equivalence_with(
    value: ScalarValue,
    key: &mut Vec<u8>,
    encoders: &mut FallbackEncoders,
) -> Result<()> {
    let value = unpack(value)?;
    if value.is_null() {
        key.push(0);
    } else if let Some(identity) = entity::identity(&value)? {
        key.push(8);
        for part in identity {
            encode_equivalence_with(part, key, encoders)?;
        }
    } else if value.data_type().is_numeric() {
        key.push(1);
        encode_canonical_number(&value, key);
    } else if let ScalarValue::Utf8(Some(text))
    | ScalarValue::Utf8View(Some(text))
    | ScalarValue::LargeUtf8(Some(text)) = &value
    {
        key.push(2);
        encode_bytes(text.as_bytes(), key);
    } else if let ScalarValue::Boolean(Some(value)) = &value {
        key.push(if *value { 6 } else { 7 });
    } else if let Some(items) = list_items(&value) {
        key.push(3);
        key.extend_from_slice(&items.len().to_le_bytes());
        for index in 0..items.len() {
            encode_equivalence_with(ScalarValue::try_from_array(&items, index)?, key, encoders)?;
        }
    } else if let ScalarValue::Struct(record) = value {
        key.push(4);
        let mut fields = record
            .fields()
            .iter()
            .zip(record.columns())
            .collect::<Vec<_>>();
        fields.sort_unstable_by_key(|(field, _)| field.name());
        key.extend_from_slice(&fields.len().to_le_bytes());
        for (field, column) in fields {
            encode_bytes(field.name().as_bytes(), key);
            encode_equivalence_with(ScalarValue::try_from_array(column, 0)?, key, encoders)?;
        }
    } else {
        key.push(5);
        let ty = value.data_type();
        let (ty_name, converter) = encoders.get_or_insert(&ty)?;
        encode_bytes(ty_name.as_bytes(), key);
        let rows = converter.convert_columns(&[value.to_array()?])?;
        encode_bytes(rows.row(0).as_ref(), key);
    }
    Ok(())
}

fn encode_bytes(bytes: &[u8], key: &mut Vec<u8>) {
    key.extend_from_slice(&bytes.len().to_le_bytes());
    key.extend_from_slice(bytes);
}

// Cypher orders incomparable types for sorting, while comparison operators
// still return null for values without an ordering relation.
fn encode_order(value: ScalarValue, key: &mut Vec<u8>, gremlin: bool) -> Result<()> {
    let mut encoders = FallbackEncoders::default();
    encode_order_with(value, key, gremlin, &mut encoders)
}

fn encode_order_with(
    value: ScalarValue,
    key: &mut Vec<u8>,
    gremlin: bool,
    encoders: &mut FallbackEncoders,
) -> Result<()> {
    let value = unpack(value)?;
    if value.is_null() {
        key.push(if gremlin { 1 } else { 255 });
    } else if let Some([kind, label, id]) = entity::identity(&value)? {
        key.push(
            if matches!(kind, ScalarValue::Utf8(Some(name))
                | ScalarValue::Utf8View(Some(name))
                | ScalarValue::LargeUtf8(Some(name)) if name == "node")
            {
                2
            } else {
                3
            },
        );
        encode_order_with(label, key, gremlin, encoders)?;
        encode_order_with(id, key, gremlin, encoders)?;
    } else if let Some(items) = list_items(&value) {
        key.push(if gremlin { 9 } else { 4 });
        for index in 0..items.len() {
            encode_order_with(
                ScalarValue::try_from_array(&items, index)?,
                key,
                gremlin,
                encoders,
            )?;
        }
        key.push(0);
    } else if let ScalarValue::Struct(record) = &value {
        key.push(if gremlin { 11 } else { 1 });
        let mut fields = record
            .fields()
            .iter()
            .zip(record.columns())
            .collect::<Vec<_>>();
        fields.sort_unstable_by_key(|(field, _)| field.name());
        for (field, column) in fields {
            key.push(1);
            encode_order_bytes(field.name().as_bytes(), key);
            encode_order_with(
                ScalarValue::try_from_array(column, 0)?,
                key,
                gremlin,
                encoders,
            )?;
        }
        key.push(0);
    } else if let ScalarValue::Utf8(Some(text))
    | ScalarValue::Utf8View(Some(text))
    | ScalarValue::LargeUtf8(Some(text)) = &value
    {
        key.push(if gremlin { 5 } else { 6 });
        encode_order_bytes(text.as_bytes(), key);
    } else if let ScalarValue::Boolean(Some(value)) = value {
        key.extend_from_slice(&[if gremlin { 2 } else { 7 }, u8::from(value)]);
    } else if value.data_type().is_numeric() {
        key.push(if gremlin { 3 } else { 8 });
        encode_canonical_number(&value, key);
    } else {
        let ty = value.data_type();
        key.push(if gremlin {
            match ty {
                DataType::Date32 | DataType::Date64 | DataType::Timestamp(..) => 4,
                _ => 12,
            }
        } else {
            9
        });
        let (ty_name, converter) = encoders.get_or_insert(&ty)?;
        encode_order_bytes(ty_name.as_bytes(), key);
        let rows = converter.convert_columns(&[value.to_array()?])?;
        encode_order_bytes(rows.row(0).as_ref(), key);
    }
    Ok(())
}

fn integer_i128(value: &ScalarValue) -> Option<i128> {
    match value {
        ScalarValue::Int8(Some(v)) => Some(i128::from(*v)),
        ScalarValue::Int16(Some(v)) => Some(i128::from(*v)),
        ScalarValue::Int32(Some(v)) => Some(i128::from(*v)),
        ScalarValue::Int64(Some(v)) => Some(i128::from(*v)),
        ScalarValue::UInt8(Some(v)) => Some(i128::from(*v)),
        ScalarValue::UInt16(Some(v)) => Some(i128::from(*v)),
        ScalarValue::UInt32(Some(v)) => Some(i128::from(*v)),
        ScalarValue::UInt64(Some(v)) => Some(i128::from(*v)),
        _ => None,
    }
}

fn encode_canonical_number(value: &ScalarValue, key: &mut Vec<u8>) {
    if let Some(int_val) = integer_i128(value) {
        encode_order_decimal_i128(int_val, 0, key);
    } else if let Some((dec_val, scale)) = decimal_i128(value) {
        encode_order_decimal_i128(dec_val, scale, key);
    } else if let Some(f) = float(value) {
        if !f.is_finite() {
            key.push(if f.is_nan() {
                5
            } else if f.is_sign_positive() {
                4
            } else {
                0
            });
        } else if f == 0.0 {
            key.push(2);
        } else if f.fract() == 0.0 && f.abs() < 9_007_199_254_740_992.0 {
            encode_order_decimal_i128(f as i128, 0, key);
        } else if let Some(decimal) = crate::scalar::finite_decimal(value) {
            encode_order_bigdecimal(&decimal, key);
        } else {
            key.push(5);
        }
    } else if let Some(decimal) = crate::scalar::finite_decimal(value) {
        encode_order_bigdecimal(&decimal, key);
    } else {
        key.push(5);
    }
}

fn decimal_i128(value: &ScalarValue) -> Option<(i128, i64)> {
    match value {
        ScalarValue::Decimal32(Some(v), _, s) => Some((i128::from(*v), i64::from(*s))),
        ScalarValue::Decimal64(Some(v), _, s) => Some((i128::from(*v), i64::from(*s))),
        ScalarValue::Decimal128(Some(v), _, s) => Some((*v, i64::from(*s))),
        _ => None,
    }
}

fn encode_order_bigdecimal(decimal: &bigdecimal::BigDecimal, key: &mut Vec<u8>) {
    let (coefficient, scale) = decimal.normalized().as_bigint_and_exponent();
    let digits = coefficient.to_string();
    if digits == "0" {
        key.push(2);
    } else {
        let (negative, digits) = match digits.strip_prefix('-') {
            Some(digits) => (true, digits),
            None => (false, digits.as_str()),
        };
        key.push(if negative { 1 } else { 3 });
        let exponent = (digits.len() as i64 - scale) as u64 ^ (1 << 63);
        let bytes = exponent
            .to_be_bytes()
            .into_iter()
            .chain(digits.bytes())
            .chain(std::iter::once(0));
        key.extend(bytes.map(|byte| if negative { !byte } else { byte }));
    }
}

fn encode_order_decimal_i128(value: i128, scale: i64, key: &mut Vec<u8>) {
    if value == 0 {
        key.push(2);
        return;
    }
    let negative = value < 0;
    let mut mag = value.unsigned_abs();
    let mut buf = [0u8; 40];
    let mut pos = buf.len();
    while mag > 0 {
        pos -= 1;
        buf[pos] = b'0' + (mag % 10) as u8;
        mag /= 10;
    }
    let total_digits = (buf.len() - pos) as i64;
    let mut end = buf.len();
    while end > pos && buf[end - 1] == b'0' {
        end -= 1;
    }
    let digits = &buf[pos..end];
    key.push(if negative { 1 } else { 3 });
    let exponent = (total_digits - scale) as u64 ^ (1 << 63);
    let bytes = exponent
        .to_be_bytes()
        .into_iter()
        .chain(digits.iter().copied())
        .chain(std::iter::once(0));
    key.extend(bytes.map(|byte| if negative { !byte } else { byte }));
}

fn encode_order_bytes(bytes: &[u8], key: &mut Vec<u8>) {
    for byte in bytes {
        key.push(*byte);
        if *byte == 0 {
            key.push(255);
        }
    }
    key.extend_from_slice(&[0, 0]);
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Size(Signature);

impl ScalarUDFImpl for Size {
    fn name(&self) -> &str {
        "__graphlake_cypher_size"
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        if text_type(&args[0])
            || matches!(
                args[0],
                DataType::Null
                    | DataType::List(_)
                    | DataType::LargeList(_)
                    | DataType::FixedSizeList(_, _)
            )
        {
            Ok(DataType::UInt64)
        } else {
            datafusion::common::plan_err!("size() requires a string or list")
        }
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let mut kind = args.args[0].data_type();
        let function = if kind.is_null() {
            return args.args[0].cast_to(&DataType::UInt64, None);
        } else if text_type(&kind) {
            if matches!(kind, DataType::Dictionary(..)) {
                args.args[0] = match &args.args[0] {
                    ColumnarValue::Array(array) => ColumnarValue::Array(
                        cast_preserving_dict_nulls(array, &DataType::Utf8View)?,
                    ),
                    other => other.cast_to(&DataType::Utf8View, None)?,
                };
                args.arg_fields = vec![Arc::new(Field::new(
                    args.arg_fields[0].name(),
                    DataType::Utf8View,
                    args.arg_fields[0].is_nullable(),
                ))];
                kind = DataType::Utf8View;
            }
            datafusion::functions::unicode::character_length()
        } else {
            datafusion::functions_nested::length::array_length_udf()
        };
        args.return_field = Arc::new(Field::new("length", function.return_type(&[kind])?, true));
        function
            .invoke_with_args(args)?
            .cast_to(&DataType::UInt64, None)
    }
}
