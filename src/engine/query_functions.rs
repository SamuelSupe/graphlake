pub(super) mod cypher;

use std::sync::Arc;

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

use datafusion::{
    arrow::row::{RowConverter, SortField},
    arrow::{
        array::{
            Array, ArrayRef, AsArray, ListArray, MapArray, StringArray, StringBuilder,
            StringViewBuilder, StructArray,
        },
        buffer::OffsetBuffer,
        compute::{CastOptions, can_cast_types, cast, cast_with_options},
        datatypes::{DataType, Field, Fields, Int64Type},
        util::display::{ArrayFormatter, FormatOptions},
    },
    common::{Result, ScalarValue, exec_err, plan_err},
    logical_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
    },
    prelude::SessionContext,
};

#[cfg(test)]
fn register_inner(context: &SessionContext, scope: Option<&crate::engine::query::QueryScope>) {
    register_stateless(context);
    cypher::register_scoped(context, scope);
}

#[cfg(feature = "admin")]
pub(crate) fn register(context: &SessionContext) {
    register_stateless(context);
    cypher::register_scoped(context, None);
}

pub(in crate::engine) fn register_stateless(context: &SessionContext) {
    context.register_udf(ScalarUDF::from(Items(Signature::any(
        1,
        Volatility::Immutable,
    ))));
    context.register_udf(ScalarUDF::from(ElementId(Signature::any(
        2,
        Volatility::Immutable,
    ))));
    context.register_udf(ScalarUDF::from(GroupMap(Signature::any(
        1,
        Volatility::Immutable,
    ))));
    context.register_udf(ScalarUDF::from(TraverserText(Signature::any(
        1,
        Volatility::Immutable,
    ))));
    context.register_udf(ScalarUDF::from(Properties(Signature::any(
        1,
        Volatility::Immutable,
    ))));
    cypher::register_stateless(context);
    context.register_udf(ScalarUDF::from(QueryValue {
        name: "__graphlake_numeric_input",
        signature: Signature::variadic_any(Volatility::Immutable),
    }));
    for name in [
        "__graphlake_gremlin_number",
        "__graphlake_gremlin_repeat_depth",
        "__graphlake_gremlin_sum_zero",
        "__graphlake_gremlin_key",
        "__graphlake_cypher_index",
        "__graphlake_key_text",
    ] {
        context.register_udf(ScalarUDF::from(QueryValue {
            name,
            signature: Signature::any(1, Volatility::Immutable),
        }));
    }
}

pub(in crate::engine) fn register_scoped_only(
    context: &SessionContext,
    scope: &crate::engine::query::QueryScope,
) {
    cypher::register_scoped(context, Some(scope));
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Items(Signature);

impl ScalarUDFImpl for Items {
    fn name(&self) -> &str {
        "__graphlake_gremlin_items"
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(match &args[0] {
            DataType::List(field)
            | DataType::ListView(field)
            | DataType::LargeList(field)
            | DataType::LargeListView(field)
            | DataType::FixedSizeList(field, _)
            | DataType::Map(field, _) => DataType::List(field.clone()),
            scalar => DataType::new_list(scalar.clone(), true),
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let input = args.args[0].to_array(args.number_rows)?;
        let data_type = self.return_type(&[input.data_type().clone()])?;
        let DataType::List(field) = &data_type else {
            unreachable!()
        };
        let list = match input.data_type() {
            DataType::List(_) => input,
            DataType::ListView(_)
            | DataType::LargeList(_)
            | DataType::LargeListView(_)
            | DataType::FixedSizeList(_, _) => cast(&input, &data_type)?,
            DataType::Map(..) => {
                let map = input
                    .as_any()
                    .downcast_ref::<MapArray>()
                    .expect("Arrow map");
                Arc::new(ListArray::try_new(
                    field.clone(),
                    map.offsets().clone(),
                    Arc::new(map.entries().clone()),
                    map.nulls().cloned(),
                )?)
            }
            _ => Arc::new(ListArray::try_new(
                field.clone(),
                OffsetBuffer::from_lengths(std::iter::repeat_n(1, input.len())),
                input,
                None,
            )?),
        };
        Ok(ColumnarValue::Array(list))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ElementId(Signature);

impl ScalarUDFImpl for ElementId {
    fn name(&self) -> &str {
        "__graphlake_element_id"
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let label = cast(&args.args[0].to_array(args.number_rows)?, &DataType::Utf8)?;
        let key = cast(
            &args.args[1].to_array(args.number_rows)?,
            &DataType::new_list(DataType::Utf8, true),
        )?;
        let labels = label
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("Arrow text");
        let keys = key
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("Arrow list");
        let mut output = StringBuilder::new();
        let mut id = String::new();
        for (label, key) in labels.iter().zip(keys.iter()) {
            let (Some(label), Some(key)) = (label, key) else {
                output.append_null();
                continue;
            };
            let key = key
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("Arrow text");
            if key.null_count() > 0 {
                output.append_null();
                continue;
            }
            id.clear();
            crate::cypher::escape_id_component(label, &mut id);
            id.push('[');
            for (index, part) in key.iter().flatten().enumerate() {
                if index > 0 {
                    id.push(',');
                }
                crate::cypher::escape_id_component(part, &mut id);
            }
            id.push(']');
            output.append_value(&id);
        }
        Ok(ColumnarValue::Array(Arc::new(output.finish())))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct GroupMap(Signature);

impl ScalarUDFImpl for GroupMap {
    fn name(&self) -> &str {
        "__graphlake_gremlin_group_map"
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let DataType::List(item) = &args[0] else {
            return plan_err!("group entries must be a list");
        };
        let DataType::Struct(fields) = item.data_type() else {
            return plan_err!("group entries must contain key and value");
        };
        let [key, value] = fields.as_ref() else {
            return plan_err!("group entries must contain key and value");
        };
        let fields = Fields::from(vec![
            Field::new("key", key.data_type().clone(), false),
            Field::new("value", value.data_type().clone(), true),
        ]);
        Ok(DataType::Map(
            Arc::new(Field::new("entries", DataType::Struct(fields), false)),
            false,
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let input = args.args[0].to_array(args.number_rows)?;
        let map = self.return_type(&[input.data_type().clone()])?;
        let DataType::Map(field, _) = map else {
            unreachable!()
        };
        let DataType::Struct(fields) = field.data_type() else {
            unreachable!()
        };
        let list = input
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("Arrow list");
        let entries = list
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("Arrow struct");
        if entries.null_count() > 0 || entries.column(0).null_count() > 0 {
            return exec_err!("group entries must have non-null keys");
        }
        let entries = StructArray::try_new(fields.clone(), entries.columns().to_vec(), None)?;
        Ok(ColumnarValue::Array(Arc::new(MapArray::try_new(
            field,
            list.offsets().clone(),
            entries,
            list.nulls().cloned(),
            false,
        )?)))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct TraverserText(Signature);

impl ScalarUDFImpl for TraverserText {
    fn name(&self) -> &str {
        "__graphlake_gremlin_text"
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8View)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let input = args.args[0].to_array(args.number_rows)?;
        if can_cast_types(input.data_type(), &DataType::Utf8View) {
            return Ok(ColumnarValue::Array(cast(&input, &DataType::Utf8View)?));
        }
        let formatter = ArrayFormatter::try_new(input.as_ref(), &FormatOptions::default())?;
        let mut output = StringViewBuilder::new();
        for index in 0..input.len() {
            if input.is_null(index) {
                output.append_null();
            } else {
                output.append_value(formatter.value(index).try_to_string()?);
            }
        }
        Ok(ColumnarValue::Array(Arc::new(output.finish())))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Properties(Signature);

impl ScalarUDFImpl for Properties {
    fn name(&self) -> &str {
        "__graphlake_cypher_properties"
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match &args[0] {
            ty @ (DataType::Struct(_) | DataType::Map(..) | DataType::Null) => Ok(ty.clone()),
            _ => plan_err!("properties() requires a graph element or map"),
        }
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(args.args.remove(0))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct QueryValue {
    name: &'static str,
    signature: Signature,
}

impl ScalarUDFImpl for QueryValue {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        fn unwrapped(mut current: &DataType) -> &DataType {
            while let DataType::Dictionary(_, inner) = current {
                current = inner.as_ref();
            }
            current
        }
        match self.name {
            "__graphlake_key_text" => Ok(DataType::Utf8),
            "__graphlake_gremlin_number" => {
                let mut types = Vec::new();
                cypher::value_types(&args[0], &mut types);
                if types.iter().all(DataType::is_numeric) {
                    Ok(DataType::Float64)
                } else {
                    plan_err!("mean() requires numeric values, got {}", args[0])
                }
            }
            "__graphlake_gremlin_key" => Ok(DataType::Utf8View),
            "__graphlake_gremlin_repeat_depth" if args[0] == DataType::Int64 => Ok(DataType::Int64),
            "__graphlake_gremlin_repeat_depth" => plan_err!("repeat depth must be an integer"),
            "__graphlake_numeric_input" => Ok(numeric_type(args)),
            "__graphlake_gremlin_sum_zero" if unwrapped(&args[0]).is_numeric() => {
                Ok(unwrapped(&args[0]).clone())
            }
            "__graphlake_gremlin_sum_zero" => plan_err!("sum() requires numeric values"),
            "__graphlake_cypher_index" => {
                let mut types = Vec::new();
                cypher::value_types(&args[0], &mut types);
                if types.is_empty()
                    || types
                        .iter()
                        .any(|ty| unwrapped(ty).is_integer() || unwrapped(ty).is_null())
                {
                    if matches!(&args[0], DataType::Struct(fields) if cypher::is_variant(fields))
                        || unwrapped(&args[0]).is_integer()
                        || unwrapped(&args[0]).is_null()
                    {
                        Ok(DataType::Int64)
                    } else {
                        plan_err!("Cypher list index must be an integer, got {}", args[0])
                    }
                } else {
                    plan_err!("Cypher list index must be an integer, got {}", args[0])
                }
            }
            _ => unreachable!("registered query value function"),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if self.name == "__graphlake_numeric_input" {
            let inputs = args
                .args
                .iter()
                .map(|input| input.to_array(args.number_rows))
                .collect::<Result<Vec<_>>>()?;
            return Ok(ColumnarValue::Array(numeric_array(
                inputs,
                args.return_field.data_type(),
                args.number_rows,
            )?));
        }
        let input = args.args[0].to_array(args.number_rows)?;
        let value = match self.name {
            "__graphlake_gremlin_number" => {
                numeric_array(vec![input], &DataType::Float64, args.number_rows)?
            }
            "__graphlake_gremlin_sum_zero" => {
                let ty = args.return_field.data_type().clone();
                let input = if input.data_type() == &ty {
                    input
                } else {
                    cast(&input, &ty)?
                };
                let zero = ScalarValue::Int64(Some(0))
                    .cast_to(&ty)?
                    .to_array_of_size(input.len())?;
                cypher::merge_lanes(&[input, zero], &ty, args.number_rows)?
            }
            "__graphlake_cypher_index" => cypher_index(input, args.number_rows)?,
            "__graphlake_gremlin_key" => group_key(&input)?,
            "__graphlake_key_text" => key_text(&input)?,
            "__graphlake_gremlin_repeat_depth" => {
                let limit = i64::from(crate::runtime::limits().max_traversal_hops);
                if input
                    .as_primitive::<Int64Type>()
                    .iter()
                    .flatten()
                    .any(|round| round > limit)
                {
                    return exec_err!("repeat() is limited to {limit} iterations");
                }
                input
            }
            _ => unreachable!("registered query value function"),
        };
        Ok(ColumnarValue::Array(value))
    }
}

pub(crate) fn key_text(input: &ArrayRef) -> Result<ArrayRef> {
    if !matches!(
        input.data_type(),
        DataType::Binary
            | DataType::BinaryView
            | DataType::LargeBinary
            | DataType::FixedSizeBinary(_)
    ) {
        return Ok(cast(input, &DataType::Utf8)?);
    }
    let formatter = ArrayFormatter::try_new(input.as_ref(), &FormatOptions::default())?;
    let mut output = StringBuilder::new();
    for row in 0..input.len() {
        if input.is_null(row) {
            output.append_null();
        } else {
            output.append_value(formatter.value(row).try_to_string()?);
        }
    }
    Ok(Arc::new(output.finish()))
}

fn group_key(input: &ArrayRef) -> Result<ArrayRef> {
    let ty = input.data_type();
    let format = ArrayFormatter::try_new(input.as_ref(), &FormatOptions::default())?;
    let nested = if ty.is_nested() {
        Some(
            RowConverter::new(vec![SortField::new(ty.clone())])?
                .convert_columns(std::slice::from_ref(input))?,
        )
    } else {
        None
    };
    let nulls = input.logical_nulls();
    let mut output = StringViewBuilder::new();
    // Arrow JSON requires string map keys. Escape string keys in the reserved
    // namespace and prefix other keys with their Arrow type before grouping.
    for index in 0..input.len() {
        if nulls.as_ref().is_some_and(|nulls| nulls.is_null(index)) {
            output.append_null();
            continue;
        }
        let value = if let Some(rows) = &nested {
            URL_SAFE_NO_PAD.encode(rows.row(index).as_ref())
        } else {
            format.value(index).try_to_string()?
        };
        if !cypher::text_type(ty) {
            output.append_value(format!("@{ty}:{value}"));
        } else if value.starts_with('@') {
            output.append_value(format!("@{value}"));
        } else {
            output.append_value(value);
        }
    }
    Ok(Arc::new(output.finish()))
}

fn cypher_index(input: ArrayRef, rows: usize) -> Result<ArrayRef> {
    let checked = CastOptions {
        safe: false,
        ..Default::default()
    };
    if !matches!(input.data_type(), DataType::Struct(fields) if cypher::is_variant(fields)) {
        return Ok(cast_with_options(&input, &DataType::Int64, &checked)?);
    }
    let mut slots = Vec::new();
    cypher::flatten_value(input, &mut slots);
    let mut values = Vec::new();
    for slot in slots {
        let mut inner = slot.data_type();
        while let DataType::Dictionary(_, value) = inner {
            inner = value.as_ref();
        }
        if inner.is_integer() || inner.is_null() {
            values.push(cast_with_options(&slot, &DataType::Int64, &checked)?);
        } else if slot.logical_null_count() != slot.len() {
            return exec_err!(
                "Cypher list index must be an integer, got {}",
                slot.data_type()
            );
        }
    }
    cypher::merge_lanes(&values, &DataType::Int64, rows)
}

fn numeric_array(inputs: Vec<ArrayRef>, ty: &DataType, rows: usize) -> Result<ArrayRef> {
    let mut slots = Vec::new();
    for input in inputs {
        cypher::flatten_value(input, &mut slots);
    }
    let mut values = Vec::new();
    for slot in slots {
        let mut inner = slot.data_type();
        while let DataType::Dictionary(_, value) = inner {
            inner = value.as_ref();
        }
        if inner.is_numeric() {
            values.push(cast_with_options(
                &slot,
                ty,
                &CastOptions {
                    safe: false,
                    ..Default::default()
                },
            )?);
        } else if slot.logical_null_count() != slot.len() {
            return exec_err!(
                "numeric operation requires numeric values, got {}",
                slot.data_type()
            );
        }
    }
    cypher::merge_lanes(&values, ty, rows)
}

fn numeric_type(args: &[DataType]) -> DataType {
    let mut types = Vec::new();
    for ty in args {
        cypher::value_types(ty, &mut types);
    }
    types.retain(DataType::is_numeric);
    let args = &types;
    if args.iter().any(DataType::is_floating) {
        return DataType::Float64;
    }
    let signed = args.iter().any(DataType::is_signed_integer);
    let unsigned = args.iter().any(DataType::is_unsigned_integer);
    let scale = args
        .iter()
        .filter_map(|ty| match ty {
            DataType::Decimal32(_, scale)
            | DataType::Decimal64(_, scale)
            | DataType::Decimal128(_, scale)
            | DataType::Decimal256(_, scale) => Some(*scale),
            _ => None,
        })
        .max();
    if let Some(scale) = scale {
        let scale = if signed || unsigned {
            scale.max(0)
        } else {
            scale
        };
        let max_int_digits = args
            .iter()
            .map(|ty| match ty {
                DataType::Int8 | DataType::UInt8 => 3i16,
                DataType::Int16 | DataType::UInt16 => 5,
                DataType::Int32 | DataType::UInt32 => 10,
                DataType::Int64 => 19,
                DataType::UInt64 => 20,
                DataType::Decimal32(p, s)
                | DataType::Decimal64(p, s)
                | DataType::Decimal128(p, s)
                | DataType::Decimal256(p, s) => i16::from(*p) - i16::from(*s),
                _ => 0,
            })
            .max()
            .unwrap_or(0);
        if args.iter().any(|ty| matches!(ty, DataType::Decimal256(..)))
            || scale > 38
            || max_int_digits + i16::from(scale) > 38
        {
            return DataType::Decimal256(76, scale);
        }
        return DataType::Decimal128(38, scale);
    }
    match (signed, unsigned) {
        (true, true) => DataType::Decimal128(38, 0),
        (false, true) => DataType::UInt64,
        _ => DataType::Int64,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::{
        arrow::{
            array::{
                DictionaryArray, Int32Array, Int64Array, ListArray, MapBuilder, RecordBatch,
                StringBuilder,
            },
            datatypes::{Int32Type, Schema},
        },
        execution::FunctionRegistry,
    };

    #[tokio::test]
    async fn dictionary_numeric_and_index_functions_unwrap_dictionary() -> anyhow::Result<()> {
        let ctx = SessionContext::new();
        register_inner(&ctx, None);

        let keys = Int32Array::from(vec![Some(0), Some(1), None]);
        let values = Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef;
        let dict = Arc::new(DictionaryArray::<Int32Type>::try_new(keys, values)?) as ArrayRef;

        let schema = Arc::new(Schema::new(vec![Field::new(
            "n",
            dict.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![dict])?;
        ctx.register_batch("t", batch)?;

        let batches = ctx
            .sql(
                "SELECT \
                    __graphlake_numeric_input(n) AS num, \
                    __graphlake_gremlin_number(n) AS gnum, \
                    __graphlake_gremlin_sum_zero(n) AS gzero, \
                    __graphlake_cypher_index(n) AS idx \
                 FROM t",
            )
            .await?
            .collect()
            .await?;
        assert_eq!(batches.len(), 1);
        let b = &batches[0];
        assert_eq!(b.num_rows(), 3);
        let gzero = b
            .column_by_name("gzero")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(gzero.value(0), 10);
        assert_eq!(gzero.value(1), 20);
        assert_eq!(gzero.value(2), 0);
        let idx = b
            .column_by_name("idx")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(idx.value(0), 10);
        assert_eq!(idx.value(1), 20);
        assert!(idx.is_null(2));
        Ok(())
    }

    #[tokio::test]
    async fn cypher_keys_on_scalar_map_omits_null_values() -> anyhow::Result<()> {
        let ctx = SessionContext::new();
        register_inner(&ctx, None);

        let mut builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        builder.keys().append_value("present");
        builder.values().append_value("ok");
        builder.keys().append_value("missing");
        builder.values().append_null();
        builder.append(true)?;
        let map = Arc::new(builder.finish());

        let udf = ctx.udf("__graphlake_cypher_keys")?;
        let scalar = ScalarValue::Map(map);
        let out = udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Scalar(scalar.clone()),
                ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))),
            ],
            arg_fields: vec![
                Arc::new(Field::new("m", scalar.data_type(), true)),
                Arc::new(Field::new("omit", DataType::Boolean, false)),
            ],
            number_rows: 1,
            return_field: Arc::new(Field::new(
                "keys",
                DataType::List(Arc::new(Field::new_list_field(DataType::Utf8View, true))),
                true,
            )),
            config_options: ctx.copied_config().options().clone(),
        })?;
        let array = out.into_array(1)?;
        let list = array.as_any().downcast_ref::<ListArray>().unwrap();
        let values = list.value(0);
        let keys = values
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringViewArray>()
            .unwrap();
        assert_eq!(keys.len(), 1);
        assert_eq!(keys.value(0), "present");
        Ok(())
    }

    #[tokio::test]
    async fn value_key_dictionary_fast_path_encodes_to_binary_and_handles_value_nulls()
    -> anyhow::Result<()> {
        use datafusion::arrow::array::{BinaryArray, Float64Array, StringArray};

        let ctx = SessionContext::new();
        register_inner(&ctx, None);

        // Dictionary(Int32, Utf8) with values.len() < input.len() and an embedded value-null.
        let keys = Int32Array::from(vec![0, 1, 0, 2, 1]);
        let values = Arc::new(StringArray::from(vec![Some("a"), None, Some("b")])) as ArrayRef;
        let dict = Arc::new(DictionaryArray::<Int32Type>::try_new(keys, values)?) as ArrayRef;

        // Dictionary(Int32, Float64) spanning fast-path (<) and general-path (>=).
        let fkeys = Int32Array::from(vec![0, 1, 0, 1, 0]);
        let fvalues = Arc::new(Float64Array::from(vec![1.5, -0.0])) as ArrayRef;
        let fdict = Arc::new(DictionaryArray::<Int32Type>::try_new(fkeys, fvalues)?) as ArrayRef;

        let schema = Arc::new(Schema::new(vec![
            Field::new("s", dict.data_type().clone(), true),
            Field::new("f", fdict.data_type().clone(), true),
        ]));
        ctx.register_batch("d", RecordBatch::try_new(schema, vec![dict, fdict])?)?;

        let batches = ctx
            .sql(
                "SELECT \
                    __graphlake_cypher_equivalence(s) AS eq_s, \
                    __graphlake_cypher_order(s) AS ord_s, \
                    __graphlake_gremlin_order(s) AS gord_s, \
                    __graphlake_cypher_equivalence(f) AS eq_f \
                 FROM d",
            )
            .await?
            .collect()
            .await?;
        assert_eq!(batches.len(), 1);
        let b = &batches[0];
        let eq_s = b
            .column_by_name("eq_s")
            .unwrap()
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("Binary output");
        assert_eq!(eq_s.value(0), eq_s.value(2));
        assert_eq!(eq_s.value(1), [0u8]);
        assert_eq!(eq_s.value(4), [0u8]);

        let ord_s = b
            .column_by_name("ord_s")
            .unwrap()
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("Binary output");
        assert!(ord_s.is_null(1));
        assert!(ord_s.is_null(4));
        assert!(ord_s.value(0) < ord_s.value(3));

        let eq_f = b
            .column_by_name("eq_f")
            .unwrap()
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("Binary output");
        assert_eq!(eq_f.value(0), eq_f.value(2));
        Ok(())
    }

    #[tokio::test]
    async fn gremlin_order_orders_mixed_float_and_int_canonically() -> anyhow::Result<()> {
        use datafusion::arrow::array::BinaryArray;

        let ctx = SessionContext::new();
        register_inner(&ctx, None);
        let batches = ctx
            .sql(
                "SELECT \
                    __graphlake_gremlin_order(CAST(-5.0 AS DOUBLE)) AS f_neg, \
                    __graphlake_gremlin_order(CAST(100.0 AS FLOAT)) AS f32_100, \
                    __graphlake_gremlin_order(CAST(100 AS BIGINT)) AS i_100, \
                    __graphlake_gremlin_order(CAST(1000000.0 AS DOUBLE)) AS f_big, \
                    __graphlake_gremlin_order('zzz') AS s_zzz",
            )
            .await?
            .collect()
            .await?;
        let b = &batches[0];
        let val = |name: &str| {
            b.column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap()
                .value(0)
        };
        assert!(val("f_neg") < val("i_100"));
        assert_eq!(val("f32_100"), val("i_100"));
        assert!(val("i_100") < val("f_big"));
        assert!(val("f_big") < val("s_zzz"));
        Ok(())
    }

    #[tokio::test]
    async fn cypher_in_null_list_literal_stays_null() -> anyhow::Result<()> {
        use datafusion::arrow::array::{BooleanArray, FixedSizeListArray};

        let ctx = SessionContext::new();
        register_inner(&ctx, None);
        let batches = ctx
            .sql("SELECT __graphlake_cypher_in(1, nullif(make_array(1, 2), make_array(1, 2))) AS r")
            .await?
            .collect()
            .await?;
        let r = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(r.is_null(0));

        // Also test FixedSizeListArray::new_null literal directly via ScalarValue.
        let null_fsl =
            FixedSizeListArray::new_null(Arc::new(Field::new("item", DataType::Int64, true)), 2, 1);
        let scalar = ScalarValue::FixedSizeList(Arc::new(null_fsl));
        assert!(scalar.is_null());
        Ok(())
    }

    #[tokio::test]
    async fn cypher_index_rejects_u64_overflow_and_numeric_type_promotes_decimal256()
    -> anyhow::Result<()> {
        use datafusion::arrow::array::UInt64Array;

        let ctx = SessionContext::new();
        register_inner(&ctx, None);
        let schema = Arc::new(Schema::new(vec![Field::new("u", DataType::UInt64, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(UInt64Array::from(vec![u64::MAX]))])?;
        ctx.register_batch("u", batch)?;
        let err = ctx
            .sql("SELECT __graphlake_cypher_index(u) FROM u")
            .await?
            .collect()
            .await
            .expect_err("u64::MAX must not silently cast to NULL");
        assert!(!err.to_string().is_empty());

        assert_eq!(
            numeric_type(&[DataType::Decimal128(38, 30), DataType::Int64]),
            DataType::Decimal256(76, 30)
        );
        assert_eq!(
            numeric_type(&[DataType::Decimal128(10, 2), DataType::Int64]),
            DataType::Decimal128(38, 2)
        );
        Ok(())
    }

    #[tokio::test]
    async fn dictionary_value_nulls_handled_in_keys_and_numeric_array() -> anyhow::Result<()> {
        use datafusion::arrow::array::{StringArray, StructArray};

        let ctx = SessionContext::new();
        register_inner(&ctx, None);

        // Struct with a Dictionary(Int32, Utf8) field whose keys are all valid (null_count == 0)
        // while the referenced dictionary value is NULL.
        let keys = Int32Array::from(vec![0]);
        let vals = Arc::new(StringArray::from(vec![None::<&str>])) as ArrayRef;
        let dict_null = Arc::new(DictionaryArray::<Int32Type>::try_new(keys, vals)?) as ArrayRef;
        let present = Arc::new(Int64Array::from(vec![42])) as ArrayRef;
        let fields = vec![
            Field::new("present", DataType::Int64, true),
            Field::new("absent", dict_null.data_type().clone(), true),
        ];
        let st = Arc::new(StructArray::try_new(
            fields.into(),
            vec![present, dict_null.clone()],
            None,
        )?) as ArrayRef;

        let schema = Arc::new(Schema::new(vec![
            Field::new("s", st.data_type().clone(), true),
            Field::new("d", dict_null.data_type().clone(), true),
        ]));
        ctx.register_batch("m", RecordBatch::try_new(schema, vec![st, dict_null])?)?;

        let batches = ctx
            .sql("SELECT __graphlake_cypher_keys(s, true) AS ks FROM m")
            .await?
            .collect()
            .await?;
        let list = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let row0 = list.value(0);
        let row0 = row0
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringViewArray>()
            .unwrap();
        assert_eq!(row0.len(), 1);
        assert_eq!(row0.value(0), "present");

        // All-value-null Dictionary in numeric_array must not error as non-numeric.
        let out = numeric_array(
            vec![Arc::new(DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(vec![0, 0]),
                Arc::new(StringArray::from(vec![None::<&str>])) as ArrayRef,
            )?)],
            &DataType::Int64,
            2,
        )?;
        assert_eq!(out.null_count(), 2);
        Ok(())
    }
}
