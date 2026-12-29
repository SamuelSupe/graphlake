use anyhow::{Context, Result, ensure};
use datafusion::arrow::{
    array::{AsArray, BooleanArray, RecordBatch},
    compute::{cast, kernels::cmp},
    datatypes::DataType,
};
use serde_json::Value;

use crate::{ScalarValue, catalog::ident};

/// Bind once per load so the SQL merge and the indexed delta compare the
/// original source column against exactly the same typed value.
pub(super) struct DeleteMarker<'a> {
    pub column: &'a str,
    exact: Option<ScalarValue>,
}

impl<'a> DeleteMarker<'a> {
    pub fn bind(column: &'a str, ty: &DataType, value: Option<&Value>) -> Result<Self> {
        ensure!(
            ty.is_integer() || ty == &DataType::Boolean,
            "删除标记必须是布尔值或整数"
        );
        let exact = if let Some(value) = value {
            let compatible = if ty == &DataType::Boolean {
                value.is_boolean()
            } else {
                value.is_i64() || value.is_u64()
            };
            let scalar = compatible
                .then(|| ScalarValue::try_from_string(value.to_string(), ty).ok())
                .flatten()
                .filter(|v| !v.is_null())
                .context("删除值与标记字段的类型或范围不匹配")?;
            Some(scalar)
        } else {
            None
        };
        Ok(Self { column, exact })
    }

    pub fn condition(&self) -> String {
        let name = ident(self.column);
        match &self.exact {
            // A bare large integer literal can be widened to a float in SQL.
            Some(value) => format!("{name} = arrow_cast('{value}', '{}')", value.data_type()),
            None => format!("CAST({name} AS BOOLEAN)"),
        }
    }

    pub fn flags(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let column = batch
            .column_by_name(self.column)
            .context("missing deletion column")?;
        Ok(match &self.exact {
            Some(value) => cmp::eq(column, &value.to_scalar()?)?,
            None => cast(column, &DataType::Boolean)?.as_boolean().clone(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int8Array, UInt64Array};
    use datafusion::prelude::SessionContext;
    use serde_json::json;
    use std::sync::Arc;

    #[tokio::test]
    async fn sql_and_indexed_deletions_agree_on_zero_false_and_large_integers() -> Result<()> {
        let cases: [(ArrayRef, Option<Value>, [bool; 3]); 4] = [
            (
                Arc::new(Int8Array::from(vec![-1, 0, 2])),
                None,
                [true, false, true],
            ),
            (
                Arc::new(Int8Array::from(vec![-1, 0, 2])),
                Some(json!(0)),
                [false, true, false],
            ),
            (
                Arc::new(BooleanArray::from(vec![false, true, true])),
                Some(json!(false)),
                [true, false, false],
            ),
            (
                Arc::new(UInt64Array::from(vec![1, u64::MAX - 1, u64::MAX])),
                Some(json!(u64::MAX)),
                [false, false, true],
            ),
        ];
        for (values, exact, expected) in cases {
            let marker = DeleteMarker::bind("state", values.data_type(), exact.as_ref())?;
            let batch = RecordBatch::try_from_iter([("state", values)])?;
            let flags = marker.flags(&batch)?;
            assert_eq!(flags, BooleanArray::from(expected.to_vec()));
            let ctx = SessionContext::new();
            ctx.register_batch("incoming", batch)?;
            let rows = ctx
                .sql(&format!("SELECT {} FROM incoming", marker.condition()))
                .await?
                .collect()
                .await?;
            assert_eq!(rows[0].column(0).as_boolean(), &flags);
        }
        for value in [json!(true), json!(256), json!(-1)] {
            assert!(DeleteMarker::bind("state", &DataType::UInt8, Some(&value)).is_err());
        }
        Ok(())
    }
}
