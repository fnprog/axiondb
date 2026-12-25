//! Columnar batch and `ColumnarExport` adapters to Apache Arrow `RecordBatch`.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch,
    StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use axion_columnar::{ColumnArray, ColumnBatch, NullBitmap, TableColumnarExport};
use axion_hal::{Environment, IoError, IoResult};
use axion_schema::{ColumnType, SchemaError, TableEngine, Value};
use axion_storage::ColumnarExport;

pub(crate) fn arrow_datatype(ty: ColumnType) -> DataType {
    match ty {
        ColumnType::Int => DataType::Int64,
        ColumnType::Float => DataType::Float64,
        ColumnType::Bool => DataType::Boolean,
        ColumnType::Text => DataType::Utf8,
        ColumnType::Blob => DataType::Binary,
        ColumnType::Date => DataType::Date32,
        ColumnType::Timestamp | ColumnType::TimestampTz => {
            DataType::Timestamp(TimeUnit::Microsecond, None)
        }
        ColumnType::Jsonb | ColumnType::Uuid | ColumnType::Array | ColumnType::Inet => {
            DataType::Utf8
        }
    }
}

pub(crate) fn column_to_arrow(col: &ColumnArray) -> IoResult<ArrayRef> {
    let len = col.len();
    let validity = col.validity();
    let arr: ArrayRef = match col {
        ColumnArray::Int64 { values, .. } => {
            let data: Vec<Option<i64>> = (0..len)
                .map(|i| validity.is_valid(i).then(|| values[i]))
                .collect();
            Arc::new(Int64Array::from(data))
        }
        ColumnArray::Float64 { values, .. } => {
            let data: Vec<Option<f64>> = (0..len)
                .map(|i| validity.is_valid(i).then(|| values[i]))
                .collect();
            Arc::new(Float64Array::from(data))
        }
        ColumnArray::Bool { values, .. } => {
            let data: Vec<Option<bool>> = (0..len)
                .map(|i| validity.is_valid(i).then(|| values[i]))
                .collect();
            Arc::new(BooleanArray::from(data))
        }
        ColumnArray::Utf8 { offsets, data, .. } => {
            let mut values = Vec::with_capacity(len);
            for i in 0..len {
                if validity.is_valid(i) {
                    let start = offsets[i] as usize;
                    let end = offsets[i + 1] as usize;
                    if start > end || end > data.len() {
                        return Err(IoError::InvalidInput(
                            "invalid UTF-8 column offsets for Arrow export".to_string(),
                        ));
                    }
                    let text = std::str::from_utf8(&data[start..end]).map_err(|e| {
                        IoError::InvalidInput(format!("invalid UTF-8 for Arrow export: {e}"))
                    })?;
                    values.push(Some(text));
                } else {
                    values.push(None);
                }
            }
            Arc::new(StringArray::from(values))
        }
        ColumnArray::Binary { offsets, data, .. } => {
            let mut values = Vec::with_capacity(len);
            for i in 0..len {
                if validity.is_valid(i) {
                    let start = offsets[i] as usize;
                    let end = offsets[i + 1] as usize;
                    if start > end || end > data.len() {
                        return Err(IoError::InvalidInput(
                            "invalid binary column offsets for Arrow export".to_string(),
                        ));
                    }
                    values.push(Some(&data[start..end]));
                } else {
                    values.push(None);
                }
            }
            Arc::new(BinaryArray::from(values))
        }
        ColumnArray::Date32 { values, .. } => {
            let data: Vec<Option<i32>> = (0..len)
                .map(|i| validity.is_valid(i).then(|| values[i]))
                .collect();
            Arc::new(Date32Array::from(data))
        }
        ColumnArray::Timestamp64 { values, .. } => {
            let data: Vec<Option<i64>> = (0..len)
                .map(|i| validity.is_valid(i).then(|| values[i]))
                .collect();
            Arc::new(TimestampMicrosecondArray::from(data))
        }
    };
    Ok(arr)
}

/// Converts a contiguous Axion `ColumnBatch` into an Arrow `RecordBatch`.
pub fn column_batch_to_record_batch(batch: &ColumnBatch) -> IoResult<RecordBatch> {
    if batch.schema.len() != batch.columns.len() {
        return Err(IoError::InvalidInput(
            "ColumnBatch schema/column count mismatch".to_string(),
        ));
    }
    let mut fields = Vec::with_capacity(batch.schema.len());
    let mut arrays = Vec::with_capacity(batch.columns.len());
    for ((name, col_type), col) in batch.schema.iter().zip(&batch.columns) {
        if col.len() != batch.num_rows {
            return Err(IoError::InvalidInput(
                "ColumnBatch column length mismatch".to_string(),
            ));
        }
        fields.push(Field::new(name, arrow_datatype(*col_type), true));
        arrays.push(column_to_arrow(col)?);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
        .map_err(|e| IoError::InvalidInput(format!("invalid Arrow RecordBatch: {e}")))
}

/// Exports a table from `TableEngine` through `TableColumnarExport` into Arrow.
pub fn table_to_record_batch<E: Environment>(
    engine: &TableEngine<E>,
    table: &str,
    projected: Option<&[&str]>,
) -> Result<RecordBatch, SchemaError> {
    let batch = engine.export_table_batch(table, projected)?;
    column_batch_to_record_batch(&batch).map_err(SchemaError::Io)
}

/// Converts raw key/value columns from `ColumnarExport` into an Arrow `RecordBatch`.
pub fn kv_columns_to_record_batch(
    keys: &[Vec<u8>],
    values: &[Vec<u8>],
) -> IoResult<RecordBatch> {
    if keys.len() != values.len() {
        return Err(IoError::InvalidInput(
            "key/value column length mismatch".to_string(),
        ));
    }
    let key_refs: Vec<Option<&[u8]>> = keys.iter().map(|k| Some(k.as_slice())).collect();
    let value_refs: Vec<Option<&[u8]>> = values.iter().map(|v| Some(v.as_slice())).collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Binary, false),
        Field::new("value", DataType::Binary, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(BinaryArray::from(key_refs)),
            Arc::new(BinaryArray::from(value_refs)),
        ],
    )
    .map_err(|e| IoError::InvalidInput(format!("invalid Arrow KV RecordBatch: {e}")))
}

/// Converts any `ColumnarExport` source (e.g. `RowStore`) into an Arrow `RecordBatch`.
pub fn export_columnar_to_record_batch<T: ColumnarExport>(
    source: &T,
) -> IoResult<RecordBatch> {
    let (keys, values) = source.export_kv_columns();
    kv_columns_to_record_batch(&keys, &values)
}

/// Maps an Arrow data type back to an Axion column type (only lossless mappings accepted).
pub(crate) fn column_type_from_arrow(dt: &DataType) -> Result<ColumnType, String> {
    match dt {
        DataType::Int64 => Ok(ColumnType::Int),
        DataType::Float64 => Ok(ColumnType::Float),
        DataType::Boolean => Ok(ColumnType::Bool),
        DataType::Utf8 => Ok(ColumnType::Text),
        DataType::Binary => Ok(ColumnType::Blob),
        DataType::Date32 => Ok(ColumnType::Date),
        DataType::Timestamp(TimeUnit::Microsecond, None) => Ok(ColumnType::Timestamp),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => Ok(ColumnType::TimestampTz),
        other => Err(format!("unsupported Arrow data type {other}")),
    }
}

/// Converts an Arrow `RecordBatch` into a `ColumnBatch` plus per-column nullability flags.
pub(crate) fn record_batch_to_column_batch(
    batch: &RecordBatch,
) -> IoResult<(ColumnBatch, Vec<bool>)> {
    let num_rows = batch.num_rows();
    let mut schema = Vec::with_capacity(batch.num_columns());
    let mut nullables = Vec::with_capacity(batch.num_columns());
    let mut columns = Vec::with_capacity(batch.num_columns());
    let mut seen = std::collections::BTreeSet::new();
    for (field_idx, field) in batch.schema().fields().iter().enumerate() {
        if field.name().is_empty() {
            return Err(IoError::InvalidInput("empty Arrow field name".to_string()));
        }
        if !seen.insert(field.name().clone()) {
            return Err(IoError::InvalidInput(format!(
                "duplicate Arrow field name {}",
                field.name()
            )));
        }
        let ty = column_type_from_arrow(field.data_type()).map_err(IoError::InvalidInput)?;
        let array = batch.column(field_idx);
        if array.len() != num_rows {
            return Err(IoError::InvalidInput(
                "Arrow column length mismatch".to_string(),
            ));
        }
        let mut validity = NullBitmap::new_empty();
        for i in 0..num_rows {
            validity.push(!array.is_null(i));
        }
        let col = match ty {
            ColumnType::Int => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| IoError::InvalidInput("expected Int64 array".to_string()))?;
                ColumnArray::Int64 {
                    values: arr.values().to_vec(),
                    validity,
                }
            }
            ColumnType::Float => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| IoError::InvalidInput("expected Float64 array".to_string()))?;
                ColumnArray::Float64 {
                    values: arr.values().to_vec(),
                    validity,
                }
            }
            ColumnType::Bool => {
                let arr = array
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| IoError::InvalidInput("expected Boolean array".to_string()))?;
                ColumnArray::Bool {
                    values: (0..num_rows).map(|i| arr.value(i)).collect(),
                    validity,
                }
            }
            ColumnType::Text
            | ColumnType::Jsonb
            | ColumnType::Uuid
            | ColumnType::Array
            | ColumnType::Inet => {
                let arr = array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| IoError::InvalidInput("expected Utf8 array".to_string()))?;
                let mut offsets = vec![0u32];
                let mut data = Vec::new();
                for i in 0..num_rows {
                    if !arr.is_null(i) {
                        data.extend_from_slice(arr.value(i).as_bytes());
                    }
                    let off = u32::try_from(data.len())
                        .map_err(|_| IoError::InvalidInput("text column exceeds u32 offsets".to_string()))?;
                    offsets.push(off);
                }
                ColumnArray::Utf8 {
                    offsets,
                    data,
                    validity,
                }
            }
            ColumnType::Blob => {
                let arr = array
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .ok_or_else(|| IoError::InvalidInput("expected Binary array".to_string()))?;
                let mut offsets = vec![0u32];
                let mut data = Vec::new();
                for i in 0..num_rows {
                    if !arr.is_null(i) {
                        data.extend_from_slice(arr.value(i));
                    }
                    let off = u32::try_from(data.len())
                        .map_err(|_| IoError::InvalidInput("binary column exceeds u32 offsets".to_string()))?;
                    offsets.push(off);
                }
                ColumnArray::Binary {
                    offsets,
                    data,
                    validity,
                }
            }
            ColumnType::Date => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .ok_or_else(|| IoError::InvalidInput("expected Date32 array".to_string()))?;
                ColumnArray::Date32 {
                    values: arr.values().to_vec(),
                    validity,
                }
            }
            ColumnType::Timestamp | ColumnType::TimestampTz => {
                let arr = array
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .ok_or_else(|| {
                        IoError::InvalidInput("expected TimestampMicrosecond array".to_string())
                    })?;
                ColumnArray::Timestamp64 {
                    values: arr.values().to_vec(),
                    validity,
                }
            }
            other => {
                return Err(IoError::InvalidInput(format!(
                    "unsupported Arrow import column type {other:?}"
                )))
            }
        };
        schema.push((field.name().clone(), ty));
        nullables.push(field.is_nullable());
        columns.push(col);
    }
    Ok((
        ColumnBatch::new(schema, columns, num_rows),
        nullables,
    ))
}

/// Converts an Arrow `RecordBatch` into typed rows with the inferred Axion schema.
#[allow(dead_code)]
pub(crate) fn record_batch_to_rows(
    batch: &RecordBatch,
) -> IoResult<(Vec<(String, ColumnType)>, Vec<Vec<Value>>)> {
    let (col_batch, _) = record_batch_to_column_batch(batch)?;
    let rows = (0..col_batch.num_rows)
        .map(|row| {
            col_batch
                .columns
                .iter()
                .map(|col| col.get_value(row))
                .collect()
        })
        .collect();
    Ok((col_batch.schema, rows))
}
