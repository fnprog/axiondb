//! Columnar batch and `ColumnarExport` adapters to Apache Arrow `RecordBatch`.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch,
    StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use axion_columnar::{ColumnArray, ColumnBatch, TableColumnarExport};
use axion_hal::{Environment, IoError, IoResult};
use axion_schema::{ColumnType, SchemaError, TableEngine};
use axion_storage::ColumnarExport;

fn arrow_datatype(ty: ColumnType) -> DataType {
    match ty {
        ColumnType::Int => DataType::Int64,
        ColumnType::Float => DataType::Float64,
        ColumnType::Bool => DataType::Boolean,
        ColumnType::Text => DataType::Utf8,
        ColumnType::Blob => DataType::Binary,
        ColumnType::Date => DataType::Date32,
        ColumnType::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
    }
}

fn column_to_arrow(col: &ColumnArray) -> IoResult<ArrayRef> {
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
