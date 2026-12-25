//! Decoupled row-to-columnar pivot and `TableColumnarExport` bridge over `TableEngine`.

use axion_hal::Environment;
use axion_schema::{ColumnType, SchemaError, TableEngine, TableSchema, Value};

use crate::array::{ColumnArray, ColumnBatch, NullBitmap};

/// Pivots typed row slices into a contiguous `ColumnBatch` for `projected_indices`.
pub fn pivot_rows_to_batch(
    schema: &TableSchema,
    rows: &[Vec<Value>],
    projected_indices: &[usize],
) -> ColumnBatch {
    let num_rows = rows.len();
    let mut batch_schema = Vec::with_capacity(projected_indices.len());
    let mut columns = Vec::with_capacity(projected_indices.len());

    for &col_idx in projected_indices {
        let col_def = &schema.columns[col_idx];
        batch_schema.push((col_def.name.clone(), col_def.col_type));

        let mut validity = NullBitmap::new_empty();
        let array = match col_def.col_type {
            ColumnType::Int => {
                let mut values = Vec::with_capacity(num_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => {
                            validity.push(false);
                            values.push(0);
                        }
                        Value::Int(v) => {
                            validity.push(true);
                            values.push(*v);
                        }
                        other => panic!("unexpected value {other:?} for Int column"),
                    }
                }
                ColumnArray::Int64 { values, validity }
            }
            ColumnType::Float => {
                let mut values = Vec::with_capacity(num_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => {
                            validity.push(false);
                            values.push(0.0);
                        }
                        Value::Float(v) => {
                            validity.push(true);
                            values.push(*v);
                        }
                        other => panic!("unexpected value {other:?} for Float column"),
                    }
                }
                ColumnArray::Float64 { values, validity }
            }
            ColumnType::Bool => {
                let mut values = Vec::with_capacity(num_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => {
                            validity.push(false);
                            values.push(false);
                        }
                        Value::Bool(v) => {
                            validity.push(true);
                            values.push(*v);
                        }
                        other => panic!("unexpected value {other:?} for Bool column"),
                    }
                }
                ColumnArray::Bool { values, validity }
            }
            ColumnType::Text => {
                let mut offsets = Vec::with_capacity(num_rows + 1);
                let mut data = Vec::new();
                offsets.push(0);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => {
                            validity.push(false);
                        }
                        Value::Text(s) => {
                            validity.push(true);
                            data.extend_from_slice(s.as_bytes());
                        }
                        other => panic!("unexpected value {other:?} for Text column"),
                    }
                    offsets.push(data.len() as u32);
                }
                ColumnArray::Utf8 {
                    offsets,
                    data,
                    validity,
                }
            }
            ColumnType::Blob => {
                let mut offsets = Vec::with_capacity(num_rows + 1);
                let mut data = Vec::new();
                offsets.push(0);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => {
                            validity.push(false);
                        }
                        Value::Blob(bytes) => {
                            validity.push(true);
                            data.extend_from_slice(bytes);
                        }
                        other => panic!("unexpected value {other:?} for Blob column"),
                    }
                    offsets.push(data.len() as u32);
                }
                ColumnArray::Binary {
                    offsets,
                    data,
                    validity,
                }
            }
            ColumnType::Date => {
                let mut values = Vec::with_capacity(num_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => {
                            validity.push(false);
                            values.push(0);
                        }
                        Value::Date(v) => {
                            validity.push(true);
                            values.push(*v);
                        }
                        other => panic!("unexpected value {other:?} for Date column"),
                    }
                }
                ColumnArray::Date32 { values, validity }
            }
            ColumnType::Timestamp => {
                let mut values = Vec::with_capacity(num_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => {
                            validity.push(false);
                            values.push(0);
                        }
                        Value::Timestamp(v) => {
                            validity.push(true);
                            values.push(*v);
                        }
                        other => panic!("unexpected value {other:?} for Timestamp column"),
                    }
                }
                ColumnArray::Timestamp64 { values, validity }
            }
            ColumnType::TimestampTz => {
                let mut values = Vec::with_capacity(num_rows);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => {
                            validity.push(false);
                            values.push(0);
                        }
                        Value::TimestampTz(v) => {
                            validity.push(true);
                            values.push(*v);
                        }
                        other => panic!("unexpected value {other:?} for TimestampTz column"),
                    }
                }
                ColumnArray::Timestamp64 { values, validity }
            }
            ColumnType::Uuid | ColumnType::Jsonb | ColumnType::Array | ColumnType::Inet => {
                let mut offsets = Vec::with_capacity(num_rows + 1);
                let mut data = Vec::new();
                offsets.push(0);
                for row in rows {
                    match &row[col_idx] {
                        Value::Null => {
                            validity.push(false);
                        }
                        Value::Jsonb(value) => {
                            validity.push(true);
                            data.extend_from_slice(value.to_json_string().as_bytes());
                        }
                        Value::Uuid(bytes) => {
                            validity.push(true);
                            data.extend_from_slice(axion_schema::format_uuid(bytes).as_bytes());
                        }
                        Value::Array(items) => {
                            validity.push(true);
                            data.extend_from_slice(axion_schema::format_array(items).as_bytes());
                        }
                        Value::Inet(addr) => {
                            validity.push(true);
                            data.extend_from_slice(axion_schema::format_inet(addr).as_bytes());
                        }
                        other => panic!("unexpected value {other:?} for Jsonb/Uuid column"),
                    }
                    offsets.push(data.len() as u32);
                }
                ColumnArray::Utf8 {
                    offsets,
                    data,
                    validity,
                }
            }
        };
        columns.push(array);
    }

    ColumnBatch::new(batch_schema, columns, num_rows)
}

/// Decoupled columnar export trait (separate from OLTP `StorageEngine`).
pub trait TableColumnarExport {
    fn export_table_batch(
        &self,
        table: &str,
        projected_cols: Option<&[&str]>,
    ) -> Result<ColumnBatch, SchemaError>;
}

impl<E: Environment> TableColumnarExport for TableEngine<E> {
    fn export_table_batch(
        &self,
        table: &str,
        projected_cols: Option<&[&str]>,
    ) -> Result<ColumnBatch, SchemaError> {
        let schema = self.get_table(table)?;
        let indices: Vec<usize> = match projected_cols {
            None => (0..schema.columns.len()).collect(),
            Some(names) => {
                let mut out = Vec::with_capacity(names.len());
                for &name in names {
                    let idx = schema
                        .column_index(name)
                        .ok_or_else(|| SchemaError::ColumnNotFound(name.to_string()))?;
                    out.push(idx);
                }
                out
            }
        };
        let rows = self.scan_table(table)?;
        Ok(pivot_rows_to_batch(&schema, &rows, &indices))
    }
}
