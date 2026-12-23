//! Arrow-compatible contiguous column buffers, validity bitmaps, and `ColumnBatch`.

use axion_hal::{IoError, IoResult};
use axion_schema::{ColumnType, Value};

/// LSB-first packed validity bitmap (1 = valid, 0 = null), matching Apache Arrow layout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NullBitmap {
    bytes: Vec<u8>,
    len: usize,
}

impl NullBitmap {
    pub fn new_empty() -> Self {
        Self {
            bytes: Vec::new(),
            len: 0,
        }
    }

    pub fn new_all_valid(len: usize) -> Self {
        let byte_len = len.div_ceil(8);
        let mut bytes = vec![0xFFu8; byte_len];
        let rem = len % 8;
        if rem != 0 && !bytes.is_empty() {
            let last = bytes.len() - 1;
            bytes[last] = (1u8 << rem) - 1;
        }
        Self { bytes, len }
    }

    pub fn from_bytes(bytes: Vec<u8>, len: usize) -> IoResult<Self> {
        let expected = len.div_ceil(8);
        if bytes.len() != expected {
            return Err(IoError::InvalidInput(format!(
                "invalid NullBitmap byte length {}, expected {}",
                bytes.len(),
                expected
            )));
        }
        Ok(Self { bytes, len })
    }

    pub fn push(&mut self, valid: bool) {
        let bit_idx = self.len % 8;
        if bit_idx == 0 {
            self.bytes.push(0);
        }
        if valid {
            let last = self.bytes.len() - 1;
            self.bytes[last] |= 1u8 << bit_idx;
        }
        self.len += 1;
    }

    pub fn is_valid(&self, idx: usize) -> bool {
        assert!(idx < self.len, "NullBitmap index out of bounds");
        (self.bytes[idx / 8] >> (idx % 8)) & 1 != 0
    }

    pub fn null_count(&self) -> usize {
        (0..self.len).filter(|&i| !self.is_valid(i)).count()
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
}

/// Contiguous typed columnar array with packed `NullBitmap`.
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnArray {
    Int64 {
        values: Vec<i64>,
        validity: NullBitmap,
    },
    Float64 {
        values: Vec<f64>,
        validity: NullBitmap,
    },
    Bool {
        values: Vec<bool>,
        validity: NullBitmap,
    },
    Utf8 {
        offsets: Vec<u32>,
        data: Vec<u8>,
        validity: NullBitmap,
    },
    Binary {
        offsets: Vec<u32>,
        data: Vec<u8>,
        validity: NullBitmap,
    },
    Date32 {
        values: Vec<i32>,
        validity: NullBitmap,
    },
    Timestamp64 {
        values: Vec<i64>,
        validity: NullBitmap,
    },
}

impl ColumnArray {
    pub fn col_type(&self) -> ColumnType {
        match self {
            ColumnArray::Int64 { .. } => ColumnType::Int,
            ColumnArray::Float64 { .. } => ColumnType::Float,
            ColumnArray::Bool { .. } => ColumnType::Bool,
            ColumnArray::Utf8 { .. } => ColumnType::Text,
            ColumnArray::Binary { .. } => ColumnType::Blob,
            ColumnArray::Date32 { .. } => ColumnType::Date,
            ColumnArray::Timestamp64 { .. } => ColumnType::Timestamp,
        }
    }

    pub fn len(&self) -> usize {
        match self {
            ColumnArray::Int64 { validity, .. }
            | ColumnArray::Float64 { validity, .. }
            | ColumnArray::Bool { validity, .. }
            | ColumnArray::Utf8 { validity, .. }
            | ColumnArray::Binary { validity, .. }
            | ColumnArray::Date32 { validity, .. }
            | ColumnArray::Timestamp64 { validity, .. } => validity.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn validity(&self) -> &NullBitmap {
        match self {
            ColumnArray::Int64 { validity, .. }
            | ColumnArray::Float64 { validity, .. }
            | ColumnArray::Bool { validity, .. }
            | ColumnArray::Utf8 { validity, .. }
            | ColumnArray::Binary { validity, .. }
            | ColumnArray::Date32 { validity, .. }
            | ColumnArray::Timestamp64 { validity, .. } => validity,
        }
    }

    pub fn is_null(&self, row: usize) -> bool {
        !self.validity().is_valid(row)
    }

    pub fn get_value(&self, row: usize) -> Value {
        if self.is_null(row) {
            return Value::Null;
        }
        match self {
            ColumnArray::Int64 { values, .. } => Value::Int(values[row]),
            ColumnArray::Float64 { values, .. } => Value::Float(values[row]),
            ColumnArray::Bool { values, .. } => Value::Bool(values[row]),
            ColumnArray::Utf8 { offsets, data, .. } => {
                let start = offsets[row] as usize;
                let end = offsets[row + 1] as usize;
                let s = String::from_utf8_lossy(&data[start..end]).to_string();
                Value::Text(s)
            }
            ColumnArray::Binary { offsets, data, .. } => {
                let start = offsets[row] as usize;
                let end = offsets[row + 1] as usize;
                Value::Blob(data[start..end].to_vec())
            }
            ColumnArray::Date32 { values, .. } => Value::Date(values[row]),
            ColumnArray::Timestamp64 { values, .. } => Value::Timestamp(values[row]),
        }
    }

    pub fn as_i64_slice(&self) -> Option<&[i64]> {
        match self {
            ColumnArray::Int64 { values, .. } => Some(values),
            _ => None,
        }
    }

    pub fn as_f64_slice(&self) -> Option<&[f64]> {
        match self {
            ColumnArray::Float64 { values, .. } => Some(values),
            _ => None,
        }
    }

    pub fn as_utf8_buffers(&self) -> Option<(&[u32], &[u8])> {
        match self {
            ColumnArray::Utf8 { offsets, data, .. } => Some((offsets, data)),
            _ => None,
        }
    }
}

/// Columnar batch mirroring Apache Arrow's `RecordBatch` structure.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnBatch {
    pub schema: Vec<(String, ColumnType)>,
    pub columns: Vec<ColumnArray>,
    pub num_rows: usize,
}

impl ColumnBatch {
    pub fn new(schema: Vec<(String, ColumnType)>, columns: Vec<ColumnArray>, num_rows: usize) -> Self {
        assert_eq!(schema.len(), columns.len());
        for col in &columns {
            assert_eq!(col.len(), num_rows);
        }
        Self {
            schema,
            columns,
            num_rows,
        }
    }

    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.schema.iter().position(|(n, _)| n == name)
    }

    pub fn column(&self, name: &str) -> Option<&ColumnArray> {
        self.column_index(name).map(|idx| &self.columns[idx])
    }

    pub fn get_value(&self, col_idx: usize, row_idx: usize) -> Value {
        self.columns[col_idx].get_value(row_idx)
    }
}
