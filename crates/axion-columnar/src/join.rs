//! Deterministic vectorized hash equi-join (inner and left) over `ColumnBatch`.

use axion_hal::{IoError, IoResult};
use axion_schema::ColumnType;

use crate::array::{gather_column, ColumnArray, ColumnBatch};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinType {
    Inner,
    Left,
}

/// Row-index output of a hash join.
///
/// Ordering: left rows are emitted in ascending input order; matches for each left
/// row reference right rows in ascending input order. Unmatched left rows appear at
/// their own position when `JoinType::Left` is used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinResult {
    pub left_rows: Vec<usize>,
    pub right_rows: Vec<Option<usize>>,
}

impl JoinResult {
    pub fn len(&self) -> usize {
        self.left_rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.left_rows.is_empty()
    }
}

const NO_ROW: u32 = u32::MAX;
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
const NULL_TAG: u64 = 0x9e37_79b9_7f4a_7c15;

fn norm_f64(v: f64) -> f64 {
    if v == 0.0 {
        0.0
    } else {
        v
    }
}

fn mix(hash: u64, value: u64) -> u64 {
    (hash ^ value).wrapping_mul(FNV_PRIME)
}

fn hash_bytes(mut hash: u64, bytes: &[u8]) -> u64 {
    hash = mix(hash, bytes.len() as u64);
    for &b in bytes {
        hash = (hash ^ b as u64).wrapping_mul(FNV_PRIME);
    }
    hash
}

fn cell_bytes<'a>(offsets: &'a [u32], data: &'a [u8], row: usize) -> &'a [u8] {
    let end_idx = row + 1;
    if end_idx >= offsets.len() {
        return &[];
    }
    let start = offsets[row] as usize;
    let end = offsets[end_idx] as usize;
    if start <= end && end <= data.len() {
        &data[start..end]
    } else {
        &[]
    }
}

fn hash_cell(col: &ColumnArray, row: usize, hash: u64) -> u64 {
    match col {
        ColumnArray::Int64 { values, .. } => mix(hash, values[row] as u64),
        ColumnArray::Float64 { values, .. } => mix(hash, norm_f64(values[row]).to_bits()),
        ColumnArray::Bool { values, .. } => mix(hash, u64::from(values[row])),
        ColumnArray::Utf8 { offsets, data, .. } => hash_bytes(hash, cell_bytes(offsets, data, row)),
        ColumnArray::Binary { offsets, data, .. } => {
            hash_bytes(hash, cell_bytes(offsets, data, row))
        }
        ColumnArray::Date32 { values, .. } => mix(hash, values[row] as u32 as u64),
        ColumnArray::Timestamp64 { values, .. } => mix(hash, values[row] as u64),
    }
}

fn hash_row_keys(batch: &ColumnBatch, row: usize, keys: &[usize]) -> u64 {
    let mut hash = FNV_OFFSET;
    for &col_idx in keys {
        let col = &batch.columns[col_idx];
        if col.is_null(row) {
            hash = mix(hash, NULL_TAG);
        } else {
            hash = hash_cell(col, row, hash);
        }
    }
    hash
}

fn row_has_null_key(batch: &ColumnBatch, row: usize, keys: &[usize]) -> bool {
    keys.iter().any(|&col| batch.columns[col].is_null(row))
}

fn cells_equal(left: &ColumnArray, lrow: usize, right: &ColumnArray, rrow: usize) -> bool {
    match (left, right) {
        (ColumnArray::Int64 { values: a, .. }, ColumnArray::Int64 { values: b, .. }) => {
            a[lrow] == b[rrow]
        }
        (ColumnArray::Float64 { values: a, .. }, ColumnArray::Float64 { values: b, .. }) => {
            norm_f64(a[lrow]).to_bits() == norm_f64(b[rrow]).to_bits()
        }
        (ColumnArray::Bool { values: a, .. }, ColumnArray::Bool { values: b, .. }) => {
            a[lrow] == b[rrow]
        }
        (
            ColumnArray::Utf8 {
                offsets: ao,
                data: ad,
                ..
            },
            ColumnArray::Utf8 {
                offsets: bo,
                data: bd,
                ..
            },
        ) => cell_bytes(ao, ad, lrow) == cell_bytes(bo, bd, rrow),
        (
            ColumnArray::Binary {
                offsets: ao,
                data: ad,
                ..
            },
            ColumnArray::Binary {
                offsets: bo,
                data: bd,
                ..
            },
        ) => cell_bytes(ao, ad, lrow) == cell_bytes(bo, bd, rrow),
        (ColumnArray::Date32 { values: a, .. }, ColumnArray::Date32 { values: b, .. }) => {
            a[lrow] == b[rrow]
        }
        (
            ColumnArray::Timestamp64 { values: a, .. },
            ColumnArray::Timestamp64 { values: b, .. },
        ) => a[lrow] == b[rrow],
        _ => false,
    }
}

fn keys_equal(
    left: &ColumnBatch,
    lrow: usize,
    right: &ColumnBatch,
    rrow: usize,
    left_keys: &[usize],
    right_keys: &[usize],
) -> bool {
    for (&lk, &rk) in left_keys.iter().zip(right_keys) {
        let lcol = &left.columns[lk];
        let rcol = &right.columns[rk];
        let lvalid = !lcol.is_null(lrow);
        let rvalid = !rcol.is_null(rrow);
        if lvalid != rvalid {
            return false;
        }
        if lvalid && !cells_equal(lcol, lrow, rcol, rrow) {
            return false;
        }
    }
    true
}

fn validate_join_keys(
    left: &ColumnBatch,
    right: &ColumnBatch,
    left_keys: &[usize],
    right_keys: &[usize],
) -> IoResult<()> {
    if left_keys.is_empty() || left_keys.len() != right_keys.len() {
        return Err(IoError::InvalidInput(
            "hash join requires at least one matching key pair".to_string(),
        ));
    }
    for (&lk, &rk) in left_keys.iter().zip(right_keys) {
        let left_ty: ColumnType = left.schema.get(lk).map(|(_, ty)| *ty).ok_or_else(|| {
            IoError::InvalidInput(format!("join left key column {lk} out of bounds"))
        })?;
        let right_ty: ColumnType = right.schema.get(rk).map(|(_, ty)| *ty).ok_or_else(|| {
            IoError::InvalidInput(format!("join right key column {rk} out of bounds"))
        })?;
        if left_ty != right_ty {
            return Err(IoError::InvalidInput(format!(
                "join key type mismatch for left column {lk} ({left_ty:?}) and right column {rk} ({right_ty:?})"
            )));
        }
    }
    Ok(())
}

/// Runs a deterministic hash equi-join and returns matching row-index pairs.
///
/// NULL keys never match (SQL semantics). Ordering is documented on [`JoinResult`].
pub fn hash_join_indices(
    left: &ColumnBatch,
    right: &ColumnBatch,
    left_keys: &[usize],
    right_keys: &[usize],
    join_type: JoinType,
) -> IoResult<JoinResult> {
    validate_join_keys(left, right, left_keys, right_keys)?;

    let bucket_count = (right.num_rows.saturating_mul(2))
        .max(16)
        .next_power_of_two();
    let mask = bucket_count - 1;
    let mut heads = vec![NO_ROW; bucket_count];
    let mut next = vec![NO_ROW; right.num_rows];

    // Insert in reverse so collision chains are ascending by right row index.
    for rrow in (0..right.num_rows).rev() {
        if row_has_null_key(right, rrow, right_keys) {
            continue;
        }
        let hash = hash_row_keys(right, rrow, right_keys);
        let b = (hash as usize) & mask;
        next[rrow] = heads[b];
        heads[b] = rrow as u32;
    }

    let mut result = JoinResult {
        left_rows: Vec::new(),
        right_rows: Vec::new(),
    };
    for lrow in 0..left.num_rows {
        let mut matched = false;
        if !row_has_null_key(left, lrow, left_keys) {
            let hash = hash_row_keys(left, lrow, left_keys);
            let mut idx = heads[(hash as usize) & mask];
            while idx != NO_ROW {
                let rrow = idx as usize;
                if keys_equal(left, lrow, right, rrow, left_keys, right_keys) {
                    result.left_rows.push(lrow);
                    result.right_rows.push(Some(rrow));
                    matched = true;
                }
                idx = next[rrow];
            }
        }
        if !matched && join_type == JoinType::Left {
            result.left_rows.push(lrow);
            result.right_rows.push(None);
        }
    }
    Ok(result)
}

fn unique_right_name(name: &str, existing: &[String]) -> String {
    if !existing.iter().any(|n| n == name) {
        return name.to_string();
    }
    let base = format!("{name}_right");
    if !existing.iter().any(|n| n == &base) {
        return base;
    }
    let mut suffix = 2usize;
    loop {
        let candidate = format!("{base}_{suffix}");
        if !existing.iter().any(|n| n == &candidate) {
            return candidate;
        }
        suffix += 1;
    }
}

/// Executes a vectorized hash equi-join into a combined `ColumnBatch`.
///
/// Output layout is all left columns followed by all right columns. Right column names
/// that collide with existing output names are suffixed `_right`, then `_right_2`, etc.
/// Unmatched right-side cells on a LEFT join are NULL. Output row order matches
/// [`hash_join_indices`].
pub fn hash_join_batch(
    left: &ColumnBatch,
    right: &ColumnBatch,
    left_keys: &[usize],
    right_keys: &[usize],
    join_type: JoinType,
) -> IoResult<ColumnBatch> {
    let pairs = hash_join_indices(left, right, left_keys, right_keys, join_type)?;
    let out_len = pairs.len();
    let mut schema = Vec::with_capacity(left.schema.len() + right.schema.len());
    let mut names = Vec::with_capacity(left.schema.len() + right.schema.len());
    for (name, ty) in &left.schema {
        schema.push((name.clone(), *ty));
        names.push(name.clone());
    }
    for (name, ty) in &right.schema {
        let out_name = unique_right_name(name, &names);
        names.push(out_name.clone());
        schema.push((out_name, *ty));
    }

    let mut columns = Vec::with_capacity(schema.len());
    for col in &left.columns {
        let rows = &pairs.left_rows;
        columns.push(gather_column(col, out_len, |i| Some(rows[i]))?);
    }
    for col in &right.columns {
        let rows = &pairs.right_rows;
        columns.push(gather_column(col, out_len, |i| rows[i])?);
    }
    Ok(ColumnBatch::new(schema, columns, out_len))
}

/// Convenience wrapper that runs an inner join into a `ColumnBatch`.
pub fn hash_join(
    left: &ColumnBatch,
    right: &ColumnBatch,
    left_keys: &[usize],
    right_keys: &[usize],
) -> IoResult<ColumnBatch> {
    hash_join_batch(left, right, left_keys, right_keys, JoinType::Inner)
}
