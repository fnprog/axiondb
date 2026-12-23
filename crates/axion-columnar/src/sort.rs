//! Deterministic multi-key sorting, top-K selection, and row gathering.

use std::cmp::Ordering;

use axion_hal::{IoError, IoResult};

use crate::array::{ColumnArray, ColumnBatch};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SortKey {
    pub col: usize,
    pub ascending: bool,
    pub nulls_first: bool,
}

impl SortKey {
    /// Ascending with NULLS LAST (SQL default for ASC).
    pub fn asc(col: usize) -> Self {
        Self {
            col,
            ascending: true,
            nulls_first: false,
        }
    }

    /// Descending with NULLS FIRST (SQL default for DESC).
    pub fn desc(col: usize) -> Self {
        Self {
            col,
            ascending: false,
            nulls_first: true,
        }
    }

    pub fn asc_nulls_first(col: usize) -> Self {
        Self {
            col,
            ascending: true,
            nulls_first: true,
        }
    }

    pub fn desc_nulls_last(col: usize) -> Self {
        Self {
            col,
            ascending: false,
            nulls_first: false,
        }
    }
}

fn norm_f64(v: f64) -> f64 {
    if v == 0.0 {
        0.0
    } else {
        v
    }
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

fn compare_cells(col: &ColumnArray, a: usize, b: usize) -> Ordering {
    match col {
        ColumnArray::Int64 { values, .. } => values[a].cmp(&values[b]),
        ColumnArray::Float64 { values, .. } => norm_f64(values[a]).total_cmp(&norm_f64(values[b])),
        ColumnArray::Bool { values, .. } => values[a].cmp(&values[b]),
        ColumnArray::Utf8 { offsets, data, .. } => {
            cell_bytes(offsets, data, a).cmp(cell_bytes(offsets, data, b))
        }
        ColumnArray::Binary { offsets, data, .. } => {
            cell_bytes(offsets, data, a).cmp(cell_bytes(offsets, data, b))
        }
        ColumnArray::Date32 { values, .. } => values[a].cmp(&values[b]),
        ColumnArray::Timestamp64 { values, .. } => values[a].cmp(&values[b]),
    }
}

fn cmp_rows(batch: &ColumnBatch, a: usize, b: usize, keys: &[SortKey]) -> Ordering {
    for key in keys {
        let col = &batch.columns[key.col];
        let a_null = col.is_null(a);
        let b_null = col.is_null(b);
        let ord = match (a_null, b_null) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if key.nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, true) => {
                if key.nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, false) => {
                let ord = compare_cells(col, a, b);
                if key.ascending {
                    ord
                } else {
                    ord.reverse()
                }
            }
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

fn validate_keys(batch: &ColumnBatch, keys: &[SortKey]) {
    for key in keys {
        assert!(
            key.col < batch.columns.len(),
            "sort key column index out of bounds"
        );
    }
}

/// Returns all row indices ordered by `keys`; ties preserve original row order.
pub fn sort_indices(batch: &ColumnBatch, keys: &[SortKey]) -> Vec<usize> {
    validate_keys(batch, keys);
    let mut rows: Vec<usize> = (0..batch.num_rows).collect();
    rows.sort_unstable_by(|&a, &b| cmp_rows(batch, a, b, keys).then(a.cmp(&b)));
    rows
}

/// Sorts an explicit selection vector; ties preserve selection order.
pub fn sort_selection(
    batch: &ColumnBatch,
    selection: &[usize],
    keys: &[SortKey],
) -> IoResult<Vec<usize>> {
    validate_keys(batch, keys);
    for &row in selection {
        if row >= batch.num_rows {
            return Err(IoError::InvalidInput(format!(
                "selection row {row} out of bounds for batch of {} rows",
                batch.num_rows
            )));
        }
    }
    let mut rows: Vec<(usize, usize)> = selection
        .iter()
        .copied()
        .enumerate()
        .map(|(pos, row)| (row, pos))
        .collect();
    rows.sort_unstable_by(|&(a, a_pos), &(b, b_pos)| {
        cmp_rows(batch, a, b, keys).then(a_pos.cmp(&b_pos))
    });
    Ok(rows.into_iter().map(|(row, _)| row).collect())
}

/// Returns the first `k` row indices in sorted order.
pub fn top_k(batch: &ColumnBatch, keys: &[SortKey], k: usize) -> Vec<usize> {
    validate_keys(batch, keys);
    let n = batch.num_rows;
    if k == 0 || n == 0 {
        return Vec::new();
    }
    if k >= n {
        return sort_indices(batch, keys);
    }
    let mut rows: Vec<usize> = (0..n).collect();
    let cmp = |&a: &usize, &b: &usize| cmp_rows(batch, a, b, keys).then(a.cmp(&b));
    rows.select_nth_unstable_by(k, cmp);
    rows.truncate(k);
    rows.sort_unstable_by(cmp);
    rows
}

/// Materializes selected rows (in the given order, duplicates allowed) into a new batch.
pub fn take_batch(batch: &ColumnBatch, rows: &[usize]) -> IoResult<ColumnBatch> {
    for &row in rows {
        if row >= batch.num_rows {
            return Err(IoError::InvalidInput(format!(
                "row index {row} out of bounds for batch of {} rows",
                batch.num_rows
            )));
        }
    }
    let mut columns = Vec::with_capacity(batch.columns.len());
    for col in &batch.columns {
        columns.push(col.take(rows)?);
    }
    Ok(ColumnBatch::new(batch.schema.clone(), columns, rows.len()))
}

/// Sorts rows into a new batch.
pub fn sort_batch(batch: &ColumnBatch, keys: &[SortKey]) -> IoResult<ColumnBatch> {
    let rows = sort_indices(batch, keys);
    take_batch(batch, &rows)
}

/// Materializes the top `k` sorted rows into a new batch.
pub fn top_k_batch(batch: &ColumnBatch, keys: &[SortKey], k: usize) -> IoResult<ColumnBatch> {
    let rows = top_k(batch, keys, k);
    take_batch(batch, &rows)
}
