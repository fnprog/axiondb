//! Persisted column/table statistics, deterministic sketches, and selectivity estimators.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use crate::types::{cmp_value, cmp_values_collated, ColumnType, SchemaError, TableSchema, Value};

const STATS_MAGIC: u32 = 0x4158_5354; // "AXST"
const STATS_VERSION: u8 = 1;
pub const HISTOGRAM_BUCKET_CAP: usize = 16;
pub const MCV_CAP: usize = 8;
const MAX_STATS_COLUMNS: usize = 1024;

/// One equi-depth histogram bucket over non-null values (inclusive endpoints).
#[derive(Debug, Clone, PartialEq)]
pub struct HistogramBucket {
    pub lower: Value,
    pub upper: Value,
    pub count: u64,
    pub distinct_count: u64,
}

/// Persisted statistics for one column.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnStats {
    pub column: String,
    pub col_type: ColumnType,
    pub null_count: u64,
    pub distinct_count: u64,
    pub min: Option<Value>,
    pub max: Option<Value>,
    pub avg_width: f64,
    pub histogram: Vec<HistogramBucket>,
    /// Deterministic most-common values, ordered by descending frequency then value.
    pub mcv: Vec<(Value, u64)>,
}

impl ColumnStats {
    pub fn ndv(&self) -> u64 {
        self.distinct_count
    }

    pub fn non_null_count(&self, row_count: u64) -> u64 {
        row_count.saturating_sub(self.null_count.min(row_count))
    }

    fn eq_selectivity(&self, row_count: u64, value: &Value) -> f64 {
        if row_count == 0 || value.is_null() {
            return 0.0;
        }
        if let Some(min) = &self.min {
            if cmp_value(value, min) == Ordering::Less {
                return 0.0;
            }
        }
        if let Some(max) = &self.max {
            if cmp_value(value, max) == Ordering::Greater {
                return 0.0;
            }
        }
        if let Some((_, count)) = self
            .mcv
            .iter()
            .find(|(v, _)| cmp_value(v, value) == Ordering::Equal)
        {
            return (*count as f64 / row_count as f64).clamp(0.0, 1.0);
        }
        if self.distinct_count == 0 {
            return 0.0;
        }
        let non_null = self.non_null_count(row_count) as f64;
        let per_value = non_null / self.distinct_count as f64;
        (per_value / row_count as f64).clamp(0.0, 1.0)
    }

    fn range_selectivity(
        &self,
        row_count: u64,
        lower: Option<(&Value, bool)>,
        upper: Option<(&Value, bool)>,
    ) -> f64 {
        if row_count == 0 {
            return 0.0;
        }
        if lower.is_some_and(|(v, _)| v.is_null()) || upper.is_some_and(|(v, _)| v.is_null()) {
            return 0.0;
        }
        if let (Some((lo, lo_inc)), Some((hi, hi_inc))) = (lower, upper) {
            match cmp_value(lo, hi) {
                Ordering::Greater => return 0.0,
                Ordering::Equal if !(lo_inc && hi_inc) => return 0.0,
                _ => {}
            }
        }
        if self.histogram.is_empty() {
            return 0.0;
        }
        let mut matching = 0.0f64;
        for bucket in &self.histogram {
            let ord_lo = cmp_value(&bucket.lower, &bucket.upper);
            if ord_lo == Ordering::Equal {
                if value_in_range(&bucket.lower, lower, upper) {
                    matching += bucket.count as f64;
                }
                continue;
            }
            let outside = match upper {
                Some((hi, inc)) => {
                    let ord = cmp_value(&bucket.lower, hi);
                    ord == Ordering::Greater || (ord == Ordering::Equal && !inc)
                }
                None => false,
            } || match lower {
                Some((lo, inc)) => {
                    let ord = cmp_value(&bucket.upper, lo);
                    ord == Ordering::Less || (ord == Ordering::Equal && !inc)
                }
                None => false,
            };
            if outside {
                continue;
            }
            let fully_inside = match lower {
                Some((lo, inc)) => {
                    let ord = cmp_value(&bucket.lower, lo);
                    ord == Ordering::Greater || (ord == Ordering::Equal && inc)
                }
                None => true,
            } && match upper {
                Some((hi, inc)) => {
                    let ord = cmp_value(&bucket.upper, hi);
                    ord == Ordering::Less || (ord == Ordering::Equal && inc)
                }
                None => true,
            };
            if fully_inside {
                matching += bucket.count as f64;
                continue;
            }
            match (numeric_value(&bucket.lower), numeric_value(&bucket.upper)) {
                (Some(bl), Some(bu)) if bu > bl => {
                    let lo = lower
                        .and_then(|(v, _)| numeric_value(v))
                        .unwrap_or(bl)
                        .max(bl);
                    let hi = upper
                        .and_then(|(v, _)| numeric_value(v))
                        .unwrap_or(bu)
                        .min(bu);
                    if hi >= lo {
                        let frac = ((hi - lo) / (bu - bl)).clamp(0.0, 1.0);
                        matching += bucket.count as f64 * frac;
                    }
                }
                _ => {
                    matching += bucket.count as f64 * 0.5;
                }
            }
        }
        (matching / row_count as f64).clamp(0.0, 1.0)
    }

    fn in_selectivity(&self, row_count: u64, values: &[Value]) -> f64 {
        let mut total = 0.0f64;
        let mut seen: Vec<&Value> = Vec::new();
        for value in values {
            if value.is_null() {
                continue;
            }
            if seen
                .iter()
                .any(|existing| cmp_value(existing, value) == Ordering::Equal)
            {
                continue;
            }
            seen.push(value);
            total += self.eq_selectivity(row_count, value);
        }
        total.clamp(0.0, 1.0)
    }

    fn like_selectivity(&self, row_count: u64, pattern: &str, case_insensitive: bool) -> f64 {
        if row_count == 0 {
            return 0.0;
        }
        let non_null_frac = self.non_null_count(row_count) as f64 / row_count as f64;
        if case_insensitive {
            return (non_null_frac * 0.25).clamp(0.0, 1.0);
        }
        match like_shape(pattern) {
            LikeShape::Exact(text) => self.eq_selectivity(row_count, &Value::Text(text)),
            LikeShape::Unbounded => non_null_frac.clamp(0.0, 1.0),
            LikeShape::Prefix { lower, upper } => {
                let lo = Value::Text(lower);
                match upper {
                    Some(text) => self.range_selectivity(
                        row_count,
                        Some((&lo, true)),
                        Some((&Value::Text(text), false)),
                    ),
                    None => self.range_selectivity(row_count, Some((&lo, true)), None),
                }
            }
        }
    }
}

/// Persisted statistics for one table (all columns keyed deterministically by name).
#[derive(Debug, Clone, PartialEq)]
pub struct TableStats {
    pub table: String,
    pub table_id: u32,
    pub row_count: u64,
    pub columns: BTreeMap<String, ColumnStats>,
}

impl TableStats {
    pub fn column(&self, name: &str) -> Option<&ColumnStats> {
        self.columns.get(name)
    }

    pub fn estimate_eq_rows(&self, column: &str, value: &Value) -> Option<f64> {
        let col = self.columns.get(column)?;
        Some(col.eq_selectivity(self.row_count, value) * self.row_count as f64)
    }

    pub fn estimate_range_rows(
        &self,
        column: &str,
        lower: Option<(&Value, bool)>,
        upper: Option<(&Value, bool)>,
    ) -> Option<f64> {
        let col = self.columns.get(column)?;
        Some(col.range_selectivity(self.row_count, lower, upper) * self.row_count as f64)
    }

    pub fn estimate_in_rows(&self, column: &str, values: &[Value]) -> Option<f64> {
        let col = self.columns.get(column)?;
        Some(col.in_selectivity(self.row_count, values) * self.row_count as f64)
    }

    pub fn estimate_like_rows(
        &self,
        column: &str,
        pattern: &str,
        case_insensitive: bool,
    ) -> Option<f64> {
        let col = self.columns.get(column)?;
        Some(
            col.like_selectivity(self.row_count, pattern, case_insensitive) * self.row_count as f64,
        )
    }

    /// Estimates distinct group count for a set of grouping columns.
    pub fn estimate_group_count(&self, columns: &[&str]) -> Option<u64> {
        if columns.is_empty() {
            return Some(u64::from(self.row_count > 0));
        }
        let mut product = 1u128;
        for name in columns {
            let ndv = self.columns.get(*name)?.distinct_count.max(1) as u128;
            product = product.saturating_mul(ndv);
        }
        Some((product.min(self.row_count as u128)) as u64)
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(128);
        out.extend_from_slice(&STATS_MAGIC.to_le_bytes());
        out.push(STATS_VERSION);
        out.extend_from_slice(&self.table_id.to_le_bytes());
        put_str(&mut out, &self.table);
        out.extend_from_slice(&self.row_count.to_le_bytes());
        out.extend_from_slice(&(self.columns.len() as u32).to_le_bytes());
        for col in self.columns.values() {
            put_str(&mut out, &col.column);
            out.push(col.col_type.to_tag());
            out.extend_from_slice(&col.null_count.to_le_bytes());
            out.extend_from_slice(&col.distinct_count.to_le_bytes());
            put_opt_value(&mut out, &col.min);
            put_opt_value(&mut out, &col.max);
            out.extend_from_slice(&col.avg_width.to_bits().to_le_bytes());
            out.extend_from_slice(&(col.histogram.len() as u32).to_le_bytes());
            for bucket in &col.histogram {
                put_value(&mut out, &bucket.lower);
                put_value(&mut out, &bucket.upper);
                out.extend_from_slice(&bucket.count.to_le_bytes());
                out.extend_from_slice(&bucket.distinct_count.to_le_bytes());
            }
            out.extend_from_slice(&(col.mcv.len() as u32).to_le_bytes());
            for (value, count) in &col.mcv {
                put_value(&mut out, value);
                out.extend_from_slice(&count.to_le_bytes());
            }
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, SchemaError> {
        let mut r = Reader { bytes, pos: 0 };
        let magic = r.read_u32()?;
        if magic != STATS_MAGIC {
            return Err(SchemaError::CorruptCatalog(
                "invalid table stats magic".to_string(),
            ));
        }
        let version = r.read_u8()?;
        if version != STATS_VERSION {
            return Err(SchemaError::CorruptCatalog(format!(
                "unsupported table stats version {version}"
            )));
        }
        let table_id = r.read_u32()?;
        let table = r.read_str()?;
        let row_count = r.read_u64()?;
        let col_count = r.read_u32()? as usize;
        if col_count > MAX_STATS_COLUMNS {
            return Err(SchemaError::CorruptCatalog(format!(
                "too many stats columns: {col_count}"
            )));
        }
        let mut columns = BTreeMap::new();
        for _ in 0..col_count {
            let column = r.read_str()?;
            let col_type = ColumnType::from_tag(r.read_u8()?)?;
            let null_count = r.read_u64()?;
            let distinct_count = r.read_u64()?;
            let min = read_opt_value(&mut r)?;
            let max = read_opt_value(&mut r)?;
            let avg_width = f64::from_bits(r.read_u64()?);
            if !avg_width.is_finite() || avg_width < 0.0 {
                return Err(SchemaError::CorruptCatalog(
                    "invalid stats average width".to_string(),
                ));
            }
            let bucket_count = r.read_u32()? as usize;
            if bucket_count > MAX_STATS_COLUMNS {
                return Err(SchemaError::CorruptCatalog(format!(
                    "too many histogram buckets: {bucket_count}"
                )));
            }
            let mut histogram = Vec::with_capacity(bucket_count);
            for _ in 0..bucket_count {
                let lower = read_value(&mut r)?;
                let upper = read_value(&mut r)?;
                let count = r.read_u64()?;
                let distinct_count = r.read_u64()?;
                histogram.push(HistogramBucket {
                    lower,
                    upper,
                    count,
                    distinct_count,
                });
            }
            let mcv_count = r.read_u32()? as usize;
            if mcv_count > MAX_STATS_COLUMNS {
                return Err(SchemaError::CorruptCatalog(format!(
                    "too many MCV entries: {mcv_count}"
                )));
            }
            let mut mcv = Vec::with_capacity(mcv_count);
            for _ in 0..mcv_count {
                mcv.push((read_value(&mut r)?, r.read_u64()?));
            }
            if columns.contains_key(&column) {
                return Err(SchemaError::CorruptCatalog(format!(
                    "duplicate stats column \"{column}\""
                )));
            }
            columns.insert(
                column.clone(),
                ColumnStats {
                    column,
                    col_type,
                    null_count,
                    distinct_count,
                    min,
                    max,
                    avg_width,
                    histogram,
                    mcv,
                },
            );
        }
        if r.pos != bytes.len() {
            return Err(SchemaError::CorruptCatalog(
                "trailing bytes in table stats".to_string(),
            ));
        }
        Ok(Self {
            table,
            table_id,
            row_count,
            columns,
        })
    }
}

/// Estimates inner-join output rows from two table stat snapshots and join columns.
pub fn estimate_join_rows(
    left: &TableStats,
    left_column: &str,
    right: &TableStats,
    right_column: &str,
) -> Option<f64> {
    let left_ndv = left.columns.get(left_column)?.distinct_count.max(1) as f64;
    let right_ndv = right.columns.get(right_column)?.distinct_count.max(1) as f64;
    let denom = left_ndv.max(right_ndv);
    Some((left.row_count as f64 * right.row_count as f64 / denom).max(0.0))
}

/// Deterministic SQL LIKE pattern shape up to the first wildcard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LikeShape {
    Exact(String),
    Prefix {
        lower: String,
        upper: Option<String>,
    },
    Unbounded,
}

pub(crate) fn like_shape(pattern: &str) -> LikeShape {
    let mut literal = String::new();
    let mut chars = pattern.chars();
    while let Some(ch) = chars.next() {
        match ch {
            '\\' => {
                if let Some(next) = chars.next() {
                    literal.push(next);
                } else {
                    literal.push('\\');
                }
            }
            '%' | '_' => {
                if literal.is_empty() {
                    return LikeShape::Unbounded;
                }
                let upper = next_text_prefix(&literal);
                return LikeShape::Prefix {
                    lower: literal,
                    upper,
                };
            }
            other => literal.push(other),
        }
    }
    LikeShape::Exact(literal)
}

fn next_text_prefix(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(ch) = chars.pop() {
        let mut code = ch as u32 + 1;
        if code == 0xD800 {
            code = 0xE000;
        }
        if let Some(next) = char::from_u32(code) {
            chars.push(next);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

fn value_in_range(
    value: &Value,
    lower: Option<(&Value, bool)>,
    upper: Option<(&Value, bool)>,
) -> bool {
    let lower_ok = match lower {
        Some((lo, inc)) => match cmp_value(value, lo) {
            Ordering::Greater => true,
            Ordering::Equal => inc,
            Ordering::Less => false,
        },
        None => true,
    };
    let upper_ok = match upper {
        Some((hi, inc)) => match cmp_value(value, hi) {
            Ordering::Less => true,
            Ordering::Equal => inc,
            Ordering::Greater => false,
        },
        None => true,
    };
    lower_ok && upper_ok
}

fn numeric_value(value: &Value) -> Option<f64> {
    match value {
        Value::Int(v) => Some(*v as f64),
        Value::Float(v) if v.is_finite() => Some(*v),
        Value::Bool(v) => Some(if *v { 1.0 } else { 0.0 }),
        Value::Date(v) => Some(*v as f64),
        Value::Timestamp(v) => Some(*v as f64),
        _ => None,
    }
}

fn value_width(value: &Value) -> usize {
    match value {
        Value::Null => 0,
        Value::Int(_) | Value::Float(_) | Value::Timestamp(_) | Value::TimestampTz(_) => 8,
        Value::Bool(_) => 1,
        Value::Date(_) => 4,
        Value::Uuid(_) => 16,
        Value::Text(text) => text.len(),
        Value::Blob(bytes) => bytes.len(),
        Value::Jsonb(value) => value.to_json_string().len(),
        Value::Inet(_) => 18,
        Value::Array(items) => items
            .iter()
            .map(|item| item.format_pg_text().map(|s| s.len()).unwrap_or(0))
            .sum(),
    }
}

/// Computes stats for one column from decoded rows.
pub fn compute_column_stats(
    schema: &TableSchema,
    col_idx: usize,
    rows: &[Vec<Value>],
) -> ColumnStats {
    let column = &schema.columns[col_idx];
    let mut values = Vec::new();
    let mut null_count = 0u64;
    let mut width_sum = 0u128;
    let mut width_count = 0u64;
    for row in rows {
        let Some(value) = row.get(col_idx) else {
            null_count += 1;
            continue;
        };
        if value.is_null() {
            null_count += 1;
            continue;
        }
        width_sum += value_width(value) as u128;
        width_count += 1;
        values.push(value.clone());
    }
    let collation = column.collation;
    values.sort_by(|a, b| cmp_values_collated(a, b, collation));
    let min = values.first().cloned();
    let max = values.last().cloned();
    let mut distinct_count = 0u64;
    let mut runs: Vec<(Value, u64)> = Vec::new();
    for value in &values {
        if let Some((last, count)) = runs.last_mut() {
            if cmp_values_collated(last, value, collation) == Ordering::Equal {
                *count += 1;
                continue;
            }
        }
        distinct_count += 1;
        runs.push((value.clone(), 1));
    }
    runs.sort_by(|(a_val, a_count), (b_val, b_count)| {
        b_count
            .cmp(a_count)
            .then_with(|| cmp_values_collated(a_val, b_val, collation))
    });
    runs.truncate(MCV_CAP);
    let mut histogram = Vec::new();
    if !values.is_empty() {
        let bucket_count = HISTOGRAM_BUCKET_CAP.min(values.len());
        for b in 0..bucket_count {
            let start = b * values.len() / bucket_count;
            let end = (b + 1) * values.len() / bucket_count;
            if start >= end {
                continue;
            }
            let slice = &values[start..end];
            let mut bucket_distinct = 1u64;
            for pair in slice.windows(2) {
                if cmp_values_collated(&pair[0], &pair[1], collation) != Ordering::Equal {
                    bucket_distinct += 1;
                }
            }
            histogram.push(HistogramBucket {
                lower: slice[0].clone(),
                upper: slice[slice.len() - 1].clone(),
                count: (end - start) as u64,
                distinct_count: bucket_distinct,
            });
        }
    }
    let avg_width = if width_count == 0 {
        0.0
    } else {
        width_sum as f64 / width_count as f64
    };
    ColumnStats {
        column: column.name.clone(),
        col_type: column.col_type,
        null_count,
        distinct_count,
        min,
        max,
        avg_width,
        histogram,
        mcv: runs,
    }
}

/// Computes a full snapshot of column/table statistics from decoded rows.
pub fn compute_table_stats(schema: &TableSchema, rows: &[Vec<Value>]) -> TableStats {
    let mut columns = BTreeMap::new();
    for col_idx in 0..schema.columns.len() {
        let stats = compute_column_stats(schema, col_idx, rows);
        columns.insert(stats.column.clone(), stats);
    }
    TableStats {
        table: schema.name.clone(),
        table_id: schema.id,
        row_count: rows.len() as u64,
        columns,
    }
}

fn put_str(out: &mut Vec<u8>, value: &str) {
    out.extend_from_slice(&(value.len() as u32).to_le_bytes());
    out.extend_from_slice(value.as_bytes());
}

fn put_value(out: &mut Vec<u8>, value: &Value) {
    let encoded = crate::codec::encode_row(std::slice::from_ref(value));
    out.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
    out.extend_from_slice(&encoded);
}

fn put_opt_value(out: &mut Vec<u8>, value: &Option<Value>) {
    match value {
        None => out.push(0),
        Some(value) => {
            out.push(1);
            put_value(out, value);
        }
    }
}

fn read_value(r: &mut Reader<'_>) -> Result<Value, SchemaError> {
    let len = r.read_u32()? as usize;
    let raw = r.take(len)?;
    let mut values = crate::codec::decode_row(raw)?;
    if values.len() != 1 {
        return Err(SchemaError::CorruptCatalog(
            "stats value must contain exactly one value".to_string(),
        ));
    }
    Ok(values.pop().unwrap())
}

fn read_opt_value(r: &mut Reader<'_>) -> Result<Option<Value>, SchemaError> {
    match r.read_u8()? {
        0 => Ok(None),
        1 => Ok(Some(read_value(r)?)),
        tag => Err(SchemaError::CorruptCatalog(format!(
            "invalid stats optional value tag {tag}"
        ))),
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], SchemaError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| SchemaError::CorruptCatalog("stats read overflow".to_string()))?;
        if end > self.bytes.len() {
            return Err(SchemaError::CorruptCatalog(
                "unexpected EOF decoding stats".to_string(),
            ));
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8, SchemaError> {
        Ok(self.take(1)?[0])
    }

    fn read_u32(&mut self) -> Result<u32, SchemaError> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn read_u64(&mut self) -> Result<u64, SchemaError> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn read_str(&mut self) -> Result<String, SchemaError> {
        let len = self.read_u32()? as usize;
        let raw = self.take(len)?;
        String::from_utf8(raw.to_vec())
            .map_err(|e| SchemaError::CorruptCatalog(format!("invalid stats UTF-8: {e}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ColumnDef, IndexDef, TextCollation};

    fn schema() -> TableSchema {
        TableSchema {
            id: 7,
            name: "items".to_string(),
            columns: vec![
                ColumnDef {
                    name: "id".to_string(),
                    col_type: ColumnType::Int,
                    nullable: false,
                    primary_key: true,
                    unique: true,
                    default: None,
                    generated: None,

                    collation: TextCollation::Binary,
},
                ColumnDef {
                    name: "tag".to_string(),
                    col_type: ColumnType::Text,
                    nullable: true,
                    primary_key: false,
                    unique: false,
                    default: None,
                    generated: None,

                    collation: TextCollation::Binary,
},
            ],
            pk_idx: 0,
            indexes: Vec::<IndexDef>::new(),
            next_index_id: 1,
            checks: Vec::new(),
            foreign_keys: Vec::new(),
            valid_time: None,
            system_time: None,
        }
    }

    #[test]
    fn stats_roundtrip_and_basic_selectivity() {
        let schema = schema();
        let rows = vec![
            vec![Value::Int(1), Value::Text("alpha".into())],
            vec![Value::Int(2), Value::Text("alpha".into())],
            vec![Value::Int(3), Value::Text("beta".into())],
            vec![Value::Int(4), Value::Null],
        ];
        let stats = compute_table_stats(&schema, &rows);
        assert_eq!(stats.row_count, 4);
        let tag = stats.column("tag").unwrap();
        assert_eq!(tag.null_count, 1);
        assert_eq!(tag.distinct_count, 2);
        assert_eq!(tag.min, Some(Value::Text("alpha".into())));
        assert_eq!(tag.max, Some(Value::Text("beta".into())));
        assert_eq!(
            stats.estimate_eq_rows("tag", &Value::Text("alpha".into())),
            Some(2.0)
        );
        assert_eq!(stats.estimate_like_rows("tag", "al%", false), Some(2.0));
        let decoded = TableStats::decode(&stats.encode()).unwrap();
        assert_eq!(decoded, stats);
        assert!(TableStats::decode(&stats.encode()[..10]).is_err());
    }

    #[test]
    fn like_prefix_shapes_handle_escapes_and_wildcards() {
        assert_eq!(
            like_shape("abc%"),
            LikeShape::Prefix {
                lower: "abc".into(),
                upper: Some("abd".into()),
            }
        );
        assert_eq!(like_shape("a\\_b"), LikeShape::Exact("a_b".into()));
        assert_eq!(like_shape("%abc"), LikeShape::Unbounded);
    }
}
