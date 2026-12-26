//! SQL tokenizer, recursive-descent parser, index-aware planner, and executor.

use std::cell::{Cell, RefCell};
use std::cmp::Ordering;
use axion_hal::DeterministicRng;
use std::collections::{BTreeMap, BTreeSet};

use axion_hal::Environment;
use axion_json::JsonValue;
use axion_storage::{IsolationLevel, StorageEngine, WriteBatch};

use crate::catalog::{HistoryOp, TableEngine};
use crate::optimizer::{
    estimate_source_rows, make_source_node, optimize_select_plan, simplify_filter_predicates,
    JoinNode, LogicalPlan, OptimizationReport, OptimizerConfig, PlanShape, SourceNode,
};
use crate::stats::{like_shape, LikeShape};
thread_local! {
    static SQL_RNG: RefCell<Option<DeterministicRng>> = RefCell::new(None);
    static SQL_NOW_MICROS: Cell<i64> = Cell::new(0);
    static SQL_HIDDEN_COLUMNS: Cell<bool> = const { Cell::new(false) };
}

static SQL_SORT_TMP_SEQ: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Sorts keyed rows in memory or through a HAL external run-merge sort when a
/// byte budget is configured. Used by `&self` execution paths (GROUP BY, joins,
/// set operations, projections) that cannot borrow `TableEngine` mutably.
fn sort_keyed_rows_with_budget(
    mut keyed: Vec<(Vec<Value>, Vec<Value>)>,
    order_spec: &[(bool, TextCollation)],
    limit: Option<usize>,
) -> Result<Vec<Vec<Value>>, SchemaError> {
    let sort_in_memory = |keyed: &mut Vec<(Vec<Value>, Vec<Value>)>| {
        keyed.sort_by(|(_, a), (_, b)| {
            for (term, (asc, collation)) in order_spec.iter().enumerate() {
                let ord = cmp_values_collated(&a[term], &b[term], *collation);
                if ord != Ordering::Equal {
                    return if *asc { ord } else { ord.reverse() };
                }
            }
            Ordering::Equal
        });
    };
    let Some(limit) = limit else {
        sort_in_memory(&mut keyed);
        return Ok(keyed.into_iter().map(|(row, _)| row).collect());
    };
    let estimated: usize = keyed
        .iter()
        .map(|(row, keys)| row.len().saturating_mul(16) + keys.len().saturating_mul(16) + 64)
        .sum();
    if estimated <= limit {
        sort_in_memory(&mut keyed);
        return Ok(keyed.into_iter().map(|(row, _)| row).collect());
    }
    let item_count = keyed.len().max(1);
    let avg_item = (estimated / item_count).max(1);
    let max_items = (limit / avg_item).max(1);
    let mut items: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(keyed.len());
    for (orig_idx, (row, keys)) in keyed.drain(..).enumerate() {
        let mut sort_key = Vec::new();
        for (term, (asc, collation)) in order_spec.iter().enumerate() {
            let mut part = crate::codec::encode_key_value_collated(&keys[term], *collation);
            if !*asc {
                for byte in &mut part {
                    *byte = 255 - *byte;
                }
            }
            sort_key.extend_from_slice(&part);
        }
        let row_bytes = crate::codec::encode_row(&row);
        let mut value = Vec::with_capacity(8 + row_bytes.len());
        value.extend_from_slice(&(orig_idx as u64).to_be_bytes());
        value.extend_from_slice(&row_bytes);
        items.push((sort_key, value));
    }
    let seq = SQL_SORT_TMP_SEQ
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let root = std::env::temp_dir().join(format!(
        "axion-sql-sort-{}-{seq}",
        std::process::id()
    ));
    let mut env = axion_hal::OsEnv::new(root.clone()).map_err(SchemaError::Io)?;
    let sorted = crate::exec_mem::external_sort_bytes(&mut env, "runs", max_items, items);
    let _ = std::fs::remove_dir_all(&root);
    let sorted = sorted.map_err(SchemaError::Io)?;
    let mut rows = Vec::with_capacity(sorted.len());
    for (_, value) in sorted {
        if value.len() < 8 {
            return Err(SchemaError::CorruptCatalog(
                "truncated sort spill record".to_string(),
            ));
        }
        rows.push(crate::codec::decode_row(&value[8..])?);
    }
    Ok(rows)
}

/// Deduplicates rows with collation semantics; spills to a streaming external
/// sort when estimated in-memory distinct state exceeds `limit`.
fn dedup_rows_collated_budget(
    rows: Vec<Vec<Value>>,
    collations: &[TextCollation],
    limit: Option<usize>,
) -> Result<(Vec<Vec<Value>>, bool), SchemaError> {
    let Some(limit) = limit else {
        return Ok((dedup_rows_collated(rows, collations), false));
    };
    let estimated: usize = rows
        .iter()
        .map(|row| row.len().saturating_mul(16) + 64)
        .sum();
    if estimated <= limit || rows.len() <= 1 {
        return Ok((dedup_rows_collated(rows, collations), false));
    }
    let avg_row = (estimated / rows.len().max(1)).max(1);
    let max_items = (limit / avg_row).max(1);
    let seq = SQL_SORT_TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let root = std::env::temp_dir().join(format!(
        "axion-sql-distinct-{}-{seq}",
        std::process::id()
    ));
    let mut env = axion_hal::OsEnv::new(root.clone()).map_err(SchemaError::Io)?;
    let mut sorter = crate::exec_mem::ExternalSorter::new("distinct/runs", max_items);
    for (idx, row) in rows.iter().enumerate() {
        let key = crate::codec::encode_row(&collated_row_key(row, collations));
        let row_bytes = crate::codec::encode_row(row);
        let mut value = Vec::with_capacity(8 + row_bytes.len());
        value.extend_from_slice(&(idx as u64).to_be_bytes());
        value.extend_from_slice(&row_bytes);
        sorter.push(&mut env, key, value).map_err(SchemaError::Io)?;
    }
    let mut cursor = sorter.finish_merge(&mut env).map_err(SchemaError::Io)?;
    let mut last_key: Option<Vec<u8>> = None;
    let mut kept: Vec<(u64, Vec<Value>)> = Vec::new();
    while let Some((key, value)) = cursor.next(&mut env).map_err(SchemaError::Io)? {
        if last_key.as_deref() == Some(key.as_slice()) {
            continue;
        }
        last_key = Some(key);
        if value.len() < 8 {
            cursor.cleanup(&mut env);
            let _ = std::fs::remove_dir_all(&root);
            return Err(SchemaError::CorruptCatalog(
                "truncated distinct spill record".to_string(),
            ));
        }
        let idx = u64::from_be_bytes(value[..8].try_into().unwrap());
        let row = crate::codec::decode_row(&value[8..])?;
        kept.push((idx, row));
    }
    cursor.cleanup(&mut env);
    let _ = std::fs::remove_dir_all(&root);
    kept.sort_by_key(|(idx, _)| *idx);
    Ok((kept.into_iter().map(|(_, row)| row).collect(), true))
}

const HIDDEN_SYSTEM_FROM: &str = "_system_from";
const HIDDEN_SYSTEM_TO: &str = "_system_to";
const HIDDEN_VALID_FROM: &str = "_valid_from";
const HIDDEN_VALID_TO: &str = "_valid_to";

fn parse_blob_literal(text: &str) -> Option<Vec<u8>> {
    let text = text.trim();
    if text.len() % 2 != 0 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut out = Vec::with_capacity(text.len() / 2);
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let hi = (bytes[i] as char).to_digit(16)? as u8;
        let lo = (bytes[i + 1] as char).to_digit(16)? as u8;
        out.push((hi << 4) | lo);
        i += 2;
    }
    Some(out)
}

fn substitute_sql_params(sql: &str, params: &[Value]) -> Result<String, SchemaError> {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 16);
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' || b == b'"' {
            let quote = b;
            let start = i;
            i += 1;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == quote {
                    if i + 1 < bytes.len() && bytes[i + 1] == quote {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err(SchemaError::ParseError(
                    "unterminated quoted SQL literal/identifier".to_string(),
                ));
            }
            out.push_str(&sql[start..i]);
            continue;
        }
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            let start = i;
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            out.push_str(&sql[start..i]);
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            let start = i;
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            if i + 1 >= bytes.len() {
                return Err(SchemaError::ParseError(
                    "unterminated block comment".to_string(),
                ));
            }
            i += 2;
            out.push_str(&sql[start..i]);
            continue;
        }
        if b == b'$' && i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit() {
            let start = i + 1;
            let mut end = start;
            while end < bytes.len() && bytes[end].is_ascii_digit() {
                end += 1;
            }
            let idx: usize = sql[start..end].parse().map_err(|_| {
                SchemaError::ParseError("invalid SQL parameter index".to_string())
            })?;
            if idx == 0 || idx > params.len() {
                return Err(SchemaError::ParseError(format!(
                    "no value supplied for parameter ${idx}"
                )));
            }
            out.push_str(&render_trigger_literal(&params[idx - 1])?);
            i = end;
            continue;
        }
        let ch = sql[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    Ok(out)
}

fn is_hidden_column_name(name: &str) -> bool {
    matches!(
        name,
        HIDDEN_SYSTEM_FROM | HIDDEN_SYSTEM_TO | HIDDEN_VALID_FROM | HIDDEN_VALID_TO
    )
}

fn hidden_columns_enabled() -> bool {
    SQL_HIDDEN_COLUMNS.with(|cell| cell.get())
}

fn visible_column_count(columns: &[ColumnDef]) -> usize {
    columns
        .iter()
        .position(|col| is_hidden_column_name(&col.name))
        .unwrap_or(columns.len())
}

fn has_hidden_columns(schema: &TableSchema) -> bool {
    schema.columns.iter().any(|col| is_hidden_column_name(&col.name))
}

fn strip_hidden_columns(schema: &TableSchema) -> TableSchema {
    let mut out = schema.clone();
    let visible = visible_column_count(&schema.columns);
    out.columns.truncate(visible);
    out
}

fn augment_temporal_query_schema(schema: &TableSchema) -> TableSchema {
    if !hidden_columns_enabled() {
        return schema.clone();
    }
    let mut out = schema.clone();
    if let Some(valid_time) = &schema.valid_time {
        if let Some(from_idx) = schema.column_index(&valid_time.from_column) {
            out.columns.push(ColumnDef {
                name: HIDDEN_VALID_FROM.to_string(),
                col_type: schema.columns[from_idx].col_type,
                nullable: true,
                primary_key: false,
                unique: false,
                default: None,
                generated: None,
                collation: schema.columns[from_idx].collation,
            });
        }
        if let Some(to_idx) = schema.column_index(&valid_time.to_column) {
            out.columns.push(ColumnDef {
                name: HIDDEN_VALID_TO.to_string(),
                col_type: schema.columns[to_idx].col_type,
                nullable: true,
                primary_key: false,
                unique: false,
                default: None,
                generated: None,
                collation: schema.columns[to_idx].collation,
            });
        }
    }
    if schema.system_time.is_some() {
        for name in [HIDDEN_SYSTEM_FROM, HIDDEN_SYSTEM_TO] {
            out.columns.push(ColumnDef {
                name: name.to_string(),
                col_type: ColumnType::Timestamp,
                nullable: true,
                primary_key: false,
                unique: false,
                default: None,
                generated: None,
                collation: TextCollation::Binary,
            });
        }
    }
    out
}

/// Installs the deterministic HAL RNG seed and virtual clock snapshot for one statement.
pub(crate) fn with_sql_context<R>(
    seed: u64,
    now_micros: i64,
    f: impl FnOnce() -> R,
) -> R {
    let previous_rng = SQL_RNG.with(|cell| cell.borrow_mut().replace(DeterministicRng::new(seed)));
    let previous_now = SQL_NOW_MICROS.with(|cell| cell.replace(now_micros));
    let result = f();
    SQL_RNG.with(|cell| {
        *cell.borrow_mut() = previous_rng;
    });
    SQL_NOW_MICROS.with(|cell| cell.set(previous_now));
    result
}

fn next_sql_uuid() -> [u8; 16] {
    let mut bytes = [0u8; 16];
    SQL_RNG.with(|cell| {
        let mut guard = cell.borrow_mut();
        let rng = guard.get_or_insert_with(|| DeterministicRng::new(0));
        bytes[..8].copy_from_slice(&rng.next_u64().to_be_bytes());
        bytes[8..].copy_from_slice(&rng.next_u64().to_be_bytes());
    });
    bytes[6] = (bytes[6] & 0x0f) | 0x40; // RFC 4122 version 4
    bytes[8] = (bytes[8] & 0x3f) | 0x80; // RFC 4122 variant
    bytes
}

use crate::types::{
    cmp_value, cmp_values_collated, collation_key_value, format_date, format_inet,
    PartitionBound, PartitionStrategy,
    format_timestamp, format_timestamptz, format_uuid, parse_date, parse_timestamp,
    parse_timestamptz, parse_uuid, CheckDef, CheckOp, ColumnDef, ColumnType, FkAction,
    ForeignKeyDef, FunctionDef, MaterializedViewDef, RowFilter, SchemaError, SystemTimeDef,
    TableSchema, TextCollation, TriggerDef, TriggerEvent, ValidTimeDef, Value,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScanPlan {
    PrimaryKeyLookup,
    PrimaryKeyRangeScan,
    IndexScan(String),
    IndexRangeScan(String),
    FullTableScan,
    JoinScan,
    ZoneMapSkip,
    EmptyResult,
    IndexJoinScan,
    NestedLoopJoinScan,
    Literal,
    Insert,
    InsertSelect,
    Update,
    Delete,
}

#[derive(Debug, Clone, PartialEq)]
pub enum QueryResult {
    Rows {
        columns: Vec<(String, ColumnType)>,
        rows: Vec<Vec<Value>>,
        plan: ScanPlan,
    },
    Command {
        tag: String,
    },
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Ident(String),
    Str(String),
    Int(i64),
    Float(f64),
    Param(usize),
    Comma,
    Semicolon,
    LParen,
    RParen,
    LBracket,
    RBracket,
    Star,
    Plus,
    Minus,
    Slash,
    ColonColon,
    Eq,
    Neq,
    Lt,
    Le,
    Gt,
    Ge,
    Arrow,
    ArrowText,
    HashArrow,
    HashArrowText,
    Contains,
    Question,
}

fn tokenize(sql: &str) -> Result<Vec<Token>, SchemaError> {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let mut tokens = Vec::new();

    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Line comment `-- ...`
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Block comment `/* ... */`
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            if i + 1 >= bytes.len() {
                return Err(SchemaError::ParseError(
                    "unterminated block comment".to_string(),
                ));
            }
            i += 2;
            continue;
        }

        match b {
            b',' => {
                tokens.push(Token::Comma);
                i += 1;
            }
            b';' => {
                tokens.push(Token::Semicolon);
                i += 1;
            }
            b'(' => {
                tokens.push(Token::LParen);
                i += 1;
            }
            b')' => {
                tokens.push(Token::RParen);
                i += 1;
            }
            b'[' => {
                tokens.push(Token::LBracket);
                i += 1;
            }
            b']' => {
                tokens.push(Token::RBracket);
                i += 1;
            }
            b'*' => {
                tokens.push(Token::Star);
                i += 1;
            }
            b'+' => {
                tokens.push(Token::Plus);
                i += 1;
            }
            b'-' => {
                if i + 1 < bytes.len() && bytes[i + 1] == b'>' {
                    if i + 2 < bytes.len() && bytes[i + 2] == b'>' {
                        tokens.push(Token::ArrowText);
                        i += 3;
                    } else {
                        tokens.push(Token::Arrow);
                        i += 2;
                    }
                } else {
                    tokens.push(Token::Minus);
                    i += 1;
                }
            }
            b'#' if i + 1 < bytes.len() && bytes[i + 1] == b'>' => {
                if i + 2 < bytes.len() && bytes[i + 2] == b'>' {
                    tokens.push(Token::HashArrowText);
                    i += 3;
                } else {
                    tokens.push(Token::HashArrow);
                    i += 2;
                }
            }
            b'@' if i + 1 < bytes.len() && bytes[i + 1] == b'>' => {
                tokens.push(Token::Contains);
                i += 2;
            }
            b'?' => {
                tokens.push(Token::Question);
                i += 1;
            }
            b'/' => {
                tokens.push(Token::Slash);
                i += 1;
            }
            b':' if i + 1 < bytes.len() && bytes[i + 1] == b':' => {
                tokens.push(Token::ColonColon);
                i += 2;
            }
            b'=' => {
                tokens.push(Token::Eq);
                i += 1;
            }
            b'!' if i + 1 < bytes.len() && bytes[i + 1] == b'=' => {
                tokens.push(Token::Neq);
                i += 2;
            }
            b'<' => {
                if i + 1 < bytes.len() && bytes[i + 1] == b'>' {
                    tokens.push(Token::Neq);
                    i += 2;
                } else if i + 1 < bytes.len() && bytes[i + 1] == b'=' {
                    tokens.push(Token::Le);
                    i += 2;
                } else {
                    tokens.push(Token::Lt);
                    i += 1;
                }
            }
            b'>' => {
                if i + 1 < bytes.len() && bytes[i + 1] == b'=' {
                    tokens.push(Token::Ge);
                    i += 2;
                } else {
                    tokens.push(Token::Gt);
                    i += 1;
                }
            }
            b'\'' => {
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < bytes.len() {
                    let ch = sql[i..].chars().next().unwrap();
                    i += ch.len_utf8();
                    if ch == '\'' {
                        if i < bytes.len() && bytes[i] == b'\'' {
                            s.push('\'');
                            i += 1;
                        } else {
                            closed = true;
                            break;
                        }
                    } else {
                        s.push(ch);
                    }
                }
                if !closed {
                    return Err(SchemaError::ParseError(
                        "unterminated string literal".to_string(),
                    ));
                }
                tokens.push(Token::Str(s));
            }
            b'"' => {
                i += 1;
                let start = i;
                while i < bytes.len() && bytes[i] != b'"' {
                    i += 1;
                }
                if i >= bytes.len() {
                    return Err(SchemaError::ParseError(
                        "unterminated quoted identifier".to_string(),
                    ));
                }
                let ident = sql[start..i].to_ascii_lowercase();
                i += 1;
                tokens.push(Token::Ident(ident));
            }
            b'0'..=b'9' => {
                let (tok, next_i) = read_number(sql, i, false)?;
                tokens.push(tok);
                i = next_i;
            }
            b'$' => {
                i += 1;
                let start = i;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                if start == i {
                    return Err(SchemaError::ParseError(
                        "expected parameter number after '$'".to_string(),
                    ));
                }
                let n = sql[start..i].parse::<usize>().map_err(|_| {
                    SchemaError::ParseError("invalid parameter number".to_string())
                })?;
                tokens.push(Token::Param(n));
            }
            _ if is_ident_start(b) => {
                let start = i;
                i += 1;
                while i < bytes.len() && is_ident_cont(bytes[i]) {
                    i += 1;
                }
                tokens.push(Token::Ident(sql[start..i].to_ascii_lowercase()));
            }
            other => {
                return Err(SchemaError::ParseError(format!(
                    "unexpected character '{}' in SQL",
                    other as char
                )))
            }
        }
    }

    Ok(tokens)
}

fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}

fn is_window_function_name(name: &str) -> bool {
    matches!(
        name,
        "row_number" | "rank" | "count" | "sum" | "min" | "max" | "avg"
    )
}

fn is_ident_cont(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'.'
}

fn read_number(sql: &str, start: usize, negative: bool) -> Result<(Token, usize), SchemaError> {
    let bytes = sql.as_bytes();
    let mut i = start;
    let mut has_dot = false;
    while i < bytes.len() {
        if bytes[i].is_ascii_digit() {
            i += 1;
        } else if bytes[i] == b'.' && !has_dot {
            has_dot = true;
            i += 1;
        } else {
            break;
        }
    }
    let slice = &sql[start..i];
    let raw = if negative {
        format!("-{slice}")
    } else {
        slice.to_string()
    };
    if has_dot {
        let f = raw
            .parse::<f64>()
            .map_err(|_| SchemaError::ParseError(format!("invalid float literal: {raw}")))?;
        Ok((Token::Float(f), i))
    } else {
        let v = raw
            .parse::<i64>()
            .map_err(|_| SchemaError::ParseError(format!("invalid integer literal: {raw}")))?;
        Ok((Token::Int(v), i))
    }
}

#[inline]
fn skip_sql_ws(bytes: &[u8], pos: &mut usize) {
    while *pos < bytes.len() && bytes[*pos].is_ascii_whitespace() {
        *pos += 1;
    }
}

#[inline]
fn scan_sql_ident<'a>(bytes: &'a [u8], pos: &mut usize) -> Option<&'a [u8]> {
    let start = *pos;
    if start >= bytes.len() || !is_ident_start(bytes[start]) {
        return None;
    }
    *pos += 1;
    while *pos < bytes.len() && is_ident_cont(bytes[*pos]) {
        *pos += 1;
    }
    Some(&bytes[start..*pos])
}

#[inline]
fn sql_kw_eq(word: &[u8], expected: &str) -> bool {
    word.eq_ignore_ascii_case(expected.as_bytes())
}

/// Parses the literal/multi-row `INSERT INTO t VALUES (...)` shape directly
/// from the SQL bytes, bypassing token/AST allocation. Returns `None` for any
/// shape outside this fast path so the full tokenizer/parser handles it.
#[inline]
fn parse_fast_insert_header<'a>(sql: &'a str, pos: &mut usize) -> Option<&'a [u8]> {
    let bytes = sql.as_bytes();
    skip_sql_ws(bytes, pos);
    let kw = scan_sql_ident(bytes, pos)?;
    if !sql_kw_eq(kw, "insert") {
        return None;
    }
    skip_sql_ws(bytes, pos);
    let into = scan_sql_ident(bytes, pos)?;
    if !sql_kw_eq(into, "into") {
        return None;
    }
    skip_sql_ws(bytes, pos);
    scan_sql_ident(bytes, pos)
}

fn parse_fast_text_literal(sql: &str, pos: &mut usize) -> Option<Value> {
    let bytes = sql.as_bytes();
    if bytes.get(*pos) != Some(&b'\'') {
        return None;
    }
    *pos += 1;
    let start = *pos;
    let mut i = *pos;
    let mut escaped = false;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                escaped = true;
                i += 2;
                continue;
            }
            let end = i;
            *pos = i + 1;
            if !escaped {
                return Some(Value::Text(sql[start..end].to_string()));
            }
            let mut out = String::with_capacity(end - start);
            let mut seg = start;
            let mut j = start;
            while j < end {
                if bytes[j] == b'\'' && j + 1 < end && bytes[j + 1] == b'\'' {
                    out.push_str(&sql[seg..j]);
                    out.push('\'');
                    j += 2;
                    seg = j;
                } else {
                    j += 1;
                }
            }
            out.push_str(&sql[seg..end]);
            return Some(Value::Text(out));
        }
        i += 1;
    }
    None
}

fn parse_fast_number(sql: &str, pos: &mut usize) -> Option<Value> {
    let bytes = sql.as_bytes();
    let start = *pos;
    let negative = match bytes.get(start) {
        Some(b'-') => {
            *pos += 1;
            true
        }
        Some(b'+') => {
            *pos += 1;
            false
        }
        _ => false,
    };
    let digits_start = *pos;
    if !bytes.get(digits_start).is_some_and(u8::is_ascii_digit) {
        return None;
    }
    let mut i = *pos;
    let mut has_dot = false;
    while i < bytes.len() {
        if bytes[i].is_ascii_digit() {
            i += 1;
        } else if bytes[i] == b'.' && !has_dot {
            has_dot = true;
            i += 1;
        } else {
            break;
        }
    }
    let raw = &sql[digits_start..i];
    *pos = i;
    if has_dot {
        let v = raw.parse::<f64>().ok()?;
        Some(Value::Float(if negative { -v } else { v }))
    } else {
        let mut acc: i64 = 0;
        for &digit in raw.as_bytes() {
            acc = acc.checked_mul(10)?.checked_add((digit - b'0') as i64)?;
        }
        let v = if negative { acc.checked_neg()? } else { acc };
        Some(Value::Int(v))
    }
}

fn parse_fast_value(sql: &str, pos: &mut usize) -> Option<Value> {
    let bytes = sql.as_bytes();
    skip_sql_ws(bytes, pos);
    let b = *bytes.get(*pos)?;
    match b {
        b'\'' => parse_fast_text_literal(sql, pos),
        b'0'..=b'9' | b'-' | b'+' => parse_fast_number(sql, pos),
        _ if is_ident_start(b) => {
            let word = scan_sql_ident(bytes, pos)?;
            if sql_kw_eq(word, "null") {
                Some(Value::Null)
            } else if sql_kw_eq(word, "true") {
                Some(Value::Bool(true))
            } else if sql_kw_eq(word, "false") {
                Some(Value::Bool(false))
            } else {
                None
            }
        }
        _ => None,
    }
}

fn parse_fast_column_list(
    sql: &str,
    pos: &mut usize,
    schema: &TableSchema,
) -> Option<Vec<usize>> {
    let bytes = sql.as_bytes();
    skip_sql_ws(bytes, pos);
    if bytes.get(*pos) != Some(&b'(') {
        return None;
    }
    *pos += 1;
    let mut indices = Vec::with_capacity(schema.columns.len());
    loop {
        skip_sql_ws(bytes, pos);
        let name = scan_sql_ident(bytes, pos)?;
        let name = std::str::from_utf8(name).ok()?;
        let idx = schema.column_index(name)?;
        if schema.columns[idx].generated.is_some() || indices.contains(&idx) {
            return None;
        }
        indices.push(idx);
        skip_sql_ws(bytes, pos);
        match bytes.get(*pos) {
            Some(b',') => {
                *pos += 1;
            }
            Some(b')') => {
                *pos += 1;
                break;
            }
            _ => return None,
        }
    }
    skip_sql_ws(bytes, pos);
    let values = scan_sql_ident(bytes, pos)?;
    if !sql_kw_eq(values, "values") {
        return None;
    }
    Some(indices)
}

#[inline]
fn parse_fast_insert_values_keyword(sql: &str, pos: &mut usize) -> bool {
    let bytes = sql.as_bytes();
    skip_sql_ws(bytes, pos);
    let start = *pos;
    if start + 6 <= bytes.len()
        && bytes[start..start + 6].eq_ignore_ascii_case(b"values")
        && (start + 6 == bytes.len() || !is_ident_cont(bytes[start + 6]))
    {
        *pos = start + 6;
        true
    } else {
        false
    }
}

fn parse_fast_insert_rows(
    sql: &str,
    pos: &mut usize,
    column_count: usize,
) -> Option<Vec<Vec<Value>>> {
    let bytes = sql.as_bytes();
    let mut rows = Vec::with_capacity(16);
    loop {
        skip_sql_ws(bytes, pos);
        if bytes.get(*pos) != Some(&b'(') {
            return None;
        }
        *pos += 1;
        let mut row = Vec::with_capacity(column_count);
        loop {
            row.push(parse_fast_value(sql, pos)?);
            skip_sql_ws(bytes, pos);
            match bytes.get(*pos) {
                Some(b',') => {
                    *pos += 1;
                }
                Some(b')') => {
                    *pos += 1;
                    break;
                }
                _ => return None,
            }
        }
        rows.push(row);
        skip_sql_ws(bytes, pos);
        match bytes.get(*pos) {
            Some(b',') => {
                *pos += 1;
            }
            _ => break,
        }
    }
    skip_sql_ws(bytes, pos);
    if bytes.get(*pos) == Some(&b';') {
        *pos += 1;
        skip_sql_ws(bytes, pos);
    }
    if *pos != bytes.len() {
        return None;
    }
    Some(rows)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CmpOp {
    Eq,
    Neq,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Predicate {
    /// SQL boolean constant: `Some(true)` = TRUE, `Some(false)` = FALSE,
    /// `None` = UNKNOWN (three-valued logic).
    Const(Option<bool>),
    Cmp { col: String, op: CmpOp, val: Value },
    CmpColumn { left: String, op: CmpOp, right: String },
    IsNull { col: String, negated: bool },
    IsBool {
        col: String,
        value: bool,
        negated: bool,
    },
    Like {
        col: String,
        pattern: String,
        case_insensitive: bool,
        negated: bool,
    },
    ScalarCmp {
        func: ScalarFunc,
        args: Vec<ScalarArg>,
        op: CmpOp,
        val: Value,
    },
    And(Vec<Predicate>),
    Or(Vec<Predicate>),
    Not(Box<Predicate>),
    InList {
        col: String,
        negated: bool,
        values: Vec<Value>,
    },
    Between {
        col: String,
        negated: bool,
        low: Value,
        high: Value,
    },
    InSubquery {
        col: String,
        negated: bool,
        stmt: Box<Stmt>,
    },
    CmpSubquery {
        col: String,
        op: CmpOp,
        stmt: Box<Stmt>,
    },
    Exists {
        negated: bool,
        stmt: Box<Stmt>,
    },
    ExprBool {
        expr: ScalarArg,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum HavingPred {
    AggCmp {
        func: WindowFunc,
        op: CmpOp,
        val: Value,
    },
    AggIsNull {
        func: WindowFunc,
        negated: bool,
    },
    Cmp {
        col: String,
        op: CmpOp,
        val: Value,
    },
    IsNull {
        col: String,
        negated: bool,
    },
    Like {
        col: String,
        pattern: String,
        case_insensitive: bool,
        negated: bool,
    },
    ExprBool {
        expr: ScalarArg,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum AggKind {
    CountStar,
    Count,
    CountDistinct,
    Sum,
    Min,
    Max,
    Avg,
}

impl AggKind {
    fn name(self) -> &'static str {
        match self {
            AggKind::CountStar | AggKind::Count | AggKind::CountDistinct => "count",
            AggKind::Sum => "sum",
            AggKind::Min => "min",
            AggKind::Max => "max",
            AggKind::Avg => "avg",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WindowFunc {
    RowNumber,
    Rank,
    CountStar,
    Count(String),
    Sum(String),
    Min(String),
    Max(String),
    Avg(String),
}

impl WindowFunc {
    fn name(&self) -> &'static str {
        match self {
            WindowFunc::RowNumber => "row_number",
            WindowFunc::Rank => "rank",
            WindowFunc::CountStar | WindowFunc::Count(_) => "count",
            WindowFunc::Sum(_) => "sum",
            WindowFunc::Min(_) => "min",
            WindowFunc::Max(_) => "max",
            WindowFunc::Avg(_) => "avg",
        }
    }

    fn arg(&self) -> Option<&str> {
        match self {
            WindowFunc::Count(arg)
            | WindowFunc::Sum(arg)
            | WindowFunc::Min(arg)
            | WindowFunc::Max(arg)
            | WindowFunc::Avg(arg) => Some(arg.as_str()),
            _ => None,
        }
    }

}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ScalarFunc {
    Lower,
    Upper,
    Length,
    Abs,
    Round,
    Coalesce,
    Concat,
    Substr,
    Trim,
    Ltrim,
    Rtrim,
    JsonbGet,
    JsonbGetText,
    JsonbPath,
    JsonbPathText,
    JsonbContains,
    JsonbExists,
    Now,
    GenRandomUuid,
    MakeArray,
    User(String),
}

impl ScalarFunc {
    fn name(&self) -> String {
        match self {
            ScalarFunc::Lower => "lower".to_string(),
            ScalarFunc::Upper => "upper".to_string(),
            ScalarFunc::Length => "length".to_string(),
            ScalarFunc::Abs => "abs".to_string(),
            ScalarFunc::Round => "round".to_string(),
            ScalarFunc::Coalesce => "coalesce".to_string(),
            ScalarFunc::Concat => "concat".to_string(),
            ScalarFunc::Substr => "substr".to_string(),
            ScalarFunc::Trim => "trim".to_string(),
            ScalarFunc::Ltrim => "ltrim".to_string(),
            ScalarFunc::Rtrim => "rtrim".to_string(),
            ScalarFunc::JsonbGet => "->".to_string(),
            ScalarFunc::JsonbGetText => "->>".to_string(),
            ScalarFunc::JsonbPath => "#>".to_string(),
            ScalarFunc::JsonbPathText => "#>>".to_string(),
            ScalarFunc::JsonbContains => "@>".to_string(),
            ScalarFunc::JsonbExists => "?".to_string(),
            ScalarFunc::Now => "now".to_string(),
            ScalarFunc::GenRandomUuid => "gen_random_uuid".to_string(),
            ScalarFunc::MakeArray => "array".to_string(),
            ScalarFunc::User(name) => name.clone(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ArithOp {
    Add,
    Sub,
    Mul,
    Div,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ScalarArg {
    Column(String),
    Literal(Value),
    Param(usize),
    Scalar {
        func: ScalarFunc,
        args: Vec<ScalarArg>,
    },
    Binary {
        op: ArithOp,
        left: Box<ScalarArg>,
        right: Box<ScalarArg>,
    },
    Neg(Box<ScalarArg>),
    Cast {
        expr: Box<ScalarArg>,
        target: ColumnType,
    },
    Case {
        operand: Option<Box<ScalarArg>>,
        whens: Vec<(ScalarArg, ScalarArg)>,
        else_expr: Option<Box<ScalarArg>>,
    },
    Compare {
        left: Box<ScalarArg>,
        op: CmpOp,
        right: Box<ScalarArg>,
    },
    LogicalAnd(Box<ScalarArg>, Box<ScalarArg>),
    LogicalOr(Box<ScalarArg>, Box<ScalarArg>),
    LogicalNot(Box<ScalarArg>),
    IsNull {
        expr: Box<ScalarArg>,
        negated: bool,
    },
    IsBool {
        expr: Box<ScalarArg>,
        value: bool,
        negated: bool,
    },
    Like {
        expr: Box<ScalarArg>,
        pattern: Box<ScalarArg>,
        case_insensitive: bool,
        negated: bool,
    },
    InList {
        expr: Box<ScalarArg>,
        values: Vec<ScalarArg>,
        negated: bool,
    },
    Between {
        expr: Box<ScalarArg>,
        low: Box<ScalarArg>,
        high: Box<ScalarArg>,
        negated: bool,
    },
    Collate {
        expr: Box<ScalarArg>,
        collation: TextCollation,
    },
    Aggregate {
        func: AggKind,
        args: Vec<ScalarArg>,
    },
    Subquery(Box<Stmt>),
}

fn legacy_aggregate_window_func(func: AggKind, args: &[ScalarArg]) -> Option<WindowFunc> {
    match (func, args) {
        (AggKind::CountStar, []) => Some(WindowFunc::CountStar),
        (AggKind::Count, [ScalarArg::Column(name)]) => Some(WindowFunc::Count(name.clone())),
        (AggKind::Sum, [ScalarArg::Column(name)]) => Some(WindowFunc::Sum(name.clone())),
        (AggKind::Min, [ScalarArg::Column(name)]) => Some(WindowFunc::Min(name.clone())),
        (AggKind::Max, [ScalarArg::Column(name)]) => Some(WindowFunc::Max(name.clone())),
        (AggKind::Avg, [ScalarArg::Column(name)]) => Some(WindowFunc::Avg(name.clone())),
        _ => None,
    }
}

fn having_pred_from_expr(expr: ScalarArg) -> HavingPred {
    fn simple_agg(func: &AggKind, args: &[ScalarArg]) -> Option<WindowFunc> {
        legacy_aggregate_window_func(*func, args)
    }
    match expr {
        ScalarArg::LogicalAnd(..) => HavingPred::ExprBool { expr },
        ScalarArg::Compare { left, op, right } => {
            if let ScalarArg::Literal(val) = *right {
                match *left {
                    ScalarArg::Column(col) => HavingPred::Cmp { col, op, val },
                    ScalarArg::Aggregate { func, args } => match simple_agg(&func, &args) {
                        Some(window_func) => HavingPred::AggCmp {
                            func: window_func,
                            op,
                            val,
                        },
                        None => HavingPred::ExprBool {
                            expr: ScalarArg::Compare {
                                left: Box::new(ScalarArg::Aggregate { func, args }),
                                op,
                                right: Box::new(ScalarArg::Literal(val)),
                            },
                        },
                    },
                    other => HavingPred::ExprBool {
                        expr: ScalarArg::Compare {
                            left: Box::new(other),
                            op,
                            right: Box::new(ScalarArg::Literal(val)),
                        },
                    },
                }
            } else {
                HavingPred::ExprBool {
                    expr: ScalarArg::Compare { left, op, right },
                }
            }
        }
        ScalarArg::IsNull { expr, negated } => match *expr {
            ScalarArg::Column(col) => HavingPred::IsNull { col, negated },
            ScalarArg::Aggregate { func, args } => match simple_agg(&func, &args) {
                Some(window_func) => HavingPred::AggIsNull {
                    func: window_func,
                    negated,
                },
                None => HavingPred::ExprBool {
                    expr: ScalarArg::IsNull {
                        expr: Box::new(ScalarArg::Aggregate { func, args }),
                        negated,
                    },
                },
            },
            other => HavingPred::ExprBool {
                expr: ScalarArg::IsNull {
                    expr: Box::new(other),
                    negated,
                },
            },
        },
        ScalarArg::Like {
            expr,
            pattern,
            case_insensitive,
            negated,
        } => match (*expr, *pattern) {
            (ScalarArg::Column(col), ScalarArg::Literal(Value::Text(pattern))) => {
                HavingPred::Like {
                    col,
                    pattern,
                    case_insensitive,
                    negated,
                }
            }
            (expr, pattern) => HavingPred::ExprBool {
                expr: ScalarArg::Like {
                    expr: Box::new(expr),
                    pattern: Box::new(pattern),
                    case_insensitive,
                    negated,
                },
            },
        },
        other => HavingPred::ExprBool { expr: other },
    }
}

fn select_item_has_aggregate(item: &SelectItem) -> bool {
    match item {
        SelectItem::Aggregate { .. } => true,
        SelectItem::Scalar { args, .. } => args.iter().any(scalar_arg_contains_aggregate),
        SelectItem::Expr { expr, .. } => scalar_arg_contains_aggregate(expr),
        SelectItem::Column { .. } | SelectItem::Window { .. } => false,
    }
}

fn projection_has_aggregate(projection: &Projection) -> bool {
    match projection {
        Projection::Items(items) => items.iter().any(select_item_has_aggregate),
        _ => false,
    }
}

fn key_expr_has_aggregate(key: &KeyExpr) -> bool {
    match key {
        KeyExpr::Scalar { args, .. } => args.iter().any(scalar_arg_contains_aggregate),
        KeyExpr::Expr(expr) => scalar_arg_contains_aggregate(expr),
        KeyExpr::Column(_) | KeyExpr::Ordinal(_) => false,
    }
}

fn having_pred_has_aggregate(pred: &HavingPred) -> bool {
    match pred {
        HavingPred::AggCmp { .. } | HavingPred::AggIsNull { .. } => true,
        HavingPred::ExprBool { expr } => scalar_arg_contains_aggregate(expr),
        HavingPred::Cmp { .. } | HavingPred::IsNull { .. } | HavingPred::Like { .. } => false,
    }
}

fn select_item_output_name(item: &SelectItem) -> Option<String> {
    match item {
        SelectItem::Column { name, alias } => {
            Some(alias.clone().unwrap_or_else(|| name.clone()))
        }
        SelectItem::Aggregate { func, alias } => {
            Some(alias.clone().unwrap_or_else(|| func.name().to_string()))
        }
        SelectItem::Scalar { func, alias, .. } => {
            Some(alias.clone().unwrap_or_else(|| func.name()))
        }
        SelectItem::Expr { expr, alias } => Some(
            alias
                .clone()
                .unwrap_or_else(|| scalar_expr_default_name(expr)),
        ),
        SelectItem::Window { .. } => None,
    }
}

fn select_item_as_scalar_expr(item: &SelectItem) -> Result<ScalarArg, SchemaError> {
    match item {
        SelectItem::Column { name, .. } => Ok(ScalarArg::Column(name.clone())),
        SelectItem::Aggregate { func, .. } => {
            let (kind, args) = match func {
                WindowFunc::CountStar => (AggKind::CountStar, Vec::new()),
                WindowFunc::Count(name) => (AggKind::Count, vec![ScalarArg::Column(name.clone())]),
                WindowFunc::Sum(name) => (AggKind::Sum, vec![ScalarArg::Column(name.clone())]),
                WindowFunc::Min(name) => (AggKind::Min, vec![ScalarArg::Column(name.clone())]),
                WindowFunc::Max(name) => (AggKind::Max, vec![ScalarArg::Column(name.clone())]),
                WindowFunc::Avg(name) => (AggKind::Avg, vec![ScalarArg::Column(name.clone())]),
                WindowFunc::RowNumber | WindowFunc::Rank => {
                    return Err(SchemaError::ParseError(
                        "row_number/rank are not aggregate functions".to_string(),
                    ))
                }
            };
            Ok(ScalarArg::Aggregate { func: kind, args })
        }
        SelectItem::Scalar { func, args, .. } => Ok(ScalarArg::Scalar {
            func: func.clone(),
            args: args.clone(),
        }),
        SelectItem::Expr { expr, .. } => Ok(expr.clone()),
        SelectItem::Window { .. } => Err(SchemaError::ParseError(
            "window functions cannot be used in HAVING".to_string(),
        )),
    }
}

fn expand_having_aliases(
    expr: &ScalarArg,
    columns: &[JoinedColumn],
    items: &[SelectItem],
) -> Result<ScalarArg, SchemaError> {
    match expr {
        ScalarArg::Column(name) => match resolve_joined_column(columns, name) {
            Ok(_) => Ok(expr.clone()),
            Err(SchemaError::ColumnNotFound(_)) => {
                let item = items
                    .iter()
                    .find(|item| select_item_output_name(item).as_deref() == Some(name.as_str()))
                    .ok_or_else(|| SchemaError::ColumnNotFound(name.clone()))?;
                select_item_as_scalar_expr(item)
            }
            Err(other) => Err(other),
        },
        ScalarArg::Literal(_) | ScalarArg::Param(_) => Ok(expr.clone()),
        ScalarArg::Scalar { func, args } => Ok(ScalarArg::Scalar {
            func: func.clone(),
            args: args
                .iter()
                .map(|arg| expand_having_aliases(arg, columns, items))
                .collect::<Result<Vec<_>, _>>()?,
        }),
        ScalarArg::Binary { op, left, right } => Ok(ScalarArg::Binary {
            op: *op,
            left: Box::new(expand_having_aliases(left, columns, items)?),
            right: Box::new(expand_having_aliases(right, columns, items)?),
        }),
        ScalarArg::Neg(inner) => Ok(ScalarArg::Neg(Box::new(expand_having_aliases(
            inner, columns, items,
        )?))),
        ScalarArg::Cast { expr, target } => Ok(ScalarArg::Cast {
            expr: Box::new(expand_having_aliases(expr, columns, items)?),
            target: *target,
        }),
        ScalarArg::Collate { expr, collation } => Ok(ScalarArg::Collate {
            expr: Box::new(expand_having_aliases(expr, columns, items)?),
            collation: *collation,
        }),
        ScalarArg::Case {
            operand,
            whens,
            else_expr,
        } => Ok(ScalarArg::Case {
            operand: match operand {
                Some(expr) => Some(Box::new(expand_having_aliases(expr, columns, items)?)),
                None => None,
            },
            whens: whens
                .iter()
                .map(|(cond, result)| {
                    Ok((
                        expand_having_aliases(cond, columns, items)?,
                        expand_having_aliases(result, columns, items)?,
                    ))
                })
                .collect::<Result<Vec<_>, SchemaError>>()?,
            else_expr: match else_expr {
                Some(expr) => Some(Box::new(expand_having_aliases(expr, columns, items)?)),
                None => None,
            },
        }),
        ScalarArg::Compare { left, op, right } => Ok(ScalarArg::Compare {
            left: Box::new(expand_having_aliases(left, columns, items)?),
            op: *op,
            right: Box::new(expand_having_aliases(right, columns, items)?),
        }),
        ScalarArg::LogicalAnd(left, right) => Ok(ScalarArg::LogicalAnd(
            Box::new(expand_having_aliases(left, columns, items)?),
            Box::new(expand_having_aliases(right, columns, items)?),
        )),
        ScalarArg::LogicalOr(left, right) => Ok(ScalarArg::LogicalOr(
            Box::new(expand_having_aliases(left, columns, items)?),
            Box::new(expand_having_aliases(right, columns, items)?),
        )),
        ScalarArg::LogicalNot(expr) => Ok(ScalarArg::LogicalNot(Box::new(
            expand_having_aliases(expr, columns, items)?,
        ))),
        ScalarArg::IsNull { expr, negated } => Ok(ScalarArg::IsNull {
            expr: Box::new(expand_having_aliases(expr, columns, items)?),
            negated: *negated,
        }),
        ScalarArg::IsBool {
            expr,
            value,
            negated,
        } => Ok(ScalarArg::IsBool {
            expr: Box::new(expand_having_aliases(expr, columns, items)?),
            value: *value,
            negated: *negated,
        }),
        ScalarArg::Like {
            expr,
            pattern,
            case_insensitive,
            negated,
        } => Ok(ScalarArg::Like {
            expr: Box::new(expand_having_aliases(expr, columns, items)?),
            pattern: Box::new(expand_having_aliases(pattern, columns, items)?),
            case_insensitive: *case_insensitive,
            negated: *negated,
        }),
        ScalarArg::InList {
            expr,
            values,
            negated,
        } => Ok(ScalarArg::InList {
            expr: Box::new(expand_having_aliases(expr, columns, items)?),
            values: values
                .iter()
                .map(|value| expand_having_aliases(value, columns, items))
                .collect::<Result<Vec<_>, _>>()?,
            negated: *negated,
        }),
        ScalarArg::Between {
            expr,
            low,
            high,
            negated,
        } => Ok(ScalarArg::Between {
            expr: Box::new(expand_having_aliases(expr, columns, items)?),
            low: Box::new(expand_having_aliases(low, columns, items)?),
            high: Box::new(expand_having_aliases(high, columns, items)?),
            negated: *negated,
        }),
        ScalarArg::Aggregate { func, args } => Ok(ScalarArg::Aggregate {
            func: *func,
            args: args
                .iter()
                .map(|arg| expand_having_aliases(arg, columns, items))
                .collect::<Result<Vec<_>, _>>()?,
        }),
        ScalarArg::Subquery(stmt) => Ok(ScalarArg::Subquery(stmt.clone())),
    }
}

fn scalar_expr_default_name(expr: &ScalarArg) -> String {
    match expr {
        ScalarArg::Column(name) => name.clone(),
        ScalarArg::Scalar { func, .. } => func.name(),
        ScalarArg::Aggregate { func, .. } => func.name().to_string(),
        ScalarArg::Case { .. } => "case".to_string(),
        ScalarArg::Cast { .. } => "cast".to_string(),
        ScalarArg::Collate { expr, .. } => scalar_expr_default_name(expr),
        _ => "?column?".to_string(),
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum KeyExpr {
    Column(String),
    Ordinal(usize),
    Scalar { func: ScalarFunc, args: Vec<ScalarArg> },
    Expr(ScalarArg),
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct WindowExpr {
    pub(crate) func: WindowFunc,
    pub(crate) partition_by: Vec<String>,
    pub(crate) order_by: Vec<(String, bool)>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum SelectItem {
    Column {
        name: String,
        alias: Option<String>,
    },
    Aggregate {
        func: WindowFunc,
        alias: Option<String>,
    },
    Scalar {
        func: ScalarFunc,
        args: Vec<ScalarArg>,
        alias: Option<String>,
    },
    Expr {
        expr: ScalarArg,
        alias: Option<String>,
    },
    Window {
        expr: WindowExpr,
        alias: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Projection {
    All,
    Columns(Vec<String>),
    Items(Vec<SelectItem>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinType {
    Inner,
    Left,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SetOpKind {
    Union,
    Intersect,
    Except,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum InsertSource {
    Values(Vec<Vec<Value>>),
    Select(Box<Stmt>),
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum OnConflict {
    DoNothing,
    DoUpdate {
        target: Option<String>,
        assignments: Vec<(String, ScalarArg)>,
    },
}

/// One bound of a system-time query: history sequence or commit timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SystemTimePoint {
    Seq(u64),
    Timestamp(i64),
}

/// System-time query selector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SystemTimeQuery {
    Seq(u64),
    Timestamp(i64),
    All,
    Between {
        from: SystemTimePoint,
        to: SystemTimePoint,
    },
    Only {
        from: SystemTimePoint,
        to: SystemTimePoint,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ValidTimePortion {
    pub from: Value,
    pub to: Value,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ValidTimeQuery {
    Current,
    All,
    AsOf(Value),
    Only { from: Value, to: Value },
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct JoinClause {
    pub(crate) table: String,
    pub(crate) alias: Option<String>,
    pub(crate) as_of: Option<SystemTimeQuery>,
    pub(crate) valid_time: Option<ValidTimeQuery>,
    pub(crate) join_type: JoinType,
    pub(crate) on: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Stmt {
    CreateTable {
        name: String,
        columns: Vec<ColumnDef>,
        checks: Vec<CheckDef>,
        unique_constraints: Vec<Vec<String>>,
        foreign_keys: Vec<ForeignKeyDef>,
        valid_time: Option<ValidTimeDef>,
        system_time: Option<SystemTimeDef>,
        partition_by: Option<(PartitionStrategy, Vec<String>)>,
        partition_of: Option<(String, PartitionBound)>,
        if_not_exists: bool,
    },
    CreateIndex {
        name: String,
        table: String,
        column: String,
        /// Optional JSONB dotted path for `CREATE INDEX ... (col, 'path')`.
        jsonb_path: Option<String>,
        /// Optional expression function for `CREATE INDEX ... (lower(col))`.
        expr_func: Option<String>,
        /// Optional explicit index collation (`CREATE INDEX ... (col COLLATE NOCASE)`).
        collation: Option<TextCollation>,
        zone_map: bool,
        extension_method: Option<String>,
        unique: bool,
        if_not_exists: bool,
    },
    Insert {
        table: String,
        columns: Option<Vec<String>>,
        source: InsertSource,
        on_conflict: Option<OnConflict>,
    },
    Select {
        projection: Projection,
        table: String,
        alias: Option<String>,
        as_of: Option<SystemTimeQuery>,
        valid_time: Option<ValidTimeQuery>,
        joins: Vec<JoinClause>,
        predicates: Vec<Predicate>,
        group_by: Vec<KeyExpr>,
        having: Vec<HavingPred>,
        distinct: bool,
        order_by: Vec<(KeyExpr, bool)>,
        limit: Option<usize>,
        offset: Option<usize>,
    },
    Update {
        table: String,
        assignments: Vec<(String, ScalarArg)>,
        predicates: Vec<Predicate>,
        portion: Option<ValidTimePortion>,
    },
    Delete {
        table: String,
        predicates: Vec<Predicate>,
        portion: Option<ValidTimePortion>,
    },
    Erase {
        table: String,
        predicates: Vec<Predicate>,
    },
    Explain(Box<Stmt>),
    ExplainVerbose(Box<Stmt>),
    ExplainJson(Box<Stmt>),
    CreateVirtualTable {
        name: String,
        module: String,
        if_not_exists: bool,
    },
    DropVirtualTable {
        name: String,
        if_exists: bool,
    },
    ShowTables,
    ShowViews,
    ShowMaterializedViews,
    ShowTriggers,
    ShowFunctions,
    ShowIndexes {
        table: Option<String>,
    },
    ShowStats {
        table: Option<String>,
    },
    AnalyzeTable {
        table: String,
    },
    AlterTableAddColumn {
        table: String,
        column: ColumnDef,
    },
    AlterTableRenameColumn {
        table: String,
        old_name: String,
        new_name: String,
    },
    AlterTableDropColumn {
        table: String,
        column: String,
    },
    AlterTableAddCheck {
        table: String,
        check: CheckDef,
    },
    AlterTableAddForeignKey {
        table: String,
        fk: ForeignKeyDef,
    },
    AttachPartition {
        table: String,
        child: String,
        bound: PartitionBound,
    },
    DetachPartition {
        table: String,
        child: String,
    },
    TruncateTable {
        table: String,
    },
    CreateView {
        name: String,
        query_sql: String,
        replace: bool,
        if_not_exists: bool,
    },
    DropView {
        name: String,
        if_exists: bool,
    },
    CreateMaterializedView {
        name: String,
        query_sql: String,
        if_not_exists: bool,
    },
    RefreshMaterializedView {
        name: String,
    },
    DropMaterializedView {
        name: String,
        if_exists: bool,
    },
    CreateTrigger {
        name: String,
        table: String,
        before: bool,
        event: TriggerEvent,
        body: String,
        replace: bool,
        if_not_exists: bool,
    },
    CreateFunction {
        name: String,
        params: Vec<(String, ColumnType)>,
        return_type: ColumnType,
        body: String,
        replace: bool,
        if_not_exists: bool,
    },
    CreateProcedure {
        name: String,
        body: String,
        replace: bool,
        if_not_exists: bool,
    },
    DropProcedure {
        name: String,
        if_exists: bool,
    },
    Call {
        name: String,
    },
    DropTrigger {
        name: String,
        if_exists: bool,
    },
    CreateChangefeed {
        name: String,
        table: Option<String>,
        if_not_exists: bool,
    },
    DropChangefeed {
        name: String,
        if_exists: bool,
    },
    ShowChangefeeds,
    ShowChanges {
        table: Option<String>,
        since: Option<u64>,
        limit: Option<usize>,
    },
    DropFunction {
        name: String,
        if_exists: bool,
    },
    DropTable {
        name: String,
        if_exists: bool,
    },
    DropIndex {
        name: String,
        table: Option<String>,
        if_exists: bool,
    },
    SelectLiteral {
        name: String,
        col_type: ColumnType,
        val: Value,
    },
    With {
        ctes: Vec<(String, Stmt)>,
        body: Box<Stmt>,
    },
    SetOp {
        op: SetOpKind,
        all: bool,
        left: Box<Stmt>,
        right: Box<Stmt>,
        order_by: Vec<(KeyExpr, bool)>,
        limit: Option<usize>,
        offset: Option<usize>,
    },
    Begin {
        isolation: Option<IsolationLevel>,
        start: bool,
    },
    Commit,
    Rollback,
    Savepoint(String),
    RollbackToSavepoint(String),
    ReleaseSavepoint(String),
    SetTransactionIsolation(IsolationLevel),
    ShowTransactionIsolation,
    ShowTransactionStatus,
    NoOpCommand(String),
}

fn render_sql_tokens(tokens: &[Token]) -> String {
    let mut out = String::new();
    for (idx, tok) in tokens.iter().enumerate() {
        if idx > 0 {
            out.push(' ');
        }
        match tok {
            Token::Ident(s) => out.push_str(s),
            Token::Str(s) => {
                out.push('\'');
                for ch in s.chars() {
                    if ch == '\'' {
                        out.push_str("''");
                    } else {
                        out.push(ch);
                    }
                }
                out.push('\'');
            }
            Token::Int(v) => out.push_str(&v.to_string()),
            Token::Float(v) => {
                let rendered = format!("{v:?}");
                out.push_str(&rendered);
            }
            Token::Param(n) => {
                out.push('$');
                out.push_str(&n.to_string());
            }
            Token::Comma => out.push(','),
            Token::Semicolon => out.push(';'),
            Token::LParen => out.push('('),
            Token::RParen => out.push(')'),
            Token::LBracket => out.push('['),
            Token::RBracket => out.push(']'),
            Token::Star => out.push('*'),
            Token::Plus => out.push('+'),
            Token::Minus => out.push('-'),
            Token::Slash => out.push('/'),
            Token::ColonColon => out.push_str("::"),
            Token::Eq => out.push('='),
            Token::Neq => out.push_str("!="),
            Token::Lt => out.push('<'),
            Token::Le => out.push_str("<="),
            Token::Gt => out.push('>'),
            Token::Ge => out.push_str(">="),
            Token::Arrow => out.push_str("->"),
            Token::ArrowText => out.push_str("->>"),
            Token::HashArrow => out.push_str("#>"),
            Token::HashArrowText => out.push_str("#>>"),
            Token::Contains => out.push_str("@>"),
            Token::Question => out.push('?'),
        }
    }
    out
}

struct Parser<'a> {
    tokens: &'a [Token],
    pos: usize,
}

impl<'a> Parser<'a> {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<&Token> {
        let tok = self.tokens.get(self.pos)?;
        self.pos += 1;
        Some(tok)
    }

    fn eat_ident(&mut self, kw: &str) -> bool {
        match self.peek() {
            Some(Token::Ident(s)) if s == kw => {
                self.pos += 1;
                true
            }
            _ => false,
        }
    }

    fn expect_ident(&mut self) -> Result<String, SchemaError> {
        match self.next() {
            Some(Token::Ident(s)) => Ok(s.clone()),
            other => Err(SchemaError::ParseError(format!(
                "expected identifier, got {other:?}"
            ))),
        }
    }

    fn expect_kw(&mut self, kw: &str) -> Result<(), SchemaError> {
        if self.eat_ident(kw) {
            Ok(())
        } else {
            Err(SchemaError::ParseError(format!(
                "expected keyword '{kw}', got {:?}",
                self.peek()
            )))
        }
    }

    fn eat(&mut self, expected: &Token) -> bool {
        if self.peek() == Some(expected) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, expected: &Token) -> Result<(), SchemaError> {
        if self.eat(expected) {
            Ok(())
        } else {
            Err(SchemaError::ParseError(format!(
                "expected {expected:?}, got {:?}",
                self.peek()
            )))
        }
    }

    fn parse_all(&mut self) -> Result<Vec<Stmt>, SchemaError> {
        let mut stmts = Vec::new();
        while let Some(tok) = self.peek() {
            if *tok == Token::Semicolon {
                self.pos += 1;
                continue;
            }
            stmts.push(self.parse_stmt()?);
            if let Some(Token::Semicolon) = self.peek() {
                self.pos += 1;
            } else if self.peek().is_some() {
                return Err(SchemaError::ParseError(format!(
                    "expected ';' between statements, got {:?}",
                    self.peek()
                )));
            }
        }
        Ok(stmts)
    }

    fn parse_stmt(&mut self) -> Result<Stmt, SchemaError> {
        let kw = self.expect_ident()?;
        match kw.as_str() {
            "create" => self.parse_create(),
            "call" => {
                let name = self.expect_ident()?;
                if self.eat(&Token::LParen) {
                    self.expect(&Token::RParen)?;
                }
                Ok(Stmt::Call { name })
            }
            "insert" => self.parse_insert(),
            "select" => self.parse_select(),
            "with" => self.parse_with(),
            "update" => self.parse_update(),
            "delete" => self.parse_delete(),
            "erase" => self.parse_erase(),
            "alter" => self.parse_alter(),
            "truncate" => self.parse_truncate(),
            "drop" => self.parse_drop(),
            "analyze" => {
                let _ = self.eat_ident("table");
                let table = self.expect_ident()?;
                Ok(Stmt::AnalyzeTable { table })
            }
            "explain" => {
                let mut json = false;
                let mut verbose = false;
                if self.eat(&Token::LParen) {
                    let _ = self.eat_ident("format");
                    let format = self.expect_ident()?;
                    self.expect(&Token::RParen)?;
                    match format.as_str() {
                        "json" => json = true,
                        "text" => {}
                        other => {
                            return Err(SchemaError::ParseError(format!(
                                "unsupported EXPLAIN format \"{other}\""
                            )))
                        }
                    }
                } else if self.eat_ident("json") {
                    json = true;
                } else {
                    verbose = self.eat_ident("verbose");
                }
                let inner = self.parse_stmt()?;
                if json {
                    Ok(Stmt::ExplainJson(Box::new(inner)))
                } else if verbose {
                    Ok(Stmt::ExplainVerbose(Box::new(inner)))
                } else {
                    Ok(Stmt::Explain(Box::new(inner)))
                }
            }
            "show" => {
                if self.eat_ident("transaction_isolation") {
                    Ok(Stmt::ShowTransactionIsolation)
                } else if self.eat_ident("transaction") {
                    if self.eat_ident("isolation") {
                        self.expect_kw("level")?;
                        Ok(Stmt::ShowTransactionIsolation)
                    } else if self.eat_ident("status") {
                        Ok(Stmt::ShowTransactionStatus)
                    } else {
                        Err(SchemaError::ParseError(
                            "expected ISOLATION LEVEL or STATUS after SHOW TRANSACTION".to_string(),
                        ))
                    }
                } else if self.eat_ident("tables") {
                    Ok(Stmt::ShowTables)
                } else if self.eat_ident("materialized") {
                    if self.eat_ident("views") || self.eat_ident("view") {
                        Ok(Stmt::ShowMaterializedViews)
                    } else {
                        Err(SchemaError::ParseError(
                            "expected VIEWS after SHOW MATERIALIZED".to_string(),
                        ))
                    }
                } else if self.eat_ident("views") || self.eat_ident("view") {
                    Ok(Stmt::ShowViews)
                } else if self.eat_ident("triggers") {
                    Ok(Stmt::ShowTriggers)
                } else if self.eat_ident("functions") || self.eat_ident("function") {
                    Ok(Stmt::ShowFunctions)
                } else if self.eat_ident("indexes") || self.eat_ident("index") {
                    let table = if self.eat_ident("from") || self.eat_ident("on") {
                        Some(self.expect_ident()?)
                    } else {
                        None
                    };
                    Ok(Stmt::ShowIndexes { table })
                } else if self.eat_ident("stats") || self.eat_ident("statistics") {
                    let table = if self.eat_ident("from")
                        || self.eat_ident("on")
                        || self.eat_ident("for")
                    {
                        Some(self.expect_ident()?)
                    } else {
                        None
                    };
                    Ok(Stmt::ShowStats { table })
                } else if self.eat_ident("changefeeds") || self.eat_ident("changefeed") {
                    Ok(Stmt::ShowChangefeeds)
                } else if self.eat_ident("changes") {
                    let mut table = None;
                    let mut since = None;
                    let mut limit = None;
                    loop {
                        if self.eat_ident("on") || self.eat_ident("from") {
                            table = Some(self.expect_ident()?);
                        } else if self.eat_ident("since") {
                            match self.next() {
                                Some(Token::Int(v)) if *v >= 0 => since = Some(*v as u64),
                                other => {
                                    return Err(SchemaError::ParseError(format!(
                                        "expected non-negative integer after SINCE, got {other:?}"
                                    )))
                                }
                            }
                        } else if self.eat_ident("limit") {
                            match self.next() {
                                Some(Token::Int(v)) if *v >= 0 => {
                                    limit = Some(*v as usize)
                                }
                                other => {
                                    return Err(SchemaError::ParseError(format!(
                                        "expected non-negative integer after LIMIT, got {other:?}"
                                    )))
                                }
                            }
                        } else {
                            break;
                        }
                    }
                    Ok(Stmt::ShowChanges {
                        table,
                        since,
                        limit,
                    })
                } else {
                    Err(SchemaError::ParseError(
                        "expected TABLES, VIEWS, TRIGGERS, FUNCTIONS, INDEXES, STATS, CHANGEFEEDS, or CHANGES after SHOW"
                            .to_string(),
                    ))
                }
            }
            "refresh" => {
                self.expect_kw("materialized")?;
                self.expect_kw("view")?;
                if self.eat_ident("concurrently") {
                    return Err(SchemaError::ParseError(
                        "REFRESH MATERIALIZED VIEW CONCURRENTLY is not supported".to_string(),
                    ));
                }
                let name = self.expect_ident()?;
                Ok(Stmt::RefreshMaterializedView { name })
            }
            "set" => {
                let saved = self.pos;
                if self.eat_ident("transaction") {
                    if self.eat_ident("isolation") {
                        self.expect_kw("level")?;
                        let isolation = self.parse_isolation_level()?;
                        return Ok(Stmt::SetTransactionIsolation(isolation));
                    }
                    self.pos = saved;
                }
                while let Some(tok) = self.peek() {
                    if *tok == Token::Semicolon {
                        break;
                    }
                    self.pos += 1;
                }
                Ok(Stmt::NoOpCommand("SET".to_string()))
            }
            "begin" | "start" => {
                let start = kw == "start";
                if start {
                    self.expect_kw("transaction")?;
                } else {
                    let _ = self.eat_ident("transaction") || self.eat_ident("work");
                }
                let isolation = if self.eat_ident("isolation") {
                    self.expect_kw("level")?;
                    Some(self.parse_isolation_level()?)
                } else {
                    None
                };
                Ok(Stmt::Begin { isolation, start })
            }
            "commit" => {
                let _ = self.eat_ident("transaction") || self.eat_ident("work");
                Ok(Stmt::Commit)
            }
            "rollback" => {
                let _ = self.eat_ident("transaction") || self.eat_ident("work");
                if self.eat_ident("to") {
                    let _ = self.eat_ident("savepoint");
                    Ok(Stmt::RollbackToSavepoint(self.expect_ident()?))
                } else {
                    Ok(Stmt::Rollback)
                }
            }
            "savepoint" => Ok(Stmt::Savepoint(self.expect_ident()?)),
            "release" => {
                let _ = self.eat_ident("savepoint");
                Ok(Stmt::ReleaseSavepoint(self.expect_ident()?))
            }
            other => Err(SchemaError::ParseError(format!(
                "unsupported SQL statement starting with '{other}'"
            ))),
        }
    }

    fn parse_isolation_level(&mut self) -> Result<IsolationLevel, SchemaError> {
        if self.eat_ident("read") {
            if self.eat_ident("committed") || self.eat_ident("uncommitted") {
                Ok(IsolationLevel::ReadCommitted)
            } else {
                Err(SchemaError::ParseError(
                    "expected COMMITTED or UNCOMMITTED after READ in ISOLATION LEVEL"
                        .to_string(),
                ))
            }
        } else if self.eat_ident("repeatable") {
            self.expect_kw("read")?;
            Ok(IsolationLevel::RepeatableRead)
        } else if self.eat_ident("serializable") {
            Ok(IsolationLevel::Serializable)
        } else {
            Err(SchemaError::ParseError(
                "expected READ COMMITTED, REPEATABLE READ, or SERIALIZABLE after ISOLATION LEVEL"
                    .to_string(),
            ))
        }
    }

    fn parse_create(&mut self) -> Result<Stmt, SchemaError> {
        let replace = if self.eat_ident("or") {
            self.expect_kw("replace")?;
            true
        } else {
            false
        };
        if self.eat_ident("virtual") {
            if replace {
                return Err(SchemaError::ParseError(
                    "CREATE OR REPLACE VIRTUAL TABLE is not supported".to_string(),
                ));
            }
            self.expect_kw("table")?;
            let if_not_exists = self.eat_if_not_exists()?;
            let name = self.expect_ident()?;
            self.expect_kw("using")?;
            let module = self.expect_ident()?;
            return Ok(Stmt::CreateVirtualTable {
                name,
                module,
                if_not_exists,
            });
        }
        if self.eat_ident("changefeed") {
            if replace {
                return Err(SchemaError::ParseError(
                    "CREATE OR REPLACE CHANGEFEED is not supported".to_string(),
                ));
            }
            let if_not_exists = self.eat_if_not_exists()?;
            let name = self.expect_ident()?;
            let table = if self.eat_ident("on") {
                Some(self.expect_ident()?)
            } else {
                None
            };
            return Ok(Stmt::CreateChangefeed {
                name,
                table,
                if_not_exists,
            });
        }
        if self.eat_ident("materialized") {
            if replace {
                return Err(SchemaError::ParseError(
                    "CREATE OR REPLACE MATERIALIZED VIEW is not supported".to_string(),
                ));
            }
            self.expect_kw("view")?;
            let if_not_exists = self.eat_if_not_exists()?;
            let name = self.expect_ident()?;
            self.expect_kw("as")?;
            let start = self.pos;
            if self.eat_ident("select") {
                let _query = self.parse_select()?;
            } else if self.eat_ident("with") {
                let _query = self.parse_with()?;
            } else {
                return Err(SchemaError::ParseError(
                    "expected SELECT or WITH after CREATE MATERIALIZED VIEW ... AS".to_string(),
                ));
            }
            let end = self.pos;
            let query_sql = render_sql_tokens(&self.tokens[start..end]);
            return Ok(Stmt::CreateMaterializedView {
                name,
                query_sql,
                if_not_exists,
            });
        }
        if self.eat_ident("view") {
            let if_not_exists = if replace {
                false
            } else {
                self.eat_if_not_exists()?
            };
            let name = self.expect_ident()?;
            self.expect_kw("as")?;
            let start = self.pos;
            if self.eat_ident("select") {
                let _query = self.parse_select()?;
            } else if self.eat_ident("with") {
                let _query = self.parse_with()?;
            } else {
                return Err(SchemaError::ParseError(
                    "expected SELECT after CREATE VIEW ... AS".to_string(),
                ));
            }
            let end = self.pos;
            let query_sql = render_sql_tokens(&self.tokens[start..end]);
            return Ok(Stmt::CreateView {
                name,
                query_sql,
                replace,
                if_not_exists,
            });
        }
        if self.eat_ident("trigger") {
            let if_not_exists = if replace {
                false
            } else {
                self.eat_if_not_exists()?
            };
            let name = self.expect_ident()?;
            let before = if self.eat_ident("after") {
                false
            } else if self.eat_ident("before") {
                true
            } else {
                return Err(SchemaError::ParseError(
                    "expected AFTER or BEFORE after trigger name".to_string(),
                ));
            };
            let event = if self.eat_ident("insert") {
                TriggerEvent::Insert
            } else if self.eat_ident("update") {
                TriggerEvent::Update
            } else if self.eat_ident("delete") {
                TriggerEvent::Delete
            } else {
                return Err(SchemaError::ParseError(
                    "expected INSERT, UPDATE, or DELETE trigger event".to_string(),
                ));
            };
            self.expect_kw("on")?;
            let table = self.expect_ident()?;
            self.expect_kw("for")?;
            self.expect_kw("each")?;
            self.expect_kw("row")?;
            self.expect_kw("execute")?;
            let body = match self.next() {
                Some(Token::Str(body)) => body.clone(),
                other => {
                    return Err(SchemaError::ParseError(format!(
                        "expected trigger body string literal after EXECUTE, got {other:?}"
                    )))
                }
            };
            return Ok(Stmt::CreateTrigger {
                name,
                table,
                before,
                event,
                body,
                replace,
                if_not_exists,
            });
        }
        if self.eat_ident("function") {
            let if_not_exists = self.eat_if_not_exists()?;
            let name = self.expect_ident()?;
            self.expect(&Token::LParen)?;
            let mut params = Vec::new();
            if self.peek() != Some(&Token::RParen) {
                loop {
                    let param_name = self.expect_ident()?;
                    let param_type = self.parse_type_name()?;
                    if params.iter().any(|(n, _)| n == &param_name) {
                        return Err(SchemaError::ParseError(format!(
                            "duplicate parameter \"{param_name}\" on function \"{name}\""
                        )));
                    }
                    params.push((param_name, param_type));
                    if self.eat(&Token::Comma) {
                        continue;
                    }
                    break;
                }
            }
            self.expect(&Token::RParen)?;
            self.expect_kw("returns")?;
            let return_type = self.parse_type_name()?;
            self.expect_kw("as")?;
            let body = match self.next() {
                Some(Token::Str(body)) => body.clone(),
                other => {
                    return Err(SchemaError::ParseError(format!(
                        "expected single-quoted function body after AS, got {other:?}"
                    )))
                }
            };
            return Ok(Stmt::CreateFunction {
                name,
                params,
                return_type,
                body,
                replace,
                if_not_exists,
            });
        }
        if self.eat_ident("procedure") {
            let if_not_exists = self.eat_if_not_exists()?;
            let name = self.expect_ident()?;
            self.expect_kw("as")?;
            let body = match self.next() {
                Some(Token::Str(body)) => body.clone(),
                other => {
                    return Err(SchemaError::ParseError(format!(
                        "expected single-quoted procedure body after AS, got {other:?}"
                    )))
                }
            };
            return Ok(Stmt::CreateProcedure {
                name,
                body,
                replace,
                if_not_exists,
            });
        }
        if replace {
            return Err(SchemaError::ParseError(
                "expected VIEW, TRIGGER, FUNCTION, or PROCEDURE after CREATE OR REPLACE".to_string(),
            ));
        }
        if self.eat_ident("table") {
            let if_not_exists = self.eat_if_not_exists()?;
            let name = self.expect_ident()?;
            if self.eat_ident("partition") {
                self.expect_kw("of")?;
                let parent = self.expect_ident()?;
                self.expect_kw("for")?;
                self.expect_kw("values")?;
                let bound = self.parse_partition_bound_values()?;
                return Ok(Stmt::CreateTable {
                    name,
                    columns: Vec::new(),
                    checks: Vec::new(),
                    unique_constraints: Vec::new(),
                    foreign_keys: Vec::new(),
                    valid_time: None,
                    system_time: None,
                    partition_by: None,
                    partition_of: Some((parent, bound)),
                    if_not_exists,
                });
            }
            self.expect(&Token::LParen)?;
            let mut columns = Vec::new();
            let mut checks = Vec::new();
            let mut unique_constraints = Vec::new();
            let mut foreign_keys = Vec::new();
            let mut valid_time: Option<ValidTimeDef> = None;
            let mut system_time: Option<SystemTimeDef> = None;
            loop {
                let system_clause_start = match self.peek() {
                    Some(Token::Ident(s)) if s == "with" => matches!(
                        self.tokens.get(self.pos + 1),
                        Some(Token::Ident(v)) if v == "system" || v == "system_time"
                    ),
                    Some(Token::Ident(s)) if s == "system_time" => true,
                    Some(Token::Ident(s)) if s == "system" => {
                        matches!(self.tokens.get(self.pos + 1), Some(Token::Ident(v)) if v == "time")
                    }
                    _ => false,
                };
                if system_clause_start {
                    if system_time.is_some() {
                        return Err(SchemaError::ParseError(
                            "duplicate SYSTEM TIME clause".to_string(),
                        ));
                    }
                    let _ = self.eat_ident("with");
                    if !self.eat_ident("system_time") {
                        self.expect_kw("system")?;
                        self.expect_kw("time")?;
                    }
                    let retention = if self.eat_ident("retention") {
                        match self.next() {
                            Some(Token::Int(n)) if *n >= 1 => Some(*n as u64),
                            other => {
                                return Err(SchemaError::ParseError(format!(
                                    "SYSTEM_TIME RETENTION requires a positive integer, got {other:?}"
                                )))
                            }
                        }
                    } else {
                        None
                    };
                    system_time = Some(SystemTimeDef { retention });
                    if self.eat(&Token::Comma) {
                        continue;
                    }
                    break;
                }
                let valid_clause_start = match self.peek() {
                    Some(Token::Ident(s)) if s == "with" => matches!(
                        self.tokens.get(self.pos + 1),
                        Some(Token::Ident(v)) if v == "valid" || v == "valid_time"
                    ),
                    Some(Token::Ident(s)) if s == "valid_time" => {
                        self.tokens.get(self.pos + 1) == Some(&Token::LParen)
                    }
                    Some(Token::Ident(s)) if s == "valid" => {
                        matches!(
                            self.tokens.get(self.pos + 1),
                            Some(Token::Ident(v)) if v == "time"
                        ) && self.tokens.get(self.pos + 2) == Some(&Token::LParen)
                    }
                    _ => false,
                };
                if valid_clause_start {
                    if valid_time.is_some() {
                        return Err(SchemaError::ParseError(
                            "duplicate VALID TIME clause".to_string(),
                        ));
                    }
                    let _ = self.eat_ident("with");
                    if !self.eat_ident("valid_time") {
                        self.expect_kw("valid")?;
                        self.expect_kw("time")?;
                    }
                    let cols = self.parse_ident_list()?;
                    if cols.len() != 2 {
                        return Err(SchemaError::ParseError(format!(
                            "VALID TIME requires exactly two columns (from, to), got {}",
                            cols.len()
                        )));
                    }
                    valid_time = Some(ValidTimeDef {
                        from_column: cols[0].clone(),
                        to_column: cols[1].clone(),
                    });
                } else if self.eat_ident("check") {
                    checks.push(self.parse_check_clause(&name, checks.len() + 1)?);
                } else if matches!(self.peek(), Some(Token::Ident(s)) if s == "unique")
                    && matches!(self.tokens.get(self.pos + 1), Some(Token::LParen))
                {
                    self.pos += 1;
                    unique_constraints.push(self.parse_ident_list()?);
                } else if self.eat_ident("foreign") {
                    self.expect_kw("key")?;
                    let fk = self.parse_fk_column(&name, foreign_keys.len() + 1)?;
                    foreign_keys.push(fk);
                } else {
                    columns.push(self.parse_column_def()?);
                    let current_column = columns.last().unwrap().name.clone();
                    loop {
                        if self.eat_ident("check") {
                            checks.push(self.parse_check_clause(&name, checks.len() + 1)?);
                        } else if self.eat_ident("references") {
                            foreign_keys.push(self.parse_references(
                                &name,
                                &current_column,
                                foreign_keys.len() + 1,
                            )?);
                        } else {
                            break;
                        }
                    }
                }
                if self.eat(&Token::Comma) {
                    continue;
                }
                break;
            }
            self.expect(&Token::RParen)?;
            let partition_by = if self.eat_ident("partition") {
                self.expect_kw("by")?;
                let strategy_name = self.expect_ident()?;
                let strategy = match strategy_name.as_str() {
                    "range" => PartitionStrategy::Range,
                    "list" => PartitionStrategy::List,
                    "hash" => PartitionStrategy::Hash,
                    other => {
                        return Err(SchemaError::ParseError(format!(
                            "unsupported partition strategy '{other}'"
                        )))
                    }
                };
                let cols = self.parse_ident_list()?;
                if cols.is_empty() {
                    return Err(SchemaError::ParseError(
                        "partition by requires at least one key column".to_string(),
                    ));
                }
                Some((strategy, cols))
            } else {
                None
            };
            return Ok(Stmt::CreateTable {
                name,
                columns,
                checks,
                unique_constraints,
                foreign_keys,
                valid_time,
                system_time,
                partition_by,
                partition_of: None,
                if_not_exists,
            });
        }

        let unique = self.eat_ident("unique");
        if self.eat_ident("index") {
            let if_not_exists = self.eat_if_not_exists()?;
            let name = self.expect_ident()?;
            self.expect_kw("on")?;
            let table = self.expect_ident()?;
            let mut zone_map = false;
            let mut extension_method = None;
            if self.eat_ident("using") {
                let kind = self.expect_ident()?;
                if kind == "zonemap" {
                    zone_map = true;
                } else {
                    extension_method = Some(kind);
                }
            }
            self.expect(&Token::LParen)?;
            let first = self.expect_ident()?;
            let (column, expr_func) = if self.eat(&Token::LParen) {
                let arg = self.expect_ident()?;
                self.expect(&Token::RParen)?;
                if !matches!(first.as_str(), "lower" | "upper") {
                    return Err(SchemaError::ParseError(format!(
                        "unsupported index expression function '{first}'"
                    )));
                }
                (arg, Some(first))
            } else {
                (first, None)
            };
            let mut jsonb_path = None;
            let mut collation = None;
            if expr_func.is_some() {
                if self.eat_ident("collate") {
                    return Err(SchemaError::ParseError(
                        "COLLATE index specifications only support plain column indexes"
                            .to_string(),
                    ));
                }
            } else if self.eat(&Token::Comma) {
                let path = match self.next().cloned() {
                    Some(Token::Str(path)) if !path.is_empty() => path,
                    _ => {
                        return Err(SchemaError::ParseError(
                            "expected JSONB index path string, e.g. CREATE INDEX i ON t (doc, 'a.b')"
                                .to_string(),
                        ))
                    }
                };
                if self.eat(&Token::Comma) {
                    return Err(SchemaError::ParseError(
                        "JSONB path index accepts exactly one path".to_string(),
                    ));
                }
                jsonb_path = Some(path);
            } else if self.eat_ident("collate") {
                let name = self.expect_ident()?;
                collation = Some(TextCollation::parse(&name)?);
            }
            self.expect(&Token::RParen)?;
            return Ok(Stmt::CreateIndex {
                name,
                table,
                column,
                jsonb_path,
                expr_func,
                collation,
                zone_map,
                extension_method,
                unique,
                if_not_exists,
            });
        }

        Err(SchemaError::ParseError(
            "expected TABLE, VIEW, TRIGGER, or [UNIQUE] INDEX after CREATE".to_string(),
        ))
    }

    fn eat_if_not_exists(&mut self) -> Result<bool, SchemaError> {
        if self.eat_ident("if") {
            self.expect_kw("not")?;
            self.expect_kw("exists")?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn parse_fk_action_kind(&mut self, clause: &str) -> Result<FkAction, SchemaError> {
        if self.eat_ident("restrict") {
            Ok(FkAction::Restrict)
        } else if matches!(self.peek(), Some(Token::Ident(s)) if s == "no") {
            self.pos += 1;
            self.expect_kw("action")?;
            Ok(FkAction::Restrict)
        } else if self.eat_ident("cascade") {
            Ok(FkAction::Cascade)
        } else if self.eat_ident("set") {
            self.expect_kw("null")?;
            Ok(FkAction::SetNull)
        } else {
            Err(SchemaError::ParseError(format!(
                "expected RESTRICT, NO ACTION, CASCADE, or SET NULL after {clause}"
            )))
        }
    }

    fn parse_ident_list(&mut self) -> Result<Vec<String>, SchemaError> {
        self.expect(&Token::LParen)?;
        let mut names = Vec::new();
        loop {
            names.push(self.expect_ident()?);
            if self.eat(&Token::Comma) {
                continue;
            }
            break;
        }
        self.expect(&Token::RParen)?;
        Ok(names)
    }

    fn parse_fk_actions(&mut self) -> Result<(FkAction, FkAction), SchemaError> {
        let mut on_delete = None;
        let mut on_update = None;
        while self.eat_ident("on") {
            if self.eat_ident("delete") {
                if on_delete.is_some() {
                    return Err(SchemaError::ParseError(
                        "duplicate ON DELETE clause".to_string(),
                    ));
                }
                on_delete = Some(self.parse_fk_action_kind("ON DELETE")?);
            } else if self.eat_ident("update") {
                if on_update.is_some() {
                    return Err(SchemaError::ParseError(
                        "duplicate ON UPDATE clause".to_string(),
                    ));
                }
                on_update = Some(self.parse_fk_action_kind("ON UPDATE")?);
            } else {
                return Err(SchemaError::ParseError(
                    "expected DELETE or UPDATE after ON".to_string(),
                ));
            }
        }
        Ok((
            on_delete.unwrap_or(FkAction::Restrict),
            on_update.unwrap_or(FkAction::Restrict),
        ))
    }

    fn parse_references_named(
        &mut self,
        table: &str,
        columns: &[String],
        ordinal: usize,
        name_override: Option<String>,
    ) -> Result<ForeignKeyDef, SchemaError> {
        let ref_table = self.expect_ident()?;
        let ref_columns = self.parse_ident_list()?;
        if columns.len() != ref_columns.len() {
            return Err(SchemaError::ParseError(format!(
                "foreign key column count mismatch on \"{table}\": {} referencing columns vs {} referenced columns",
                columns.len(),
                ref_columns.len()
            )));
        }
        let (on_delete, on_update) = self.parse_fk_actions()?;
        Ok(ForeignKeyDef {
            name: name_override.unwrap_or_else(|| format!("{table}_fk_{ordinal}")),
            column: columns[0].clone(),
            extra_columns: columns[1..].to_vec(),
            ref_table,
            ref_column: ref_columns[0].clone(),
            extra_ref_columns: ref_columns[1..].to_vec(),
            on_delete,
            on_update,
        })
    }

    fn parse_references(
        &mut self,
        table: &str,
        column: &str,
        ordinal: usize,
    ) -> Result<ForeignKeyDef, SchemaError> {
        self.parse_references_named(table, &[column.to_string()], ordinal, None)
    }

    fn parse_fk_column_named(
        &mut self,
        table: &str,
        ordinal: usize,
        name_override: Option<String>,
    ) -> Result<ForeignKeyDef, SchemaError> {
        let columns = self.parse_ident_list()?;
        self.expect_kw("references")?;
        self.parse_references_named(table, &columns, ordinal, name_override)
    }

    fn parse_fk_column(
        &mut self,
        table: &str,
        ordinal: usize,
    ) -> Result<ForeignKeyDef, SchemaError> {
        self.parse_fk_column_named(table, ordinal, None)
    }

    fn parse_check_clause_named(
        &mut self,
        table: &str,
        ordinal: usize,
        name_override: Option<String>,
    ) -> Result<CheckDef, SchemaError> {
        self.expect(&Token::LParen)?;
        let column = self.expect_ident()?;
        let op = match self.parse_cmp_op()? {
            CmpOp::Eq => CheckOp::Eq,
            CmpOp::Neq => CheckOp::Neq,
            CmpOp::Lt => CheckOp::Lt,
            CmpOp::Le => CheckOp::Le,
            CmpOp::Gt => CheckOp::Gt,
            CmpOp::Ge => CheckOp::Ge,
        };
        let value = self.parse_value()?;
        self.expect(&Token::RParen)?;
        Ok(CheckDef {
            name: name_override.unwrap_or_else(|| format!("{table}_check_{ordinal}")),
            column,
            op,
            value,
        })
    }

    fn parse_check_clause(
        &mut self,
        table: &str,
        ordinal: usize,
    ) -> Result<CheckDef, SchemaError> {
        self.parse_check_clause_named(table, ordinal, None)
    }

    fn parse_partition_bound_values(&mut self) -> Result<PartitionBound, SchemaError> {
        let parse_tuple = |parser: &mut Parser, allow_minmax: bool| -> Result<Option<Vec<Value>>, SchemaError> {
            parser.expect(&Token::LParen)?;
            if allow_minmax
                && (parser.eat_ident("minvalue") || parser.eat_ident("maxvalue"))
            {
                parser.expect(&Token::RParen)?;
                return Ok(None);
            }
            let mut values = Vec::new();
            loop {
                values.push(parser.parse_value()?);
                if parser.eat(&Token::Comma) {
                    continue;
                }
                break;
            }
            parser.expect(&Token::RParen)?;
            Ok(Some(values))
        };
        if self.eat_ident("from") {
            let from = parse_tuple(self, true)?;
            self.expect_kw("to")?;
            let to = parse_tuple(self, true)?;
            return Ok(PartitionBound::Range { from, to });
        }
        if self.eat_ident("in") {
            self.expect(&Token::LParen)?;
            let mut rows = Vec::new();
            if self.peek() == Some(&Token::LParen) {
                loop {
                    let tuple = parse_tuple(self, false)?.unwrap_or_default();
                    rows.push(tuple);
                    if self.eat(&Token::Comma) {
                        continue;
                    }
                    break;
                }
            } else {
                loop {
                    rows.push(vec![self.parse_value()?]);
                    if self.eat(&Token::Comma) {
                        continue;
                    }
                    break;
                }
            }
            self.expect(&Token::RParen)?;
            return Ok(PartitionBound::List(rows));
        }
        if self.eat_ident("with") {
            self.expect(&Token::LParen)?;
            self.expect_kw("modulus")?;
            let modulus = match self.next().cloned() {
                Some(Token::Int(v)) if v > 0 => v as u32,
                _ => return Err(SchemaError::ParseError("MODULUS must be a positive integer".to_string())),
            };
            self.expect(&Token::Comma)?;
            self.expect_kw("remainder")?;
            let remainder = match self.next().cloned() {
                Some(Token::Int(v)) if v >= 0 => v as u32,
                _ => return Err(SchemaError::ParseError("REMAINDER must be a non-negative integer".to_string())),
            };
            self.expect(&Token::RParen)?;
            return Ok(PartitionBound::Hash { modulus, remainder });
        }
        Err(SchemaError::ParseError(
            "expected FROM, IN, or WITH after FOR VALUES".to_string(),
        ))
    }

    fn parse_type_name(&mut self) -> Result<ColumnType, SchemaError> {
        let base = self.parse_base_type_name()?;
        let mut is_array = false;
        while self.eat(&Token::LBracket) {
            self.expect(&Token::RBracket)?;
            is_array = true;
        }
        if is_array {
            Ok(ColumnType::Array)
        } else {
            Ok(base)
        }
    }

    fn parse_base_type_name(&mut self) -> Result<ColumnType, SchemaError> {
        let type_kw = self.expect_ident()?;
        match type_kw.as_str() {
            "int" | "integer" | "bigint" | "smallint" | "int8" | "int4" => Ok(ColumnType::Int),
            "float" | "double" | "real" | "float8" => Ok(ColumnType::Float),
            "bool" | "boolean" => Ok(ColumnType::Bool),
            "text" | "varchar" | "char" => {
                if self.eat(&Token::LParen) {
                    let _ = self.next();
                    self.expect(&Token::RParen)?;
                }
                Ok(ColumnType::Text)
            }
            "blob" | "bytea" => Ok(ColumnType::Blob),
            "date" => Ok(ColumnType::Date),
            "timestamp" => {
                if self.eat_ident("with") {
                    self.expect_kw("time")?;
                    self.expect_kw("zone")?;
                    Ok(ColumnType::TimestampTz)
                } else if self.eat_ident("without") {
                    self.expect_kw("time")?;
                    self.expect_kw("zone")?;
                    Ok(ColumnType::Timestamp)
                } else {
                    Ok(ColumnType::Timestamp)
                }
            }
            "timestamptz" => Ok(ColumnType::TimestampTz),
            "uuid" => Ok(ColumnType::Uuid),
            "inet" | "cidr" => Ok(ColumnType::Inet),
            "jsonb" | "json" => Ok(ColumnType::Jsonb),
            other => Err(SchemaError::ParseError(format!(
                "unsupported column type '{other}'"
            ))),
        }
    }

    fn parse_column_def(&mut self) -> Result<ColumnDef, SchemaError> {
        let name = self.expect_ident()?;
        let col_type = self.parse_type_name()?;

        let mut nullable = true;
        let mut primary_key = false;
        let mut unique = false;
        let mut default: Option<Value> = None;
        let mut generated: Option<String> = None;
        let mut collation = TextCollation::Binary;

        loop {
            if self.eat_ident("primary") {
                self.expect_kw("key")?;
                primary_key = true;
                nullable = false;
                unique = true;
            } else if self.eat_ident("unique") {
                unique = true;
            } else if self.eat_ident("not") {
                self.expect_kw("null")?;
                nullable = false;
            } else if self.eat_ident("null") {
                nullable = true;
            } else if self.eat_ident("default") {
                if default.is_some() {
                    return Err(SchemaError::ParseError(format!(
                        "duplicate DEFAULT clause on column \"{name}\""
                    )));
                }
                default = Some(self.parse_value()?);
            } else if self.eat_ident("generated") {
                if generated.is_some() {
                    return Err(SchemaError::ParseError(format!(
                        "duplicate GENERATED clause on column \"{name}\""
                    )));
                }
                self.expect_kw("always")?;
                self.expect_kw("as")?;
                self.expect(&Token::LParen)?;
                let start = self.pos;
                let _expr = self.parse_scalar_arg()?;
                let end = self.pos;
                let expr_sql = render_sql_tokens(&self.tokens[start..end]);
                self.expect(&Token::RParen)?;
                self.expect_kw("stored")?;
                generated = Some(expr_sql);
            } else if self.eat_ident("collate") {
                let name = self.expect_ident()?;
                collation = TextCollation::parse(&name)?;
            } else {
                break;
            }
        }

        Ok(ColumnDef {
            name,
            col_type,
            nullable,
            primary_key,
            unique,
            default,
            generated,
            collation,
        })
    }

    fn parse_value(&mut self) -> Result<Value, SchemaError> {
        if self.eat(&Token::Minus) {
            return match self.next().cloned() {
                Some(Token::Int(v)) => v
                    .checked_neg()
                    .map(Value::Int)
                    .ok_or_else(|| SchemaError::ParseError("integer literal overflow".to_string())),
                Some(Token::Float(v)) => Ok(Value::Float(-v)),
                other => Err(SchemaError::ParseError(format!(
                    "expected numeric literal after '-', got {other:?}"
                ))),
            };
        }
        if self.eat(&Token::Plus) {
            return match self.next().cloned() {
                Some(Token::Int(v)) => Ok(Value::Int(v)),
                Some(Token::Float(v)) => Ok(Value::Float(v)),
                other => Err(SchemaError::ParseError(format!(
                    "expected numeric literal after '+', got {other:?}"
                ))),
            };
        }
        if let Some(Token::Ident(kw)) = self.peek().cloned() {
            if kw == "array" && matches!(self.tokens.get(self.pos + 1), Some(Token::LBracket)) {
                self.pos += 2;
                let mut items = Vec::new();
                if self.peek() != Some(&Token::RBracket) {
                    loop {
                        items.push(self.parse_value()?);
                        if self.eat(&Token::Comma) {
                            continue;
                        }
                        break;
                    }
                }
                self.expect(&Token::RBracket)?;
                return Ok(Value::Array(items));
            }
            if matches!(
                kw.as_str(),
                "date" | "timestamp" | "timestamptz" | "uuid" | "inet" | "cidr" | "blob"
            ) {
                self.pos += 1;
                let Some(Token::Str(s)) = self.next().cloned() else {
                    return Err(SchemaError::ParseError(format!(
                        "expected string literal after {kw}"
                    )));
                };
                return match kw.as_str() {
                    "date" => parse_date(&s).map(Value::Date).ok_or_else(|| {
                        SchemaError::ParseError(format!("invalid DATE literal '{s}'"))
                    }),
                    "timestamp" => parse_timestamp(&s).map(Value::Timestamp).ok_or_else(|| {
                        SchemaError::ParseError(format!("invalid TIMESTAMP literal '{s}'"))
                    }),
                    "timestamptz" => {
                        parse_timestamptz(&s).map(Value::TimestampTz).ok_or_else(|| {
                            SchemaError::ParseError(format!("invalid TIMESTAMPTZ literal '{s}'"))
                        })
                    }
                    "inet" | "cidr" => crate::types::parse_inet(&s)
                        .map(Value::Inet)
                        .ok_or_else(|| SchemaError::ParseError(format!("invalid INET literal '{s}'"))),
                    "blob" => parse_blob_literal(&s).map(Value::Blob).ok_or_else(|| {
                        SchemaError::ParseError(format!("invalid BLOB literal '{s}'"))
                    }),
                    _ => parse_uuid(&s).map(Value::Uuid).ok_or_else(|| {
                        SchemaError::ParseError(format!("invalid UUID literal '{s}'"))
                    }),
                };
            }
        }
        match self.next().cloned() {
            Some(Token::Int(v)) => Ok(Value::Int(v)),
            Some(Token::Float(v)) => Ok(Value::Float(v)),
            Some(Token::Str(s)) => Ok(Value::Text(s)),
            Some(Token::Ident(s)) if s == "true" => Ok(Value::Bool(true)),
            Some(Token::Ident(s)) if s == "false" => Ok(Value::Bool(false)),
            Some(Token::Ident(s)) if s == "null" => Ok(Value::Null),
            other => Err(SchemaError::ParseError(format!(
                "expected literal value, got {other:?}"
            ))),
        }
    }

    fn parse_insert(&mut self) -> Result<Stmt, SchemaError> {
        self.expect_kw("into")?;
        let table = self.expect_ident()?;

        let columns = if self.eat(&Token::LParen) {
            let mut cols = Vec::new();
            loop {
                cols.push(self.expect_ident()?);
                if self.eat(&Token::Comma) {
                    continue;
                }
                break;
            }
            self.expect(&Token::RParen)?;
            Some(cols)
        } else {
            None
        };

        let source = if self.eat_ident("values") {
            let mut rows = Vec::new();
            loop {
                self.expect(&Token::LParen)?;
                let mut vals = Vec::new();
                loop {
                    vals.push(self.parse_value()?);
                    if self.eat(&Token::Comma) {
                        continue;
                    }
                    break;
                }
                self.expect(&Token::RParen)?;
                rows.push(vals);
                if self.eat(&Token::Comma) {
                    continue;
                }
                break;
            }
            InsertSource::Values(rows)
        } else if self.eat_ident("select") {
            InsertSource::Select(Box::new(self.parse_select()?))
        } else if self.eat_ident("with") {
            InsertSource::Select(Box::new(self.parse_with()?))
        } else {
            return Err(SchemaError::ParseError(
                "expected VALUES, SELECT, or WITH after INSERT INTO table".to_string(),
            ));
        };

        let on_conflict = if self.eat_ident("on") {
            self.expect_kw("conflict")?;
            let target = if self.eat(&Token::LParen) {
                let col = self.expect_ident()?;
                self.expect(&Token::RParen)?;
                Some(col)
            } else {
                None
            };
            self.expect_kw("do")?;
            if self.eat_ident("nothing") {
                Some(OnConflict::DoNothing)
            } else if self.eat_ident("update") {
                self.expect_kw("set")?;
                let mut assignments = Vec::new();
                loop {
                    let col = self.expect_ident()?;
                    self.expect(&Token::Eq)?;
                    let val = self.parse_scalar_arg()?;
                    assignments.push((col, val));
                    if self.eat(&Token::Comma) {
                        continue;
                    }
                    break;
                }
                Some(OnConflict::DoUpdate {
                    target,
                    assignments,
                })
            } else {
                return Err(SchemaError::ParseError(
                    "expected NOTHING or UPDATE after ON CONFLICT DO".to_string(),
                ));
            }
        } else {
            None
        };

        Ok(Stmt::Insert {
            table,
            columns,
            source,
            on_conflict,
        })
    }

    fn parse_with(&mut self) -> Result<Stmt, SchemaError> {
        let mut ctes = Vec::new();
        loop {
            let name = self.expect_ident()?;
            self.expect_kw("as")?;
            self.expect(&Token::LParen)?;
            self.expect_kw("select")?;
            let query = self.parse_select()?;
            self.expect(&Token::RParen)?;
            ctes.push((name, query));
            if self.eat(&Token::Comma) {
                continue;
            }
            break;
        }
        self.expect_kw("select")?;
        let body = self.parse_select()?;
        Ok(Stmt::With {
            ctes,
            body: Box::new(body),
        })
    }

    fn parse_function_call(&mut self, name: &str) -> Result<WindowFunc, SchemaError> {
        self.expect(&Token::LParen)?;
        if self.eat_ident("distinct") {
            return Err(SchemaError::ParseError(
                "DISTINCT is not supported in window aggregate functions".to_string(),
            ));
        }
        let func = match name {
            "row_number" => {
                self.expect(&Token::RParen)?;
                return Ok(WindowFunc::RowNumber);
            }
            "rank" => {
                self.expect(&Token::RParen)?;
                return Ok(WindowFunc::Rank);
            }
            "count" => {
                let func = if self.eat(&Token::Star) {
                    WindowFunc::CountStar
                } else {
                    WindowFunc::Count(self.expect_ident()?)
                };
                self.expect(&Token::RParen)?;
                func
            }
            "sum" | "min" | "max" | "avg" => {
                let arg = self.expect_ident()?;
                self.expect(&Token::RParen)?;
                match name {
                    "sum" => WindowFunc::Sum(arg),
                    "min" => WindowFunc::Min(arg),
                    "max" => WindowFunc::Max(arg),
                    _ => WindowFunc::Avg(arg),
                }
            }
            _ => {
                return Err(SchemaError::ParseError(format!(
                    "unsupported function '{name}'"
                )))
            }
        };
        Ok(func)
    }

    fn parse_scalar_arg(&mut self) -> Result<ScalarArg, SchemaError> {
        self.parse_or_expr()
    }

    fn parse_scalar_operand(&mut self) -> Result<ScalarArg, SchemaError> {
        self.parse_additive_expr()
    }

    fn parse_or_expr(&mut self) -> Result<ScalarArg, SchemaError> {
        let mut left = self.parse_and_expr()?;
        while self.eat_ident("or") {
            let right = self.parse_and_expr()?;
            left = ScalarArg::LogicalOr(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_and_expr(&mut self) -> Result<ScalarArg, SchemaError> {
        let mut left = self.parse_not_expr()?;
        while self.eat_ident("and") {
            let right = self.parse_not_expr()?;
            left = ScalarArg::LogicalAnd(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_not_expr(&mut self) -> Result<ScalarArg, SchemaError> {
        if self.eat_ident("not") {
            let inner = self.parse_not_expr()?;
            return Ok(ScalarArg::LogicalNot(Box::new(inner)));
        }
        self.parse_comparison_expr()
    }

    fn peek_is_cmp_op(&self) -> bool {
        matches!(
            self.peek(),
            Some(Token::Eq)
                | Some(Token::Neq)
                | Some(Token::Lt)
                | Some(Token::Le)
                | Some(Token::Gt)
                | Some(Token::Ge)
        )
    }

    fn parse_comparison_expr(&mut self) -> Result<ScalarArg, SchemaError> {
        let mut left = self.parse_additive_expr()?;
        loop {
            if self.eat_ident("is") {
                let negated = self.eat_ident("not");
                if self.eat_ident("null") {
                    left = ScalarArg::IsNull {
                        expr: Box::new(left),
                        negated,
                    };
                    continue;
                }
                if self.eat_ident("true") {
                    left = ScalarArg::IsBool {
                        expr: Box::new(left),
                        value: true,
                        negated,
                    };
                    continue;
                }
                if self.eat_ident("false") {
                    left = ScalarArg::IsBool {
                        expr: Box::new(left),
                        value: false,
                        negated,
                    };
                    continue;
                }
                return Err(SchemaError::ParseError(
                    "expected NULL, TRUE, or FALSE after IS".to_string(),
                ));
            }
            if let Some((case_insensitive, negated)) = self.try_parse_like() {
                let pattern = self.parse_additive_expr()?;
                left = ScalarArg::Like {
                    expr: Box::new(left),
                    pattern: Box::new(pattern),
                    case_insensitive,
                    negated,
                };
                continue;
            }
            let negated_between_or_in = if matches!(self.peek(), Some(Token::Ident(s)) if s == "not") {
                let saved = self.pos;
                self.pos += 1;
                if self.eat_ident("between") {
                    let low = self.parse_additive_expr()?;
                    self.expect_kw("and")?;
                    let high = self.parse_additive_expr()?;
                    left = ScalarArg::Between {
                        expr: Box::new(left),
                        low: Box::new(low),
                        high: Box::new(high),
                        negated: true,
                    };
                    true
                } else if self.eat_ident("in") {
                    let values = self.parse_scalar_in_list()?;
                    left = ScalarArg::InList {
                        expr: Box::new(left),
                        values,
                        negated: true,
                    };
                    true
                } else {
                    self.pos = saved;
                    false
                }
            } else {
                false
            };
            if negated_between_or_in {
                continue;
            }
            if self.eat_ident("between") {
                let low = self.parse_additive_expr()?;
                self.expect_kw("and")?;
                let high = self.parse_additive_expr()?;
                left = ScalarArg::Between {
                    expr: Box::new(left),
                    low: Box::new(low),
                    high: Box::new(high),
                    negated: false,
                };
                continue;
            }
            if self.eat_ident("in") {
                let values = self.parse_scalar_in_list()?;
                left = ScalarArg::InList {
                    expr: Box::new(left),
                    values,
                    negated: false,
                };
                continue;
            }
            if self.peek_is_cmp_op() {
                let op = self.parse_cmp_op()?;
                let right = self.parse_additive_expr()?;
                left = ScalarArg::Compare {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                };
                continue;
            }
            if self.eat(&Token::Contains) {
                let right = self.parse_additive_expr()?;
                left = ScalarArg::Scalar {
                    func: ScalarFunc::JsonbContains,
                    args: vec![left, right],
                };
                continue;
            }
            if self.eat(&Token::Question) {
                let right = self.parse_additive_expr()?;
                left = ScalarArg::Scalar {
                    func: ScalarFunc::JsonbExists,
                    args: vec![left, right],
                };
                continue;
            }
            break;
        }
        Ok(left)
    }

    fn parse_scalar_in_list(&mut self) -> Result<Vec<ScalarArg>, SchemaError> {
        self.expect(&Token::LParen)?;
        if matches!(self.peek(), Some(Token::Ident(s)) if s == "select") {
            return Err(SchemaError::ParseError(
                "subqueries are not supported inside scalar expressions".to_string(),
            ));
        }
        let mut values = Vec::new();
        if self.peek() != Some(&Token::RParen) {
            loop {
                values.push(self.parse_additive_expr()?);
                if self.eat(&Token::Comma) {
                    continue;
                }
                break;
            }
        }
        self.expect(&Token::RParen)?;
        Ok(values)
    }

    fn parse_additive_expr(&mut self) -> Result<ScalarArg, SchemaError> {
        let mut left = self.parse_multiplicative_expr()?;
        loop {
            let op = if self.eat(&Token::Plus) {
                ArithOp::Add
            } else if self.eat(&Token::Minus) {
                ArithOp::Sub
            } else {
                break;
            };
            let right = self.parse_multiplicative_expr()?;
            left = ScalarArg::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_multiplicative_expr(&mut self) -> Result<ScalarArg, SchemaError> {
        let mut left = self.parse_unary_expr()?;
        loop {
            let op = if self.eat(&Token::Star) {
                ArithOp::Mul
            } else if self.eat(&Token::Slash) {
                ArithOp::Div
            } else {
                break;
            };
            let right = self.parse_unary_expr()?;
            left = ScalarArg::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_unary_expr(&mut self) -> Result<ScalarArg, SchemaError> {
        if self.eat(&Token::Minus) {
            let inner = self.parse_unary_expr()?;
            return match inner {
                ScalarArg::Literal(Value::Int(v)) => v.checked_neg().map(|v| ScalarArg::Literal(Value::Int(v))).ok_or_else(|| {
                    SchemaError::ParseError("integer literal overflow".to_string())
                }),
                ScalarArg::Literal(Value::Float(v)) => Ok(ScalarArg::Literal(Value::Float(-v))),
                other => Ok(ScalarArg::Neg(Box::new(other))),
            };
        }
        if self.eat(&Token::Plus) {
            return self.parse_unary_expr();
        }
        self.parse_postfix_expr()
    }

    fn parse_postfix_expr(&mut self) -> Result<ScalarArg, SchemaError> {
        let mut expr = self.parse_primary_expr()?;
        loop {
            if self.eat(&Token::ColonColon) {
                let target = self.parse_type_name()?;
                expr = ScalarArg::Cast {
                    expr: Box::new(expr),
                    target,
                };
                continue;
            }
            if self.eat_ident("collate") {
                let name = self.expect_ident()?;
                let collation = TextCollation::parse(&name)?;
                expr = ScalarArg::Collate {
                    expr: Box::new(expr),
                    collation,
                };
                continue;
            }
            if self.eat(&Token::Arrow) {
                let right = self.parse_primary_expr()?;
                expr = ScalarArg::Scalar {
                    func: ScalarFunc::JsonbGet,
                    args: vec![expr, right],
                };
                continue;
            }
            if self.eat(&Token::ArrowText) {
                let right = self.parse_primary_expr()?;
                expr = ScalarArg::Scalar {
                    func: ScalarFunc::JsonbGetText,
                    args: vec![expr, right],
                };
                continue;
            }
            if self.eat(&Token::HashArrow) {
                let right = self.parse_primary_expr()?;
                expr = ScalarArg::Scalar {
                    func: ScalarFunc::JsonbPath,
                    args: vec![expr, right],
                };
                continue;
            }
            if self.eat(&Token::HashArrowText) {
                let right = self.parse_primary_expr()?;
                expr = ScalarArg::Scalar {
                    func: ScalarFunc::JsonbPathText,
                    args: vec![expr, right],
                };
                continue;
            }
            break;
        }
        Ok(expr)
    }

    fn parse_case_expr(&mut self) -> Result<ScalarArg, SchemaError> {
        let operand = if matches!(self.peek(), Some(Token::Ident(s)) if s == "when") {
            None
        } else {
            Some(Box::new(self.parse_scalar_arg()?))
        };
        if !self.eat_ident("when") {
            return Err(SchemaError::ParseError(format!(
                "expected WHEN in CASE expression, got {:?}",
                self.peek()
            )));
        }
        let mut whens = Vec::new();
        loop {
            let condition = self.parse_scalar_arg()?;
            self.expect_kw("then")?;
            let result = self.parse_scalar_arg()?;
            whens.push((condition, result));
            if self.eat_ident("when") {
                continue;
            }
            break;
        }
        let else_expr = if self.eat_ident("else") {
            Some(Box::new(self.parse_scalar_arg()?))
        } else {
            None
        };
        self.expect_kw("end")?;
        Ok(ScalarArg::Case {
            operand,
            whens,
            else_expr,
        })
    }

    fn parse_primary_expr(&mut self) -> Result<ScalarArg, SchemaError> {
        if let Some(Token::Minus) = self.peek() {
            return self.parse_unary_expr();
        }
        if self.peek() == Some(&Token::LParen)
            && matches!(self.tokens.get(self.pos + 1), Some(Token::Ident(word)) if word == "select")
        {
            let stmt = self.parse_subquery()?;
            return Ok(ScalarArg::Subquery(stmt));
        }
        if self.eat(&Token::LParen) {
            let expr = self.parse_scalar_arg()?;
            self.expect(&Token::RParen)?;
            return Ok(expr);
        }
        match self.peek().cloned() {
            Some(Token::Param(n)) => {
                self.pos += 1;
                Ok(ScalarArg::Param(n))
            }
            Some(Token::Str(_)) | Some(Token::Int(_)) | Some(Token::Float(_)) => {
                Ok(ScalarArg::Literal(self.parse_value()?))
            }
            Some(Token::Ident(s)) if matches!(s.as_str(), "null" | "true" | "false") => {
                Ok(ScalarArg::Literal(self.parse_value()?))
            }
            Some(Token::Ident(s))
                if matches!(
                    s.as_str(),
                    "date" | "timestamp" | "timestamptz" | "uuid" | "inet" | "cidr" | "blob"
                )
                    && matches!(self.tokens.get(self.pos + 1), Some(Token::Str(_))) =>
            {
                Ok(ScalarArg::Literal(self.parse_value()?))
            }
            Some(Token::Ident(s)) if s == "case" => {
                self.pos += 1;
                self.parse_case_expr()
            }
            Some(Token::Ident(s))
                if s == "array"
                    && matches!(self.tokens.get(self.pos + 1), Some(Token::LBracket)) =>
            {
                self.pos += 2;
                let mut args = Vec::new();
                if self.peek() != Some(&Token::RBracket) {
                    loop {
                        args.push(self.parse_scalar_arg()?);
                        if self.eat(&Token::Comma) {
                            continue;
                        }
                        break;
                    }
                }
                self.expect(&Token::RBracket)?;
                Ok(ScalarArg::Scalar {
                    func: ScalarFunc::MakeArray,
                    args,
                })
            }
            Some(Token::Ident(name)) => {
                self.pos += 1;
                if name == "cast" && self.peek() == Some(&Token::LParen) {
                    self.pos += 1;
                    let expr = self.parse_scalar_arg()?;
                    self.expect_kw("as")?;
                    let target = self.parse_type_name()?;
                    self.expect(&Token::RParen)?;
                    return Ok(ScalarArg::Cast {
                        expr: Box::new(expr),
                        target,
                    });
                }
                if matches!(self.peek(), Some(Token::LParen)) {
                    let kind = match name.as_str() {
                        "count" => Some(AggKind::Count),
                        "sum" => Some(AggKind::Sum),
                        "min" => Some(AggKind::Min),
                        "max" => Some(AggKind::Max),
                        "avg" => Some(AggKind::Avg),
                        _ => None,
                    };
                    if let Some(mut kind) = kind {
                        self.expect(&Token::LParen)?;
                        if kind == AggKind::Count && self.eat(&Token::Star) {
                            self.expect(&Token::RParen)?;
                            return Ok(ScalarArg::Aggregate {
                                func: AggKind::CountStar,
                                args: Vec::new(),
                            });
                        }
                        let distinct = if self.eat_ident("distinct") {
                            if kind != AggKind::Count {
                                return Err(SchemaError::ParseError(
                                    "DISTINCT is only supported in COUNT(...)".to_string(),
                                ));
                            }
                            if matches!(self.peek(), Some(Token::Star)) {
                                return Err(SchemaError::ParseError(
                                    "COUNT(DISTINCT *) is not supported".to_string(),
                                ));
                            }
                            kind = AggKind::CountDistinct;
                            true
                        } else {
                            false
                        };
                        let mut args = vec![self.parse_scalar_arg()?];
                        if distinct {
                            while self.eat(&Token::Comma) {
                                args.push(self.parse_scalar_arg()?);
                            }
                        }
                        self.expect(&Token::RParen)?;
                        if args.iter().any(scalar_arg_contains_subquery) {
                            return Err(SchemaError::ParseError(
                                "scalar subqueries are not supported inside aggregate arguments"
                                    .to_string(),
                            ));
                        }
                        return Ok(ScalarArg::Aggregate { func: kind, args });
                    }
                    let (func, args) = self.parse_scalar_call(&name)?;
                    Ok(ScalarArg::Scalar { func, args })
                } else {
                    Ok(ScalarArg::Column(name))
                }
            }
            other => Err(SchemaError::ParseError(format!(
                "expected expression, got {other:?}"
            ))),
        }
    }

    fn parse_scalar_call(&mut self, name: &str) -> Result<(ScalarFunc, Vec<ScalarArg>), SchemaError> {
        let func = match name {
            "lower" => ScalarFunc::Lower,
            "upper" => ScalarFunc::Upper,
            "length" => ScalarFunc::Length,
            "abs" => ScalarFunc::Abs,
            "round" => ScalarFunc::Round,
            "coalesce" => ScalarFunc::Coalesce,
            "concat" => ScalarFunc::Concat,
            "substr" => ScalarFunc::Substr,
            "trim" => ScalarFunc::Trim,
            "ltrim" => ScalarFunc::Ltrim,
            "rtrim" => ScalarFunc::Rtrim,
            "now" => ScalarFunc::Now,
            "gen_random_uuid" => ScalarFunc::GenRandomUuid,
            other => ScalarFunc::User(other.to_string()),
        };
        self.expect(&Token::LParen)?;
        let mut args = Vec::new();
        if self.peek() != Some(&Token::RParen) {
            loop {
                args.push(self.parse_scalar_arg()?);
                if self.eat(&Token::Comma) {
                    continue;
                }
                break;
            }
        }
        self.expect(&Token::RParen)?;
        let arity_ok = match func {
            ScalarFunc::Round => args.len() == 1 || args.len() == 2,
            ScalarFunc::Coalesce | ScalarFunc::Concat => !args.is_empty(),
            ScalarFunc::Substr => args.len() == 2 || args.len() == 3,
            ScalarFunc::Trim | ScalarFunc::Ltrim | ScalarFunc::Rtrim => {
                args.len() == 1 || args.len() == 2
            }
            ScalarFunc::JsonbGet
            | ScalarFunc::JsonbGetText
            | ScalarFunc::JsonbPath
            | ScalarFunc::JsonbPathText
            | ScalarFunc::JsonbContains
            | ScalarFunc::JsonbExists => args.len() == 2,
            ScalarFunc::Now | ScalarFunc::GenRandomUuid => args.is_empty(),
            ScalarFunc::MakeArray => true,
            ScalarFunc::User(_) => true,
            _ => args.len() == 1,
        };
        if !arity_ok {
            return Err(SchemaError::ParseError(format!(
                "wrong number of arguments for {}()",
                func.name()
            )));
        }
        Ok((func, args))
    }

    fn window_call_followed_by_over(&self) -> bool {
        let mut idx = self.pos + 1;
        let mut depth = 0usize;
        while let Some(tok) = self.tokens.get(idx) {
            match tok {
                Token::LParen => depth += 1,
                Token::RParen => {
                    depth -= 1;
                    if depth == 0 {
                        return matches!(
                            self.tokens.get(idx + 1),
                            Some(Token::Ident(word)) if word == "over"
                        );
                    }
                }
                _ => {}
            }
            idx += 1;
        }
        false
    }

    fn parse_select_item(&mut self) -> Result<SelectItem, SchemaError> {
        if let Some(Token::Ident(name)) = self.peek().cloned() {
            if is_window_function_name(&name)
                && self.tokens.get(self.pos + 1) == Some(&Token::LParen)
                && (matches!(name.as_str(), "row_number" | "rank")
                    || self.window_call_followed_by_over())
            {
                self.pos += 1;
                let func = self.parse_function_call(&name)?;
                if self.eat_ident("over") {
                    self.expect(&Token::LParen)?;
                    let mut partition_by = Vec::new();
                    let mut order_by = Vec::new();
                    if self.eat_ident("partition") {
                        self.expect_kw("by")?;
                        loop {
                            partition_by.push(self.expect_ident()?);
                            if self.eat(&Token::Comma) {
                                continue;
                            }
                            break;
                        }
                    }
                    if self.eat_ident("order") {
                        self.expect_kw("by")?;
                        loop {
                            let col = self.expect_ident()?;
                            let asc = if self.eat_ident("desc") {
                                false
                            } else {
                                let _ = self.eat_ident("asc");
                                true
                            };
                            order_by.push((col, asc));
                            if self.eat(&Token::Comma) {
                                continue;
                            }
                            break;
                        }
                    }
                    self.expect(&Token::RParen)?;
                    let alias = if self.eat_ident("as") {
                        Some(self.expect_ident()?)
                    } else {
                        None
                    };
                    return Ok(SelectItem::Window {
                        expr: WindowExpr {
                            func,
                            partition_by,
                            order_by,
                        },
                        alias,
                    });
                }
                if matches!(func, WindowFunc::RowNumber | WindowFunc::Rank) {
                    return Err(SchemaError::ParseError(format!(
                        "{name}() requires an OVER clause"
                    )));
                }
                let alias = if self.eat_ident("as") {
                    Some(self.expect_ident()?)
                } else {
                    None
                };
                return Ok(SelectItem::Aggregate { func, alias });
            }
        }
        let expr = self.parse_scalar_arg()?;
        let alias = if self.eat_ident("as") {
            Some(self.expect_ident()?)
        } else {
            None
        };
        match expr {
            ScalarArg::Column(name) => Ok(SelectItem::Column { name, alias }),
            ScalarArg::Scalar { func, args } => Ok(SelectItem::Scalar { func, args, alias }),
            ScalarArg::Aggregate { func, args } => {
                if let Some(window_func) = legacy_aggregate_window_func(func, &args) {
                    Ok(SelectItem::Aggregate {
                        func: window_func,
                        alias,
                    })
                } else {
                    Ok(SelectItem::Expr {
                        expr: ScalarArg::Aggregate { func, args },
                        alias,
                    })
                }
            }
            other => Ok(SelectItem::Expr { expr: other, alias }),
        }
    }

    fn parse_system_time_point(&mut self) -> Result<SystemTimePoint, SchemaError> {
        match self.peek().cloned() {
            Some(Token::Ident(word))
                if matches!(word.as_str(), "current_timestamp" | "now") =>
            {
                self.pos += 1;
                Ok(SystemTimePoint::Timestamp(SQL_NOW_MICROS.with(|cell| cell.get())))
            }
            Some(Token::Ident(word))
                if matches!(word.as_str(), "timestamp" | "timestamptz" | "date") =>
            {
                let value = self.parse_value()?;
                match value {
                    Value::Timestamp(us) | Value::TimestampTz(us) => {
                        Ok(SystemTimePoint::Timestamp(us))
                    }
                    Value::Date(days) => Ok(SystemTimePoint::Timestamp(
                        i64::from(days) * 86_400_000_000,
                    )),
                    other => Err(SchemaError::ParseError(format!(
                        "SYSTEM_TIME requires a {word} literal, got {other:?}"
                    ))),
                }
            }
            Some(Token::Int(v)) if v >= 0 => {
                self.pos += 1;
                Ok(SystemTimePoint::Seq(v as u64))
            }
            Some(Token::Int(v)) => Err(SchemaError::ParseError(format!(
                "system-time sequence must be non-negative, got {v}"
            ))),
            other => Err(SchemaError::ParseError(format!(
                "SYSTEM_TIME requires a non-negative integer sequence or TIMESTAMP literal, got {other:?}"
            ))),
        }
    }

    fn parse_as_of_query(&mut self) -> Result<SystemTimeQuery, SchemaError> {
        match self.parse_system_time_point()? {
            SystemTimePoint::Seq(seq) => Ok(SystemTimeQuery::Seq(seq)),
            SystemTimePoint::Timestamp(us) => Ok(SystemTimeQuery::Timestamp(us)),
        }
    }

    fn parse_system_time_mode(&mut self) -> Result<SystemTimeQuery, SchemaError> {
        if self.eat_ident("only") {
            if self.eat_ident("from") {
                let from = self.parse_system_time_point()?;
                self.expect_kw("to")?;
                let to = self.parse_system_time_point()?;
                return Ok(SystemTimeQuery::Only { from, to });
            }
        }
        if self.eat_ident("all") {
            return Ok(SystemTimeQuery::All);
        }
        if self.eat_ident("between") {
            let from = self.parse_system_time_point()?;
            self.expect_kw("and")?;
            let to = self.parse_system_time_point()?;
            return Ok(SystemTimeQuery::Between { from, to });
        }
        self.expect_kw("as")?;
        self.expect_kw("of")?;
        self.parse_as_of_query()
    }

    fn eat_system_time_keyword(&mut self) -> bool {
        if self.eat_ident("system_time") {
            return true;
        }
        if matches!(self.peek(), Some(Token::Ident(s)) if s == "system")
            && matches!(
                self.tokens.get(self.pos + 1),
                Some(Token::Ident(t)) if t == "time"
            )
        {
            self.pos += 2;
            return true;
        }
        false
    }

    fn peek_valid_time_keyword(&self) -> bool {
        match self.peek() {
            Some(Token::Ident(s)) if s == "valid_time" => true,
            Some(Token::Ident(s)) if s == "valid" => matches!(
                self.tokens.get(self.pos + 1),
                Some(Token::Ident(t)) if t == "time"
            ),
            _ => false,
        }
    }

    fn eat_valid_time_keyword(&mut self) -> bool {
        if self.eat_ident("valid_time") {
            return true;
        }
        if matches!(self.peek(), Some(Token::Ident(s)) if s == "valid")
            && matches!(
                self.tokens.get(self.pos + 1),
                Some(Token::Ident(t)) if t == "time"
            )
        {
            self.pos += 2;
            return true;
        }
        false
    }

    fn parse_valid_time_value(&mut self) -> Result<Value, SchemaError> {
        if let Some(Token::Ident(word)) = self.peek() {
            if matches!(word.as_str(), "current_timestamp" | "now") {
                self.pos += 1;
                return Ok(Value::Timestamp(SQL_NOW_MICROS.with(|cell| cell.get())));
            }
        }
        let value = self.parse_value()?;
        if value.is_null() {
            return Err(SchemaError::ParseError(
                "VALID_TIME AS OF requires a non-NULL DATE or TIMESTAMP".to_string(),
            ));
        }
        Ok(value)
    }

    fn parse_valid_time_mode(&mut self) -> Result<ValidTimeQuery, SchemaError> {
        if self.eat_ident("all") {
            Ok(ValidTimeQuery::All)
        } else if self.eat_ident("current") {
            Ok(ValidTimeQuery::Current)
        } else if self.eat_ident("only") {
            self.expect_kw("from")?;
            let from = self.parse_valid_time_value()?;
            self.expect_kw("to")?;
            let to = self.parse_valid_time_value()?;
            Ok(ValidTimeQuery::Only { from, to })
        } else {
            self.expect_kw("as")?;
            self.expect_kw("of")?;
            Ok(ValidTimeQuery::AsOf(self.parse_valid_time_value()?))
        }
    }

    fn parse_table_ref(
        &mut self,
    ) -> Result<(String, Option<String>, Option<SystemTimeQuery>, Option<ValidTimeQuery>), SchemaError> {
        let table = self.expect_ident()?;
        let mut alias = None;
        let mut as_of = None;
        let mut valid_time = None;
        loop {
            if self.eat_ident("as") {
                if self.eat_ident("of") {
                    if self.peek_valid_time_keyword() {
                        let _ = self.eat_valid_time_keyword();
                        if valid_time.is_some() {
                            return Err(SchemaError::ParseError(
                                "duplicate valid-time query clause".to_string(),
                            ));
                        }
                        valid_time =
                            Some(ValidTimeQuery::AsOf(self.parse_valid_time_value()?));
                    } else {
                        if as_of.is_some() {
                            return Err(SchemaError::ParseError(
                                "duplicate AS OF clause".to_string(),
                            ));
                        }
                        as_of = Some(self.parse_as_of_query()?);
                    }
                } else {
                    if alias.is_some() {
                        return Err(SchemaError::ParseError(
                            "duplicate table alias".to_string(),
                        ));
                    }
                    alias = Some(self.expect_ident()?);
                }
                continue;
            }
            if self.eat_ident("for") {
                if self.eat_ident("all") && self.eat_system_time_keyword() {
                    if as_of.is_some() {
                        return Err(SchemaError::ParseError(
                            "duplicate SYSTEM TIME query clause".to_string(),
                        ));
                    }
                    as_of = Some(SystemTimeQuery::All);
                    continue;
                }
                if self.eat_system_time_keyword() {
                    if as_of.is_some() {
                        return Err(SchemaError::ParseError(
                            "duplicate SYSTEM TIME query clause".to_string(),
                        ));
                    }
                    as_of = Some(self.parse_system_time_mode()?);
                    continue;
                }
                if !self.eat_valid_time_keyword() {
                    return Err(SchemaError::ParseError(format!(
                        "expected VALID TIME or SYSTEM_TIME after FOR, got {:?}",
                        self.peek()
                    )));
                }
                if valid_time.is_some() {
                    return Err(SchemaError::ParseError(
                        "duplicate valid-time query clause".to_string(),
                    ));
                }
                valid_time = Some(self.parse_valid_time_mode()?);
                continue;
            }
            if alias.is_none() {
                let can_alias = if let Some(Token::Ident(next)) = self.peek() {
                    !matches!(
                        next.as_str(),
                        "where"
                            | "join"
                            | "inner"
                            | "left"
                            | "right"
                            | "full"
                            | "cross"
                            | "on"
                            | "order"
                            | "limit"
                            | "group"
                            | "having"
                            | "offset"
                            | "union"
                            | "intersect"
                            | "except"
                            | "for"
                            | "valid_time"
                            | "system_time"
                            | "system"
                    )
                } else {
                    false
                };
                if can_alias {
                    alias = Some(self.expect_ident()?);
                    continue;
                }
            }
            break;
        }
        Ok((table, alias, as_of, valid_time))
    }

    fn parse_select_core(&mut self) -> Result<Stmt, SchemaError> {
        // Handle common driver/client handshake queries without a FROM clause.
        if let Some(Token::Int(v)) = self.peek().cloned() {
            if self.tokens.get(self.pos + 1).is_none_or(|t| *t == Token::Semicolon) {
                self.pos += 1;
                return Ok(Stmt::SelectLiteral {
                    name: "?column?".to_string(),
                    col_type: ColumnType::Int,
                    val: Value::Int(v),
                });
            }
        }
        if let Some(Token::Ident(fn_name)) = self.peek().cloned() {
            if matches!(
                fn_name.as_str(),
                "version" | "current_database" | "current_schema"
            ) && self.tokens.get(self.pos + 1) == Some(&Token::LParen)
            {
                self.pos += 2;
                self.expect(&Token::RParen)?;
                let val = match fn_name.as_str() {
                    "version" => "AxionDB 0.1.0 (PostgreSQL 16 compatible wire)".to_string(),
                    "current_database" => "axiondb".to_string(),
                    _ => "public".to_string(),
                };
                return Ok(Stmt::SelectLiteral {
                    name: fn_name,
                    col_type: ColumnType::Text,
                    val: Value::Text(val),
                });
            }
        }

        let distinct = self.eat_ident("distinct");
        let projection = if self.eat(&Token::Star) {
            Projection::All
        } else {
            let mut items = Vec::new();
            let mut need_items = false;
            loop {
                let item = self.parse_select_item()?;
                match &item {
                    SelectItem::Column { alias, .. } if alias.is_some() => need_items = true,
                    SelectItem::Aggregate { .. }
                    | SelectItem::Scalar { .. }
                    | SelectItem::Expr { .. }
                    | SelectItem::Window { .. } => need_items = true,
                    _ => {}
                }
                items.push(item);
                if self.eat(&Token::Comma) {
                    continue;
                }
                break;
            }
            if need_items {
                Projection::Items(items)
            } else {
                let mut cols = Vec::with_capacity(items.len());
                for item in items {
                    match item {
                        SelectItem::Column { name, alias: None } => cols.push(name),
                        other => return Err(SchemaError::ParseError(format!(
                            "unexpected projection item: {other:?}"
                        ))),
                    }
                }
                Projection::Columns(cols)
            }
        };

        self.expect_kw("from")?;
        let (table, alias, as_of, valid_time) = self.parse_table_ref()?;
        let mut joins = Vec::new();
        loop {
            let join_type = if self.eat_ident("join") {
                Some(JoinType::Inner)
            } else if self.eat_ident("inner") {
                self.expect_kw("join")?;
                Some(JoinType::Inner)
            } else if self.eat_ident("left") {
                let _ = self.eat_ident("outer");
                self.expect_kw("join")?;
                Some(JoinType::Left)
            } else {
                None
            };
            let Some(join_type) = join_type else {
                break;
            };
            let (join_table, join_alias, join_as_of, join_valid_time) = self.parse_table_ref()?;
            self.expect_kw("on")?;
            let mut on = Vec::new();
            loop {
                let lhs = self.expect_ident()?;
                if !self.eat(&Token::Eq) {
                    return Err(SchemaError::ParseError(format!(
                        "expected '=' in JOIN ON condition, got {:?}",
                        self.peek()
                    )));
                }
                let rhs = self.expect_ident()?;
                on.push((lhs, rhs));
                if self.eat_ident("and") {
                    continue;
                }
                break;
            }
            joins.push(JoinClause {
                table: join_table,
                alias: join_alias,
                as_of: join_as_of,
                valid_time: join_valid_time,
                join_type,
                on,
            });
        }
        let predicates = if self.eat_ident("where") {
            self.parse_predicates()?
        } else {
            Vec::new()
        };

        let mut group_by = Vec::new();
        if self.eat_ident("group") {
            self.expect_kw("by")?;
            loop {
                group_by.push(self.parse_key_expr("GROUP BY")?);
                if self.eat(&Token::Comma) {
                    continue;
                }
                break;
            }
        }

        let having = if self.eat_ident("having") {
            self.parse_having_predicates()?
        } else {
            Vec::new()
        };

        Ok(Stmt::Select {
            projection,
            table,
            alias,
            as_of,
            valid_time,
            joins,
            predicates,
            group_by,
            having,
            distinct,
            order_by: Vec::new(),
            limit: None,
            offset: None,
        })
    }

    fn parse_select(&mut self) -> Result<Stmt, SchemaError> {
        let stmt = self.parse_set_union_expr()?;
        let order_by = self.parse_order_by_clause()?;
        let (limit, offset) = self.parse_limit_offset_clause()?;
        Ok(match stmt {
            Stmt::Select {
                projection,
                table,
                alias,
                as_of,
                valid_time,
                joins,
                predicates,
                group_by,
                having,
                distinct,
                ..
            } => Stmt::Select {
                projection,
                table,
                alias,
                as_of,
                valid_time,
                joins,
                predicates,
                group_by,
                having,
                distinct,
                order_by,
                limit,
                offset,
            },
            Stmt::SetOp {
                op, all, left, right, ..
            } => Stmt::SetOp {
                op,
                all,
                left,
                right,
                order_by,
                limit,
                offset,
            },
            other => other,
        })
    }

    fn parse_set_union_expr(&mut self) -> Result<Stmt, SchemaError> {
        let mut left = self.parse_set_intersect_expr()?;
        loop {
            let (op, all) = if self.eat_ident("union") {
                let all = if self.eat_ident("all") {
                    true
                } else {
                    let _ = self.eat_ident("distinct");
                    false
                };
                (SetOpKind::Union, all)
            } else if self.eat_ident("except") {
                let all = if self.eat_ident("all") {
                    true
                } else {
                    let _ = self.eat_ident("distinct");
                    false
                };
                (SetOpKind::Except, all)
            } else {
                break;
            };
            self.expect_kw("select")?;
            let right = self.parse_set_intersect_expr()?;
            left = Stmt::SetOp {
                op,
                all,
                left: Box::new(left),
                right: Box::new(right),
                order_by: Vec::new(),
                limit: None,
                offset: None,
            };
        }
        Ok(left)
    }

    fn parse_set_intersect_expr(&mut self) -> Result<Stmt, SchemaError> {
        let mut left = self.parse_select_core()?;
        while self.eat_ident("intersect") {
            let all = if self.eat_ident("all") {
                true
            } else {
                let _ = self.eat_ident("distinct");
                false
            };
            self.expect_kw("select")?;
            let right = self.parse_select_core()?;
            left = Stmt::SetOp {
                op: SetOpKind::Intersect,
                all,
                left: Box::new(left),
                right: Box::new(right),
                order_by: Vec::new(),
                limit: None,
                offset: None,
            };
        }
        Ok(left)
    }

    fn parse_key_expr(&mut self, clause: &str) -> Result<KeyExpr, SchemaError> {
        match self.peek().cloned() {
            Some(Token::Int(n)) if n >= 1 && !self.key_is_arithmetic_literal_start() => {
                self.pos += 1;
                Ok(KeyExpr::Ordinal(n as usize))
            }
            Some(Token::Int(n)) if n < 1 && !self.key_is_arithmetic_literal_start() => {
                Err(SchemaError::ParseError(format!(
                    "{clause} position must be >= 1, got {n}"
                )))
            }
            _ => {
                let expr = self.parse_scalar_arg()?;
                match expr {
                    ScalarArg::Column(name) => Ok(KeyExpr::Column(name)),
                    ScalarArg::Scalar { func, args } => Ok(KeyExpr::Scalar { func, args }),
                    other => Ok(KeyExpr::Expr(other)),
                }
            }
        }
    }

    fn key_is_arithmetic_literal_start(&self) -> bool {
        matches!(
            self.tokens.get(self.pos + 1),
            Some(Token::Plus)
                | Some(Token::Minus)
                | Some(Token::Star)
                | Some(Token::Slash)
                | Some(Token::ColonColon)
        )
    }

    fn parse_order_by_clause(&mut self) -> Result<Vec<(KeyExpr, bool)>, SchemaError> {
        let mut order_by = Vec::new();
        if self.eat_ident("order") {
            self.expect_kw("by")?;
            loop {
                let key = self.parse_key_expr("ORDER BY")?;
                let asc = if self.eat_ident("desc") {
                    false
                } else {
                    let _ = self.eat_ident("asc");
                    true
                };
                order_by.push((key, asc));
                if self.eat(&Token::Comma) {
                    continue;
                }
                break;
            }
        }
        Ok(order_by)
    }

    fn parse_limit_offset_clause(&mut self) -> Result<(Option<usize>, Option<usize>), SchemaError> {
        let mut limit = None;
        let mut offset = None;
        let mut seen_limit = false;
        loop {
            if self.eat_ident("limit") {
                if seen_limit {
                    return Err(SchemaError::ParseError(
                        "duplicate LIMIT clause".to_string(),
                    ));
                }
                seen_limit = true;
                limit = match self.next() {
                    Some(Token::Int(n)) if *n >= 0 => Some(*n as usize),
                    Some(Token::Ident(word)) if word == "all" => None,
                    other => {
                        return Err(SchemaError::ParseError(format!(
                            "expected non-negative LIMIT integer or ALL, got {other:?}"
                        )))
                    }
                };
            } else if self.eat_ident("offset") {
                if offset.is_some() {
                    return Err(SchemaError::ParseError(
                        "duplicate OFFSET clause".to_string(),
                    ));
                }
                offset = match self.next() {
                    Some(Token::Int(n)) if *n >= 0 => Some(*n as usize),
                    other => {
                        return Err(SchemaError::ParseError(format!(
                            "expected non-negative OFFSET integer, got {other:?}"
                        )))
                    }
                };
            } else {
                break;
            }
        }
        Ok((limit, offset))
    }

    fn parse_valid_time_portion(&mut self) -> Result<Option<ValidTimePortion>, SchemaError> {
        if !self.eat_ident("for") {
            return Ok(None);
        }
        let portion = self.eat_ident("portion");
        if portion {
            self.expect_kw("of")?;
        }
        if !self.eat_valid_time_keyword() {
            return Err(SchemaError::ParseError(format!(
                "expected VALID TIME after FOR{}, got {:?}",
                if portion { " PORTION OF" } else { "" },
                self.peek()
            )));
        }
        self.expect_kw("from")?;
        let from = self.parse_valid_time_value()?;
        self.expect_kw("to")?;
        let to = self.parse_valid_time_value()?;
        Ok(Some(ValidTimePortion { from, to }))
    }

    fn parse_update(&mut self) -> Result<Stmt, SchemaError> {
        let table = self.expect_ident()?;
        let portion = self.parse_valid_time_portion()?;
        self.expect_kw("set")?;
        let mut assignments = Vec::new();
        loop {
            let col = self.expect_ident()?;
            self.expect(&Token::Eq)?;
            let val = self.parse_scalar_arg()?;
            assignments.push((col, val));
            if self.eat(&Token::Comma) {
                continue;
            }
            break;
        }
        let predicates = if self.eat_ident("where") {
            self.parse_predicates()?
        } else {
            Vec::new()
        };
        Ok(Stmt::Update {
            table,
            assignments,
            predicates,
            portion,
        })
    }

    fn parse_delete(&mut self) -> Result<Stmt, SchemaError> {
        self.expect_kw("from")?;
        let table = self.expect_ident()?;
        let portion = self.parse_valid_time_portion()?;
        let predicates = if self.eat_ident("where") {
            self.parse_predicates()?
        } else {
            Vec::new()
        };
        Ok(Stmt::Delete {
            table,
            predicates,
            portion,
        })
    }

    fn parse_erase(&mut self) -> Result<Stmt, SchemaError> {
        self.expect_kw("from")?;
        let table = self.expect_ident()?;
        let predicates = if self.eat_ident("where") {
            self.parse_predicates()?
        } else {
            Vec::new()
        };
        Ok(Stmt::Erase { table, predicates })
    }

    fn parse_alter(&mut self) -> Result<Stmt, SchemaError> {
        self.expect_kw("table")?;
        let table = self.expect_ident()?;
        if self.eat_ident("rename") {
            let _ = self.eat_ident("column");
            let old_name = self.expect_ident()?;
            self.expect_kw("to")?;
            let new_name = self.expect_ident()?;
            return Ok(Stmt::AlterTableRenameColumn {
                table,
                old_name,
                new_name,
            });
        }
        if self.eat_ident("drop") {
            let _ = self.eat_ident("column");
            let column = self.expect_ident()?;
            return Ok(Stmt::AlterTableDropColumn { table, column });
        }
        if self.eat_ident("attach") {
            self.expect_kw("partition")?;
            let child = self.expect_ident()?;
            self.expect_kw("for")?;
            self.expect_kw("values")?;
            let bound = self.parse_partition_bound_values()?;
            return Ok(Stmt::AttachPartition { table, child, bound });
        }
        if self.eat_ident("detach") {
            self.expect_kw("partition")?;
            let child = self.expect_ident()?;
            return Ok(Stmt::DetachPartition { table, child });
        }
        self.expect_kw("add")?;
        if self.eat_ident("constraint") {
            let name = self.expect_ident()?;
            if self.eat_ident("check") {
                let check = self.parse_check_clause_named(&table, 0, Some(name))?;
                return Ok(Stmt::AlterTableAddCheck { table, check });
            }
            if self.eat_ident("foreign") {
                self.expect_kw("key")?;
                let fk = self.parse_fk_column_named(&table, 0, Some(name))?;
                return Ok(Stmt::AlterTableAddForeignKey { table, fk });
            }
            return Err(SchemaError::ParseError(
                "expected CHECK or FOREIGN KEY after ADD CONSTRAINT".to_string(),
            ));
        }
        if self.eat_ident("check") {
            let check = self.parse_check_clause_named(&table, 0, Some(String::new()))?;
            return Ok(Stmt::AlterTableAddCheck { table, check });
        }
        if self.eat_ident("foreign") {
            self.expect_kw("key")?;
            let fk = self.parse_fk_column_named(&table, 0, Some(String::new()))?;
            return Ok(Stmt::AlterTableAddForeignKey { table, fk });
        }
        let _ = self.eat_ident("column");
        let column = self.parse_column_def()?;
        Ok(Stmt::AlterTableAddColumn { table, column })
    }

    fn parse_truncate(&mut self) -> Result<Stmt, SchemaError> {
        let _ = self.eat_ident("table");
        let table = self.expect_ident()?;
        Ok(Stmt::TruncateTable { table })
    }

    fn parse_drop(&mut self) -> Result<Stmt, SchemaError> {
        let is_virtual_table = if self.eat_ident("virtual") {
            self.expect_kw("table")?;
            true
        } else {
            false
        };
        let is_materialized_view = !is_virtual_table && if self.eat_ident("materialized") {
            self.expect_kw("view")?;
            true
        } else {
            false
        };
        let is_trigger = !is_virtual_table && !is_materialized_view && self.eat_ident("trigger");
        let is_view = !is_virtual_table && !is_materialized_view && !is_trigger && self.eat_ident("view");
        let is_function = !is_virtual_table && !is_materialized_view && !is_trigger && !is_view && self.eat_ident("function");
        let is_procedure = !is_virtual_table
            && !is_materialized_view
            && !is_trigger
            && !is_view
            && !is_function
            && self.eat_ident("procedure");
        let is_table = !is_virtual_table
            && !is_materialized_view
            && !is_trigger
            && !is_view
            && !is_function
            && !is_procedure
            && self.eat_ident("table");
        let is_index = !is_virtual_table
            && !is_materialized_view
            && !is_trigger
            && !is_view
            && !is_function
            && !is_procedure
            && !is_table
            && self.eat_ident("index");
        let is_changefeed = !is_virtual_table
            && !is_materialized_view
            && !is_trigger
            && !is_view
            && !is_function
            && !is_procedure
            && !is_table
            && !is_index
            && self.eat_ident("changefeed");
        if !is_virtual_table
            && !is_materialized_view
            && !is_trigger
            && !is_view
            && !is_function
            && !is_procedure
            && !is_table
            && !is_index
            && !is_changefeed
        {
            return Err(SchemaError::ParseError(
                "expected TABLE, VIRTUAL TABLE, VIEW, MATERIALIZED VIEW, TRIGGER, FUNCTION, INDEX, or CHANGEFEED after DROP"
                    .to_string(),
            ));
        }
        let if_exists = if self.eat_ident("if") {
            self.expect_kw("exists")?;
            true
        } else {
            false
        };
        let name = self.expect_ident()?;
        if is_virtual_table {
            return Ok(Stmt::DropVirtualTable { name, if_exists });
        }
        if is_materialized_view {
            return Ok(Stmt::DropMaterializedView { name, if_exists });
        }
        if is_changefeed {
            return Ok(Stmt::DropChangefeed { name, if_exists });
        }
        if is_trigger {
            Ok(Stmt::DropTrigger { name, if_exists })
        } else if is_view {
            Ok(Stmt::DropView { name, if_exists })
        } else if is_function {
            Ok(Stmt::DropFunction { name, if_exists })
        } else if is_procedure {
            Ok(Stmt::DropProcedure { name, if_exists })
        } else if is_table {
            Ok(Stmt::DropTable { name, if_exists })
        } else {
            let table = if self.eat_ident("on") {
                Some(self.expect_ident()?)
            } else {
                None
            };
            Ok(Stmt::DropIndex {
                name,
                table,
                if_exists,
            })
        }
    }

    fn parse_subquery(&mut self) -> Result<Box<Stmt>, SchemaError> {
        self.expect(&Token::LParen)?;
        self.expect_kw("select")?;
        let stmt = self.parse_select()?;
        self.expect(&Token::RParen)?;
        Ok(Box::new(stmt))
    }

    fn try_parse_like(&mut self) -> Option<(bool, bool)> {
        if self.eat_ident("like") {
            return Some((false, false));
        }
        if self.eat_ident("ilike") {
            return Some((true, false));
        }
        if matches!(self.peek(), Some(Token::Ident(s)) if s == "not") {
            let save = self.pos;
            self.pos += 1;
            if self.eat_ident("like") {
                return Some((false, true));
            }
            if self.eat_ident("ilike") {
                return Some((true, true));
            }
            self.pos = save;
        }
        None
    }

    fn parse_cmp_op(&mut self) -> Result<CmpOp, SchemaError> {
        match self.next() {
            Some(Token::Eq) => Ok(CmpOp::Eq),
            Some(Token::Neq) => Ok(CmpOp::Neq),
            Some(Token::Lt) => Ok(CmpOp::Lt),
            Some(Token::Le) => Ok(CmpOp::Le),
            Some(Token::Gt) => Ok(CmpOp::Gt),
            Some(Token::Ge) => Ok(CmpOp::Ge),
            other => Err(SchemaError::ParseError(format!(
                "expected comparison operator, got {other:?}"
            ))),
        }
    }

    fn parse_having_predicates(&mut self) -> Result<Vec<HavingPred>, SchemaError> {
        let expr = self.parse_scalar_arg()?;
        let mut terms = Vec::new();
        fn flatten_and(expr: ScalarArg, out: &mut Vec<ScalarArg>) {
            match expr {
                ScalarArg::LogicalAnd(left, right) => {
                    flatten_and(*left, out);
                    flatten_and(*right, out);
                }
                other => out.push(other),
            }
        }
        flatten_and(expr, &mut terms);
        Ok(terms.into_iter().map(having_pred_from_expr).collect())
    }

    fn parse_value_list(&mut self) -> Result<Vec<Value>, SchemaError> {
        let mut values = Vec::new();
        if self.peek() == Some(&Token::RParen) {
            return Ok(values);
        }
        loop {
            values.push(self.parse_value()?);
            if self.eat(&Token::Comma) {
                continue;
            }
            break;
        }
        Ok(values)
    }

    fn parse_in_predicate(&mut self, col: String, negated: bool) -> Result<Predicate, SchemaError> {
        if self.peek() == Some(&Token::LParen)
            && matches!(self.tokens.get(self.pos + 1), Some(Token::Ident(s)) if s == "select")
        {
            let stmt = self.parse_subquery()?;
            Ok(Predicate::InSubquery { col, negated, stmt })
        } else {
            self.expect(&Token::LParen)?;
            let values = self.parse_value_list()?;
            self.expect(&Token::RParen)?;
            if values.is_empty() {
                return Err(SchemaError::ParseError(
                    "IN list must not be empty".to_string(),
                ));
            }
            Ok(Predicate::InList {
                col,
                negated,
                values,
            })
        }
    }

    fn parse_predicates(&mut self) -> Result<Vec<Predicate>, SchemaError> {
        let expr = self.parse_or_predicate()?;
        match expr {
            Predicate::And(terms) => Ok(terms),
            other => Ok(vec![other]),
        }
    }

    fn parse_or_predicate(&mut self) -> Result<Predicate, SchemaError> {
        let mut terms = vec![self.parse_and_predicate()?];
        while self.eat_ident("or") {
            terms.push(self.parse_and_predicate()?);
        }
        if terms.len() == 1 {
            Ok(terms.pop().unwrap())
        } else {
            Ok(Predicate::Or(terms))
        }
    }

    fn parse_and_predicate(&mut self) -> Result<Predicate, SchemaError> {
        let mut terms = vec![self.parse_not_predicate()?];
        while self.eat_ident("and") {
            terms.push(self.parse_not_predicate()?);
        }
        if terms.len() == 1 {
            Ok(terms.pop().unwrap())
        } else {
            Ok(Predicate::And(terms))
        }
    }

    fn parse_not_predicate(&mut self) -> Result<Predicate, SchemaError> {
        if self.eat_ident("not") {
            if self.eat_ident("exists") {
                let stmt = self.parse_subquery()?;
                return Ok(Predicate::Exists {
                    negated: true,
                    stmt,
                });
            }
            let inner = self.parse_not_predicate()?;
            return Ok(Predicate::Not(Box::new(inner)));
        }
        if self.peek() == Some(&Token::LParen) && !self.paren_followed_by_expr_op() {
            self.expect(&Token::LParen)?;
            let inner = self.parse_or_predicate()?;
            self.expect(&Token::RParen)?;
            return Ok(inner);
        }
        self.parse_atom_predicate()
    }

    fn paren_followed_by_expr_op(&self) -> bool {
        let mut depth = 0usize;
        let mut idx = self.pos;
        while let Some(tok) = self.tokens.get(idx) {
            match tok {
                Token::LParen => depth += 1,
                Token::RParen => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        return match self.tokens.get(idx + 1) {
                            Some(
                                Token::Eq
                                | Token::Neq
                                | Token::Lt
                                | Token::Le
                                | Token::Gt
                                | Token::Ge
                                | Token::Plus
                                | Token::Minus
                                | Token::Star
                                | Token::Slash
                                | Token::ColonColon,
                            ) => true,
                            Some(Token::Ident(s)) => matches!(
                                s.as_str(),
                                "is" | "like" | "ilike" | "in" | "between" | "not"
                            ),
                            _ => false,
                        };
                    }
                }
                _ => {}
            }
            idx += 1;
        }
        false
    }

    fn parse_atom_predicate(&mut self) -> Result<Predicate, SchemaError> {
        if self.eat_ident("true") {
            return Ok(Predicate::Const(Some(true)));
        }
        if self.eat_ident("false") {
            return Ok(Predicate::Const(Some(false)));
        }
        if self.eat_ident("exists") {
            let stmt = self.parse_subquery()?;
            return Ok(Predicate::Exists {
                negated: false,
                stmt,
            });
        }
        let left = self.parse_scalar_operand()?;
        if self.eat_ident("is") {
            let negated = self.eat_ident("not");
            if self.eat_ident("null") {
                if let ScalarArg::Column(col) = &left {
                    return Ok(Predicate::IsNull {
                        col: col.clone(),
                        negated,
                    });
                }
                return Ok(Predicate::ExprBool {
                    expr: ScalarArg::IsNull {
                        expr: Box::new(left),
                        negated,
                    },
                });
            }
            if self.eat_ident("true") || self.eat_ident("false") {
                let value = matches!(self.tokens.get(self.pos - 1), Some(Token::Ident(s)) if s == "true");
                if let ScalarArg::Column(col) = &left {
                    return Ok(Predicate::IsBool {
                        col: col.clone(),
                        value,
                        negated,
                    });
                }
                return Ok(Predicate::ExprBool {
                    expr: ScalarArg::IsBool {
                        expr: Box::new(left),
                        value,
                        negated,
                    },
                });
            }
            return Err(SchemaError::ParseError(
                "expected NULL, TRUE, or FALSE after IS".to_string(),
            ));
        }
        if let Some((case_insensitive, negated)) = self.try_parse_like() {
            if let ScalarArg::Column(col) = &left {
                let pattern = match self.next() {
                    Some(Token::Str(s)) => s.clone(),
                    other => {
                        return Err(SchemaError::ParseError(format!(
                            "expected string pattern after LIKE, got {other:?}"
                        )))
                    }
                };
                return Ok(Predicate::Like {
                    col: col.clone(),
                    pattern,
                    case_insensitive,
                    negated,
                });
            }
            let pattern = self.parse_scalar_operand()?;
            return Ok(Predicate::ExprBool {
                expr: ScalarArg::Like {
                    expr: Box::new(left),
                    pattern: Box::new(pattern),
                    case_insensitive,
                    negated,
                },
            });
        }
        if self.eat_ident("between") {
            if let ScalarArg::Column(col) = &left {
                let low = self.parse_value()?;
                self.expect_kw("and")?;
                let high = self.parse_value()?;
                return Ok(Predicate::Between {
                    col: col.clone(),
                    negated: false,
                    low,
                    high,
                });
            }
            let low = self.parse_scalar_operand()?;
            self.expect_kw("and")?;
            let high = self.parse_scalar_operand()?;
            return Ok(Predicate::ExprBool {
                expr: ScalarArg::Between {
                    expr: Box::new(left),
                    low: Box::new(low),
                    high: Box::new(high),
                    negated: false,
                },
            });
        }
        if self.eat_ident("in") {
            if let ScalarArg::Column(col) = &left {
                return self.parse_in_predicate(col.clone(), false);
            }
            let values = self.parse_scalar_in_list()?;
            return Ok(Predicate::ExprBool {
                expr: ScalarArg::InList {
                    expr: Box::new(left),
                    values,
                    negated: false,
                },
            });
        }
        if self.eat_ident("not") {
            if self.eat_ident("between") {
                if let ScalarArg::Column(col) = &left {
                    let low = self.parse_value()?;
                    self.expect_kw("and")?;
                    let high = self.parse_value()?;
                    return Ok(Predicate::Between {
                        col: col.clone(),
                        negated: true,
                        low,
                        high,
                    });
                }
                let low = self.parse_scalar_operand()?;
                self.expect_kw("and")?;
                let high = self.parse_scalar_operand()?;
                return Ok(Predicate::ExprBool {
                    expr: ScalarArg::Between {
                        expr: Box::new(left),
                        low: Box::new(low),
                        high: Box::new(high),
                        negated: true,
                    },
                });
            }
            if self.eat_ident("in") {
                if let ScalarArg::Column(col) = &left {
                    return self.parse_in_predicate(col.clone(), true);
                }
                let values = self.parse_scalar_in_list()?;
                return Ok(Predicate::ExprBool {
                    expr: ScalarArg::InList {
                        expr: Box::new(left),
                        values,
                        negated: true,
                    },
                });
            }
            return Err(SchemaError::ParseError(
                "expected IN or BETWEEN after NOT".to_string(),
            ));
        }
        if self.eat(&Token::Contains) {
            let right = self.parse_scalar_operand()?;
            return Ok(Predicate::ExprBool {
                expr: ScalarArg::Scalar {
                    func: ScalarFunc::JsonbContains,
                    args: vec![left, right],
                },
            });
        }
        if self.eat(&Token::Question) {
            let right = self.parse_scalar_operand()?;
            return Ok(Predicate::ExprBool {
                expr: ScalarArg::Scalar {
                    func: ScalarFunc::JsonbExists,
                    args: vec![left, right],
                },
            });
        }
        let op = match self.peek().cloned() {
            Some(Token::Eq) => {
                self.pos += 1;
                CmpOp::Eq
            }
            Some(Token::Neq) => {
                self.pos += 1;
                CmpOp::Neq
            }
            Some(Token::Lt) => {
                self.pos += 1;
                CmpOp::Lt
            }
            Some(Token::Le) => {
                self.pos += 1;
                CmpOp::Le
            }
            Some(Token::Gt) => {
                self.pos += 1;
                CmpOp::Gt
            }
            Some(Token::Ge) => {
                self.pos += 1;
                CmpOp::Ge
            }
            other => {
                let is_boundary = match &other {
                    None | Some(Token::Semicolon) | Some(Token::RParen) => true,
                    Some(Token::Ident(s)) => matches!(
                        s.as_str(),
                        "and"
                            | "or"
                            | "order"
                            | "limit"
                            | "offset"
                            | "group"
                            | "having"
                            | "union"
                            | "intersect"
                            | "except"
                    ),
                    _ => false,
                };
                if is_boundary {
                    return Ok(Predicate::ExprBool { expr: left });
                }
                return Err(SchemaError::ParseError(format!(
                    "expected comparison operator, got {other:?}"
                )));
            }
        };
        if self.peek() == Some(&Token::LParen)
            && matches!(self.tokens.get(self.pos + 1), Some(Token::Ident(s)) if s == "select")
        {
            if let ScalarArg::Column(col) = &left {
                self.expect(&Token::LParen)?;
                self.expect_kw("select")?;
                let stmt = self.parse_select()?;
                self.expect(&Token::RParen)?;
                return Ok(Predicate::CmpSubquery {
                    col: col.clone(),
                    op,
                    stmt: Box::new(stmt),
                });
            }
            return Err(SchemaError::ParseError(
                "subquery comparison requires a column on the left-hand side".to_string(),
            ));
        }
        let right = self.parse_scalar_operand()?;
        match (left, right) {
            (ScalarArg::Column(col), ScalarArg::Literal(val)) => {
                Ok(Predicate::Cmp { col, op, val })
            }
            (ScalarArg::Column(left), ScalarArg::Column(right)) => {
                Ok(Predicate::CmpColumn { left, op, right })
            }
            (ScalarArg::Scalar { func, args }, ScalarArg::Literal(val)) => {
                Ok(Predicate::ScalarCmp {
                    func,
                    args,
                    op,
                    val,
                })
            }
            (left, right) => Ok(Predicate::ExprBool {
                expr: ScalarArg::Compare {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                },
            }),
        }
    }
}

#[derive(Clone)]
struct BoundPred {
    col_idx: usize,
    kind: BoundPredKind,
}

#[derive(Clone)]
enum BoundPredKind {
    Const(Option<bool>),
    Cmp(CmpOp, Value, TextCollation),
    CmpColumn {
        right_idx: usize,
        op: CmpOp,
        collation: TextCollation,
    },
    IsNull(bool),
    IsBool {
        value: bool,
        negated: bool,
    },
    Like {
        pattern: String,
        case_insensitive: bool,
        negated: bool,
    },
    InList {
        values: Vec<Value>,
        negated: bool,
        collation: TextCollation,
    },
    Between {
        low: Value,
        high: Value,
        negated: bool,
        collation: TextCollation,
    },
    ScalarCmp {
        func: ScalarFunc,
        args: Vec<BoundScalarArg>,
        op: CmpOp,
        val: Value,
    },
    ExprBool(BoundScalarArg),
    And(Vec<BoundPred>),
    Or(Vec<BoundPred>),
    Not(Box<BoundPred>),
}

fn bind_predicates(
    schema: &TableSchema,
    preds: &[Predicate],
    funcs: &BTreeMap<String, FunctionDef>,
) -> Result<Vec<BoundPred>, SchemaError> {
    let mut out = Vec::with_capacity(preds.len());
    for p in preds {
        match p {
            Predicate::Const(value) => out.push(BoundPred {
                col_idx: 0,
                kind: BoundPredKind::Const(*value),
            }),
            Predicate::Cmp { col, op, val } => {
                let col_idx = schema
                    .column_index(col)
                    .ok_or_else(|| SchemaError::ColumnNotFound(col.clone()))?;
                let coerced = val.coerce_for_column(schema.columns[col_idx].col_type)?;
                out.push(BoundPred {
                    col_idx,
                    kind: BoundPredKind::Cmp(
                        op.clone(),
                        coerced,
                        schema.columns[col_idx].collation,
                    ),
                });
            }
            Predicate::CmpColumn { left, op, right } => {
                let col_idx = schema
                    .column_index(left)
                    .ok_or_else(|| SchemaError::ColumnNotFound(left.clone()))?;
                let right_idx = schema
                    .column_index(right)
                    .ok_or_else(|| SchemaError::ColumnNotFound(right.clone()))?;
                out.push(BoundPred {
                    col_idx,
                    kind: BoundPredKind::CmpColumn {
                        right_idx,
                        op: op.clone(),
                        collation: schema.columns[col_idx].collation,
                    },
                });
            }
            Predicate::IsNull { col, negated } => {
                let col_idx = schema
                    .column_index(col)
                    .ok_or_else(|| SchemaError::ColumnNotFound(col.clone()))?;
                out.push(BoundPred {
                    col_idx,
                    kind: BoundPredKind::IsNull(*negated),
                });
            }
            Predicate::IsBool {
                col,
                value,
                negated,
            } => {
                let col_idx = schema
                    .column_index(col)
                    .ok_or_else(|| SchemaError::ColumnNotFound(col.clone()))?;
                if schema.columns[col_idx].col_type != ColumnType::Bool {
                    return Err(SchemaError::TypeMismatch {
                        expected: ColumnType::Bool,
                        got: format!("{:?}", schema.columns[col_idx].col_type),
                    });
                }
                out.push(BoundPred {
                    col_idx,
                    kind: BoundPredKind::IsBool {
                        value: *value,
                        negated: *negated,
                    },
                });
            }
            Predicate::Like {
                col,
                pattern,
                case_insensitive,
                negated,
            } => {
                let col_idx = schema
                    .column_index(col)
                    .ok_or_else(|| SchemaError::ColumnNotFound(col.clone()))?;
                if schema.columns[col_idx].col_type != ColumnType::Text {
                    return Err(SchemaError::ParseError(format!(
                        "LIKE requires a TEXT column, got '{col}'"
                    )));
                }
                out.push(BoundPred {
                    col_idx,
                    kind: BoundPredKind::Like {
                        pattern: pattern.clone(),
                        case_insensitive: *case_insensitive,
                        negated: *negated,
                    },
                });
            }
            Predicate::And(subs) => {
                let mut bound_subs = Vec::new();
                for sub in subs {
                    bound_subs.extend(bind_predicates(schema, std::slice::from_ref(sub), funcs)?);
                }
                out.push(BoundPred {
                    col_idx: 0,
                    kind: BoundPredKind::And(bound_subs),
                });
            }
            Predicate::Or(subs) => {
                let mut bound_subs = Vec::with_capacity(subs.len());
                for sub in subs {
                    let mut bound = bind_predicates(schema, std::slice::from_ref(sub), funcs)?;
                    bound_subs.push(bound.pop().ok_or_else(|| {
                        SchemaError::ParseError("empty OR branch".to_string())
                    })?);
                }
                out.push(BoundPred {
                    col_idx: 0,
                    kind: BoundPredKind::Or(bound_subs),
                });
            }
            Predicate::Not(sub) => {
                let mut bound = bind_predicates(schema, std::slice::from_ref(sub), funcs)?;
                let inner = bound
                    .pop()
                    .ok_or_else(|| SchemaError::ParseError("empty NOT predicate".to_string()))?;
                out.push(BoundPred {
                    col_idx: 0,
                    kind: BoundPredKind::Not(Box::new(inner)),
                });
            }
            Predicate::ScalarCmp {
                func,
                args,
                op,
                val,
            } => {
                if args.iter().any(scalar_arg_contains_aggregate) {
                    return Err(SchemaError::ParseError(
                        "aggregate functions are not allowed in WHERE".to_string(),
                    ));
                }
                let bound_args = bind_scalar_args_schema(args, schema)?;
                let joined: Vec<JoinedColumn> = schema
                    .columns
                    .iter()
                    .map(|col| JoinedColumn {
                        name: col.name.clone(),
                        col_type: col.col_type,
                        qualifier: String::new(),
                        collation: col.collation,
                    })
                    .collect();
                validate_scalar_arg_types(func, &bound_args, &joined, funcs)?;
                let coerced_val = if matches!(func, ScalarFunc::JsonbGet | ScalarFunc::JsonbPath)
                {
                    val.coerce_for_column(ColumnType::Jsonb)?
                } else {
                    val.clone()
                };
                out.push(BoundPred {
                    col_idx: 0,
                    kind: BoundPredKind::ScalarCmp {
                        func: func.clone(),
                        args: bound_args,
                        op: op.clone(),
                        val: coerced_val,
                    },
                });
            }
            Predicate::InList {
                col,
                negated,
                values,
            } => {
                let col_idx = schema
                    .column_index(col)
                    .ok_or_else(|| SchemaError::ColumnNotFound(col.clone()))?;
                let mut coerced = Vec::with_capacity(values.len());
                for value in values {
                    coerced.push(value.coerce_for_column(schema.columns[col_idx].col_type)?);
                }
                out.push(BoundPred {
                    col_idx,
                    kind: BoundPredKind::InList {
                        values: coerced,
                        negated: *negated,
                        collation: schema.columns[col_idx].collation,
                    },
                });
            }
            Predicate::Between {
                col,
                negated,
                low,
                high,
            } => {
                let col_idx = schema
                    .column_index(col)
                    .ok_or_else(|| SchemaError::ColumnNotFound(col.clone()))?;
                let col_type = schema.columns[col_idx].col_type;
                out.push(BoundPred {
                    col_idx,
                    kind: BoundPredKind::Between {
                        low: low.coerce_for_column(col_type)?,
                        high: high.coerce_for_column(col_type)?,
                        negated: *negated,
                        collation: schema.columns[col_idx].collation,
                    },
                });
            }
            Predicate::ExprBool { expr } => {
                if scalar_arg_contains_aggregate(expr) {
                    return Err(SchemaError::ParseError(
                        "aggregate functions are not allowed in WHERE".to_string(),
                    ));
                }
                let bound = bind_scalar_arg_with(
                    expr,
                    &mut |name: &str| {
                        let idx = schema
                            .column_index(name)
                            .ok_or_else(|| SchemaError::ColumnNotFound(name.to_string()))?;
                        Ok(BoundScalarArg::Column {
                            idx,
                            collation: schema.columns[idx].collation,
                        })
                    },
                    &mut |n: usize| {
                        Err(SchemaError::ParseError(format!(
                            "parameter placeholder ${n} is only allowed in function bodies"
                        )))
                    },
                )?;
                let joined: Vec<JoinedColumn> = schema
                    .columns
                    .iter()
                    .map(|col| JoinedColumn {
                        name: col.name.clone(),
                        col_type: col.col_type,
                        qualifier: String::new(),
                        collation: col.collation,
                    })
                    .collect();
                ensure_bool_type(
                    "WHERE expression",
                    scalar_arg_type(&bound, &joined, funcs),
                )?;
                validate_scalar_arg_node(&bound, &joined, funcs)?;
                out.push(BoundPred {
                    col_idx: 0,
                    kind: BoundPredKind::ExprBool(bound),
                });
            }
            Predicate::InSubquery { .. }
            | Predicate::CmpSubquery { .. }
            | Predicate::Exists { .. } => {
                return Err(SchemaError::ParseError(
                    "predicate must use the general SELECT path".to_string(),
                ));
            }
        }
    }
    Ok(out)
}


fn partition_hash_tuple(key: &[Value], modulus: u32) -> u32 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for value in key {
        for byte in crate::codec::encode_key_value(value) {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    (hash % u64::from(modulus.max(1))) as u32
}

fn partition_tuple_cmp(a: &[Value], b: &[Value]) -> Ordering {
    for (x, y) in a.iter().zip(b.iter()) {
        let ord = cmp_value(x, y);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

fn partition_child_for(
    strategy: PartitionStrategy,
    key: &[Value],
    children: &[(String, PartitionBound)],
) -> Option<String> {
    for (child, bound) in children {
        let matched = match (strategy, bound) {
            (PartitionStrategy::Range, PartitionBound::Range { from, to }) => {
                let ge_from = from
                    .as_ref()
                    .map_or(true, |f| partition_tuple_cmp(key, f) != Ordering::Less);
                let lt_to = to
                    .as_ref()
                    .map_or(true, |t| partition_tuple_cmp(key, t) == Ordering::Less);
                ge_from && lt_to
            }
            (PartitionStrategy::List, PartitionBound::List(rows)) => rows
                .iter()
                .any(|row| partition_tuple_cmp(key, row) == Ordering::Equal),
            (PartitionStrategy::Hash, PartitionBound::Hash { modulus, remainder }) => {
                partition_hash_tuple(key, *modulus) == *remainder
            }
            _ => false,
        };
        if matched {
            return Some(child.clone());
        }
    }
    None
}

#[derive(Default, Clone)]
struct KeyBounds {
    eq: Option<Value>,
    lower: Option<(Value, bool)>,
    upper: Option<(Value, bool)>,
}

fn partition_predicate_bounds(col: &str, predicates: &[Predicate]) -> KeyBounds {
    fn collect(col: &str, pred: &Predicate, bounds: &mut KeyBounds) {
        match pred {
            Predicate::And(subs) => {
                for sub in subs {
                    collect(col, sub, bounds);
                }
            }
            Predicate::Cmp { col: c, op, val } if c == col && !val.is_null() => match op {
                CmpOp::Eq => bounds.eq = Some(val.clone()),
                CmpOp::Lt => {
                    if bounds
                        .upper
                        .as_ref()
                        .map_or(true, |(cur, _)| cmp_value(val, cur) == Ordering::Less)
                    {
                        bounds.upper = Some((val.clone(), false));
                    }
                }
                CmpOp::Le => {
                    if bounds
                        .upper
                        .as_ref()
                        .map_or(true, |(cur, _)| cmp_value(val, cur) == Ordering::Less)
                    {
                        bounds.upper = Some((val.clone(), true));
                    }
                }
                CmpOp::Gt => {
                    if bounds
                        .lower
                        .as_ref()
                        .map_or(true, |(cur, _)| cmp_value(val, cur) == Ordering::Greater)
                    {
                        bounds.lower = Some((val.clone(), false));
                    }
                }
                CmpOp::Ge => {
                    if bounds
                        .lower
                        .as_ref()
                        .map_or(true, |(cur, _)| cmp_value(val, cur) == Ordering::Greater)
                    {
                        bounds.lower = Some((val.clone(), true));
                    }
                }
                CmpOp::Neq => {}
            },
            _ => {}
        }
    }
    let mut bounds = KeyBounds::default();
    for pred in predicates {
        collect(col, pred, &mut bounds);
    }
    bounds
}

fn value_satisfies_bounds(value: &Value, bounds: &KeyBounds) -> bool {
    if let Some(eq) = &bounds.eq {
        if cmp_value(value, eq) != Ordering::Equal {
            return false;
        }
    }
    if let Some((lo, inc)) = &bounds.lower {
        let ord = cmp_value(value, lo);
        if ord == Ordering::Less || (!*inc && ord == Ordering::Equal) {
            return false;
        }
    }
    if let Some((hi, inc)) = &bounds.upper {
        let ord = cmp_value(value, hi);
        if ord == Ordering::Greater || (!*inc && ord == Ordering::Equal) {
            return false;
        }
    }
    true
}

fn partition_child_may_match(
    strategy: PartitionStrategy,
    columns: &[String],
    bound: &PartitionBound,
    predicates: &[Predicate],
) -> bool {
    let key_bounds: Vec<KeyBounds> = columns
        .iter()
        .map(|col| partition_predicate_bounds(col, predicates))
        .collect();
    // Contradictory constraints on any key column can never match.
    for bounds in &key_bounds {
        if let Some(eq) = &bounds.eq {
            if !value_satisfies_bounds(eq, bounds) {
                return false;
            }
        }
        if let (Some((lo, lo_inc)), Some((hi, hi_inc))) = (&bounds.lower, &bounds.upper) {
            let ord = cmp_value(lo, hi);
            if ord == Ordering::Greater || (ord == Ordering::Equal && !(*lo_inc && *hi_inc)) {
                return false;
            }
        }
    }
    match (strategy, bound) {
        (PartitionStrategy::Range, PartitionBound::Range { from, to }) => {
            if key_bounds.iter().all(|b| b.eq.is_some()) {
                let tuple: Vec<Value> = key_bounds
                    .iter()
                    .map(|b| b.eq.clone().unwrap())
                    .collect();
                let ge = from
                    .as_ref()
                    .map_or(true, |f| partition_tuple_cmp(&tuple, f) != Ordering::Less);
                let lt = to
                    .as_ref()
                    .map_or(true, |t| partition_tuple_cmp(&tuple, t) == Ordering::Less);
                return ge && lt;
            }
            // Conservative single-column pruning on the leading key column.
            if let (Some(f), Some(first)) = (from, key_bounds.first()) {
                if let Some(from_first) = f.first() {
                    if let Some(eq) = &first.eq {
                        if cmp_value(eq, from_first) == Ordering::Less {
                            return false;
                        }
                    }
                    if let Some((hi, inc)) = &first.upper {
                        let ord = cmp_value(hi, from_first);
                        if ord == Ordering::Less || (ord == Ordering::Equal && !*inc) {
                            return false;
                        }
                    }
                }
            }
            if let (Some(t), Some(first)) = (to, key_bounds.first()) {
                if let Some(to_first) = t.first() {
                    if let Some(eq) = &first.eq {
                        if cmp_value(eq, to_first) == Ordering::Greater {
                            return false;
                        }
                    }
                    if let Some((lo, inc)) = &first.lower {
                        let ord = cmp_value(lo, to_first);
                        if ord == Ordering::Greater || (ord == Ordering::Equal && !*inc) {
                            return false;
                        }
                    }
                }
            }
            true
        }
        (PartitionStrategy::List, PartitionBound::List(rows)) => rows.iter().any(|row| {
            row.len() == key_bounds.len()
                && row
                    .iter()
                    .zip(&key_bounds)
                    .all(|(value, bounds)| value_satisfies_bounds(value, bounds))
        }),
        (PartitionStrategy::Hash, PartitionBound::Hash { modulus, remainder }) => {
            if key_bounds.iter().all(|b| b.eq.is_some()) {
                let tuple: Vec<Value> = key_bounds
                    .iter()
                    .map(|b| b.eq.clone().unwrap())
                    .collect();
                return partition_hash_tuple(&tuple, *modulus) == *remainder;
            }
            true
        }
        _ => true,
    }
}

/// Recognizes equality/containment predicates that can be answered from a JSONB
/// path index, returning `(index id, JSONB value to look up)`.
fn jsonb_index_eq_candidate(schema: &TableSchema, pred: &BoundPred) -> Option<(u16, Value)> {
    match &pred.kind {
        BoundPredKind::And(subs) => subs
            .iter()
            .find_map(|sub| jsonb_index_eq_candidate(schema, sub)),
        BoundPredKind::ScalarCmp {
            func,
            args,
            op: CmpOp::Eq,
            val,
        } => {
            if matches!(func, ScalarFunc::Lower | ScalarFunc::Upper) {
                if args.len() != 1 {
                    return None;
                }
                let BoundScalarArg::Column { idx: col_idx, .. } = &args[0] else {
                    return None;
                };
                let Value::Text(text) = val else {
                    return None;
                };
                let name = if matches!(func, ScalarFunc::Lower) {
                    "lower"
                } else {
                    "upper"
                };
                let idx = schema.indexes.iter().find(|idx| {
                    idx.column_idx == *col_idx
                        && idx.jsonb_path.is_none()
                        && idx.expr_func.as_deref() == Some(name)
                })?;
                return Some((idx.id, Value::Text(text.clone())));
            }
            if args.len() != 2 {
                return None;
            }
            let BoundScalarArg::Column { idx: col_idx, .. } = &args[0] else {
                return None;
            };
            let BoundScalarArg::Literal(Value::Text(path)) = &args[1] else {
                return None;
            };
            let idx = schema.indexes.iter().find(|idx| {
                idx.column_idx == *col_idx && idx.jsonb_path.as_deref() == Some(path.as_str())
            })?;
            let lookup = match func {
                ScalarFunc::JsonbGet | ScalarFunc::JsonbPath => val.clone(),
                ScalarFunc::JsonbGetText | ScalarFunc::JsonbPathText => {
                    let Value::Text(text) = val else {
                        return None;
                    };
                    // `->>` is ambiguous for numbers/bools/null/containers, so only use
                    // the index when the text cannot have come from another JSON type.
                    match axion_json::parse(text) {
                        Err(_) => Value::Jsonb(JsonValue::String(text.clone())),
                        Ok(JsonValue::String(s)) if s != *text => {
                            Value::Jsonb(JsonValue::String(text.clone()))
                        }
                        Ok(_) => return None,
                    }
                }
                _ => return None,
            };
            Some((idx.id, lookup))
        }
        BoundPredKind::ExprBool(BoundScalarArg::Scalar {
            func: ScalarFunc::JsonbContains,
            args,
        }) if args.len() == 2 => {
            let BoundScalarArg::Column { idx: col_idx, .. } = &args[0] else {
                return None;
            };
            let value = match &args[1] {
                BoundScalarArg::Literal(value) => value.clone(),
                BoundScalarArg::Scalar {
                    func: ScalarFunc::MakeArray,
                    args,
                } => {
                    let mut items = Vec::with_capacity(args.len());
                    for arg in args {
                        let BoundScalarArg::Literal(item) = arg else {
                            return None;
                        };
                        items.push(item.clone());
                    }
                    Value::Array(items)
                }
                _ => return None,
            };
            if let Value::Array(elems) = &value {
                let idx = schema.indexes.iter().find(|idx| {
                    idx.column_idx == *col_idx
                        && idx.jsonb_path.is_none()
                        && schema.columns[*col_idx].col_type == ColumnType::Array
                })?;
                let first = elems.iter().find(|item| !item.is_null())?;
                return Some((idx.id, first.clone()));
            }
            let json = match &value {
                Value::Jsonb(json) => json.clone(),
                Value::Text(text) => axion_json::parse(text).ok()?,
                _ => return None,
            };
            for idx in &schema.indexes {
                if idx.column_idx != *col_idx {
                    continue;
                }
                let Some(path) = &idx.jsonb_path else {
                    continue;
                };
                if let Some(found) = json.get_path(path) {
                    return Some((idx.id, Value::Jsonb(found.clone())));
                }
            }
            None
        }
        _ => None,
    }
}

fn is_inner_bindable(columns: &[JoinedColumn], pred: &Predicate) -> bool {
    match pred {
        Predicate::Const(_) => true,
        Predicate::Cmp { col, .. }
        | Predicate::IsNull { col, .. }
        | Predicate::IsBool { col, .. }
        | Predicate::Like { col, .. }
        | Predicate::InList { col, .. }
        | Predicate::Between { col, .. } => resolve_joined_column(columns, col).is_ok(),
        Predicate::ScalarCmp { args, .. } => scalar_args_resolvable(args, columns),
        Predicate::ExprBool { expr } => scalar_arg_resolvable(expr, columns),
        _ => false,
    }
}

fn resolve_scoped_col(
    name: &str,
    columns: &[JoinedColumn],
    row: &[Value],
    outer: Option<(&[JoinedColumn], &[Value])>,
) -> Result<(Value, ColumnType, TextCollation), SchemaError> {
    match resolve_joined_column(columns, name) {
        Ok(idx) => Ok((
            row[idx].clone(),
            columns[idx].col_type,
            columns[idx].collation,
        )),
        Err(SchemaError::ColumnNotFound(missing)) => {
            if let Some((outer_cols, outer_row)) = outer {
                let idx = resolve_joined_column(outer_cols, name)?;
                Ok((
                    outer_row[idx].clone(),
                    outer_cols[idx].col_type,
                    outer_cols[idx].collation,
                ))
            } else {
                Err(SchemaError::ColumnNotFound(missing))
            }
        }
        Err(other) => Err(other),
    }
}

fn predicate_has_subquery(pred: &Predicate) -> bool {
    match pred {
        Predicate::Const(_) => false,
        Predicate::InSubquery { .. }
        | Predicate::CmpSubquery { .. }
        | Predicate::Exists { .. }
        | Predicate::CmpColumn { .. } => true,
        Predicate::ScalarCmp { args, .. } => args.iter().any(scalar_arg_contains_subquery),
        Predicate::ExprBool { expr } => scalar_arg_contains_subquery(expr),
        Predicate::And(subs) | Predicate::Or(subs) => {
            subs.iter().any(predicate_has_subquery)
        }
        Predicate::Not(sub) => predicate_has_subquery(sub),
        _ => false,
    }
}

fn predicates_type_compatible_with_schema(
    schema: &TableSchema,
    predicates: &[Predicate],
) -> bool {
    predicates
        .iter()
        .all(|predicate| predicate_type_compatible_with_schema(schema, predicate))
}

fn predicate_type_compatible_with_schema(schema: &TableSchema, pred: &Predicate) -> bool {
    match pred {
        Predicate::Const(_) => true,
        Predicate::Cmp { col, val, .. } => match schema.column_index(col) {
            Some(idx) => {
                val.is_null() || val.matches_type(schema.columns[idx].col_type)
            }
            None => true,
        },
        Predicate::InList { col, values, .. } => match schema.column_index(col) {
            Some(idx) => values.iter().all(|value| {
                value.is_null() || value.matches_type(schema.columns[idx].col_type)
            }),
            None => true,
        },
        Predicate::Between { col, low, high, .. } => match schema.column_index(col) {
            Some(idx) => {
                let ty = schema.columns[idx].col_type;
                (low.is_null() || low.matches_type(ty))
                    && (high.is_null() || high.matches_type(ty))
            }
            None => true,
        },
        Predicate::And(subs) | Predicate::Or(subs) => subs
            .iter()
            .all(|sub| predicate_type_compatible_with_schema(schema, sub)),
        Predicate::Not(sub) => predicate_type_compatible_with_schema(schema, sub),
        _ => true,
    }
}

fn predicate_has_qualified_column(pred: &Predicate) -> bool {
    match pred {
        Predicate::Const(_) => false,
        Predicate::Cmp { col, .. }
        | Predicate::IsNull { col, .. }
        | Predicate::IsBool { col, .. }
        | Predicate::Like { col, .. }
        | Predicate::InList { col, .. }
        | Predicate::Between { col, .. } => col.contains('.'),
        Predicate::And(subs) | Predicate::Or(subs) => {
            subs.iter().any(predicate_has_qualified_column)
        }
        Predicate::Not(sub) => predicate_has_qualified_column(sub),
        Predicate::ScalarCmp { .. }
        | Predicate::ExprBool { .. }
        | Predicate::CmpColumn { .. }
        | Predicate::InSubquery { .. }
        | Predicate::CmpSubquery { .. }
        | Predicate::Exists { .. } => true,
    }
}

#[derive(Debug, Clone, Copy)]
enum LikeToken {
    AnySeq,
    AnyChar,
    Literal(char),
}

fn parse_like_pattern(pattern: &str) -> Vec<LikeToken> {
    let mut chars = pattern.chars();
    let mut tokens = Vec::new();
    while let Some(ch) = chars.next() {
        match ch {
            '\\' => {
                if let Some(next) = chars.next() {
                    tokens.push(LikeToken::Literal(next));
                } else {
                    tokens.push(LikeToken::Literal('\\'));
                }
            }
            '%' => tokens.push(LikeToken::AnySeq),
            '_' => tokens.push(LikeToken::AnyChar),
            other => tokens.push(LikeToken::Literal(other)),
        }
    }
    tokens
}

fn like_chars_eq(a: char, b: char, case_insensitive: bool) -> bool {
    if !case_insensitive {
        return a == b;
    }
    a.to_lowercase().eq(b.to_lowercase())
}

pub(crate) fn like_match(text: &str, pattern: &str, case_insensitive: bool) -> bool {
    let tokens = parse_like_pattern(pattern);
    let chars: Vec<char> = text.chars().collect();
    let mut ti = 0usize;
    let mut pi = 0usize;
    let mut star: Option<(usize, usize)> = None;
    while ti < chars.len() {
        if pi < tokens.len() {
            match tokens[pi] {
                LikeToken::AnySeq => {
                    star = Some((pi, ti));
                    pi += 1;
                    continue;
                }
                LikeToken::AnyChar => {
                    ti += 1;
                    pi += 1;
                    continue;
                }
                LikeToken::Literal(expected) if like_chars_eq(chars[ti], expected, case_insensitive) => {
                    ti += 1;
                    pi += 1;
                    continue;
                }
                _ => {}
            }
        }
        if let Some((star_pi, star_ti)) = star {
            let next_ti = star_ti + 1;
            star = Some((star_pi, next_ti));
            ti = next_ti;
            pi = star_pi + 1;
        } else {
            return false;
        }
    }
    while pi < tokens.len() && matches!(tokens[pi], LikeToken::AnySeq) {
        pi += 1;
    }
    pi == tokens.len()
}

fn combine_set_rows(
    op: SetOpKind,
    all: bool,
    left: Vec<Vec<Value>>,
    right: Vec<Vec<Value>>,
) -> Vec<Vec<Value>> {
    match op {
        SetOpKind::Union => {
            let combined: Vec<Vec<Value>> = left.into_iter().chain(right).collect();
            if all {
                combined
            } else {
                dedup_rows(combined)
            }
        }
        SetOpKind::Intersect => {
            let mut right_counts: BTreeMap<Vec<Value>, usize> = BTreeMap::new();
            for row in right {
                *right_counts.entry(row).or_insert(0) += 1;
            }
            let mut out = Vec::new();
            if all {
                for row in left {
                    if let Some(count) = right_counts.get_mut(&row) {
                        if *count > 0 {
                            *count -= 1;
                            out.push(row);
                        }
                    }
                }
            } else {
                let mut seen: BTreeSet<Vec<Value>> = BTreeSet::new();
                for row in left {
                    if right_counts.contains_key(&row) && seen.insert(row.clone()) {
                        out.push(row);
                    }
                }
            }
            out
        }
        SetOpKind::Except => {
            if all {
                let mut right_counts: BTreeMap<Vec<Value>, usize> = BTreeMap::new();
                for row in right {
                    *right_counts.entry(row).or_insert(0) += 1;
                }
                let mut out = Vec::new();
                for row in left {
                    if let Some(count) = right_counts.get_mut(&row) {
                        if *count > 0 {
                            *count -= 1;
                            continue;
                        }
                    }
                    out.push(row);
                }
                out
            } else {
                let right_set: BTreeSet<Vec<Value>> = right.into_iter().collect();
                let mut seen: BTreeSet<Vec<Value>> = BTreeSet::new();
                left.into_iter()
                    .filter(|row| !right_set.contains(row) && seen.insert(row.clone()))
                    .collect()
            }
        }
    }
}

fn dedup_rows(rows: Vec<Vec<Value>>) -> Vec<Vec<Value>> {
    let mut seen: BTreeSet<Vec<Value>> = BTreeSet::new();
    rows.into_iter()
        .filter(|row| seen.insert(row.clone()))
        .collect()
}

fn collated_row_key(row: &[Value], collations: &[TextCollation]) -> Vec<Value> {
    row.iter()
        .enumerate()
        .map(|(idx, value)| {
            collation_key_value(
                value.clone(),
                collations.get(idx).copied().unwrap_or(TextCollation::Binary),
            )
        })
        .collect()
}

fn dedup_rows_collated(
    rows: Vec<Vec<Value>>,
    collations: &[TextCollation],
) -> Vec<Vec<Value>> {
    if collations
        .iter()
        .all(|collation| *collation == TextCollation::Binary)
    {
        return dedup_rows(rows);
    }
    let mut seen: BTreeSet<Vec<Value>> = BTreeSet::new();
    rows.into_iter()
        .filter(|row| seen.insert(collated_row_key(row, collations)))
        .collect()
}

fn apply_offset_limit(
    mut rows: Vec<Vec<Value>>,
    offset: Option<usize>,
    limit: Option<usize>,
) -> Vec<Vec<Value>> {
    if let Some(off) = offset {
        if off >= rows.len() {
            rows.clear();
        } else if off > 0 {
            rows.drain(..off);
        }
    }
    if let Some(lim) = limit {
        rows.truncate(lim);
    }
    rows
}

fn op_matches(op: &CmpOp, ord: Ordering) -> bool {
    match op {
        CmpOp::Eq => ord == Ordering::Equal,
        CmpOp::Neq => ord != Ordering::Equal,
        CmpOp::Lt => ord == Ordering::Less,
        CmpOp::Le => ord != Ordering::Greater,
        CmpOp::Gt => ord == Ordering::Greater,
        CmpOp::Ge => ord != Ordering::Less,
    }
}

fn row_satisfies_filters(
    table: &str,
    schema: &TableSchema,
    row: &[Value],
    filters: &[RowFilter],
) -> Result<bool, SchemaError> {
    for filter in filters.iter().filter(|f| f.table == table) {
        let idx = schema
            .column_index(&filter.column)
            .ok_or_else(|| SchemaError::ColumnNotFound(filter.column.clone()))?;
        let coerced = filter
            .value
            .coerce_for_column(schema.columns[idx].col_type)?;
        if row[idx].is_null() || cmp_value(&row[idx], &coerced) != Ordering::Equal {
            return Ok(false);
        }
    }
    Ok(true)
}

fn table_filter_predicates(table: &str, filters: &[RowFilter]) -> Vec<Predicate> {
    filters
        .iter()
        .filter(|f| f.table == table)
        .map(|f| Predicate::Cmp {
            col: f.column.clone(),
            op: CmpOp::Eq,
            val: f.value.clone(),
        })
        .collect()
}

fn valid_rls_predicates_for_table(
    table: &str,
    schema: &TableSchema,
    filters: &[RowFilter],
) -> Option<Vec<Predicate>> {
    let mut predicates = Vec::new();
    for filter in filters.iter().filter(|f| f.table == table) {
        let idx = schema.column_index(&filter.column)?;
        let coerced = filter
            .value
            .coerce_for_column(schema.columns[idx].col_type)
            .ok()?;
        predicates.push(Predicate::Cmp {
            col: filter.column.clone(),
            op: CmpOp::Eq,
            val: coerced,
        });
    }
    Some(predicates)
}

/// Rewrites a source-local predicate to unqualified schema column names.
/// Returns None for predicate shapes not handled by the simple schema binder.
fn predicate_for_source_schema(pred: &Predicate, qualifier: &str) -> Option<Predicate> {
    fn rewrite_col(col: &str, qualifier: &str) -> Option<String> {
        match col.split_once('.') {
            Some((q, name)) if q == qualifier => Some(name.to_string()),
            Some(_) => None,
            None => Some(col.to_string()),
        }
    }
    match pred {
        Predicate::Const(value) => Some(Predicate::Const(*value)),
        Predicate::Cmp { col, op, val } => Some(Predicate::Cmp {
            col: rewrite_col(col, qualifier)?,
            op: op.clone(),
            val: val.clone(),
        }),
        Predicate::IsNull { col, negated } => Some(Predicate::IsNull {
            col: rewrite_col(col, qualifier)?,
            negated: *negated,
        }),
        Predicate::IsBool {
            col,
            value,
            negated,
        } => Some(Predicate::IsBool {
            col: rewrite_col(col, qualifier)?,
            value: *value,
            negated: *negated,
        }),
        Predicate::Like {
            col,
            pattern,
            case_insensitive,
            negated,
        } => Some(Predicate::Like {
            col: rewrite_col(col, qualifier)?,
            pattern: pattern.clone(),
            case_insensitive: *case_insensitive,
            negated: *negated,
        }),
        Predicate::InList {
            col,
            negated,
            values,
        } => Some(Predicate::InList {
            col: rewrite_col(col, qualifier)?,
            negated: *negated,
            values: values.clone(),
        }),
        Predicate::Between {
            col,
            negated,
            low,
            high,
        } => Some(Predicate::Between {
            col: rewrite_col(col, qualifier)?,
            negated: *negated,
            low: low.clone(),
            high: high.clone(),
        }),
        Predicate::And(subs) => Some(Predicate::And(
            subs.iter()
                .map(|sub| predicate_for_source_schema(sub, qualifier))
                .collect::<Option<Vec<_>>>()?,
        )),
        Predicate::Or(subs) => Some(Predicate::Or(
            subs.iter()
                .map(|sub| predicate_for_source_schema(sub, qualifier))
                .collect::<Option<Vec<_>>>()?,
        )),
        Predicate::Not(sub) => Some(Predicate::Not(Box::new(
            predicate_for_source_schema(sub, qualifier)?,
        ))),
        Predicate::ScalarCmp { .. }
        | Predicate::ExprBool { .. }
        | Predicate::CmpColumn { .. }
        | Predicate::InSubquery { .. }
        | Predicate::CmpSubquery { .. }
        | Predicate::Exists { .. } => None,
    }
}

fn mark_schema_column(
    schema: &TableSchema,
    name: &str,
    needed: &mut BTreeSet<usize>,
) -> bool {
    match schema.column_index(name) {
        Some(idx) => {
            needed.insert(idx);
            true
        }
        None => false,
    }
}

fn collect_scalar_columns(
    schema: &TableSchema,
    arg: &ScalarArg,
    needed: &mut BTreeSet<usize>,
) -> bool {
    match arg {
        ScalarArg::Column(name) => mark_schema_column(schema, name, needed),
        ScalarArg::Literal(_) | ScalarArg::Param(_) => true,
        ScalarArg::Scalar { args, .. } => args
            .iter()
            .all(|arg| collect_scalar_columns(schema, arg, needed)),
        ScalarArg::Binary { left, right, .. } | ScalarArg::Compare { left, right, .. } => {
            collect_scalar_columns(schema, left, needed)
                && collect_scalar_columns(schema, right, needed)
        }
        ScalarArg::LogicalAnd(left, right) | ScalarArg::LogicalOr(left, right) => {
            collect_scalar_columns(schema, left, needed)
                && collect_scalar_columns(schema, right, needed)
        }
        ScalarArg::Neg(expr)
        | ScalarArg::Cast { expr, .. }
        | ScalarArg::Collate { expr, .. }
        | ScalarArg::LogicalNot(expr)
        | ScalarArg::IsNull { expr, .. }
        | ScalarArg::IsBool { expr, .. } => collect_scalar_columns(schema, expr, needed),
        ScalarArg::Case {
            operand,
            whens,
            else_expr,
        } => {
            operand
                .as_deref()
                .is_none_or(|expr| collect_scalar_columns(schema, expr, needed))
                && whens.iter().all(|(when, then)| {
                    collect_scalar_columns(schema, when, needed)
                        && collect_scalar_columns(schema, then, needed)
                })
                && else_expr
                    .as_deref()
                    .is_none_or(|expr| collect_scalar_columns(schema, expr, needed))
        }
        ScalarArg::Like {
            expr, pattern, ..
        } => {
            collect_scalar_columns(schema, expr, needed)
                && collect_scalar_columns(schema, pattern, needed)
        }
        ScalarArg::InList { expr, values, .. } => {
            collect_scalar_columns(schema, expr, needed)
                && values
                    .iter()
                    .all(|value| collect_scalar_columns(schema, value, needed))
        }
        ScalarArg::Between {
            expr, low, high, ..
        } => {
            collect_scalar_columns(schema, expr, needed)
                && collect_scalar_columns(schema, low, needed)
                && collect_scalar_columns(schema, high, needed)
        }
        ScalarArg::Aggregate { args, .. } => args
            .iter()
            .all(|arg| collect_scalar_columns(schema, arg, needed)),
        ScalarArg::Subquery(_) => true,
    }
}

fn collect_predicate_columns(
    schema: &TableSchema,
    pred: &Predicate,
    needed: &mut BTreeSet<usize>,
) -> bool {
    match pred {
        Predicate::Const(_) => true,
        Predicate::Cmp { col, .. }
        | Predicate::IsNull { col, .. }
        | Predicate::IsBool { col, .. }
        | Predicate::Like { col, .. }
        | Predicate::InList { col, .. }
        | Predicate::Between { col, .. } => mark_schema_column(schema, col, needed),
        Predicate::CmpColumn { left, right, .. } => {
            mark_schema_column(schema, left, needed)
                && mark_schema_column(schema, right, needed)
        }
        Predicate::ScalarCmp { args, .. } => args
            .iter()
            .all(|arg| collect_scalar_columns(schema, arg, needed)),
        Predicate::And(subs) | Predicate::Or(subs) => subs
            .iter()
            .all(|sub| collect_predicate_columns(schema, sub, needed)),
        Predicate::Not(sub) => collect_predicate_columns(schema, sub, needed),
        Predicate::ExprBool { expr } => collect_scalar_columns(schema, expr, needed),
        Predicate::InSubquery { .. } | Predicate::CmpSubquery { .. } | Predicate::Exists { .. } => {
            false
        }
    }
}

fn collect_key_expr_columns(
    schema: &TableSchema,
    key: &KeyExpr,
    needed: &mut BTreeSet<usize>,
) -> bool {
    match key {
        KeyExpr::Column(name) => mark_schema_column(schema, name, needed),
        KeyExpr::Ordinal(_) => true,
        KeyExpr::Scalar { args, .. } => args
            .iter()
            .all(|arg| collect_scalar_columns(schema, arg, needed)),
        KeyExpr::Expr(expr) => collect_scalar_columns(schema, expr, needed),
    }
}

fn collect_having_columns(
    schema: &TableSchema,
    pred: &HavingPred,
    needed: &mut BTreeSet<usize>,
) -> bool {
    let mark_func_arg = |func: &WindowFunc, needed: &mut BTreeSet<usize>| match func.arg() {
        Some(name) => mark_schema_column(schema, name, needed),
        None => true,
    };
    match pred {
        HavingPred::AggCmp { func, .. } | HavingPred::AggIsNull { func, .. } => {
            mark_func_arg(func, needed)
        }
        HavingPred::Cmp { col, .. }
        | HavingPred::IsNull { col, .. }
        | HavingPred::Like { col, .. } => mark_schema_column(schema, col, needed),
        HavingPred::ExprBool { expr } => collect_scalar_columns(schema, expr, needed),
    }
}

fn collect_select_item_columns(
    schema: &TableSchema,
    item: &SelectItem,
    needed: &mut BTreeSet<usize>,
) -> bool {
    match item {
        SelectItem::Column { name, .. } => mark_schema_column(schema, name, needed),
        SelectItem::Aggregate { func, .. } => match func.arg() {
            Some(name) => mark_schema_column(schema, name, needed),
            None => true,
        },
        SelectItem::Scalar { args, .. } => args
            .iter()
            .all(|arg| collect_scalar_columns(schema, arg, needed)),
        SelectItem::Expr { expr, .. } => collect_scalar_columns(schema, expr, needed),
        SelectItem::Window { expr, .. } => {
            let arg_ok = match expr.func.arg() {
                Some(name) => mark_schema_column(schema, name, needed),
                None => true,
            };
            arg_ok
                && expr
                    .partition_by
                    .iter()
                    .all(|name| mark_schema_column(schema, name, needed))
                && expr
                    .order_by
                    .iter()
                    .all(|(name, _)| mark_schema_column(schema, name, needed))
        }
    }
}

/// Returns the minimal set of source columns needed by a simple single-table
/// SELECT, or `None` when every column must be decoded (SELECT *, unresolved
/// names, or subqueries).
fn projected_columns_for_select(
    schema: &TableSchema,
    projection: &Projection,
    predicates: &[Predicate],
    group_by: &[KeyExpr],
    having: &[HavingPred],
    order_by: &[(KeyExpr, bool)],
) -> Option<Vec<usize>> {
    let mut needed = BTreeSet::new();
    let projection_ok = match projection {
        Projection::All => false,
        Projection::Columns(names) => names
            .iter()
            .all(|name| mark_schema_column(schema, name, &mut needed)),
        Projection::Items(items) => items
            .iter()
            .all(|item| collect_select_item_columns(schema, item, &mut needed)),
    };
    if !projection_ok {
        return None;
    }
    let ok = predicates
        .iter()
        .all(|pred| collect_predicate_columns(schema, pred, &mut needed))
        && group_by
            .iter()
            .all(|key| collect_key_expr_columns(schema, key, &mut needed))
        && having
            .iter()
            .all(|pred| collect_having_columns(schema, pred, &mut needed))
        && order_by
            .iter()
            .all(|(key, _)| collect_key_expr_columns(schema, key, &mut needed));
    if !ok {
        return None;
    }
    Some(needed.into_iter().collect())
}

fn bool_is_match(cell: &Value, value: bool) -> bool {
    matches!(cell, Value::Bool(b) if *b == value)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TriBool {
    True,
    False,
    Unknown,
}

impl TriBool {
    fn from_bool(value: bool) -> Self {
        if value { TriBool::True } else { TriBool::False }
    }
    fn and(self, other: Self) -> Self {
        match (self, other) {
            (TriBool::False, _) | (_, TriBool::False) => TriBool::False,
            (TriBool::Unknown, _) | (_, TriBool::Unknown) => TriBool::Unknown,
            _ => TriBool::True,
        }
    }
    fn or(self, other: Self) -> Self {
        match (self, other) {
            (TriBool::True, _) | (_, TriBool::True) => TriBool::True,
            (TriBool::Unknown, _) | (_, TriBool::Unknown) => TriBool::Unknown,
            _ => TriBool::False,
        }
    }
    fn not(self) -> Self {
        match self {
            TriBool::True => TriBool::False,
            TriBool::False => TriBool::True,
            TriBool::Unknown => TriBool::Unknown,
        }
    }
}

fn row_matches(
    row: &[Value],
    preds: &[BoundPred],
    funcs: &BTreeMap<String, FunctionDef>,
) -> Result<bool, SchemaError> {
    for pred in preds {
        if eval_bound_pred(row, pred, funcs)? != TriBool::True {
            return Ok(false);
        }
    }
    Ok(true)
}

fn eval_bound_pred(
    row: &[Value],
    pred: &BoundPred,
    funcs: &BTreeMap<String, FunctionDef>,
) -> Result<TriBool, SchemaError> {
    let cell = &row[pred.col_idx];
    match &pred.kind {
        BoundPredKind::Const(value) => Ok(match value {
            Some(true) => TriBool::True,
            Some(false) => TriBool::False,
            None => TriBool::Unknown,
        }),
        BoundPredKind::And(subs) => {
            let mut acc = TriBool::True;
            for sub in subs {
                acc = acc.and(eval_bound_pred(row, sub, funcs)?);
            }
            Ok(acc)
        }
        BoundPredKind::Or(subs) => {
            let mut acc = TriBool::False;
            for sub in subs {
                acc = acc.or(eval_bound_pred(row, sub, funcs)?);
            }
            Ok(acc)
        }
        BoundPredKind::Not(sub) => Ok(eval_bound_pred(row, sub, funcs)?.not()),
        BoundPredKind::IsNull(negated) => {
            let is_null = cell.is_null();
            Ok(TriBool::from_bool(if *negated { !is_null } else { is_null }))
        }
        BoundPredKind::IsBool { value, negated } => {
            let matched = bool_is_match(cell, *value);
            Ok(TriBool::from_bool(if *negated { !matched } else { matched }))
        }
        BoundPredKind::Cmp(op, rhs, collation) => {
            if cell.is_null() || rhs.is_null() {
                Ok(TriBool::Unknown)
            } else {
                Ok(TriBool::from_bool(op_matches(
                    op,
                    cmp_values_collated(cell, rhs, *collation),
                )))
            }
        }
        BoundPredKind::CmpColumn {
            right_idx,
            op,
            collation,
        } => {
            let right = &row[*right_idx];
            if cell.is_null() || right.is_null() {
                Ok(TriBool::Unknown)
            } else {
                Ok(TriBool::from_bool(op_matches(
                    op,
                    cmp_values_collated(cell, right, *collation),
                )))
            }
        }
        BoundPredKind::Like {
            pattern,
            case_insensitive,
            negated,
        } => {
            if cell.is_null() {
                return Ok(TriBool::Unknown);
            }
            match cell {
                Value::Text(text) => {
                    let ok = like_match(text, pattern, *case_insensitive);
                    Ok(TriBool::from_bool(if *negated { !ok } else { ok }))
                }
                _ => Ok(TriBool::False),
            }
        }
        BoundPredKind::InList {
            values,
            negated,
            collation,
        } => {
            if cell.is_null() {
                return Ok(TriBool::Unknown);
            }
            let has_null = values.iter().any(|v| v.is_null());
            let found = values.iter().any(|v| {
                !v.is_null() && cmp_values_collated(cell, v, *collation) == Ordering::Equal
            });
            Ok(if found {
                TriBool::from_bool(!*negated)
            } else if has_null {
                TriBool::Unknown
            } else {
                TriBool::from_bool(*negated)
            })
        }
        BoundPredKind::Between {
            low,
            high,
            negated,
            collation,
        } => {
            let ge = if cell.is_null() || low.is_null() {
                TriBool::Unknown
            } else {
                TriBool::from_bool(
                    cmp_values_collated(cell, low, *collation) != Ordering::Less,
                )
            };
            let le = if cell.is_null() || high.is_null() {
                TriBool::Unknown
            } else {
                TriBool::from_bool(
                    cmp_values_collated(cell, high, *collation) != Ordering::Greater,
                )
            };
            let in_range = ge.and(le);
            Ok(if *negated { in_range.not() } else { in_range })
        }
        BoundPredKind::ScalarCmp {
            func,
            args,
            op,
            val,
        } => {
            let value = eval_scalar(func, args, row, funcs, 0)?;
            if value.is_null() || val.is_null() {
                Ok(TriBool::Unknown)
            } else {
                Ok(TriBool::from_bool(op_matches(op, cmp_value(&value, val))))
            }
        }
        BoundPredKind::ExprBool(expr) => {
            let value = eval_scalar_expr(expr, row, funcs, 0)?;
            value_to_tribool(&value)
        }
    }
}

#[derive(Debug, Clone)]
struct CteTable {
    columns: Vec<(String, ColumnType)>,
    collations: Vec<TextCollation>,
    rows: Vec<Vec<Value>>,
}

#[derive(Debug, Clone)]
struct ResolvedSource {
    name: String,
    schema: TableSchema,
    preloaded_rows: Option<Vec<Vec<Value>>>,
    as_of: Option<SystemTimeQuery>,
    valid_time: Option<ValidTimeQuery>,
    is_base_table: bool,
}

#[derive(Debug, Clone)]
struct JoinedColumn {
    name: String,
    col_type: ColumnType,
    qualifier: String,
    collation: TextCollation,
}

enum RightLookup {
    Pk,
    Index(u16),
}

fn predicate_has_real_subquery(pred: &Predicate) -> bool {
    match pred {
        Predicate::InSubquery { .. } | Predicate::CmpSubquery { .. } | Predicate::Exists { .. } => {
            true
        }
        Predicate::And(subs) | Predicate::Or(subs) => subs.iter().any(predicate_has_real_subquery),
        Predicate::Not(sub) => predicate_has_real_subquery(sub),
        _ => false,
    }
}

fn simple_predicate_single_source(
    pred: &Predicate,
    columns: &[JoinedColumn],
    base_len: usize,
    source: &mut Option<usize>,
) -> bool {
    match pred {
        Predicate::Const(_) => true,
        Predicate::Cmp { col, .. }
        | Predicate::IsNull { col, .. }
        | Predicate::IsBool { col, .. }
        | Predicate::Like { col, .. }
        | Predicate::InList { col, .. }
        | Predicate::Between { col, .. } => {
            let Ok(idx) = resolve_joined_column(columns, col) else {
                return false;
            };
            let current = usize::from(idx >= base_len);
            match *source {
                Some(existing) if existing != current => false,
                _ => {
                    *source = Some(current);
                    true
                }
            }
        }
        Predicate::And(subs) | Predicate::Or(subs) => subs
            .iter()
            .all(|sub| simple_predicate_single_source(sub, columns, base_len, source)),
        Predicate::Not(sub) => simple_predicate_single_source(sub, columns, base_len, source),
        Predicate::CmpColumn { .. }
        | Predicate::ScalarCmp { .. }
        | Predicate::ExprBool { .. }
        | Predicate::InSubquery { .. }
        | Predicate::CmpSubquery { .. }
        | Predicate::Exists { .. } => false,
    }
}

fn resolve_joined_column(columns: &[JoinedColumn], name: &str) -> Result<usize, SchemaError> {
    if let Some((qualifier, column)) = name.split_once('.') {
        let mut found = None;
        for (idx, col) in columns.iter().enumerate() {
            if col.qualifier == qualifier && col.name == column {
                if found.is_some() {
                    return Err(SchemaError::ParseError(format!(
                        "ambiguous column: {name}"
                    )));
                }
                found = Some(idx);
            }
        }
        return found.ok_or_else(|| SchemaError::ColumnNotFound(name.to_string()));
    }
    let mut found = None;
    for (idx, col) in columns.iter().enumerate() {
        if col.name == name {
            if found.is_some() {
                return Err(SchemaError::ParseError(format!(
                    "ambiguous column: {name}"
                )));
            }
            found = Some(idx);
        }
    }
    found.ok_or_else(|| SchemaError::ColumnNotFound(name.to_string()))
}

fn bind_predicates_joined(
    columns: &[JoinedColumn],
    preds: &[Predicate],
    funcs: &BTreeMap<String, FunctionDef>,
) -> Result<Vec<BoundPred>, SchemaError> {
    let mut out = Vec::with_capacity(preds.len());
    for pred in preds {
        match pred {
            Predicate::Const(value) => out.push(BoundPred {
                col_idx: 0,
                kind: BoundPredKind::Const(*value),
            }),
            Predicate::IsNull { col, negated } => out.push(BoundPred {
                col_idx: resolve_joined_column(columns, col)?,
                kind: BoundPredKind::IsNull(*negated),
            }),
            Predicate::IsBool {
                col,
                value,
                negated,
            } => {
                let col_idx = resolve_joined_column(columns, col)?;
                if columns[col_idx].col_type != ColumnType::Bool {
                    return Err(SchemaError::TypeMismatch {
                        expected: ColumnType::Bool,
                        got: format!("{:?}", columns[col_idx].col_type),
                    });
                }
                out.push(BoundPred {
                    col_idx,
                    kind: BoundPredKind::IsBool {
                        value: *value,
                        negated: *negated,
                    },
                });
            }
            Predicate::Like {
                col,
                pattern,
                case_insensitive,
                negated,
            } => {
                let col_idx = resolve_joined_column(columns, col)?;
                if columns[col_idx].col_type != ColumnType::Text {
                    return Err(SchemaError::ParseError(format!(
                        "LIKE requires a TEXT column, got '{col}'"
                    )));
                }
                out.push(BoundPred {
                    col_idx,
                    kind: BoundPredKind::Like {
                        pattern: pattern.clone(),
                        case_insensitive: *case_insensitive,
                        negated: *negated,
                    },
                });
            }
            Predicate::Cmp { col, op, val } => {
                let col_idx = resolve_joined_column(columns, col)?;
                out.push(BoundPred {
                    col_idx,
                    kind: BoundPredKind::Cmp(
                        op.clone(),
                        val.clone(),
                        columns[col_idx].collation,
                    ),
                });
            }
            Predicate::ScalarCmp {
                func,
                args,
                op,
                val,
            } => {
                if args.iter().any(scalar_arg_contains_aggregate) {
                    return Err(SchemaError::ParseError(
                        "aggregate functions are not allowed in WHERE".to_string(),
                    ));
                }
                let bound_args = bind_scalar_args(args, columns)?;
                validate_scalar_arg_types(func, &bound_args, columns, funcs)?;
                let coerced_val = if matches!(func, ScalarFunc::JsonbGet | ScalarFunc::JsonbPath)
                {
                    val.coerce_for_column(ColumnType::Jsonb)?
                } else {
                    val.clone()
                };
                out.push(BoundPred {
                    col_idx: 0,
                    kind: BoundPredKind::ScalarCmp {
                        func: func.clone(),
                        args: bound_args,
                        op: op.clone(),
                        val: coerced_val,
                    },
                });
            }
            Predicate::InList {
                col,
                negated,
                values,
            } => {
                let col_idx = resolve_joined_column(columns, col)?;
                let col_type = columns[col_idx].col_type;
                let mut coerced = Vec::with_capacity(values.len());
                for value in values {
                    coerced.push(value.coerce_for_column(col_type)?);
                }
                out.push(BoundPred {
                    col_idx,
                    kind: BoundPredKind::InList {
                        values: coerced,
                        negated: *negated,
                        collation: columns[col_idx].collation,
                    },
                });
            }
            Predicate::Between {
                col,
                negated,
                low,
                high,
            } => {
                let col_idx = resolve_joined_column(columns, col)?;
                let col_type = columns[col_idx].col_type;
                out.push(BoundPred {
                    col_idx,
                    kind: BoundPredKind::Between {
                        low: low.coerce_for_column(col_type)?,
                        high: high.coerce_for_column(col_type)?,
                        negated: *negated,
                        collation: columns[col_idx].collation,
                    },
                });
            }
            Predicate::ExprBool { expr } => {
                if scalar_arg_contains_aggregate(expr) {
                    return Err(SchemaError::ParseError(
                        "aggregate functions are not allowed in WHERE".to_string(),
                    ));
                }
                let bound = bind_scalar_arg_with(
                    expr,
                    &mut |name: &str| {
                        let idx = resolve_joined_column(columns, name)?;
                        Ok(BoundScalarArg::Column {
                            idx,
                            collation: columns[idx].collation,
                        })
                    },
                    &mut |n: usize| {
                        Err(SchemaError::ParseError(format!(
                            "parameter placeholder ${n} is only allowed in function bodies"
                        )))
                    },
                )?;
                ensure_bool_type(
                    "WHERE expression",
                    scalar_arg_type(&bound, columns, funcs),
                )?;
                validate_scalar_arg_node(&bound, columns, funcs)?;
                out.push(BoundPred {
                    col_idx: 0,
                    kind: BoundPredKind::ExprBool(bound),
                });
            }
            Predicate::CmpColumn { .. }
            | Predicate::InSubquery { .. }
            | Predicate::CmpSubquery { .. }
            | Predicate::Exists { .. }
            | Predicate::And(_)
            | Predicate::Or(_)
            | Predicate::Not(_) => {
                return Err(SchemaError::ParseError(
                    "residual predicate passed to simple binder".to_string(),
                ))
            }
        }
    }
    Ok(out)
}

fn join_columns_from_schema(
    schema: &TableSchema,
    qualifier: &str,
) -> Vec<JoinedColumn> {
    schema
        .columns
        .iter()
        .map(|col| JoinedColumn {
            name: col.name.clone(),
            col_type: col.col_type,
            qualifier: qualifier.to_string(),
            collation: col.collation,
        })
        .collect()
}

fn joined_columns_from_source(source: &SourceNode) -> Vec<JoinedColumn> {
    let qualifier = source.qualifier();
    source
        .columns
        .iter()
        .map(|col| JoinedColumn {
            name: col.name.clone(),
            col_type: col.col_type,
            qualifier: qualifier.to_string(),
            collation: col.collation,
        })
        .collect()
}

fn validate_scoped_column(
    columns: &[JoinedColumn],
    outer: Option<&[JoinedColumn]>,
    name: &str,
) -> Result<(), SchemaError> {
    match resolve_joined_column(columns, name) {
        Ok(_) => Ok(()),
        Err(error @ SchemaError::ColumnNotFound(_)) => {
            if let Some(outer_columns) = outer {
                resolve_joined_column(outer_columns, name)?;
                Ok(())
            } else {
                Err(error)
            }
        }
        Err(error) => Err(error),
    }
}

fn validate_predicates_for_columns(
    columns: &[JoinedColumn],
    outer: Option<&[JoinedColumn]>,
    predicates: &[Predicate],
    funcs: &BTreeMap<String, FunctionDef>,
) -> Result<(), SchemaError> {
    for predicate in predicates {
        validate_predicate_for_columns(columns, outer, predicate, funcs)?;
    }
    Ok(())
}

fn validate_predicate_for_columns(
    columns: &[JoinedColumn],
    outer: Option<&[JoinedColumn]>,
    predicate: &Predicate,
    funcs: &BTreeMap<String, FunctionDef>,
) -> Result<(), SchemaError> {
    match predicate {
        Predicate::And(subs) | Predicate::Or(subs) => {
            for sub in subs {
                validate_predicate_for_columns(columns, outer, sub, funcs)?;
            }
            Ok(())
        }
        Predicate::Not(sub) => validate_predicate_for_columns(columns, outer, sub, funcs),
        Predicate::CmpColumn { left, right, .. } => {
            validate_scoped_column(columns, outer, left)?;
            validate_scoped_column(columns, outer, right)?;
            Ok(())
        }
        Predicate::InSubquery { col, .. } | Predicate::CmpSubquery { col, .. } => {
            validate_scoped_column(columns, outer, col)?;
            Ok(())
        }
        Predicate::Exists { .. } => Ok(()),
        Predicate::ExprBool { expr } => {
            if scalar_arg_contains_aggregate(expr) {
                return Err(SchemaError::ParseError(
                    "aggregate functions are not allowed in WHERE".to_string(),
                ));
            }
            let bound = bind_scalar_args(std::slice::from_ref(expr), columns)?
                .pop()
                .ok_or_else(|| SchemaError::ParseError("empty expression predicate".to_string()))?;
            ensure_bool_type(
                "WHERE expression",
                scalar_arg_type(&bound, columns, funcs),
            )?;
            validate_scalar_arg_node(&bound, columns, funcs)
        }
        other => {
            bind_predicates_joined(columns, std::slice::from_ref(other), funcs)?;
            Ok(())
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum BoundScalarArg {
    Column {
        idx: usize,
        collation: TextCollation,
    },
    Literal(Value),
    Scalar {
        func: ScalarFunc,
        args: Vec<BoundScalarArg>,
    },
    Binary {
        op: ArithOp,
        left: Box<BoundScalarArg>,
        right: Box<BoundScalarArg>,
    },
    Neg(Box<BoundScalarArg>),
    Cast {
        expr: Box<BoundScalarArg>,
        target: ColumnType,
    },
    Case {
        operand: Option<Box<BoundScalarArg>>,
        whens: Vec<(BoundScalarArg, BoundScalarArg)>,
        else_expr: Option<Box<BoundScalarArg>>,
    },
    Compare {
        left: Box<BoundScalarArg>,
        op: CmpOp,
        right: Box<BoundScalarArg>,
    },
    LogicalAnd(Box<BoundScalarArg>, Box<BoundScalarArg>),
    LogicalOr(Box<BoundScalarArg>, Box<BoundScalarArg>),
    LogicalNot(Box<BoundScalarArg>),
    IsNull {
        expr: Box<BoundScalarArg>,
        negated: bool,
    },
    IsBool {
        expr: Box<BoundScalarArg>,
        value: bool,
        negated: bool,
    },
    Like {
        expr: Box<BoundScalarArg>,
        pattern: Box<BoundScalarArg>,
        case_insensitive: bool,
        negated: bool,
    },
    InList {
        expr: Box<BoundScalarArg>,
        values: Vec<BoundScalarArg>,
        negated: bool,
    },
    Between {
        expr: Box<BoundScalarArg>,
        low: Box<BoundScalarArg>,
        high: Box<BoundScalarArg>,
        negated: bool,
    },
    Collate {
        expr: Box<BoundScalarArg>,
        collation: TextCollation,
    },
    Aggregate {
        func: AggKind,
        args: Vec<BoundScalarArg>,
    },
    Subquery(Box<Stmt>),
}


/// Explicit `COLLATE` assignment on an expression, ignoring column defaults.
fn explicit_collation(arg: &BoundScalarArg) -> Option<TextCollation> {
    match arg {
        BoundScalarArg::Collate { collation, .. } => Some(*collation),
        BoundScalarArg::Cast { expr, .. } => explicit_collation(expr),
        _ => None,
    }
}

/// Implicit collation inherited from a column reference.
fn implicit_collation(arg: &BoundScalarArg) -> Option<TextCollation> {
    match arg {
        BoundScalarArg::Column { collation, .. } => Some(*collation),
        BoundScalarArg::Cast { expr, .. } => implicit_collation(expr),
        _ => None,
    }
}

/// Collation of a single expression when used as an ORDER BY/GROUP BY/IN/BETWEEN
/// operand: explicit COLLATE wins, then column default, then BINARY.
fn expression_collation(arg: &BoundScalarArg) -> TextCollation {
    explicit_collation(arg)
        .or_else(|| implicit_collation(arg))
        .unwrap_or(TextCollation::Binary)
}

/// SQLite-compatible binary comparison collation precedence:
/// left explicit, right explicit, left column default, right column default, BINARY.
fn comparison_collation(left: &BoundScalarArg, right: &BoundScalarArg) -> TextCollation {
    explicit_collation(left)
        .or_else(|| explicit_collation(right))
        .or_else(|| implicit_collation(left))
        .or_else(|| implicit_collation(right))
        .unwrap_or(TextCollation::Binary)
}

fn index_collation_covers(index_collation: TextCollation, query_collation: TextCollation) -> bool {
    fn rank(collation: TextCollation) -> u8 {
        match collation {
            TextCollation::Binary => 0,
            TextCollation::NoCase => 1,
            TextCollation::UnicodeNoCase => 2,
        }
    }
    rank(index_collation) >= rank(query_collation)
}

#[derive(Debug, Clone, PartialEq)]
enum BoundGroupKey {
    Column(usize, TextCollation),
    Scalar {
        func: ScalarFunc,
        args: Vec<BoundScalarArg>,
    },
    Expr(BoundScalarArg),
}

impl BoundGroupKey {
    fn eval(
        &self,
        row: &[Value],
        funcs: &BTreeMap<String, FunctionDef>,
    ) -> Result<Value, SchemaError> {
        match self {
            BoundGroupKey::Column(idx, collation) => {
                Ok(collation_key_value(row[*idx].clone(), *collation))
            }
            BoundGroupKey::Scalar { func, args } => eval_scalar(func, args, row, funcs, 0),
            BoundGroupKey::Expr(expr) => {
                let value = eval_scalar_expr(expr, row, funcs, 0)?;
                Ok(collation_key_value(value, expression_collation(expr)))
            }
        }
    }
}

fn aggregate_output_collation(func: &WindowFunc, columns: &[JoinedColumn]) -> TextCollation {
    match func {
        WindowFunc::Min(arg) | WindowFunc::Max(arg) => resolve_joined_column(columns, arg)
            .map(|idx| columns[idx].collation)
            .unwrap_or(TextCollation::Binary),
        _ => TextCollation::Binary,
    }
}

fn is_grouped_column(group_keys: &[BoundGroupKey], idx: usize) -> bool {
    group_keys.iter().any(|key| match key {
        BoundGroupKey::Column(i, _) => *i == idx,
        BoundGroupKey::Expr(BoundScalarArg::Collate {
            expr: inner,
            ..
        }) => matches!(
            inner.as_ref(),
            BoundScalarArg::Column { idx: i, .. } if *i == idx
        ),
        _ => false,
    })
}

fn bound_arg_matches_group(arg: &BoundScalarArg, group_keys: &[BoundGroupKey]) -> bool {
    group_keys.iter().any(|key| match (arg, key) {
        (
            BoundScalarArg::Column { idx: i, .. },
            BoundGroupKey::Column(j, _),
        ) => i == j,
        (
            BoundScalarArg::Scalar { func, args },
            BoundGroupKey::Scalar {
                func: gf,
                args: ga,
            },
        ) => func == gf && args == ga,
        (arg, BoundGroupKey::Expr(expr)) => arg == expr,
        _ => false,
    })
}

fn bound_arg_grouped(arg: &BoundScalarArg, group_keys: &[BoundGroupKey]) -> bool {
    if bound_arg_matches_group(arg, group_keys) {
        return true;
    }
    match arg {
        BoundScalarArg::Column { idx, .. } => is_grouped_column(group_keys, *idx),
        BoundScalarArg::Literal(_) => true,
        BoundScalarArg::Scalar { args, .. } => {
            args.iter().all(|arg| bound_arg_grouped(arg, group_keys))
        }
        BoundScalarArg::Binary { left, right, .. } => {
            bound_arg_grouped(left, group_keys) && bound_arg_grouped(right, group_keys)
        }
        BoundScalarArg::Neg(expr)
        | BoundScalarArg::Cast { expr, .. }
        | BoundScalarArg::Collate { expr, .. } => {
            bound_arg_grouped(expr, group_keys)
        }
        BoundScalarArg::Case {
            operand,
            whens,
            else_expr,
        } => {
            operand
                .as_ref()
                .is_none_or(|expr| bound_arg_grouped(expr, group_keys))
                && whens.iter().all(|(cond, result)| {
                    bound_arg_grouped(cond, group_keys)
                        && bound_arg_grouped(result, group_keys)
                })
                && else_expr
                    .as_ref()
                    .is_none_or(|expr| bound_arg_grouped(expr, group_keys))
        }
        BoundScalarArg::Compare { left, right, .. } => {
            bound_arg_grouped(left, group_keys) && bound_arg_grouped(right, group_keys)
        }
        BoundScalarArg::LogicalAnd(left, right)
        | BoundScalarArg::LogicalOr(left, right) => {
            bound_arg_grouped(left, group_keys) && bound_arg_grouped(right, group_keys)
        }
        BoundScalarArg::LogicalNot(expr)
        | BoundScalarArg::IsNull { expr, .. }
        | BoundScalarArg::IsBool { expr, .. } => bound_arg_grouped(expr, group_keys),
        BoundScalarArg::Like { expr, pattern, .. } => {
            bound_arg_grouped(expr, group_keys) && bound_arg_grouped(pattern, group_keys)
        }
        BoundScalarArg::InList { expr, values, .. } => {
            bound_arg_grouped(expr, group_keys)
                && values.iter().all(|value| bound_arg_grouped(value, group_keys))
        }
        BoundScalarArg::Between {
            expr, low, high, ..
        } => {
            bound_arg_grouped(expr, group_keys)
                && bound_arg_grouped(low, group_keys)
                && bound_arg_grouped(high, group_keys)
        }
        BoundScalarArg::Aggregate { .. } | BoundScalarArg::Subquery(_) => true,
    }
}

fn bound_arg_contains_aggregate(arg: &BoundScalarArg) -> bool {
    match arg {
        BoundScalarArg::Aggregate { .. } => true,
        BoundScalarArg::Column { .. } | BoundScalarArg::Literal(_) | BoundScalarArg::Subquery(_) => false,
        BoundScalarArg::Scalar { args, .. } => args.iter().any(bound_arg_contains_aggregate),
        BoundScalarArg::Binary { left, right, .. }
        | BoundScalarArg::Compare { left, right, .. }
        | BoundScalarArg::LogicalAnd(left, right)
        | BoundScalarArg::LogicalOr(left, right) => {
            bound_arg_contains_aggregate(left) || bound_arg_contains_aggregate(right)
        }
        BoundScalarArg::Neg(expr)
        | BoundScalarArg::Cast { expr, .. }
        | BoundScalarArg::Collate { expr, .. }
        | BoundScalarArg::LogicalNot(expr)
        | BoundScalarArg::IsNull { expr, .. }
        | BoundScalarArg::IsBool { expr, .. } => bound_arg_contains_aggregate(expr),
        BoundScalarArg::Like { expr, pattern, .. } => {
            bound_arg_contains_aggregate(expr) || bound_arg_contains_aggregate(pattern)
        }
        BoundScalarArg::InList { expr, values, .. } => {
            bound_arg_contains_aggregate(expr)
                || values.iter().any(bound_arg_contains_aggregate)
        }
        BoundScalarArg::Between {
            expr, low, high, ..
        } => {
            bound_arg_contains_aggregate(expr)
                || bound_arg_contains_aggregate(low)
                || bound_arg_contains_aggregate(high)
        }
        BoundScalarArg::Case {
            operand,
            whens,
            else_expr,
        } => {
            operand.as_deref().is_some_and(bound_arg_contains_aggregate)
                || whens.iter().any(|(c, r)| {
                    bound_arg_contains_aggregate(c) || bound_arg_contains_aggregate(r)
                })
                || else_expr.as_deref().is_some_and(bound_arg_contains_aggregate)
        }
    }
}

fn push_agg_spec(out: &mut Vec<AggSpec>, spec: AggSpec) {
    if !out.contains(&spec) {
        out.push(spec);
    }
}

fn collect_bound_aggregates(arg: &BoundScalarArg, out: &mut Vec<AggSpec>) {
    match arg {
        BoundScalarArg::Aggregate { func, args } => {
            let spec = AggSpec {
                kind: *func,
                args: args.clone(),
            };
            push_agg_spec(out, spec);
            for inner in args {
                collect_bound_aggregates(inner, out);
            }
        }
        BoundScalarArg::Column { .. } | BoundScalarArg::Literal(_) | BoundScalarArg::Subquery(_) => {}
        BoundScalarArg::Scalar { args, .. } => {
            for arg in args {
                collect_bound_aggregates(arg, out);
            }
        }
        BoundScalarArg::Binary { left, right, .. }
        | BoundScalarArg::Compare { left, right, .. }
        | BoundScalarArg::LogicalAnd(left, right)
        | BoundScalarArg::LogicalOr(left, right) => {
            collect_bound_aggregates(left, out);
            collect_bound_aggregates(right, out);
        }
        BoundScalarArg::Neg(expr)
        | BoundScalarArg::Cast { expr, .. }
        | BoundScalarArg::Collate { expr, .. }
        | BoundScalarArg::LogicalNot(expr)
        | BoundScalarArg::IsNull { expr, .. }
        | BoundScalarArg::IsBool { expr, .. } => collect_bound_aggregates(expr, out),
        BoundScalarArg::Like { expr, pattern, .. } => {
            collect_bound_aggregates(expr, out);
            collect_bound_aggregates(pattern, out);
        }
        BoundScalarArg::InList { expr, values, .. } => {
            collect_bound_aggregates(expr, out);
            for value in values {
                collect_bound_aggregates(value, out);
            }
        }
        BoundScalarArg::Between {
            expr, low, high, ..
        } => {
            collect_bound_aggregates(expr, out);
            collect_bound_aggregates(low, out);
            collect_bound_aggregates(high, out);
        }
        BoundScalarArg::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(expr) = operand {
                collect_bound_aggregates(expr, out);
            }
            for (cond, result) in whens {
                collect_bound_aggregates(cond, out);
                collect_bound_aggregates(result, out);
            }
            if let Some(expr) = else_expr {
                collect_bound_aggregates(expr, out);
            }
        }
    }
}


#[derive(Debug, Clone, PartialEq)]
struct AggSpec {
    kind: AggKind,
    args: Vec<BoundScalarArg>,
}

fn resolve_agg_spec(
    func: &WindowFunc,
    columns: &[JoinedColumn],
) -> Result<AggSpec, SchemaError> {
    let kind = match func {
        WindowFunc::CountStar => AggKind::CountStar,
        WindowFunc::Count(_) => AggKind::Count,
        WindowFunc::Sum(_) => AggKind::Sum,
        WindowFunc::Min(_) => AggKind::Min,
        WindowFunc::Max(_) => AggKind::Max,
        WindowFunc::Avg(_) => AggKind::Avg,
        WindowFunc::RowNumber | WindowFunc::Rank => {
            return Err(SchemaError::ParseError(
                "row_number/rank are not aggregate functions".to_string(),
            ))
        }
    };
    let args = match func.arg() {
        Some(arg) => {
            let idx = resolve_joined_column(columns, arg)?;
            vec![BoundScalarArg::Column {
                idx,
                collation: columns[idx].collation,
            }]
        }
        None => Vec::new(),
    };
    Ok(AggSpec { kind, args })
}

#[derive(Debug, Clone)]
enum AggAcc {
    CountStar(i64),
    Count(i64),
    CountDistinct(BTreeSet<Vec<Value>>),
    Sum {
        count: usize,
        all_int: bool,
        int_sum: i64,
        float_sum: f64,
    },
    Min(Option<Value>),
    Max(Option<Value>),
    Avg {
        count: usize,
        sum: f64,
    },
}

impl AggAcc {
    fn new(spec: &AggSpec) -> Self {
        match spec.kind {
            AggKind::CountStar => AggAcc::CountStar(0),
            AggKind::Count => AggAcc::Count(0),
            AggKind::CountDistinct => AggAcc::CountDistinct(BTreeSet::new()),
            AggKind::Sum => AggAcc::Sum {
                count: 0,
                all_int: true,
                int_sum: 0,
                float_sum: 0.0,
            },
            AggKind::Min => AggAcc::Min(None),
            AggKind::Max => AggAcc::Max(None),
            AggKind::Avg => AggAcc::Avg {
                count: 0,
                sum: 0.0,
            },
        }
    }

    fn update_values(&mut self, values: &[Value], collation: TextCollation) {
        match self {
            AggAcc::CountStar(count) => *count += 1,
            AggAcc::Count(count) => {
                if values.first().is_some_and(|value| !value.is_null()) {
                    *count += 1;
                }
            }
            AggAcc::CountDistinct(seen) => {
                if !values.is_empty() && values.iter().all(|value| !value.is_null()) {
                    seen.insert(values.to_vec());
                }
            }
            AggAcc::Sum {
                count,
                all_int,
                int_sum,
                float_sum,
            } => {
                if let Some(value) = values.first() {
                    match value {
                        Value::Null => {}
                        Value::Int(x) => {
                            *count += 1;
                            *int_sum += *x;
                            *float_sum += *x as f64;
                        }
                        Value::Float(x) => {
                            *count += 1;
                            *all_int = false;
                            *float_sum += *x;
                        }
                        _ => {
                            *count += 1;
                            *all_int = false;
                        }
                    }
                }
            }
            AggAcc::Min(best) => {
                if let Some(value) = values.first() {
                    if !value.is_null() {
                        match best {
                            None => *best = Some(value.clone()),
                            Some(current) => {
                                if cmp_values_collated(value, current, collation)
                                    == Ordering::Less
                                {
                                    *best = Some(value.clone());
                                }
                            }
                        }
                    }
                }
            }
            AggAcc::Max(best) => {
                if let Some(value) = values.first() {
                    if !value.is_null() {
                        match best {
                            None => *best = Some(value.clone()),
                            Some(current) => {
                                if cmp_values_collated(value, current, collation)
                                    == Ordering::Greater
                                {
                                    *best = Some(value.clone());
                                }
                            }
                        }
                    }
                }
            }
            AggAcc::Avg { count, sum } => {
                if let Some(value) = values.first() {
                    match value {
                        Value::Int(x) => {
                            *count += 1;
                            *sum += *x as f64;
                        }
                        Value::Float(x) => {
                            *count += 1;
                            *sum += *x;
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    fn finish(&self) -> Value {
        match self {
            AggAcc::CountStar(count) | AggAcc::Count(count) => Value::Int(*count),
            AggAcc::CountDistinct(seen) => Value::Int(seen.len() as i64),
            AggAcc::Sum {
                count,
                all_int,
                int_sum,
                float_sum,
            } => {
                if *count == 0 {
                    Value::Null
                } else if *all_int {
                    Value::Int(*int_sum)
                } else {
                    Value::Float(*float_sum)
                }
            }
            AggAcc::Min(best) | AggAcc::Max(best) => {
                best.clone().unwrap_or(Value::Null)
            }
            AggAcc::Avg { count, sum } => {
                if *count == 0 {
                    Value::Null
                } else {
                    Value::Float(*sum / *count as f64)
                }
            }
        }
    }
}

struct GroupData {
    rep: Vec<Value>,
    accs: Vec<AggAcc>,
}

impl GroupData {
    fn new(rep: &[Value], specs: &[AggSpec]) -> Self {
        Self {
            rep: rep.to_vec(),
            accs: specs.iter().map(AggAcc::new).collect(),
        }
    }

    fn update(
        &mut self,
        row: &[Value],
        specs: &[AggSpec],
        funcs: &BTreeMap<String, FunctionDef>,
    ) -> Result<(), SchemaError> {
        for (acc, spec) in self.accs.iter_mut().zip(specs) {
            let mut values = Vec::with_capacity(spec.args.len());
            for arg in &spec.args {
                let value = eval_scalar_expr(arg, row, funcs, 0)?;
                if spec.kind == AggKind::CountDistinct {
                    let collation = expression_collation(arg);
                    values.push(collation_key_value(value, collation));
                } else {
                    values.push(value);
                }
            }
            let collation = spec
                .args
                .first()
                .map(expression_collation)
                .unwrap_or(TextCollation::Binary);
            acc.update_values(&values, collation);
        }
        Ok(())
    }

    fn finish(&self) -> Vec<Value> {
        self.accs.iter().map(AggAcc::finish).collect()
    }
}

enum GroupedRowInput<'a> {
    Rows(&'a [Vec<Value>]),
    ProjectedScan {
        schema: &'a TableSchema,
        selected: &'a [usize],
    },
}

enum GroupTable {
    Global {
        group: GroupData,
        seen: bool,
    },
    Int {
        col_idx: usize,
        map: BTreeMap<Option<i64>, GroupData>,
        fallback: Option<BTreeMap<Value, GroupData>>,
    },
    Single {
        col_idx: usize,
        collation: TextCollation,
        map: BTreeMap<Value, GroupData>,
    },
    Multi {
        map: BTreeMap<Vec<Value>, GroupData>,
    },
}

impl GroupTable {
    fn new(
        group_keys: &[BoundGroupKey],
        columns: &[JoinedColumn],
        specs: &[AggSpec],
    ) -> Self {
        if group_keys.is_empty() {
            return GroupTable::Global {
                group: GroupData::new(&[], specs),
                seen: false,
            };
        }
        if let [BoundGroupKey::Column(col_idx, collation)] = group_keys {
            let col_idx = *col_idx;
            if columns[col_idx].col_type == ColumnType::Int {
                return GroupTable::Int {
                    col_idx,
                    map: BTreeMap::new(),
                    fallback: None,
                };
            }
            return GroupTable::Single {
                col_idx,
                collation: *collation,
                map: BTreeMap::new(),
            };
        }
        GroupTable::Multi {
            map: BTreeMap::new(),
        }
    }

    fn update(
        &mut self,
        row: &[Value],
        group_keys: &[BoundGroupKey],
        funcs: &BTreeMap<String, FunctionDef>,
        specs: &[AggSpec],
    ) -> Result<(), SchemaError> {
        match self {
            GroupTable::Global { group, seen } => {
                if !*seen {
                    group.rep = row.to_vec();
                    *seen = true;
                }
                group.update(row, specs, funcs)?;
            }
            GroupTable::Int {
                col_idx,
                map,
                fallback,
            } => {
                if let Some(map) = fallback.as_mut() {
                    let key = &row[*col_idx];
                    if let Some(group) = map.get_mut(key) {
                        group.update(row, specs, funcs)?;
                    } else {
                        let mut group = GroupData::new(row, specs);
                        group.update(row, specs, funcs)?;
                        map.insert(key.clone(), group);
                    }
                    return Ok(());
                }
                let key = match &row[*col_idx] {
                    Value::Null => None,
                    Value::Int(v) => Some(*v),
                    other => {
                        let mut migrated: BTreeMap<Value, GroupData> =
                            std::mem::take(map)
                                .into_iter()
                                .map(|(key, group)| {
                                    let key = match key {
                                        None => Value::Null,
                                        Some(v) => Value::Int(v),
                                    };
                                    (key, group)
                                })
                                .collect();
                        if let Some(group) = migrated.get_mut(other) {
                            group.update(row, specs, funcs)?;
                        } else {
                            let mut group = GroupData::new(row, specs);
                            group.update(row, specs, funcs)?;
                            migrated.insert(other.clone(), group);
                        }
                        *fallback = Some(migrated);
                        return Ok(());
                    }
                };
                if let Some(group) = map.get_mut(&key) {
                    group.update(row, specs, funcs)?;
                } else {
                    let mut group = GroupData::new(row, specs);
                    group.update(row, specs, funcs)?;
                    map.insert(key, group);
                }
            }
            GroupTable::Single {
                col_idx,
                collation,
                map,
            } => {
                let key = collation_key_value(row[*col_idx].clone(), *collation);
                if let Some(group) = map.get_mut(&key) {
                    group.update(row, specs, funcs)?;
                } else {
                    let mut group = GroupData::new(row, specs);
                    group.update(row, specs, funcs)?;
                    map.insert(key, group);
                }
            }
            GroupTable::Multi { map } => {
                let mut key = Vec::with_capacity(group_keys.len());
                for group_key in group_keys {
                    key.push(group_key.eval(row, funcs)?);
                }
                let group = map
                    .entry(key)
                    .or_insert_with(|| GroupData::new(row, specs));
                group.update(row, specs, funcs)?;
            }
        }
        Ok(())
    }

    fn finish(self) -> Vec<GroupData> {
        match self {
            GroupTable::Global { group, .. } => vec![group],
            GroupTable::Int { map, fallback, .. } => match fallback {
                Some(map) => map.into_values().collect(),
                None => map.into_values().collect(),
            },
            GroupTable::Single { map, .. } => map.into_values().collect(),
            GroupTable::Multi { map } => map.into_values().collect(),
        }
    }
}

fn scalar_arg_type(
    arg: &BoundScalarArg,
    columns: &[JoinedColumn],
    funcs: &BTreeMap<String, FunctionDef>,
) -> Option<ColumnType> {
    match arg {
        BoundScalarArg::Column { idx, .. } => Some(columns[*idx].col_type),
        BoundScalarArg::Literal(value) => match value {
            Value::Null => None,
            Value::Int(_) => Some(ColumnType::Int),
            Value::Float(_) => Some(ColumnType::Float),
            Value::Bool(_) => Some(ColumnType::Bool),
            Value::Text(_) => Some(ColumnType::Text),
            Value::Blob(_) => Some(ColumnType::Blob),
            Value::Date(_) => Some(ColumnType::Date),
            Value::Timestamp(_) => Some(ColumnType::Timestamp),
            Value::TimestampTz(_) => Some(ColumnType::TimestampTz),
            Value::Uuid(_) => Some(ColumnType::Uuid),
            Value::Jsonb(_) => Some(ColumnType::Jsonb),
            Value::Array(_) => Some(ColumnType::Array),
            Value::Inet(_) => Some(ColumnType::Inet),
        },
        BoundScalarArg::Scalar { func, args } => {
            scalar_output_type(func, args, columns, funcs).ok()
        }
        BoundScalarArg::Binary { left, right, .. } => {
            let lt = scalar_arg_type(left, columns, funcs);
            let rt = scalar_arg_type(right, columns, funcs);
            match (lt, rt) {
                (Some(ColumnType::Float), _) | (_, Some(ColumnType::Float)) => {
                    Some(ColumnType::Float)
                }
                (Some(ColumnType::Int), _) | (_, Some(ColumnType::Int)) => Some(ColumnType::Int),
                (Some(other), _) => Some(other),
                (None, Some(other)) => Some(other),
                (None, None) => None,
            }
        }
        BoundScalarArg::Neg(expr) => scalar_arg_type(expr, columns, funcs),
        BoundScalarArg::Cast { target, .. } => Some(*target),
        BoundScalarArg::Collate { expr, .. } => scalar_arg_type(expr, columns, funcs),
        BoundScalarArg::Case {
            whens, else_expr, ..
        } => {
            let mut combined = None;
            let mut add = |ty: Option<ColumnType>| {
                let Some(ty) = ty else { return };
                combined = Some(match combined {
                    None => ty,
                    Some(cur) if cur == ty => cur,
                    Some(ColumnType::Int) | Some(ColumnType::Float)
                        if matches!(ty, ColumnType::Int | ColumnType::Float) =>
                    {
                        ColumnType::Float
                    }
                    Some(cur) => cur,
                });
            };
            for (_, result) in whens {
                add(scalar_arg_type(result, columns, funcs));
            }
            if let Some(expr) = else_expr {
                add(scalar_arg_type(expr, columns, funcs));
            }
            combined
        }
        BoundScalarArg::Subquery(_) => None,
        BoundScalarArg::Aggregate { func, args } => match func {
            AggKind::CountStar | AggKind::Count | AggKind::CountDistinct => Some(ColumnType::Int),
            AggKind::Avg => Some(ColumnType::Float),
            AggKind::Sum | AggKind::Min | AggKind::Max => args
                .first()
                .and_then(|arg| scalar_arg_type(arg, columns, funcs)),
        },
        BoundScalarArg::Compare { .. }
        | BoundScalarArg::LogicalAnd(..)
        | BoundScalarArg::LogicalOr(..)
        | BoundScalarArg::LogicalNot(..)
        | BoundScalarArg::IsNull { .. }
        | BoundScalarArg::IsBool { .. }
        | BoundScalarArg::Like { .. }
        | BoundScalarArg::InList { .. }
        | BoundScalarArg::Between { .. } => Some(ColumnType::Bool),
    }
}

fn scalar_arg_contains_aggregate(arg: &ScalarArg) -> bool {
    match arg {
        ScalarArg::Aggregate { .. } => true,
        ScalarArg::Column(_) | ScalarArg::Literal(_) | ScalarArg::Param(_) => false,
        ScalarArg::Subquery(_) => false,
        ScalarArg::Scalar { args, .. } => args.iter().any(scalar_arg_contains_aggregate),
        ScalarArg::Binary { left, right, .. } | ScalarArg::Compare { left, right, .. } => {
            scalar_arg_contains_aggregate(left) || scalar_arg_contains_aggregate(right)
        }
        ScalarArg::LogicalAnd(left, right) | ScalarArg::LogicalOr(left, right) => {
            scalar_arg_contains_aggregate(left) || scalar_arg_contains_aggregate(right)
        }
        ScalarArg::Neg(expr)
        | ScalarArg::Cast { expr, .. }
        | ScalarArg::Collate { expr, .. }
        | ScalarArg::LogicalNot(expr)
        | ScalarArg::IsNull { expr, .. }
        | ScalarArg::IsBool { expr, .. } => scalar_arg_contains_aggregate(expr),
        ScalarArg::Like { expr, pattern, .. } => {
            scalar_arg_contains_aggregate(expr) || scalar_arg_contains_aggregate(pattern)
        }
        ScalarArg::InList { expr, values, .. } => {
            scalar_arg_contains_aggregate(expr)
                || values.iter().any(scalar_arg_contains_aggregate)
        }
        ScalarArg::Between {
            expr, low, high, ..
        } => {
            scalar_arg_contains_aggregate(expr)
                || scalar_arg_contains_aggregate(low)
                || scalar_arg_contains_aggregate(high)
        }
        ScalarArg::Case {
            operand,
            whens,
            else_expr,
        } => {
            operand
                .as_deref()
                .is_some_and(scalar_arg_contains_aggregate)
                || whens.iter().any(|(c, r)| {
                    scalar_arg_contains_aggregate(c) || scalar_arg_contains_aggregate(r)
                })
                || else_expr
                    .as_deref()
                    .is_some_and(scalar_arg_contains_aggregate)
        }
    }
}

fn scalar_arg_contains_subquery(arg: &ScalarArg) -> bool {
    match arg {
        ScalarArg::Subquery(_) => true,
        ScalarArg::Column(_) | ScalarArg::Literal(_) | ScalarArg::Param(_) => false,
        ScalarArg::Scalar { args, .. } => args.iter().any(scalar_arg_contains_subquery),
        ScalarArg::Aggregate { args, .. } => {
            args.iter().any(scalar_arg_contains_subquery)
        }
        ScalarArg::Binary { left, right, .. } | ScalarArg::Compare { left, right, .. } => {
            scalar_arg_contains_subquery(left) || scalar_arg_contains_subquery(right)
        }
        ScalarArg::LogicalAnd(left, right) | ScalarArg::LogicalOr(left, right) => {
            scalar_arg_contains_subquery(left) || scalar_arg_contains_subquery(right)
        }
        ScalarArg::Neg(expr)
        | ScalarArg::Cast { expr, .. }
        | ScalarArg::Collate { expr, .. }
        | ScalarArg::LogicalNot(expr)
        | ScalarArg::IsNull { expr, .. }
        | ScalarArg::IsBool { expr, .. } => scalar_arg_contains_subquery(expr),
        ScalarArg::Like { expr, pattern, .. } => {
            scalar_arg_contains_subquery(expr) || scalar_arg_contains_subquery(pattern)
        }
        ScalarArg::InList { expr, values, .. } => {
            scalar_arg_contains_subquery(expr)
                || values.iter().any(scalar_arg_contains_subquery)
        }
        ScalarArg::Between {
            expr, low, high, ..
        } => {
            scalar_arg_contains_subquery(expr)
                || scalar_arg_contains_subquery(low)
                || scalar_arg_contains_subquery(high)
        }
        ScalarArg::Case {
            operand,
            whens,
            else_expr,
        } => {
            operand.as_deref().is_some_and(scalar_arg_contains_subquery)
                || whens.iter().any(|(c, r)| {
                    scalar_arg_contains_subquery(c) || scalar_arg_contains_subquery(r)
                })
                || else_expr.as_deref().is_some_and(scalar_arg_contains_subquery)
        }
    }
}

fn select_item_has_subquery(item: &SelectItem) -> bool {
    match item {
        SelectItem::Scalar { args, .. } => args.iter().any(scalar_arg_contains_subquery),
        SelectItem::Expr { expr, .. } => scalar_arg_contains_subquery(expr),
        SelectItem::Column { .. }
        | SelectItem::Aggregate { .. }
        | SelectItem::Window { .. } => false,
    }
}

fn projection_has_subquery(projection: &Projection) -> bool {
    match projection {
        Projection::Items(items) => items.iter().any(select_item_has_subquery),
        _ => false,
    }
}

fn key_expr_has_subquery(key: &KeyExpr) -> bool {
    match key {
        KeyExpr::Scalar { args, .. } => args.iter().any(scalar_arg_contains_subquery),
        KeyExpr::Expr(expr) => scalar_arg_contains_subquery(expr),
        KeyExpr::Column(_) | KeyExpr::Ordinal(_) => false,
    }
}

fn having_pred_has_subquery(pred: &HavingPred) -> bool {
    match pred {
        HavingPred::ExprBool { expr } => scalar_arg_contains_subquery(expr),
        HavingPred::Cmp { .. }
        | HavingPred::AggCmp { .. }
        | HavingPred::IsNull { .. }
        | HavingPred::AggIsNull { .. }
        | HavingPred::Like { .. } => false,
    }
}

fn scalar_arg_resolvable(arg: &ScalarArg, columns: &[JoinedColumn]) -> bool {
    match arg {
        ScalarArg::Column(name) => resolve_joined_column(columns, name).is_ok(),
        ScalarArg::Literal(_) => true,
        ScalarArg::Param(_) => false,
        ScalarArg::Scalar { args, .. } => args.iter().all(|a| scalar_arg_resolvable(a, columns)),
        ScalarArg::Binary { left, right, .. } => {
            scalar_arg_resolvable(left, columns) && scalar_arg_resolvable(right, columns)
        }
        ScalarArg::Neg(expr)
        | ScalarArg::Cast { expr, .. }
        | ScalarArg::Collate { expr, .. } => scalar_arg_resolvable(expr, columns),
        ScalarArg::Case {
            operand,
            whens,
            else_expr,
        } => {
            operand
                .as_ref()
                .is_none_or(|expr| scalar_arg_resolvable(expr, columns))
                && whens.iter().all(|(cond, result)| {
                    scalar_arg_resolvable(cond, columns)
                        && scalar_arg_resolvable(result, columns)
                })
                && else_expr
                    .as_ref()
                    .is_none_or(|expr| scalar_arg_resolvable(expr, columns))
        }
        ScalarArg::Compare { left, right, .. } => {
            scalar_arg_resolvable(left, columns) && scalar_arg_resolvable(right, columns)
        }
        ScalarArg::LogicalAnd(left, right) | ScalarArg::LogicalOr(left, right) => {
            scalar_arg_resolvable(left, columns) && scalar_arg_resolvable(right, columns)
        }
        ScalarArg::LogicalNot(expr)
        | ScalarArg::IsNull { expr, .. }
        | ScalarArg::IsBool { expr, .. } => scalar_arg_resolvable(expr, columns),
        ScalarArg::Like { expr, pattern, .. } => {
            scalar_arg_resolvable(expr, columns) && scalar_arg_resolvable(pattern, columns)
        }
        ScalarArg::InList { expr, values, .. } => {
            scalar_arg_resolvable(expr, columns)
                && values.iter().all(|value| scalar_arg_resolvable(value, columns))
        }
        ScalarArg::Between {
            expr, low, high, ..
        } => {
            scalar_arg_resolvable(expr, columns)
                && scalar_arg_resolvable(low, columns)
                && scalar_arg_resolvable(high, columns)
        }
        ScalarArg::Aggregate { args, .. } => {
            args.iter().all(|arg| scalar_arg_resolvable(arg, columns))
        }
        ScalarArg::Subquery(_) => false,
    }
}

fn scalar_args_resolvable(args: &[ScalarArg], columns: &[JoinedColumn]) -> bool {
    args.iter().all(|arg| scalar_arg_resolvable(arg, columns))
}

fn bind_scalar_arg_with(
    arg: &ScalarArg,
    bind_column: &mut dyn FnMut(&str) -> Result<BoundScalarArg, SchemaError>,
    bind_param: &mut dyn FnMut(usize) -> Result<BoundScalarArg, SchemaError>,
) -> Result<BoundScalarArg, SchemaError> {
    match arg {
        ScalarArg::Column(name) => bind_column(name),
        ScalarArg::Literal(value) => Ok(BoundScalarArg::Literal(value.clone())),
        ScalarArg::Param(n) => bind_param(*n),
        ScalarArg::Scalar { func, args } => Ok(BoundScalarArg::Scalar {
            func: func.clone(),
            args: args
                .iter()
                .map(|arg| bind_scalar_arg_with(arg, &mut *bind_column, &mut *bind_param))
                .collect::<Result<Vec<_>, _>>()?,
        }),
        ScalarArg::Binary { op, left, right } => Ok(BoundScalarArg::Binary {
            op: *op,
            left: Box::new(bind_scalar_arg_with(
                left,
                &mut *bind_column,
                &mut *bind_param,
            )?),
            right: Box::new(bind_scalar_arg_with(
                right,
                &mut *bind_column,
                &mut *bind_param,
            )?),
        }),
        ScalarArg::Neg(expr) => Ok(BoundScalarArg::Neg(Box::new(bind_scalar_arg_with(
            expr,
            &mut *bind_column,
            &mut *bind_param,
        )?))),
        ScalarArg::Cast { expr, target } => Ok(BoundScalarArg::Cast {
            expr: Box::new(bind_scalar_arg_with(
                expr,
                &mut *bind_column,
                &mut *bind_param,
            )?),
            target: *target,
        }),
        ScalarArg::Collate { expr, collation } => Ok(BoundScalarArg::Collate {
            expr: Box::new(bind_scalar_arg_with(
                expr,
                &mut *bind_column,
                &mut *bind_param,
            )?),
            collation: *collation,
        }),
        ScalarArg::Case {
            operand,
            whens,
            else_expr,
        } => {
            let operand = match operand {
                Some(expr) => Some(Box::new(bind_scalar_arg_with(
                    expr,
                    &mut *bind_column,
                    &mut *bind_param,
                )?)),
                None => None,
            };
            let mut bound_whens = Vec::with_capacity(whens.len());
            for (cond, result) in whens {
                bound_whens.push((
                    bind_scalar_arg_with(cond, &mut *bind_column, &mut *bind_param)?,
                    bind_scalar_arg_with(result, &mut *bind_column, &mut *bind_param)?,
                ));
            }
            let else_expr = match else_expr {
                Some(expr) => Some(Box::new(bind_scalar_arg_with(
                    expr,
                    &mut *bind_column,
                    &mut *bind_param,
                )?)),
                None => None,
            };
            Ok(BoundScalarArg::Case {
                operand,
                whens: bound_whens,
                else_expr,
            })
        }
        ScalarArg::Compare { left, op, right } => Ok(BoundScalarArg::Compare {
            left: Box::new(bind_scalar_arg_with(
                left,
                &mut *bind_column,
                &mut *bind_param,
            )?),
            op: *op,
            right: Box::new(bind_scalar_arg_with(
                right,
                &mut *bind_column,
                &mut *bind_param,
            )?),
        }),
        ScalarArg::LogicalAnd(left, right) => Ok(BoundScalarArg::LogicalAnd(
            Box::new(bind_scalar_arg_with(
                left,
                &mut *bind_column,
                &mut *bind_param,
            )?),
            Box::new(bind_scalar_arg_with(
                right,
                &mut *bind_column,
                &mut *bind_param,
            )?),
        )),
        ScalarArg::LogicalOr(left, right) => Ok(BoundScalarArg::LogicalOr(
            Box::new(bind_scalar_arg_with(
                left,
                &mut *bind_column,
                &mut *bind_param,
            )?),
            Box::new(bind_scalar_arg_with(
                right,
                &mut *bind_column,
                &mut *bind_param,
            )?),
        )),
        ScalarArg::LogicalNot(expr) => Ok(BoundScalarArg::LogicalNot(Box::new(
            bind_scalar_arg_with(expr, &mut *bind_column, &mut *bind_param)?,
        ))),
        ScalarArg::IsNull { expr, negated } => Ok(BoundScalarArg::IsNull {
            expr: Box::new(bind_scalar_arg_with(
                expr,
                &mut *bind_column,
                &mut *bind_param,
            )?),
            negated: *negated,
        }),
        ScalarArg::IsBool {
            expr,
            value,
            negated,
        } => Ok(BoundScalarArg::IsBool {
            expr: Box::new(bind_scalar_arg_with(
                expr,
                &mut *bind_column,
                &mut *bind_param,
            )?),
            value: *value,
            negated: *negated,
        }),
        ScalarArg::Like {
            expr,
            pattern,
            case_insensitive,
            negated,
        } => Ok(BoundScalarArg::Like {
            expr: Box::new(bind_scalar_arg_with(
                expr,
                &mut *bind_column,
                &mut *bind_param,
            )?),
            pattern: Box::new(bind_scalar_arg_with(
                pattern,
                &mut *bind_column,
                &mut *bind_param,
            )?),
            case_insensitive: *case_insensitive,
            negated: *negated,
        }),
        ScalarArg::InList {
            expr,
            values,
            negated,
        } => Ok(BoundScalarArg::InList {
            expr: Box::new(bind_scalar_arg_with(
                expr,
                &mut *bind_column,
                &mut *bind_param,
            )?),
            values: values
                .iter()
                .map(|value| bind_scalar_arg_with(value, &mut *bind_column, &mut *bind_param))
                .collect::<Result<Vec<_>, _>>()?,
            negated: *negated,
        }),
        ScalarArg::Between {
            expr,
            low,
            high,
            negated,
        } => Ok(BoundScalarArg::Between {
            expr: Box::new(bind_scalar_arg_with(
                expr,
                &mut *bind_column,
                &mut *bind_param,
            )?),
            low: Box::new(bind_scalar_arg_with(
                low,
                &mut *bind_column,
                &mut *bind_param,
            )?),
            high: Box::new(bind_scalar_arg_with(
                high,
                &mut *bind_column,
                &mut *bind_param,
            )?),
            negated: *negated,
        }),
        ScalarArg::Aggregate { func, args } => Ok(BoundScalarArg::Aggregate {
            func: *func,
            args: args
                .iter()
                .map(|arg| bind_scalar_arg_with(arg, &mut *bind_column, &mut *bind_param))
                .collect::<Result<Vec<_>, _>>()?,
        }),
        ScalarArg::Subquery(stmt) => Ok(BoundScalarArg::Subquery(stmt.clone())),
    }
}

fn bind_scalar_args_schema(
    args: &[ScalarArg],
    schema: &TableSchema,
) -> Result<Vec<BoundScalarArg>, SchemaError> {
    let mut bind_column = |name: &str| {
        let idx = schema
            .column_index(name)
            .ok_or_else(|| SchemaError::ColumnNotFound(name.to_string()))?;
        Ok(BoundScalarArg::Column {
            idx,
            collation: schema.columns[idx].collation,
        })
    };
    let mut bind_param = |n: usize| {
        Err(SchemaError::ParseError(format!(
            "parameter placeholder ${n} is only allowed in function bodies"
        )))
    };
    args.iter()
        .map(|arg| bind_scalar_arg_with(arg, &mut bind_column, &mut bind_param))
        .collect()
}

fn bind_scalar_args(
    args: &[ScalarArg],
    columns: &[JoinedColumn],
) -> Result<Vec<BoundScalarArg>, SchemaError> {
    let mut bind_column = |name: &str| {
        let idx = resolve_joined_column(columns, name)?;
        Ok(BoundScalarArg::Column {
            idx,
            collation: columns[idx].collation,
        })
    };
    let mut bind_param = |n: usize| {
        Err(SchemaError::ParseError(format!(
            "parameter placeholder ${n} is only allowed in function bodies"
        )))
    };
    args.iter()
        .map(|arg| bind_scalar_arg_with(arg, &mut bind_column, &mut bind_param))
        .collect()
}

fn bind_scalar_checked(
    func: &ScalarFunc,
    args: &[ScalarArg],
    columns: &[JoinedColumn],
    funcs: &BTreeMap<String, FunctionDef>,
) -> Result<Vec<BoundScalarArg>, SchemaError> {
    let bound = bind_scalar_args(args, columns)?;
    scalar_output_type(func, &bound, columns, funcs)?;
    Ok(bound)
}

fn validate_scalar_arg_node(
    arg: &BoundScalarArg,
    columns: &[JoinedColumn],
    funcs: &BTreeMap<String, FunctionDef>,
) -> Result<(), SchemaError> {
    match arg {
        BoundScalarArg::Column { .. } | BoundScalarArg::Literal(_) => Ok(()),
        BoundScalarArg::Scalar { func, args } => {
            validate_scalar_arg_types(func, args, columns, funcs)
        }
        BoundScalarArg::Binary { left, right, .. } => {
            validate_scalar_arg_node(left, columns, funcs)?;
            validate_scalar_arg_node(right, columns, funcs)?;
            ensure_numeric_type("arithmetic operand", scalar_arg_type(left, columns, funcs))?;
            ensure_numeric_type("arithmetic operand", scalar_arg_type(right, columns, funcs))?;
            Ok(())
        }
        BoundScalarArg::Neg(expr) => {
            validate_scalar_arg_node(expr, columns, funcs)?;
            ensure_numeric_type("unary '-' operand", scalar_arg_type(expr, columns, funcs))
        }
        BoundScalarArg::Cast { expr, .. }
        | BoundScalarArg::Collate { expr, .. } => validate_scalar_arg_node(expr, columns, funcs),
        BoundScalarArg::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(expr) = operand {
                validate_scalar_arg_node(expr, columns, funcs)?;
            }
            if whens.is_empty() {
                return Err(SchemaError::ParseError(
                    "CASE expression requires at least one WHEN".to_string(),
                ));
            }
            let mut result_type: Option<ColumnType> = None;
            let mut merge_result_type = |ty: Option<ColumnType>| -> Result<(), SchemaError> {
                let Some(ty) = ty else { return Ok(()) };
                match result_type {
                    None => result_type = Some(ty),
                    Some(cur) if cur == ty => {}
                    Some(cur)
                        if matches!(cur, ColumnType::Int | ColumnType::Float)
                            && matches!(ty, ColumnType::Int | ColumnType::Float) =>
                    {
                        result_type = Some(ColumnType::Float);
                    }
                    Some(cur) => {
                        return Err(SchemaError::TypeMismatch {
                            expected: cur,
                            got: format!("{ty:?}"),
                        })
                    }
                }
                Ok(())
            };
            for (cond, result) in whens {
                validate_scalar_arg_node(cond, columns, funcs)?;
                validate_scalar_arg_node(result, columns, funcs)?;
                let cond_ty = scalar_arg_type(cond, columns, funcs);
                if let Some(op_expr) = operand {
                    let op_ty = scalar_arg_type(op_expr, columns, funcs);
                    ensure_comparable_types(op_ty, cond_ty)?;
                } else {
                    ensure_bool_type("CASE WHEN condition", cond_ty)?;
                }
                merge_result_type(scalar_arg_type(result, columns, funcs))?;
            }
            if let Some(expr) = else_expr {
                validate_scalar_arg_node(expr, columns, funcs)?;
                merge_result_type(scalar_arg_type(expr, columns, funcs))?;
            }
            Ok(())
        }
        BoundScalarArg::Compare { left, right, .. } => {
            validate_scalar_arg_node(left, columns, funcs)?;
            validate_scalar_arg_node(right, columns, funcs)?;
            ensure_comparable_types(
                scalar_arg_type(left, columns, funcs),
                scalar_arg_type(right, columns, funcs),
            )
        }
        BoundScalarArg::LogicalAnd(left, right) | BoundScalarArg::LogicalOr(left, right) => {
            validate_scalar_arg_node(left, columns, funcs)?;
            validate_scalar_arg_node(right, columns, funcs)?;
            ensure_bool_type("logical operand", scalar_arg_type(left, columns, funcs))?;
            ensure_bool_type("logical operand", scalar_arg_type(right, columns, funcs))
        }
        BoundScalarArg::LogicalNot(expr) => {
            validate_scalar_arg_node(expr, columns, funcs)?;
            ensure_bool_type("NOT operand", scalar_arg_type(expr, columns, funcs))
        }
        BoundScalarArg::IsNull { expr, .. } => validate_scalar_arg_node(expr, columns, funcs),
        BoundScalarArg::IsBool { expr, .. } => {
            validate_scalar_arg_node(expr, columns, funcs)?;
            ensure_bool_type("IS TRUE/FALSE operand", scalar_arg_type(expr, columns, funcs))
        }
        BoundScalarArg::Like { expr, pattern, .. } => {
            validate_scalar_arg_node(expr, columns, funcs)?;
            validate_scalar_arg_node(pattern, columns, funcs)?;
            ensure_text_type("LIKE operand", scalar_arg_type(expr, columns, funcs))?;
            ensure_text_type("LIKE pattern", scalar_arg_type(pattern, columns, funcs))
        }
        BoundScalarArg::InList { expr, values, .. } => {
            validate_scalar_arg_node(expr, columns, funcs)?;
            if values.is_empty() {
                return Err(SchemaError::ParseError(
                    "IN list must not be empty".to_string(),
                ));
            }
            let expr_ty = scalar_arg_type(expr, columns, funcs);
            for value in values {
                validate_scalar_arg_node(value, columns, funcs)?;
                ensure_comparable_types(expr_ty, scalar_arg_type(value, columns, funcs))?;
            }
            Ok(())
        }
        BoundScalarArg::Between {
            expr, low, high, ..
        } => {
            validate_scalar_arg_node(expr, columns, funcs)?;
            validate_scalar_arg_node(low, columns, funcs)?;
            validate_scalar_arg_node(high, columns, funcs)?;
            let expr_ty = scalar_arg_type(expr, columns, funcs);
            ensure_comparable_types(expr_ty, scalar_arg_type(low, columns, funcs))?;
            ensure_comparable_types(expr_ty, scalar_arg_type(high, columns, funcs))
        }
        BoundScalarArg::Subquery(_) => Ok(()),
        BoundScalarArg::Aggregate { func, args } => match func {
            AggKind::CountStar => {
                if !args.is_empty() {
                    return Err(SchemaError::ParseError(
                        "COUNT(*) does not take an argument".to_string(),
                    ));
                }
                Ok(())
            }
            AggKind::CountDistinct => {
                if args.is_empty() {
                    return Err(SchemaError::ParseError(
                        "COUNT(DISTINCT ...) requires at least one argument".to_string(),
                    ));
                }
                for arg in args {
                    if bound_arg_contains_aggregate(arg) {
                        return Err(SchemaError::ParseError(
                            "aggregate function calls cannot be nested".to_string(),
                        ));
                    }
                    validate_scalar_arg_node(arg, columns, funcs)?;
                }
                Ok(())
            }
            AggKind::Count | AggKind::Sum | AggKind::Min | AggKind::Max | AggKind::Avg => {
                if args.len() != 1 {
                    return Err(SchemaError::ParseError(format!(
                        "{}() requires exactly one argument",
                        func.name()
                    )));
                }
                let arg = &args[0];
                if bound_arg_contains_aggregate(arg) {
                    return Err(SchemaError::ParseError(
                        "aggregate function calls cannot be nested".to_string(),
                    ));
                }
                validate_scalar_arg_node(arg, columns, funcs)?;
                if matches!(func, AggKind::Sum | AggKind::Avg) {
                    if let Some(ty) = scalar_arg_type(arg, columns, funcs) {
                        if !matches!(ty, ColumnType::Int | ColumnType::Float) {
                            return Err(SchemaError::TypeMismatch {
                                expected: ColumnType::Float,
                                got: format!("{ty:?}"),
                            });
                        }
                    }
                }
                Ok(())
            }
        },
    }
}

fn ensure_numeric_type(label: &str, ty: Option<ColumnType>) -> Result<(), SchemaError> {
    if let Some(ty) = ty {
        if !matches!(ty, ColumnType::Int | ColumnType::Float) {
            return Err(SchemaError::TypeMismatch {
                expected: ColumnType::Float,
                got: format!("{label}: {ty:?}"),
            });
        }
    }
    Ok(())
}

fn ensure_bool_type(label: &str, ty: Option<ColumnType>) -> Result<(), SchemaError> {
    if let Some(ty) = ty {
        if ty != ColumnType::Bool {
            return Err(SchemaError::TypeMismatch {
                expected: ColumnType::Bool,
                got: format!("{label}: {ty:?}"),
            });
        }
    }
    Ok(())
}

fn ensure_text_type(label: &str, ty: Option<ColumnType>) -> Result<(), SchemaError> {
    if let Some(ty) = ty {
        if ty != ColumnType::Text {
            return Err(SchemaError::TypeMismatch {
                expected: ColumnType::Text,
                got: format!("{label}: {ty:?}"),
            });
        }
    }
    Ok(())
}

fn ensure_comparable_types(
    left: Option<ColumnType>,
    right: Option<ColumnType>,
) -> Result<(), SchemaError> {
    if let (Some(left), Some(right)) = (left, right) {
        let compatible = left == right
            || matches!(
                (left, right),
                (ColumnType::Int, ColumnType::Float) | (ColumnType::Float, ColumnType::Int)
            );
        if !compatible {
            return Err(SchemaError::TypeMismatch {
                expected: left,
                got: format!("{right:?}"),
            });
        }
    }
    Ok(())
}

fn validate_user_call(
    name: &str,
    args: &[BoundScalarArg],
    columns: &[JoinedColumn],
    funcs: &BTreeMap<String, FunctionDef>,
) -> Result<FunctionDef, SchemaError> {
    let def = funcs.get(name).cloned().ok_or_else(|| {
        SchemaError::ParseError(format!("unknown function '{name}'"))
    })?;
    if args.len() != def.params.len() {
        return Err(SchemaError::ParseError(format!(
            "function '{name}' expects {} argument(s), got {}",
            def.params.len(),
            args.len()
        )));
    }
    for (arg, (_, expected)) in args.iter().zip(&def.params) {
        if let Some(actual) = scalar_arg_type(arg, columns, funcs) {
            let compatible = actual == *expected
                || matches!((actual, *expected), (ColumnType::Int, ColumnType::Float));
            if !compatible {
                return Err(SchemaError::TypeMismatch {
                    expected: *expected,
                    got: format!("{actual:?}"),
                });
            }
        }
    }
    Ok(def)
}

fn validate_scalar_arg_types(
    func: &ScalarFunc,
    args: &[BoundScalarArg],
    columns: &[JoinedColumn],
    funcs: &BTreeMap<String, FunctionDef>,
) -> Result<(), SchemaError> {
    for arg in args {
        validate_scalar_arg_node(arg, columns, funcs)?;
    }
    if let ScalarFunc::User(name) = func {
        validate_user_call(name, args, columns, funcs)?;
        return Ok(());
    }
    match func {
        ScalarFunc::Lower | ScalarFunc::Upper => {
            if let Some(ty) = scalar_arg_type(&args[0], columns, funcs) {
                if ty != ColumnType::Text {
                    return Err(SchemaError::TypeMismatch {
                        expected: ColumnType::Text,
                        got: format!("{ty:?}"),
                    });
                }
            }
        }
        ScalarFunc::Length => {
            if let Some(ty) = scalar_arg_type(&args[0], columns, funcs) {
                if !matches!(ty, ColumnType::Text | ColumnType::Blob) {
                    return Err(SchemaError::TypeMismatch {
                        expected: ColumnType::Text,
                        got: format!("{ty:?}"),
                    });
                }
            }
        }
        ScalarFunc::Abs | ScalarFunc::Round => {
            if let Some(ty) = scalar_arg_type(&args[0], columns, funcs) {
                if !matches!(ty, ColumnType::Int | ColumnType::Float) {
                    return Err(SchemaError::TypeMismatch {
                        expected: ColumnType::Float,
                        got: format!("{ty:?}"),
                    });
                }
            }
        }
        ScalarFunc::Coalesce => {}
        ScalarFunc::Concat => {
            for arg in args {
                if let Some(ty) = scalar_arg_type(arg, columns, funcs) {
                    if ty != ColumnType::Text {
                        return Err(SchemaError::TypeMismatch {
                            expected: ColumnType::Text,
                            got: format!("{ty:?}"),
                        });
                    }
                }
            }
        }
        ScalarFunc::Substr => {
            if let Some(ty) = scalar_arg_type(&args[0], columns, funcs) {
                if ty != ColumnType::Text {
                    return Err(SchemaError::TypeMismatch {
                        expected: ColumnType::Text,
                        got: format!("{ty:?}"),
                    });
                }
            }
            for arg in &args[1..] {
                if let Some(ty) = scalar_arg_type(arg, columns, funcs) {
                    if ty != ColumnType::Int {
                        return Err(SchemaError::TypeMismatch {
                            expected: ColumnType::Int,
                            got: format!("{ty:?}"),
                        });
                    }
                }
            }
        }
        ScalarFunc::Trim | ScalarFunc::Ltrim | ScalarFunc::Rtrim => {
            for arg in args {
                if let Some(ty) = scalar_arg_type(arg, columns, funcs) {
                    if ty != ColumnType::Text {
                        return Err(SchemaError::TypeMismatch {
                            expected: ColumnType::Text,
                            got: format!("{ty:?}"),
                        });
                    }
                }
            }
        }
        ScalarFunc::JsonbGet | ScalarFunc::JsonbGetText => {
            if let Some(ty) = scalar_arg_type(&args[0], columns, funcs) {
                if ty != ColumnType::Jsonb {
                    return Err(SchemaError::TypeMismatch {
                        expected: ColumnType::Jsonb,
                        got: format!("{ty:?}"),
                    });
                }
            }
            if let Some(ty) = scalar_arg_type(&args[1], columns, funcs) {
                if !matches!(ty, ColumnType::Text | ColumnType::Int) {
                    return Err(SchemaError::TypeMismatch {
                        expected: ColumnType::Text,
                        got: format!("{ty:?}"),
                    });
                }
            }
        }
        ScalarFunc::JsonbPath | ScalarFunc::JsonbPathText => {
            if let Some(ty) = scalar_arg_type(&args[0], columns, funcs) {
                if ty != ColumnType::Jsonb {
                    return Err(SchemaError::TypeMismatch {
                        expected: ColumnType::Jsonb,
                        got: format!("{ty:?}"),
                    });
                }
            }
            if let Some(ty) = scalar_arg_type(&args[1], columns, funcs) {
                if ty != ColumnType::Text {
                    return Err(SchemaError::TypeMismatch {
                        expected: ColumnType::Text,
                        got: format!("{ty:?}"),
                    });
                }
            }
        }
        ScalarFunc::JsonbContains => {
            let left = scalar_arg_type(&args[0], columns, funcs);
            let right = scalar_arg_type(&args[1], columns, funcs);
            if left == Some(ColumnType::Array) {
                if let Some(ty) = right {
                    if ty != ColumnType::Array {
                        return Err(SchemaError::TypeMismatch {
                            expected: ColumnType::Array,
                            got: format!("{ty:?}"),
                        });
                    }
                }
            } else {
                if let Some(ty) = left {
                    if ty != ColumnType::Jsonb {
                        return Err(SchemaError::TypeMismatch {
                            expected: ColumnType::Jsonb,
                            got: format!("{ty:?}"),
                        });
                    }
                }
                if let Some(ty) = right {
                    if !matches!(ty, ColumnType::Jsonb | ColumnType::Text) {
                        return Err(SchemaError::TypeMismatch {
                            expected: ColumnType::Jsonb,
                            got: format!("{ty:?}"),
                        });
                    }
                }
            }
        }
        ScalarFunc::JsonbExists => {
            if let Some(ty) = scalar_arg_type(&args[0], columns, funcs) {
                if ty != ColumnType::Jsonb {
                    return Err(SchemaError::TypeMismatch {
                        expected: ColumnType::Jsonb,
                        got: format!("{ty:?}"),
                    });
                }
            }
            if let Some(ty) = scalar_arg_type(&args[1], columns, funcs) {
                if ty != ColumnType::Text {
                    return Err(SchemaError::TypeMismatch {
                        expected: ColumnType::Text,
                        got: format!("{ty:?}"),
                    });
                }
            }
        }
        ScalarFunc::Now | ScalarFunc::GenRandomUuid | ScalarFunc::MakeArray => {}
        ScalarFunc::User(_) => unreachable!(),
    }
    Ok(())
}

fn scalar_output_type(
    func: &ScalarFunc,
    args: &[BoundScalarArg],
    columns: &[JoinedColumn],
    funcs: &BTreeMap<String, FunctionDef>,
) -> Result<ColumnType, SchemaError> {
    validate_scalar_arg_types(func, args, columns, funcs)?;
    match func {
        ScalarFunc::Lower | ScalarFunc::Upper | ScalarFunc::Length => Ok(match func {
            ScalarFunc::Length => ColumnType::Int,
            _ => ColumnType::Text,
        }),
        ScalarFunc::Abs | ScalarFunc::Round => {
            let ty = scalar_arg_type(&args[0], columns, funcs).unwrap_or(ColumnType::Float);
            if !matches!(ty, ColumnType::Int | ColumnType::Float) {
                return Err(SchemaError::TypeMismatch {
                    expected: ColumnType::Float,
                    got: format!("{ty:?}"),
                });
            }
            Ok(ty)
        }
        ScalarFunc::Coalesce => Ok(args
            .iter()
            .find_map(|arg| scalar_arg_type(arg, columns, funcs))
            .unwrap_or(ColumnType::Text)),
        ScalarFunc::Concat
        | ScalarFunc::Substr
        | ScalarFunc::Trim
        | ScalarFunc::Ltrim
        | ScalarFunc::Rtrim
        | ScalarFunc::JsonbGetText
        | ScalarFunc::JsonbPathText => Ok(ColumnType::Text),
        ScalarFunc::JsonbGet | ScalarFunc::JsonbPath => Ok(ColumnType::Jsonb),
        ScalarFunc::JsonbContains | ScalarFunc::JsonbExists => Ok(ColumnType::Bool),
        ScalarFunc::Now => Ok(ColumnType::TimestampTz),
        ScalarFunc::GenRandomUuid => Ok(ColumnType::Uuid),
        ScalarFunc::MakeArray => Ok(ColumnType::Array),
        ScalarFunc::User(name) => Ok(funcs
            .get(name)
            .ok_or_else(|| SchemaError::ParseError(format!("unknown function '{name}'")))?
            .return_type),
    }
}

fn bound_scalar_output_type(
    arg: &BoundScalarArg,
    columns: &[JoinedColumn],
    funcs: &BTreeMap<String, FunctionDef>,
) -> Result<ColumnType, SchemaError> {
    validate_scalar_arg_node(arg, columns, funcs)?;
    let ty = scalar_arg_type(arg, columns, funcs);
    match arg {
        BoundScalarArg::Binary { .. } | BoundScalarArg::Neg(_) => {
            Ok(ty.unwrap_or(ColumnType::Int))
        }
        BoundScalarArg::Case { .. } => Ok(ty.unwrap_or(ColumnType::Text)),
        other => Ok(ty.unwrap_or(match other {
            BoundScalarArg::Literal(Value::Null) => ColumnType::Text,
            _ => ColumnType::Text,
        })),
    }
}

const MAX_UDF_DEPTH: usize = 32;

#[derive(Debug, Clone)]
enum ProcStmt {
    Declare {
        name: String,
        col_type: ColumnType,
        default: Option<ScalarArg>,
    },
    Assign {
        name: String,
        expr: ScalarArg,
    },
    If {
        cond: ScalarArg,
        then_body: Vec<ProcStmt>,
        else_body: Vec<ProcStmt>,
    },
    While {
        cond: ScalarArg,
        body: Vec<ProcStmt>,
    },
    Return(ScalarArg),
    Raise(String),
}

fn is_procedural_body(body: &str) -> bool {
    body.trim_start()
        .split_whitespace()
        .next()
        .is_some_and(|w| w.eq_ignore_ascii_case("begin"))
}

fn parse_proc_body(body: &str) -> Result<Vec<ProcStmt>, SchemaError> {
    let tokens = tokenize(body)?;
    let mut parser = Parser {
        tokens: &tokens,
        pos: 0,
    };
    parser.expect_kw("begin")?;
    let stmts = parse_proc_stmts(&mut parser, &["end"])?;
    parser.expect_kw("end")?;
    if parser.eat(&Token::Semicolon) {
        // optional trailing semicolon after END
    }
    if parser.peek().is_some() {
        return Err(SchemaError::ParseError(format!(
            "unexpected token after procedural body END: {:?}",
            parser.peek()
        )));
    }
    Ok(stmts)
}

fn parse_proc_stmts(
    parser: &mut Parser,
    stops: &[&str],
) -> Result<Vec<ProcStmt>, SchemaError> {
    let mut out = Vec::new();
    loop {
        match parser.peek() {
            None => break,
            Some(Token::Semicolon) => {
                parser.pos += 1;
                continue;
            }
            Some(Token::Ident(word)) if stops.iter().any(|s| *s == word) => break,
            _ => {}
        }
        out.push(parse_proc_stmt(parser)?);
    }
    Ok(out)
}

fn parse_proc_stmt(parser: &mut Parser) -> Result<ProcStmt, SchemaError> {
    if parser.eat_ident("declare") {
        let name = parser.expect_ident()?;
        let col_type = parser.parse_type_name()?;
        let default = if parser.eat_ident("default") || parser.eat(&Token::Eq) {
            Some(parser.parse_scalar_arg()?)
        } else {
            None
        };
        parser.expect(&Token::Semicolon)?;
        return Ok(ProcStmt::Declare {
            name,
            col_type,
            default,
        });
    }
    if parser.eat_ident("set") {
        let name = parser.expect_ident()?;
        parser.expect(&Token::Eq)?;
        let expr = parser.parse_scalar_arg()?;
        parser.expect(&Token::Semicolon)?;
        return Ok(ProcStmt::Assign { name, expr });
    }
    if parser.eat_ident("if") {
        let cond = parser.parse_scalar_arg()?;
        parser.expect_kw("then")?;
        let then_body = parse_proc_stmts(parser, &["else", "end"])?;
        let else_body = if parser.eat_ident("else") {
            parse_proc_stmts(parser, &["end"])?
        } else {
            Vec::new()
        };
        parser.expect_kw("end")?;
        parser.expect_kw("if")?;
        let _ = parser.eat(&Token::Semicolon);
        return Ok(ProcStmt::If {
            cond,
            then_body,
            else_body,
        });
    }
    if parser.eat_ident("while") {
        let cond = parser.parse_scalar_arg()?;
        parser.expect_kw("do")?;
        let body = parse_proc_stmts(parser, &["end"])?;
        parser.expect_kw("end")?;
        parser.expect_kw("while")?;
        let _ = parser.eat(&Token::Semicolon);
        return Ok(ProcStmt::While { cond, body });
    }
    if parser.eat_ident("return") {
        let expr = parser.parse_scalar_arg()?;
        parser.expect(&Token::Semicolon)?;
        return Ok(ProcStmt::Return(expr));
    }
    if parser.eat_ident("raise") {
        let _ = parser.eat_ident("exception");
        let msg = match parser.next() {
            Some(Token::Str(msg)) => msg.clone(),
            other => {
                return Err(SchemaError::ParseError(format!(
                    "expected RAISE message string, got {other:?}"
                )))
            }
        };
        parser.expect(&Token::Semicolon)?;
        return Ok(ProcStmt::Raise(msg));
    }
    Err(SchemaError::ParseError(format!(
        "expected DECLARE, SET, IF, WHILE, RETURN, or RAISE in procedure body, got {:?}",
        parser.peek()
    )))
}

fn validate_proc_stmt(
    stmt: &ProcStmt,
    def: &FunctionDef,
    locals: &mut Vec<(String, ColumnType)>,
) -> Result<(), SchemaError> {
    let allowed_def = FunctionDef {
        name: def.name.clone(),
        params: def
            .params
            .iter()
            .cloned()
            .chain(locals.iter().cloned())
            .collect(),
        return_type: def.return_type,
        body: def.body.clone(),
    };
    match stmt {
        ProcStmt::Declare {
            name,
            col_type,
            default,
        } => {
            if let Some(expr) = default {
                validate_body_params(expr, &allowed_def)?;
            }
            if locals.iter().any(|(n, _)| n == name) {
                return Err(SchemaError::ParseError(format!(
                    "duplicate local variable '{name}' in function '{}'",
                    def.name
                )));
            }
            locals.push((name.clone(), *col_type));
        }
        ProcStmt::Assign { name, expr } => {
            if !locals.iter().any(|(n, _)| n == name) {
                return Err(SchemaError::ParseError(format!(
                    "SET references undeclared variable '{name}' in function '{}'",
                    def.name
                )));
            }
            validate_body_params(expr, &allowed_def)?;
        }
        ProcStmt::If {
            cond,
            then_body,
            else_body,
        } => {
            validate_body_params(cond, &allowed_def)?;
            let mut then_locals = locals.clone();
            for s in then_body {
                validate_proc_stmt(s, def, &mut then_locals)?;
            }
            let mut else_locals = locals.clone();
            for s in else_body {
                validate_proc_stmt(s, def, &mut else_locals)?;
            }
        }
        ProcStmt::While { cond, body } => {
            validate_body_params(cond, &allowed_def)?;
            let mut body_locals = locals.clone();
            for s in body {
                validate_proc_stmt(s, def, &mut body_locals)?;
            }
        }
        ProcStmt::Return(expr) => validate_body_params(expr, &allowed_def)?,
        ProcStmt::Raise(_) => {}
    }
    Ok(())
}

fn validate_proc_body(stmts: &[ProcStmt], def: &FunctionDef) -> Result<(), SchemaError> {
    let mut locals = Vec::new();
    for stmt in stmts {
        validate_proc_stmt(stmt, def, &mut locals)?;
    }
    Ok(())
}

fn parse_body_expression(body: &str) -> Result<ScalarArg, SchemaError> {
    let tokens = tokenize(body)?;
    let mut parser = Parser {
        tokens: &tokens,
        pos: 0,
    };
    let expr = parser.parse_scalar_arg()?;
    if parser.peek().is_some() {
        return Err(SchemaError::ParseError(format!(
            "function body must be a single scalar expression, got {:?}",
            parser.peek()
        )));
    }
    Ok(expr)
}

fn validate_body_params(arg: &ScalarArg, def: &FunctionDef) -> Result<(), SchemaError> {
    match arg {
        ScalarArg::Literal(_) => Ok(()),
        ScalarArg::Param(n) => {
            if *n == 0 || *n > def.params.len() {
                return Err(SchemaError::ParseError(format!(
                    "placeholder ${n} is out of range for function '{}' with {} argument(s)",
                    def.name,
                    def.params.len()
                )));
            }
            Ok(())
        }
        ScalarArg::Column(name) => {
            if def.params.iter().any(|(p, _)| p == name) {
                Ok(())
            } else {
                Err(SchemaError::ParseError(format!(
                    "function body references unknown parameter '{name}' on '{}'",
                    def.name
                )))
            }
        }
        ScalarArg::Scalar { args, .. } => {
            for a in args {
                validate_body_params(a, def)?;
            }
            Ok(())
        }
        ScalarArg::Binary { left, right, .. } | ScalarArg::Compare { left, right, .. } => {
            validate_body_params(left, def)?;
            validate_body_params(right, def)
        }
        ScalarArg::LogicalAnd(left, right) | ScalarArg::LogicalOr(left, right) => {
            validate_body_params(left, def)?;
            validate_body_params(right, def)
        }
        ScalarArg::Neg(expr)
        | ScalarArg::Cast { expr, .. }
        | ScalarArg::Collate { expr, .. }
        | ScalarArg::LogicalNot(expr)
        | ScalarArg::IsNull { expr, .. }
        | ScalarArg::IsBool { expr, .. } => validate_body_params(expr, def),
        ScalarArg::Like { expr, pattern, .. } => {
            validate_body_params(expr, def)?;
            validate_body_params(pattern, def)
        }
        ScalarArg::InList { expr, values, .. } => {
            validate_body_params(expr, def)?;
            for v in values {
                validate_body_params(v, def)?;
            }
            Ok(())
        }
        ScalarArg::Between {
            expr, low, high, ..
        } => {
            validate_body_params(expr, def)?;
            validate_body_params(low, def)?;
            validate_body_params(high, def)
        }
        ScalarArg::Aggregate { .. } => Err(SchemaError::ParseError(
            "aggregate functions are not allowed in function bodies".to_string(),
        )),
        ScalarArg::Subquery(_) => Err(SchemaError::ParseError(
            "subqueries are not allowed in function bodies".to_string(),
        )),
        ScalarArg::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(expr) = operand {
                validate_body_params(expr, def)?;
            }
            for (cond, result) in whens {
                validate_body_params(cond, def)?;
                validate_body_params(result, def)?;
            }
            if let Some(expr) = else_expr {
                validate_body_params(expr, def)?;
            }
            Ok(())
        }
    }
}

/// UDF body grammar: a single deterministic scalar expression built from
/// positional placeholders `$1..$n` (or named parameters), literals, nested
/// built-in scalar function calls, arithmetic/CASE/CAST expressions, and calls
/// to other registered UDFs. Bodies cannot reference table columns.
pub(crate) fn validate_function_def(def: &FunctionDef) -> Result<(), SchemaError> {
    if is_procedural_body(&def.body) {
        let stmts = parse_proc_body(&def.body)?;
        validate_proc_body(&stmts, def)?;
    } else {
        let expr = parse_body_expression(&def.body)?;
        validate_body_params(&expr, def)?;
    }
    Ok(())
}

fn bind_body_expr(
    arg: &ScalarArg,
    def: &FunctionDef,
    values: &[Value],
) -> Result<BoundScalarArg, SchemaError> {
    let mut bind_column = |name: &str| {
        let idx = def
            .params
            .iter()
            .position(|(p, _)| p == name)
            .ok_or_else(|| {
                SchemaError::ParseError(format!(
                    "unknown parameter '{name}' in function '{}'",
                    def.name
                ))
            })?;
        Ok(BoundScalarArg::Literal(values[idx].clone()))
    };
    let mut bind_param = |n: usize| {
        if n == 0 || n > values.len() {
            return Err(SchemaError::ParseError(format!(
                "placeholder ${n} is out of range for function '{}'",
                def.name
            )));
        }
        Ok(BoundScalarArg::Literal(values[n - 1].clone()))
    };
    bind_scalar_arg_with(arg, &mut bind_column, &mut bind_param)
}

fn eval_proc_expr(
    expr: &ScalarArg,
    def: &FunctionDef,
    values: &[Value],
    locals: &[(String, ColumnType, Value)],
    funcs: &BTreeMap<String, FunctionDef>,
    depth: usize,
) -> Result<Value, SchemaError> {
    let row: Vec<Value> = locals.iter().map(|(_, _, v)| v.clone()).collect();
    let mut bind_column = |name: &str| {
        if let Some(idx) = def.params.iter().position(|(p, _)| p == name) {
            return Ok(BoundScalarArg::Literal(values[idx].clone()));
        }
        if let Some(pos) = locals.iter().position(|(n, _, _)| n == name) {
            return Ok(BoundScalarArg::Column {
                idx: pos,
                collation: TextCollation::Binary,
            });
        }
        Err(SchemaError::ParseError(format!(
            "unknown parameter or variable '{name}' in function '{}'",
            def.name
        )))
    };
    let mut bind_param = |n: usize| {
        if n == 0 || n > values.len() {
            return Err(SchemaError::ParseError(format!(
                "placeholder ${n} is out of range for function '{}'",
                def.name
            )));
        }
        Ok(BoundScalarArg::Literal(values[n - 1].clone()))
    };
    let bound = bind_scalar_arg_with(expr, &mut bind_column, &mut bind_param)?;
    eval_scalar_expr(&bound, &row, funcs, depth)
}

fn proc_condition(
    expr: &ScalarArg,
    def: &FunctionDef,
    values: &[Value],
    locals: &[(String, ColumnType, Value)],
    funcs: &BTreeMap<String, FunctionDef>,
    depth: usize,
) -> Result<Option<bool>, SchemaError> {
    match eval_proc_expr(expr, def, values, locals, funcs, depth)? {
        Value::Null => Ok(None),
        Value::Bool(b) => Ok(Some(b)),
        other => Err(SchemaError::TypeMismatch {
            expected: ColumnType::Bool,
            got: format!("{other:?}"),
        }),
    }
}

fn eval_proc_stmts(
    stmts: &[ProcStmt],
    def: &FunctionDef,
    values: &[Value],
    locals: &mut Vec<(String, ColumnType, Value)>,
    funcs: &BTreeMap<String, FunctionDef>,
    depth: usize,
) -> Result<Option<Value>, SchemaError> {
    for stmt in stmts {
        match stmt {
            ProcStmt::Declare {
                name,
                col_type,
                default,
            } => {
                let init = match default {
                    Some(expr) => eval_proc_expr(expr, def, values, locals, funcs, depth)?
                        .coerce_for_column(*col_type)?,
                    None => Value::Null,
                };
                locals.push((name.clone(), *col_type, init));
            }
            ProcStmt::Assign { name, expr } => {
                let value = eval_proc_expr(expr, def, values, locals, funcs, depth)?;
                let Some((_, col_type, slot)) = locals.iter_mut().find(|(n, _, _)| n == name)
                else {
                    return Err(SchemaError::ParseError(format!(
                        "assignment to undeclared variable '{name}'"
                    )));
                };
                *slot = value.coerce_for_column(*col_type)?;
            }
            ProcStmt::If {
                cond,
                then_body,
                else_body,
            } => {
                let branch = if proc_condition(cond, def, values, locals, funcs, depth)? == Some(true)
                {
                    then_body
                } else {
                    else_body
                };
                let mut branch_locals = locals.clone();
                if let Some(value) =
                    eval_proc_stmts(branch, def, values, &mut branch_locals, funcs, depth)?
                {
                    *locals = branch_locals;
                    return Ok(Some(value));
                }
                // Propagate declarations/assignments from executed branch.
                *locals = branch_locals;
            }
            ProcStmt::While { cond, body } => {
                let mut iterations = 0usize;
                loop {
                    if proc_condition(cond, def, values, locals, funcs, depth)? != Some(true) {
                        break;
                    }
                    iterations += 1;
                    if iterations > 10_000 {
                        return Err(SchemaError::ParseError(format!(
                            "WHILE loop in function '{}' exceeded 10000 iterations",
                            def.name
                        )));
                    }
                    let mut loop_locals = locals.clone();
                    if let Some(value) =
                        eval_proc_stmts(body, def, values, &mut loop_locals, funcs, depth)?
                    {
                        *locals = loop_locals;
                        return Ok(Some(value));
                    }
                    *locals = loop_locals;
                }
            }
            ProcStmt::Return(expr) => {
                return Ok(Some(eval_proc_expr(
                    expr, def, values, locals, funcs, depth,
                )?));
            }
            ProcStmt::Raise(msg) => {
                return Err(SchemaError::ParseError(format!("RAISE: {msg}")));
            }
        }
    }
    Ok(None)
}

trait ScalarSubqueryEvaluator {
    fn eval_scalar_subquery(
        &self,
        stmt: &Stmt,
        current_row: &[Value],
    ) -> Result<Value, SchemaError>;
}

struct ScalarSubqueryCtx<'a, E: Environment> {
    engine: &'a TableEngine<E>,
    columns: &'a [JoinedColumn],
    ctes: &'a BTreeMap<String, CteTable>,
    filters: &'a [RowFilter],
}

impl<E: Environment> ScalarSubqueryEvaluator for ScalarSubqueryCtx<'_, E> {
    fn eval_scalar_subquery(
        &self,
        stmt: &Stmt,
        current_row: &[Value],
    ) -> Result<Value, SchemaError> {
        let outer = Some((self.columns, current_row));
        let (columns, rows) =
            self.engine
                .eval_subquery(stmt, self.ctes, outer, self.filters)?;
        if columns.len() != 1 {
            return Err(SchemaError::ParseError(
                "scalar subquery must return exactly one column".to_string(),
            ));
        }
        if rows.len() > 1 {
            return Err(SchemaError::ParseError(
                "scalar subquery returned more than one row".to_string(),
            ));
        }
        Ok(rows
            .first()
            .map(|row| row[0].clone())
            .unwrap_or(Value::Null))
    }
}

fn eval_scalar_expr(
    arg: &BoundScalarArg,
    row: &[Value],
    funcs: &BTreeMap<String, FunctionDef>,
    depth: usize,
) -> Result<Value, SchemaError> {
    eval_scalar_expr_inner(arg, row, funcs, depth, None, None)
}

fn eval_scalar_expr_with_subquery(
    arg: &BoundScalarArg,
    row: &[Value],
    funcs: &BTreeMap<String, FunctionDef>,
    depth: usize,
    subq: &dyn ScalarSubqueryEvaluator,
) -> Result<Value, SchemaError> {
    eval_scalar_expr_inner(arg, row, funcs, depth, None, Some(subq))
}

fn eval_scalar_expr_grouped_with_subquery(
    arg: &BoundScalarArg,
    row: &[Value],
    funcs: &BTreeMap<String, FunctionDef>,
    depth: usize,
    specs: &[AggSpec],
    results: &[Value],
    subq: &dyn ScalarSubqueryEvaluator,
) -> Result<Value, SchemaError> {
    eval_scalar_expr_inner(
        arg,
        row,
        funcs,
        depth,
        Some((specs, results)),
        Some(subq),
    )
}

fn eval_scalar_expr_inner(
    arg: &BoundScalarArg,
    row: &[Value],
    funcs: &BTreeMap<String, FunctionDef>,
    depth: usize,
    aggs: Option<(&[AggSpec], &[Value])>,
    subq: Option<&dyn ScalarSubqueryEvaluator>,
) -> Result<Value, SchemaError> {

    match arg {
        BoundScalarArg::Column { idx, .. } => Ok(row[*idx].clone()),
        BoundScalarArg::Literal(value) => Ok(value.clone()),
        BoundScalarArg::Scalar { func, args } => eval_scalar_with_context(func, args, row, funcs, depth, aggs, subq),
        BoundScalarArg::Binary { op, left, right } => {
            let left = eval_scalar_expr_inner(left, row, funcs, depth, aggs, subq)?;
            let right = eval_scalar_expr_inner(right, row, funcs, depth, aggs, subq)?;
            eval_arith(*op, &left, &right)
        }
        BoundScalarArg::Neg(expr) => {
            let value = eval_scalar_expr_inner(expr, row, funcs, depth, aggs, subq)?;
            match value {
                Value::Null => Ok(Value::Null),
                Value::Int(v) => v
                    .checked_neg()
                    .map(Value::Int)
                    .ok_or_else(|| SchemaError::ParseError("integer overflow in unary '-'".to_string())),
                Value::Float(v) => Ok(Value::Float(-v)),
                other => Err(SchemaError::TypeMismatch {
                    expected: ColumnType::Float,
                    got: format!("{other:?}"),
                }),
            }
        }
        BoundScalarArg::Cast { expr, target } => {
            let value = eval_scalar_expr_inner(expr, row, funcs, depth, aggs, subq)?;
            cast_value(&value, *target)
        }
        BoundScalarArg::Collate { expr, .. } => {
            eval_scalar_expr_inner(expr, row, funcs, depth, aggs, subq)
        }
        BoundScalarArg::Case {
            operand,
            whens,
            else_expr,
        } => {
            let operand_value = match operand {
                Some(expr) => Some(eval_scalar_expr_inner(expr, row, funcs, depth, aggs, subq)?),
                None => None,
            };
            for (cond, result) in whens {
                let matched = if let Some(operand_value) = &operand_value {
                    let cond_value = eval_scalar_expr_inner(cond, row, funcs, depth, aggs, subq)?;
                    let collation = match operand.as_deref() {
                        Some(operand) => comparison_collation(operand, cond),
                        None => expression_collation(cond),
                    };
                    !operand_value.is_null()
                        && !cond_value.is_null()
                        && cmp_values_collated(operand_value, &cond_value, collation)
                            == Ordering::Equal
                } else {
                    let cond_value = eval_scalar_expr_inner(cond, row, funcs, depth, aggs, subq)?;
                    match cond_value {
                        Value::Null => false,
                        Value::Bool(true) => true,
                        Value::Bool(false) => false,
                        other => {
                            return Err(SchemaError::TypeMismatch {
                                expected: ColumnType::Bool,
                                got: format!("{other:?}"),
                            })
                        }
                    }
                };
                if matched {
                    return eval_scalar_expr_inner(result, row, funcs, depth, aggs, subq);
                }
            }
            match else_expr {
                Some(expr) => eval_scalar_expr_inner(expr, row, funcs, depth, aggs, subq),
                None => Ok(Value::Null),
            }
        }
        BoundScalarArg::Compare { left, op, right } => {
            let collation = comparison_collation(left, right);
            let left = eval_scalar_expr_inner(left, row, funcs, depth, aggs, subq)?;
            let right = eval_scalar_expr_inner(right, row, funcs, depth, aggs, subq)?;
            if left.is_null() || right.is_null() {
                Ok(Value::Null)
            } else {
                Ok(Value::Bool(op_matches(
                    op,
                    cmp_values_collated(&left, &right, collation),
                )))
            }
        }
        BoundScalarArg::LogicalAnd(left, right) => {
            let left = eval_scalar_expr_inner(left, row, funcs, depth, aggs, subq)?;
            let lt = value_to_tribool(&left)?;
            if lt == TriBool::False {
                return Ok(Value::Bool(false));
            }
            let right = eval_scalar_expr_inner(right, row, funcs, depth, aggs, subq)?;
            let rt = value_to_tribool(&right)?;
            Ok(tribool_to_value(lt.and(rt)))
        }
        BoundScalarArg::LogicalOr(left, right) => {
            let left = eval_scalar_expr_inner(left, row, funcs, depth, aggs, subq)?;
            let lt = value_to_tribool(&left)?;
            if lt == TriBool::True {
                return Ok(Value::Bool(true));
            }
            let right = eval_scalar_expr_inner(right, row, funcs, depth, aggs, subq)?;
            let rt = value_to_tribool(&right)?;
            Ok(tribool_to_value(lt.or(rt)))
        }
        BoundScalarArg::LogicalNot(expr) => {
            let value = eval_scalar_expr_inner(expr, row, funcs, depth, aggs, subq)?;
            Ok(tribool_to_value(value_to_tribool(&value)?.not()))
        }
        BoundScalarArg::IsNull { expr, negated } => {
            let value = eval_scalar_expr_inner(expr, row, funcs, depth, aggs, subq)?;
            let is_null = value.is_null();
            Ok(Value::Bool(if *negated { !is_null } else { is_null }))
        }
        BoundScalarArg::IsBool {
            expr,
            value,
            negated,
        } => {
            let actual = eval_scalar_expr_inner(expr, row, funcs, depth, aggs, subq)?;
            let matched = match actual {
                Value::Bool(b) => b == *value,
                Value::Null => false,
                other => {
                    return Err(SchemaError::TypeMismatch {
                        expected: ColumnType::Bool,
                        got: format!("{other:?}"),
                    })
                }
            };
            Ok(Value::Bool(if *negated { !matched } else { matched }))
        }
        BoundScalarArg::Like {
            expr,
            pattern,
            case_insensitive,
            negated,
        } => {
            let value = eval_scalar_expr_inner(expr, row, funcs, depth, aggs, subq)?;
            let pattern = eval_scalar_expr_inner(pattern, row, funcs, depth, aggs, subq)?;
            if value.is_null() || pattern.is_null() {
                return Ok(Value::Null);
            }
            let (Value::Text(text), Value::Text(pattern)) = (value, pattern) else {
                return Err(SchemaError::TypeMismatch {
                    expected: ColumnType::Text,
                    got: "non-text LIKE operand".to_string(),
                });
            };
            let matched = like_match(&text, &pattern, *case_insensitive);
            Ok(Value::Bool(if *negated { !matched } else { matched }))
        }
        BoundScalarArg::InList {
            expr,
            values,
            negated,
        } => {
            let collation = expression_collation(expr);
            let value = eval_scalar_expr_inner(expr, row, funcs, depth, aggs, subq)?;
            if value.is_null() {
                return Ok(Value::Null);
            }
            let mut has_null = false;
            let mut found = false;
            for item in values {
                let item = eval_scalar_expr_inner(item, row, funcs, depth, aggs, subq)?;
                if item.is_null() {
                    has_null = true;
                } else if cmp_values_collated(&value, &item, collation) == Ordering::Equal {
                    found = true;
                    break;
                }
            }
            if found {
                Ok(Value::Bool(!*negated))
            } else if has_null {
                Ok(Value::Null)
            } else {
                Ok(Value::Bool(*negated))
            }
        }
        BoundScalarArg::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let collation = expression_collation(expr);
            let value = eval_scalar_expr_inner(expr, row, funcs, depth, aggs, subq)?;
            let low = eval_scalar_expr_inner(low, row, funcs, depth, aggs, subq)?;
            let high = eval_scalar_expr_inner(high, row, funcs, depth, aggs, subq)?;
            let ge = if value.is_null() || low.is_null() {
                TriBool::Unknown
            } else {
                TriBool::from_bool(
                    cmp_values_collated(&value, &low, collation) != Ordering::Less,
                )
            };
            let le = if value.is_null() || high.is_null() {
                TriBool::Unknown
            } else {
                TriBool::from_bool(
                    cmp_values_collated(&value, &high, collation) != Ordering::Greater,
                )
            };
            let in_range = ge.and(le);
            Ok(tribool_to_value(if *negated {
                in_range.not()
            } else {
                in_range
            }))
        }
        BoundScalarArg::Subquery(stmt) => {
            let Some(evaluator) = subq else {
                return Err(SchemaError::ParseError(
                    "scalar subquery is not allowed in this context".to_string(),
                ));
            };
            evaluator.eval_scalar_subquery(stmt, row)
        }
        BoundScalarArg::Aggregate { func, args } => {
            let Some((specs, results)) = aggs else {
                return Err(SchemaError::ParseError(format!(
                    "aggregate function {}() is not allowed in this context",
                    func.name()
                )));
            };
            let spec = AggSpec {
                kind: *func,
                args: args.clone(),
            };
            let idx = specs.iter().position(|s| s == &spec).ok_or_else(|| {
                SchemaError::ParseError(format!(
                    "aggregate function {}() was not registered for grouped evaluation",
                    func.name()
                ))
            })?;
            Ok(results.get(idx).cloned().unwrap_or(Value::Null))
        }
    }
}

fn value_to_tribool(value: &Value) -> Result<TriBool, SchemaError> {
    match value {
        Value::Null => Ok(TriBool::Unknown),
        Value::Bool(b) => Ok(TriBool::from_bool(*b)),
        other => Err(SchemaError::TypeMismatch {
            expected: ColumnType::Bool,
            got: format!("{other:?}"),
        }),
    }
}

fn tribool_to_value(value: TriBool) -> Value {
    match value {
        TriBool::True => Value::Bool(true),
        TriBool::False => Value::Bool(false),
        TriBool::Unknown => Value::Null,
    }
}

fn eval_arith(op: ArithOp, left: &Value, right: &Value) -> Result<Value, SchemaError> {
    if left.is_null() || right.is_null() {
        return Ok(Value::Null);
    }
    match (left, right) {
        (Value::Int(a), Value::Int(b)) => match op {
            ArithOp::Add => a
                .checked_add(*b)
                .map(Value::Int)
                .ok_or_else(|| SchemaError::ParseError("integer overflow in addition".to_string())),
            ArithOp::Sub => a
                .checked_sub(*b)
                .map(Value::Int)
                .ok_or_else(|| SchemaError::ParseError("integer overflow in subtraction".to_string())),
            ArithOp::Mul => a
                .checked_mul(*b)
                .map(Value::Int)
                .ok_or_else(|| SchemaError::ParseError("integer overflow in multiplication".to_string())),
            ArithOp::Div => {
                if *b == 0 {
                    return Err(SchemaError::ParseError("division by zero".to_string()));
                }
                a.checked_div(*b)
                    .map(Value::Int)
                    .ok_or_else(|| SchemaError::ParseError("integer overflow in division".to_string()))
            }
        },
        (Value::Int(a), Value::Float(b)) => eval_float_arith(op, *a as f64, *b),
        (Value::Float(a), Value::Int(b)) => eval_float_arith(op, *a, *b as f64),
        (Value::Float(a), Value::Float(b)) => eval_float_arith(op, *a, *b),
        _ => Err(SchemaError::TypeMismatch {
            expected: ColumnType::Float,
            got: format!("arithmetic operands {left:?} and {right:?}"),
        }),
    }
}

fn eval_float_arith(op: ArithOp, a: f64, b: f64) -> Result<Value, SchemaError> {
    match op {
        ArithOp::Add => Ok(Value::Float(a + b)),
        ArithOp::Sub => Ok(Value::Float(a - b)),
        ArithOp::Mul => Ok(Value::Float(a * b)),
        ArithOp::Div => {
            if b == 0.0 {
                return Err(SchemaError::ParseError("division by zero".to_string()));
            }
            Ok(Value::Float(a / b))
        }
    }
}

fn cast_type_error(target: ColumnType, value: &Value) -> SchemaError {
    SchemaError::TypeMismatch {
        expected: target,
        got: format!("{value:?}"),
    }
}

fn cast_value(value: &Value, target: ColumnType) -> Result<Value, SchemaError> {
    if value.is_null() {
        return Ok(Value::Null);
    }
    match target {
        ColumnType::Int => match value {
            Value::Int(v) => Ok(Value::Int(*v)),
            Value::Float(v) => {
                if !v.is_finite() || *v < i64::MIN as f64 || *v >= i64::MAX as f64 {
                    return Err(SchemaError::ParseError(format!(
                        "cannot cast {value:?} to INT: out of range or non-finite"
                    )));
                }
                Ok(Value::Int(v.trunc() as i64))
            }
            Value::Bool(v) => Ok(Value::Int(i64::from(*v))),
            Value::Text(s) => s
                .trim()
                .parse::<i64>()
                .map(Value::Int)
                .map_err(|_| cast_type_error(target, value)),
            _ => Err(cast_type_error(target, value)),
        },
        ColumnType::Float => match value {
            Value::Int(v) => Ok(Value::Float(*v as f64)),
            Value::Float(v) => Ok(Value::Float(*v)),
            Value::Bool(v) => Ok(Value::Float(if *v { 1.0 } else { 0.0 })),
            Value::Text(s) => s
                .trim()
                .parse::<f64>()
                .map(Value::Float)
                .map_err(|_| cast_type_error(target, value)),
            _ => Err(cast_type_error(target, value)),
        },
        ColumnType::Bool => match value {
            Value::Bool(v) => Ok(Value::Bool(*v)),
            Value::Int(v) => Ok(Value::Bool(*v != 0)),
            Value::Float(v) => Ok(Value::Bool(*v != 0.0)),
            Value::Text(s) => match s.trim().to_ascii_lowercase().as_str() {
                "true" | "t" | "1" => Ok(Value::Bool(true)),
                "false" | "f" | "0" => Ok(Value::Bool(false)),
                _ => Err(cast_type_error(target, value)),
            },
            _ => Err(cast_type_error(target, value)),
        },
        ColumnType::Text => match value {
            Value::Null => Ok(Value::Null),
            Value::Text(s) => Ok(Value::Text(s.clone())),
            Value::Int(v) => Ok(Value::Text(v.to_string())),
            Value::Float(v) => {
                let norm = if *v == 0.0 { 0.0 } else { *v };
                Ok(Value::Text(norm.to_string()))
            }
            Value::Bool(v) => Ok(Value::Text(if *v { "true" } else { "false" }.to_string())),
            Value::Date(days) => Ok(Value::Text(format_date(*days))),
            Value::Timestamp(micros) => Ok(Value::Text(format_timestamp(*micros))),
            Value::TimestampTz(micros) => Ok(Value::Text(format_timestamptz(*micros))),
            Value::Uuid(bytes) => Ok(Value::Text(format_uuid(bytes))),
            Value::Jsonb(v) => Ok(Value::Text(v.to_json_string())),
            Value::Array(items) => Ok(Value::Text(crate::types::format_array(items))),
            Value::Inet(addr) => Ok(Value::Text(format_inet(addr))),
            Value::Blob(_) => Err(cast_type_error(target, value)),
        },
        ColumnType::Date => match value {
            Value::Date(days) => Ok(Value::Date(*days)),
            Value::Timestamp(micros) => Ok(Value::Date(
                micros.div_euclid(86_400_000_000) as i32,
            )),
            Value::Text(s) => parse_date(s)
                .map(Value::Date)
                .ok_or_else(|| cast_type_error(target, value)),
            _ => Err(cast_type_error(target, value)),
        },
        ColumnType::Timestamp => match value {
            Value::Timestamp(micros) => Ok(Value::Timestamp(*micros)),
            Value::TimestampTz(micros) => Ok(Value::Timestamp(*micros)),
            Value::Date(days) => Ok(Value::Timestamp((*days as i64) * 86_400_000_000)),
            Value::Text(s) => parse_timestamp(s)
                .map(Value::Timestamp)
                .ok_or_else(|| cast_type_error(target, value)),
            _ => Err(cast_type_error(target, value)),
        },
        ColumnType::TimestampTz => match value {
            Value::TimestampTz(micros) => Ok(Value::TimestampTz(*micros)),
            Value::Timestamp(micros) => Ok(Value::TimestampTz(*micros)),
            Value::Date(days) => Ok(Value::TimestampTz((*days as i64) * 86_400_000_000)),
            Value::Text(s) => parse_timestamptz(s)
                .map(Value::TimestampTz)
                .ok_or_else(|| cast_type_error(target, value)),
            _ => Err(cast_type_error(target, value)),
        },
        ColumnType::Uuid => match value {
            Value::Uuid(bytes) => Ok(Value::Uuid(*bytes)),
            Value::Text(s) => parse_uuid(s)
                .map(Value::Uuid)
                .ok_or_else(|| cast_type_error(target, value)),
            _ => Err(cast_type_error(target, value)),
        },
        ColumnType::Inet => match value {
            Value::Inet(addr) => Ok(Value::Inet(*addr)),
            Value::Text(s) => crate::types::parse_inet(s)
                .map(Value::Inet)
                .ok_or_else(|| cast_type_error(target, value)),
            _ => Err(cast_type_error(target, value)),
        },
        ColumnType::Array => match value {
            Value::Array(items) => Ok(Value::Array(items.clone())),
            Value::Text(s) => crate::types::parse_array_text(s)
                .map(|items| {
                    Value::Array(
                        items
                            .into_iter()
                            .map(|item| {
                                if item.eq_ignore_ascii_case("null") {
                                    Value::Null
                                } else {
                                    Value::Text(item)
                                }
                            })
                            .collect(),
                    )
                })
                .ok_or_else(|| cast_type_error(target, value)),
            _ => Err(cast_type_error(target, value)),
        },
        ColumnType::Blob => match value {
            Value::Blob(bytes) => Ok(Value::Blob(bytes.clone())),
            Value::Text(s) => Ok(Value::Blob(s.as_bytes().to_vec())),
            _ => Err(cast_type_error(target, value)),
        },
        ColumnType::Jsonb => match value {
            Value::Jsonb(v) => Ok(Value::Jsonb(v.clone())),
            Value::Text(s) => axion_json::parse(s)
                .map(Value::Jsonb)
                .map_err(|_| cast_type_error(target, value)),
            _ => Err(cast_type_error(target, value)),
        },
    }
}

fn eval_scalar(
    func: &ScalarFunc,
    args: &[BoundScalarArg],
    row: &[Value],
    funcs: &BTreeMap<String, FunctionDef>,
    depth: usize,
) -> Result<Value, SchemaError> {
    eval_scalar_with_context(func, args, row, funcs, depth, None, None)
}

fn eval_scalar_with_context(
    func: &ScalarFunc,
    args: &[BoundScalarArg],
    row: &[Value],
    funcs: &BTreeMap<String, FunctionDef>,
    depth: usize,
    aggs: Option<(&[AggSpec], &[Value])>,
    subq: Option<&dyn ScalarSubqueryEvaluator>,
) -> Result<Value, SchemaError> {

    if let ScalarFunc::User(name) = func {
        if depth >= MAX_UDF_DEPTH {
            return Err(SchemaError::ParseError(format!(
                "function recursion exceeded {MAX_UDF_DEPTH} levels at '{name}'"
            )));
        }
        let def = funcs.get(name).cloned().ok_or_else(|| {
            SchemaError::ParseError(format!("unknown function '{name}'"))
        })?;
        if args.len() != def.params.len() {
            return Err(SchemaError::ParseError(format!(
                "function '{name}' expects {} argument(s), got {}",
                def.params.len(),
                args.len()
            )));
        }
        let mut values = Vec::with_capacity(args.len());
        for arg in args {
            values.push(eval_scalar_expr_inner(arg, row, funcs, depth, aggs, subq)?);
        }
        let result = if is_procedural_body(&def.body) {
            let stmts = parse_proc_body(&def.body)?;
            let mut locals = Vec::new();
            match eval_proc_stmts(&stmts, &def, &values, &mut locals, funcs, depth + 1)? {
                Some(value) => value,
                None => {
                    return Err(SchemaError::ParseError(format!(
                        "function '{}' completed without RETURN",
                        def.name
                    )))
                }
            }
        } else {
            let body = parse_body_expression(&def.body)?;
            let bound = bind_body_expr(&body, &def, &values)?;
            eval_scalar_expr(&bound, &[], funcs, depth + 1)?
        };
        return result
            .coerce_for_column(def.return_type)
            .map_err(|_| SchemaError::TypeMismatch {
                expected: def.return_type,
                got: format!("{result:?}"),
            });
    }
    let mut values = Vec::with_capacity(args.len());
    for arg in args {
        values.push(eval_scalar_expr_inner(arg, row, funcs, depth, aggs, subq)?);
    }
    match func {
        ScalarFunc::Lower | ScalarFunc::Upper => match &values[0] {
            Value::Null => Ok(Value::Null),
            Value::Text(text) => Ok(Value::Text(if func == &ScalarFunc::Lower {
                text.to_lowercase()
            } else {
                text.to_uppercase()
            })),
            other => Err(SchemaError::TypeMismatch {
                expected: ColumnType::Text,
                got: format!("{other:?}"),
            }),
        },
        ScalarFunc::Length => match &values[0] {
            Value::Null => Ok(Value::Null),
            Value::Text(text) => Ok(Value::Int(text.chars().count() as i64)),
            Value::Blob(bytes) => Ok(Value::Int(bytes.len() as i64)),
            other => Err(SchemaError::TypeMismatch {
                expected: ColumnType::Text,
                got: format!("{other:?}"),
            }),
        },
        ScalarFunc::Abs => match &values[0] {
            Value::Null => Ok(Value::Null),
            Value::Int(v) => v
                .checked_abs()
                .map(Value::Int)
                .ok_or_else(|| SchemaError::ParseError("abs() integer overflow".to_string())),
            Value::Float(v) => Ok(Value::Float(v.abs())),
            other => Err(SchemaError::TypeMismatch {
                expected: ColumnType::Float,
                got: format!("{other:?}"),
            }),
        },
        ScalarFunc::Round => {
            let digits = if values.len() == 2 {
                match &values[1] {
                    Value::Null => return Ok(Value::Null),
                    Value::Int(v) => *v as i32,
                    other => {
                        return Err(SchemaError::TypeMismatch {
                            expected: ColumnType::Int,
                            got: format!("{other:?}"),
                        })
                    }
                }
            } else {
                0
            };
            match &values[0] {
                Value::Null => Ok(Value::Null),
                Value::Int(v) => {
                    if digits >= 0 {
                        Ok(Value::Int(*v))
                    } else {
                        let factor = 10f64.powi(-digits);
                        let rounded = ((*v as f64 / factor).round() * factor) as i64;
                        Ok(Value::Int(rounded))
                    }
                }
                Value::Float(v) => {
                    let factor = 10f64.powi(digits);
                    Ok(Value::Float((v * factor).round() / factor))
                }
                other => Err(SchemaError::TypeMismatch {
                    expected: ColumnType::Float,
                    got: format!("{other:?}"),
                }),
            }
        }
        ScalarFunc::Coalesce => Ok(values
            .into_iter()
            .find(|value| !value.is_null())
            .unwrap_or(Value::Null)),
        ScalarFunc::Concat => {
            let mut out = String::new();
            for value in values {
                match value {
                    Value::Null => {}
                    Value::Text(text) => out.push_str(&text),
                    other => {
                        return Err(SchemaError::TypeMismatch {
                            expected: ColumnType::Text,
                            got: format!("{other:?}"),
                        })
                    }
                }
            }
            Ok(Value::Text(out))
        }
        ScalarFunc::Substr => {
            if values[0].is_null() || values[1].is_null() {
                return Ok(Value::Null);
            }
            let Value::Text(text) = &values[0] else {
                return Err(SchemaError::TypeMismatch {
                    expected: ColumnType::Text,
                    got: format!("{:?}", values[0]),
                });
            };
            let Value::Int(start) = values[1] else {
                return Err(SchemaError::TypeMismatch {
                    expected: ColumnType::Int,
                    got: format!("{:?}", values[1]),
                });
            };
            let length = if values.len() == 3 {
                if values[2].is_null() {
                    return Ok(Value::Null);
                }
                match values[2] {
                    Value::Int(n) => {
                        if n < 0 {
                            return Err(SchemaError::ParseError(
                                "substr length must be non-negative".to_string(),
                            ));
                        }
                        Some(n as usize)
                    }
                    ref other => {
                        return Err(SchemaError::TypeMismatch {
                            expected: ColumnType::Int,
                            got: format!("{other:?}"),
                        })
                    }
                }
            } else {
                None
            };
            let start = if start <= 1 { 0 } else { (start - 1) as usize };
            let chars: Vec<char> = text.chars().collect();
            let slice: String = if start >= chars.len() {
                String::new()
            } else {
                let end = length
                    .map(|len| start.saturating_add(len).min(chars.len()))
                    .unwrap_or(chars.len());
                chars[start..end].iter().collect()
            };
            Ok(Value::Text(slice))
        }
        ScalarFunc::Trim | ScalarFunc::Ltrim | ScalarFunc::Rtrim => {
            if values[0].is_null()
                || (values.len() == 2 && values[1].is_null())
            {
                return Ok(Value::Null);
            }
            let Value::Text(text) = &values[0] else {
                return Err(SchemaError::TypeMismatch {
                    expected: ColumnType::Text,
                    got: format!("{:?}", values[0]),
                });
            };
            let char_set: Option<Vec<char>> = if values.len() == 2 {
                let Value::Text(chars) = &values[1] else {
                    return Err(SchemaError::TypeMismatch {
                        expected: ColumnType::Text,
                        got: format!("{:?}", values[1]),
                    });
                };
                Some(chars.chars().collect())
            } else {
                None
            };
            let mut chars: Vec<char> = text.chars().collect();
            let should_trim = |ch: char| match &char_set {
                Some(set) => set.contains(&ch),
                None => ch.is_whitespace(),
            };
            if matches!(func, ScalarFunc::Trim | ScalarFunc::Ltrim) {
                let start = chars.iter().position(|c| !should_trim(*c)).unwrap_or(chars.len());
                chars.drain(..start);
            }
            if matches!(func, ScalarFunc::Trim | ScalarFunc::Rtrim) {
                while chars.last().is_some_and(|c| should_trim(*c)) {
                    chars.pop();
                }
            }
            Ok(Value::Text(chars.into_iter().collect()))
        }
        ScalarFunc::JsonbGet
        | ScalarFunc::JsonbGetText
        | ScalarFunc::JsonbPath
        | ScalarFunc::JsonbPathText
        | ScalarFunc::JsonbContains
        | ScalarFunc::JsonbExists => eval_jsonb_func(func, &values),
        ScalarFunc::Now => {
            let micros = SQL_NOW_MICROS.with(|cell| cell.get());
            Ok(Value::TimestampTz(micros))
        }
        ScalarFunc::GenRandomUuid => Ok(Value::Uuid(next_sql_uuid())),
        ScalarFunc::MakeArray => Ok(Value::Array(values)),
        ScalarFunc::User(_) => unreachable!(),
    }
}

fn jsonb_arg<'a>(value: &'a Value, expected: ColumnType) -> Result<Option<&'a JsonValue>, SchemaError> {
    match value {
        Value::Null => Ok(None),
        Value::Jsonb(v) => Ok(Some(v)),
        other => Err(SchemaError::TypeMismatch {
            expected,
            got: format!("{other:?}"),
        }),
    }
}

fn jsonb_text_arg<'a>(value: &'a Value) -> Result<Option<&'a str>, SchemaError> {
    match value {
        Value::Null => Ok(None),
        Value::Text(s) => Ok(Some(s.as_str())),
        other => Err(SchemaError::TypeMismatch {
            expected: ColumnType::Text,
            got: format!("{other:?}"),
        }),
    }
}

fn jsonb_key_lookup<'a>(value: &'a JsonValue, key: &'a Value) -> Option<&'a JsonValue> {
    match key {
        Value::Text(k) => match value {
            JsonValue::Object(map) => map.get(k),
            _ => None,
        },
        Value::Int(i) => match value {
            JsonValue::Array(items) => usize::try_from(*i).ok().and_then(|idx| items.get(idx)),
            _ => None,
        },
        _ => None,
    }
}

fn jsonb_scalar_text(value: &JsonValue) -> Value {
    match value {
        JsonValue::Null => Value::Null,
        JsonValue::String(s) => Value::Text(s.clone()),
        other => Value::Text(other.to_json_string()),
    }
}

fn jsonb_contains(a: &JsonValue, b: &JsonValue) -> bool {
    match (a, b) {
        (JsonValue::Object(am), JsonValue::Object(bm)) => bm
            .iter()
            .all(|(k, bv)| am.get(k).is_some_and(|av| jsonb_contains(av, bv))),
        (JsonValue::Array(aa), JsonValue::Array(ba)) => ba
            .iter()
            .all(|bv| aa.iter().any(|av| jsonb_contains(av, bv))),
        _ => a == b,
    }
}

fn array_contains(left: &[Value], right: &[Value]) -> bool {
    right.iter().all(|candidate| {
        left.iter().any(|item| {
            cmp_value(item, candidate) == Ordering::Equal
                || match (item, candidate) {
                    (Value::Array(a), Value::Array(b)) => array_contains(a, b),
                    _ => false,
                }
        })
    })
}

fn eval_jsonb_func(func: &ScalarFunc, values: &[Value]) -> Result<Value, SchemaError> {
    if matches!(func, ScalarFunc::JsonbGet | ScalarFunc::JsonbGetText) {
        let Some(base) = jsonb_arg(&values[0], ColumnType::Jsonb)? else {
            return Ok(Value::Null);
        };
        if values[1].is_null() {
            return Ok(Value::Null);
        }
        let found = jsonb_key_lookup(base, &values[1]);
        return Ok(match func {
            ScalarFunc::JsonbGet => found
                .map(|v| Value::Jsonb(v.clone()))
                .unwrap_or(Value::Null),
            ScalarFunc::JsonbGetText => found.map(jsonb_scalar_text).unwrap_or(Value::Null),
            _ => unreachable!(),
        });
    }
    if matches!(func, ScalarFunc::JsonbPath | ScalarFunc::JsonbPathText) {
        let Some(base) = jsonb_arg(&values[0], ColumnType::Jsonb)? else {
            return Ok(Value::Null);
        };
        let Some(path) = jsonb_text_arg(&values[1])? else {
            return Ok(Value::Null);
        };
        let found = if path.is_empty() { Some(base) } else { base.get_path(path) };
        return Ok(match found {
            Some(value) if matches!(func, ScalarFunc::JsonbPathText) => jsonb_scalar_text(value),
            Some(value) => Value::Jsonb(value.clone()),
            None => Value::Null,
        });
    }
    if matches!(func, ScalarFunc::JsonbContains) {
        if let Value::Array(left) = &values[0] {
            if values[1].is_null() {
                return Ok(Value::Null);
            }
            let Value::Array(right) = &values[1] else {
                return Err(SchemaError::TypeMismatch {
                    expected: ColumnType::Array,
                    got: format!("{:?}", values[1]),
                });
            };
            let contained = right.iter().all(|candidate| {
                left.iter().any(|item| {
                    cmp_value(item, candidate) == Ordering::Equal
                        || match (item, candidate) {
                            (Value::Array(a), Value::Array(b)) => array_contains(a, b),
                            _ => false,
                        }
                })
            });
            return Ok(Value::Bool(contained));
        }
        let Some(left) = jsonb_arg(&values[0], ColumnType::Jsonb)? else {
            return Ok(Value::Null);
        };
        if values[1].is_null() {
            return Ok(Value::Null);
        }
        let owned;
        let right = match &values[1] {
            Value::Jsonb(v) => v,
            Value::Text(s) => {
                owned = axion_json::parse(s).map_err(|e| {
                    SchemaError::ParseError(format!("invalid JSONB literal for @>: {e}"))
                })?;
                &owned
            }
            other => {
                return Err(SchemaError::TypeMismatch {
                    expected: ColumnType::Jsonb,
                    got: format!("{other:?}"),
                })
            }
        };
        return Ok(Value::Bool(jsonb_contains(left, right)));
    }
    // JsonbExists (`?`)
    let Some(base) = jsonb_arg(&values[0], ColumnType::Jsonb)? else {
        return Ok(Value::Null);
    };
    let Some(key) = jsonb_text_arg(&values[1])? else {
        return Ok(Value::Null);
    };
    let exists = match base {
        JsonValue::Object(map) => map.contains_key(key),
        JsonValue::Array(items) => items
            .iter()
            .any(|item| matches!(item, JsonValue::String(s) if s == key)),
        _ => false,
    };
    Ok(Value::Bool(exists))
}

/// Generated column expressions use the same scalar expression grammar as UDF
/// bodies, except placeholders are forbidden and bare identifiers must name
/// non-generated columns of the table. The result must coerce to the declared
/// column type.
pub(crate) fn validate_generated_column<E: Environment>(
    engine: &TableEngine<E>,
    schema: &TableSchema,
    col_idx: usize,
) -> Result<(), SchemaError> {
    let Some(expr_sql) = &schema.columns[col_idx].generated else {
        return Ok(());
    };
    let expr = parse_body_expression(expr_sql)?;
    match &expr {
        ScalarArg::Param(n) => {
            return Err(SchemaError::ParseError(format!(
                "generated column expression cannot use placeholder ${n}"
            )))
        }
        _ => {}
    }
    validate_generated_expr_refs(&expr, schema, col_idx)?;
    let joined = join_columns_from_schema(schema, "");
    let bound = bind_scalar_args(&[expr], &joined)?.pop().ok_or_else(|| {
        SchemaError::ParseError("empty generated column expression".to_string())
    })?;
    let funcs = engine.all_functions_map()?;
    validate_scalar_arg_node(&bound, &joined, &funcs)?;
    if let Some(ty) = scalar_arg_type(&bound, &joined, &funcs) {
        let expected = schema.columns[col_idx].col_type;
        let compatible = ty == expected
            || matches!((ty, expected), (ColumnType::Int, ColumnType::Float));
        if !compatible {
            return Err(SchemaError::TypeMismatch {
                expected,
                got: format!("{ty:?}"),
            });
        }
    }
    Ok(())
}

fn validate_generated_expr_refs(
    expr: &ScalarArg,
    schema: &TableSchema,
    self_idx: usize,
) -> Result<(), SchemaError> {
    match expr {
        ScalarArg::Literal(_) => Ok(()),
        ScalarArg::Param(n) => Err(SchemaError::ParseError(format!(
            "generated column expression cannot use placeholder ${n}"
        ))),
        ScalarArg::Column(name) => {
            let idx = schema
                .column_index(name)
                .ok_or_else(|| SchemaError::ColumnNotFound(name.clone()))?;
            if idx == self_idx || schema.columns[idx].generated.is_some() {
                return Err(SchemaError::ParseError(format!(
                    "generated column \"{}\" cannot reference generated column \"{name}\"",
                    schema.columns[self_idx].name
                )));
            }
            Ok(())
        }
        ScalarArg::Scalar { args, .. } => {
            for a in args {
                validate_generated_expr_refs(a, schema, self_idx)?;
            }
            Ok(())
        }
        ScalarArg::Binary { left, right, .. } | ScalarArg::Compare { left, right, .. } => {
            validate_generated_expr_refs(left, schema, self_idx)?;
            validate_generated_expr_refs(right, schema, self_idx)
        }
        ScalarArg::LogicalAnd(left, right) | ScalarArg::LogicalOr(left, right) => {
            validate_generated_expr_refs(left, schema, self_idx)?;
            validate_generated_expr_refs(right, schema, self_idx)
        }
        ScalarArg::Neg(expr)
        | ScalarArg::Cast { expr, .. }
        | ScalarArg::Collate { expr, .. }
        | ScalarArg::LogicalNot(expr)
        | ScalarArg::IsNull { expr, .. }
        | ScalarArg::IsBool { expr, .. } => validate_generated_expr_refs(expr, schema, self_idx),
        ScalarArg::Like { expr, pattern, .. } => {
            validate_generated_expr_refs(expr, schema, self_idx)?;
            validate_generated_expr_refs(pattern, schema, self_idx)
        }
        ScalarArg::InList { expr, values, .. } => {
            validate_generated_expr_refs(expr, schema, self_idx)?;
            for value in values {
                validate_generated_expr_refs(value, schema, self_idx)?;
            }
            Ok(())
        }
        ScalarArg::Between {
            expr, low, high, ..
        } => {
            validate_generated_expr_refs(expr, schema, self_idx)?;
            validate_generated_expr_refs(low, schema, self_idx)?;
            validate_generated_expr_refs(high, schema, self_idx)
        }
        ScalarArg::Aggregate { .. } => Err(SchemaError::ParseError(
            "aggregate functions are not allowed in generated column expressions".to_string(),
        )),
        ScalarArg::Subquery(_) => Err(SchemaError::ParseError(
            "subqueries are not allowed in generated column expressions".to_string(),
        )),
        ScalarArg::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(expr) = operand {
                validate_generated_expr_refs(expr, schema, self_idx)?;
            }
            for (cond, result) in whens {
                validate_generated_expr_refs(cond, schema, self_idx)?;
                validate_generated_expr_refs(result, schema, self_idx)?;
            }
            if let Some(expr) = else_expr {
                validate_generated_expr_refs(expr, schema, self_idx)?;
            }
            Ok(())
        }
    }
}

pub(crate) fn generated_columns_reference(
    schema: &TableSchema,
    column_name: &str,
) -> Result<bool, SchemaError> {
    fn expr_references(arg: &ScalarArg, name: &str) -> bool {
        match arg {
            ScalarArg::Column(col) => col == name,
            ScalarArg::Param(_) | ScalarArg::Literal(_) => false,
            ScalarArg::Scalar { args, .. } => args.iter().any(|a| expr_references(a, name)),
            ScalarArg::Binary { left, right, .. } | ScalarArg::Compare { left, right, .. } => {
                expr_references(left, name) || expr_references(right, name)
            }
            ScalarArg::LogicalAnd(left, right) | ScalarArg::LogicalOr(left, right) => {
                expr_references(left, name) || expr_references(right, name)
            }
            ScalarArg::Neg(expr)
            | ScalarArg::Cast { expr, .. }
            | ScalarArg::Collate { expr, .. }
            | ScalarArg::LogicalNot(expr)
            | ScalarArg::IsNull { expr, .. }
            | ScalarArg::IsBool { expr, .. } => expr_references(expr, name),
            ScalarArg::Like { expr, pattern, .. } => {
                expr_references(expr, name) || expr_references(pattern, name)
            }
            ScalarArg::InList { expr, values, .. } => {
                expr_references(expr, name) || values.iter().any(|v| expr_references(v, name))
            }
            ScalarArg::Between {
                expr, low, high, ..
            } => {
                expr_references(expr, name)
                    || expr_references(low, name)
                    || expr_references(high, name)
            }
            ScalarArg::Case {
                operand,
                whens,
                else_expr,
            } => {
                operand.as_ref().is_some_and(|e| expr_references(e, name))
                    || whens.iter().any(|(c, r)| {
                        expr_references(c, name) || expr_references(r, name)
                    })
                    || else_expr.as_ref().is_some_and(|e| expr_references(e, name))
            }
            ScalarArg::Aggregate { args, .. } => {
                args.iter().any(|e| expr_references(e, name))
            }
            ScalarArg::Subquery(_) => false,
        }
    }
    for col in &schema.columns {
        if let Some(expr_sql) = &col.generated {
            let expr = parse_body_expression(expr_sql)?;
            if expr_references(&expr, column_name) {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

pub(crate) fn compute_generated_columns<E: Environment>(
    engine: &TableEngine<E>,
    schema: &TableSchema,
    row: &mut [Value],
) -> Result<(), SchemaError> {
    if !schema.columns.iter().any(|col| col.generated.is_some()) {
        return Ok(());
    }
    let funcs = engine.all_functions_map()?;
    let joined = join_columns_from_schema(schema, "");
    for (idx, col) in schema.columns.iter().enumerate() {
        let Some(expr_sql) = &col.generated else {
            continue;
        };
        let expr = parse_body_expression(expr_sql)?;
        let bound = bind_scalar_args(&[expr], &joined)?.pop().ok_or_else(|| {
            SchemaError::ParseError("empty generated column expression".to_string())
        })?;
        validate_scalar_arg_node(&bound, &joined, &funcs)?;
        let value = eval_scalar_expr(&bound, row, &funcs, 0)?;
        row[idx] = value.coerce_for_column(col.col_type)?;
    }
    Ok(())
}

pub(crate) fn materialized_view_table_schema(def: &MaterializedViewDef) -> TableSchema {
    TableSchema {
        id: 0,
        name: def.name.clone(),
        columns: def
            .columns
            .iter()
            .map(|(name, col_type)| ColumnDef {
                name: name.clone(),
                col_type: *col_type,
                nullable: true,
                primary_key: false,
                unique: false,
                default: None,
                generated: None,
                collation: TextCollation::Binary,
            })
            .collect(),
        pk_idx: 0,
        indexes: Vec::new(),
        next_index_id: 1,
        checks: Vec::new(),
        foreign_keys: Vec::new(),
        valid_time: None,
        system_time: None,
    }
}

pub(crate) fn sql_references_table(sql: &str, table: &str) -> Result<bool, SchemaError> {
    let stmt = parse_single_query(sql)?;
    let mut tables = BTreeSet::new();
    collect_stmt_tables(&stmt, &mut tables);
    Ok(tables.contains(table))
}

fn collect_predicate_tables(pred: &Predicate, tables: &mut BTreeSet<String>) {
    match pred {
        Predicate::And(subs) | Predicate::Or(subs) => {
            for sub in subs {
                collect_predicate_tables(sub, tables);
            }
        }
        Predicate::Not(sub) => collect_predicate_tables(sub, tables),
        Predicate::ExprBool { .. } => {}
        Predicate::InSubquery { stmt, .. }
        | Predicate::CmpSubquery { stmt, .. }
        | Predicate::Exists { stmt, .. } => collect_stmt_tables(stmt, tables),
        _ => {}
    }
}

fn collect_stmt_tables(stmt: &Stmt, tables: &mut BTreeSet<String>) {
    match stmt {
        Stmt::Select {
            table,
            joins,
            predicates,
            ..
        } => {
            tables.insert(table.clone());
            for join in joins {
                tables.insert(join.table.clone());
            }
            for pred in predicates {
                collect_predicate_tables(pred, tables);
            }
        }
        Stmt::SetOp { left, right, .. } => {
            collect_stmt_tables(left, tables);
            collect_stmt_tables(right, tables);
        }
        Stmt::With { ctes, body } => {
            for (_, query) in ctes {
                collect_stmt_tables(query, tables);
            }
            collect_stmt_tables(body, tables);
        }
        _ => {}
    }
}

fn parse_single_query(sql: &str) -> Result<Stmt, SchemaError> {
    let tokens = tokenize(sql)?;
    let mut parser = Parser {
        tokens: &tokens,
        pos: 0,
    };
    let mut stmts = parser.parse_all()?;
    if stmts.len() != 1 {
        return Err(SchemaError::ParseError(
            "view definition must contain exactly one query".to_string(),
        ));
    }
    let stmt = stmts.pop().unwrap();
    match stmt {
        Stmt::Select { .. } | Stmt::SetOp { .. } | Stmt::With { .. } => Ok(stmt),
        _ => Err(SchemaError::ParseError(
            "view definition must be a SELECT query".to_string(),
        )),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TriggerRowRef {
    New,
    Old,
}

#[derive(Debug, Clone)]
struct TriggerPlaceholder {
    start: usize,
    end: usize,
    row: TriggerRowRef,
    column: String,
}

fn invalid_trigger_placeholder(pos: usize) -> SchemaError {
    SchemaError::ParseError(format!(
        "invalid trigger placeholder at byte {pos}; expected :NEW.column or :OLD.column"
    ))
}

fn scan_trigger_placeholders(body: &str) -> Result<Vec<TriggerPlaceholder>, SchemaError> {
    let bytes = body.as_bytes();
    let mut placeholders = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if b == b'"' {
            i += 1;
            while i < bytes.len() && bytes[i] != b'"' {
                i += 1;
            }
            if i < bytes.len() {
                i += 1;
            }
            continue;
        }
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            if i + 1 >= bytes.len() {
                return Err(SchemaError::ParseError(
                    "unterminated block comment in trigger body".to_string(),
                ));
            }
            i += 2;
            continue;
        }
        if b == b':' {
            let start = i;
            i += 1;
            let rest = &bytes[i..];
            let (row, advance) =
                if rest.len() >= 3 && rest[..3].eq_ignore_ascii_case(b"new") {
                    (TriggerRowRef::New, 3)
                } else if rest.len() >= 3 && rest[..3].eq_ignore_ascii_case(b"old") {
                    (TriggerRowRef::Old, 3)
                } else {
                    return Err(invalid_trigger_placeholder(start));
                };
            let mut j = i + advance;
            if j >= bytes.len() || bytes[j] != b'.' {
                return Err(invalid_trigger_placeholder(start));
            }
            j += 1;
            let col_start = j;
            if j >= bytes.len() || !(bytes[j].is_ascii_alphabetic() || bytes[j] == b'_') {
                return Err(invalid_trigger_placeholder(start));
            }
            j += 1;
            while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
                j += 1;
            }
            placeholders.push(TriggerPlaceholder {
                start,
                end: j,
                row,
                column: body[col_start..j].to_ascii_lowercase(),
            });
            i = j;
            continue;
        }
        i += 1;
    }
    Ok(placeholders)
}

fn substitute_trigger_placeholders<F>(
    body: &str,
    placeholders: &[TriggerPlaceholder],
    mut replace: F,
) -> Result<String, SchemaError>
where
    F: FnMut(&TriggerPlaceholder) -> Result<String, SchemaError>,
{
    let mut out = String::with_capacity(body.len());
    let mut last = 0usize;
    for placeholder in placeholders {
        out.push_str(&body[last..placeholder.start]);
        out.push_str(&replace(placeholder)?);
        last = placeholder.end;
    }
    out.push_str(&body[last..]);
    Ok(out)
}

fn render_trigger_literal(value: &Value) -> Result<String, SchemaError> {
    Ok(match value {
        Value::Null => "NULL".to_string(),
        Value::Int(v) => v.to_string(),
        Value::Float(v) => {
            if !v.is_finite() {
                return Err(SchemaError::ParseError(
                    "non-finite FLOAT cannot be substituted into trigger SQL".to_string(),
                ));
            }
            let mut rendered = format!("{v}");
            if !rendered.contains('.') {
                rendered.push_str(".0");
            }
            rendered
        }
        Value::Bool(true) => "TRUE".to_string(),
        Value::Bool(false) => "FALSE".to_string(),
        Value::Text(v) => {
            let mut out = String::with_capacity(v.len() + 2);
            out.push('\'');
            for ch in v.chars() {
                if ch == '\'' {
                    out.push('\'');
                }
                out.push(ch);
            }
            out.push('\'');
            out
        }
        Value::Date(days) => format!("DATE '{}'", format_date(*days)),
        Value::Timestamp(us) => format!("TIMESTAMP '{}'", format_timestamp(*us)),
        Value::TimestampTz(us) => format!("TIMESTAMPTZ '{}'", format_timestamptz(*us)),
        Value::Uuid(bytes) => format!("UUID '{}'", format_uuid(bytes)),
        Value::Array(items) => format!(
            "'{}'::text[]",
            crate::types::format_array(items).replace('\'', "''")
        ),
        Value::Inet(addr) => format!("INET '{}'", format_inet(addr)),
        Value::Jsonb(value) => {
            let text = value.to_json_string().replace('\'', "''");
            format!("'{text}'::jsonb")
        }
        Value::Blob(bytes) => format!("BLOB '{}'", crate::cdc::hex_bytes(bytes)),
    })
}

fn validate_trigger_placeholders(
    schema: &TableSchema,
    event: TriggerEvent,
    placeholders: &[TriggerPlaceholder],
) -> Result<(), SchemaError> {
    for placeholder in placeholders {
        let source = match placeholder.row {
            TriggerRowRef::New => "NEW",
            TriggerRowRef::Old => "OLD",
        };
        let unavailable = matches!(
            (event, placeholder.row),
            (TriggerEvent::Insert, TriggerRowRef::Old)
                | (TriggerEvent::Delete, TriggerRowRef::New)
        );
        if unavailable {
            return Err(SchemaError::ParseError(format!(
                ":{source}.{} is not available in {} triggers on table \"{}\"",
                placeholder.column,
                event.as_str(),
                schema.name
            )));
        }
        if schema.column_index(&placeholder.column).is_none() {
            return Err(SchemaError::ParseError(format!(
                "trigger placeholder :{source}.{} references unknown column on table \"{}\"",
                placeholder.column, schema.name
            )));
        }
    }
    Ok(())
}

pub(crate) fn validate_trigger_body(
    schema: &TableSchema,
    event: TriggerEvent,
    body: &str,
) -> Result<(), SchemaError> {
    let placeholders = scan_trigger_placeholders(body)?;
    validate_trigger_placeholders(schema, event, &placeholders)?;
    let dummy = substitute_trigger_placeholders(body, &placeholders, |_| {
        Ok("NULL".to_string())
    })?;
    let tokens = tokenize(&dummy)?;
    let mut parser = Parser {
        tokens: &tokens,
        pos: 0,
    };
    let mut stmts = parser.parse_all()?;
    if stmts.len() != 1 {
        return Err(SchemaError::ParseError(
            "trigger body must contain exactly one SQL statement".to_string(),
        ));
    }
    match stmts.remove(0) {
        Stmt::Insert { .. } | Stmt::Update { .. } | Stmt::Delete { .. } => Ok(()),
        _ => Err(SchemaError::ParseError(
            "trigger body must be an INSERT, UPDATE, or DELETE statement".to_string(),
        )),
    }
}

pub(crate) fn render_trigger_sql(
    trigger: &TriggerDef,
    schema: &TableSchema,
    old_row: Option<&[Value]>,
    new_row: Option<&[Value]>,
) -> Result<String, SchemaError> {
    let placeholders = scan_trigger_placeholders(&trigger.body)?;
    validate_trigger_placeholders(schema, trigger.event, &placeholders)?;
    substitute_trigger_placeholders(&trigger.body, &placeholders, |placeholder| {
        let (source, row) = match placeholder.row {
            TriggerRowRef::New => (
                "NEW",
                new_row.ok_or_else(|| {
                    SchemaError::ParseError(format!(
                        ":NEW is not available while firing trigger \"{}\" on table \"{}\"",
                        trigger.name, schema.name
                    ))
                })?,
            ),
            TriggerRowRef::Old => (
                "OLD",
                old_row.ok_or_else(|| {
                    SchemaError::ParseError(format!(
                        ":OLD is not available while firing trigger \"{}\" on table \"{}\"",
                        trigger.name, schema.name
                    ))
                })?,
            ),
        };
        let idx = schema.column_index(&placeholder.column).ok_or_else(|| {
            SchemaError::ParseError(format!(
                "trigger \"{}\" placeholder :{source}.{} references unknown column on table \"{}\"",
                trigger.name, placeholder.column, schema.name
            ))
        })?;
        let value = row.get(idx).ok_or_else(|| {
            SchemaError::ParseError(format!(
                "trigger \"{}\" placeholder :{source}.{} is missing from row on table \"{}\"",
                trigger.name, placeholder.column, schema.name
            ))
        })?;
        render_trigger_literal(value)
    })
}

fn source_pk_candidates(
    preds: &[Predicate],
    pk_name: &str,
    _schema: &TableSchema,
) -> Option<Vec<Value>> {
    fn find(pred: &Predicate, pk_name: &str) -> Option<Vec<Value>> {
        match pred {
            Predicate::And(subs) => subs.iter().find_map(|p| find(p, pk_name)),
            Predicate::Cmp { col, op, val } if *op == CmpOp::Eq && !val.is_null() => {
                let unqualified = col.rsplit('.').next().unwrap_or(col);
                (unqualified == pk_name).then(|| vec![val.clone()])
            }
            Predicate::InList {
                col,
                negated: false,
                values,
            } if !values.is_empty() && values.iter().all(|v| !v.is_null()) => {
                let unqualified = col.rsplit('.').next().unwrap_or(col);
                (unqualified == pk_name).then(|| values.clone())
            }
            _ => None,
        }
    }
    preds.iter().find_map(|p| find(p, pk_name))
}

fn valid_time_indices(schema: &TableSchema) -> Result<(usize, usize), SchemaError> {
    let def = schema.valid_time.as_ref().ok_or_else(|| {
        SchemaError::ParseError(format!(
            "table \"{}\" does not define a VALID TIME period",
            schema.name
        ))
    })?;
    let from_idx = schema.column_index(&def.from_column).ok_or_else(|| {
        SchemaError::CorruptCatalog(format!(
            "VALID TIME FROM column \"{}\" is missing on table \"{}\"",
            def.from_column, schema.name
        ))
    })?;
    let to_idx = schema.column_index(&def.to_column).ok_or_else(|| {
        SchemaError::CorruptCatalog(format!(
            "VALID TIME TO column \"{}\" is missing on table \"{}\"",
            def.to_column, schema.name
        ))
    })?;
    Ok((from_idx, to_idx))
}

fn coerce_valid_time_portion(
    schema: &TableSchema,
    from_idx: usize,
    portion: &ValidTimePortion,
) -> Result<(Value, Value), SchemaError> {
    let col_type = schema.columns[from_idx].col_type;
    let from = portion.from.coerce_for_column(col_type)?;
    let to = portion.to.coerce_for_column(col_type)?;
    if from.is_null() || to.is_null() || cmp_value(&from, &to) != Ordering::Less {
        return Err(SchemaError::ParseError(
            "FOR PORTION OF VALID_TIME requires non-NULL FROM < TO".to_string(),
        ));
    }
    Ok((from, to))
}

#[allow(clippy::too_many_arguments)]
fn split_valid_time_row(
    old_row: &[Value],
    from_idx: usize,
    to_idx: usize,
    from: &Value,
    to: &Value,
    replacement: Option<&[Value]>,
) -> Result<Option<Vec<Vec<Value>>>, SchemaError> {
    let vf = &old_row[from_idx];
    let vt = &old_row[to_idx];
    if vf.is_null() {
        return Err(SchemaError::CorruptCatalog(
            "stored valid-time row has NULL FROM column".to_string(),
        ));
    }
    let overlap_start = if cmp_value(vf, from) == Ordering::Less {
        from.clone()
    } else {
        vf.clone()
    };
    let mut overlap_end = to.clone();
    if !vt.is_null() && cmp_value(vt, &overlap_end) == Ordering::Less {
        overlap_end = vt.clone();
    }
    if cmp_value(&overlap_start, &overlap_end) != Ordering::Less {
        return Ok(None);
    }
    let mut out = Vec::new();
    if cmp_value(vf, &overlap_start) == Ordering::Less {
        let mut before = old_row.to_vec();
        before[to_idx] = overlap_start.clone();
        out.push(before);
    }
    if let Some(updated) = replacement {
        let mut middle = updated.to_vec();
        middle[from_idx] = overlap_start.clone();
        middle[to_idx] = overlap_end.clone();
        out.push(middle);
    }
    if vt.is_null() || cmp_value(&overlap_end, vt) == Ordering::Less {
        let mut after = old_row.to_vec();
        after[from_idx] = overlap_end;
        out.push(after);
    }
    // Coalesce adjacent equal-data fragments (for example an update that sets
    // the same values, or a contiguous boundary correction).
    let mut merged: Vec<Vec<Value>> = Vec::with_capacity(out.len());
    for fragment in out {
        if let Some(last) = merged.last_mut() {
            let contiguous = !last[to_idx].is_null()
                && cmp_value(&last[to_idx], &fragment[from_idx]) == Ordering::Equal;
            let same_data = last.iter().enumerate().all(|(idx, value)| {
                idx == from_idx
                    || idx == to_idx
                    || cmp_value(value, &fragment[idx]) == Ordering::Equal
            });
            if contiguous && same_data {
                last[to_idx] = fragment[to_idx].clone();
                continue;
            }
        }
        merged.push(fragment);
    }
    Ok(Some(merged))
}

fn filter_valid_time_rows(
    schema: &TableSchema,
    rows: Vec<Vec<Value>>,
    valid_time: Option<&ValidTimeQuery>,
) -> Result<Vec<Vec<Value>>, SchemaError> {
    let Some(def) = &schema.valid_time else {
        if valid_time.is_some() {
            return Err(SchemaError::ParseError(format!(
                "table \"{}\" does not define a VALID TIME period",
                schema.name
            )));
        }
        return Ok(rows);
    };
    let from_idx = schema.column_index(&def.from_column).ok_or_else(|| {
        SchemaError::CorruptCatalog(format!(
            "VALID TIME FROM column \"{}\" is missing on table \"{}\"",
            def.from_column, schema.name
        ))
    })?;
    let to_idx = schema.column_index(&def.to_column).ok_or_else(|| {
        SchemaError::CorruptCatalog(format!(
            "VALID TIME TO column \"{}\" is missing on table \"{}\"",
            def.to_column, schema.name
        ))
    })?;
    let mode = valid_time.unwrap_or(&ValidTimeQuery::Current);
    match mode {
        ValidTimeQuery::Current => Ok(rows
            .into_iter()
            .filter(|row| row[to_idx].is_null())
            .collect()),
        ValidTimeQuery::All => Ok(rows),
        ValidTimeQuery::AsOf(value) => {
            let target = value.coerce_for_column(schema.columns[from_idx].col_type)?;
            if target.is_null() {
                return Err(SchemaError::ParseError(
                    "VALID_TIME AS OF requires a non-NULL DATE or TIMESTAMP".to_string(),
                ));
            }
            Ok(rows
                .into_iter()
                .filter(|row| {
                    let from = &row[from_idx];
                    let to = &row[to_idx];
                    !from.is_null()
                        && cmp_value(&target, from) != Ordering::Less
                        && (to.is_null() || cmp_value(&target, to) == Ordering::Less)
                })
                .collect())
        }
        ValidTimeQuery::Only { from, to } => {
            let from_idx = from_idx;
            let to_idx = to_idx;
            let mut kept = Vec::new();
            for row in rows {
                if valid_time_only_clamp(
                    schema,
                    &row,
                    from_idx,
                    to_idx,
                    from,
                    to,
                )?
                .is_some()
                {
                    kept.push(row);
                }
            }
            Ok(kept)
        }
    }
}

fn valid_time_only_clamp(
    schema: &TableSchema,
    row: &[Value],
    from_idx: usize,
    to_idx: usize,
    window_from: &Value,
    window_to: &Value,
) -> Result<Option<(Value, Value)>, SchemaError> {
    let col_type = schema.columns[from_idx].col_type;
    let wf = window_from.coerce_for_column(col_type)?;
    let wt = window_to.coerce_for_column(col_type)?;
    if wf.is_null()
        || wt.is_null()
        || cmp_value(&wf, &wt) != Ordering::Less
    {
        return Err(SchemaError::ParseError(
            "FOR VALID_TIME ONLY requires non-NULL FROM < TO".to_string(),
        ));
    }
    let vf = &row[from_idx];
    let vt = &row[to_idx];
    if vf.is_null() {
        return Ok(None);
    }
    let overlaps = cmp_value(vf, &wt) == Ordering::Less
        && (vt.is_null() || cmp_value(vt, &wf) == Ordering::Greater);
    if !overlaps {
        return Ok(None);
    }
    let clamped_from = if cmp_value(vf, &wf) == Ordering::Less {
        wf.clone()
    } else {
        vf.clone()
    };
    let clamped_to = if vt.is_null() || cmp_value(vt, &wt) == Ordering::Greater {
        wt.clone()
    } else {
        vt.clone()
    };
    Ok(Some((clamped_from, clamped_to)))
}

thread_local! {
    static SOURCE_VIEW_DEPTH: Cell<usize> = const { Cell::new(0) };
}

fn with_source_depth<T>(
    name: &str,
    f: impl FnOnce() -> Result<T, SchemaError>,
) -> Result<T, SchemaError> {
    const MAX_VIEW_DEPTH: usize = 32;
    let depth = SOURCE_VIEW_DEPTH.with(|cell| {
        let next = cell.get() + 1;
        cell.set(next);
        next
    });
    if depth > MAX_VIEW_DEPTH {
        SOURCE_VIEW_DEPTH.with(|cell| cell.set(cell.get().saturating_sub(1)));
        return Err(SchemaError::ParseError(format!(
            "view/materialized view nesting exceeded {MAX_VIEW_DEPTH} levels (possible cycle) at \"{name}\""
        )));
    }
    let result = f();
    SOURCE_VIEW_DEPTH.with(|cell| cell.set(cell.get().saturating_sub(1)));
    result
}

enum ResolvedSelectSource {
    Table(TableSchema),
    View(String),
    MaterializedView(MaterializedViewDef),
    #[cfg_attr(not(feature = "extensions"), allow(dead_code))]
    VirtualTable(String),
}

impl<E: Environment> TableEngine<E> {
    fn resolve_select_source(
        &self,
        name: &str,
    ) -> Result<Option<ResolvedSelectSource>, SchemaError> {
        if let Some(schema) = self.table_schema(name)? {
            return Ok(Some(ResolvedSelectSource::Table(schema)));
        }
        if let Some(def) = self.get_materialized_view(name)? {
            return Ok(Some(ResolvedSelectSource::MaterializedView(def)));
        }
        if let Some(query_sql) = self.get_view_sql(name)? {
            return Ok(Some(ResolvedSelectSource::View(query_sql)));
        }
        #[cfg(feature = "extensions")]
        if self.extensions.virtual_table(name).is_some() {
            return Ok(Some(ResolvedSelectSource::VirtualTable(name.to_string())));
        }
        Ok(None)
    }

    #[cfg(feature = "extensions")]
    fn virtual_table_schema(&self, name: &str) -> Result<TableSchema, SchemaError> {
        let Some(vt) = self.extensions.virtual_table(name) else {
            return Err(SchemaError::TableNotFound(name.to_string()));
        };
        let def = vt.schema();
        Ok(TableSchema {
            id: 0,
            name: name.to_string(),
            columns: def
                .columns
                .into_iter()
                .map(|(col_name, col_type)| ColumnDef {
                    name: col_name,
                    col_type,
                    nullable: true,
                    primary_key: false,
                    unique: false,
                    default: None,
                    generated: None,
                    collation: TextCollation::Binary,
                })
                .collect(),
            pk_idx: 0,
            indexes: Vec::new(),
            next_index_id: 1,
            checks: Vec::new(),
            foreign_keys: Vec::new(),
            valid_time: None,
            system_time: None,
        })
    }

    fn create_materialized_view_sql(
        &mut self,
        name: &str,
        query_sql: &str,
        if_not_exists: bool,
        filters: &[RowFilter],
    ) -> Result<(), SchemaError> {
        if self.get_materialized_view(name)?.is_some() {
            if if_not_exists {
                return Ok(());
            }
            return Err(SchemaError::MaterializedViewAlreadyExists(name.to_string()));
        }
        if self.get_view_sql(name)?.is_some() {
            return Err(SchemaError::ParseError(format!(
                "cannot create materialized view \"{name}\": a view with that name exists"
            )));
        }
        match self.get_table(name) {
            Ok(_) => {
                return Err(SchemaError::ParseError(format!(
                    "cannot create materialized view \"{name}\": a table with that name exists"
                )))
            }
            Err(SchemaError::TableNotFound(_)) => {}
            Err(err) => return Err(err),
        }
        let stmt = parse_single_query(query_sql)?;
        let (columns, rows) = self.eval_subquery(&stmt, &BTreeMap::new(), None, filters)?;
        let def = MaterializedViewDef {
            name: name.to_string(),
            query_sql: query_sql.to_string(),
            columns,
            filters: filters.to_vec(),
        };
        self.create_materialized_view(&def, &rows)
    }

    fn refresh_materialized_view_sql(
        &mut self,
        name: &str,
        filters: &[RowFilter],
    ) -> Result<(), SchemaError> {
        let def = match self.get_materialized_view(name)? {
            Some(def) => def,
            None => {
                match self.get_table(name) {
                    Ok(_) => {
                        return Err(SchemaError::ParseError(format!(
                            "cannot refresh materialized view \"{name}\": a table with that name exists"
                        )))
                    }
                    Err(SchemaError::TableNotFound(_)) => {}
                    Err(err) => return Err(err),
                }
                if self.get_view_sql(name)?.is_some() {
                    return Err(SchemaError::ParseError(format!(
                        "cannot refresh materialized view \"{name}\": \"{name}\" is a view, not a materialized view"
                    )));
                }
                return Err(SchemaError::MaterializedViewNotFound(name.to_string()));
            }
        };
        let stmt = parse_single_query(&def.query_sql)?;
        let effective_filters: &[RowFilter] = if filters.is_empty() {
            &def.filters
        } else {
            filters
        };
        let (columns, rows) = self.eval_subquery(&stmt, &BTreeMap::new(), None, effective_filters)?;
        if columns != def.columns {
            return Err(SchemaError::ParseError(format!(
                "materialized view \"{name}\" query output schema changed; drop and recreate the materialized view"
            )));
        }
        self.refresh_materialized_view(&def, &rows)
    }

    /// Rebuilds runtime custom extension indexes from current table rows when dirty.
    #[cfg(feature = "extensions")]
    fn refresh_extension_indexes(&mut self) -> Result<(), SchemaError> {
        let defs = self.extensions.index_defs();
        if defs.is_empty() {
            self.extensions.mark_indexes_clean();
            return Ok(());
        }
        for def in defs {
            let schema = match self.get_table(&def.table) {
                Ok(schema) => schema,
                Err(SchemaError::TableNotFound(_)) => continue,
                Err(err) => return Err(err),
            };
            let rows = self.scan_table_by_schema(&schema)?;
            self.extensions.rebuild_index(&def, &rows)?;
        }
        self.extensions.mark_indexes_clean();
        Ok(())
    }

    /// Sorts keyed rows in memory, or spills sorted runs to reserved storage keys
    /// when a `sort_memory_limit_bytes` budget is configured.
    fn sort_keyed_rows(
        &mut self,
        mut keyed: Vec<(Vec<Value>, Vec<Value>)>,
        order_spec: &[(bool, TextCollation)],
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        let sort_in_memory = |keyed: &mut Vec<(Vec<Value>, Vec<Value>)>| {
            keyed.sort_by(|(_, a), (_, b)| {
                for (term, (asc, collation)) in order_spec.iter().enumerate() {
                    let ord = cmp_values_collated(&a[term], &b[term], *collation);
                    if ord != Ordering::Equal {
                        return if *asc { ord } else { ord.reverse() };
                    }
                }
                Ordering::Equal
            });
        };
        let Some(limit) = self.sort_memory_limit_bytes else {
            sort_in_memory(&mut keyed);
            return Ok(keyed.into_iter().map(|(row, _)| row).collect());
        };
        let estimated: usize = keyed
            .iter()
            .map(|(row, keys)| row.len().saturating_mul(16) + keys.len().saturating_mul(16) + 64)
            .sum();
        if estimated <= limit {
            sort_in_memory(&mut keyed);
            return Ok(keyed.into_iter().map(|(row, _)| row).collect());
        }
        let seed = self.sql_seed_seq;
        let mut run_meta: Vec<(usize, u64)> = Vec::new();
        let mut run_idx = 0usize;
        let mut chunk: Vec<(Vec<Value>, Vec<Value>)> = Vec::new();
        let mut chunk_bytes = 0usize;
        let flush_chunk = |engine: &mut Self,
                               chunk: &mut Vec<(Vec<Value>, Vec<Value>)>,
                               run_idx: usize|
         -> Result<(usize, u64), SchemaError> {
            sort_in_memory(chunk);
            let mut batch = WriteBatch::new();
            for (seq, (row, keys)) in chunk.iter().enumerate() {
                let row_bytes = crate::codec::encode_row(row);
                let key_bytes = crate::codec::encode_row(keys);
                let mut payload =
                    Vec::with_capacity(8 + row_bytes.len() + key_bytes.len());
                payload.extend_from_slice(&(row_bytes.len() as u32).to_le_bytes());
                payload.extend_from_slice(&(key_bytes.len() as u32).to_le_bytes());
                payload.extend_from_slice(&row_bytes);
                payload.extend_from_slice(&key_bytes);
                let mut spill_key = Vec::with_capacity(32);
                spill_key.extend_from_slice(b"__sort:");
                spill_key.extend_from_slice(&seed.to_be_bytes());
                spill_key.extend_from_slice(&(run_idx as u32).to_be_bytes());
                spill_key.extend_from_slice(&(seq as u64).to_be_bytes());
                batch.put(spill_key, payload);
            }
            engine
                .store
                .apply_batch_owned(batch)
                .map_err(SchemaError::Io)?;
            let len = chunk.len();
            chunk.clear();
            Ok((run_idx, len as u64))
        };
        for (row, keys) in keyed.drain(..) {
            let item_bytes = row.len().saturating_mul(16) + keys.len().saturating_mul(16) + 64;
            if !chunk.is_empty() && chunk_bytes + item_bytes > limit {
                let meta = flush_chunk(self, &mut chunk, run_idx)?;
                run_meta.push(meta);
                run_idx += 1;
                chunk_bytes = 0;
            }
            chunk_bytes += item_bytes;
            chunk.push((row, keys));
        }
        if !chunk.is_empty() {
            let meta = flush_chunk(self, &mut chunk, run_idx)?;
            run_meta.push(meta);
        }
        let decode_item = |payload: &[u8]| -> Result<(Vec<Value>, Vec<Value>), SchemaError> {
            if payload.len() < 8 {
                return Err(SchemaError::CorruptCatalog("truncated sort spill".to_string()));
            }
            let row_len = u32::from_le_bytes(payload[..4].try_into().unwrap()) as usize;
            let key_len = u32::from_le_bytes(payload[4..8].try_into().unwrap()) as usize;
            if 8usize.saturating_add(row_len).saturating_add(key_len) != payload.len() {
                return Err(SchemaError::CorruptCatalog("corrupt sort spill".to_string()));
            }
            let row = crate::codec::decode_row(&payload[8..8 + row_len])?;
            let keys = crate::codec::decode_row(&payload[8 + row_len..])?;
            Ok((row, keys))
        };
        let load_item = |engine: &Self,
                         run_id: usize,
                         seq: u64|
         -> Result<Option<(Vec<Value>, Vec<Value>)>, SchemaError> {
            let mut spill_key = Vec::with_capacity(32);
            spill_key.extend_from_slice(b"__sort:");
            spill_key.extend_from_slice(&seed.to_be_bytes());
            spill_key.extend_from_slice(&(run_id as u32).to_be_bytes());
            spill_key.extend_from_slice(&seq.to_be_bytes());
            match engine.store.get(&spill_key).map_err(SchemaError::Io)? {
                Some(payload) => Ok(Some(decode_item(&payload)?)),
                None => Ok(None),
            }
        };
        let mut heads: Vec<Option<(Vec<Value>, Vec<Value>)>> = Vec::with_capacity(run_meta.len());
        let mut seqs: Vec<u64> = vec![0; run_meta.len()];
        for (run_id, (_, _)) in run_meta.iter().enumerate() {
            heads.push(load_item(self, run_id, 0)?);
        }
        let mut out_rows: Vec<Vec<Value>> = Vec::new();
        loop {
            let mut best: Option<usize> = None;
            for (idx, head) in heads.iter().enumerate() {
                let Some((_, keys)) = head else { continue };
                let replace = match best {
                    None => true,
                    Some(b) => {
                        let (_, bkeys) = heads[b].as_ref().unwrap();
                        let mut ord = Ordering::Equal;
                        for (term, (asc, collation)) in order_spec.iter().enumerate() {
                            let cmp = cmp_values_collated(&keys[term], &bkeys[term], *collation);
                            if cmp != Ordering::Equal {
                                ord = if *asc { cmp } else { cmp.reverse() };
                                break;
                            }
                        }
                        ord == Ordering::Less
                    }
                };
                if replace {
                    best = Some(idx);
                }
            }
            let Some(idx) = best else { break };
            let (row, _keys) = heads[idx].take().unwrap();
            out_rows.push(row);
            seqs[idx] += 1;
            let next = if seqs[idx] < run_meta[idx].1 {
                load_item(self, idx, seqs[idx])?
            } else {
                None
            };
            heads[idx] = next;
        }
        let mut cleanup = WriteBatch::new();
        for (run_id, (_, len)) in run_meta.iter().enumerate() {
            for seq in 0..*len {
                let mut spill_key = Vec::with_capacity(32);
                spill_key.extend_from_slice(b"__sort:");
                spill_key.extend_from_slice(&seed.to_be_bytes());
                spill_key.extend_from_slice(&(run_id as u32).to_be_bytes());
                spill_key.extend_from_slice(&seq.to_be_bytes());
                cleanup.delete(spill_key);
            }
        }
        self.store
            .apply_batch_owned(cleanup)
            .map_err(SchemaError::Io)?;
        Ok(out_rows)
    }

    /// Refreshes all materialized views from their defining queries inside the
    /// current statement/transaction so DML and maintained rows commit atomically.
    fn snapshot_tables_for_ivm(
        &self,
    ) -> Result<BTreeMap<String, Vec<Vec<Value>>>, SchemaError> {
        let names = self.list_materialized_views()?;
        let mut defs = Vec::with_capacity(names.len());
        for name in names {
            if let Some(def) = self.get_materialized_view(&name)? {
                defs.push(def);
            }
        }
        let mut snapshots = BTreeMap::new();
        for table in self.list_tables()? {
            let referenced = defs.iter().any(|def| {
                sql_references_table(&def.query_sql, &table).unwrap_or(true)
            });
            if !referenced {
                continue;
            }
            let schema = self.get_table(&table)?;
            snapshots.insert(table, self.scan_table_by_schema(&schema)?);
        }
        Ok(snapshots)
    }

    fn compile_ivm_delta_plan(
        &self,
        schema: &TableSchema,
        predicates: &[Predicate],
        projection: &Projection,
    ) -> Result<Option<crate::ivm::CompiledDeltaPlan>, SchemaError> {
        if predicates
            .iter()
            .any(|p| predicate_has_subquery(p) || predicate_has_qualified_column(p))
        {
            return Ok(None);
        }
        let indices: Vec<usize> = match projection {
            Projection::All => (0..schema.columns.len()).collect(),
            Projection::Columns(names) => {
                let mut indices = Vec::with_capacity(names.len());
                for name in names {
                    let Some(idx) = schema.column_index(name) else {
                        return Ok(None);
                    };
                    indices.push(idx);
                }
                indices
            }
            Projection::Items(_) => return Ok(None),
        };
        let funcs = self.all_functions_map()?;
        let bound = bind_predicates(schema, predicates, &funcs)?;
        let filter_bound = bound;
        let filter_funcs = funcs;
        let plan = crate::ivm::CompiledDeltaPlan::new()
            .filter(move |row| row_matches(row, &filter_bound, &filter_funcs))
            .project(move |row| Ok(indices.iter().map(|&idx| row[idx].clone()).collect()));
        Ok(Some(plan))
    }

    fn incremental_materialized_view_rows(
        &self,
        def: &MaterializedViewDef,
        stmt: &Stmt,
        before_tables: &BTreeMap<String, Vec<Vec<Value>>>,
    ) -> Result<Option<Vec<Vec<Value>>>, SchemaError> {
        let Stmt::Select {
            projection,
            table,
            alias,
            as_of,
            valid_time,
            joins,
            predicates,
            group_by,
            having,
            distinct,
            order_by,
            limit,
            offset,
        } = stmt
        else {
            return Ok(None);
        };
        if alias.is_some()
            || as_of.is_some()
            || valid_time.is_some()
            || !joins.is_empty()
            || !group_by.is_empty()
            || !having.is_empty()
            || *distinct
            || !order_by.is_empty()
            || limit.is_some()
            || offset.is_some()
        {
            return Ok(None);
        }
        let schema = self.get_table(table)?;
        let Some(plan) = self.compile_ivm_delta_plan(&schema, predicates, projection)? else {
            return Ok(None);
        };
        let Some(old_base) = before_tables.get(table) else {
            return Ok(None);
        };
        let new_base = self.scan_table_by_schema(&schema)?;
        let base_delta =
            crate::ivm::ZSet::from_rows(old_base).diff(&crate::ivm::ZSet::from_rows(&new_base));
        let old_view_rows = self.load_materialized_view_rows(def)?;
        if base_delta.is_empty() {
            return Ok(Some(old_view_rows));
        }
        let view_delta = plan.apply(&base_delta)?;
        let mut new_view = crate::ivm::ZSet::from_rows(&old_view_rows);
        for (row, weight) in view_delta {
            new_view.add(row, weight);
        }
        Ok(Some(new_view.rows()))
    }

    fn maintain_materialized_views_sql(
        &mut self,
        filters: &[RowFilter],
        before_tables: Option<&BTreeMap<String, Vec<Vec<Value>>>>,
    ) -> Result<(), SchemaError> {
        let names = self.list_materialized_views()?;
        for (view_idx, name) in names.into_iter().enumerate() {
            let Some(def) = self.get_materialized_view(&name)? else {
                continue;
            };
            let stmt = parse_single_query(&def.query_sql)?;
            if def.filters.is_empty() && filters.is_empty() {
                if let Some(before) = before_tables {
                    if let Some(rows) =
                        self.incremental_materialized_view_rows(&def, &stmt, before)?
                    {
                        self.refresh_materialized_view(&def, &rows)?;
                        self.ivm_incremental_updates =
                            self.ivm_incremental_updates.saturating_add(1);
                        crate::yield_hooks::check_point(
                            self.current_session,
                            self.sql_seed_seq,
                            "ivm_view",
                            view_idx as u32,
                        )?;
                        continue;
                    }
                }
            }
            let effective_filters: &[RowFilter] = if def.filters.is_empty() {
                filters
            } else {
                &def.filters
            };
            let (columns, rows) =
                self.eval_subquery(&stmt, &BTreeMap::new(), None, effective_filters)?;
            if columns != def.columns {
                // Schema drift is reported by explicit REFRESH; keep serving the
                // last materialized rows rather than failing unrelated DML.
                continue;
            }
            self.refresh_materialized_view(&def, &rows)?;
            crate::yield_hooks::check_point(
                self.current_session,
                self.sql_seed_seq,
                "ivm_view",
                view_idx as u32,
            )?;
        }
        Ok(())
    }

    fn try_exec_fast_insert(&mut self, sql: &str) -> Option<Result<QueryResult, SchemaError>> {
        let mut pos = 0usize;
        let table_raw = parse_fast_insert_header(sql, &mut pos)?;
        let mut lower_buf = [0u8; 64];
        if table_raw.len() > lower_buf.len() {
            return None;
        }
        {
            let dst = &mut lower_buf[..table_raw.len()];
            dst.copy_from_slice(table_raw);
            dst.make_ascii_lowercase();
        }
        let table_lower: &[u8] = &lower_buf[..table_raw.len()];
        let table_name = std::str::from_utf8(table_lower).ok()?;
        if self.partition_parent(table_name).ok()?.is_some() {
            return None;
        }
        let (schema, value_order, value_names) =
            match self.table_schema_shared_for_insert(table_lower) {
                Ok(Some(plan)) => plan,
                _ => return None,
            };
        if schema.columns.iter().any(|col| col.generated.is_some()) {
            return None;
        }
        let bytes = sql.as_bytes();
        skip_sql_ws(bytes, &mut pos);
        let col_indices = if bytes.get(pos) == Some(&b'(') {
            Some(parse_fast_column_list(sql, &mut pos, &schema)?)
        } else {
            if !parse_fast_insert_values_keyword(sql, &mut pos) {
                return None;
            }
            None
        };
        let expected = col_indices
            .as_ref()
            .map_or(schema.columns.len(), |cols| cols.len());
        let mut rows = parse_fast_insert_rows(sql, &mut pos, expected)?;
        if let Some(col_indices) = col_indices {
            let identity = col_indices.len() == schema.columns.len()
                && col_indices
                    .iter()
                    .enumerate()
                    .all(|(i, &col)| i == col);
            if !identity {
                let mut mapped = Vec::with_capacity(rows.len());
                for row in rows {
                    if row.len() != col_indices.len() {
                        return None;
                    }
                    let mut full: Vec<Value> = schema
                        .columns
                        .iter()
                        .map(|col| col.default.clone().unwrap_or(Value::Null))
                        .collect();
                    for (val, &target) in row.into_iter().zip(&col_indices) {
                        full[target] = val;
                    }
                    mapped.push(full);
                }
                rows = mapped;
            }
        }
        let count = rows.len();
        self.mark_transaction_work();
        match self.insert_rows_with_schema_plan(
            &schema,
            rows,
            Some((value_order.as_slice(), value_names.as_slice())),
        ) {
            Ok(()) => Some(Ok(QueryResult::Command {
                tag: if count == 1 {
                    "INSERT 0 1".to_string()
                } else {
                    format!("INSERT 0 {count}")
                },
            })),
            Err(err) => Some(Err(err)),
        }
    }

    /// Parses and executes one or more semicolon-separated SQL statements.
    pub fn execute_sql(&mut self, sql: &str) -> Result<Vec<QueryResult>, SchemaError> {
        self.execute_sql_with_row_filters(sql, &[])
    }

    /// Executes SQL after substituting `$n` parameter tokens with typed SQL
    /// literals. Supports temporal clauses (`AS OF $1`, `FOR PORTION OF
    /// VALID_TIME FROM $1 TO $2`, valid-time bounds) as well as ordinary SQL.
    pub fn execute_sql_with_params(
        &mut self,
        sql: &str,
        params: &[Value],
    ) -> Result<Vec<QueryResult>, SchemaError> {
        let rendered = substitute_sql_params(sql, params)?;
        self.execute_sql_with_row_filters(&rendered, &[])
    }

    /// Executes SQL with equality row-level security filters enforced per table.
    pub fn execute_sql_with_row_filters(
        &mut self,
        sql: &str,
        row_filters: &[RowFilter],
    ) -> Result<Vec<QueryResult>, SchemaError> {
        self.refresh_clock_from_owned_env();
        let previous_filters = std::mem::replace(
            &mut self.active_row_filters,
            row_filters.to_vec(),
        );
        let seed = 0xA710_5EED_0000_0000u64 ^ self.sql_seed_seq;
        self.sql_seed_seq = self.sql_seed_seq.wrapping_add(1);
        let now_micros = self.sql_now_micros;
        let previous_hidden = SQL_HIDDEN_COLUMNS.with(|cell| {
            cell.replace(
                sql.contains(HIDDEN_SYSTEM_FROM)
                    || sql.contains(HIDDEN_SYSTEM_TO)
                    || sql.contains(HIDDEN_VALID_FROM)
                    || sql.contains(HIDDEN_VALID_TO),
            )
        });
        let result = with_sql_context(seed, now_micros, || {
            let has_materialized_views = !self.list_materialized_views()?.is_empty();
            if row_filters.is_empty()
                && !self.transaction_aborted()
                && !has_materialized_views
            {
                if let Some(outcome) = self.try_exec_fast_insert(sql) {
                    return match outcome {
                        Ok(result) => Ok(vec![result]),
                        Err(err) => {
                            self.mark_transaction_error();
                            Err(err)
                        }
                    };
                }
            }
            let tokens = match tokenize(sql) {
                Ok(tokens) => tokens,
                Err(err) => {
                    self.mark_transaction_error();
                    return Err(err);
                }
            };
            let mut parser = Parser {
                tokens: &tokens,
                pos: 0,
            };
            let stmts = match parser.parse_all() {
                Ok(stmts) => stmts,
                Err(err) => {
                    self.mark_transaction_error();
                    return Err(err);
                }
            };
            let mut results = Vec::with_capacity(stmts.len());

            for (stmt_idx, stmt) in stmts.into_iter().enumerate() {
                if self.transaction_aborted()
                    && !matches!(
                        stmt,
                        Stmt::Commit | Stmt::Rollback | Stmt::RollbackToSavepoint(_)
                    )
                {
                    return Err(SchemaError::TransactionAborted);
                }
                if let Err(err) = crate::yield_hooks::check_point(
                    self.current_session,
                    seed,
                    "statement",
                    stmt_idx as u32,
                ) {
                    self.mark_transaction_error();
                    return Err(err);
                }
                let is_data_dml = matches!(
                    &stmt,
                    Stmt::Insert { .. }
                        | Stmt::Update { .. }
                        | Stmt::Delete { .. }
                        | Stmt::Erase { .. }
                        | Stmt::TruncateTable { .. }
                );
                #[cfg(feature = "extensions")]
                let marks_extension_indexes_dirty = is_data_dml
                    || matches!(
                        &stmt,
                        Stmt::Begin { .. }
                            | Stmt::Commit
                            | Stmt::Rollback
                            | Stmt::Savepoint(_)
                            | Stmt::RollbackToSavepoint(_)
                            | Stmt::ReleaseSavepoint(_)
                    );
                #[cfg(feature = "extensions")]
                if self.extensions.indexes_dirty() {
                    if let Err(err) = self.refresh_extension_indexes() {
                        self.mark_transaction_error();
                        return Err(err);
                    }
                }
                if !matches!(
                    &stmt,
                    Stmt::Begin { .. }
                        | Stmt::Commit
                        | Stmt::Rollback
                        | Stmt::Savepoint(_)
                        | Stmt::RollbackToSavepoint(_)
                        | Stmt::ReleaseSavepoint(_)
                        | Stmt::SetTransactionIsolation(_)
                        | Stmt::ShowTransactionIsolation
                        | Stmt::ShowTransactionStatus
                ) {
                    self.mark_transaction_work();
                }
                let implicit_txn =
                    is_data_dml && has_materialized_views && !self.in_transaction();
                if implicit_txn {
                    self.begin_transaction()?;
                }
                let ivm_before = if is_data_dml && has_materialized_views {
                    match self.snapshot_tables_for_ivm() {
                        Ok(snapshot) => Some(snapshot),
                        Err(err) => {
                            if implicit_txn {
                                let _ = self.rollback_transaction();
                            }
                            self.mark_transaction_error();
                            return Err(err);
                        }
                    }
                } else {
                    None
                };
                match self.exec_stmt(stmt, row_filters) {
                    Ok(result) => {
                        if is_data_dml && has_materialized_views {
                            if let Err(err) = self.maintain_materialized_views_sql(
                                row_filters,
                                ivm_before.as_ref(),
                            ) {
                                if implicit_txn {
                                    let _ = self.rollback_transaction();
                                }
                                self.mark_transaction_error();
                                return Err(err);
                            }
                        }
                        if implicit_txn {
                            if let Err(err) = self.commit_transaction() {
                                self.mark_transaction_error();
                                return Err(err);
                            }
                        }
                        #[cfg(feature = "extensions")]
                        if marks_extension_indexes_dirty {
                            self.extensions.mark_indexes_dirty();
                        }
                        results.push(result);
                    }
                    Err(err) => {
                        if implicit_txn {
                            let _ = self.rollback_transaction();
                        }
                        self.mark_transaction_error();
                        return Err(err);
                    }
                }
            }
            Ok(results)
        });
        SQL_HIDDEN_COLUMNS.with(|cell| cell.set(previous_hidden));
        self.active_row_filters = previous_filters;
        result
    }

    /// Executes SQL with an explicit optimizer configuration (deterministic rules).
    pub fn execute_sql_with_optimizer_config(
        &mut self,
        sql: &str,
        config: OptimizerConfig,
    ) -> Result<Vec<QueryResult>, SchemaError> {
        self.execute_sql_with_row_filters_and_optimizer_config(sql, &[], config)
    }

    /// Executes SQL with explicit row filters and optimizer configuration.
    pub fn execute_sql_with_row_filters_and_optimizer_config(
        &mut self,
        sql: &str,
        row_filters: &[RowFilter],
        config: OptimizerConfig,
    ) -> Result<Vec<QueryResult>, SchemaError> {
        let previous = std::mem::replace(&mut self.optimizer_config, config);
        let result = self.execute_sql_with_row_filters(sql, row_filters);
        self.optimizer_config = previous;
        result
    }

    fn source_row_estimate(
        &self,
        name: &str,
        schema: &TableSchema,
        loaded_rows: usize,
        ctes: &BTreeMap<String, CteTable>,
    ) -> u64 {
        if let Some(cte) = ctes.get(name) {
            return cte.rows.len() as u64;
        }
        if schema.id == 0 {
            return loaded_rows as u64;
        }
        self.table_row_count_by_schema(schema)
            .unwrap_or(loaded_rows as u64)
    }

    fn exec_partition_aggregate(
        &mut self,
        schema: &TableSchema,
        children: &[String],
        predicates: &[Predicate],
        projection: &Projection,
        limit: Option<usize>,
        offset: Option<usize>,
        filters: &[RowFilter],
    ) -> Result<QueryResult, SchemaError> {
        struct ParentAgg {
            kind: AggKind,
            args: Vec<ScalarArg>,
            alias: Option<String>,
        }
        let mut specs: Vec<ParentAgg> = Vec::new();
        let Projection::Items(items) = projection else {
            return Err(SchemaError::ParseError(
                "partitioned parent aggregate queries require explicit aggregate items".to_string(),
            ));
        };
        for item in items {
            match item {
                SelectItem::Expr {
                    expr: ScalarArg::Aggregate { func, args },
                    alias,
                } => specs.push(ParentAgg {
                    kind: *func,
                    args: args.clone(),
                    alias: alias.clone(),
                }),
                SelectItem::Aggregate { func, alias } => {
                    let (kind, args) = match func {
                        WindowFunc::CountStar => (AggKind::CountStar, Vec::new()),
                        WindowFunc::Count(c) => {
                            (AggKind::Count, vec![ScalarArg::Column(c.clone())])
                        }
                        WindowFunc::Sum(c) => {
                            (AggKind::Sum, vec![ScalarArg::Column(c.clone())])
                        }
                        WindowFunc::Min(c) => {
                            (AggKind::Min, vec![ScalarArg::Column(c.clone())])
                        }
                        WindowFunc::Max(c) => {
                            (AggKind::Max, vec![ScalarArg::Column(c.clone())])
                        }
                        WindowFunc::Avg(c) => {
                            (AggKind::Avg, vec![ScalarArg::Column(c.clone())])
                        }
                        WindowFunc::RowNumber | WindowFunc::Rank => {
                            return Err(SchemaError::ParseError(
                                "window functions are not supported on partitioned parents"
                                    .to_string(),
                            ))
                        }
                    };
                    specs.push(ParentAgg {
                        kind,
                        args,
                        alias: alias.clone(),
                    });
                }
                _ => {
                    return Err(SchemaError::ParseError(
                        "partitioned parent aggregate queries may only project aggregate items"
                            .to_string(),
                    ))
                }
            }
        }
        let mut all_rows: Vec<Vec<Value>> = Vec::new();
        for child in children {
            let stmt = Stmt::Select {
                projection: Projection::All,
                table: child.clone(),
                alias: None,
                as_of: None,
                valid_time: None,
                joins: Vec::new(),
                predicates: predicates.to_vec(),
                group_by: Vec::new(),
                having: Vec::new(),
                distinct: false,
                order_by: Vec::new(),
                limit: None,
                offset: None,
            };
            match self.exec_stmt(stmt, filters)? {
                QueryResult::Rows { rows, .. } => all_rows.extend(rows),
                _ => {}
            }
        }
        let funcs = self.all_functions_map()?;
        let joined = join_columns_from_schema(schema, &schema.name);
        let mut columns: Vec<(String, ColumnType)> = Vec::with_capacity(specs.len());
        let mut row: Vec<Value> = Vec::with_capacity(specs.len());
        for spec in specs {
            let bound_args = if spec.args.is_empty() {
                Vec::new()
            } else {
                bind_scalar_args(&spec.args, &joined)?
            };
            let eval_arg0 = |row: &[Value], funcs: &BTreeMap<String, FunctionDef>| -> Result<Value, SchemaError> {
                if bound_args.is_empty() {
                    return Ok(Value::Null);
                }
                eval_scalar_expr(&bound_args[0], row, funcs, 0)
            };
            let value = match spec.kind {
                AggKind::CountStar => Value::Int(all_rows.len() as i64),
                AggKind::Count => {
                    let mut count = 0i64;
                    for r in &all_rows {
                        if !eval_arg0(r, &funcs)?.is_null() {
                            count += 1;
                        }
                    }
                    Value::Int(count)
                }
                AggKind::CountDistinct => {
                    let collation = spec
                        .args
                        .first()
                        .and_then(|arg| {
                            let bound =
                                bind_scalar_args(std::slice::from_ref(arg), &joined).ok()?;
                            bound.first().map(expression_collation)
                        })
                        .unwrap_or(TextCollation::Binary);
                    let mut seen = BTreeSet::new();
                    for r in &all_rows {
                        let v = eval_arg0(r, &funcs)?;
                        if !v.is_null() {
                            seen.insert(crate::codec::encode_key_value(
                                &collation_key_value(v, collation),
                            ));
                        }
                    }
                    Value::Int(seen.len() as i64)
                }
                AggKind::Sum => {
                    let mut acc: Option<Value> = None;
                    for r in &all_rows {
                        let v = eval_arg0(r, &funcs)?;
                        if v.is_null() {
                            continue;
                        }
                        acc = Some(match (acc, v) {
                            (None, v) => v,
                            (Some(Value::Int(a)), Value::Int(b)) => Value::Int(a + b),
                            (Some(Value::Float(a)), Value::Float(b)) => Value::Float(a + b),
                            (Some(Value::Int(a)), Value::Float(b)) => Value::Float(a as f64 + b),
                            (Some(Value::Float(a)), Value::Int(b)) => Value::Float(a + b as f64),
                            (Some(other), _) => {
                                return Err(SchemaError::TypeMismatch {
                                    expected: ColumnType::Float,
                                    got: format!("{other:?}"),
                                })
                            }
                        });
                    }
                    acc.unwrap_or(Value::Null)
                }
                AggKind::Min | AggKind::Max => {
                    let collation = spec
                        .args
                        .first()
                        .and_then(|arg| {
                            let bound = bind_scalar_args(std::slice::from_ref(arg), &joined).ok()?;
                            bound.first().map(expression_collation)
                        })
                        .unwrap_or(TextCollation::Binary);
                    let mut best: Option<Value> = None;
                    for r in &all_rows {
                        let v = eval_arg0(r, &funcs)?;
                        if v.is_null() {
                            continue;
                        }
                        best = Some(match best {
                            None => v,
                            Some(cur) => {
                                let ord = cmp_values_collated(&v, &cur, collation);
                                let take = if matches!(spec.kind, AggKind::Min) {
                                    ord == Ordering::Less
                                } else {
                                    ord == Ordering::Greater
                                };
                                if take { v } else { cur }
                            }
                        });
                    }
                    best.unwrap_or(Value::Null)
                }
                AggKind::Avg => {
                    let mut sum = 0.0f64;
                    let mut count = 0usize;
                    for r in &all_rows {
                        let v = eval_arg0(r, &funcs)?;
                        if v.is_null() {
                            continue;
                        }
                        let num = match v {
                            Value::Int(i) => i as f64,
                            Value::Float(f) => f,
                            other => {
                                return Err(SchemaError::TypeMismatch {
                                    expected: ColumnType::Float,
                                    got: format!("{other:?}"),
                                })
                            }
                        };
                        sum += num;
                        count += 1;
                    }
                    if count == 0 {
                        Value::Null
                    } else {
                        Value::Float(sum / count as f64)
                    }
                }
            };
            let col_type = match &value {
                Value::Int(_) => ColumnType::Int,
                Value::Float(_) => ColumnType::Float,
                Value::Bool(_) => ColumnType::Bool,
                Value::Text(_) => ColumnType::Text,
                Value::Blob(_) => ColumnType::Blob,
                Value::Date(_) => ColumnType::Date,
                Value::Timestamp(_) => ColumnType::Timestamp,
                Value::TimestampTz(_) => ColumnType::TimestampTz,
                Value::Uuid(_) => ColumnType::Uuid,
                Value::Jsonb(_) => ColumnType::Jsonb,
                Value::Array(_) => ColumnType::Array,
                Value::Inet(_) => ColumnType::Inet,
                Value::Null => match spec.kind {
                    AggKind::CountStar | AggKind::Count | AggKind::CountDistinct => ColumnType::Int,
                    AggKind::Avg => ColumnType::Float,
                    _ => match spec.args.first() {
                        Some(ScalarArg::Column(name)) => schema
                            .column_index(name)
                            .map(|i| schema.columns[i].col_type)
                            .unwrap_or(ColumnType::Text),
                        _ => ColumnType::Text,
                    },
                },
            };
            let name = spec
                .alias
                .unwrap_or_else(|| spec.kind.name().to_string());
            columns.push((name, col_type));
            row.push(value);
        }
        let mut rows = vec![row];
        let offset_n = offset.unwrap_or(0);
        let rows = if offset_n >= rows.len() {
            Vec::new()
        } else if offset_n > 0 {
            rows.split_off(offset_n)
        } else {
            rows
        };
        let rows = match limit {
            Some(0) => Vec::new(),
            Some(n) if n < rows.len() => rows.into_iter().take(n).collect(),
            _ => rows,
        };
        Ok(QueryResult::Rows {
            columns,
            rows,
            plan: ScanPlan::FullTableScan,
        })
    }

    fn fetch_candidates(
        &self,
        schema: &TableSchema,
        bound: &[BoundPred],
        selected: Option<&[usize]>,
    ) -> Result<(Vec<Vec<Value>>, ScanPlan), SchemaError> {
        if schema.valid_time.is_some() {
            let rows = match selected {
                Some(selected) => self.scan_table_by_schema_projected(schema, selected)?,
                None => self.scan_table_by_schema(schema)?,
            };
            return Ok((rows, ScanPlan::FullTableScan));
        }
        #[derive(Default)]
        struct ColBounds {
            eq: Option<Value>,
            lower: Option<(Value, bool)>,
            upper: Option<(Value, bool)>,
            in_values: Option<Vec<Value>>,
        }

        fn add_lower(
            entry: &mut ColBounds,
            val: &Value,
            inclusive: bool,
            collation: TextCollation,
        ) {
            if entry.lower.as_ref().map_or(true, |(existing, _)| {
                cmp_values_collated(val, existing, collation) == Ordering::Greater
            }) {
                entry.lower = Some((val.clone(), inclusive));
            }
        }

        fn add_upper(
            entry: &mut ColBounds,
            val: &Value,
            inclusive: bool,
            collation: TextCollation,
        ) {
            if entry.upper.as_ref().map_or(true, |(existing, _)| {
                cmp_values_collated(val, existing, collation) == Ordering::Less
            }) {
                entry.upper = Some((val.clone(), inclusive));
            }
        }

        fn collect_narrowing(
            pred: &BoundPred,
            bounds: &mut BTreeMap<usize, ColBounds>,
            schema: &TableSchema,
        ) {
            let collation = schema.columns[pred.col_idx].collation;
            match &pred.kind {
                BoundPredKind::Cmp(CmpOp::Eq, val, collation) => {
                    bounds.entry(pred.col_idx).or_default().eq = Some(val.clone());
                    let _ = collation;
                }
                BoundPredKind::Cmp(CmpOp::Lt, val, collation) => {
                    add_upper(
                        bounds.entry(pred.col_idx).or_default(),
                        val,
                        false,
                        *collation,
                    );
                }
                BoundPredKind::Cmp(CmpOp::Le, val, collation) => {
                    add_upper(
                        bounds.entry(pred.col_idx).or_default(),
                        val,
                        true,
                        *collation,
                    );
                }
                BoundPredKind::Cmp(CmpOp::Gt, val, collation) => {
                    add_lower(
                        bounds.entry(pred.col_idx).or_default(),
                        val,
                        false,
                        *collation,
                    );
                }
                BoundPredKind::Cmp(CmpOp::Ge, val, collation) => {
                    add_lower(
                        bounds.entry(pred.col_idx).or_default(),
                        val,
                        true,
                        *collation,
                    );
                }
                BoundPredKind::InList {
                    values,
                    negated: false,
                    ..
                } => {
                    bounds
                        .entry(pred.col_idx)
                        .or_default()
                        .in_values
                        .get_or_insert_with(|| values.clone());
                }
                BoundPredKind::Between {
                    low,
                    high,
                    negated: false,
                    collation,
                } => {
                    if !low.is_null()
                        && !high.is_null()
                        && cmp_values_collated(low, high, *collation) != Ordering::Greater
                    {
                        let entry = bounds.entry(pred.col_idx).or_default();
                        add_lower(entry, low, true, *collation);
                        add_upper(entry, high, true, *collation);
                    }
                }
                BoundPredKind::Like {
                    pattern,
                    case_insensitive: false,
                    negated: false,
                } if collation == TextCollation::Binary => match like_shape(pattern) {
                    LikeShape::Exact(text) => {
                        bounds.entry(pred.col_idx).or_default().eq =
                            Some(Value::Text(text));
                    }
                    LikeShape::Prefix { lower, upper } => {
                        let entry = bounds.entry(pred.col_idx).or_default();
                        add_lower(entry, &Value::Text(lower), true, collation);
                        if let Some(upper) = upper {
                            add_upper(entry, &Value::Text(upper), false, collation);
                        }
                    }
                    LikeShape::Unbounded => {}
                },
                BoundPredKind::And(subs) => {
                    for sub in subs {
                        collect_narrowing(sub, bounds, schema);
                    }
                }
                BoundPredKind::Const(_)
                | BoundPredKind::Cmp(CmpOp::Neq, ..)
                | BoundPredKind::CmpColumn { .. }
                | BoundPredKind::IsNull(_)
                | BoundPredKind::IsBool { .. }
                | BoundPredKind::Like { .. }
                | BoundPredKind::InList { .. }
                | BoundPredKind::Between { .. }
                | BoundPredKind::ScalarCmp { .. }
                | BoundPredKind::ExprBool(_)
                | BoundPredKind::Or(_)
                | BoundPredKind::Not(_) => {}
            }
        }

        let mut bounds: BTreeMap<usize, ColBounds> = BTreeMap::new();
        for p in bound {
            collect_narrowing(p, &mut bounds, schema);
        }
        let jsonb_eq = bound
            .iter()
            .find_map(|p| jsonb_index_eq_candidate(schema, p));
        if bounds.is_empty() && jsonb_eq.is_none() {
            let rows = self.scan_rows_by_schema(schema, selected)?;
            return Ok((rows, ScanPlan::FullTableScan));
        }

        #[derive(Debug)]
        enum AccessPath {
            PkEq(Value),
            PkRange {
                lower: Option<(Value, bool)>,
                upper: Option<(Value, bool)>,
            },
            IndexEq {
                col_idx: usize,
                val: Value,
            },
            IndexRange {
                col_idx: usize,
                lower: Option<(Value, bool)>,
                upper: Option<(Value, bool)>,
            },
            JsonbIndexEq {
                index_id: u16,
                val: Value,
            },
            #[cfg(feature = "extensions")]
            ExtensionIndex {
                name: String,
                rows: Vec<Vec<Value>>,
            },
            FullScan,
        }

        let total_rows = self.table_row_count_by_schema(schema)? as f64;
        if total_rows > 1.0 {
            if let Some(col) = bounds.get(&schema.pk_idx) {
                if let Some(val) = &col.eq {
                    if !val.is_null() {
                        let row = match selected {
                            Some(selected) => {
                                self.get_by_pk_by_schema_projected(schema, val, selected)?
                            }
                            None => self.get_by_pk_by_schema(schema, val)?,
                        };
                        let rows = match row {
                            Some(row) => vec![row],
                            None => Vec::new(),
                        };
                        return Ok((rows, ScanPlan::PrimaryKeyLookup));
                    }
                }
            }
        }
        let stats = self.load_table_stats_by_schema(schema)?;
        if let Some(stats) = &stats {
            for (&col_idx, col) in &bounds {
                if !schema
                    .indexes
                    .iter()
                    .any(|idx| idx.zone_map && idx.column_idx == col_idx)
                {
                    continue;
                }
                let col_name = &schema.columns[col_idx].name;
                let Some(column_stats) = stats.columns.get(col_name) else {
                    continue;
                };
                if let (Some(min), Some(max)) = (&column_stats.min, &column_stats.max) {
                    let collation = schema.columns[col_idx].collation;
                    let mut impossible = false;
                    if let Some(val) = &col.eq {
                        if !val.is_null()
                            && (cmp_values_collated(val, min, collation) == Ordering::Less
                                || cmp_values_collated(val, max, collation)
                                    == Ordering::Greater)
                        {
                            impossible = true;
                        }
                    }
                    if let Some((lower, inclusive)) = &col.lower {
                        let ord = cmp_values_collated(lower, max, collation);
                        if ord == Ordering::Greater
                            || (!*inclusive && ord == Ordering::Equal)
                        {
                            impossible = true;
                        }
                    }
                    if let Some((upper, inclusive)) = &col.upper {
                        let ord = cmp_values_collated(upper, min, collation);
                        if ord == Ordering::Less || (!*inclusive && ord == Ordering::Equal) {
                            impossible = true;
                        }
                    }
                    if let Some(values) = &col.in_values {
                        if values.iter().all(|v| {
                            v.is_null()
                                || cmp_values_collated(v, min, collation) == Ordering::Less
                                || cmp_values_collated(v, max, collation)
                                    == Ordering::Greater
                        }) {
                            impossible = true;
                        }
                    }
                    if impossible {
                        return Ok((Vec::new(), ScanPlan::ZoneMapSkip));
                    }
                }
            }
        }
        let full_cost = total_rows;
        let mut best: (f64, AccessPath) = (full_cost, AccessPath::FullScan);
        let index_batch_cost = 1.5;
        if let Some((index_id, val)) = jsonb_eq {
            let cost = 1.0 + index_batch_cost;
            if cost < best.0 {
                best = (cost, AccessPath::JsonbIndexEq { index_id, val });
            }
        }
        #[cfg(feature = "extensions")]
        for (&col_idx, col) in &bounds {
            let Some(val) = &col.eq else { continue };
            if val.is_null() {
                continue;
            }
            if let Some((name, rows)) = self.extensions.lookup_index(&schema.name, col_idx, val) {
                let cost = 1.0 + rows.len() as f64 * 0.2;
                if cost < best.0 {
                    best = (cost, AccessPath::ExtensionIndex { name, rows });
                }
            }
        }

        for (&col_idx, col) in &bounds {
            let col_name = &schema.columns[col_idx].name;
            if let Some(val) = &col.eq {
                if val.is_null() {
                    continue;
                }
                if col_idx == schema.pk_idx {
                    let cost = 1.0;
                    if cost < best.0 {
                        best = (cost, AccessPath::PkEq(val.clone()));
                    }
                } else if let Some(idx) = schema.index_for_column(col_idx) {
                    let query_collation = schema.columns[col_idx].collation;
                    let idx_collation = crate::catalog::effective_index_collation(schema, idx, 0);
                    if !index_collation_covers(idx_collation, query_collation) {
                        continue;
                    }
                    let est_rows = if idx.unique {
                        1.0
                    } else {
                        match stats
                            .as_ref()
                            .and_then(|s| s.estimate_eq_rows(col_name, val))
                        {
                            Some(rows) => rows.max(0.0),
                            None => (total_rows * 0.1).max(1.0),
                        }
                    };
                    let cost = 1.0 + est_rows * index_batch_cost;
                    if cost < best.0 {
                        best = (
                            cost,
                            AccessPath::IndexEq {
                                col_idx,
                                val: val.clone(),
                            },
                        );
                    }
                }
            } else if let Some(in_values) = &col.in_values {
                let non_null: Vec<&Value> =
                    in_values.iter().filter(|v| !v.is_null()).collect();
                if non_null.is_empty() {
                    continue;
                }
                let sort_collation = schema.columns[col_idx].collation;
                let mut min_val = non_null[0].clone();
                let mut max_val = non_null[0].clone();
                for value in non_null.iter().skip(1) {
                    if cmp_values_collated(value, &min_val, sort_collation) == Ordering::Less {
                        min_val = (*value).clone();
                    }
                    if cmp_values_collated(value, &max_val, sort_collation) == Ordering::Greater {
                        max_val = (*value).clone();
                    }
                }
                let lower = Some((min_val, true));
                let upper = Some((max_val, true));
                let stats_rows = stats
                    .as_ref()
                    .and_then(|s| s.estimate_in_rows(col_name, in_values));
                if col_idx == schema.pk_idx {
                    let est_rows = stats_rows
                        .unwrap_or_else(|| {
                            ((total_rows * 0.1) * non_null.len() as f64)
                                .min(total_rows)
                                .max(1.0)
                        })
                        .max(0.0);
                    let cost = 1.0 + est_rows * 0.6;
                    if cost < best.0 {
                        best = (
                            cost,
                            AccessPath::PkRange { lower, upper },
                        );
                    }
                } else if let Some(idx) = schema.index_for_column(col_idx) {
                    let query_collation = schema.columns[col_idx].collation;
                    let idx_collation = crate::catalog::effective_index_collation(schema, idx, 0);
                    if idx_collation != query_collation {
                        continue;
                    }
                    let est_rows = if idx.unique {
                        stats_rows
                            .map(|rows| rows.min(non_null.len() as f64))
                            .unwrap_or(non_null.len() as f64)
                    } else {
                        stats_rows
                            .unwrap_or_else(|| {
                                ((total_rows * 0.1) * non_null.len() as f64)
                                    .min(total_rows)
                                    .max(1.0)
                            })
                            .max(0.0)
                    };
                    let cost = 1.0 + est_rows * index_batch_cost;
                    if cost < best.0 {
                        best = (
                            cost,
                            AccessPath::IndexRange {
                                col_idx,
                                lower,
                                upper,
                            },
                        );
                    }
                }
            } else if col.lower.is_some() || col.upper.is_some() {
                let stats_rows = stats.as_ref().and_then(|s| {
                    s.estimate_range_rows(
                        col_name,
                        col.lower.as_ref().map(|(v, inc)| (v, *inc)),
                        col.upper.as_ref().map(|(v, inc)| (v, *inc)),
                    )
                });
                let est_rows = stats_rows.unwrap_or_else(|| {
                    let selectivity = if col.lower.is_some() && col.upper.is_some() {
                        0.1
                    } else {
                        0.33
                    };
                    (total_rows * selectivity).max(1.0)
                });
                let est_rows = est_rows.max(0.0);
                if col_idx == schema.pk_idx {
                    // Row keys are already ordered by primary key; approximate a
                    // sequential range scan cost.
                    let cost = 1.0 + est_rows * 0.6;
                    if cost < best.0 {
                        best = (
                            cost,
                            AccessPath::PkRange {
                                lower: col.lower.clone(),
                                upper: col.upper.clone(),
                            },
                        );
                    }
                } else if let Some(idx) = schema.index_for_column(col_idx) {
                    let query_collation = schema.columns[col_idx].collation;
                    let idx_collation = crate::catalog::effective_index_collation(schema, idx, 0);
                    if idx_collation != query_collation {
                        continue;
                    }
                    let cost = 1.0 + est_rows * index_batch_cost;
                    if cost < best.0 {
                        best = (
                            cost,
                            AccessPath::IndexRange {
                                col_idx,
                                lower: col.lower.clone(),
                                upper: col.upper.clone(),
                            },
                        );
                    }
                }
            }
        }

        match best.1 {
            AccessPath::PkEq(val) => {
                let row = match selected {
                    Some(selected) => {
                        self.get_by_pk_by_schema_projected(schema, &val, selected)?
                    }
                    None => self.get_by_pk_by_schema(schema, &val)?,
                };
                let rows = match row {
                    Some(r) => vec![r],
                    None => Vec::new(),
                };
                Ok((rows, ScanPlan::PrimaryKeyLookup))
            }
            AccessPath::PkRange { lower, upper } => {
                let lower = lower.as_ref().map(|(v, inc)| (v, *inc));
                let upper = upper.as_ref().map(|(v, inc)| (v, *inc));
                let rows = match selected {
                    Some(selected) => self.lookup_by_pk_range_by_schema_projected(
                        schema, lower, upper, selected,
                    )?,
                    None => self.lookup_by_pk_range_by_schema(schema, lower, upper)?,
                };
                Ok((rows, ScanPlan::PrimaryKeyRangeScan))
            }
            AccessPath::IndexEq { col_idx, val } => {
                let idx_def = schema.index_for_column(col_idx).ok_or_else(|| {
                    SchemaError::CorruptCatalog("index disappeared during planning".to_string())
                })?;
                let rows = match selected {
                    Some(selected) => self.lookup_by_index_by_schema_projected(
                        schema, idx_def.id, &val, selected,
                    )?,
                    None => self.lookup_by_index_by_schema(schema, idx_def.id, &val)?,
                };
                Ok((rows, ScanPlan::IndexScan(idx_def.name.clone())))
            }
            AccessPath::IndexRange {
                col_idx,
                lower,
                upper,
            } => {
                let idx_def = schema.index_for_column(col_idx).ok_or_else(|| {
                    SchemaError::CorruptCatalog("index disappeared during planning".to_string())
                })?;
                let lower = lower.as_ref().map(|(v, inc)| (v, *inc));
                let upper = upper.as_ref().map(|(v, inc)| (v, *inc));
                let rows = match selected {
                    Some(selected) => self.lookup_by_index_range_by_schema_projected(
                        schema, idx_def.id, lower, upper, selected,
                    )?,
                    None => {
                        self.lookup_by_index_range_by_schema(schema, idx_def.id, lower, upper)?
                    }
                };
                Ok((rows, ScanPlan::IndexRangeScan(idx_def.name.clone())))
            }
            #[cfg(feature = "extensions")]
            AccessPath::ExtensionIndex { name, rows } => {
                Ok((rows, ScanPlan::IndexScan(format!("extension:{name}"))))
            }
            AccessPath::JsonbIndexEq { index_id, val } => {
                let idx_def = schema
                    .indexes
                    .iter()
                    .find(|idx| idx.id == index_id)
                    .ok_or_else(|| {
                        SchemaError::CorruptCatalog("JSONB index disappeared".to_string())
                    })?;
                let rows = self.lookup_by_index_raw_by_schema(schema, index_id, &val)?;
                Ok((rows, ScanPlan::IndexScan(idx_def.name.clone())))
            }
            AccessPath::FullScan => {
                let rows = self.scan_rows_by_schema(schema, selected)?;
                Ok((rows, ScanPlan::FullTableScan))
            }
        }
    }

    fn scan_rows_by_schema(
        &self,
        schema: &TableSchema,
        selected: Option<&[usize]>,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        match selected {
            Some(selected) => self.scan_table_by_schema_projected(schema, selected),
            None => self.scan_table_by_schema(schema),
        }
    }

    fn single_table_optimized_predicates(
        &self,
        predicates: Vec<Predicate>,
    ) -> (Vec<Predicate>, bool) {
        let optimized = if self.optimizer_config.predicate_simplification {
            simplify_filter_predicates(&predicates)
        } else {
            predicates
        };
        let always_false = optimized.iter().any(|predicate| {
            matches!(predicate, Predicate::Const(Some(false)) | Predicate::Const(None))
        });
        (optimized, always_false)
    }

    fn fast_count_all_result(
        &self,
        projection: &Projection,
        schema: &TableSchema,
        group_by: &[KeyExpr],
        having: &[HavingPred],
        order_by: &[(KeyExpr, bool)],
        limit: Option<usize>,
        offset: Option<usize>,
    ) -> Option<Result<QueryResult, SchemaError>> {
        if !group_by.is_empty() || !having.is_empty() || !order_by.is_empty() {
            return None;
        }
        let Projection::Items(items) = projection else {
            return None;
        };
        if items.len() != 1 {
            return None;
        }
        let SelectItem::Aggregate {
            func: WindowFunc::CountStar,
            alias,
        } = &items[0]
        else {
            return None;
        };
        let count = match self.table_row_count_by_schema(schema) {
            Ok(count) => count,
            Err(err) => return Some(Err(err)),
        };
        let rows = apply_offset_limit(vec![vec![Value::Int(count as i64)]], offset, limit);
        Some(Ok(QueryResult::Rows {
            columns: vec![(
                alias.clone().unwrap_or_else(|| "count".to_string()),
                ColumnType::Int,
            )],
            rows,
            plan: ScanPlan::FullTableScan,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn exec_select_grouped_simple(
        &self,
        projection: Projection,
        table: &str,
        alias: Option<&str>,
        schema: &TableSchema,
        predicates: &[Predicate],
        group_by: &[KeyExpr],
        having: &[HavingPred],
        distinct: bool,
        order_by: &[(KeyExpr, bool)],
        limit: Option<usize>,
        offset: Option<usize>,
        filters: &[RowFilter],
    ) -> Result<QueryResult, SchemaError> {
        let funcs = self.all_functions_map()?;
        let empty_ctes = BTreeMap::new();
        let columns = join_columns_from_schema(schema, alias.unwrap_or(table));
        validate_predicates_for_columns(&columns, None, predicates, &funcs)?;
        let (optimized_predicates, always_false) =
            self.single_table_optimized_predicates(predicates.to_vec());
        let bindable: Vec<Predicate> = optimized_predicates
            .iter()
            .filter(|predicate| is_inner_bindable(&columns, predicate))
            .cloned()
            .collect();
        let residual_preds: Vec<&Predicate> = optimized_predicates
            .iter()
            .filter(|predicate| !is_inner_bindable(&columns, predicate))
            .collect();
        let bound = bind_predicates_joined(&columns, &bindable, &funcs)?;
        let selected = projected_columns_for_select(
            schema,
            &projection,
            &optimized_predicates,
            group_by,
            having,
            order_by,
        );
        let plan = if always_false {
            ScanPlan::EmptyResult
        } else {
            ScanPlan::FullTableScan
        };
        if !always_false && bound.is_empty() && residual_preds.is_empty() {
            if let Some(selected_cols) = selected.as_deref() {
                return self.exec_grouped_select(
                    projection,
                    &columns,
                    GroupedRowInput::ProjectedScan {
                        schema,
                        selected: selected_cols,
                    },
                    group_by,
                    having,
                    distinct,
                    order_by,
                    limit,
                    offset,
                    plan,
                    &funcs,
                    &empty_ctes,
                    filters,
                );
            }
        }
        let candidates = if always_false {
            Vec::new()
        } else {
            self.fetch_candidates(schema, &bound, selected.as_deref())?.0
        };
        let mut matched: Vec<Vec<Value>> = Vec::new();
        if !always_false {
            if bound.is_empty() && residual_preds.is_empty() {
                matched = candidates;
            } else {
                let empty_ctes = BTreeMap::new();
                for (row_idx, row) in candidates.into_iter().enumerate() {
                    crate::yield_hooks::check_rows(
                        self.current_session,
                        self.sql_seed_seq,
                        "select_scan",
                        0,
                        row_idx,
                    )?;
                    if !row_matches(&row, &bound, &funcs)? {
                        continue;
                    }
                    if self.row_matches_residual_preds(
                        &columns,
                        &row,
                        &residual_preds,
                        None,
                        &empty_ctes,
                        filters,
                        &funcs,
                    )? {
                        matched.push(row);
                    }
                }
            }
        }
        self.exec_grouped_select(
            projection,
            &columns,
            GroupedRowInput::Rows(&matched),
            group_by,
            having,
            distinct,
            order_by,
            limit,
            offset,
            plan,
            &funcs,
            &empty_ctes,
            filters,
        )
    }

    fn schema_for_collations(
        &self,
        name: &str,
        ctes: &BTreeMap<String, CteTable>,
        filters: &[RowFilter],
        depth: usize,
    ) -> Result<TableSchema, SchemaError> {
        if depth > 32 {
            return Err(SchemaError::ParseError(
                "view nesting too deep while deriving output collations".to_string(),
            ));
        }
        if let Some(cte) = ctes.get(name) {
            let columns = cte
                .columns
                .iter()
                .enumerate()
                .map(|(idx, (col_name, col_type))| ColumnDef {
                    name: col_name.clone(),
                    col_type: *col_type,
                    nullable: true,
                    primary_key: false,
                    unique: false,
                    default: None,
                    generated: None,
                    collation: cte
                        .collations
                        .get(idx)
                        .copied()
                        .unwrap_or(TextCollation::Binary),
                })
                .collect();
            return Ok(TableSchema {
                id: 0,
                name: name.to_string(),
                columns,
                pk_idx: 0,
                indexes: Vec::new(),
                next_index_id: 1,
                checks: Vec::new(),
                foreign_keys: Vec::new(),
                valid_time: None,
                system_time: None,
            });
        }
        if let Some(schema) = self.table_schema(name)? {
            return Ok(augment_temporal_query_schema(&schema));
        }
        if let Some(def) = self.get_materialized_view(name)? {
            let stmt = parse_single_query(&def.query_sql)?;
            let collations = self.query_output_collations(
                &stmt,
                &BTreeMap::new(),
                filters,
                depth + 1,
            )?;
            let mut schema = materialized_view_table_schema(&def);
            for (idx, col) in schema.columns.iter_mut().enumerate() {
                col.collation = collations
                    .get(idx)
                    .copied()
                    .unwrap_or(TextCollation::Binary);
            }
            return Ok(schema);
        }
        #[cfg(feature = "extensions")]
        if self.extensions.virtual_table(name).is_some() {
            return self.virtual_table_schema(name);
        }
        if let Some(sql) = self.get_view_sql(name)? {
            let stmt = parse_single_query(&sql)?;
            let (columns, _) =
                self.eval_subquery(&stmt, &BTreeMap::new(), None, filters)?;
            let collations = self.query_output_collations(
                &stmt,
                &BTreeMap::new(),
                filters,
                depth + 1,
            )?;
            let columns = columns
                .into_iter()
                .enumerate()
                .map(|(idx, (col_name, col_type))| ColumnDef {
                    name: col_name,
                    col_type,
                    nullable: true,
                    primary_key: false,
                    unique: false,
                    default: None,
                    generated: None,
                    collation: collations
                        .get(idx)
                        .copied()
                        .unwrap_or(TextCollation::Binary),
                })
                .collect();
            return Ok(TableSchema {
                id: 0,
                name: name.to_string(),
                columns,
                pk_idx: 0,
                indexes: Vec::new(),
                next_index_id: 1,
                checks: Vec::new(),
                foreign_keys: Vec::new(),
                valid_time: None,
                system_time: None,
            });
        }
        Err(SchemaError::TableNotFound(name.to_string()))
    }

    fn query_output_collations(
        &self,
        stmt: &Stmt,
        ctes: &BTreeMap<String, CteTable>,
        filters: &[RowFilter],
        depth: usize,
    ) -> Result<Vec<TextCollation>, SchemaError> {
        if depth > 32 {
            return Err(SchemaError::ParseError(
                "view nesting too deep while deriving output collations".to_string(),
            ));
        }
        match stmt {
            Stmt::With { ctes: inner, body } => {
                let mut map: BTreeMap<String, CteTable> = ctes.clone();
                for (name, query) in inner {
                    let (columns, rows) =
                        self.eval_subquery(query, &map, None, filters)?;
                    let collations =
                        self.query_output_collations(query, &map, filters, depth + 1)?;
                    map.insert(name.clone(), CteTable { columns, collations, rows });
                }
                self.query_output_collations(body, &map, filters, depth + 1)
            }
            Stmt::Select {
                projection,
                table,
                alias,
                joins,
                ..
            } => {
                let base_schema =
                    self.schema_for_collations(table, ctes, filters, depth + 1)?;
                let base_qualifier = alias.as_deref().unwrap_or(table);
                let mut columns = join_columns_from_schema(&base_schema, base_qualifier);
                for join in joins {
                    let schema =
                        self.schema_for_collations(&join.table, ctes, filters, depth + 1)?;
                    let qualifier = join.alias.as_deref().unwrap_or(&join.table);
                    columns.extend(join_columns_from_schema(&schema, qualifier));
                }
                match projection {
                    Projection::All => Ok(columns
                        .iter()
                        .filter(|col| !is_hidden_column_name(&col.name))
                        .map(|col| col.collation)
                        .collect()),
                    Projection::Columns(names) => names
                        .iter()
                        .map(|name| {
                            resolve_joined_column(&columns, name)
                                .map(|idx| columns[idx].collation)
                        })
                        .collect(),
                    Projection::Items(items) => {
                        let mut out = Vec::with_capacity(items.len());
                        for item in items {
                            let collation = match item {
                                SelectItem::Column { name, .. } => {
                                    let idx = resolve_joined_column(&columns, name)?;
                                    columns[idx].collation
                                }
                                SelectItem::Aggregate { func, .. } => {
                                    aggregate_output_collation(func, &columns)
                                }
                                SelectItem::Window { expr, .. } => {
                                    aggregate_output_collation(&expr.func, &columns)
                                }
                                SelectItem::Scalar { args, .. } => {
                                    let bound = bind_scalar_args(args, &columns)?;
                                    bound
                                        .iter()
                                        .find_map(explicit_collation)
                                        .unwrap_or(TextCollation::Binary)
                                }
                                SelectItem::Expr { expr, .. } => {
                                    let bound = bind_scalar_args(
                                        std::slice::from_ref(expr),
                                        &columns,
                                    )?
                                    .pop()
                                    .ok_or_else(|| {
                                        SchemaError::ParseError(
                                            "empty projection expression".to_string(),
                                        )
                                    })?;
                                    expression_collation(&bound)
                                }
                            };
                            out.push(collation);
                        }
                        Ok(out)
                    }
                }
            }
            Stmt::SetOp { left, .. } => {
                self.query_output_collations(left, ctes, filters, depth + 1)
            }
            Stmt::SelectLiteral { .. } => Ok(vec![TextCollation::Binary]),
            other => Err(SchemaError::ParseError(format!(
                "unsupported query shape for collation derivation: {other:?}"
            ))),
        }
    }

    fn resolve_source_schema(
        &self,
        name: &str,
        as_of: Option<SystemTimeQuery>,
        valid_time: Option<&ValidTimeQuery>,
        ctes: &BTreeMap<String, CteTable>,
        filters: &[RowFilter],
    ) -> Result<ResolvedSource, SchemaError> {
        if let Some(cte) = ctes.get(name) {
            if as_of.is_some() || valid_time.is_some() {
                return Err(SchemaError::ParseError(format!(
                    "AS OF and FOR VALID_TIME are only supported on base tables, not \"{name}\""
                )));
            }
            let schema = TableSchema {
                id: 0,
                name: name.to_string(),
                columns: cte
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(idx, (col_name, col_type))| ColumnDef {
                        name: col_name.clone(),
                        col_type: *col_type,
                        nullable: true,
                        primary_key: false,
                        unique: false,
                        default: None,
                        generated: None,
                        collation: cte
                            .collations
                            .get(idx)
                            .copied()
                            .unwrap_or(TextCollation::Binary),
                    })
                    .collect(),
                pk_idx: 0,
                indexes: Vec::new(),
                next_index_id: 1,
                checks: Vec::new(),
                foreign_keys: Vec::new(),
                valid_time: None,
                system_time: None,
            };
            return Ok(ResolvedSource {
                name: name.to_string(),
                schema,
                preloaded_rows: Some(cte.rows.clone()),
                as_of: None,
                valid_time: None,
                is_base_table: false,
            });
        }
        let resolved = self.resolve_select_source(name)?.ok_or_else(|| {
            SchemaError::TableNotFound(name.to_string())
        })?;
        match resolved {
            ResolvedSelectSource::MaterializedView(def) => {
                if as_of.is_some() || valid_time.is_some() {
                    return Err(SchemaError::ParseError(format!(
                        "AS OF and FOR VALID_TIME are only supported on base tables, not \"{name}\""
                    )));
                }
                with_source_depth(name, || {
                    let mut schema = materialized_view_table_schema(&def);
                    let stmt = parse_single_query(&def.query_sql)?;
                    let collations = self.query_output_collations(
                        &stmt,
                        &BTreeMap::new(),
                        filters,
                        0,
                    )?;
                    for (idx, col) in schema.columns.iter_mut().enumerate() {
                        col.collation = collations
                            .get(idx)
                            .copied()
                            .unwrap_or(TextCollation::Binary);
                    }
                    // With active row-level filters, evaluate the defining query
                    // under those filters instead of returning stored rows that may
                    // have been materialized without them (or for another tenant).
                    let rows = if filters.is_empty() {
                        self.load_materialized_view_rows(&def)?
                    } else {
                        let stmt = parse_single_query(&def.query_sql)?;
                        let (_, rows) =
                            self.eval_subquery(&stmt, &BTreeMap::new(), None, filters)?;
                        rows
                    };
                    let mut filtered = Vec::with_capacity(rows.len());
                    for row in rows {
                        if row_satisfies_filters(name, &schema, &row, filters)? {
                            filtered.push(row);
                        }
                    }
                    Ok(ResolvedSource {
                        name: name.to_string(),
                        schema,
                        preloaded_rows: Some(filtered),
                        as_of: None,
                        valid_time: None,
                        is_base_table: false,
                    })
                })
            }
            ResolvedSelectSource::VirtualTable(vt_name) => {
                #[cfg(not(feature = "extensions"))]
                {
                    let _ = vt_name;
                    return Err(SchemaError::Unsupported(
                        "extensions feature is disabled".to_string(),
                    ));
                }
                #[cfg(feature = "extensions")]
                {
                    if as_of.is_some() || valid_time.is_some() {
                        return Err(SchemaError::ParseError(format!(
                            "AS OF and FOR VALID_TIME are only supported on base tables, not \"{name}\""
                        )));
                    }
                    let vt = self
                        .extensions
                        .virtual_table(&vt_name)
                        .ok_or_else(|| SchemaError::TableNotFound(vt_name.clone()))?;
                    let schema = self.virtual_table_schema(&vt_name)?;
                    let rows = vt.scan()?;
                    for row in &rows {
                        if row.len() != schema.columns.len() {
                            return Err(SchemaError::ParseError(format!(
                                "virtual table \"{vt_name}\" row width does not match its schema"
                            )));
                        }
                    }
                    let mut filtered = Vec::with_capacity(rows.len());
                    for row in rows {
                        if row_satisfies_filters(name, &schema, &row, filters)? {
                            filtered.push(row);
                        }
                    }
                    Ok(ResolvedSource {
                        name: name.to_string(),
                        schema,
                        preloaded_rows: Some(filtered),
                        as_of: None,
                        valid_time: None,
                        is_base_table: false,
                    })
                }
            }
            ResolvedSelectSource::View(query_sql) => {
                if as_of.is_some() || valid_time.is_some() {
                    return Err(SchemaError::ParseError(format!(
                        "AS OF and FOR VALID_TIME are only supported on base tables, not \"{name}\""
                    )));
                }
                with_source_depth(name, || {
                    let stmt = parse_single_query(&query_sql)?;
                    let (columns, rows) =
                        self.eval_subquery(&stmt, &BTreeMap::new(), None, filters)?;
                    let collations =
                        self.query_output_collations(&stmt, &BTreeMap::new(), filters, 0)?;
                    let schema = TableSchema {
                        id: 0,
                        name: name.to_string(),
                        columns: columns
                            .into_iter()
                            .enumerate()
                            .map(|(idx, (col_name, col_type))| ColumnDef {
                                name: col_name,
                                col_type,
                                nullable: true,
                                primary_key: false,
                                unique: false,
                                default: None,
                                generated: None,
                                collation: collations
                                    .get(idx)
                                    .copied()
                                    .unwrap_or(TextCollation::Binary),
                            })
                            .collect(),
                        pk_idx: 0,
                        indexes: Vec::new(),
                        next_index_id: 1,
                        checks: Vec::new(),
                        foreign_keys: Vec::new(),
                        valid_time: None,
                        system_time: None,
                    };
                    Ok(ResolvedSource {
                        name: name.to_string(),
                        schema,
                        preloaded_rows: Some(rows),
                        as_of: None,
                        valid_time: None,
                        is_base_table: false,
                    })
                })
            }
            ResolvedSelectSource::Table(schema) => {
                if as_of.is_some() && schema.system_time.is_none() {
                    return Err(SchemaError::ParseError(format!(
                        "table \"{name}\" does not enable SYSTEM TIME"
                    )));
                }
                let schema = augment_temporal_query_schema(&schema);
                Ok(ResolvedSource {
                    name: name.to_string(),
                    schema,
                    preloaded_rows: None,
                    as_of,
                    valid_time: valid_time.cloned(),
                    is_base_table: true,
                })
            }
        }
    }

    fn load_system_time_rows(
        &self,
        schema: &TableSchema,
        query: SystemTimeQuery,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        let resolve_point = |point: SystemTimePoint| -> Result<u64, SchemaError> {
            match point {
                SystemTimePoint::Seq(seq) => Ok(seq),
                SystemTimePoint::Timestamp(micros) => self.history_seq_at_time(micros),
            }
        };
        match query {
            SystemTimeQuery::Seq(seq) => self.scan_table_as_of_by_schema(schema, seq),
            SystemTimeQuery::Timestamp(micros) => {
                let seq = self.history_seq_at_time(micros)?;
                self.scan_table_as_of_by_schema(schema, seq)
            }
            SystemTimeQuery::All => self.scan_table_all_versions(&schema.name),
            SystemTimeQuery::Between { from, to } => {
                let from_seq = resolve_point(from)?;
                let to_seq = resolve_point(to)?;
                self.scan_table_versions_between(&schema.name, from_seq, to_seq)
            }
            SystemTimeQuery::Only { from, to } => {
                let from_micros = self.resolve_system_time_point_micros(from)?;
                let to_micros = self.resolve_system_time_point_micros(to)?;
                if from_micros >= to_micros {
                    return Err(SchemaError::ParseError(
                        "FOR SYSTEM_TIME ONLY requires FROM < TO".to_string(),
                    ));
                }
                let versions = self.system_time_versions(&schema.name, schema)?;
                Ok(versions
                    .into_iter()
                    .filter_map(|(row, version_from, version_to)| {
                        (version_from < to_micros
                            && version_to.is_none_or(|end| from_micros < end))
                        .then_some(row)
                    })
                    .collect())
            }
        }
    }

    fn system_time_versions(
        &self,
        table: &str,
        base_schema: &TableSchema,
    ) -> Result<Vec<(Vec<Value>, i64, Option<i64>)>, SchemaError> {
        let records = self.all_history_records(table)?;
        let mut seq_times: BTreeMap<u64, i64> = BTreeMap::new();
        for rec in &records {
            if !seq_times.contains_key(&rec.seq) {
                seq_times.insert(rec.seq, self.history_commit_time(rec.seq)?.unwrap_or(0));
            }
        }
        let mut timelines: BTreeMap<Vec<u8>, Vec<(u64, i64)>> = BTreeMap::new();
        for rec in &records {
            timelines
                .entry(crate::catalog::encode_pk_row(base_schema, &rec.row))
                .or_default()
                .push((rec.seq, seq_times[&rec.seq]));
        }
        let mut out = Vec::new();
        for rec in &records {
            if rec.op == HistoryOp::Delete {
                continue;
            }
            let identity = crate::catalog::encode_pk_row(base_schema, &rec.row);
            let from = seq_times[&rec.seq];
            let to = timelines.get(&identity).and_then(|timeline| {
                timeline
                    .iter()
                    .find(|(seq, _)| *seq > rec.seq)
                    .map(|(_, time)| *time)
            });
            out.push((rec.row.clone(), from, to));
        }
        Ok(out)
    }

    fn resolve_system_time_point_micros(
        &self,
        point: SystemTimePoint,
    ) -> Result<i64, SchemaError> {
        match point {
            SystemTimePoint::Timestamp(micros) => Ok(micros),
            SystemTimePoint::Seq(seq) => self.history_commit_time(seq)?.ok_or_else(|| {
                SchemaError::ParseError(format!(
                    "SYSTEM_TIME ONLY sequence {seq} has no commit timestamp"
                ))
            }),
        }
    }

    fn append_hidden_columns(
        &self,
        source: &ResolvedSource,
        base_schema: &TableSchema,
        rows: Vec<Vec<Value>>,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        let schema = &source.schema;
        let has_valid = schema.column_index(HIDDEN_VALID_FROM).is_some();
        let has_system = schema.column_index(HIDDEN_SYSTEM_FROM).is_some();
        if !has_valid && !has_system {
            return Ok(rows);
        }
        let (valid_from_idx, valid_to_idx) = if has_valid {
            let (from_idx, to_idx) = valid_time_indices(base_schema)?;
            (Some(from_idx), Some(to_idx))
        } else {
            (None, None)
        };
        let build_row = |row: &[Value],
                         sys_from: Option<i64>,
                         sys_to: Option<i64>,
                         clamp: Option<(Value, Value)>|
         -> Vec<Value> {
            let mut out = row[..visible_column_count(&base_schema.columns)].to_vec();
            if has_valid {
                let (vf, vt) = match clamp {
                    Some((vf, vt)) => (vf, vt),
                    None => (
                        row[valid_from_idx.unwrap()].clone(),
                        row[valid_to_idx.unwrap()].clone(),
                    ),
                };
                out.push(vf);
                out.push(vt);
            }
            if has_system {
                out.push(sys_from.map(Value::Timestamp).unwrap_or(Value::Null));
                out.push(sys_to.map(Value::Timestamp).unwrap_or(Value::Null));
            }
            out
        };
        let row_clamp = |row: &[Value]| -> Result<Option<(Value, Value)>, SchemaError> {
            if !has_valid {
                return Ok(None);
            }
            if let Some(ValidTimeQuery::Only { from, to }) = source.valid_time.as_ref() {
                valid_time_only_clamp(
                    base_schema,
                    row,
                    valid_from_idx.unwrap(),
                    valid_to_idx.unwrap(),
                    from,
                    to,
                )
            } else {
                Ok(None)
            }
        };
        if !has_system {
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                let clamp = row_clamp(&row)?;
                out.push(build_row(&row, None, None, clamp));
            }
            return Ok(out);
        }
        let records = self.all_history_records(&source.name)?;
        let mut seq_times: BTreeMap<u64, i64> = BTreeMap::new();
        for rec in &records {
            if !seq_times.contains_key(&rec.seq) {
                let time = self.history_commit_time(rec.seq)?.unwrap_or(0);
                seq_times.insert(rec.seq, time);
            }
        }
        let mut timelines: BTreeMap<Vec<u8>, Vec<(u64, i64, HistoryOp)>> = BTreeMap::new();
        for rec in &records {
            timelines
                .entry(crate::catalog::encode_pk_row(base_schema, &rec.row))
                .or_default()
                .push((rec.seq, seq_times[&rec.seq], rec.op));
        }
        match source.as_of {
            Some(SystemTimeQuery::All)
            | Some(SystemTimeQuery::Between { .. })
            | Some(SystemTimeQuery::Only { .. }) => {
                if let Some(SystemTimeQuery::Only { from, to }) = source.as_of {
                    let from_micros = self.resolve_system_time_point_micros(from)?;
                    let to_micros = self.resolve_system_time_point_micros(to)?;
                    if from_micros >= to_micros {
                        return Err(SchemaError::ParseError(
                            "FOR SYSTEM_TIME ONLY requires FROM < TO".to_string(),
                        ));
                    }
                    let versions = self.system_time_versions(&source.name, base_schema)?;
                    let mut out = Vec::new();
                    for (row, version_from, version_to) in versions {
                        let overlaps = version_from < to_micros
                            && version_to.is_none_or(|end| from_micros < end);
                        if !overlaps {
                            continue;
                        }
                        let clamped_from = if version_from < from_micros {
                            from_micros
                        } else {
                            version_from
                        };
                        let clamped_to = match version_to {
                            Some(end) if end > to_micros => to_micros,
                            Some(end) => end,
                            None => to_micros,
                        };
                        let clamp = row_clamp(&row)?;
                        out.push(build_row(&row, Some(clamped_from), Some(clamped_to), clamp));
                    }
                    return Ok(out);
                }
                let (from_seq, to_seq) = match source.as_of.unwrap() {
                    SystemTimeQuery::All => (0u64, u64::MAX),
                    SystemTimeQuery::Between { from, to } => {
                        let resolve = |point: SystemTimePoint| -> Result<u64, SchemaError> {
                            match point {
                                SystemTimePoint::Seq(seq) => Ok(seq),
                                SystemTimePoint::Timestamp(micros) => {
                                    self.history_seq_at_time(micros)
                                }
                            }
                        };
                        (resolve(from)?, resolve(to)?)
                    }
                    _ => unreachable!(),
                };
                let mut out = Vec::new();
                for rec in &records {
                    if rec.seq < from_seq || rec.seq > to_seq || rec.op == HistoryOp::Delete {
                        continue;
                    }
                    let identity =
                        crate::catalog::encode_pk_row(base_schema, &rec.row);
                    let sys_from = seq_times[&rec.seq];
                    let sys_to = timelines.get(&identity).and_then(|timeline| {
                        timeline
                            .iter()
                            .find(|(seq, _, _)| *seq > rec.seq)
                            .map(|(_, time, _)| *time)
                    });
                    let clamp = row_clamp(&rec.row)?;
                    out.push(build_row(&rec.row, Some(sys_from), sys_to, clamp));
                }
                Ok(out)
            }
            _ => {
                let basis_seq = match source.as_of {
                    Some(SystemTimeQuery::Seq(seq)) => seq,
                    Some(SystemTimeQuery::Timestamp(micros)) => {
                        self.history_seq_at_time(micros)?
                    }
                    None => self.current_history_seq()?,
                    _ => self.current_history_seq()?,
                };
                let mut out = Vec::with_capacity(rows.len());
                for row in rows {
                    let identity = crate::catalog::encode_pk_row(base_schema, &row);
                    let timeline = timelines.get(&identity);
                    let latest = timeline.and_then(|entries| {
                        entries
                            .iter()
                            .rev()
                            .find(|(seq, _, _)| *seq <= basis_seq)
                    });
                    let sys_from = latest.map(|(_, time, _)| *time);
                    let sys_to = latest.and_then(|(seq, _, _)| {
                        timeline.and_then(|entries| {
                            entries
                                .iter()
                                .find(|(next_seq, _, _)| *next_seq > *seq)
                                .map(|(_, time, _)| *time)
                        })
                    });
                    let clamp = row_clamp(&row)?;
                    out.push(build_row(&row, sys_from, sys_to, clamp));
                }
                Ok(out)
            }
        }
    }

    fn dml_rows_including_hidden(
        &self,
        table: &str,
        base_schema: &TableSchema,
        binding_schema: &TableSchema,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        let source = ResolvedSource {
            name: table.to_string(),
            schema: binding_schema.clone(),
            preloaded_rows: None,
            as_of: None,
            valid_time: base_schema
                .valid_time
                .as_ref()
                .map(|_| ValidTimeQuery::All),
            is_base_table: true,
        };
        self.load_table_source_full(&source, &[])
    }

    fn load_table_source_full(
        &self,
        source: &ResolvedSource,
        filters: &[RowFilter],
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        let schema = &source.schema;
        let hidden = has_hidden_columns(schema);
        let base_schema = if hidden {
            strip_hidden_columns(schema)
        } else {
            schema.clone()
        };
        let rows = match source.as_of {
            Some(query) => self.load_system_time_rows(&base_schema, query)?,
            None => self.scan_table_by_schema(&base_schema)?,
        };
        let rows = if hidden {
            self.append_hidden_columns(source, &base_schema, rows)?
        } else {
            rows
        };
        let rows = filter_valid_time_rows(schema, rows, source.valid_time.as_ref())?;
        let mut filtered = Vec::with_capacity(rows.len());
        for row in rows {
            if row_satisfies_filters(&source.name, schema, &row, filters)? {
                filtered.push(row);
            }
        }
        Ok(filtered)
    }

    fn filter_source_rows(
        &self,
        source: &SourceNode,
        rows: Vec<Vec<Value>>,
        ctes: &BTreeMap<String, CteTable>,
        filters: &[RowFilter],
        funcs: &BTreeMap<String, FunctionDef>,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        if source.pushed.is_empty() {
            return Ok(rows);
        }
        let source_columns = joined_columns_from_source(source);
        let refs: Vec<&Predicate> = source.pushed.iter().collect();
        let mut kept = Vec::with_capacity(rows.len());
        for row in rows {
            if self.row_matches_residual_preds(
                &source_columns,
                &row,
                &refs,
                None,
                ctes,
                filters,
                funcs,
            )? {
                kept.push(row);
            }
        }
        Ok(kept)
    }

    fn materialize_source_rows(
        &self,
        resolved: &ResolvedSource,
        source: &SourceNode,
        ctes: &BTreeMap<String, CteTable>,
        filters: &[RowFilter],
        funcs: &BTreeMap<String, FunctionDef>,
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        if let Some(rows) = &resolved.preloaded_rows {
            return self.filter_source_rows(source, rows.clone(), ctes, filters, funcs);
        }
        let schema = &resolved.schema;
        if has_hidden_columns(schema) {
            let rows = self.load_table_source_full(resolved, filters)?;
            return self.filter_source_rows(source, rows, ctes, filters, funcs);
        }
        let temporal = resolved.as_of.is_some()
            || resolved.valid_time.is_some()
            || schema.valid_time.is_some();
        if temporal {
            if resolved.valid_time.is_none() && schema.valid_time.is_none() {
                let seq = match resolved.as_of {
                    Some(SystemTimeQuery::Seq(seq)) => Some(seq),
                    Some(SystemTimeQuery::Timestamp(micros)) => {
                        Some(self.history_seq_at_time(micros)?)
                    }
                    Some(
                        SystemTimeQuery::All
                        | SystemTimeQuery::Between { .. }
                        | SystemTimeQuery::Only { .. },
                    )
                    | None => None,
                };
                if let Some(seq) = seq {
                    let pk_name = &schema.columns[schema.pk_idx].name;
                    if let Some(pks) = source_pk_candidates(&source.pushed, pk_name, schema) {
                        let mut rows: Vec<Vec<Value>> = Vec::new();
                        for pk in pks {
                            if let Some(row) = self.get_by_pk_as_of(&resolved.name, &pk, seq)? {
                                if !rows.iter().any(|existing| existing == &row) {
                                    rows.push(row);
                                }
                            }
                        }
                        let mut rls_filtered = Vec::with_capacity(rows.len());
                        for row in rows {
                            if row_satisfies_filters(&resolved.name, schema, &row, filters)? {
                                rls_filtered.push(row);
                            }
                        }
                        return self.filter_source_rows(source, rls_filtered, ctes, filters, funcs);
                    }
                }
            }
            let rows = self.load_table_source_full(resolved, filters)?;
            return self.filter_source_rows(source, rows, ctes, filters, funcs);
        }

        let rls_valid = valid_rls_predicates_for_table(&resolved.name, schema, filters);
        let rows = if let Some(rls_preds) = rls_valid {
            let mut fetch_preds: Vec<Predicate> = source
                .pushed
                .iter()
                .filter_map(|pred| predicate_for_source_schema(pred, source.qualifier()))
                .collect();
            fetch_preds.extend(rls_preds);
            match bind_predicates(schema, &fetch_preds, funcs) {
                Ok(bound) if !bound.is_empty() => {
                    let (mut rows, plan) = self.fetch_candidates(schema, &bound, None)?;
                        if !matches!(plan, ScanPlan::FullTableScan) {
                        rows.sort_by_cached_key(|row| {
                            crate::catalog::encode_pk_row(schema, &row)
                        });
                    }
                    rows
                }
                Ok(_) => self.scan_table_by_schema(schema)?,
                Err(_) => self.scan_table_by_schema(schema)?,
            }
        } else {
            self.scan_table_by_schema(schema)?
        };
        let mut rls_filtered = Vec::with_capacity(rows.len());
        for row in rows {
            if row_satisfies_filters(&resolved.name, schema, &row, filters)? {
                rls_filtered.push(row);
            }
        }
        self.filter_source_rows(source, rls_filtered, ctes, filters, funcs)
    }

    fn prepare_lookup_filter(
        &self,
        resolved: &ResolvedSource,
        source: &SourceNode,
        filters: &[RowFilter],
        funcs: &BTreeMap<String, FunctionDef>,
    ) -> Option<Vec<BoundPred>> {
        if resolved.preloaded_rows.is_some()
            || !resolved.is_base_table
            || resolved.schema.id == 0
        {
            return None;
        }
        let schema = &resolved.schema;
        if resolved.as_of.is_some()
            || resolved.valid_time.is_some()
            || schema.valid_time.is_some()
        {
            return None;
        }
        valid_rls_predicates_for_table(&resolved.name, schema, filters)?;
        let mut converted = Vec::with_capacity(source.pushed.len());
        for pred in &source.pushed {
            converted.push(predicate_for_source_schema(pred, source.qualifier())?);
        }
        bind_predicates(schema, &converted, funcs).ok()
    }

    fn load_source(
        &self,
        name: &str,
        as_of: Option<SystemTimeQuery>,
        valid_time: Option<&ValidTimeQuery>,
        ctes: &BTreeMap<String, CteTable>,
        filters: &[RowFilter],
    ) -> Result<(TableSchema, Vec<Vec<Value>>), SchemaError> {
        let resolved =
            self.resolve_source_schema(name, as_of, valid_time, ctes, filters)?;
        let rows = match &resolved.preloaded_rows {
            Some(rows) => rows.clone(),
            None => self.load_table_source_full(&resolved, filters)?,
        };
        Ok((resolved.schema, rows))
    }

    fn row_matches_residual_preds(
        &self,
        columns: &[JoinedColumn],
        row: &[Value],
        preds: &[&Predicate],
        outer: Option<(&[JoinedColumn], &[Value])>,
        ctes: &BTreeMap<String, CteTable>,
        filters: &[RowFilter],
        funcs: &BTreeMap<String, FunctionDef>,
    ) -> Result<bool, SchemaError> {
        for pred in preds {
            if self.eval_residual_pred(columns, row, pred, outer, ctes, filters, funcs)?
                != TriBool::True
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn eval_residual_pred(
        &self,
        columns: &[JoinedColumn],
        row: &[Value],
        pred: &Predicate,
        outer: Option<(&[JoinedColumn], &[Value])>,
        ctes: &BTreeMap<String, CteTable>,
        filters: &[RowFilter],
        funcs: &BTreeMap<String, FunctionDef>,
    ) -> Result<TriBool, SchemaError> {
        let sub_outer = Some((columns, row));
        match pred {
            Predicate::Const(value) => Ok(match value {
                Some(true) => TriBool::True,
                Some(false) => TriBool::False,
                None => TriBool::Unknown,
            }),
            Predicate::And(subs) => {
                let mut acc = TriBool::True;
                for sub in subs {
                    acc = acc.and(self.eval_residual_pred(
                        columns, row, sub, outer, ctes, filters, funcs,
                    )?);
                    if acc == TriBool::False {
                        break;
                    }
                }
                Ok(acc)
            }
            Predicate::Or(subs) => {
                let mut acc = TriBool::False;
                for sub in subs {
                    acc = acc.or(self.eval_residual_pred(
                        columns, row, sub, outer, ctes, filters, funcs,
                    )?);
                    if acc == TriBool::True {
                        break;
                    }
                }
                Ok(acc)
            }
            Predicate::Not(sub) => Ok(self
                .eval_residual_pred(columns, row, sub, outer, ctes, filters, funcs)?
                .not()),
            Predicate::Cmp { col, op, val } => {
                let (cell, col_type, collation) =
                    resolve_scoped_col(col, columns, row, outer)?;
                let rhs = val.coerce_for_column(col_type)?;
                if cell.is_null() || rhs.is_null() {
                    return Ok(TriBool::Unknown);
                }
                Ok(TriBool::from_bool(op_matches(
                    op,
                    cmp_values_collated(&cell, &rhs, collation),
                )))
            }
            Predicate::IsNull { col, negated } => {
                let (cell, _, _) = resolve_scoped_col(col, columns, row, outer)?;
                let is_null = cell.is_null();
                Ok(TriBool::from_bool(if *negated { !is_null } else { is_null }))
            }
            Predicate::IsBool {
                col,
                value,
                negated,
            } => {
                let (cell, col_type, _) = resolve_scoped_col(col, columns, row, outer)?;
                if col_type != ColumnType::Bool {
                    return Err(SchemaError::TypeMismatch {
                        expected: ColumnType::Bool,
                        got: format!("{col_type:?}"),
                    });
                }
                let matched = bool_is_match(&cell, *value);
                Ok(TriBool::from_bool(if *negated { !matched } else { matched }))
            }
            Predicate::Like {
                col,
                pattern,
                case_insensitive,
                negated,
            } => {
                let (cell, col_type, _) = resolve_scoped_col(col, columns, row, outer)?;
                if col_type != ColumnType::Text {
                    return Err(SchemaError::ParseError(format!(
                        "LIKE requires a TEXT column, got '{col}'"
                    )));
                }
                if cell.is_null() {
                    return Ok(TriBool::Unknown);
                }
                let Value::Text(text) = cell else {
                    return Ok(TriBool::False);
                };
                let ok = like_match(&text, pattern, *case_insensitive);
                Ok(TriBool::from_bool(if *negated { !ok } else { ok }))
            }
            Predicate::CmpColumn { left, op, right } => {
                let (lv, _, collation) = resolve_scoped_col(left, columns, row, outer)?;
                let (rv, _, _) = resolve_scoped_col(right, columns, row, outer)?;
                if lv.is_null() || rv.is_null() {
                    return Ok(TriBool::Unknown);
                }
                Ok(TriBool::from_bool(op_matches(
                    op,
                    cmp_values_collated(&lv, &rv, collation),
                )))
            }
            Predicate::ScalarCmp {
                func,
                args,
                op,
                val,
            } => {
                let bound_args = bind_scalar_args(args, columns)?;
                validate_scalar_arg_types(func, &bound_args, columns, funcs)?;
                let subq_ctx = ScalarSubqueryCtx {
                    engine: self,
                    columns,
                    ctes,
                    filters,
                };
                let value = eval_scalar_with_context(
                    func,
                    &bound_args,
                    row,
                    funcs,
                    0,
                    None,
                    Some(&subq_ctx),
                )?;
                if value.is_null() || val.is_null() {
                    return Ok(TriBool::Unknown);
                }
                Ok(TriBool::from_bool(op_matches(op, cmp_value(&value, val))))
            }
            Predicate::ExprBool { expr } => {
                let bound = bind_scalar_args(std::slice::from_ref(expr), columns)?
                    .pop()
                    .ok_or_else(|| {
                        SchemaError::ParseError("empty expression predicate".to_string())
                    })?;
                ensure_bool_type(
                    "WHERE expression",
                    scalar_arg_type(&bound, columns, funcs),
                )?;
                validate_scalar_arg_node(&bound, columns, funcs)?;
                let subq_ctx = ScalarSubqueryCtx {
                    engine: self,
                    columns,
                    ctes,
                    filters,
                };
                let value = eval_scalar_expr_with_subquery(
                    &bound,
                    row,
                    funcs,
                    0,
                    &subq_ctx,
                )?;
                value_to_tribool(&value)
            }
            Predicate::InList {
                col,
                negated,
                values,
            } => {
                let (cell, col_type, collation) = resolve_scoped_col(col, columns, row, outer)?;
                if cell.is_null() {
                    return Ok(TriBool::Unknown);
                }
                let mut found = false;
                let mut has_null = false;
                for value in values {
                    let coerced = value.coerce_for_column(col_type)?;
                    if coerced.is_null() {
                        has_null = true;
                    } else if cmp_values_collated(&cell, &coerced, collation)
                        == Ordering::Equal
                    {
                        found = true;
                        break;
                    }
                }
                if found {
                    Ok(TriBool::from_bool(!*negated))
                } else if has_null {
                    Ok(TriBool::Unknown)
                } else {
                    Ok(TriBool::from_bool(*negated))
                }
            }
            Predicate::Between {
                col,
                negated,
                low,
                high,
            } => {
                let (cell, col_type, collation) = resolve_scoped_col(col, columns, row, outer)?;
                let low = low.coerce_for_column(col_type)?;
                let high = high.coerce_for_column(col_type)?;
                let ge = if cell.is_null() || low.is_null() {
                    TriBool::Unknown
                } else {
                    TriBool::from_bool(
                        cmp_values_collated(&cell, &low, collation) != Ordering::Less,
                    )
                };
                let le = if cell.is_null() || high.is_null() {
                    TriBool::Unknown
                } else {
                    TriBool::from_bool(
                        cmp_values_collated(&cell, &high, collation) != Ordering::Greater,
                    )
                };
                let in_range = ge.and(le);
                Ok(if *negated { in_range.not() } else { in_range })
            }
            Predicate::InSubquery {
                col,
                negated,
                stmt,
            } => {
                let (cell, _, collation) = resolve_scoped_col(col, columns, row, outer)?;
                let (col_types, rows) = self.eval_subquery(stmt, ctes, sub_outer, filters)?;
                if col_types.len() != 1 {
                    return Err(SchemaError::ParseError(
                        "IN subquery must return exactly one column".to_string(),
                    ));
                }
                if cell.is_null() {
                    return Ok(TriBool::Unknown);
                }
                let mut found = false;
                let mut has_null = false;
                for sub_row in &rows {
                    if sub_row[0].is_null() {
                        has_null = true;
                    } else if cmp_values_collated(&cell, &sub_row[0], collation)
                        == Ordering::Equal
                    {
                        found = true;
                        break;
                    }
                }
                if found {
                    Ok(TriBool::from_bool(!*negated))
                } else if has_null {
                    Ok(TriBool::Unknown)
                } else {
                    Ok(TriBool::from_bool(*negated))
                }
            }
            Predicate::CmpSubquery { col, op, stmt } => {
                let (cell, _, collation) = resolve_scoped_col(col, columns, row, outer)?;
                let (col_types, rows) = self.eval_subquery(stmt, ctes, sub_outer, filters)?;
                if col_types.len() != 1 {
                    return Err(SchemaError::ParseError(
                        "scalar subquery must return exactly one column".to_string(),
                    ));
                }
                if rows.len() > 1 {
                    return Err(SchemaError::ParseError(
                        "scalar subquery returned more than one row".to_string(),
                    ));
                }
                let scalar = rows
                    .first()
                    .map(|r| r[0].clone())
                    .unwrap_or(Value::Null);
                if cell.is_null() || scalar.is_null() {
                    return Ok(TriBool::Unknown);
                }
                Ok(TriBool::from_bool(op_matches(
                    op,
                    cmp_values_collated(&cell, &scalar, collation),
                )))
            }
            Predicate::Exists { negated, stmt } => {
                let (_, rows) = self.eval_subquery(stmt, ctes, sub_outer, filters)?;
                let exists = !rows.is_empty();
                Ok(TriBool::from_bool(if *negated { !exists } else { exists }))
            }
        }
    }

    fn eval_subquery(
        &self,
        stmt: &Stmt,
        ctes: &BTreeMap<String, CteTable>,
        outer: Option<(&[JoinedColumn], &[Value])>,
        filters: &[RowFilter],
    ) -> Result<(Vec<(String, ColumnType)>, Vec<Vec<Value>>), SchemaError> {
        match stmt {
            Stmt::With { ctes, body } => {
                let mut cte_map: BTreeMap<String, CteTable> = BTreeMap::new();
                for (name, query) in ctes {
                    let (columns, rows) =
                        self.eval_subquery(query, &cte_map, outer, filters)?;
                    let collations =
                        self.query_output_collations(query, &cte_map, filters, 0)?;
                    cte_map.insert(name.clone(), CteTable { columns, collations, rows });
                }
                self.eval_subquery(body, &cte_map, outer, filters)
            }
            Stmt::Select {
                projection,
                table,
                alias,
                as_of,
                valid_time,
                joins,
                predicates,
                group_by,
                having,
                distinct,
                order_by,
                limit,
                offset,
            } => {
                let result = self.exec_select_joined(
                    projection.clone(),
                    table,
                    alias.as_deref(),
                    *as_of,
                    valid_time.as_ref(),
                    joins,
                    predicates,
                    group_by.as_slice(),
                    having.as_slice(),
                    *distinct,
                    order_by.as_slice(),
                    *limit,
                    *offset,
                    ctes,
                    filters,
                    outer,
                )?;
                match result {
                    QueryResult::Rows {
                        columns, rows, ..
                    } => Ok((columns, rows)),
                    QueryResult::Command { .. } => Err(SchemaError::ParseError(
                        "subquery must be a SELECT returning rows".to_string(),
                    )),
                }
            }
            Stmt::SetOp {
                op,
                all,
                left,
                right,
                order_by,
                limit,
                offset,
            } => {
                let (left_cols, left_rows) =
                    self.eval_subquery(left, ctes, outer, filters)?;
                let (right_cols, right_rows) =
                    self.eval_subquery(right, ctes, outer, filters)?;
                if left_cols.len() != right_cols.len() {
                    return Err(SchemaError::ParseError(format!(
                        "set operation column count mismatch: left has {}, right has {}",
                        left_cols.len(),
                        right_cols.len()
                    )));
                }
                for ((_, left_type), (_, right_type)) in left_cols.iter().zip(&right_cols) {
                    if left_type != right_type
                        && !matches!(
                            (left_type, right_type),
                            (ColumnType::Int, ColumnType::Float)
                                | (ColumnType::Float, ColumnType::Int)
                        )
                    {
                        return Err(SchemaError::ParseError(format!(
                            "set operation column type mismatch: {left_type:?} vs {right_type:?}"
                        )));
                    }
                }
                let mut rows = combine_set_rows(*op, *all, left_rows, right_rows);
                if !order_by.is_empty() {
                    let funcs = self.all_functions_map()?;

                    enum SetOrderTarget {
                        Column(usize),
                        Scalar(ScalarFunc, Vec<BoundScalarArg>),
                        Expr(BoundScalarArg),
                    }
                    let joined: Vec<JoinedColumn> = left_cols
                        .iter()
                        .map(|(name, col_type)| JoinedColumn {
                            name: name.clone(),
                            col_type: *col_type,
                            qualifier: String::new(),
                            collation: TextCollation::Binary,
                        })
                        .collect();
                    let mut order_spec = Vec::with_capacity(order_by.len());
                    for (key, asc) in order_by {
                        let target = match key {
                            KeyExpr::Ordinal(n) => {
                                if *n > left_cols.len() {
                                    return Err(SchemaError::ParseError(format!(
                                        "ORDER BY position {n} is out of range"
                                    )));
                                }
                                SetOrderTarget::Column(n - 1)
                            }
                            KeyExpr::Column(order_col) => {
                                let unqualified =
                                    order_col.rsplit('.').next().unwrap_or(order_col);
                                let idx = left_cols
                                    .iter()
                                    .position(|(name, _)| {
                                        name == order_col || name == unqualified
                                    })
                                    .ok_or_else(|| {
                                        SchemaError::ColumnNotFound(order_col.clone())
                                    })?;
                                SetOrderTarget::Column(idx)
                            }
                            KeyExpr::Scalar { func, args } => {
                                let bound = bind_scalar_checked(func, args, &joined, &funcs)?;
                                SetOrderTarget::Scalar(func.clone(), bound)
                            }
                            KeyExpr::Expr(expr) => {
                                let bound = bind_scalar_args(std::slice::from_ref(expr), &joined)?
                                    .pop()
                                    .ok_or_else(|| {
                                        SchemaError::ParseError("empty ORDER BY expression".to_string())
                                    })?;
                                bound_scalar_output_type(&bound, &joined, &funcs)?;
                                SetOrderTarget::Expr(bound)
                            }
                        };
                        let collation = match &target {
                            SetOrderTarget::Expr(expr) => {
                                explicit_collation(expr).unwrap_or(TextCollation::Binary)
                            }
                            _ => TextCollation::Binary,
                        };
                        order_spec.push((target, *asc, collation));
                    }
                    let keyed = rows
                        .into_iter()
                        .map(|row| {
                            let mut keys = Vec::with_capacity(order_spec.len());
                            for (target, _, _) in &order_spec {
                                let value = match target {
                                    SetOrderTarget::Column(idx) => row[*idx].clone(),
                                    SetOrderTarget::Scalar(func, args) => {
                                        eval_scalar(func, args, &row, &funcs, 0)?
                                    }
                                    SetOrderTarget::Expr(expr) => {
                                        eval_scalar_expr(expr, &row, &funcs, 0)?
                                    }
                                };
                                keys.push(value);
                            }
                            Ok::<_, SchemaError>((row, keys))
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    let cmp_spec: Vec<(bool, TextCollation)> = order_spec
                        .iter()
                        .map(|(_, asc, collation)| (*asc, *collation))
                        .collect();
                    rows = sort_keyed_rows_with_budget(
                        keyed,
                        &cmp_spec,
                        self.sort_memory_limit_bytes,
                    )?;
                }
                let rows = apply_offset_limit(rows, *offset, *limit);
                Ok((left_cols, rows))
            }
            Stmt::SelectLiteral {
                name,
                col_type,
                val,
            } => Ok((vec![(name.clone(), *col_type)], vec![vec![val.clone()]])),
            other => Err(SchemaError::ParseError(format!(
                "unsupported subquery statement: {other:?}"
            ))),
        }
    }

    fn evaluate_windows(
        &self,
        columns: &[JoinedColumn],
        rows: &[Vec<Value>],
        items: &[SelectItem],
    ) -> Result<Vec<Vec<Value>>, SchemaError> {
        let mut outputs: Vec<Vec<Value>> = vec![vec![Value::Null; rows.len()]; items.len()];
        for (item_idx, item) in items.iter().enumerate() {
            let SelectItem::Window { expr: window, .. } = item else {
                continue;
            };
            let mut partition_indices = Vec::with_capacity(window.partition_by.len());
            for col in &window.partition_by {
                partition_indices.push(resolve_joined_column(columns, col)?);
            }
            let mut order_indices = Vec::with_capacity(window.order_by.len());
            for (col, asc) in &window.order_by {
                order_indices.push((resolve_joined_column(columns, col)?, *asc));
            }
            let arg_idx = match window.func.arg() {
                Some(arg) => Some(resolve_joined_column(columns, arg)?),
                None => None,
            };
            let mut partitions: BTreeMap<Vec<Value>, Vec<usize>> = BTreeMap::new();
            for (row_idx, row) in rows.iter().enumerate() {
                let key: Vec<Value> = partition_indices
                    .iter()
                    .map(|&idx| {
                        collation_key_value(row[idx].clone(), columns[idx].collation)
                    })
                    .collect();
                partitions.entry(key).or_default().push(row_idx);
            }
            for mut members in partitions.into_values() {
                if !order_indices.is_empty() {
                    members.sort_by(|&a, &b| {
                        for &(idx, asc) in &order_indices {
                            let ord = cmp_values_collated(
                                &rows[a][idx],
                                &rows[b][idx],
                                columns[idx].collation,
                            );
                            if ord != Ordering::Equal {
                                return if asc { ord } else { ord.reverse() };
                            }
                        }
                        a.cmp(&b)
                    });
                }
                if matches!(window.func, WindowFunc::RowNumber) {
                    for (pos, &row_idx) in members.iter().enumerate() {
                        outputs[item_idx][row_idx] = Value::Int(pos as i64 + 1);
                    }
                    continue;
                }
                if matches!(window.func, WindowFunc::Rank) {
                    let mut rank = 1i64;
                    for (pos, &row_idx) in members.iter().enumerate() {
                        if pos > 0 {
                            let prev = members[pos - 1];
                            let same = order_indices.iter().all(|&(idx, _)| {
                                cmp_values_collated(
                                    &rows[prev][idx],
                                    &rows[row_idx][idx],
                                    columns[idx].collation,
                                ) == Ordering::Equal
                            });
                            if !same {
                                rank = pos as i64 + 1;
                            }
                        }
                        outputs[item_idx][row_idx] = Value::Int(rank);
                    }
                    continue;
                }
                // Aggregate window functions over partition (running frame including peers
                // when an ORDER BY is present; whole partition otherwise).
                for (pos, &row_idx) in members.iter().enumerate() {
                    let end = if order_indices.is_empty() {
                        members.len()
                    } else {
                        let mut end = pos + 1;
                        while end < members.len() {
                            let same = order_indices.iter().all(|&(idx, _)| {
                                cmp_values_collated(
                                    &rows[members[pos]][idx],
                                    &rows[members[end]][idx],
                                    columns[idx].collation,
                                ) == Ordering::Equal
                            });
                            if same {
                                end += 1;
                            } else {
                                break;
                            }
                        }
                        end
                    };
                    let frame: Vec<&Value> = members[..end]
                        .iter()
                        .filter_map(|&r| arg_idx.map(|idx| &rows[r][idx]))
                        .collect();
                    let value = match &window.func {
                        WindowFunc::CountStar => Value::Int(end as i64),
                        WindowFunc::Count(_) => Value::Int(
                            frame.iter().filter(|v| !v.is_null()).count() as i64,
                        ),
                        WindowFunc::Sum(_) => {
                            let non_null: Vec<&Value> =
                                frame.into_iter().filter(|v| !v.is_null()).collect();
                            if non_null.is_empty() {
                                Value::Null
                            } else if non_null.iter().all(|v| matches!(v, Value::Int(_))) {
                                let sum: i64 = non_null
                                    .iter()
                                    .map(|v| match v {
                                        Value::Int(x) => *x,
                                        _ => 0,
                                    })
                                    .sum();
                                Value::Int(sum)
                            } else {
                                let sum: f64 = non_null
                                    .iter()
                                    .map(|v| match v {
                                        Value::Int(x) => *x as f64,
                                        Value::Float(x) => *x,
                                        _ => 0.0,
                                    })
                                    .sum();
                                Value::Float(sum)
                            }
                        }
                        WindowFunc::Min(_) | WindowFunc::Max(_) => {
                            let non_null: Vec<&Value> =
                                frame.into_iter().filter(|v| !v.is_null()).collect();
                            if non_null.is_empty() {
                                Value::Null
                            } else {
                                let want_min = matches!(window.func, WindowFunc::Min(_));
                                let arg_collation = arg_idx
                                    .map(|idx| columns[idx].collation)
                                    .unwrap_or(TextCollation::Binary);
                                let mut best = non_null[0].clone();
                                for v in non_null.into_iter().skip(1) {
                                    let ord = cmp_values_collated(v, &best, arg_collation);
                                    if (want_min && ord == Ordering::Less)
                                        || (!want_min && ord == Ordering::Greater)
                                    {
                                        best = v.clone();
                                    }
                                }
                                best
                            }
                        }
                        WindowFunc::Avg(_) => {
                            let vals: Vec<f64> = frame
                                .into_iter()
                                .filter_map(|v| match v {
                                    Value::Int(x) => Some(*x as f64),
                                    Value::Float(x) => Some(*x),
                                    _ => None,
                                })
                                .collect();
                            if vals.is_empty() {
                                Value::Null
                            } else {
                                Value::Float(vals.iter().sum::<f64>() / vals.len() as f64)
                            }
                        }
                        WindowFunc::RowNumber | WindowFunc::Rank => unreachable!(),
                    };
                    outputs[item_idx][row_idx] = value;
                }
            }
        }
        Ok(outputs)
    }

    #[allow(clippy::too_many_arguments)]
    fn try_exec_simple_inner_join(
        &self,
        base_schema: &TableSchema,
        base_table: &str,
        base_alias: Option<&str>,
        projection: &Projection,
        joins: &[JoinClause],
        predicates: &[Predicate],
        filters: &[RowFilter],
    ) -> Result<
        Option<(
            Vec<JoinedColumn>,
            Vec<Vec<Value>>,
            ScanPlan,
            BTreeMap<String, FunctionDef>,
        )>,
        SchemaError,
    > {
        if joins.len() != 1 || hidden_columns_enabled() {
            return Ok(None);
        }
        let join = &joins[0];
        if join.join_type != JoinType::Inner
            || join.as_of.is_some()
            || join.valid_time.is_some()
            || join.on.len() != 1
        {
            return Ok(None);
        }
        if let Projection::Items(items) = projection {
            if items.iter().any(|item| {
                select_item_has_aggregate(item)
                    || select_item_has_subquery(item)
                    || matches!(item, SelectItem::Window { .. })
            }) {
                return Ok(None);
            }
        }
        if predicates.iter().any(predicate_has_real_subquery) {
            return Ok(None);
        }
        let right_schema = match self.table_schema(&join.table)? {
            Some(schema) => schema,
            None => return Ok(None),
        };
        if base_schema.valid_time.is_some() || right_schema.valid_time.is_some() {
            return Ok(None);
        }
        if !filters.is_empty()
            && (valid_rls_predicates_for_table(base_table, base_schema, filters).is_none()
                || valid_rls_predicates_for_table(&join.table, &right_schema, filters).is_none())
        {
            return Ok(None);
        }
        let funcs = self.all_functions_map()?;
        let base_qualifier = base_alias.unwrap_or(base_table);
        let right_qualifier = join.alias.as_deref().unwrap_or(&join.table);
        let base_len = base_schema.columns.len();
        let mut columns = join_columns_from_schema(base_schema, base_qualifier);
        columns.extend(join_columns_from_schema(&right_schema, right_qualifier));
        validate_predicates_for_columns(&columns, None, predicates, &funcs)?;

        let (lhs, rhs) = &join.on[0];
        let (left_col_idx, right_abs_idx) = match (
            resolve_joined_column(&columns[..base_len], lhs),
            resolve_joined_column(&columns[base_len..], rhs).map(|idx| idx + base_len),
        ) {
            (Ok(left), Ok(right)) => (left, right),
            _ => match (
                resolve_joined_column(&columns[..base_len], rhs),
                resolve_joined_column(&columns[base_len..], lhs).map(|idx| idx + base_len),
            ) {
                (Ok(left), Ok(right)) => (left, right),
                _ => return Ok(None),
            },
        };
        let right_col_idx = right_abs_idx - base_len;
        if base_schema.columns[left_col_idx].col_type
            != right_schema.columns[right_col_idx].col_type
        {
            return Ok(None);
        }
        let join_collation = resolve_joined_column(&columns, lhs)
            .map(|idx| columns[idx].collation)
            .unwrap_or(base_schema.columns[left_col_idx].collation);
        let right_lookup = if right_col_idx == right_schema.pk_idx {
            if !index_collation_covers(
                right_schema.columns[right_schema.pk_idx].collation,
                join_collation,
            ) {
                return Ok(None);
            }
            RightLookup::Pk
        } else {
            match right_schema.index_for_column(right_col_idx) {
                Some(idx)
                    if index_collation_covers(
                        crate::catalog::effective_index_collation(&right_schema, idx, 0),
                        join_collation,
                    ) =>
                {
                    RightLookup::Index(idx.id)
                }
                _ => return Ok(None),
            }
        };

        let mut base_local: Vec<&Predicate> = Vec::new();
        let mut right_local: Vec<&Predicate> = Vec::new();
        let mut residual: Vec<&Predicate> = Vec::new();
        for predicate in predicates {
            let mut source = None;
            if simple_predicate_single_source(predicate, &columns, base_len, &mut source) {
                match source {
                    Some(0) => base_local.push(predicate),
                    Some(1) => right_local.push(predicate),
                    _ => residual.push(predicate),
                }
            } else {
                residual.push(predicate);
            }
        }
        let mut base_converted = Vec::with_capacity(base_local.len());
        for predicate in base_local {
            match predicate_for_source_schema(predicate, base_qualifier) {
                Some(converted) => base_converted.push(converted),
                None => residual.push(predicate),
            }
        }
        let mut right_converted = Vec::with_capacity(right_local.len());
        for predicate in right_local {
            match predicate_for_source_schema(predicate, right_qualifier) {
                Some(converted) => right_converted.push(converted),
                None => residual.push(predicate),
            }
        }
        let base_bound = match bind_predicates(base_schema, &base_converted, &funcs) {
            Ok(bound) => bound,
            Err(_) => return Ok(None),
        };
        let right_bound = match bind_predicates(&right_schema, &right_converted, &funcs) {
            Ok(bound) => bound,
            Err(_) => return Ok(None),
        };

        let (mut base_rows, _) = self.fetch_candidates(base_schema, &base_bound, None)?;
        if !base_bound.is_empty() {
            let mut kept = Vec::with_capacity(base_rows.len());
            for row in base_rows {
                if row_matches(&row, &base_bound, &funcs)? {
                    kept.push(row);
                }
            }
            base_rows = kept;
        }
        if !filters.is_empty() {
            let mut kept = Vec::with_capacity(base_rows.len());
            for row in base_rows {
                if row_satisfies_filters(base_table, base_schema, &row, filters)? {
                    kept.push(row);
                }
            }
            base_rows = kept;
        }
        if base_rows.len() > 1 {
            base_rows.sort_by_cached_key(|row| {
                crate::catalog::encode_pk_row(base_schema, row)
            });
        }

        let ctes = BTreeMap::new();
        let mut matched: Vec<Vec<Value>> = Vec::new();
        for base_row in &base_rows {
            let key = &base_row[left_col_idx];
            if key.is_null() {
                continue;
            }
            let fetched = match right_lookup {
                RightLookup::Pk => match self.get_by_pk_by_schema(&right_schema, key)? {
                    Some(row) => vec![row],
                    None => Vec::new(),
                },
                RightLookup::Index(id) => self.lookup_by_index_by_schema(&right_schema, id, key)?,
            };
            for right_row in fetched {
                if right_row[right_col_idx].is_null()
                    || cmp_values_collated(key, &right_row[right_col_idx], join_collation)
                        != Ordering::Equal
                {
                    continue;
                }
                if !right_bound.is_empty() && !row_matches(&right_row, &right_bound, &funcs)? {
                    continue;
                }
                if !filters.is_empty()
                    && !row_satisfies_filters(&join.table, &right_schema, &right_row, filters)?
                {
                    continue;
                }
                let mut combined = Vec::with_capacity(columns.len());
                combined.extend_from_slice(base_row);
                combined.extend_from_slice(&right_row);
                if !residual.is_empty()
                    && !self.row_matches_residual_preds(
                        &columns, &combined, &residual, None, &ctes, filters, &funcs,
                    )?
                {
                    continue;
                }
                matched.push(combined);
            }
        }
        Ok(Some((columns, matched, ScanPlan::IndexJoinScan, funcs)))
    }

    #[allow(clippy::too_many_arguments)]
    fn exec_select_joined(
        &self,
        projection: Projection,
        table: &str,
        alias: Option<&str>,
        base_as_of: Option<SystemTimeQuery>,
        base_valid_time: Option<&ValidTimeQuery>,
        joins: &[JoinClause],
        predicates: &[Predicate],
        group_by: &[KeyExpr],
        having: &[HavingPred],
        distinct: bool,
        order_by: &[(KeyExpr, bool)],
        limit: Option<usize>,
        offset: Option<usize>,
        ctes: &BTreeMap<String, CteTable>,
        filters: &[RowFilter],
        outer: Option<(&[JoinedColumn], &[Value])>,
    ) -> Result<QueryResult, SchemaError> {
        let funcs = self.all_functions_map()?;
        // Resolve source schemas first so source-local predicates can narrow
        // storage reads before any full table scan.
        let base_resolved = self.resolve_source_schema(
            table,
            base_as_of,
            base_valid_time,
            ctes,
            filters,
        )?;
        let left_schema = base_resolved.schema.clone();
        let base_loaded_len = base_resolved
            .preloaded_rows
            .as_ref()
            .map_or(0, Vec::len);
        let base_estimate =
            self.source_row_estimate(table, &left_schema, base_loaded_len, ctes);
        let base_source = make_source_node(
            0,
            table.to_string(),
            alias.map(|value| value.to_string()),
            left_schema
                .columns
                .iter()
                .map(|col| (col.name.clone(), col.col_type, col.collation))
                .collect(),
            Some(base_estimate),
        );
        let mut full_columns = joined_columns_from_source(&base_source);
        let mut base_schemas_by_source: Vec<Option<TableSchema>> =
            vec![None; joins.len() + 1];
        if left_schema.id != 0 {
            base_schemas_by_source[0] = Some(left_schema);
        }
        let mut resolved_sources = Vec::with_capacity(joins.len() + 1);
        resolved_sources.push(base_resolved);
        let mut join_nodes = Vec::with_capacity(joins.len());
        for (idx, join) in joins.iter().enumerate() {
            let resolved = self.resolve_source_schema(
                &join.table,
                join.as_of,
                join.valid_time.as_ref(),
                ctes,
                filters,
            )?;
            let loaded_len = resolved
                .preloaded_rows
                .as_ref()
                .map_or(0, Vec::len);
            let estimate = self.source_row_estimate(
                &join.table,
                &resolved.schema,
                loaded_len,
                ctes,
            );
            let source = make_source_node(
                idx + 1,
                join.table.clone(),
                join.alias.clone(),
                resolved
                    .schema
                    .columns
                    .iter()
                    .map(|col| (col.name.clone(), col.col_type, col.collation))
                    .collect(),
                Some(estimate),
            );
            let mut right_columns = joined_columns_from_source(&source);
            full_columns.append(&mut right_columns);
            if resolved.schema.id != 0 {
                base_schemas_by_source[idx + 1] = Some(resolved.schema.clone());
            }
            join_nodes.push(JoinNode {
                source,
                join_type: join.join_type,
                on: join.on.clone(),
            });
            resolved_sources.push(resolved);
        }
        let source_count = resolved_sources.len();

        // Validate the original predicate tree before rewrites can remove any
        // branch, preserving column/type errors.
        validate_predicates_for_columns(
            &full_columns,
            outer.map(|(outer_columns, _)| outer_columns),
            predicates,
            &funcs,
        )?;

        let mut used_index_join = false;
        let mut used_nested_loop_join = false;

        let shape = PlanShape {
            projection: projection.clone(),
            group_by: group_by.to_vec(),
            having: having.to_vec(),
            order_by: order_by.to_vec(),
        };
        let (optimized_plan, optimization_report) = optimize_select_plan(
            base_source,
            join_nodes,
            predicates.to_vec(),
            shape,
            self.optimizer_config.clone(),
        );
        let optimized_node = match optimized_plan {
            LogicalPlan::Select(node) => *node,
        };
        let optimized_always_false = optimization_report.always_false;

        let original_order: Vec<usize> = (0..source_count).collect();
        let mut optimized_order = Vec::with_capacity(source_count);
        optimized_order.push(optimized_node.base.source_id);
        for join in &optimized_node.joins {
            optimized_order.push(join.source.source_id);
        }
        let reordered = optimized_order != original_order;

        let mut rows = self.materialize_source_rows(
            &resolved_sources[optimized_node.base.source_id],
            &optimized_node.base,
            ctes,
            filters,
            &funcs,
        )?;
        let mut execution_columns = joined_columns_from_source(&optimized_node.base);
        let mut offsets: BTreeMap<usize, (usize, usize)> = BTreeMap::new();
        offsets.insert(
            optimized_node.base.source_id,
            (0, optimized_node.base.columns.len()),
        );
        let mut provenance: Option<Vec<Vec<usize>>> = if reordered {
            Some(
                (0..rows.len())
                    .map(|row_idx| {
                        let mut slots = vec![0usize; source_count];
                        slots[optimized_node.base.source_id] = row_idx;
                        slots
                    })
                    .collect(),
            )
        } else {
            None
        };

        for join in &optimized_node.joins {
            let right_resolved = &resolved_sources[join.source.source_id];
            let right_start = execution_columns.len();
            let mut right_columns = joined_columns_from_source(&join.source);
            let right_col_count = right_columns.len();
            execution_columns.append(&mut right_columns);
            offsets.insert(
                join.source.source_id,
                (right_start, right_col_count),
            );
            let mut on_pairs = Vec::with_capacity(join.on.len());
            let mut on_collations = Vec::with_capacity(join.on.len());
            for (lhs, rhs) in &join.on {
                let resolve_left = resolve_joined_column(&execution_columns[..right_start], lhs);
                let resolve_right = resolve_joined_column(&execution_columns[right_start..], rhs)
                    .map(|idx| idx + right_start);
                let pair = match (resolve_left, resolve_right) {
                    (Ok(li), Ok(ri)) => (li, ri),
                    _ => {
                        let li = resolve_joined_column(&execution_columns[..right_start], rhs)?;
                        let ri = resolve_joined_column(&execution_columns[right_start..], lhs)?
                            + right_start;
                        (li, ri)
                    }
                };
                let collation = resolve_joined_column(&full_columns, lhs)
                    .map(|idx| full_columns[idx].collation)
                    .unwrap_or_else(|_| execution_columns[pair.0].collation);
                on_pairs.push(pair);
                on_collations.push(collation);
            }

            #[derive(Clone, Copy)]
            enum JoinStrategy {
                Hash,
                NestedLoop,
                IndexLookup {
                    left_col: usize,
                    right_col_idx: usize,
                },
            }

            let base_schema = base_schemas_by_source[join.source.source_id].as_ref();
            let mut index_candidate: Option<(usize, usize, f64)> = None;
            if let Some(schema) = base_schema {
                for (pair_idx, &(li, ri)) in on_pairs.iter().enumerate() {
                    let right_col_idx = ri - right_start;
                    if execution_columns[li].col_type != schema.columns[right_col_idx].col_type {
                        continue;
                    }
                    let join_collation = on_collations[pair_idx];
                    let cost = if right_col_idx == schema.pk_idx {
                        if index_collation_covers(
                            schema.columns[schema.pk_idx].collation,
                            join_collation,
                        ) {
                            Some(1.0)
                        } else {
                            None
                        }
                    } else if let Some(idx) = schema.index_for_column(right_col_idx) {
                        if index_collation_covers(
                            crate::catalog::effective_index_collation(schema, idx, 0),
                            join_collation,
                        ) {
                            Some(if idx.unique { 1.0 } else { 1.5 })
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    if let Some(cost) = cost {
                        if index_candidate.map_or(true, |(_, _, c)| cost < c) {
                            index_candidate = Some((li, right_col_idx, cost));
                        }
                    }
                }
            }

            let choose_strategy = |inner_estimate: f64, outer_rows: f64| -> JoinStrategy {
                // Deterministic planner cost model: hash build/probe vs nested-loop
                // comparisons vs point lookups against the inner index.
                let hash_cost = inner_estimate * 2.0 + outer_rows + 1.0;
                let nested_cost = outer_rows * inner_estimate * 1.5;
                let index_cost = index_candidate.map(|(_, _, cost)| outer_rows * cost + 1.0);
                match index_candidate {
                    Some((left_col, right_col_idx, _))
                        if index_cost
                            .is_some_and(|cost| cost <= hash_cost && cost <= nested_cost) =>
                    {
                        JoinStrategy::IndexLookup {
                            left_col,
                            right_col_idx,
                        }
                    }
                    _ if nested_cost < hash_cost => JoinStrategy::NestedLoop,
                    _ => JoinStrategy::Hash,
                }
            };

            let provisional_strategy =
                choose_strategy(estimate_source_rows(&join.source), rows.len() as f64);
            let mut lookup_bound: Option<Vec<BoundPred>> = None;
            let lazy_lookup = if !reordered
                && matches!(provisional_strategy, JoinStrategy::IndexLookup { .. })
            {
                match self.prepare_lookup_filter(right_resolved, &join.source, filters, &funcs) {
                    Some(bound) => {
                        lookup_bound = Some(bound);
                        true
                    }
                    None => false,
                }
            } else {
                false
            };
            let mut right_rows: Option<Vec<Vec<Value>>> = None;
            let strategy = if lazy_lookup {
                provisional_strategy
            } else {
                let loaded = self.materialize_source_rows(
                    right_resolved,
                    &join.source,
                    ctes,
                    filters,
                    &funcs,
                )?;
                let actual_inner = loaded.len() as f64;
                right_rows = Some(loaded);
                choose_strategy(actual_inner, rows.len() as f64)
            };

            let mut combined = Vec::new();
            let mut combined_provenance: Option<Vec<Vec<usize>>> =
                provenance.as_ref().map(|_| Vec::with_capacity(rows.len()));
            match strategy {
                JoinStrategy::IndexLookup {
                    left_col,
                    right_col_idx,
                } => {
                    used_index_join = true;
                    if let Some(bound) = lookup_bound.take() {
                        let schema = &right_resolved.schema;
                        let mut lookup_cache: BTreeMap<Value, Vec<Vec<Value>>> = BTreeMap::new();
                        for (left_idx, left_row) in rows.iter().enumerate() {
                            let mut matched = false;
                            if !on_pairs.iter().any(|&(li, _)| left_row[li].is_null()) {
                                let key = left_row[left_col].clone();
                                if !key.is_null() && !lookup_cache.contains_key(&key) {
                                    let mut fetched: Vec<Vec<Value>> =
                                        if right_col_idx == schema.pk_idx {
                                            match self.get_by_pk_by_schema(schema, &key)? {
                                                Some(row) => vec![row],
                                                None => Vec::new(),
                                            }
                                        } else {
                                            let idx_def = schema
                                                .index_for_column(right_col_idx)
                                                .ok_or_else(|| {
                                                    SchemaError::CorruptCatalog(
                                                        "index disappeared during planning"
                                                            .to_string(),
                                                    )
                                                })?;
                                            self.lookup_by_index_by_schema(
                                                schema, idx_def.id, &key,
                                            )?
                                        };
                                    let mut kept = Vec::with_capacity(fetched.len());
                                    for right_row in fetched.drain(..) {
                                        if row_satisfies_filters(
                                            &right_resolved.name,
                                            schema,
                                            &right_row,
                                            filters,
                                        )? && row_matches(&right_row, &bound, &funcs)?
                                        {
                                            kept.push(right_row);
                                        }
                                    }
                                    lookup_cache.insert(key.clone(), kept);
                                }
                                if let Some(matched_rows) = lookup_cache.get(&key) {
                                    for (right_idx, right_row) in matched_rows.iter().enumerate() {
                                        let keys_match = on_pairs
                                            .iter()
                                            .zip(&on_collations)
                                            .all(|(&(li, ri), &collation)| {
                                                let lv = &left_row[li];
                                                let rv = &right_row[ri - right_start];
                                                !lv.is_null()
                                                    && !rv.is_null()
                                                    && cmp_values_collated(
                                                        lv,
                                                        rv,
                                                        collation,
                                                    ) == Ordering::Equal
                                            });
                                        if keys_match {
                                            let mut row = left_row.clone();
                                            row.extend(right_row.iter().cloned());
                                            combined.push(row);
                                            if let (Some(left_prov), Some(prov_out)) =
                                                (&provenance, &mut combined_provenance)
                                            {
                                                let mut slots = left_prov[left_idx].clone();
                                                slots[join.source.source_id] = right_idx;
                                                prov_out.push(slots);
                                            }
                                            matched = true;
                                        }
                                    }
                                }
                            }
                            if !matched && join.join_type == JoinType::Left {
                                let mut row = left_row.clone();
                                row.extend(std::iter::repeat(Value::Null).take(right_col_count));
                                combined.push(row);
                                if let (Some(left_prov), Some(prov_out)) =
                                    (&provenance, &mut combined_provenance)
                                {
                                    prov_out.push(left_prov[left_idx].clone());
                                }
                            }
                        }
                    } else {
                        let right_rows =
                            right_rows.as_ref().expect("materialized right rows");
                        let key_collation = on_pairs
                            .iter()
                            .position(|&(_, ri)| ri - right_start == right_col_idx)
                            .map(|pos| on_collations[pos])
                            .unwrap_or(TextCollation::Binary);
                        let mut lookup: BTreeMap<Value, Vec<usize>> = BTreeMap::new();
                        for (right_idx, right_row) in right_rows.iter().enumerate() {
                            let key = &right_row[right_col_idx];
                            if !key.is_null() {
                                lookup
                                    .entry(collation_key_value(key.clone(), key_collation))
                                    .or_default()
                                    .push(right_idx);
                            }
                        }
                        for (left_idx, left_row) in rows.iter().enumerate() {
                            let mut matched = false;
                            if !on_pairs.iter().any(|&(li, _)| left_row[li].is_null()) {
                                let lookup_key = collation_key_value(
                                    left_row[left_col].clone(),
                                    key_collation,
                                );
                                if let Some(indices) = lookup.get(&lookup_key) {
                                    for &right_idx in indices {
                                        let right_row = &right_rows[right_idx];
                                        let keys_match = on_pairs
                                            .iter()
                                            .zip(&on_collations)
                                            .all(|(&(li, ri), &collation)| {
                                                let lv = &left_row[li];
                                                let rv = &right_row[ri - right_start];
                                                !lv.is_null()
                                                    && !rv.is_null()
                                                    && cmp_values_collated(
                                                        lv,
                                                        rv,
                                                        collation,
                                                    ) == Ordering::Equal
                                            });
                                        if keys_match {
                                            let mut row = left_row.clone();
                                            row.extend(right_row.iter().cloned());
                                            combined.push(row);
                                            if let (Some(left_prov), Some(prov_out)) =
                                                (&provenance, &mut combined_provenance)
                                            {
                                                let mut slots = left_prov[left_idx].clone();
                                                slots[join.source.source_id] = right_idx;
                                                prov_out.push(slots);
                                            }
                                            matched = true;
                                        }
                                    }
                                }
                            }
                            if !matched && join.join_type == JoinType::Left {
                                let mut row = left_row.clone();
                                row.extend(std::iter::repeat(Value::Null).take(right_col_count));
                                combined.push(row);
                                if let (Some(left_prov), Some(prov_out)) =
                                    (&provenance, &mut combined_provenance)
                                {
                                    prov_out.push(left_prov[left_idx].clone());
                                }
                            }
                        }
                    }
                }
                JoinStrategy::NestedLoop => {
                    used_nested_loop_join = true;
                    let right_rows = right_rows.as_ref().expect("materialized right rows");
                    for (left_idx, left_row) in rows.iter().enumerate() {
                        let mut matched = false;
                        for (right_idx, right_row) in right_rows.iter().enumerate() {
                            let keys_match = on_pairs
                                .iter()
                                .zip(&on_collations)
                                .all(|(&(li, ri), &collation)| {
                                    let lv = &left_row[li];
                                    let rv = &right_row[ri - right_start];
                                    !lv.is_null()
                                        && !rv.is_null()
                                        && cmp_values_collated(lv, rv, collation)
                                            == Ordering::Equal
                                });
                            if keys_match {
                                let mut row = left_row.clone();
                                row.extend(right_row.iter().cloned());
                                combined.push(row);
                                if let (Some(left_prov), Some(prov_out)) =
                                    (&provenance, &mut combined_provenance)
                                {
                                    let mut slots = left_prov[left_idx].clone();
                                    slots[join.source.source_id] = right_idx;
                                    prov_out.push(slots);
                                }
                                matched = true;
                            }
                        }
                        if !matched && join.join_type == JoinType::Left {
                            let mut row = left_row.clone();
                            row.extend(std::iter::repeat(Value::Null).take(right_col_count));
                            combined.push(row);
                            if let (Some(left_prov), Some(prov_out)) =
                                (&provenance, &mut combined_provenance)
                            {
                                prov_out.push(left_prov[left_idx].clone());
                            }
                        }
                    }
                }
                JoinStrategy::Hash => {
                    let right_rows = right_rows.as_ref().expect("materialized right rows");
                    let build_estimate = right_rows
                        .len()
                        .saturating_mul(
                            right_rows
                                .first()
                                .map_or(0, Vec::len)
                                .saturating_mul(16)
                                .saturating_add(64),
                        );
                    if let Some(limit) = self
                        .sort_memory_limit_bytes
                        .filter(|limit| build_estimate > *limit)
                    {
                        self.spill_join_ops
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let (spilled_rows, spilled_prov) = self.spilled_hash_join(
                            &rows,
                            right_rows,
                            &on_pairs,
                            &on_collations,
                            right_start,
                            right_col_count,
                            join.join_type,
                            join.source.source_id,
                            provenance.as_ref(),
                            limit,
                        )?;
                        combined.extend(spilled_rows);
                        if let (Some(prov_out), Some(spilled)) =
                            (&mut combined_provenance, spilled_prov)
                        {
                            prov_out.extend(spilled);
                        }
                    } else {
                    let mut right_index: BTreeMap<Vec<Value>, Vec<usize>> = BTreeMap::new();
                    for (right_idx, right_row) in right_rows.iter().enumerate() {
                        let mut key = Vec::with_capacity(on_pairs.len());
                        let mut has_null = false;
                        for (&(_, ri), &collation) in on_pairs.iter().zip(&on_collations) {
                            let rv = &right_row[ri - right_start];
                            if rv.is_null() {
                                has_null = true;
                                break;
                            }
                            key.push(collation_key_value(rv.clone(), collation));
                        }
                        if !has_null {
                            right_index.entry(key).or_default().push(right_idx);
                        }
                    }
                    for (left_idx, left_row) in rows.iter().enumerate() {
                        let mut key = Vec::with_capacity(on_pairs.len());
                        let mut has_null = false;
                        for (&(li, _), &collation) in on_pairs.iter().zip(&on_collations) {
                            let lv = &left_row[li];
                            if lv.is_null() {
                                has_null = true;
                                break;
                            }
                            key.push(collation_key_value(lv.clone(), collation));
                        }
                        let mut matched = false;
                        if !has_null {
                            if let Some(indices) = right_index.get(&key) {
                                for &right_idx in indices {
                                    let right_row = &right_rows[right_idx];
                                    let mut row = left_row.clone();
                                    row.extend(right_row.iter().cloned());
                                    combined.push(row);
                                    if let (Some(left_prov), Some(prov_out)) =
                                        (&provenance, &mut combined_provenance)
                                    {
                                        let mut slots = left_prov[left_idx].clone();
                                        slots[join.source.source_id] = right_idx;
                                        prov_out.push(slots);
                                    }
                                    matched = true;
                                }
                            }
                        }
                        if !matched && join.join_type == JoinType::Left {
                            let mut row = left_row.clone();
                            row.extend(std::iter::repeat(Value::Null).take(right_col_count));
                            combined.push(row);
                            if let (Some(left_prov), Some(prov_out)) =
                                (&provenance, &mut combined_provenance)
                            {
                                prov_out.push(left_prov[left_idx].clone());
                            }
                        }
                    }
                    }
                }
            }
            rows = combined;
            if provenance.is_some() {
                provenance = combined_provenance;
            }
        }
        let result_plan = if optimized_always_false {
            ScanPlan::EmptyResult
        } else if joins.is_empty() {
            ScanPlan::FullTableScan
        } else if used_nested_loop_join {
            ScanPlan::NestedLoopJoinScan
        } else if used_index_join {
            ScanPlan::IndexJoinScan
        } else {
            ScanPlan::JoinScan
        };
        let join_plan = result_plan.clone();

        let columns;
        if reordered {
            // Reordering inner joins changes intermediate row order; restore
            // the exact original source-row lexicographic order before output.
            let provs = provenance.unwrap_or_default();
            let mut paired: Vec<(Vec<usize>, Vec<Value>)> =
                provs.into_iter().zip(rows.into_iter()).collect();
            paired.sort_by(|a, b| a.0.cmp(&b.0));
            let mut restored = Vec::with_capacity(paired.len());
            for (_, exec_row) in paired {
                let mut original_row = Vec::with_capacity(full_columns.len());
                for source_id in 0..source_count {
                    let (start, len) = offsets[&source_id];
                    original_row.extend(exec_row[start..start + len].iter().cloned());
                }
                restored.push(original_row);
            }
            rows = restored;
            columns = full_columns;
        } else {
            columns = full_columns;
        }

        let residual_filters = &optimized_node.filters;
        let bindable_preds: Vec<Predicate> = residual_filters
            .iter()
            .filter(|p| is_inner_bindable(&columns, p))
            .cloned()
            .collect();
        let residual_preds: Vec<&Predicate> = residual_filters
            .iter()
            .filter(|p| !is_inner_bindable(&columns, p))
            .collect();
        let bound = bind_predicates_joined(&columns, &bindable_preds, &funcs)?;
        let mut matched: Vec<Vec<Value>> = Vec::new();
        for row in rows {
            if !row_matches(&row, &bound, &funcs)? {
                continue;
            }
            if self.row_matches_residual_preds(
                &columns,
                &row,
                &residual_preds,
                outer,
                ctes,
                filters,
                &funcs,
            )? {
                matched.push(row);
            }
        }
        let _ = optimization_report;

        let has_aggregate = projection_has_aggregate(&projection)
            || order_by.iter().any(|(key, _)| key_expr_has_aggregate(key))
            || having.iter().any(having_pred_has_aggregate);
        if !group_by.is_empty() || has_aggregate || !having.is_empty() {
            return self.exec_grouped_select(
                projection,
                &columns,
                GroupedRowInput::Rows(&matched),
                group_by,
                having,
                distinct,
                order_by,
                limit,
                offset,
                join_plan,
                &funcs,
                ctes,
                filters,
            );
        }

        return self.finish_select_projection(
            projection,
            &columns,
            matched,
            distinct,
            order_by,
            limit,
            offset,
            result_plan,
            &funcs,
            ctes,
            filters,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_select_projection(
        &self,
        projection: Projection,
        columns: &[JoinedColumn],
        matched: Vec<Vec<Value>>,
        distinct: bool,
        order_by: &[(KeyExpr, bool)],
        limit: Option<usize>,
        offset: Option<usize>,
        result_plan: ScanPlan,
        funcs: &BTreeMap<String, FunctionDef>,
        ctes: &BTreeMap<String, CteTable>,
        filters: &[RowFilter],
    ) -> Result<QueryResult, SchemaError> {
        let mut matched = matched;
        let subq_ctx = ScalarSubqueryCtx {
            engine: self,
            columns,
            ctes,
            filters,
        };
        if !matches!(projection, Projection::Items(_)) && !order_by.is_empty() {
            enum SortSource {
                Column(usize),
                Scalar(ScalarFunc, Vec<BoundScalarArg>),
                Expr(BoundScalarArg),
            }
            let mut order_spec = Vec::with_capacity(order_by.len());
            for (key, asc) in order_by {
                let source = match key {
                    KeyExpr::Column(order_col) => {
                        SortSource::Column(resolve_joined_column(&columns, order_col)?)
                    }
                    KeyExpr::Ordinal(ordinal) => {
                        let col_idx = match &projection {
                            Projection::All => {
                                let visible: Vec<usize> = columns
                                    .iter()
                                    .enumerate()
                                    .filter(|(_, col)| !is_hidden_column_name(&col.name))
                                    .map(|(idx, _)| idx)
                                    .collect();
                                if *ordinal > visible.len() {
                                    return Err(SchemaError::ParseError(format!(
                                        "ORDER BY position {ordinal} is out of range"
                                    )));
                                }
                                visible[*ordinal - 1]
                            }
                            Projection::Columns(names) => {
                                if *ordinal > names.len() {
                                    return Err(SchemaError::ParseError(format!(
                                        "ORDER BY position {ordinal} is out of range"
                                    )));
                                }
                                resolve_joined_column(&columns, &names[ordinal - 1])?
                            }
                            Projection::Items(_) => unreachable!(),
                        };
                        SortSource::Column(col_idx)
                    }
                    KeyExpr::Scalar { func, args } => {
                        let bound = bind_scalar_checked(func, args, &columns, &funcs)?;
                        SortSource::Scalar(func.clone(), bound)
                    }
                    KeyExpr::Expr(expr) => {
                        let bound = bind_scalar_args(std::slice::from_ref(expr), &columns)?
                            .pop()
                            .ok_or_else(|| {
                                SchemaError::ParseError("empty ORDER BY expression".to_string())
                            })?;
                        bound_scalar_output_type(&bound, &columns, &funcs)?;
                        SortSource::Expr(bound)
                    }
                };
                let collation = match &source {
                    SortSource::Column(idx) => columns[*idx].collation,
                    SortSource::Expr(expr) => expression_collation(expr),
                    SortSource::Scalar(..) => TextCollation::Binary,
                };
                order_spec.push((source, *asc, collation));
            }
            let keyed = matched
                .into_iter()
                .map(|row| {
                    let mut keys = Vec::with_capacity(order_spec.len());
                    for (source, _, _) in &order_spec {
                        let value = match source {
                            SortSource::Column(idx) => row[*idx].clone(),
                            SortSource::Scalar(func, args) => {
                                eval_scalar_with_context(func, args, &row, &funcs, 0, None, Some(&subq_ctx))?
                            }
                            SortSource::Expr(expr) => {
                                eval_scalar_expr_with_subquery(expr, &row, &funcs, 0, &subq_ctx)?
                            }
                        };
                        keys.push(value);
                    }
                    Ok::<_, SchemaError>((row, keys))
                })
                .collect::<Result<Vec<_>, _>>()?;
            let cmp_spec: Vec<(bool, TextCollation)> = order_spec
                .iter()
                .map(|(_, asc, collation)| (*asc, *collation))
                .collect();
            matched = sort_keyed_rows_with_budget(
                keyed,
                &cmp_spec,
                self.sort_memory_limit_bytes,
            )?;
        }
        if let Projection::Items(items) = projection {
            let window_values = self.evaluate_windows(&columns, &matched, &items)?;
            let mut out_columns = Vec::with_capacity(items.len());
            let mut bound_scalars: Vec<Option<BoundScalarArg>> =
                Vec::with_capacity(items.len());
            let mut item_collations: Vec<TextCollation> = Vec::with_capacity(items.len());
            for item in &items {
                match item {
                    SelectItem::Column { name, alias } => {
                        let idx = resolve_joined_column(&columns, name)?;
                        let out_name = alias
                            .clone()
                            .unwrap_or_else(|| columns[idx].name.clone());
                        out_columns.push((out_name, columns[idx].col_type));
                        bound_scalars.push(None);
                        item_collations.push(columns[idx].collation);
                    }
                    SelectItem::Aggregate { .. } => unreachable!("grouped path handles aggregates"),
                    SelectItem::Scalar { func, args, alias } => {
                        let bound = bind_scalar_args(args, &columns)?;
                        let col_type = scalar_output_type(func, &bound, &columns, &funcs)?;
                        out_columns.push((
                            alias.clone().unwrap_or_else(|| func.name().to_string()),
                            col_type,
                        ));
                        let collation = bound
                            .iter()
                            .find_map(explicit_collation)
                            .unwrap_or(TextCollation::Binary);
                        bound_scalars.push(Some(BoundScalarArg::Scalar {
                            func: func.clone(),
                            args: bound,
                        }));
                        item_collations.push(collation);
                    }
                    SelectItem::Expr { expr, alias } => {
                        let bound = bind_scalar_args(std::slice::from_ref(expr), &columns)?
                            .pop()
                            .ok_or_else(|| {
                                SchemaError::ParseError(
                                    "empty projection expression".to_string(),
                                )
                            })?;
                        let col_type = bound_scalar_output_type(&bound, &columns, &funcs)?;
                        out_columns.push((
                            alias
                                .clone()
                                .unwrap_or_else(|| scalar_expr_default_name(expr)),
                            col_type,
                        ));
                        let collation = expression_collation(&bound);
                        bound_scalars.push(Some(bound));
                        item_collations.push(collation);
                    }
                    SelectItem::Window { expr: window, alias } => {
                        let col_type = match &window.func {
                            WindowFunc::RowNumber | WindowFunc::Rank | WindowFunc::CountStar => {
                                ColumnType::Int
                            }
                            WindowFunc::Count(_) => ColumnType::Int,
                            WindowFunc::Avg(_) => ColumnType::Float,
                            WindowFunc::Sum(arg)
                            | WindowFunc::Min(arg)
                            | WindowFunc::Max(arg) => {
                                let idx = resolve_joined_column(&columns, arg)?;
                                columns[idx].col_type
                            }
                        };
                        let out_name = alias
                            .clone()
                            .unwrap_or_else(|| window.func.name().to_string());
                        out_columns.push((out_name, col_type));
                        bound_scalars.push(None);
                        item_collations.push(match &window.func {
                            WindowFunc::Min(arg) | WindowFunc::Max(arg) => resolve_joined_column(&columns, arg)
                                .map(|idx| columns[idx].collation)
                                .unwrap_or(TextCollation::Binary),
                            _ => TextCollation::Binary,
                        });
                    }
                }
            }
            let mut item_values: Vec<Vec<Value>> = Vec::with_capacity(items.len());
            for (item_idx, item) in items.iter().enumerate() {
                match item {
                    SelectItem::Column { name, .. } => {
                        let idx = resolve_joined_column(&columns, name)?;
                        item_values.push(
                            matched.iter().map(|row| row[idx].clone()).collect(),
                        );
                    }
                    SelectItem::Scalar { .. } | SelectItem::Expr { .. } => {
                        let bound = bound_scalars[item_idx].as_ref().unwrap();
                        let mut vals = Vec::with_capacity(matched.len());
                        for row in &matched {
                            vals.push(eval_scalar_expr_with_subquery(bound, row, &funcs, 0, &subq_ctx)?);
                        }
                        item_values.push(vals);
                    }
                    SelectItem::Window { .. } => {
                        item_values.push(window_values[item_idx].clone());
                    }
                    SelectItem::Aggregate { .. } => unreachable!("grouped path handles aggregates"),
                }
            }
            let mut order_indices: Vec<usize> = (0..matched.len()).collect();
            if !order_by.is_empty() {
                enum SortTarget {
                    Source(usize),
                    Item(usize),
                    Scalar(ScalarFunc, Vec<BoundScalarArg>),
                    Expr(BoundScalarArg),
                }
                let mut order_spec = Vec::with_capacity(order_by.len());
                for (key, asc) in order_by {
                    let target = match key {
                        KeyExpr::Ordinal(ordinal) => {
                            if *ordinal > out_columns.len() {
                                return Err(SchemaError::ParseError(format!(
                                    "ORDER BY position {ordinal} is out of range"
                                )));
                            }
                            SortTarget::Item(ordinal - 1)
                        }
                        KeyExpr::Column(order_col) => {
                            if let Some(item_idx) = out_columns
                                .iter()
                                .position(|(name, _)| name == order_col)
                            {
                                SortTarget::Item(item_idx)
                            } else {
                                SortTarget::Source(resolve_joined_column(
                                    &columns, order_col,
                                )?)
                            }
                        }
                        KeyExpr::Scalar { func, args } => {
                            let bound = bind_scalar_checked(func, args, &columns, &funcs)?;
                            SortTarget::Scalar(func.clone(), bound)
                        }
                        KeyExpr::Expr(expr) => {
                            let bound = bind_scalar_args(std::slice::from_ref(expr), &columns)?
                                .pop()
                                .ok_or_else(|| {
                                    SchemaError::ParseError(
                                        "empty ORDER BY expression".to_string(),
                                    )
                                })?;
                            bound_scalar_output_type(&bound, &columns, &funcs)?;
                            SortTarget::Expr(bound)
                        }
                    };
                    let collation = match &target {
                        SortTarget::Item(item_idx) => item_collations[*item_idx],
                        SortTarget::Source(idx) => columns[*idx].collation,
                        SortTarget::Expr(expr) => expression_collation(expr),
                        SortTarget::Scalar(..) => TextCollation::Binary,
                    };
                    order_spec.push((target, *asc, collation));
                }
                let mut order_values: Vec<Vec<Value>> =
                    Vec::with_capacity(order_spec.len());
                for (target, _, _) in &order_spec {
                    let values = match target {
                        SortTarget::Source(idx) => {
                            matched.iter().map(|row| row[*idx].clone()).collect()
                        }
                        SortTarget::Item(item_idx) => item_values[*item_idx].clone(),
                        SortTarget::Scalar(func, args) => matched
                            .iter()
                            .map(|row| eval_scalar_with_context(func, args, row, &funcs, 0, None, Some(&subq_ctx)))
                            .collect::<Result<Vec<_>, _>>()?,
                        SortTarget::Expr(expr) => matched
                            .iter()
                            .map(|row| eval_scalar_expr_with_subquery(expr, row, &funcs, 0, &subq_ctx))
                            .collect::<Result<Vec<_>, _>>()?,
                    };
                    order_values.push(values);
                }
                order_indices.sort_by(|&a, &b| {
                    for (term, (_, asc, collation)) in order_spec.iter().enumerate() {
                        let ord = cmp_values_collated(
                            &order_values[term][a],
                            &order_values[term][b],
                            *collation,
                        );
                        if ord != Ordering::Equal {
                            return if *asc { ord } else { ord.reverse() };
                        }
                    }
                    Ordering::Equal
                });
            }
            let mut projected_rows = Vec::with_capacity(order_indices.len());
            for row_idx in order_indices {
                let mut out_row = Vec::with_capacity(items.len());
                for item_idx in 0..items.len() {
                    out_row.push(item_values[item_idx][row_idx].clone());
                }
                projected_rows.push(out_row);
            }
            if distinct {
                let (rows, spilled) = dedup_rows_collated_budget(
                    projected_rows,
                    &item_collations,
                    self.sort_memory_limit_bytes,
                )?;
                projected_rows = rows;
                if spilled {
                    self.spill_distinct_ops
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            }
            let projected_rows = apply_offset_limit(projected_rows, offset, limit);
            return Ok(QueryResult::Rows {
                columns: out_columns,
                rows: projected_rows,
                plan: result_plan.clone(),
            });
        }

        let (proj_indices, out_columns): (Vec<usize>, Vec<(String, ColumnType)>) =
            match projection {
                Projection::All => {
                    let visible: Vec<usize> = columns
                        .iter()
                        .enumerate()
                        .filter(|(_, col)| !is_hidden_column_name(&col.name))
                        .map(|(idx, _)| idx)
                        .collect();
                    let cols = visible
                        .iter()
                        .map(|&idx| (columns[idx].name.clone(), columns[idx].col_type))
                        .collect();
                    (visible, cols)
                }
                Projection::Columns(names) => {
                    let mut idxs = Vec::with_capacity(names.len());
                    let mut cols = Vec::with_capacity(names.len());
                    for name in names {
                        let idx = resolve_joined_column(&columns, &name)?;
                        idxs.push(idx);
                        cols.push((columns[idx].name.clone(), columns[idx].col_type));
                    }
                    (idxs, cols)
                }
                Projection::Items(_) => unreachable!("window projection handled above"),
            };
        let mut projected_rows: Vec<Vec<Value>> = matched
            .into_iter()
            .map(|row| proj_indices.iter().map(|&idx| row[idx].clone()).collect())
            .collect();
        if distinct {
            let collations: Vec<TextCollation> = proj_indices
                .iter()
                .map(|&idx| columns[idx].collation)
                .collect();
            let (rows, spilled) = dedup_rows_collated_budget(
                projected_rows,
                &collations,
                self.sort_memory_limit_bytes,
            )?;
            projected_rows = rows;
            if spilled {
                self.spill_distinct_ops
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        let projected_rows = apply_offset_limit(projected_rows, offset, limit);
        Ok(QueryResult::Rows {
            columns: out_columns,
            rows: projected_rows,
            plan: result_plan,
        })
    }

    fn aggregate_result_precomputed(
        &self,
        func: &WindowFunc,
        columns: &[JoinedColumn],
        agg_specs: &[AggSpec],
        agg_results: &[Value],
    ) -> Result<Value, SchemaError> {
        let spec = resolve_agg_spec(func, columns)?;
        let idx = agg_specs.iter().position(|s| s == &spec).ok_or_else(|| {
            SchemaError::ParseError(format!(
                "aggregate function {}() was not registered for grouped evaluation",
                func.name()
            ))
        })?;
        Ok(agg_results.get(idx).cloned().unwrap_or(Value::Null))
    }

    #[allow(clippy::too_many_arguments)]
    fn having_column_value(
        &self,
        col: &str,
        columns: &[JoinedColumn],
        items: &[SelectItem],
        item_scalar_bounds: &[Option<BoundScalarArg>],
        rep: &[Value],
        group_keys: &[BoundGroupKey],
        agg_specs: &[AggSpec],
        agg_results: &[Value],
        funcs: &BTreeMap<String, FunctionDef>,
        subq_ctx: &dyn ScalarSubqueryEvaluator,
    ) -> Result<Value, SchemaError> {
        match resolve_joined_column(columns, col) {
            Ok(idx) => {
                if !is_grouped_column(group_keys, idx) {
                    return Err(SchemaError::ParseError(format!(
                        "column '{col}' must appear in GROUP BY or be aggregated"
                    )));
                }
                Ok(rep[idx].clone())
            }
            Err(SchemaError::ColumnNotFound(_)) => {
                let position = items.iter().position(|item| {
                    select_item_output_name(item).as_deref() == Some(col)
                });
                let Some(pos) = position else {
                    return Err(SchemaError::ColumnNotFound(col.to_string()));
                };
                match &items[pos] {
                    SelectItem::Column { name, .. } => {
                        let idx = resolve_joined_column(columns, name)?;
                        if !is_grouped_column(group_keys, idx) {
                            return Err(SchemaError::ParseError(format!(
                                "column '{col}' must appear in GROUP BY or be aggregated"
                            )));
                        }
                        Ok(rep[idx].clone())
                    }
                    SelectItem::Aggregate { func, .. } => self.aggregate_result_precomputed(
                        func,
                        columns,
                        agg_specs,
                        agg_results,
                    ),
                    SelectItem::Scalar { .. } | SelectItem::Expr { .. } => {
                        let bound = item_scalar_bounds[pos].as_ref().ok_or_else(|| {
                            SchemaError::ParseError(
                                "empty HAVING expression".to_string(),
                            )
                        })?;
                        eval_scalar_expr_grouped_with_subquery(
                            bound,
                            rep,
                            funcs,
                            0,
                            agg_specs,
                            agg_results,
                            subq_ctx,
                        )
                    }
                    SelectItem::Window { .. } => Err(SchemaError::ParseError(
                        "window functions cannot be used in HAVING".to_string(),
                    )),
                }
            }
            Err(other) => Err(other),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn having_matches(
        &self,
        having: &[HavingPred],
        having_bounds: &[Option<BoundScalarArg>],
        columns: &[JoinedColumn],
        items: &[SelectItem],
        item_scalar_bounds: &[Option<BoundScalarArg>],
        item_collations: &[TextCollation],
        rep: &[Value],
        group_keys: &[BoundGroupKey],
        agg_specs: &[AggSpec],
        agg_results: &[Value],
        funcs: &BTreeMap<String, FunctionDef>,
        subq_ctx: &dyn ScalarSubqueryEvaluator,
    ) -> Result<bool, SchemaError> {
        for (pred_idx, pred) in having.iter().enumerate() {
            match pred {
                HavingPred::AggCmp { func, op, val } => {
                    let agg = self.aggregate_result_precomputed(
                        func,
                        columns,
                        agg_specs,
                        agg_results,
                    )?;
                    if agg.is_null() || val.is_null() {
                        return Ok(false);
                    }
                    let collation = aggregate_output_collation(func, columns);
                    if !op_matches(op, cmp_values_collated(&agg, val, collation)) {
                        return Ok(false);
                    }
                }
                HavingPred::AggIsNull { func, negated } => {
                    let agg = self.aggregate_result_precomputed(
                        func,
                        columns,
                        agg_specs,
                        agg_results,
                    )?;
                    let is_null = agg.is_null();
                    if *negated == is_null {
                        return Ok(false);
                    }
                }
                HavingPred::Cmp { col, op, val } => {
                    let cell = self.having_column_value(
                        col,
                        columns,
                        items,
                        item_scalar_bounds,
                        rep,
                        group_keys,
                        agg_specs,
                        agg_results,
                        funcs,
                        subq_ctx,
                    )?;
                    if cell.is_null() || val.is_null() {
                        return Ok(false);
                    }
                    let collation = match resolve_joined_column(columns, col) {
                        Ok(idx) => columns[idx].collation,
                        Err(_) => items
                            .iter()
                            .position(|item| {
                                select_item_output_name(item).as_deref() == Some(col.as_str())
                            })
                            .and_then(|pos| item_collations.get(pos).copied())
                            .unwrap_or(TextCollation::Binary),
                    };
                    if !op_matches(op, cmp_values_collated(&cell, val, collation)) {
                        return Ok(false);
                    }
                }
                HavingPred::IsNull { col, negated } => {
                    let cell = self.having_column_value(
                        col,
                        columns,
                        items,
                        item_scalar_bounds,
                        rep,
                        group_keys,
                        agg_specs,
                        agg_results,
                        funcs,
                        subq_ctx,
                    )?;
                    let is_null = cell.is_null();
                    if *negated == is_null {
                        return Ok(false);
                    }
                }
                HavingPred::Like {
                    col,
                    pattern,
                    case_insensitive,
                    negated,
                } => {
                    let cell = self.having_column_value(
                        col,
                        columns,
                        items,
                        item_scalar_bounds,
                        rep,
                        group_keys,
                        agg_specs,
                        agg_results,
                        funcs,
                        subq_ctx,
                    )?;
                    let Value::Text(text) = &cell else {
                        return Ok(false);
                    };
                    let ok = like_match(text, pattern, *case_insensitive);
                    if *negated == ok {
                        return Ok(false);
                    }
                }
                HavingPred::ExprBool { .. } => {
                    let bound = having_bounds[pred_idx].as_ref().ok_or_else(|| {
                        SchemaError::ParseError("unbound HAVING expression".to_string())
                    })?;
                    let value = eval_scalar_expr_grouped_with_subquery(
                        bound,
                        rep,
                        funcs,
                        0,
                        agg_specs,
                        agg_results,
                        subq_ctx,
                    )?;
                    if value_to_tribool(&value)? != TriBool::True {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    }

    #[allow(clippy::too_many_arguments)]
    fn spilled_hash_join(
        &self,
        left_rows: &[Vec<Value>],
        right_rows: &[Vec<Value>],
        on_pairs: &[(usize, usize)],
        on_collations: &[TextCollation],
        right_start: usize,
        right_col_count: usize,
        join_type: JoinType,
        right_source_id: usize,
        provenance: Option<&Vec<Vec<usize>>>,
        limit: usize,
    ) -> Result<(Vec<Vec<Value>>, Option<Vec<Vec<usize>>>), SchemaError> {
        let right_cols = right_rows.first().map_or(0, Vec::len);
        let avg_item = (left_rows.first().map_or(0, Vec::len) + right_cols) * 16 + 80;
        let max_items = (limit.max(1) / avg_item.max(1)).max(1);
        let seq = SQL_SORT_TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let root = std::env::temp_dir().join(format!(
            "axion-sql-join-{}-{seq}",
            std::process::id()
        ));
        let mut env = axion_hal::OsEnv::new(root.clone()).map_err(SchemaError::Io)?;
        let mut left_sorter = crate::exec_mem::ExternalSorter::new("join/left", max_items);
        let mut right_sorter = crate::exec_mem::ExternalSorter::new("join/right", max_items);
        for (row_idx, row) in left_rows.iter().enumerate() {
            let mut key_values = Vec::with_capacity(on_pairs.len());
            let mut has_null = false;
            for (&(left_idx, _), &collation) in on_pairs.iter().zip(on_collations) {
                let value = &row[left_idx];
                if value.is_null() {
                    has_null = true;
                    break;
                }
                key_values.push(collation_key_value(value.clone(), collation));
            }
            let mut key = Vec::new();
            if has_null {
                key.push(0u8);
            } else {
                key.push(1u8);
                key.extend_from_slice(&crate::codec::encode_row(&key_values));
            }
            let row_bytes = crate::codec::encode_row(row);
            let mut value = Vec::with_capacity(8 + row_bytes.len());
            value.extend_from_slice(&(row_idx as u64).to_be_bytes());
            value.extend_from_slice(&row_bytes);
            left_sorter
                .push(&mut env, key, value)
                .map_err(SchemaError::Io)?;
        }
        for (row_idx, row) in right_rows.iter().enumerate() {
            let mut key_values = Vec::with_capacity(on_pairs.len());
            let mut has_null = false;
            for (&(_, right_idx), &collation) in on_pairs.iter().zip(on_collations) {
                let value = &row[right_idx - right_start];
                if value.is_null() {
                    has_null = true;
                    break;
                }
                key_values.push(collation_key_value(value.clone(), collation));
            }
            if has_null {
                continue;
            }
            let mut key = vec![1u8];
            key.extend_from_slice(&crate::codec::encode_row(&key_values));
            let row_bytes = crate::codec::encode_row(row);
            let mut value = Vec::with_capacity(8 + row_bytes.len());
            value.extend_from_slice(&(row_idx as u64).to_be_bytes());
            value.extend_from_slice(&row_bytes);
            right_sorter
                .push(&mut env, key, value)
                .map_err(SchemaError::Io)?;
        }
        let mut left_cursor = left_sorter.finish_merge(&mut env).map_err(SchemaError::Io)?;
        let mut right_cursor = right_sorter.finish_merge(&mut env).map_err(SchemaError::Io)?;
        let mut next_left = left_cursor.next(&mut env).map_err(SchemaError::Io)?;
        let mut next_right = right_cursor.next(&mut env).map_err(SchemaError::Io)?;
        let mut out_rows: Vec<Vec<Value>> = Vec::new();
        let mut out_prov: Vec<Vec<usize>> = Vec::new();
        let decode_value = |value: &[u8]| -> Result<(u64, Vec<Value>), SchemaError> {
            if value.len() < 8 {
                return Err(SchemaError::CorruptCatalog(
                    "truncated join spill record".to_string(),
                ));
            }
            let idx = u64::from_be_bytes(value[..8].try_into().unwrap());
            Ok((idx, crate::codec::decode_row(&value[8..])?))
        };
        while let Some((left_key, left_value)) = next_left.take() {
            let (left_idx, left_row) = decode_value(&left_value)?;
            if left_key.first().copied() == Some(0) {
                let mut row = left_row;
                row.extend(std::iter::repeat(Value::Null).take(right_col_count));
                out_rows.push(row);
                if let Some(prov) = provenance {
                    out_prov.push(prov[left_idx as usize].clone());
                }
                next_left = left_cursor.next(&mut env).map_err(SchemaError::Io)?;
                continue;
            }
            while let Some((right_key, _)) = &next_right {
                if right_key.as_slice() < left_key.as_slice() {
                    next_right = right_cursor.next(&mut env).map_err(SchemaError::Io)?;
                } else {
                    break;
                }
            }
            let keys_equal = next_right
                .as_ref()
                .is_some_and(|(right_key, _)| right_key == &left_key);
            if !keys_equal {
                if join_type == JoinType::Left {
                    let mut row = left_row;
                    row.extend(std::iter::repeat(Value::Null).take(right_col_count));
                    out_rows.push(row);
                    if let Some(prov) = provenance {
                        out_prov.push(prov[left_idx as usize].clone());
                    }
                }
                next_left = left_cursor.next(&mut env).map_err(SchemaError::Io)?;
                continue;
            }
            // Collect one key group from each spilled side.
            let mut left_group = vec![(left_idx, left_row)];
            loop {
                let next = left_cursor.next(&mut env).map_err(SchemaError::Io)?;
                match next {
                    Some((key, value)) if key == left_key => {
                        left_group.push(decode_value(&value)?);
                    }
                    other => {
                        next_left = other;
                        break;
                    }
                }
            }
            let mut right_group = Vec::new();
            let (first_right_key, first_right_value) = next_right.take().unwrap();
            let _ = first_right_key;
            right_group.push(decode_value(&first_right_value)?);
            loop {
                let next = right_cursor.next(&mut env).map_err(SchemaError::Io)?;
                match next {
                    Some((key, value)) if key == left_key => {
                        right_group.push(decode_value(&value)?);
                    }
                    other => {
                        next_right = other;
                        break;
                    }
                }
            }
            for (left_idx, left_row) in &left_group {
                for (right_idx, right_row) in &right_group {
                    let mut row = left_row.clone();
                    row.extend(right_row.iter().cloned());
                    out_rows.push(row);
                    if let Some(prov) = provenance {
                        let mut slots = prov[*left_idx as usize].clone();
                        slots[right_source_id] = *right_idx as usize;
                        out_prov.push(slots);
                    }
                }
            }
        }
        left_cursor.cleanup(&mut env);
        right_cursor.cleanup(&mut env);
        let _ = std::fs::remove_dir_all(&root);
        Ok((
            out_rows,
            provenance.map(|_| out_prov),
        ))
    }

    fn compute_groups_with_budget(
        &self,
        input: GroupedRowInput<'_>,
        group_keys: &[BoundGroupKey],
        funcs: &BTreeMap<String, FunctionDef>,
        agg_specs: &[AggSpec],
        limit: usize,
    ) -> Result<Vec<GroupData>, SchemaError> {
        let avg_item = 64usize
            .saturating_add(group_keys.len().saturating_mul(16))
            .saturating_add(agg_specs.len().saturating_mul(32));
        let max_items = (limit.max(1) / avg_item.max(1)).max(1);
        let seq = SQL_SORT_TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let root = std::env::temp_dir().join(format!(
            "axion-sql-group-{}-{seq}",
            std::process::id()
        ));
        let mut env = axion_hal::OsEnv::new(root.clone()).map_err(SchemaError::Io)?;
        let mut sorter = crate::exec_mem::ExternalSorter::new("group/runs", max_items);
        {
            let mut push_row = |row: &[Value]| -> Result<(), SchemaError> {
                let mut key_values = Vec::with_capacity(group_keys.len());
                for key in group_keys {
                    key_values.push(key.eval(row, funcs)?);
                }
                let key = crate::codec::encode_row(&key_values);
                let row_bytes = crate::codec::encode_row(row);
                sorter
                    .push(&mut env, key, row_bytes)
                    .map_err(SchemaError::Io)?;
                Ok(())
            };
            match input {
                GroupedRowInput::Rows(rows) => {
                    for row in rows {
                        push_row(row)?;
                    }
                }
                GroupedRowInput::ProjectedScan { schema, selected } => {
                    self.scan_table_by_schema_projected_visit(schema, selected, |row| {
                        push_row(row)
                    })?;
                }
            }
        }
        let mut cursor = sorter.finish_merge(&mut env).map_err(SchemaError::Io)?;
        let mut groups = Vec::new();
        let mut current_key: Option<Vec<u8>> = None;
        let mut current_group: Option<GroupData> = None;
        while let Some((key, value)) = cursor.next(&mut env).map_err(SchemaError::Io)? {
            if current_key.as_deref() != Some(key.as_slice()) {
                if let Some(group) = current_group.take() {
                    groups.push(group);
                }
                current_key = Some(key);
            }
            let row = crate::codec::decode_row(&value)?;
            if current_group.is_none() {
                current_group = Some(GroupData::new(&row, agg_specs));
            }
            current_group
                .as_mut()
                .expect("group initialized")
                .update(&row, agg_specs, funcs)?;
        }
        if let Some(group) = current_group.take() {
            groups.push(group);
        }
        cursor.cleanup(&mut env);
        let _ = std::fs::remove_dir_all(&root);
        Ok(groups)
    }

    fn exec_grouped_select(
        &self,
        projection: Projection,
        columns: &[JoinedColumn],
        input: GroupedRowInput<'_>,
        group_by: &[KeyExpr],
        having: &[HavingPred],
        distinct: bool,
        order_by: &[(KeyExpr, bool)],
        limit: Option<usize>,
        offset: Option<usize>,
        plan: ScanPlan,
        funcs: &BTreeMap<String, FunctionDef>,
        ctes: &BTreeMap<String, CteTable>,
        filters: &[RowFilter],
    ) -> Result<QueryResult, SchemaError> {
        let subq_ctx = ScalarSubqueryCtx {
            engine: self,
            columns,
            ctes,
            filters,
        };
        let projection_is_all = matches!(projection, Projection::All);
        let items = match projection {
            Projection::Items(items) => items,
            Projection::Columns(names) => names
                .into_iter()
                .map(|name| SelectItem::Column { name, alias: None })
                .collect(),
            Projection::All => {
                return Err(SchemaError::ParseError(
                    "SELECT * is not supported with GROUP BY/aggregates".to_string(),
                ))
            }
        };
        if items.iter().any(|item| matches!(item, SelectItem::Window { .. })) {
            return Err(SchemaError::ParseError(
                "window functions cannot be combined with GROUP BY/aggregates".to_string(),
            ));
        }

        let mut group_keys = Vec::with_capacity(group_by.len());
        for key in group_by {
            let resolved = match key {
                KeyExpr::Ordinal(ordinal) => {
                    let ordinal = *ordinal;
                    if projection_is_all {
                        if ordinal > columns.len() {
                            return Err(SchemaError::ParseError(format!(
                                "GROUP BY position {ordinal} is out of range"
                            )));
                        }
                        BoundGroupKey::Column(ordinal - 1, columns[ordinal - 1].collation)
                    } else {
                        let Some(item) = items.get(ordinal - 1) else {
                            return Err(SchemaError::ParseError(format!(
                                "GROUP BY position {ordinal} is out of range"
                            )));
                        };
                        match item {
                            SelectItem::Column { name, .. } => {
                                {
                                    let idx = resolve_joined_column(columns, name)?;
                                    BoundGroupKey::Column(idx, columns[idx].collation)
                                }
                            }
                            SelectItem::Scalar { func, args, .. } => {
                                let bound = bind_scalar_checked(func, args, columns, funcs)?;
                                BoundGroupKey::Scalar {
                                    func: func.clone(),
                                    args: bound,
                                }
                            }
                            SelectItem::Expr { expr, .. } => {
                                let bound = bind_scalar_args(
                                    std::slice::from_ref(expr),
                                    columns,
                                )?
                                .pop()
                                .ok_or_else(|| {
                                    SchemaError::ParseError(
                                        "empty GROUP BY expression".to_string(),
                                    )
                                })?;
                                bound_scalar_output_type(&bound, columns, funcs)?;
                                BoundGroupKey::Expr(bound)
                            }
                            _ => {
                                return Err(SchemaError::ParseError(format!(
                                    "GROUP BY position {ordinal} must refer to a selected column"
                                )))
                            }
                        }
                    }
                }
                KeyExpr::Column(col) => match resolve_joined_column(columns, col) {
                    Ok(idx) => BoundGroupKey::Column(idx, columns[idx].collation),
                    Err(SchemaError::ColumnNotFound(_)) => {
                        let mut found = None;
                        for item in &items {
                            match item {
                                SelectItem::Column { name, alias }
                                    if alias.as_deref() == Some(col.as_str()) || name == col =>
                                {
                                    let idx = resolve_joined_column(columns, name)?;
                                    found = Some(BoundGroupKey::Column(
                                        idx,
                                        columns[idx].collation,
                                    ));
                                    break;
                                }
                                SelectItem::Scalar {
                                    func,
                                    args,
                                    alias: Some(alias),
                                } if alias == col => {
                                    let bound = bind_scalar_checked(func, args, columns, funcs)?;
                                    found = Some(BoundGroupKey::Scalar {
                                        func: func.clone(),
                                        args: bound,
                                    });
                                    break;
                                }
                                SelectItem::Expr {
                                    expr,
                                    alias: Some(alias),
                                } if alias == col => {
                                    let bound = bind_scalar_args(
                                        std::slice::from_ref(expr),
                                        columns,
                                    )?
                                    .pop()
                                    .ok_or_else(|| {
                                        SchemaError::ParseError(
                                            "empty GROUP BY expression".to_string(),
                                        )
                                    })?;
                                    bound_scalar_output_type(&bound, columns, funcs)?;
                                    found = Some(BoundGroupKey::Expr(bound));
                                    break;
                                }
                                _ => {}
                            }
                        }
                        let Some(resolved) = found else {
                            return Err(SchemaError::ColumnNotFound(col.clone()));
                        };
                        resolved
                    }
                    Err(other) => return Err(other),
                },
                KeyExpr::Scalar { func, args } => {
                    let bound = bind_scalar_checked(func, args, columns, funcs)?;
                    BoundGroupKey::Scalar {
                        func: func.clone(),
                        args: bound,
                    }
                }
                KeyExpr::Expr(expr) => {
                    let bound = bind_scalar_args(std::slice::from_ref(expr), columns)?
                        .pop()
                        .ok_or_else(|| {
                            SchemaError::ParseError("empty GROUP BY expression".to_string())
                        })?;
                    bound_scalar_output_type(&bound, columns, funcs)?;
                    BoundGroupKey::Expr(bound)
                }
            };
            match &resolved {
                BoundGroupKey::Scalar { args, .. } => {
                    if args.iter().any(bound_arg_contains_aggregate) {
                        return Err(SchemaError::ParseError(
                            "aggregate functions are not allowed in GROUP BY".to_string(),
                        ));
                    }
                }
                BoundGroupKey::Expr(expr) => {
                    if bound_arg_contains_aggregate(expr) {
                        return Err(SchemaError::ParseError(
                            "aggregate functions are not allowed in GROUP BY".to_string(),
                        ));
                    }
                }
                BoundGroupKey::Column(_, _) => {}
            }
            group_keys.push(resolved);
        }

        let mut out_columns = Vec::with_capacity(items.len());
        let mut item_scalar_bounds: Vec<Option<BoundScalarArg>> =
            Vec::with_capacity(items.len());
        let mut item_collations: Vec<TextCollation> = Vec::with_capacity(items.len());
        for item in &items {
            match item {
                SelectItem::Column { name, alias } => {
                    let idx = resolve_joined_column(columns, name)?;
                    if !is_grouped_column(&group_keys, idx) {
                        return Err(SchemaError::ParseError(format!(
                            "column '{name}' must appear in GROUP BY or be aggregated"
                        )));
                    }
                    out_columns.push((
                        alias.clone().unwrap_or_else(|| columns[idx].name.clone()),
                        columns[idx].col_type,
                    ));
                    item_scalar_bounds.push(None);
                    item_collations.push(columns[idx].collation);
                }
                SelectItem::Aggregate { func, alias } => {
                    let col_type = match func {
                        WindowFunc::CountStar | WindowFunc::Count(_) => ColumnType::Int,
                        WindowFunc::Avg(_) => ColumnType::Float,
                        WindowFunc::Sum(arg)
                        | WindowFunc::Min(arg)
                        | WindowFunc::Max(arg) => {
                            let idx = resolve_joined_column(columns, arg)?;
                            columns[idx].col_type
                        }
                        WindowFunc::RowNumber | WindowFunc::Rank => {
                            return Err(SchemaError::ParseError(
                                "row_number/rank are not aggregate functions".to_string(),
                            ))
                        }
                    };
                    out_columns.push((
                        alias.clone().unwrap_or_else(|| func.name().to_string()),
                        col_type,
                    ));
                    item_scalar_bounds.push(None);
                    item_collations.push(match func {
                        WindowFunc::Min(arg) | WindowFunc::Max(arg) => {
                            resolve_joined_column(columns, arg)
                                .map(|idx| columns[idx].collation)
                                .unwrap_or(TextCollation::Binary)
                        }
                        _ => TextCollation::Binary,
                    });
                }
                SelectItem::Scalar { func, args, alias } => {
                    let bound = bind_scalar_args(args, columns)?;
                    let col_type = scalar_output_type(func, &bound, columns, funcs)?;
                    let wrapped = BoundScalarArg::Scalar {
                        func: func.clone(),
                        args: bound,
                    };
                    if !bound_arg_grouped(&wrapped, &group_keys) {
                        return Err(SchemaError::ParseError(
                            "scalar function arguments must appear in GROUP BY".to_string(),
                        ));
                    }
                    let collation = match &wrapped {
                        BoundScalarArg::Scalar { args, .. } => args
                            .iter()
                            .find_map(explicit_collation)
                            .unwrap_or(TextCollation::Binary),
                        _ => TextCollation::Binary,
                    };
                    out_columns.push((
                        alias.clone().unwrap_or_else(|| func.name().to_string()),
                        col_type,
                    ));
                    item_scalar_bounds.push(Some(wrapped));
                    item_collations.push(collation);
                }
                SelectItem::Expr { expr, alias } => {
                    let bound = bind_scalar_args(std::slice::from_ref(expr), columns)?
                        .pop()
                        .ok_or_else(|| {
                            SchemaError::ParseError(
                                "empty projection expression".to_string(),
                            )
                        })?;
                    let col_type = bound_scalar_output_type(&bound, columns, funcs)?;
                    if !bound_arg_grouped(&bound, &group_keys) {
                        return Err(SchemaError::ParseError(
                            "expression arguments must appear in GROUP BY or be aggregated"
                                .to_string(),
                        ));
                    }
                    let collation = expression_collation(&bound);
                    out_columns.push((
                        alias
                            .clone()
                            .unwrap_or_else(|| scalar_expr_default_name(expr)),
                        col_type,
                    ));
                    item_scalar_bounds.push(Some(bound));
                    item_collations.push(collation);
                }
                SelectItem::Window { .. } => unreachable!("rejected above"),
            }
        }

        enum GroupOrderTarget {
            Item(usize),
            Source(usize),
            Scalar(ScalarFunc, Vec<BoundScalarArg>),
            Expr(BoundScalarArg),
        }
        let mut order_spec = Vec::with_capacity(order_by.len());
        for (key, asc) in order_by {
            let target = match key {
                KeyExpr::Ordinal(ordinal) => {
                    if *ordinal > out_columns.len() {
                        return Err(SchemaError::ParseError(format!(
                            "ORDER BY position {ordinal} is out of range"
                        )));
                    }
                    GroupOrderTarget::Item(ordinal - 1)
                }
                KeyExpr::Column(order_col) => {
                    if let Some(pos) = out_columns
                        .iter()
                        .position(|(name, _)| name == order_col)
                    {
                        GroupOrderTarget::Item(pos)
                    } else {
                        match resolve_joined_column(columns, order_col) {
                            Ok(idx) => {
                                if !is_grouped_column(&group_keys, idx) {
                                    return Err(SchemaError::ParseError(format!(
                                        "column '{order_col}' must appear in GROUP BY or be aggregated"
                                    )));
                                }
                                GroupOrderTarget::Source(idx)
                            }
                            Err(SchemaError::ColumnNotFound(_)) => {
                                return Err(SchemaError::ColumnNotFound(order_col.clone()))
                            }
                            Err(other) => return Err(other),
                        }
                    }
                }
                KeyExpr::Scalar { func, args } => {
                    let bound = bind_scalar_checked(func, args, columns, funcs)?;
                    let wrapped = BoundScalarArg::Scalar {
                        func: func.clone(),
                        args: bound,
                    };
                    if !bound_arg_grouped(&wrapped, &group_keys) {
                        return Err(SchemaError::ParseError(
                            "scalar function arguments must appear in GROUP BY".to_string(),
                        ));
                    }
                    GroupOrderTarget::Scalar(func.clone(), match wrapped {
                        BoundScalarArg::Scalar { args, .. } => args,
                        _ => unreachable!(),
                    })
                }
                KeyExpr::Expr(expr) => {
                    let bound = bind_scalar_args(std::slice::from_ref(expr), columns)?
                        .pop()
                        .ok_or_else(|| {
                            SchemaError::ParseError(
                                "empty ORDER BY expression".to_string(),
                            )
                        })?;
                    bound_scalar_output_type(&bound, columns, funcs)?;
                    if !bound_arg_grouped(&bound, &group_keys) {
                        return Err(SchemaError::ParseError(
                            "ORDER BY expression arguments must appear in GROUP BY".to_string(),
                        ));
                    }
                    GroupOrderTarget::Expr(bound)
                }
            };
            let collation = match &target {
                GroupOrderTarget::Item(idx) => item_collations[*idx],
                GroupOrderTarget::Source(idx) => columns[*idx].collation,
                GroupOrderTarget::Expr(expr) => expression_collation(expr),
                GroupOrderTarget::Scalar(..) => TextCollation::Binary,
            };
            order_spec.push((target, *asc, collation));
        }

        let mut having_bounds: Vec<Option<BoundScalarArg>> = vec![None; having.len()];
        for (pred_idx, pred) in having.iter().enumerate() {
            if let HavingPred::ExprBool { expr } = pred {
                let expanded = expand_having_aliases(expr, columns, &items)?;
                let bound = bind_scalar_args(std::slice::from_ref(&expanded), columns)?
                    .pop()
                    .ok_or_else(|| {
                        SchemaError::ParseError("empty HAVING expression".to_string())
                    })?;
                validate_scalar_arg_node(&bound, columns, funcs)?;
                ensure_bool_type(
                    "HAVING expression",
                    scalar_arg_type(&bound, columns, funcs),
                )?;
                if !bound_arg_grouped(&bound, &group_keys) {
                    return Err(SchemaError::ParseError(
                        "HAVING expression columns must appear in GROUP BY or be aggregated"
                            .to_string(),
                    ));
                }
                having_bounds[pred_idx] = Some(bound);
            }
        }

        let mut agg_specs: Vec<AggSpec> = Vec::new();
        for item in &items {
            if let SelectItem::Aggregate { func, .. } = item {
                push_agg_spec(&mut agg_specs, resolve_agg_spec(func, columns)?);
            }
        }
        for bound in item_scalar_bounds.iter().flatten() {
            collect_bound_aggregates(bound, &mut agg_specs);
        }
        for (target, _, _) in &order_spec {
            match target {
                GroupOrderTarget::Scalar(func, args) => {
                    let wrapped = BoundScalarArg::Scalar {
                        func: func.clone(),
                        args: args.clone(),
                    };
                    collect_bound_aggregates(&wrapped, &mut agg_specs);
                }
                GroupOrderTarget::Expr(bound) => {
                    collect_bound_aggregates(bound, &mut agg_specs);
                }
                GroupOrderTarget::Item(_) | GroupOrderTarget::Source(_) => {}
            }
        }
        for pred in having {
            match pred {
                HavingPred::AggCmp { func, .. } | HavingPred::AggIsNull { func, .. } => {
                    push_agg_spec(&mut agg_specs, resolve_agg_spec(func, columns)?);
                }
                _ => {}
            }
        }
        for bound in having_bounds.iter().flatten() {
            collect_bound_aggregates(bound, &mut agg_specs);
        }

        let groups = if let Some(limit) = self
            .sort_memory_limit_bytes
            .filter(|_| !group_keys.is_empty())
        {
            self.spill_group_ops
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.compute_groups_with_budget(input, &group_keys, funcs, &agg_specs, limit)?
        } else {
            let mut builder = GroupTable::new(&group_keys, columns, &agg_specs);
            match input {
                GroupedRowInput::Rows(matched) => {
                    for row in matched {
                        builder.update(row, &group_keys, funcs, &agg_specs)?;
                    }
                }
                GroupedRowInput::ProjectedScan { schema, selected } => {
                    self.scan_table_by_schema_projected_visit(schema, selected, |row| {
                        builder.update(row, &group_keys, funcs, &agg_specs)
                    })?;
                }
            }
            builder.finish()
        };

        let mut keyed_rows: Vec<(Vec<Value>, Vec<Value>)> =
            Vec::with_capacity(groups.len());
        for group in groups {
            let rep = group.rep.as_slice();
            let agg_results = group.finish();
            if !self.having_matches(
                having,
                &having_bounds,
                columns,
                &items,
                &item_scalar_bounds,
                &item_collations,
                rep,
                &group_keys,
                &agg_specs,
                &agg_results,
                funcs,
                &subq_ctx,
            )? {
                continue;
            }
            let mut out_row = Vec::with_capacity(items.len());
            for (item_idx, item) in items.iter().enumerate() {
                match item {
                    SelectItem::Column { name, .. } => {
                        let idx = resolve_joined_column(columns, name)?;
                        out_row.push(rep[idx].clone());
                    }
                    SelectItem::Aggregate { func, .. } => {
                        out_row.push(self.aggregate_result_precomputed(
                            func,
                            columns,
                            &agg_specs,
                            &agg_results,
                        )?);
                    }
                    SelectItem::Scalar { .. } | SelectItem::Expr { .. } => {
                        let bound = item_scalar_bounds[item_idx].as_ref().unwrap();
                        out_row.push(eval_scalar_expr_grouped_with_subquery(
                            bound,
                            rep,
                            funcs,
                            0,
                            &agg_specs,
                            &agg_results,
                            &subq_ctx,
                        )?);
                    }
                    SelectItem::Window { .. } => unreachable!(),
                }
            }
            let mut order_values = Vec::with_capacity(order_spec.len());
            for (target, _, _) in &order_spec {
                let value = match target {
                    GroupOrderTarget::Item(idx) => out_row[*idx].clone(),
                    GroupOrderTarget::Source(idx) => rep[*idx].clone(),
                    GroupOrderTarget::Scalar(func, args) => eval_scalar_with_context(
                        func,
                        args,
                        rep,
                        funcs,
                        0,
                        Some((&agg_specs, &agg_results)),
                        Some(&subq_ctx),
                    )?,
                    GroupOrderTarget::Expr(expr) => eval_scalar_expr_grouped_with_subquery(
                        expr,
                        rep,
                        funcs,
                        0,
                        &agg_specs,
                        &agg_results,
                        &subq_ctx,
                    )?,
                };
                order_values.push(value);
            }
            keyed_rows.push((out_row, order_values));
        }

        if distinct {
            let mut seen = BTreeSet::new();
            keyed_rows.retain(|(row, _)| {
                seen.insert(collated_row_key(row, &item_collations))
            });
        }
        let out_rows: Vec<Vec<Value>> = if !order_spec.is_empty() {
            let cmp_spec: Vec<(bool, TextCollation)> = order_spec
                .iter()
                .map(|(_, asc, collation)| (*asc, *collation))
                .collect();
            sort_keyed_rows_with_budget(
                keyed_rows,
                &cmp_spec,
                self.sort_memory_limit_bytes,
            )?
        } else {
            keyed_rows.into_iter().map(|(row, _)| row).collect()
        };
        let out_rows = apply_offset_limit(out_rows, offset, limit);

        Ok(QueryResult::Rows {
            columns: out_columns,
            rows: out_rows,
            plan,
        })
    }

    fn select_optimization_report(
        &self,
        stmt: &Stmt,
        filters: &[RowFilter],
    ) -> Result<Option<OptimizationReport>, SchemaError> {
        let Stmt::Select {
            projection,
            table,
            alias,
            as_of,
            valid_time,
            joins,
            predicates,
            group_by,
            having,
            order_by,
            ..
        } = stmt
        else {
            return Ok(None);
        };
        let ctes = BTreeMap::new();
        let (base_schema, base_rows) =
            self.load_source(table, *as_of, valid_time.as_ref(), &ctes, filters)?;
        let base_estimate =
            self.source_row_estimate(table, &base_schema, base_rows.len(), &ctes);
        let base_source = make_source_node(
            0,
            table.clone(),
            alias.clone(),
            base_schema
                .columns
                .iter()
                .map(|col| (col.name.clone(), col.col_type, col.collation))
                .collect(),
            Some(base_estimate),
        );
        let mut join_nodes = Vec::with_capacity(joins.len());
        for (idx, join) in joins.iter().enumerate() {
            let (right_schema, right_rows) = self.load_source(
                &join.table,
                join.as_of,
                join.valid_time.as_ref(),
                &ctes,
                filters,
            )?;
            let estimate = self.source_row_estimate(
                &join.table,
                &right_schema,
                right_rows.len(),
                &ctes,
            );
            let source = make_source_node(
                idx + 1,
                join.table.clone(),
                join.alias.clone(),
                right_schema
                    .columns
                    .iter()
                    .map(|col| (col.name.clone(), col.col_type, col.collation))
                    .collect(),
                Some(estimate),
            );
            join_nodes.push(JoinNode {
                source,
                join_type: join.join_type,
                on: join.on.clone(),
            });
        }
        let shape = PlanShape {
            projection: projection.clone(),
            group_by: group_by.clone(),
            having: having.clone(),
            order_by: order_by.clone(),
        };
        let (_, report) = optimize_select_plan(
            base_source,
            join_nodes,
            predicates.clone(),
            shape,
            self.optimizer_config.clone(),
        );
        Ok(Some(report))
    }

    fn explain_operation_and_table(
        stmt: &Stmt,
    ) -> (&'static str, Option<String>, Option<String>) {
        match stmt {
            Stmt::Insert { table, .. } => ("insert", Some(table.clone()), None),
            Stmt::Select { table, alias, .. } => {
                ("select", Some(table.clone()), alias.clone())
            }
            Stmt::Update { table, .. } => ("update", Some(table.clone()), None),
            Stmt::Delete { table, .. } => ("delete", Some(table.clone()), None),
            Stmt::Erase { table, .. } => ("erase", Some(table.clone()), None),
            Stmt::TruncateTable { table } => ("truncate", Some(table.clone()), None),
            _ => ("query", None, None),
        }
    }

    fn scan_plan_name(plan: &ScanPlan) -> String {
        match plan {
            ScanPlan::PrimaryKeyLookup => "PrimaryKeyLookup".to_string(),
            ScanPlan::PrimaryKeyRangeScan => "PrimaryKeyRangeScan".to_string(),
            ScanPlan::IndexScan(name) => format!("IndexScan({name})"),
            ScanPlan::IndexRangeScan(name) => format!("IndexRangeScan({name})"),
            ScanPlan::FullTableScan => "FullTableScan".to_string(),
            ScanPlan::JoinScan => "JoinScan".to_string(),
            ScanPlan::ZoneMapSkip => "ZoneMapSkip".to_string(),
            ScanPlan::EmptyResult => "EmptyResult".to_string(),
            ScanPlan::IndexJoinScan => "IndexJoinScan".to_string(),
            ScanPlan::NestedLoopJoinScan => "NestedLoopJoinScan".to_string(),
            ScanPlan::Literal => "Literal".to_string(),
            ScanPlan::Insert => "Insert".to_string(),
            ScanPlan::InsertSelect => "InsertSelect".to_string(),
            ScanPlan::Update => "Update".to_string(),
            ScanPlan::Delete => "Delete".to_string(),
        }
    }

    fn explain_json_estimates(
        &self,
        stmt: &Stmt,
        filters: &[RowFilter],
    ) -> Result<Vec<crate::eqp::EqpSourceEstimate>, SchemaError> {
        if let Stmt::Select {
            table,
            alias,
            as_of,
            valid_time,
            joins,
            ..
        } = stmt
        {
            let ctes = BTreeMap::new();
            let (base_schema, base_rows) =
                self.load_source(table, *as_of, valid_time.as_ref(), &ctes, filters)?;
            let base_estimate =
                self.source_row_estimate(table, &base_schema, base_rows.len(), &ctes);
            let mut out = vec![crate::eqp::EqpSourceEstimate {
                role: "base_scan".to_string(),
                table: table.clone(),
                alias: alias.clone(),
                estimated_rows: Some(base_estimate),
            }];
            for join in joins {
                let (right_schema, right_rows) = self.load_source(
                    &join.table,
                    join.as_of,
                    join.valid_time.as_ref(),
                    &ctes,
                    filters,
                )?;
                let estimate = self.source_row_estimate(
                    &join.table,
                    &right_schema,
                    right_rows.len(),
                    &ctes,
                );
                out.push(crate::eqp::EqpSourceEstimate {
                    role: if join.join_type == JoinType::Left {
                        "left_join".to_string()
                    } else {
                        "inner_join".to_string()
                    },
                    table: join.table.clone(),
                    alias: join.alias.clone(),
                    estimated_rows: Some(estimate),
                });
            }
            return Ok(out);
        }
        let table = match stmt {
            Stmt::Insert { table, .. }
            | Stmt::Update { table, .. }
            | Stmt::Delete { table, .. }
            | Stmt::Erase { table, .. }
            | Stmt::TruncateTable { table } => Some(table),
            _ => None,
        };
        if let Some(table) = table {
            let schema = self.get_table(table)?;
            let estimate = self.table_row_count_by_schema(&schema)?;
            return Ok(vec![crate::eqp::EqpSourceEstimate {
                role: "target".to_string(),
                table: table.clone(),
                alias: None,
                estimated_rows: Some(estimate),
            }]);
        }
        Ok(Vec::new())
    }

    fn explain_json_for_stmt(
        &mut self,
        stmt: &Stmt,
        filters: &[RowFilter],
    ) -> Result<String, SchemaError> {
        let (operation, table, alias) = Self::explain_operation_and_table(stmt);
        let (plan, report) = if let Some(plan) = self.explain_dml_plan(stmt, filters)? {
            (plan, None)
        } else {
            if !matches!(
                stmt,
                Stmt::Select { .. }
                    | Stmt::With { .. }
                    | Stmt::SetOp { .. }
                    | Stmt::SelectLiteral { .. }
            ) {
                return Err(SchemaError::ParseError(
                    "EXPLAIN JSON only supports query statements".to_string(),
                ));
            }
            let report = self.select_optimization_report(stmt, filters)?;
            let cloned = stmt.clone();
            match self.exec_stmt(cloned, filters)? {
                QueryResult::Rows { plan, .. } => (plan, report),
                QueryResult::Command { .. } => {
                    return Err(SchemaError::ParseError(
                        "EXPLAIN JSON only supports query statements".to_string(),
                    ))
                }
            }
        };
        let estimates = self.explain_json_estimates(stmt, filters)?;
        let primary_estimate = estimates.first().and_then(|source| source.estimated_rows);
        Ok(crate::eqp::eqp_json_with_plan(
            operation,
            &Self::scan_plan_name(&plan),
            table.as_deref(),
            alias.as_deref(),
            primary_estimate,
            report.as_ref(),
            &estimates,
        ))
    }

    fn explain_dml_plan(
        &self,
        stmt: &Stmt,
        filters: &[RowFilter],
    ) -> Result<Option<ScanPlan>, SchemaError> {
        match stmt {
            Stmt::Insert {
                table,
                columns,
                source,
                ..
            } => {
                let schema = self.get_table(table)?;
                if let Some(col_names) = columns {
                    for cname in col_names {
                        schema
                            .column_index(cname)
                            .ok_or_else(|| SchemaError::ColumnNotFound(cname.clone()))?;
                    }
                }
                let plan = match source {
                    InsertSource::Values(_) => ScanPlan::Insert,
                    InsertSource::Select(_) => ScanPlan::InsertSelect,
                };
                Ok(Some(plan))
            }
            Stmt::Update {
                table,
                assignments,
                predicates,
                portion: _,
            } => {
                let schema = self.get_table(table)?;
                let funcs = self.all_functions_map()?;
                let mut effective = predicates.clone();
                effective.extend(table_filter_predicates(table, filters));
                bind_predicates(&schema, &effective, &funcs)?;
                let columns = join_columns_from_schema(&schema, table);
                for (col, expr) in assignments {
                    let idx = schema
                        .column_index(col)
                        .ok_or_else(|| SchemaError::ColumnNotFound(col.clone()))?;
                    if schema.columns[idx].generated.is_some() {
                        return Err(SchemaError::ParseError(format!(
                            "cannot update generated column \"{col}\""
                        )));
                    }
                    if scalar_arg_contains_aggregate(expr) {
                        return Err(SchemaError::ParseError(
                            "aggregate functions are not allowed in UPDATE SET".to_string(),
                        ));
                    }
                    let bound = bind_scalar_args(std::slice::from_ref(expr), &columns)?
                        .pop()
                        .ok_or_else(|| {
                            SchemaError::ParseError("empty UPDATE assignment".to_string())
                        })?;
                    validate_scalar_arg_node(&bound, &columns, &funcs)?;
                    bound_scalar_output_type(&bound, &columns, &funcs)?;
                }
                Ok(Some(ScanPlan::Update))
            }
            Stmt::Delete {
                table,
                predicates,
                portion: _,
            } => {
                let schema = self.get_table(table)?;
                let funcs = self.all_functions_map()?;
                let mut effective = predicates.clone();
                effective.extend(table_filter_predicates(table, filters));
                bind_predicates(&schema, &effective, &funcs)?;
                Ok(Some(ScanPlan::Delete))
            }
            _ => Ok(None),
        }
    }

    fn exec_stmt(&mut self, stmt: Stmt, filters: &[RowFilter]) -> Result<QueryResult, SchemaError> {
        match stmt {
            Stmt::CreateTable {
                name,
                columns,
                checks,
                unique_constraints,
                foreign_keys,
                valid_time,
                system_time,
                partition_by,
                partition_of,
                if_not_exists,
            } => {
                if let Some((parent, bound)) = partition_of {
                    self.create_partition(&name, &parent, bound, if_not_exists)?;
                } else {
                    self.create_table_with_temporal_and_constraints(
                        &name,
                        columns,
                        checks,
                        unique_constraints,
                        foreign_keys,
                        valid_time,
                        system_time,
                        if_not_exists,
                    )?;
                    if let Some((strategy, columns)) = partition_by {
                        self.mark_partitioned_table(&name, strategy, &columns)?;
                    }
                }
                Ok(QueryResult::Command {
                    tag: "CREATE TABLE".to_string(),
                })
            }
            Stmt::CreateProcedure {
                name,
                body,
                replace,
                if_not_exists,
            } => {
                self.create_procedure(&name, &body, replace, if_not_exists)?;
                Ok(QueryResult::Command {
                    tag: "CREATE PROCEDURE".to_string(),
                })
            }
            Stmt::DropProcedure { name, if_exists } => {
                self.drop_procedure(&name, if_exists)?;
                Ok(QueryResult::Command {
                    tag: "DROP PROCEDURE".to_string(),
                })
            }
            Stmt::Call { name } => {
                let Some(body) = self.get_procedure(&name)? else {
                    return Err(SchemaError::ParseError(format!(
                        "procedure \"{name}\" does not exist"
                    )));
                };
                if self.trigger_depth >= crate::catalog::MAX_TRIGGER_DEPTH {
                    return Err(SchemaError::ParseError(
                        "procedure recursion limit exceeded".to_string(),
                    ));
                }
                self.trigger_depth += 1;
                let result = self.execute_sql_with_row_filters(&body, filters);
                self.trigger_depth -= 1;
                result?;
                Ok(QueryResult::Command {
                    tag: "CALL".to_string(),
                })
            }
            Stmt::CreateIndex {
                name,
                table,
                column,
                jsonb_path,
                expr_func,
                collation,
                zone_map,
                extension_method,
                unique,
                if_not_exists,
            } => {
                if let Some(method) = extension_method {
                    if unique {
                        return Err(SchemaError::ParseError(
                            "custom index methods must be non-unique".to_string(),
                        ));
                    }
                    #[cfg(not(feature = "extensions"))]
                    {
                        let _ = (&name, &table, &column, &method, &jsonb_path, &expr_func, &collation, if_not_exists);
                        return Err(SchemaError::Unsupported(
                            "extensions feature is disabled".to_string(),
                        ));
                    }
                    #[cfg(feature = "extensions")]
                    {
                        if jsonb_path.is_some() || expr_func.is_some() || collation.is_some() {
                            return Err(SchemaError::ParseError(
                                "custom index methods only support plain column indexes".to_string(),
                            ));
                        }
                        let schema = self.get_table(&table)?;
                        let col_idx = schema
                            .column_index(&column)
                            .ok_or_else(|| SchemaError::ColumnNotFound(column.clone()))?;
                        let rows = self.scan_table_by_schema(&schema)?;
                        self.extensions
                            .create_index(&name, &table, col_idx, &method)?;
                        let def = self
                            .extensions
                            .index_defs()
                            .into_iter()
                            .find(|def| def.name == name)
                            .ok_or_else(|| {
                                SchemaError::CorruptCatalog(
                                    "custom index definition disappeared".to_string(),
                                )
                            })?;
                        self.extensions.rebuild_index(&def, &rows)?;
                        self.extensions.mark_indexes_clean();
                    }
                } else if zone_map {
                    if unique {
                        return Err(SchemaError::ParseError(
                            "zone-map indexes must be non-unique".to_string(),
                        ));
                    }
                    self.create_zone_map_index(&table, &name, &column, if_not_exists)?;
                } else if let Some(func) = expr_func {
                    self.create_expression_index(
                        &table,
                        &name,
                        &column,
                        &func,
                        unique,
                        if_not_exists,
                    )?;
                } else if let Some(path) = jsonb_path {
                    self.create_jsonb_path_index(
                        &table,
                        &name,
                        &column,
                        &path,
                        unique,
                        if_not_exists,
                    )?;
                } else if collation.is_some() {
                    self.create_index_with_collation(
                        &table,
                        &name,
                        &column,
                        collation,
                        unique,
                        if_not_exists,
                    )?;
                } else {
                    self.create_index(&table, &name, &column, unique, if_not_exists)?;
                }
                Ok(QueryResult::Command {
                    tag: "CREATE INDEX".to_string(),
                })
            }
            Stmt::Insert {
                table,
                columns,
                source,
                on_conflict,
            } => {
                let schema = self.get_table(&table)?;
                let rows = match source {
                    InsertSource::Values(rows) => rows,
                    InsertSource::Select(stmt) => {
                        let ctes = BTreeMap::new();
                        let (_, rows) = self.eval_subquery(&stmt, &ctes, None, filters)?;
                        rows
                    }
                };
                let mapped_rows = if let Some(col_names) = columns {
                    let mut col_indices = Vec::with_capacity(col_names.len());
                    for cname in &col_names {
                        let idx = schema
                            .column_index(cname)
                            .ok_or_else(|| SchemaError::ColumnNotFound(cname.clone()))?;
                        if schema.columns[idx].generated.is_some() {
                            return Err(SchemaError::ParseError(format!(
                                "cannot insert a value into generated column \"{cname}\""
                            )));
                        }
                        if col_indices.contains(&idx) {
                            return Err(SchemaError::DuplicateColumn(cname.clone()));
                        }
                        col_indices.push(idx);
                    }
                    let mut out_rows = Vec::with_capacity(rows.len());
                    for row in rows {
                        if row.len() != col_indices.len() {
                            return Err(SchemaError::ParseError(format!(
                                "INSERT column count ({}) does not match VALUES count ({})",
                                col_indices.len(),
                                row.len()
                            )));
                        }
                        let mut full: Vec<Value> = schema
                            .columns
                            .iter()
                            .map(|col| {
                                if col.generated.is_some() {
                                    Value::Null
                                } else {
                                    col.default.clone().unwrap_or(Value::Null)
                                }
                            })
                            .collect();
                        for (val, &target_idx) in row.into_iter().zip(&col_indices) {
                            full[target_idx] = val;
                        }
                        out_rows.push(full);
                    }
                    out_rows
                } else if schema.columns.iter().any(|col| col.generated.is_some()) {
                    let input_indices: Vec<usize> = schema
                        .columns
                        .iter()
                        .enumerate()
                        .filter(|(_, col)| col.generated.is_none())
                        .map(|(i, _)| i)
                        .collect();
                    let generated_names: Vec<&str> = schema
                        .columns
                        .iter()
                        .filter(|col| col.generated.is_some())
                        .map(|col| col.name.as_str())
                        .collect();
                    let mut out_rows = Vec::with_capacity(rows.len());
                    for row in rows {
                        if row.len() == schema.columns.len() {
                            return Err(SchemaError::ParseError(format!(
                                "cannot insert a value into generated column \"{}\"",
                                generated_names.first().copied().unwrap_or("")
                            )));
                        }
                        if row.len() != input_indices.len() {
                            return Err(SchemaError::ParseError(format!(
                                "INSERT column count ({}) does not match VALUES count ({})",
                                input_indices.len(),
                                row.len()
                            )));
                        }
                        let mut full: Vec<Value> = schema
                            .columns
                            .iter()
                            .map(|col| {
                                if col.generated.is_some() {
                                    Value::Null
                                } else {
                                    col.default.clone().unwrap_or(Value::Null)
                                }
                            })
                            .collect();
                        for (val, &target_idx) in row.into_iter().zip(&input_indices) {
                            full[target_idx] = val;
                        }
                        out_rows.push(full);
                    }
                    out_rows
                } else {
                    rows
                };
                if !filters.is_empty() {
                    for row in &mapped_rows {
                        if !row_satisfies_filters(&table, &schema, row, filters)? {
                            return Err(SchemaError::PermissionDenied(format!(
                                "new row violates row-level security policy for table \"{table}\""
                            )));
                        }
                    }
                }
                if let Some((strategy, part_cols)) = self.partition_parent(&table)? {
                    let mut key_idxs = Vec::with_capacity(part_cols.len());
                    for col in &part_cols {
                        key_idxs.push(
                            schema
                                .column_index(col)
                                .ok_or_else(|| SchemaError::ColumnNotFound(col.clone()))?,
                        );
                    }
                    let children = self.partition_children(&table)?;
                    if children.is_empty() {
                        return Err(SchemaError::ParseError(format!(
                            "partitioned table \"{table}\" has no partitions"
                        )));
                    }
                    let mut by_child: BTreeMap<String, Vec<Vec<Value>>> = BTreeMap::new();
                    for row in mapped_rows {
                        let key: Vec<Value> = key_idxs.iter().map(|&i| row[i].clone()).collect();
                        let Some(child) = partition_child_for(strategy, &key, &children) else {
                            return Err(SchemaError::ParseError(format!(
                                "no partition of \"{table}\" matches key {key:?}"
                            )));
                        };
                        by_child.entry(child).or_default().push(row);
                    }
                    let mut affected = 0usize;
                    for (child, rows) in by_child {
                        let count = rows.len();
                        self.insert_rows(&child, rows)?;
                        affected += count;
                    }
                    return Ok(QueryResult::Command {
                        tag: format!("INSERT 0 {affected}"),
                    });
                }
                if let Some(conflict) = on_conflict {
                    let funcs = self.all_functions_map()?;
                    let mut conflict_columns: Vec<JoinedColumn> =
                        Vec::with_capacity(schema.columns.len() * 2);
                    for col in &schema.columns {
                        conflict_columns.push(JoinedColumn {
                            name: col.name.clone(),
                            col_type: col.col_type,
                            qualifier: table.clone(),
                            collation: col.collation,
                        });
                    }
                    for col in &schema.columns {
                        conflict_columns.push(JoinedColumn {
                            name: col.name.clone(),
                            col_type: col.col_type,
                            qualifier: "excluded".to_string(),
                            collation: col.collation,
                        });
                    }
                    let mut affected = 0usize;
                    for row in mapped_rows {
                        match self.insert_rows_with_schema(&schema, vec![row.clone()]) {
                            Ok(()) => affected += 1,
                            Err(SchemaError::PrimaryKeyViolation { .. })
                            | Err(SchemaError::UniqueViolation { .. }) => match &conflict {
                                OnConflict::DoNothing => {}
                                OnConflict::DoUpdate {
                                    target,
                                    assignments,
                                } => {
                                    let target_col = target.as_deref().unwrap_or(
                                        &schema.columns[schema.pk_idx].name,
                                    );
                                    let target_idx = schema
                                        .column_index(target_col)
                                        .ok_or_else(|| {
                                            SchemaError::ColumnNotFound(target_col.to_string())
                                        })?;
                                    let existing = if target_idx == schema.pk_idx {
                                        self.get_by_pk(&table, &row[target_idx])?
                                    } else {
                                        let idx = schema
                                            .index_for_column(target_idx)
                                            .ok_or_else(|| {
                                                SchemaError::ParseError(format!(
                                                    "ON CONFLICT target \"{target_col}\" is not a primary key or unique index"
                                                ))
                                            })?;
                                        self.lookup_by_index(&table, idx.id, &row[target_idx])?
                                            .into_iter()
                                            .next()
                                    };
                                    let excluded_row = row.clone();
                                    let Some(mut new_row) = existing else {
                                        return Err(SchemaError::PrimaryKeyViolation {
                                            table: table.clone(),
                                        });
                                    };
                                    let old_pk = new_row[schema.pk_idx].clone();
                                    let target_row_snapshot = new_row.clone();
                                    for (col, expr) in assignments {
                                        let idx = schema
                                            .column_index(col)
                                            .ok_or_else(|| {
                                                SchemaError::ColumnNotFound(col.clone())
                                            })?;
                                        if schema.columns[idx].generated.is_some() {
                                            return Err(SchemaError::ParseError(format!(
                                                "cannot update generated column \"{col}\""
                                            )));
                                        }
                                        if scalar_arg_contains_aggregate(expr) {
                                            return Err(SchemaError::ParseError(
                                                "aggregate functions are not allowed in ON CONFLICT DO UPDATE SET"
                                                    .to_string(),
                                            ));
                                        }
                                        let mut bind_column =
                                            |name: &str| -> Result<BoundScalarArg, SchemaError> {
                                                if let Some(i) = schema.column_index(name) {
                                                    return Ok(BoundScalarArg::Column {
                                                        idx: i,
                                                        collation: schema.columns[i].collation,
                                                    });
                                                }
                                                if let Some((qualifier, column)) =
                                                    name.split_once('.')
                                                {
                                                    if qualifier == "excluded" {
                                                        if let Some(i) =
                                                            schema.column_index(column)
                                                        {
                                                            return Ok(BoundScalarArg::Column {
                                                                idx: schema.columns.len() + i,
                                                                collation: schema.columns[i]
                                                                    .collation,
                                                            });
                                                        }
                                                    } else if qualifier == table
                                                        || qualifier == schema.name
                                                    {
                                                        if let Some(i) =
                                                            schema.column_index(column)
                                                        {
                                                            return Ok(BoundScalarArg::Column {
                                                                idx: i,
                                                                collation: schema.columns[i]
                                                                    .collation,
                                                            });
                                                        }
                                                    }
                                                }
                                                Err(SchemaError::ColumnNotFound(name.to_string()))
                                            };
                                        let mut bind_param = |n: usize| {
                                            Err(SchemaError::ParseError(format!(
                                                "parameter placeholder ${n} is only allowed in function bodies"
                                            )))
                                        };
                                        let bound = bind_scalar_arg_with(
                                            expr,
                                            &mut bind_column,
                                            &mut bind_param,
                                        )?;
                                        validate_scalar_arg_node(
                                            &bound,
                                            &conflict_columns,
                                            &funcs,
                                        )?;
                                        bound_scalar_output_type(
                                            &bound,
                                            &conflict_columns,
                                            &funcs,
                                        )?;
                                        let mut eval_row = target_row_snapshot.clone();
                                        eval_row.extend(excluded_row.iter().cloned());
                                        let value =
                                            eval_scalar_expr(&bound, &eval_row, &funcs, 0)?;
                                        new_row[idx] = value.coerce_for_column(
                                            schema.columns[idx].col_type,
                                        )?;
                                    }
                                    if !row_satisfies_filters(&table, &schema, &new_row, filters)? {
                                        return Err(SchemaError::PermissionDenied(format!(
                                            "updated row violates row-level security policy for table \"{table}\""
                                        )));
                                    }
                                    let old_row = self
                                        .get_by_pk(&table, &old_pk)?
                                        .ok_or_else(|| SchemaError::PrimaryKeyViolation {
                                            table: table.clone(),
                                        })?;
                                    self.update_rows_by_pk(
                                        &table,
                                        vec![(old_row, new_row)],
                                    )?;
                                    affected += 1;
                                }
                            },
                            Err(err) => return Err(err),
                        }
                    }
                    return Ok(QueryResult::Command {
                        tag: format!("INSERT 0 {affected}"),
                    });
                }
                let count = mapped_rows.len();
                self.insert_rows_with_schema(&schema, mapped_rows)?;
                Ok(QueryResult::Command {
                    tag: format!("INSERT 0 {count}"),
                })
            }
            Stmt::Select {
                projection,
                table,
                alias,
                as_of,
                valid_time,
                joins,
                predicates,
                group_by,
                having,
                distinct,
                order_by,
                limit,
                offset,
            } => {
                if let Some((strategy, part_cols)) = self.partition_parent(&table)? {
                    let has_aggregate = projection_has_aggregate(&projection);
                    if !joins.is_empty()
                        || !group_by.is_empty()
                        || !having.is_empty()
                        || distinct
                        || as_of.is_some()
                        || valid_time.is_some()
                        || (!order_by.is_empty()
                            && (has_aggregate
                                || order_by.iter().any(|(key, _)| key_expr_has_aggregate(key))))
                    {
                        return Err(SchemaError::ParseError(
                            "partitioned parent queries support simple scans/global aggregates without joins, GROUP BY, HAVING, DISTINCT, or temporal clauses".to_string(),
                        ));
                    }
                    let children = self.partition_children(&table)?;
                    if children.is_empty() {
                        return Err(SchemaError::ParseError(format!(
                            "partitioned table \"{table}\" has no partitions"
                        )));
                    }
                    if has_aggregate {
                        let schema = self.get_table(&table)?;
                        let chosen: Vec<String> = children
                            .iter()
                            .filter(|(_, bound)| {
                                partition_child_may_match(strategy, &part_cols, bound, &predicates)
                            })
                            .map(|(child, _)| child.clone())
                            .collect();
                        return self.exec_partition_aggregate(
                            &schema,
                            &chosen,
                            &predicates,
                            &projection,
                            limit,
                            offset,
                            filters,
                        );
                    }
                    let mut chosen: Vec<String> = children
                        .iter()
                        .filter(|(_, bound)| {
                            partition_child_may_match(strategy, &part_cols, bound, &predicates)
                        })
                        .map(|(child, _)| child.clone())
                        .collect();
                    if chosen.is_empty() {
                        chosen.push(children[0].0.clone());
                        let mut dead: Vec<Predicate> = predicates.clone();
                        dead.push(Predicate::Const(Some(false)));
                        let _ = dead;
                        let stmt = Stmt::Select {
                            projection: projection.clone(),
                            table: chosen.pop().unwrap(),
                            alias: alias.clone(),
                            as_of: None,
                            valid_time: None,
                            joins: Vec::new(),
                            predicates: vec![Predicate::Const(Some(false))],
                            group_by: Vec::new(),
                            having: Vec::new(),
                            distinct: false,
                            order_by: Vec::new(),
                            limit: None,
                            offset: None,
                        };
                        return self.exec_stmt(stmt, filters);
                    }
                    let mut child_stmts: Vec<Stmt> = chosen
                        .into_iter()
                        .map(|child| Stmt::Select {
                            projection: projection.clone(),
                            table: child,
                            alias: alias.clone(),
                            as_of: None,
                            valid_time: None,
                            joins: Vec::new(),
                            predicates: predicates.clone(),
                            group_by: Vec::new(),
                            having: Vec::new(),
                            distinct: false,
                            order_by: Vec::new(),
                            limit: None,
                            offset: None,
                        })
                        .collect();
                    let stmt = if child_stmts.len() == 1 {
                        let mut only = child_stmts.pop().unwrap();
                        if let Stmt::Select {
                            order_by: ob,
                            limit: lim,
                            offset: off,
                            ..
                        } = &mut only
                        {
                            *ob = order_by.clone();
                            *lim = limit;
                            *off = offset;
                        }
                        only
                    } else {
                        let last = child_stmts.pop().unwrap();
                        let mut left = child_stmts.remove(0);
                        for right in child_stmts {
                            left = Stmt::SetOp {
                                op: SetOpKind::Union,
                                all: true,
                                left: Box::new(left),
                                right: Box::new(right),
                                order_by: Vec::new(),
                                limit: None,
                                offset: None,
                            };
                        }
                        Stmt::SetOp {
                            op: SetOpKind::Union,
                            all: true,
                            left: Box::new(left),
                            right: Box::new(last),
                            order_by: order_by.clone(),
                            limit,
                            offset,
                        }
                    };
                    let (columns, rows) =
                        self.eval_subquery(&stmt, &BTreeMap::new(), None, filters)?;
                    return Ok(QueryResult::Rows {
                        columns,
                        rows,
                        plan: ScanPlan::FullTableScan,
                    });
                }
                let has_subquery = predicates
                    .iter()
                    .any(|p| predicate_has_subquery(p) || matches!(p, Predicate::CmpColumn { .. }))
                    || projection_has_subquery(&projection)
                    || order_by.iter().any(|(key, _)| key_expr_has_subquery(key))
                    || having.iter().any(having_pred_has_subquery);
                let has_qualified_pred = predicates
                    .iter()
                    .any(predicate_has_qualified_column);
                let has_items = matches!(&projection, Projection::Items(_));
                let has_ordinal_order = order_by
                    .iter()
                    .any(|(key, _)| matches!(key, KeyExpr::Ordinal(_)));
                let resolved = match self.resolve_select_source(&table)? {
                    Some(resolved) => resolved,
                    None => return Err(SchemaError::TableNotFound(table)),
                };
                let table_schema = match resolved {
                    ResolvedSelectSource::Table(schema) => Some(schema),
                    _ => None,
                };
                let is_view = table_schema.is_none();
                let has_valid_time = table_schema
                    .as_ref()
                    .is_some_and(|schema| schema.valid_time.is_some());
                let has_aggregate = projection_has_aggregate(&projection)
                    || order_by.iter().any(|(key, _)| key_expr_has_aggregate(key))
                    || having.iter().any(having_pred_has_aggregate);
                let is_grouped_query =
                    !group_by.is_empty() || !having.is_empty() || has_aggregate;
                let has_table_filters = filters.iter().any(|f| f.table == table);
                if let Some(schema) = &table_schema {
                    if is_grouped_query
                        && !hidden_columns_enabled()
                        && as_of.is_none()
                        && valid_time.is_none()
                        && !has_valid_time
                        && joins.is_empty()
                        && !has_subquery
                        && !has_qualified_pred
                        && !has_table_filters
                        && has_items
                        && predicates_type_compatible_with_schema(schema, &predicates)
                    {
                        if predicates.is_empty() {
                            if let Some(result) = self.fast_count_all_result(
                                &projection,
                                schema,
                                group_by.as_slice(),
                                having.as_slice(),
                                order_by.as_slice(),
                                limit,
                                offset,
                            ) {
                                return result;
                            }
                        }
                        return self.exec_select_grouped_simple(
                            projection,
                            &table,
                            alias.as_deref(),
                            schema,
                            &predicates,
                            group_by.as_slice(),
                            having.as_slice(),
                            distinct,
                            order_by.as_slice(),
                            limit,
                            offset,
                            filters,
                        );
                    }
                }
                if let Some(schema) = &table_schema {
                    if joins.len() == 1
                        && !hidden_columns_enabled()
                        && as_of.is_none()
                        && valid_time.is_none()
                        && !has_valid_time
                        && !has_aggregate
                        && group_by.is_empty()
                        && having.is_empty()
                    {
                        if let Some((columns, matched, plan, funcs)) = self
                            .try_exec_simple_inner_join(
                                schema,
                                &table,
                                alias.as_deref(),
                                &projection,
                                &joins,
                                &predicates,
                                filters,
                            )?
                        {
                            let empty_ctes = BTreeMap::new();
                            return self.finish_select_projection(
                                projection,
                                &columns,
                                matched,
                                distinct,
                                order_by.as_slice(),
                                limit,
                                offset,
                                plan,
                                &funcs,
                                &empty_ctes,
                                filters,
                            );
                        }
                    }
                }
                if hidden_columns_enabled()
                    || as_of.is_some()
                    || valid_time.is_some()
                    || has_valid_time
                    || !joins.is_empty()
                    || alias.is_some()
                    || has_subquery
                    || has_items
                    || is_view
                    || has_ordinal_order
                    || !group_by.is_empty()
                    || !having.is_empty()
                {
                    let ctes = BTreeMap::new();
                    return self.exec_select_joined(
                        projection,
                        &table,
                        alias.as_deref(),
                        as_of,
                        valid_time.as_ref(),
                        &joins,
                        &predicates,
                        group_by.as_slice(),
                        having.as_slice(),
                        distinct,
                        order_by.as_slice(),
                        limit,
                        offset,
                        &ctes,
                        filters,
                        None,
                    );
                }
                let schema = table_schema.expect("non-view fast path resolved a table");
                let funcs = self.all_functions_map()?;
                let mut effective_predicates = predicates;
                effective_predicates.extend(table_filter_predicates(&table, filters));
                // Validate the original predicate tree first so simplification
                // never hides a bad column/type error.
                let _ = bind_predicates(&schema, &effective_predicates, &funcs)?;
                let selected = projected_columns_for_select(
                    &schema,
                    &projection,
                    &effective_predicates,
                    &[],
                    &[],
                    &order_by,
                );
                let (optimized_predicates, always_false) =
                    self.single_table_optimized_predicates(effective_predicates);
                let bound = bind_predicates(&schema, &optimized_predicates, &funcs)?;
                let (candidates, plan) = if always_false {
                    (Vec::new(), ScanPlan::EmptyResult)
                } else {
                    self.fetch_candidates(&schema, &bound, selected.as_deref())?
                };

                let mut matched: Vec<Vec<Value>> = if bound.is_empty() {
                    candidates
                } else {
                    let mut matched = Vec::new();
                    for (row_idx, row) in candidates.into_iter().enumerate() {
                        crate::yield_hooks::check_rows(
                            self.current_session,
                            self.sql_seed_seq,
                            "select_scan",
                            0,
                            row_idx,
                        )?;
                        if row_matches(&row, &bound, &funcs)? {
                            matched.push(row);
                        }
                    }
                    matched
                };

                if !order_by.is_empty() {
                    enum FastOrderTarget {
                        Column(usize),
                        Scalar(ScalarFunc, Vec<BoundScalarArg>),
                        Expr(BoundScalarArg),
                    }
                    let joined = join_columns_from_schema(&schema, &table);
                    let mut order_spec = Vec::with_capacity(order_by.len());
                    for (key, asc) in &order_by {
                        let target = match key {
                            KeyExpr::Ordinal(ordinal) => {
                                let col_idx = match &projection {
                                    Projection::All => {
                                        if *ordinal > schema.columns.len() {
                                            return Err(SchemaError::ParseError(format!(
                                                "ORDER BY position {ordinal} is out of range"
                                            )));
                                        }
                                        ordinal - 1
                                    }
                                    Projection::Columns(names) => {
                                        if *ordinal > names.len() {
                                            return Err(SchemaError::ParseError(format!(
                                                "ORDER BY position {ordinal} is out of range"
                                            )));
                                        }
                                        schema.column_index(&names[*ordinal - 1]).ok_or_else(
                                            || {
                                                SchemaError::ColumnNotFound(
                                                    names[*ordinal - 1].clone(),
                                                )
                                            },
                                        )?
                                    }
                                    Projection::Items(_) => unreachable!(),
                                };
                                FastOrderTarget::Column(col_idx)
                            }
                            KeyExpr::Column(order_col) => FastOrderTarget::Column(
                                schema.column_index(order_col).ok_or_else(|| {
                                    SchemaError::ColumnNotFound(order_col.clone())
                                })?,
                            ),
                            KeyExpr::Scalar { func, args } => {
                                let bound = bind_scalar_checked(func, args, &joined, &funcs)?;
                                FastOrderTarget::Scalar(func.clone(), bound)
                            }
                            KeyExpr::Expr(expr) => {
                                let bound = bind_scalar_args(
                                    std::slice::from_ref(expr),
                                    &joined,
                                )?
                                .pop()
                                .ok_or_else(|| {
                                    SchemaError::ParseError(
                                        "empty ORDER BY expression".to_string(),
                                    )
                                })?;
                                bound_scalar_output_type(&bound, &joined, &funcs)?;
                                FastOrderTarget::Expr(bound)
                            }
                        };
                        let collation = match &target {
                            FastOrderTarget::Column(idx) => schema.columns[*idx].collation,
                            FastOrderTarget::Expr(expr) => expression_collation(expr),
                            FastOrderTarget::Scalar(..) => TextCollation::Binary,
                        };
                        order_spec.push((target, *asc, collation));
                    }
                    let keyed = matched
                        .into_iter()
                        .map(|row| {
                            let mut keys = Vec::with_capacity(order_spec.len());
                            for (target, _, _) in &order_spec {
                                let value = match target {
                                    FastOrderTarget::Column(idx) => row[*idx].clone(),
                                    FastOrderTarget::Scalar(func, args) => {
                                        eval_scalar(func, args, &row, &funcs, 0)?
                                    }
                                    FastOrderTarget::Expr(expr) => {
                                        eval_scalar_expr(expr, &row, &funcs, 0)?
                                    }
                                };
                                keys.push(value);
                            }
                            Ok::<_, SchemaError>((row, keys))
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    let cmp_spec: Vec<(bool, TextCollation)> = order_spec
                        .iter()
                        .map(|(_, asc, collation)| (*asc, *collation))
                        .collect();
                    matched = self.sort_keyed_rows(keyed, &cmp_spec)?;
                }

                let (proj_indices, columns): (Vec<usize>, Vec<(String, ColumnType)>) =
                    match projection {
                        Projection::All => {
                            let visible: Vec<usize> = schema
                                .columns
                                .iter()
                                .enumerate()
                                .filter(|(_, c)| !is_hidden_column_name(&c.name))
                                .map(|(idx, _)| idx)
                                .collect();
                            let cols = visible
                                .iter()
                                .map(|&idx| {
                                    (
                                        schema.columns[idx].name.clone(),
                                        schema.columns[idx].col_type,
                                    )
                                })
                                .collect();
                            (visible, cols)
                        }
                        Projection::Columns(names) => {
                            let mut idxs = Vec::with_capacity(names.len());
                            let mut cols = Vec::with_capacity(names.len());
                            for name in names {
                                let idx = schema
                                    .column_index(&name)
                                    .ok_or(SchemaError::ColumnNotFound(name))?;
                                let c = &schema.columns[idx];
                                idxs.push(idx);
                                cols.push((c.name.clone(), c.col_type));
                            }
                            (idxs, cols)
                        }
                        Projection::Items(_) => {
                            unreachable!("window projections route through general SELECT path")
                        }
                    };

                let mut projected_rows: Vec<Vec<Value>> = matched
                    .into_iter()
                    .map(|row| proj_indices.iter().map(|&idx| row[idx].clone()).collect())
                    .collect();
                if distinct {
                    let collations: Vec<TextCollation> = proj_indices
                        .iter()
                        .map(|&idx| schema.columns[idx].collation)
                        .collect();
                    let (rows, spilled) = dedup_rows_collated_budget(
                        projected_rows,
                        &collations,
                        self.sort_memory_limit_bytes,
                    )?;
                    projected_rows = rows;
                    if spilled {
                        self.spill_distinct_ops
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                }
                let projected_rows = apply_offset_limit(projected_rows, offset, limit);

                Ok(QueryResult::Rows {
                    columns,
                    rows: projected_rows,
                    plan,
                })
            }
            Stmt::Update {
                table,
                assignments,
                predicates,
                portion,
            } => {
                if let Some((strategy, part_cols)) = self.partition_parent(&table)? {
                    let children = self.partition_children(&table)?;
                    if children.is_empty() {
                        return Err(SchemaError::ParseError(format!(
                            "partitioned table \"{table}\" has no partitions"
                        )));
                    }
                    let mut updated = 0usize;
                    for (child, bound) in &children {
                        if !partition_child_may_match(strategy, &part_cols, bound, &predicates) {
                            continue;
                        }
                        let result = self.exec_stmt(
                            Stmt::Update {
                                table: child.clone(),
                                assignments: assignments.clone(),
                                predicates: predicates.clone(),
                                portion: portion.clone(),
                            },
                            filters,
                        )?;
                        if let QueryResult::Command { tag } = &result {
                            if let Some(n) = tag.rsplit(' ').next().and_then(|s| s.parse::<usize>().ok()) {
                                updated += n;
                            }
                        }
                    }
                    return Ok(QueryResult::Command {
                        tag: format!("UPDATE {updated}"),
                    });
                }
                let schema = self.get_table(&table)?;
                let hidden = hidden_columns_enabled();
                let binding_schema = if hidden {
                    augment_temporal_query_schema(&schema)
                } else {
                    schema.clone()
                };
                let funcs = self.all_functions_map()?;
                let period_indices = if portion.is_some() {
                    Some(valid_time_indices(&schema)?)
                } else {
                    None
                };
                let mut effective_predicates = predicates;
                effective_predicates.extend(table_filter_predicates(&table, filters));
                let _ = bind_predicates(&binding_schema, &effective_predicates, &funcs)?;
                let optimized_predicates = if self.optimizer_config.predicate_simplification {
                    simplify_filter_predicates(&effective_predicates)
                } else {
                    effective_predicates
                };
                let optimized_false = optimized_predicates.iter().any(|predicate| {
                    matches!(predicate, Predicate::Const(Some(false)) | Predicate::Const(None))
                });
                let bound = bind_predicates(&binding_schema, &optimized_predicates, &funcs)?;
                let columns = join_columns_from_schema(&binding_schema, &table);
                let mut bound_assigns = Vec::with_capacity(assignments.len());
                for (col, expr) in assignments {
                    let idx = schema
                        .column_index(&col)
                        .ok_or_else(|| SchemaError::ColumnNotFound(col.clone()))?;
                    if schema.columns[idx].generated.is_some() {
                        return Err(SchemaError::ParseError(format!(
                            "cannot update generated column \"{col}\""
                        )));
                    }
                    if let Some((from_idx, to_idx)) = period_indices {
                        if idx == from_idx || idx == to_idx {
                            return Err(SchemaError::ParseError(format!(
                                "cannot update valid-time period column \"{col}\" in FOR PORTION OF VALID_TIME"
                            )));
                        }
                    }
                    if scalar_arg_contains_aggregate(&expr) {
                        return Err(SchemaError::ParseError(
                            "aggregate functions are not allowed in UPDATE SET".to_string(),
                        ));
                    }
                    let bound_expr = bind_scalar_args(std::slice::from_ref(&expr), &columns)?
                        .pop()
                        .ok_or_else(|| {
                            SchemaError::ParseError("empty UPDATE assignment".to_string())
                        })?;
                    validate_scalar_arg_node(&bound_expr, &columns, &funcs)?;
                    bound_scalar_output_type(&bound_expr, &columns, &funcs)?;
                    bound_assigns.push((idx, bound_expr));
                }

                let (candidates, _) = if optimized_false {
                    (Vec::new(), ScanPlan::EmptyResult)
                } else if hidden {
                    (
                        self.dml_rows_including_hidden(&table, &schema, &binding_schema)?,
                        ScanPlan::FullTableScan,
                    )
                } else {
                    self.fetch_candidates(&schema, &bound, None)?
                };
                let empty_ctes = BTreeMap::new();
                let subq_ctx = ScalarSubqueryCtx {
                    engine: &*self,
                    columns: &columns,
                    ctes: &empty_ctes,
                    filters,
                };
                if let Some(portion) = portion {
                    let (from_idx, to_idx) = period_indices.unwrap();
                    let (from, to) = coerce_valid_time_portion(&schema, from_idx, &portion)?;
                    let mut replacements = Vec::new();
                    let mut trigger_pairs = Vec::new();
                    for old_full in candidates {
                        if !row_matches(&old_full, &bound, &funcs)? {
                            continue;
                        }
                        let old_row = old_full[..schema.columns.len()].to_vec();
                        let mut new_row = old_row.clone();
                        for (idx, expr) in &bound_assigns {
                            let value = eval_scalar_expr_with_subquery(
                                expr,
                                &old_full,
                                &funcs,
                                0,
                                &subq_ctx,
                            )?;
                            new_row[*idx] = value.coerce_for_column(schema.columns[*idx].col_type)?;
                        }
                        compute_generated_columns(self, &schema, &mut new_row)?;
                        let Some(mut fragments) = split_valid_time_row(
                            &old_row,
                            from_idx,
                            to_idx,
                            &from,
                            &to,
                            Some(&new_row),
                        )? else {
                            continue;
                        };
                        for fragment in &mut fragments {
                            compute_generated_columns(self, &schema, fragment)?;
                            if !row_satisfies_filters(&table, &schema, fragment, filters)? {
                                return Err(SchemaError::PermissionDenied(format!(
                                    "updated row violates row-level security policy for table \"{table}\""
                                )));
                            }
                        }
                        let middle_idx = if fragments.len() == 1 {
                            0
                        } else if cmp_value(&old_row[from_idx], &from) == Ordering::Less {
                            1
                        } else {
                            0
                        };
                        trigger_pairs.push((old_row.clone(), fragments[middle_idx].clone()));
                        replacements.push((old_row, fragments));
                    }
                    let updated = self.replace_rows_by_pk(&table, replacements)?;
                    for (old_row, new_row) in trigger_pairs {
                        self.fire_triggers(&table, TriggerEvent::Update, Some(&old_row), Some(&new_row))?;
                    }
                    return Ok(QueryResult::Command {
                        tag: format!("UPDATE {updated}"),
                    });
                }
                let mut updates = Vec::new();
                for old_full in candidates {
                    if row_matches(&old_full, &bound, &funcs)? {
                        let old_row = old_full[..schema.columns.len()].to_vec();
                        let mut new_row = old_row.clone();
                        for (idx, expr) in &bound_assigns {
                            let value = eval_scalar_expr_with_subquery(
                                expr,
                                &old_full,
                                &funcs,
                                0,
                                &subq_ctx,
                            )?;
                            new_row[*idx] = value.coerce_for_column(schema.columns[*idx].col_type)?;
                        }
                        compute_generated_columns(self, &schema, &mut new_row)?;
                        if !row_satisfies_filters(&table, &schema, &new_row, filters)? {
                            return Err(SchemaError::PermissionDenied(format!(
                                "updated row violates row-level security policy for table \"{table}\""
                            )));
                        }
                        updates.push((old_row, new_row));
                    }
                }
                let updated = self.update_rows_by_pk(&table, updates)?;
                Ok(QueryResult::Command {
                    tag: format!("UPDATE {updated}"),
                })
            }
            Stmt::Delete {
                table,
                predicates,
                portion,
            } => {
                if let Some((strategy, part_cols)) = self.partition_parent(&table)? {
                    let children = self.partition_children(&table)?;
                    if children.is_empty() {
                        return Err(SchemaError::ParseError(format!(
                            "partitioned table \"{table}\" has no partitions"
                        )));
                    }
                    let mut deleted = 0usize;
                    for (child, bound) in &children {
                        if !partition_child_may_match(strategy, &part_cols, bound, &predicates) {
                            continue;
                        }
                        let result = self.exec_stmt(
                            Stmt::Delete {
                                table: child.clone(),
                                predicates: predicates.clone(),
                                portion: portion.clone(),
                            },
                            filters,
                        )?;
                        if let QueryResult::Command { tag } = &result {
                            if let Some(n) = tag.rsplit(' ').next().and_then(|s| s.parse::<usize>().ok()) {
                                deleted += n;
                            }
                        }
                    }
                    return Ok(QueryResult::Command {
                        tag: format!("DELETE {deleted}"),
                    });
                }
                let schema = self.get_table(&table)?;
                let hidden = hidden_columns_enabled();
                let binding_schema = if hidden {
                    augment_temporal_query_schema(&schema)
                } else {
                    schema.clone()
                };
                let funcs = self.all_functions_map()?;
                let mut effective_predicates = predicates;
                effective_predicates.extend(table_filter_predicates(&table, filters));
                let _ = bind_predicates(&binding_schema, &effective_predicates, &funcs)?;
                let optimized_predicates = if self.optimizer_config.predicate_simplification {
                    simplify_filter_predicates(&effective_predicates)
                } else {
                    effective_predicates
                };
                let optimized_false = optimized_predicates.iter().any(|predicate| {
                    matches!(predicate, Predicate::Const(Some(false)) | Predicate::Const(None))
                });
                let bound = bind_predicates(&binding_schema, &optimized_predicates, &funcs)?;
                let (candidates, _) = if optimized_false {
                    (Vec::new(), ScanPlan::EmptyResult)
                } else if hidden {
                    (
                        self.dml_rows_including_hidden(&table, &schema, &binding_schema)?,
                        ScanPlan::FullTableScan,
                    )
                } else {
                    self.fetch_candidates(&schema, &bound, None)?
                };
                let matched: Vec<Vec<Value>> = candidates
                    .into_iter()
                    .filter_map(|row| match row_matches(&row, &bound, &funcs) {
                        Ok(true) => Some(Ok(row[..schema.columns.len()].to_vec())),
                        Ok(false) => None,
                        Err(err) => Some(Err(err)),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                if let Some(portion) = portion {
                    let (from_idx, to_idx) = valid_time_indices(&schema)?;
                    let (from, to) = coerce_valid_time_portion(&schema, from_idx, &portion)?;
                    let mut replacements = Vec::new();
                    let mut trigger_rows = Vec::new();
                    for old_row in matched {
                        if let Some(fragments) = split_valid_time_row(
                            &old_row,
                            from_idx,
                            to_idx,
                            &from,
                            &to,
                            None,
                        )? {
                            trigger_rows.push(old_row.clone());
                            replacements.push((old_row, fragments));
                        }
                    }
                    let deleted = self.replace_rows_by_pk(&table, replacements)?;
                    for old_row in trigger_rows {
                        self.fire_triggers(&table, TriggerEvent::Delete, Some(&old_row), None)?;
                    }
                    return Ok(QueryResult::Command {
                        tag: format!("DELETE {deleted}"),
                    });
                }
                let deleted = self.delete_rows(&table, &matched)?;
                Ok(QueryResult::Command {
                    tag: format!("DELETE {deleted}"),
                })
            }
            Stmt::Erase { table, predicates } => {
                let schema = self.get_table(&table)?;
                let hidden = hidden_columns_enabled();
                let binding_schema = if hidden {
                    augment_temporal_query_schema(&schema)
                } else {
                    schema.clone()
                };
                let funcs = self.all_functions_map()?;
                let mut effective_predicates = predicates;
                effective_predicates.extend(table_filter_predicates(&table, filters));
                let _ = bind_predicates(&binding_schema, &effective_predicates, &funcs)?;
                let optimized_predicates = if self.optimizer_config.predicate_simplification {
                    simplify_filter_predicates(&effective_predicates)
                } else {
                    effective_predicates
                };
                let optimized_false = optimized_predicates.iter().any(|predicate| {
                    matches!(predicate, Predicate::Const(Some(false)) | Predicate::Const(None))
                });
                let bound = bind_predicates(&binding_schema, &optimized_predicates, &funcs)?;
                let (candidates, _) = if optimized_false {
                    (Vec::new(), ScanPlan::EmptyResult)
                } else if hidden {
                    (
                        self.dml_rows_including_hidden(&table, &schema, &binding_schema)?,
                        ScanPlan::FullTableScan,
                    )
                } else {
                    self.fetch_candidates(&schema, &bound, None)?
                };
                let mut to_erase: Vec<Vec<Value>> = Vec::new();
                for (row_idx, row) in candidates.into_iter().enumerate() {
                    crate::yield_hooks::check_rows(
                        self.current_session,
                        self.sql_seed_seq,
                        "erase_scan",
                        0,
                        row_idx,
                    )?;
                    if row_matches(&row, &bound, &funcs)? {
                        to_erase.push(row[..schema.columns.len()].to_vec());
                    }
                }
                let erased = self.erase_rows(&table, &to_erase)?;
                Ok(QueryResult::Command {
                    tag: format!("ERASE {erased}"),
                })
            }
            Stmt::SetOp {
                op,
                all,
                left,
                right,
                order_by,
                limit,
                offset,
            } => {
                let stmt = Stmt::SetOp {
                    op,
                    all,
                    left,
                    right,
                    order_by,
                    limit,
                    offset,
                };
                let ctes = BTreeMap::new();
                let (columns, rows) = self.eval_subquery(&stmt, &ctes, None, filters)?;
                Ok(QueryResult::Rows {
                    columns,
                    rows,
                    plan: ScanPlan::Literal,
                })
            }
            Stmt::AlterTableAddColumn { table, column } => {
                self.alter_table_add_column(&table, column)?;
                Ok(QueryResult::Command {
                    tag: "ALTER TABLE".to_string(),
                })
            }
            Stmt::AlterTableRenameColumn {
                table,
                old_name,
                new_name,
            } => {
                self.rename_column(&table, &old_name, &new_name)?;
                Ok(QueryResult::Command {
                    tag: "ALTER TABLE".to_string(),
                })
            }
            Stmt::AlterTableDropColumn { table, column } => {
                self.drop_column(&table, &column)?;
                Ok(QueryResult::Command {
                    tag: "ALTER TABLE".to_string(),
                })
            }
            Stmt::AlterTableAddCheck { table, check } => {
                self.alter_table_add_check(&table, check)?;
                Ok(QueryResult::Command {
                    tag: "ALTER TABLE".to_string(),
                })
            }
            Stmt::AlterTableAddForeignKey { table, fk } => {
                self.alter_table_add_foreign_key(&table, fk)?;
                Ok(QueryResult::Command {
                    tag: "ALTER TABLE".to_string(),
                })
            }
            Stmt::AttachPartition { table, child, bound } => {
                self.attach_partition(&table, &child, bound)?;
                Ok(QueryResult::Command {
                    tag: "ALTER TABLE".to_string(),
                })
            }
            Stmt::DetachPartition { table, child } => {
                self.detach_partition(&table, &child)?;
                Ok(QueryResult::Command {
                    tag: "ALTER TABLE".to_string(),
                })
            }
            Stmt::TruncateTable { table } => {
                self.truncate_table(&table)?;
                Ok(QueryResult::Command {
                    tag: "TRUNCATE TABLE".to_string(),
                })
            }
            Stmt::AnalyzeTable { table } => {
                self.analyze_table(&table)?;
                Ok(QueryResult::Command {
                    tag: "ANALYZE TABLE".to_string(),
                })
            }
            Stmt::CreateView {
                name,
                query_sql,
                replace,
                if_not_exists,
            } => {
                self.create_view(&name, &query_sql, replace, if_not_exists)?;
                Ok(QueryResult::Command {
                    tag: "CREATE VIEW".to_string(),
                })
            }
            Stmt::CreateMaterializedView {
                name,
                query_sql,
                if_not_exists,
            } => {
                self.create_materialized_view_sql(&name, &query_sql, if_not_exists, filters)?;
                Ok(QueryResult::Command {
                    tag: "CREATE MATERIALIZED VIEW".to_string(),
                })
            }
            Stmt::RefreshMaterializedView { name } => {
                self.refresh_materialized_view_sql(&name, filters)?;
                Ok(QueryResult::Command {
                    tag: "REFRESH MATERIALIZED VIEW".to_string(),
                })
            }
            Stmt::DropMaterializedView { name, if_exists } => {
                self.drop_materialized_view(&name, if_exists)?;
                Ok(QueryResult::Command {
                    tag: "DROP MATERIALIZED VIEW".to_string(),
                })
            }
            Stmt::CreateVirtualTable {
                name,
                module,
                if_not_exists,
            } => {
                #[cfg(not(feature = "extensions"))]
                {
                    let _ = (&name, &module, if_not_exists);
                    Err(SchemaError::Unsupported(
                        "extensions feature is disabled".to_string(),
                    ))
                }
                #[cfg(feature = "extensions")]
                {
                    self.extensions
                        .create_virtual_table(&name, &module, if_not_exists)?;
                    Ok(QueryResult::Command {
                        tag: "CREATE VIRTUAL TABLE".to_string(),
                    })
                }
            }
            Stmt::DropVirtualTable { name, if_exists } => {
                #[cfg(not(feature = "extensions"))]
                {
                    let _ = (&name, if_exists);
                    Err(SchemaError::Unsupported(
                        "extensions feature is disabled".to_string(),
                    ))
                }
                #[cfg(feature = "extensions")]
                {
                    self.extensions.drop_virtual_table(&name, if_exists)?;
                    Ok(QueryResult::Command {
                        tag: "DROP VIRTUAL TABLE".to_string(),
                    })
                }
            }
            Stmt::CreateTrigger {
                name,
                table,
                before,
                event,
                body,
                replace,
                if_not_exists,
            } => {
                if before {
                    return Err(SchemaError::ParseError(
                        "BEFORE triggers are not supported; use an AFTER trigger".to_string(),
                    ));
                }
                let schema = self.get_table(&table)?;
                validate_trigger_body(&schema, event, &body)?;
                self.create_trigger(
                    TriggerDef {
                        name: name.clone(),
                        table,
                        event,
                        body,
                    },
                    replace,
                    if_not_exists,
                )?;
                Ok(QueryResult::Command {
                    tag: "CREATE TRIGGER".to_string(),
                })
            }
            Stmt::DropTrigger { name, if_exists } => {
                self.drop_trigger(&name, if_exists)?;
                Ok(QueryResult::Command {
                    tag: "DROP TRIGGER".to_string(),
                })
            }
            Stmt::DropView { name, if_exists } => {
                self.drop_view(&name, if_exists)?;
                Ok(QueryResult::Command {
                    tag: "DROP VIEW".to_string(),
                })
            }
            Stmt::CreateFunction {
                name,
                params,
                return_type,
                body,
                replace,
                if_not_exists,
            } => {
                let def = FunctionDef {
                    name,
                    params,
                    return_type,
                    body,
                };
                self.create_function(def, replace, if_not_exists)?;
                Ok(QueryResult::Command {
                    tag: "CREATE FUNCTION".to_string(),
                })
            }
            Stmt::DropFunction { name, if_exists } => {
                self.drop_function(&name, if_exists)?;
                Ok(QueryResult::Command {
                    tag: "DROP FUNCTION".to_string(),
                })
            }
            Stmt::DropTable { name, if_exists } => {
                self.drop_table(&name, if_exists)?;
                Ok(QueryResult::Command {
                    tag: "DROP TABLE".to_string(),
                })
            }
            Stmt::DropIndex {
                name,
                table,
                if_exists,
            } => {
                #[cfg(feature = "extensions")]
                if self.extensions.drop_index(&name) {
                    return Ok(QueryResult::Command {
                        tag: "DROP INDEX".to_string(),
                    });
                }
                if let Some(table) = table {
                    self.drop_index(&table, &name, if_exists)?;
                } else {
                    let tables = self.list_tables()?;
                    let mut found = false;
                    for candidate in tables {
                        let schema = self.get_table(&candidate)?;
                        if schema.indexes.iter().any(|idx| idx.name == name) {
                            self.drop_index(&candidate, &name, false)?;
                            found = true;
                            break;
                        }
                    }
                    if !found && !if_exists {
                        return Err(SchemaError::IndexNotFound(name));
                    }
                }
                Ok(QueryResult::Command {
                    tag: "DROP INDEX".to_string(),
                })
            }
            Stmt::ExplainJson(inner) => {
                let json = self.explain_json_for_stmt(&inner, filters)?;
                Ok(QueryResult::Rows {
                    columns: vec![("plan_json".to_string(), ColumnType::Text)],
                    rows: vec![vec![Value::Text(json)]],
                    plan: ScanPlan::Literal,
                })
            }
            Stmt::ExplainVerbose(inner) => {
                if let Some(plan) = self.explain_dml_plan(&inner, filters)? {
                    return Ok(QueryResult::Rows {
                        columns: vec![
                            ("plan".to_string(), ColumnType::Text),
                            ("optimization".to_string(), ColumnType::Text),
                        ],
                        rows: vec![vec![
                            Value::Text(format!("{plan:?}")),
                            Value::Text("not-applicable".to_string()),
                        ]],
                        plan: ScanPlan::Literal,
                    });
                }
                let report = self.select_optimization_report(&inner, filters)?;
                let result = self.exec_stmt(*inner, filters)?;
                match result {
                    QueryResult::Rows { plan, .. } => Ok(QueryResult::Rows {
                        columns: vec![
                            ("plan".to_string(), ColumnType::Text),
                            ("optimization".to_string(), ColumnType::Text),
                        ],
                        rows: vec![vec![
                            Value::Text(format!("{plan:?}")),
                            Value::Text(
                                report
                                    .map(|report| report.summary())
                                    .unwrap_or_else(|| "not-applicable".to_string()),
                            ),
                        ]],
                        plan: ScanPlan::Literal,
                    }),
                    QueryResult::Command { .. } => Err(SchemaError::ParseError(
                        "EXPLAIN only supports query statements".to_string(),
                    )),
                }
            }
            Stmt::Explain(inner) => {
                if let Some(plan) = self.explain_dml_plan(&inner, filters)? {
                    return Ok(QueryResult::Rows {
                        columns: vec![("plan".to_string(), ColumnType::Text)],
                        rows: vec![vec![Value::Text(format!("{plan:?}"))]],
                        plan: ScanPlan::Literal,
                    });
                }
                let result = self.exec_stmt(*inner, filters)?;
                match result {
                    QueryResult::Rows { plan, .. } => Ok(QueryResult::Rows {
                        columns: vec![("plan".to_string(), ColumnType::Text)],
                        rows: vec![vec![Value::Text(format!("{plan:?}"))]],
                        plan: ScanPlan::Literal,
                    }),
                    QueryResult::Command { .. } => Err(SchemaError::ParseError(
                        "EXPLAIN only supports query statements".to_string(),
                    )),
                }
            }
            Stmt::ShowTables => {
                let names = self.list_tables()?;
                let rows = names.into_iter().map(|n| vec![Value::Text(n)]).collect();
                Ok(QueryResult::Rows {
                    columns: vec![("table_name".to_string(), ColumnType::Text)],
                    rows,
                    plan: ScanPlan::Literal,
                })
            }
            Stmt::ShowViews => {
                let names = self.list_views()?;
                let rows = names.into_iter().map(|n| vec![Value::Text(n)]).collect();
                Ok(QueryResult::Rows {
                    columns: vec![("view_name".to_string(), ColumnType::Text)],
                    rows,
                    plan: ScanPlan::Literal,
                })
            }
            Stmt::ShowMaterializedViews => {
                let names = self.list_materialized_views()?;
                let rows = names.into_iter().map(|n| vec![Value::Text(n)]).collect();
                Ok(QueryResult::Rows {
                    columns: vec![("materialized_view_name".to_string(), ColumnType::Text)],
                    rows,
                    plan: ScanPlan::Literal,
                })
            }
            Stmt::ShowTriggers => {
                let triggers = self.list_triggers()?;
                let rows = triggers
                    .into_iter()
                    .map(|t| {
                        vec![
                            Value::Text(t.name),
                            Value::Text(t.table),
                            Value::Text("AFTER".to_string()),
                            Value::Text(t.event.as_str().to_string()),
                            Value::Text(t.body),
                        ]
                    })
                    .collect();
                Ok(QueryResult::Rows {
                    columns: vec![
                        ("trigger_name".to_string(), ColumnType::Text),
                        ("table_name".to_string(), ColumnType::Text),
                        ("timing".to_string(), ColumnType::Text),
                        ("event".to_string(), ColumnType::Text),
                        ("statement".to_string(), ColumnType::Text),
                    ],
                    rows,
                    plan: ScanPlan::Literal,
                })
            }
            Stmt::ShowFunctions => {
                let names = self.list_functions()?;
                let mut rows = Vec::with_capacity(names.len());
                for name in names {
                    let def = self
                        .get_function(&name)?
                        .ok_or_else(|| SchemaError::FunctionNotFound(name.clone()))?;
                    let args = def
                        .params
                        .iter()
                        .map(|(p, t)| format!("{p} {t:?}"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    rows.push(vec![
                        Value::Text(def.name),
                        Value::Text(args),
                        Value::Text(format!("{:?}", def.return_type)),
                        Value::Text(def.body),
                    ]);
                }
                Ok(QueryResult::Rows {
                    columns: vec![
                        ("function_name".to_string(), ColumnType::Text),
                        ("arguments".to_string(), ColumnType::Text),
                        ("return_type".to_string(), ColumnType::Text),
                        ("body".to_string(), ColumnType::Text),
                    ],
                    rows,
                    plan: ScanPlan::Literal,
                })
            }
            Stmt::ShowIndexes { table } => {
                let tables = match table {
                    Some(table) => vec![table],
                    None => self.list_tables()?,
                };
                let mut rows = Vec::new();
                for table_name in tables {
                    let schema = self.get_table(&table_name)?;
                    for idx in &schema.indexes {
                        rows.push(vec![
                            Value::Text(schema.name.clone()),
                            Value::Text(idx.name.clone()),
                            Value::Text(schema.columns[idx.column_idx].name.clone()),
                            Value::Bool(idx.unique),
                        ]);
                    }
                }
                rows.sort();
                Ok(QueryResult::Rows {
                    columns: vec![
                        ("table_name".to_string(), ColumnType::Text),
                        ("index_name".to_string(), ColumnType::Text),
                        ("column_name".to_string(), ColumnType::Text),
                        ("is_unique".to_string(), ColumnType::Bool),
                    ],
                    rows,
                    plan: ScanPlan::Literal,
                })
            }
            Stmt::ShowStats { table } => {
                let stats = match table {
                    Some(table) => self.load_table_stats(&table)?.into_iter().collect(),
                    None => self.list_table_stats()?,
                };
                let mut rows = Vec::new();
                for table_stats in stats {
                    for col in table_stats.columns.values() {
                        let min_text = col
                            .min
                            .as_ref()
                            .and_then(Value::format_pg_text)
                            .unwrap_or_else(|| "NULL".to_string());
                        let max_text = col
                            .max
                            .as_ref()
                            .and_then(Value::format_pg_text)
                            .unwrap_or_else(|| "NULL".to_string());
                        rows.push(vec![
                            Value::Text(table_stats.table.clone()),
                            Value::Int(table_stats.row_count as i64),
                            Value::Text(col.column.clone()),
                            Value::Text(format!("{:?}", col.col_type)),
                            Value::Int(col.null_count as i64),
                            Value::Int(col.distinct_count as i64),
                            Value::Text(min_text),
                            Value::Text(max_text),
                            Value::Float(col.avg_width),
                            Value::Int(col.histogram.len() as i64),
                        ]);
                    }
                }
                Ok(QueryResult::Rows {
                    columns: vec![
                        ("table_name".to_string(), ColumnType::Text),
                        ("row_count".to_string(), ColumnType::Int),
                        ("column_name".to_string(), ColumnType::Text),
                        ("column_type".to_string(), ColumnType::Text),
                        ("null_count".to_string(), ColumnType::Int),
                        ("distinct_count".to_string(), ColumnType::Int),
                        ("min_value".to_string(), ColumnType::Text),
                        ("max_value".to_string(), ColumnType::Text),
                        ("avg_width".to_string(), ColumnType::Float),
                        ("histogram_buckets".to_string(), ColumnType::Int),
                    ],
                    rows,
                    plan: ScanPlan::Literal,
                })
            }
            Stmt::CreateChangefeed {
                name,
                table,
                if_not_exists,
            } => {
                self.create_changefeed(&name, table.as_deref(), if_not_exists)?;
                Ok(QueryResult::Command {
                    tag: "CREATE CHANGEFEED".to_string(),
                })
            }
            Stmt::DropChangefeed { name, if_exists } => {
                self.drop_changefeed(&name, if_exists)?;
                Ok(QueryResult::Command {
                    tag: "DROP CHANGEFEED".to_string(),
                })
            }
            Stmt::ShowChangefeeds => {
                let feeds = self.list_changefeeds()?;
                let rows = feeds
                    .into_iter()
                    .map(|feed| {
                        vec![
                            Value::Text(feed.name),
                            feed.table.map(Value::Text).unwrap_or(Value::Null),
                        ]
                    })
                    .collect();
                Ok(QueryResult::Rows {
                    columns: vec![
                        ("changefeed_name".to_string(), ColumnType::Text),
                        ("table_name".to_string(), ColumnType::Text),
                    ],
                    rows,
                    plan: ScanPlan::Literal,
                })
            }
            Stmt::ShowChanges {
                table,
                since,
                limit,
            } => {
                let batch = self.changes_since(table.as_deref(), since, limit)?;
                let mut rows = Vec::with_capacity(batch.events.len());
                for event in &batch.events {
                    if !filters.is_empty()
                        && filters.iter().any(|filter| filter.table == event.table)
                    {
                        let schema = self.get_table(&event.table)?;
                        let mut checked_any = false;
                        let mut visible = true;
                        if let Some(row) = &event.old_row {
                            checked_any = true;
                            if !row_satisfies_filters(&event.table, &schema, row, filters)? {
                                visible = false;
                            }
                        }
                        if let Some(row) = &event.new_row {
                            checked_any = true;
                            if !row_satisfies_filters(&event.table, &schema, row, filters)? {
                                visible = false;
                            }
                        }
                        if !checked_any || !visible {
                            continue;
                        }
                    }
                    rows.push(vec![
                        Value::Int(event.seq as i64),
                        Value::Text(event.table.clone()),
                        Value::Text(event.op.as_str().to_string()),
                        Value::Text(crate::cdc::hex_bytes(&event.row_key)),
                        event
                            .old_row
                            .as_ref()
                            .map(|row| Value::Text(crate::cdc::json_row(row)))
                            .unwrap_or(Value::Null),
                        event
                            .new_row
                            .as_ref()
                            .map(|row| Value::Text(crate::cdc::json_row(row)))
                            .unwrap_or(Value::Null),
                        Value::Text(crate::cdc::json_values(&event.old_values)),
                        Value::Text(crate::cdc::json_values(&event.new_values)),
                    ]);
                }
                Ok(QueryResult::Rows {
                    columns: vec![
                        ("seq".to_string(), ColumnType::Int),
                        ("table_name".to_string(), ColumnType::Text),
                        ("op".to_string(), ColumnType::Text),
                        ("row_key".to_string(), ColumnType::Text),
                        ("old_row".to_string(), ColumnType::Text),
                        ("new_row".to_string(), ColumnType::Text),
                        ("old_values".to_string(), ColumnType::Text),
                        ("new_values".to_string(), ColumnType::Text),
                    ],
                    rows,
                    plan: ScanPlan::Literal,
                })
            }
            Stmt::With { ctes, body } => {
                let mut cte_map: BTreeMap<String, CteTable> = BTreeMap::new();
                for (name, query) in &ctes {
                    let (columns, rows) = self.eval_subquery(query, &cte_map, None, filters)?;
                    let collations =
                        self.query_output_collations(query, &cte_map, filters, 0)?;
                    cte_map.insert(name.clone(), CteTable { columns, collations, rows });
                }
                match *body {
                    Stmt::Select {
                        projection,
                        table,
                        alias,
                        as_of,
                        valid_time,
                        joins,
                        predicates,
                        group_by,
                        having,
                        distinct,
                        order_by,
                        limit,
                        offset,
                    } => self.exec_select_joined(
                        projection,
                        &table,
                        alias.as_deref(),
                        as_of,
                        valid_time.as_ref(),
                        &joins,
                        &predicates,
                        group_by.as_slice(),
                        having.as_slice(),
                        distinct,
                        order_by.as_slice(),
                        limit,
                        offset,
                        &cte_map,
                        filters,
                        None,
                    ),
                    Stmt::SetOp {
                        op,
                        all,
                        left,
                        right,
                        order_by,
                        limit,
                        offset,
                    } => {
                        let stmt = Stmt::SetOp {
                            op,
                            all,
                            left,
                            right,
                            order_by,
                            limit,
                            offset,
                        };
                        let (columns, rows) =
                            self.eval_subquery(&stmt, &cte_map, None, filters)?;
                        Ok(QueryResult::Rows {
                            columns,
                            rows,
                            plan: ScanPlan::Literal,
                        })
                    }
                    other => Err(SchemaError::ParseError(format!(
                        "WITH body must be a SELECT, got {other:?}"
                    ))),
                }
            }
            Stmt::SelectLiteral {
                name,
                col_type,
                val,
            } => Ok(QueryResult::Rows {
                columns: vec![(name, col_type)],
                rows: vec![vec![val]],
                plan: ScanPlan::Literal,
            }),
            Stmt::Begin { isolation, start } => {
                self.begin_transaction_with_isolation(isolation.unwrap_or_default())?;
                Ok(QueryResult::Command {
                    tag: if start { "START TRANSACTION" } else { "BEGIN" }.to_string(),
                })
            }
            Stmt::SetTransactionIsolation(isolation) => {
                self.set_transaction_isolation(isolation)?;
                Ok(QueryResult::Command {
                    tag: "SET".to_string(),
                })
            }
            Stmt::ShowTransactionIsolation => {
                let isolation = self.transaction_isolation();
                Ok(QueryResult::Rows {
                    columns: vec![("transaction_isolation".to_string(), ColumnType::Text)],
                    rows: vec![vec![Value::Text(isolation.as_str().to_string())]],
                    plan: ScanPlan::Literal,
                })
            }
            Stmt::ShowTransactionStatus => {
                let status = match self.transaction_status() {
                    b'I' => "idle",
                    b'T' => "in transaction",
                    b'E' => "in failed transaction",
                    _ => "idle",
                };
                Ok(QueryResult::Rows {
                    columns: vec![("transaction_status".to_string(), ColumnType::Text)],
                    rows: vec![vec![Value::Text(status.to_string())]],
                    plan: ScanPlan::Literal,
                })
            }
            Stmt::Commit => {
                let aborted = self.transaction_aborted();
                self.commit_transaction()?;
                Ok(QueryResult::Command {
                    tag: if aborted { "ROLLBACK" } else { "COMMIT" }.to_string(),
                })
            }
            Stmt::Rollback => {
                self.rollback_transaction()?;
                Ok(QueryResult::Command {
                    tag: "ROLLBACK".to_string(),
                })
            }
            Stmt::Savepoint(name) => {
                self.savepoint(&name)?;
                Ok(QueryResult::Command {
                    tag: "SAVEPOINT".to_string(),
                })
            }
            Stmt::RollbackToSavepoint(name) => {
                self.rollback_to_savepoint(&name)?;
                Ok(QueryResult::Command {
                    tag: "ROLLBACK".to_string(),
                })
            }
            Stmt::ReleaseSavepoint(name) => {
                self.release_savepoint(&name)?;
                Ok(QueryResult::Command {
                    tag: "RELEASE".to_string(),
                })
            }
            Stmt::NoOpCommand(tag) => Ok(QueryResult::Command { tag }),
        }
    }
}
