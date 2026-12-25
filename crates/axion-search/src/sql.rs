//! SQL surface and persisted catalog bindings for `axion-search`.
//!
//! Search-specific statements (`CREATE SEARCH INDEX`, `DROP SEARCH INDEX`,
//! `SHOW SEARCH INDEXES`, `SEARCH REFRESH`, and `SEARCH ...`) are handled by
//! the edge adapters (`axion-pgwire`/CLI) before normal SQL is delegated to
//! `axion-schema`. Search index snapshots live in reserved `__cat:search:*`
//! keys in the shared `TableEngine` WAL/LSM store, so they reopen with the
//! database and never collide with schema catalog keys.

use std::collections::{BTreeMap, BTreeSet};

use axion_hal::{crc32c, Environment};
use axion_schema::types::{parse_date, parse_timestamp};
use axion_schema::{
    cmp_value, ChangeEvent, ChangeOp, ColumnType, QueryResult, RowFilter, ScanPlan, SchemaError,
    TableEngine, TableSchema, Value,
};
use axion_storage::StorageEngine;

use crate::index::SearchIndex;
use crate::snapshot::{decode_snapshot, encode_snapshot};
use crate::types::{
    DistanceMetric, Document, FacetRequest, Filter, GeoPoint, HybridMethod, RegexQuery,
    SearchIndexConfig, SearchQuery,
};

const SEARCH_KEY_PREFIX: &[u8] = b"__cat:search:index:";
const SEARCH_KEY_END: &[u8] = b"__cat:search:index;";
const BINDING_MAGIC: u32 = 0x4158_534d; // "AXSM"
const BINDING_VERSION: u8 = 2;
const BINDING_VERSION_V1: u8 = 1;

/// Persisted table binding for a search index created with `ON <table>`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SearchBinding {
    pub table: Option<String>,
    pub text_column: Option<String>,
    pub vector_column: Option<String>,
    pub metadata_columns: Vec<String>,
    /// When true, `SEARCH` queries incrementally refresh the binding before running.
    pub auto_refresh: bool,
    /// CDC cursor captured after the last successful build/refresh (v2 bindings).
    pub cdc_cursor: Option<u64>,
}

/// Result of an explicit or automatic search index refresh.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefreshOutcome {
    /// Number of CDC events applied for an incremental refresh (0 for full rebuilds).
    pub applied_events: usize,
    pub full_rebuild: bool,
}

/// Returns true when `sql` starts with a search-management or search-query statement.
pub fn is_search_sql(sql: &str) -> bool {
    let Some(first) = next_word(sql, 0).map(|(w, _)| w) else {
        return false;
    };
    if first == "search" {
        return true;
    }
    if matches!(first.as_str(), "create" | "drop" | "show") {
        let Some((_, end)) = next_word(sql, 0) else {
            return false;
        };
        return next_word(sql, end).is_some_and(|(w, _)| w == "search");
    }
    false
}

fn skip_space_and_comments(sql: &str, mut i: usize) -> usize {
    let bytes = sql.as_bytes();
    loop {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i + 1 < bytes.len() && bytes[i] == b'-' && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            if i + 1 < bytes.len() {
                i += 2;
            } else {
                return bytes.len();
            }
            continue;
        }
        return i;
    }
}

fn next_word(sql: &str, start: usize) -> Option<(String, usize)> {
    let bytes = sql.as_bytes();
    let i = skip_space_and_comments(sql, start);
    if i >= bytes.len() || !(bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
        return None;
    }
    let mut j = i + 1;
    while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
        j += 1;
    }
    Some((sql[i..j].to_ascii_lowercase(), j))
}

/// Validates a search index name so it is safe as a catalog key and snapshot filename.
pub fn validate_index_name(name: &str) -> Result<(), SchemaError> {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return Err(SchemaError::ParseError(
            "search index name must be 1..=128 characters".to_string(),
        ));
    }
    let first = bytes[0];
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return Err(SchemaError::ParseError(format!(
            "invalid search index name \"{name}\": must start with a letter or '_'"
        )));
    }
    if bytes
        .iter()
        .any(|b| !(b.is_ascii_alphanumeric() || *b == b'_'))
    {
        return Err(SchemaError::ParseError(format!(
            "invalid search index name \"{name}\": only letters, digits, and '_' are allowed"
        )));
    }
    Ok(())
}

fn search_key(name: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(SEARCH_KEY_PREFIX.len() + name.len());
    key.extend_from_slice(SEARCH_KEY_PREFIX);
    key.extend_from_slice(name.as_bytes());
    key
}

fn search_name_from_key(key: &[u8]) -> Result<String, SchemaError> {
    let suffix = key
        .strip_prefix(SEARCH_KEY_PREFIX)
        .ok_or_else(|| SchemaError::CorruptCatalog("invalid search catalog key".to_string()))?;
    let name = std::str::from_utf8(suffix)
        .map_err(|_| {
            SchemaError::CorruptCatalog("invalid UTF-8 in search catalog key".to_string())
        })?
        .to_string();
    validate_index_name(&name)
        .map_err(|e| SchemaError::CorruptCatalog(format!("invalid search index key: {e}")))?;
    Ok(name)
}

fn map_search_error(err: crate::types::SearchError) -> SchemaError {
    match err {
        crate::types::SearchError::Io(io) => SchemaError::Io(io),
        crate::types::SearchError::CorruptSnapshot(msg) => SchemaError::CorruptCatalog(msg),
        other => SchemaError::ParseError(other.to_string()),
    }
}

fn push_str(out: &mut Vec<u8>, text: &str) {
    out.extend_from_slice(&(text.len() as u32).to_le_bytes());
    out.extend_from_slice(text.as_bytes());
}

fn push_opt_str(out: &mut Vec<u8>, text: &Option<String>) {
    match text {
        None => out.push(0),
        Some(text) => {
            out.push(1);
            push_str(out, text);
        }
    }
}

struct ByteReader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> ByteReader<'a> {
    fn read_exact(&mut self, len: usize) -> Result<&'a [u8], SchemaError> {
        let end = self.pos.checked_add(len).ok_or_else(|| {
            SchemaError::CorruptCatalog("search binding length overflow".to_string())
        })?;
        if end > self.bytes.len() {
            return Err(SchemaError::CorruptCatalog(
                "truncated search binding metadata".to_string(),
            ));
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8, SchemaError> {
        Ok(self.read_exact(1)?[0])
    }

    fn read_u32(&mut self) -> Result<u32, SchemaError> {
        Ok(u32::from_le_bytes(self.read_exact(4)?.try_into().unwrap()))
    }

    fn read_str(&mut self) -> Result<String, SchemaError> {
        let len = self.read_u32()? as usize;
        let bytes = self.read_exact(len)?;
        String::from_utf8(bytes.to_vec())
            .map_err(|_| SchemaError::CorruptCatalog("invalid UTF-8 in search binding".to_string()))
    }

    fn read_opt_str(&mut self) -> Result<Option<String>, SchemaError> {
        match self.read_u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.read_str()?)),
            tag => Err(SchemaError::CorruptCatalog(format!(
                "invalid search binding option tag {tag}"
            ))),
        }
    }
}

fn encode_stored(binding: &SearchBinding, index: &SearchIndex) -> Vec<u8> {
    let snapshot = encode_snapshot(index);
    let mut body = Vec::with_capacity(64 + snapshot.len());
    body.extend_from_slice(&BINDING_MAGIC.to_le_bytes());
    body.push(BINDING_VERSION);
    push_opt_str(&mut body, &binding.table);
    push_opt_str(&mut body, &binding.text_column);
    push_opt_str(&mut body, &binding.vector_column);
    body.extend_from_slice(&(binding.metadata_columns.len() as u32).to_le_bytes());
    for col in &binding.metadata_columns {
        push_str(&mut body, col);
    }
    body.push(u8::from(binding.auto_refresh));
    match binding.cdc_cursor {
        None => body.push(0),
        Some(cursor) => {
            body.push(1);
            body.extend_from_slice(&cursor.to_le_bytes());
        }
    }
    body.extend_from_slice(&(snapshot.len() as u32).to_le_bytes());
    body.extend_from_slice(&snapshot);
    let crc = crc32c(&body);
    body.extend_from_slice(&crc.to_le_bytes());
    body
}

fn decode_stored(bytes: &[u8]) -> Result<(SearchBinding, SearchIndex), SchemaError> {
    if bytes.len() < 4 {
        return Err(SchemaError::CorruptCatalog(
            "search binding too short for checksum".to_string(),
        ));
    }
    let body = &bytes[..bytes.len() - 4];
    let stored_crc = u32::from_le_bytes(bytes[bytes.len() - 4..].try_into().unwrap());
    if crc32c(body) != stored_crc {
        return Err(SchemaError::CorruptCatalog(
            "search binding CRC32C mismatch".to_string(),
        ));
    }
    let mut r = ByteReader {
        bytes: body,
        pos: 0,
    };
    let magic = r.read_u32()?;
    if magic != BINDING_MAGIC {
        return Err(SchemaError::CorruptCatalog(
            "invalid search binding magic".to_string(),
        ));
    }
    let version = r.read_u8()?;
    if version != BINDING_VERSION && version != BINDING_VERSION_V1 {
        return Err(SchemaError::CorruptCatalog(format!(
            "unsupported search binding version {version}"
        )));
    }
    let table = r.read_opt_str()?;
    let text_column = r.read_opt_str()?;
    let vector_column = r.read_opt_str()?;
    let metadata_count = r.read_u32()? as usize;
    if metadata_count > 1024 {
        return Err(SchemaError::CorruptCatalog(
            "too many search metadata columns".to_string(),
        ));
    }
    let mut metadata_columns = Vec::with_capacity(metadata_count);
    for _ in 0..metadata_count {
        metadata_columns.push(r.read_str()?);
    }
    let (auto_refresh, cdc_cursor) = if version >= BINDING_VERSION {
        let auto_refresh = match r.read_u8()? {
            0 => false,
            1 => true,
            tag => {
                return Err(SchemaError::CorruptCatalog(format!(
                    "invalid search binding auto_refresh flag {tag}"
                )))
            }
        };
        let cdc_cursor = match r.read_u8()? {
            0 => None,
            1 => Some(u64::from_le_bytes(r.read_exact(8)?.try_into().unwrap())),
            tag => {
                return Err(SchemaError::CorruptCatalog(format!(
                    "invalid search binding cursor flag {tag}"
                )))
            }
        };
        (auto_refresh, cdc_cursor)
    } else {
        (false, None)
    };
    let snapshot_len = r.read_u32()? as usize;
    let snapshot = r.read_exact(snapshot_len)?;
    if r.pos != body.len() {
        return Err(SchemaError::CorruptCatalog(
            "trailing bytes in search binding".to_string(),
        ));
    }
    let index = decode_snapshot(snapshot).map_err(map_search_error)?;
    Ok((
        SearchBinding {
            table,
            text_column,
            vector_column,
            metadata_columns,
            auto_refresh,
            cdc_cursor,
        },
        index,
    ))
}

fn load_stored<E: Environment>(
    engine: &TableEngine<E>,
    name: &str,
) -> Result<Option<(SearchBinding, SearchIndex)>, SchemaError> {
    match engine.store().get(&search_key(name))? {
        None => Ok(None),
        Some(bytes) => Ok(Some(decode_stored(&bytes)?)),
    }
}

fn store_index<E: Environment>(
    engine: &mut TableEngine<E>,
    name: &str,
    binding: &SearchBinding,
    index: &SearchIndex,
) -> Result<(), SchemaError> {
    let bytes = encode_stored(binding, index);
    engine.store_mut().put(&search_key(name), &bytes)?;
    engine.store_mut().flush()?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Ident(String),
    Str(String),
    Int(i64),
    Float(f64),
    Eq,
    Neq,
    Lt,
    Le,
    Gt,
    Ge,
    LParen,
    RParen,
    Comma,
    Semicolon,
}

fn lex(sql: &str) -> Result<Vec<Token>, SchemaError> {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let mut tokens = Vec::new();
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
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
            let mut closed = false;
            while i + 1 < bytes.len() {
                if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    i += 2;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err(SchemaError::ParseError(
                    "unterminated block comment in search SQL".to_string(),
                ));
            }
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
                        "unterminated string literal in search SQL".to_string(),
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
                        "unterminated quoted identifier in search SQL".to_string(),
                    ));
                }
                let ident = sql[start..i].to_ascii_lowercase();
                i += 1;
                tokens.push(Token::Ident(ident));
            }
            b'0'..=b'9' => {
                let (tok, next) = read_number(sql, i, false)?;
                tokens.push(tok);
                i = next;
            }
            b'-' if i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit() => {
                let (tok, next) = read_number(sql, i + 1, true)?;
                tokens.push(tok);
                i = next;
            }
            _ if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                i += 1;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                tokens.push(Token::Ident(sql[start..i].to_ascii_lowercase()));
            }
            other => {
                return Err(SchemaError::ParseError(format!(
                    "unexpected character '{}' in search SQL",
                    other as char
                )))
            }
        }
    }
    Ok(tokens)
}

fn read_number(sql: &str, start: usize, negative: bool) -> Result<(Token, usize), SchemaError> {
    let bytes = sql.as_bytes();
    let mut i = start;
    let mut has_dot = false;
    let mut has_exp = false;
    while i < bytes.len() {
        if bytes[i].is_ascii_digit() {
            i += 1;
        } else if bytes[i] == b'.' && !has_dot && !has_exp {
            has_dot = true;
            i += 1;
        } else if (bytes[i] == b'e' || bytes[i] == b'E') && !has_exp {
            has_exp = true;
            i += 1;
            if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
                i += 1;
            }
            if i >= bytes.len() || !bytes[i].is_ascii_digit() {
                return Err(SchemaError::ParseError(
                    "invalid exponent in numeric literal".to_string(),
                ));
            }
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
    if has_dot || has_exp {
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

/// Parses a vector literal such as `[1.0, 0.5]` or `1.0, 0.5`.
pub fn parse_vector_literal(input: &str) -> Result<Vec<f32>, SchemaError> {
    let mut text = input.trim();
    if let Some(rest) = text.strip_prefix('[') {
        let Some(inner) = rest.strip_suffix(']') else {
            return Err(SchemaError::ParseError(
                "vector literal is missing closing ']'".to_string(),
            ));
        };
        text = inner;
    } else if text.contains(']') {
        return Err(SchemaError::ParseError(
            "vector literal has unmatched ']'".to_string(),
        ));
    }
    if text.trim().is_empty() {
        return Err(SchemaError::ParseError(
            "vector literal must not be empty".to_string(),
        ));
    }
    let mut out = Vec::new();
    for part in text.split(',') {
        let part = part.trim();
        let v = part
            .parse::<f32>()
            .map_err(|_| SchemaError::ParseError(format!("invalid vector component \"{part}\"")))?;
        if !v.is_finite() {
            return Err(SchemaError::ParseError(
                "vector components must be finite".to_string(),
            ));
        }
        out.push(v);
    }
    Ok(out)
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

#[derive(Debug, Clone)]
enum SearchStmt {
    Create {
        name: String,
        if_not_exists: bool,
        binding: SearchBinding,
        config: SearchIndexConfig,
    },
    Drop {
        name: String,
        if_exists: bool,
    },
    ShowIndexes,
    Refresh {
        name: String,
        full: bool,
    },
    Query {
        name: String,
        text: Option<String>,
        vector: Option<Vec<f32>>,
        regex: Option<String>,
        filter: Option<Filter>,
        facets: Vec<FacetRequest>,
        limit: Option<usize>,
        hybrid: Option<HybridMethod>,
    },
}

impl Parser {
    fn new(tokens: Vec<Token>) -> Self {
        Self { tokens, pos: 0 }
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<Token> {
        let tok = self.tokens.get(self.pos).cloned();
        if tok.is_some() {
            self.pos += 1;
        }
        tok
    }

    fn is_eof(&self) -> bool {
        self.pos >= self.tokens.len()
    }

    fn eat_ident(&mut self, word: &str) -> bool {
        if matches!(self.peek(), Some(Token::Ident(s)) if s == word) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_ident(&mut self, word: &str) -> Result<(), SchemaError> {
        if self.eat_ident(word) {
            Ok(())
        } else {
            Err(SchemaError::ParseError(format!(
                "expected '{word}' in search SQL, got {:?}",
                self.peek()
            )))
        }
    }

    fn expect_name(&mut self) -> Result<String, SchemaError> {
        match self.next() {
            Some(Token::Ident(name)) => {
                validate_index_name(&name)?;
                Ok(name)
            }
            other => Err(SchemaError::ParseError(format!(
                "expected identifier in search SQL, got {other:?}"
            ))),
        }
    }

    fn expect_column(&mut self, context: &str) -> Result<String, SchemaError> {
        match self.next() {
            Some(Token::Ident(name)) => Ok(name),
            other => Err(SchemaError::ParseError(format!(
                "expected {context} column name, got {other:?}"
            ))),
        }
    }

    fn eat_if(&mut self, first: &str, second: &str) -> bool {
        let save = self.pos;
        if self.eat_ident(first) && self.eat_ident(second) {
            true
        } else {
            self.pos = save;
            false
        }
    }

    fn parse_usize(&mut self, context: &str) -> Result<usize, SchemaError> {
        match self.next() {
            Some(Token::Int(v)) if v >= 0 => usize::try_from(v)
                .map_err(|_| SchemaError::ParseError(format!("{context} is too large"))),
            Some(Token::Int(v)) => Err(SchemaError::ParseError(format!(
                "{context} must be non-negative, got {v}"
            ))),
            other => Err(SchemaError::ParseError(format!(
                "expected integer for {context}, got {other:?}"
            ))),
        }
    }

    fn parse_f64(&mut self, context: &str) -> Result<f64, SchemaError> {
        match self.next() {
            Some(Token::Int(v)) => Ok(v as f64),
            Some(Token::Float(v)) => Ok(v),
            other => Err(SchemaError::ParseError(format!(
                "expected number for {context}, got {other:?}"
            ))),
        }
    }

    fn parse_bool(&mut self, context: &str) -> Result<bool, SchemaError> {
        match self.next() {
            Some(Token::Ident(word)) if word == "true" => Ok(true),
            Some(Token::Ident(word)) if word == "false" => Ok(false),
            Some(Token::Int(0)) => Ok(false),
            Some(Token::Int(1)) => Ok(true),
            other => Err(SchemaError::ParseError(format!(
                "expected boolean (true/false) for {context}, got {other:?}"
            ))),
        }
    }

    fn parse_facet(&mut self) -> Result<FacetRequest, SchemaError> {
        if self.eat_ident("terms") {
            let column = self.expect_column("TERMS facet")?;
            let limit = if self.eat_ident("limit") || self.eat_ident("top") {
                self.parse_usize("facet LIMIT")?
            } else {
                10
            };
            Ok(FacetRequest::terms(column, limit))
        } else if self.eat_ident("range") {
            let column = self.expect_column("RANGE facet")?;
            self.expect_ident("start")?;
            let start = self.parse_f64("range facet START")?;
            self.expect_ident("end")?;
            let end = self.parse_f64("range facet END")?;
            self.expect_ident("width")?;
            let width = self.parse_f64("range facet WIDTH")?;
            Ok(FacetRequest::range(column, start, end, width))
        } else {
            Err(SchemaError::ParseError(
                "expected TERMS or RANGE after FACET".to_string(),
            ))
        }
    }

    fn parse_value(&mut self) -> Result<Value, SchemaError> {
        match self.next() {
            Some(Token::Str(text)) => Ok(Value::Text(text)),
            Some(Token::Int(v)) => Ok(Value::Int(v)),
            Some(Token::Float(v)) => Ok(Value::Float(v)),
            Some(Token::Ident(word)) => match word.as_str() {
                "true" => Ok(Value::Bool(true)),
                "false" => Ok(Value::Bool(false)),
                "null" => Ok(Value::Null),
                "date" => match self.next() {
                    Some(Token::Str(text)) => parse_date(&text).map(Value::Date).ok_or_else(|| {
                        SchemaError::ParseError(format!("invalid DATE literal \"{text}\""))
                    }),
                    other => Err(SchemaError::ParseError(format!(
                        "expected string after DATE, got {other:?}"
                    ))),
                },
                "timestamp" => match self.next() {
                    Some(Token::Str(text)) => {
                        parse_timestamp(&text).map(Value::Timestamp).ok_or_else(|| {
                            SchemaError::ParseError(format!("invalid TIMESTAMP literal \"{text}\""))
                        })
                    }
                    other => Err(SchemaError::ParseError(format!(
                        "expected string after TIMESTAMP, got {other:?}"
                    ))),
                },
                other => Err(SchemaError::ParseError(format!(
                    "expected literal value, got identifier \"{other}\""
                ))),
            },
            other => Err(SchemaError::ParseError(format!(
                "expected literal value, got {other:?}"
            ))),
        }
    }

    fn parse_filter(&mut self) -> Result<Filter, SchemaError> {
        let filter = self.parse_filter_or()?;
        Ok(filter)
    }

    fn parse_filter_or(&mut self) -> Result<Filter, SchemaError> {
        let mut filters = vec![self.parse_filter_and()?];
        while self.eat_ident("or") {
            filters.push(self.parse_filter_and()?);
        }
        if filters.len() == 1 {
            Ok(filters.pop().unwrap())
        } else {
            Ok(Filter::Or(filters))
        }
    }

    fn parse_filter_and(&mut self) -> Result<Filter, SchemaError> {
        let mut filters = vec![self.parse_filter_not()?];
        while self.eat_ident("and") {
            filters.push(self.parse_filter_not()?);
        }
        if filters.len() == 1 {
            Ok(filters.pop().unwrap())
        } else {
            Ok(Filter::And(filters))
        }
    }

    fn parse_filter_not(&mut self) -> Result<Filter, SchemaError> {
        if self.eat_ident("not") {
            return Ok(Filter::Not(Box::new(self.parse_filter_not()?)));
        }
        if matches!(self.peek(), Some(Token::LParen)) {
            // Only treat parentheses as grouping when followed by a filter column,
            // not when they start a vector literal elsewhere (filters are parsed in
            // their own context, so grouping is always intended here).
            self.pos += 1;
            let inner = self.parse_filter_or()?;
            if matches!(self.next(), Some(Token::RParen)) {
                return Ok(inner);
            }
            return Err(SchemaError::ParseError(
                "expected ')' in filter expression".to_string(),
            ));
        }
        self.parse_filter_pred()
    }

    fn parse_filter_pred(&mut self) -> Result<Filter, SchemaError> {
        let column = match self.next() {
            Some(Token::Ident(name)) => name,
            other => {
                return Err(SchemaError::ParseError(format!(
                    "expected metadata column in filter, got {other:?}"
                )))
            }
        };
        if self.eat_ident("is") {
            let negated = self.eat_ident("not");
            self.expect_ident("null")?;
            let eq = Filter::Eq(column, Value::Null);
            return Ok(if negated {
                Filter::Not(Box::new(eq))
            } else {
                eq
            });
        }
        if self.eat_ident("within") {
            let radius_km = self.parse_f64("geo radius")?;
            self.expect_ident("km")?;
            self.expect_ident("of")?;
            if !matches!(self.next(), Some(Token::LParen)) {
                return Err(SchemaError::ParseError(
                    "expected '(' after WITHIN ... OF in geo filter".to_string(),
                ));
            }
            let lat = self.parse_f64("geo latitude")?;
            if !matches!(self.next(), Some(Token::Comma)) {
                return Err(SchemaError::ParseError(
                    "expected ',' after latitude in geo filter".to_string(),
                ));
            }
            let lon = self.parse_f64("geo longitude")?;
            if !matches!(self.next(), Some(Token::RParen)) {
                return Err(SchemaError::ParseError(
                    "expected ')' after geo point".to_string(),
                ));
            }
            let center = GeoPoint::new(lat, lon).map_err(map_search_error)?;
            return Filter::geo_radius(column, center, radius_km).map_err(map_search_error);
        }
        if self.eat_ident("in") {
            if self.eat_ident("bbox") {
                if !matches!(self.next(), Some(Token::LParen)) {
                    return Err(SchemaError::ParseError(
                        "expected '(' after IN BBOX in geo filter".to_string(),
                    ));
                }
                let mut coords = [0.0f64; 4];
                for (i, coord) in coords.iter_mut().enumerate() {
                    *coord = self.parse_f64("bbox coordinate")?;
                    if i < 3 && !matches!(self.next(), Some(Token::Comma)) {
                        return Err(SchemaError::ParseError(
                            "expected ',' between BBOX coordinates".to_string(),
                        ));
                    }
                }
                if !matches!(self.next(), Some(Token::RParen)) {
                    return Err(SchemaError::ParseError(
                        "expected ')' after BBOX".to_string(),
                    ));
                }
                let min = GeoPoint::new(coords[0], coords[1]).map_err(map_search_error)?;
                let max = GeoPoint::new(coords[2], coords[3]).map_err(map_search_error)?;
                return Filter::geo_bbox(column, min, max).map_err(map_search_error);
            }
            if !matches!(self.next(), Some(Token::LParen)) {
                return Err(SchemaError::ParseError(
                    "expected '(' after IN in filter".to_string(),
                ));
            }
            let mut values = Vec::new();
            if matches!(self.peek(), Some(Token::RParen)) {
                return Err(SchemaError::ParseError(
                    "IN filter list must not be empty".to_string(),
                ));
            }
            loop {
                values.push(self.parse_value()?);
                if matches!(self.peek(), Some(Token::Comma)) {
                    self.pos += 1;
                    continue;
                }
                break;
            }
            if !matches!(self.next(), Some(Token::RParen)) {
                return Err(SchemaError::ParseError(
                    "expected ')' after IN filter list".to_string(),
                ));
            }
            return Ok(Filter::In(column, values));
        }
        let op = self.next();
        let value = self.parse_value()?;
        Ok(match op {
            Some(Token::Eq) => Filter::Eq(column, value),
            Some(Token::Neq) => Filter::Ne(column, value),
            Some(Token::Lt) => Filter::Lt(column, value),
            Some(Token::Le) => Filter::Le(column, value),
            Some(Token::Gt) => Filter::Gt(column, value),
            Some(Token::Ge) => Filter::Ge(column, value),
            other => {
                return Err(SchemaError::ParseError(format!(
                    "expected comparison operator in filter, got {other:?}"
                )))
            }
        })
    }

    fn parse_vector_tokens(&mut self, context: &str) -> Result<Vec<f32>, SchemaError> {
        match self.next() {
            Some(Token::Str(text)) => parse_vector_literal(&text),
            Some(Token::LParen) => {
                let mut values = Vec::new();
                if matches!(self.peek(), Some(Token::RParen)) {
                    return Err(SchemaError::ParseError(format!(
                        "{context} vector literal must not be empty"
                    )));
                }
                loop {
                    let v = self.parse_f64("vector component")?;
                    if !v.is_finite() {
                        return Err(SchemaError::ParseError(
                            "vector components must be finite".to_string(),
                        ));
                    }
                    values.push(v as f32);
                    if matches!(self.peek(), Some(Token::Comma)) {
                        self.pos += 1;
                        continue;
                    }
                    break;
                }
                if !matches!(self.next(), Some(Token::RParen)) {
                    return Err(SchemaError::ParseError(format!(
                        "expected ')' after {context} vector literal"
                    )));
                }
                Ok(values)
            }
            other => Err(SchemaError::ParseError(format!(
                "expected {context} vector as a quoted string or parenthesized list, got {other:?}"
            ))),
        }
    }

    fn parse_create(&mut self) -> Result<SearchStmt, SchemaError> {
        self.expect_ident("create")?;
        self.expect_ident("search")?;
        self.expect_ident("index")?;
        let if_not_exists = self.eat_if("if", "not") && {
            self.expect_ident("exists")?;
            true
        };
        let name = self.expect_name()?;
        let mut binding = SearchBinding::default();
        if self.eat_ident("on") {
            binding.table = Some(self.expect_column("table")?);
            loop {
                if self.eat_ident("text") {
                    binding.text_column = Some(self.expect_column("TEXT")?);
                } else if self.eat_ident("vector") {
                    binding.vector_column = Some(self.expect_column("VECTOR")?);
                } else if self.eat_ident("metadata") {
                    loop {
                        let col = self.expect_column("METADATA")?;
                        if binding.metadata_columns.contains(&col) {
                            return Err(SchemaError::ParseError(format!(
                                "duplicate metadata column \"{col}\""
                            )));
                        }
                        binding.metadata_columns.push(col);
                        if matches!(self.peek(), Some(Token::Comma)) {
                            self.pos += 1;
                            continue;
                        }
                        break;
                    }
                } else {
                    break;
                }
            }
            if binding.text_column.is_none()
                && binding.vector_column.is_none()
                && binding.metadata_columns.is_empty()
            {
                return Err(SchemaError::ParseError(
                    "CREATE SEARCH INDEX ... ON <table> requires TEXT, VECTOR, or METADATA columns"
                        .to_string(),
                ));
            }
        }
        let mut config = SearchIndexConfig::default();
        if self.eat_ident("with") {
            if !matches!(self.next(), Some(Token::LParen)) {
                return Err(SchemaError::ParseError(
                    "expected '(' after WITH in CREATE SEARCH INDEX".to_string(),
                ));
            }
            if matches!(self.peek(), Some(Token::RParen)) {
                return Err(SchemaError::ParseError(
                    "WITH options must not be empty".to_string(),
                ));
            }
            loop {
                let option = match self.next() {
                    Some(Token::Ident(name)) => name,
                    other => {
                        return Err(SchemaError::ParseError(format!(
                            "expected option name in WITH, got {other:?}"
                        )))
                    }
                };
                if !matches!(self.next(), Some(Token::Eq)) {
                    return Err(SchemaError::ParseError(format!(
                        "expected '=' after WITH option \"{option}\""
                    )));
                }
                match option.as_str() {
                    "metric" => {
                        config.metric = match self.next() {
                            Some(Token::Str(s)) => parse_metric(&s)?,
                            Some(Token::Ident(s)) => parse_metric(&s)?,
                            other => {
                                return Err(SchemaError::ParseError(format!(
                                    "expected metric name, got {other:?}"
                                )))
                            }
                        };
                    }
                    "k1" | "bm25_k1" => config.bm25.k1 = self.parse_f64("k1")?,
                    "b" | "bm25_b" => config.bm25.b = self.parse_f64("b")?,
                    "clusters" | "ivf_clusters" => {
                        if self.eat_ident("none") || self.eat_ident("null") {
                            config.ivf.clusters = None;
                        } else {
                            config.ivf.clusters = Some(self.parse_usize("clusters")?);
                        }
                    }
                    "nprobe" | "ivf_nprobe" => {
                        config.ivf.nprobe = self.parse_usize("nprobe")?;
                    }
                    "rerank" | "ivf_rerank" => {
                        if self.eat_ident("none") || self.eat_ident("null") {
                            config.ivf.rerank = None;
                        } else {
                            config.ivf.rerank = Some(self.parse_usize("rerank")?);
                        }
                    }
                    "auto_refresh" | "autorefresh" => {
                        binding.auto_refresh = self.parse_bool("auto_refresh")?;
                    }
                    other => {
                        return Err(SchemaError::ParseError(format!(
                            "unknown search index option \"{other}\""
                        )))
                    }
                }
                if matches!(self.peek(), Some(Token::Comma)) {
                    self.pos += 1;
                    continue;
                }
                break;
            }
            if !matches!(self.next(), Some(Token::RParen)) {
                return Err(SchemaError::ParseError(
                    "expected ')' after WITH options".to_string(),
                ));
            }
        }
        if binding.auto_refresh && binding.table.is_none() {
            return Err(SchemaError::ParseError(
                "AUTO_REFRESH requires a table binding (ON <table>)".to_string(),
            ));
        }
        Ok(SearchStmt::Create {
            name,
            if_not_exists,
            binding,
            config,
        })
    }

    fn parse_drop(&mut self) -> Result<SearchStmt, SchemaError> {
        self.expect_ident("drop")?;
        self.expect_ident("search")?;
        self.expect_ident("index")?;
        let if_exists = if self.eat_ident("if") {
            self.expect_ident("exists")?;
            true
        } else {
            false
        };
        let name = self.expect_name()?;
        Ok(SearchStmt::Drop { name, if_exists })
    }

    fn parse_show(&mut self) -> Result<SearchStmt, SchemaError> {
        self.expect_ident("show")?;
        self.expect_ident("search")?;
        if self.eat_ident("indexes") || self.eat_ident("index") {
            Ok(SearchStmt::ShowIndexes)
        } else {
            Err(SchemaError::ParseError(
                "expected INDEXES after SHOW SEARCH".to_string(),
            ))
        }
    }

    fn parse_search(&mut self) -> Result<SearchStmt, SchemaError> {
        self.expect_ident("search")?;
        if self.eat_ident("refresh") {
            let name = self.expect_name()?;
            let full = if self.eat_ident("full") {
                true
            } else {
                let _ = self.eat_ident("incremental");
                false
            };
            return Ok(SearchStmt::Refresh { name, full });
        }
        let _ = self.eat_ident("query");
        let name = self.expect_name()?;
        let mut text = None;
        let mut vector = None;
        let mut regex = None;
        let mut filter = None;
        let mut facets = Vec::new();
        let mut limit = None;
        let mut hybrid = None;
        loop {
            if self.eat_ident("text") {
                if text.is_some() {
                    return Err(SchemaError::ParseError(
                        "duplicate TEXT clause in SEARCH".to_string(),
                    ));
                }
                match self.next() {
                    Some(Token::Str(s)) => text = Some(s),
                    other => {
                        return Err(SchemaError::ParseError(format!(
                            "expected string after TEXT, got {other:?}"
                        )))
                    }
                }
            } else if self.eat_ident("vector") {
                if vector.is_some() {
                    return Err(SchemaError::ParseError(
                        "duplicate VECTOR clause in SEARCH".to_string(),
                    ));
                }
                vector = Some(self.parse_vector_tokens("VECTOR")?);
            } else if self.eat_ident("regex") {
                if regex.is_some() {
                    return Err(SchemaError::ParseError(
                        "duplicate REGEX clause in SEARCH".to_string(),
                    ));
                }
                match self.next() {
                    Some(Token::Str(s)) => regex = Some(s),
                    other => {
                        return Err(SchemaError::ParseError(format!(
                            "expected string after REGEX, got {other:?}"
                        )))
                    }
                }
            } else if self.eat_ident("facet") {
                facets.push(self.parse_facet()?);
            } else if self.eat_ident("filter") {
                if filter.is_some() {
                    return Err(SchemaError::ParseError(
                        "duplicate FILTER clause in SEARCH".to_string(),
                    ));
                }
                filter = Some(self.parse_filter()?);
            } else if self.eat_ident("limit") {
                if limit.is_some() {
                    return Err(SchemaError::ParseError(
                        "duplicate LIMIT clause in SEARCH".to_string(),
                    ));
                }
                limit = Some(self.parse_usize("LIMIT")?);
            } else if self.eat_ident("hybrid") {
                if hybrid.is_some() {
                    return Err(SchemaError::ParseError(
                        "duplicate HYBRID clause in SEARCH".to_string(),
                    ));
                }
                if self.eat_ident("rrf") {
                    let k = if self.eat_ident("k") {
                        self.parse_f64("RRF k")?
                    } else {
                        60.0
                    };
                    hybrid = Some(HybridMethod::Rrf { k });
                } else if self.eat_ident("weighted") {
                    let vector_weight = self.parse_f64("vector weight")?;
                    let text_weight = self.parse_f64("text weight")?;
                    hybrid = Some(HybridMethod::Weighted {
                        vector_weight,
                        text_weight,
                    });
                } else {
                    return Err(SchemaError::ParseError(
                        "expected RRF or WEIGHTED after HYBRID".to_string(),
                    ));
                }
            } else {
                break;
            }
        }
        Ok(SearchStmt::Query {
            name,
            text,
            vector,
            regex,
            filter,
            facets,
            limit,
            hybrid,
        })
    }

    fn parse_stmt(&mut self) -> Result<SearchStmt, SchemaError> {
        match self.peek() {
            Some(Token::Ident(word)) => match word.as_str() {
                "create" => self.parse_create(),
                "drop" => self.parse_drop(),
                "show" => self.parse_show(),
                "search" => self.parse_search(),
                other => Err(SchemaError::ParseError(format!(
                    "unsupported search SQL statement starting with '{other}'"
                ))),
            },
            other => Err(SchemaError::ParseError(format!(
                "expected search SQL statement, got {other:?}"
            ))),
        }
    }
}

fn parse_metric(text: &str) -> Result<DistanceMetric, SchemaError> {
    match text.to_ascii_lowercase().as_str() {
        "cosine" => Ok(DistanceMetric::Cosine),
        "dot" => Ok(DistanceMetric::Dot),
        "l2" | "euclidean" => Ok(DistanceMetric::L2),
        other => Err(SchemaError::ParseError(format!(
            "unknown distance metric \"{other}\" (expected cosine, dot, or l2)"
        ))),
    }
}

fn metric_name(metric: DistanceMetric) -> &'static str {
    match metric {
        DistanceMetric::Cosine => "cosine",
        DistanceMetric::Dot => "dot",
        DistanceMetric::L2 => "l2",
    }
}

/// Parses a standalone metadata filter expression, e.g. `lang = 'en' AND price > 10`.
pub fn parse_filter_expression(input: &str) -> Result<Filter, SchemaError> {
    let tokens = lex(input)?;
    let mut parser = Parser::new(tokens);
    if parser.is_eof() {
        return Err(SchemaError::ParseError(
            "filter expression must not be empty".to_string(),
        ));
    }
    let filter = parser.parse_filter()?;
    if !parser.is_eof() {
        return Err(SchemaError::ParseError(format!(
            "unexpected trailing tokens in filter expression: {:?}",
            parser.peek()
        )));
    }
    Ok(filter)
}

fn value_to_doc_id(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Int(v) => v.to_string(),
        Value::Float(v) => {
            let norm = if *v == 0.0 { 0.0 } else { *v };
            format!("{norm}")
        }
        Value::Bool(v) => v.to_string(),
        Value::Text(v) => v.clone(),
        Value::Blob(bytes) => {
            let mut out = String::with_capacity(2 + bytes.len() * 2);
            out.push_str("0x");
            for b in bytes {
                out.push_str(&format!("{b:02x}"));
            }
            out
        }
        Value::Date(days) => format!("date:{days}"),
        Value::Timestamp(micros) => format!("timestamp:{micros}"),
        Value::Jsonb(value) => format!("jsonb:{}", value.to_json_string()),
        Value::TimestampTz(micros) => format!("timestamptz:{micros}"),
        Value::Uuid(bytes) => format!("uuid:{}", axion_schema::format_uuid(bytes)),
        Value::Array(items) => format!("array:{}", axion_schema::format_array(items)),
        Value::Inet(addr) => format!("inet:{}", axion_schema::format_inet(addr)),
    }
}

fn validate_binding<E: Environment>(
    engine: &TableEngine<E>,
    binding: &SearchBinding,
) -> Result<(), SchemaError> {
    let Some(table) = &binding.table else {
        return Ok(());
    };
    let schema = engine.get_table(table)?;
    if let Some(col) = &binding.text_column {
        let idx = schema
            .column_index(col)
            .ok_or_else(|| SchemaError::ColumnNotFound(col.clone()))?;
        if schema.columns[idx].col_type != ColumnType::Text {
            return Err(SchemaError::ParseError(format!(
                "TEXT column \"{col}\" on table \"{table}\" must have type TEXT"
            )));
        }
    }
    if let Some(col) = &binding.vector_column {
        let idx = schema
            .column_index(col)
            .ok_or_else(|| SchemaError::ColumnNotFound(col.clone()))?;
        if schema.columns[idx].col_type != ColumnType::Text {
            return Err(SchemaError::ParseError(format!(
                "VECTOR column \"{col}\" on table \"{table}\" must have type TEXT containing vectors like '[1.0, 0.0]'"
            )));
        }
    }
    for col in &binding.metadata_columns {
        if schema.column_index(col).is_none() {
            return Err(SchemaError::ColumnNotFound(col.clone()));
        }
    }
    Ok(())
}

struct BindingIndices {
    text_idx: Option<usize>,
    vector_idx: Option<usize>,
    metadata_indices: Vec<(String, usize)>,
}

fn binding_indices(
    schema: &TableSchema,
    binding: &SearchBinding,
) -> Result<BindingIndices, SchemaError> {
    let text_idx = binding
        .text_column
        .as_ref()
        .map(|col| {
            schema
                .column_index(col)
                .ok_or_else(|| SchemaError::ColumnNotFound(col.clone()))
        })
        .transpose()?;
    let vector_idx = binding
        .vector_column
        .as_ref()
        .map(|col| {
            schema
                .column_index(col)
                .ok_or_else(|| SchemaError::ColumnNotFound(col.clone()))
        })
        .transpose()?;
    let mut metadata_indices = Vec::new();
    for col in &binding.metadata_columns {
        let idx = schema
            .column_index(col)
            .ok_or_else(|| SchemaError::ColumnNotFound(col.clone()))?;
        metadata_indices.push((col.clone(), idx));
    }
    Ok(BindingIndices {
        text_idx,
        vector_idx,
        metadata_indices,
    })
}

fn row_document_id(schema: &TableSchema, row: &[Value]) -> Result<String, SchemaError> {
    let pk = row.get(schema.pk_idx).ok_or_else(|| {
        SchemaError::CorruptCatalog("row missing primary key".to_string())
    })?;
    Ok(value_to_doc_id(pk))
}

fn row_to_document(
    binding: &SearchBinding,
    schema: &TableSchema,
    indices: &BindingIndices,
    row: &[Value],
) -> Result<Document, SchemaError> {
    let id = row_document_id(schema, row)?;
    let text = match indices.text_idx {
        None => None,
        Some(idx) => match row.get(idx).unwrap_or(&Value::Null) {
            Value::Null => None,
            Value::Text(text) => Some(text.clone()),
            other => {
                return Err(SchemaError::ParseError(format!(
                    "row \"{id}\" TEXT column \"{}\" expected TEXT, got {other:?}",
                    binding.text_column.as_deref().unwrap_or("")
                )))
            }
        },
    };
    let vector = match indices.vector_idx {
        None => None,
        Some(idx) => match row.get(idx).unwrap_or(&Value::Null) {
            Value::Null => None,
            Value::Text(text) => Some(parse_vector_literal(text).map_err(|e| {
                SchemaError::ParseError(format!(
                    "row \"{id}\" VECTOR column \"{}\": {e}",
                    binding.vector_column.as_deref().unwrap_or("")
                ))
            })?),
            other => {
                return Err(SchemaError::ParseError(format!(
                    "row \"{id}\" VECTOR column \"{}\" expected TEXT, got {other:?}",
                    binding.vector_column.as_deref().unwrap_or("")
                )))
            }
        },
    };
    let mut attributes = BTreeMap::new();
    for (col, idx) in &indices.metadata_indices {
        attributes.insert(col.clone(), row.get(*idx).cloned().unwrap_or(Value::Null));
    }
    Ok(Document {
        id,
        text,
        vector,
        attributes,
    })
}

fn build_index_from_table<E: Environment>(
    engine: &TableEngine<E>,
    binding: &SearchBinding,
    config: &SearchIndexConfig,
) -> Result<SearchIndex, SchemaError> {
    let mut index = SearchIndex::new(config.clone()).map_err(map_search_error)?;
    let Some(table) = &binding.table else {
        return Ok(index);
    };
    let schema = engine.get_table(table)?;
    let indices = binding_indices(&schema, binding)?;
    let rows = engine.scan_table(table)?;
    for row in rows {
        let doc = row_to_document(binding, &schema, &indices, &row)?;
        index.upsert(doc).map_err(map_search_error)?;
    }
    Ok(index)
}

fn apply_change_events(
    binding: &SearchBinding,
    schema: &TableSchema,
    indices: &BindingIndices,
    index: &mut SearchIndex,
    events: &[ChangeEvent],
) -> Result<bool, SchemaError> {
    for event in events {
        match event.op {
            ChangeOp::Insert => {
                let Some(row) = &event.new_row else {
                    return Ok(false);
                };
                let doc = row_to_document(binding, schema, indices, row)?;
                index.upsert(doc).map_err(map_search_error)?;
            }
            ChangeOp::Update => {
                let (Some(old_row), Some(new_row)) = (&event.old_row, &event.new_row) else {
                    return Ok(false);
                };
                let old_id = row_document_id(schema, old_row)?;
                let doc = row_to_document(binding, schema, indices, new_row)?;
                if doc.id != old_id {
                    index.delete(&old_id);
                }
                index.upsert(doc).map_err(map_search_error)?;
            }
            ChangeOp::Delete => {
                let Some(row) = &event.old_row else {
                    return Ok(false);
                };
                let id = row_document_id(schema, row)?;
                index.delete(&id);
            }
        }
    }
    Ok(true)
}

/// Incrementally refreshes a table-bound search index using the CDC log, falling back
/// to a full rebuild when the cursor is missing or its history was pruned.
pub fn refresh_search_index<E: Environment>(
    engine: &mut TableEngine<E>,
    name: &str,
) -> Result<RefreshOutcome, SchemaError> {
    refresh_search_index_with(engine, name, false)
}

/// Forces a full rebuild of a table-bound search index and resets its CDC cursor.
pub fn rebuild_search_index<E: Environment>(
    engine: &mut TableEngine<E>,
    name: &str,
) -> Result<RefreshOutcome, SchemaError> {
    refresh_search_index_with(engine, name, true)
}

fn refresh_search_index_with<E: Environment>(
    engine: &mut TableEngine<E>,
    name: &str,
    force_full: bool,
) -> Result<RefreshOutcome, SchemaError> {
    let (binding, mut index) = load_stored(engine, name)?
        .ok_or_else(|| SchemaError::IndexNotFound(name.to_string()))?;
    let Some(table) = binding.table.clone() else {
        return Err(SchemaError::ParseError(format!(
            "search index \"{name}\" is not bound to a table and cannot be refreshed"
        )));
    };
    validate_binding(engine, &binding)?;
    let schema = engine.get_table(&table)?;

    if !force_full {
        if let Some(cursor) = binding.cdc_cursor {
            match engine.changes_since(Some(&table), Some(cursor), None) {
                Ok(batch) => {
                    let indices = binding_indices(&schema, &binding)?;
                    if apply_change_events(
                        &binding,
                        &schema,
                        &indices,
                        &mut index,
                        &batch.events,
                    )? {
                        let next_cursor = batch.next_cursor.max(cursor);
                        if next_cursor != cursor || !batch.events.is_empty() {
                            let mut stored_binding = binding;
                            stored_binding.cdc_cursor = Some(next_cursor);
                            store_index(engine, name, &stored_binding, &index)?;
                        }
                        return Ok(RefreshOutcome {
                            applied_events: batch.events.len(),
                            full_rebuild: false,
                        });
                    }
                }
                Err(SchemaError::ChangeCursorExpired { .. }) => {}
                Err(err) => return Err(err),
            }
        }
    }

    let config = index.config().clone();
    let rebuilt = build_index_from_table(engine, &binding, &config)?;
    let cursor = engine.cdc_current_cursor()?;
    let mut stored_binding = binding;
    stored_binding.cdc_cursor = Some(cursor);
    store_index(engine, name, &stored_binding, &rebuilt)?;
    Ok(RefreshOutcome {
        applied_events: 0,
        full_rebuild: true,
    })
}

fn rls_allowed_ids<E: Environment>(
    engine: &TableEngine<E>,
    binding: &SearchBinding,
    row_filters: &[RowFilter],
) -> Result<Option<BTreeSet<String>>, SchemaError> {
    let Some(table) = &binding.table else {
        return Ok(None);
    };
    let active: Vec<&RowFilter> = row_filters
        .iter()
        .filter(|filter| &filter.table == table)
        .collect();
    if active.is_empty() {
        return Ok(None);
    }
    let schema = engine.get_table(table)?;
    let mut column_indices = Vec::with_capacity(active.len());
    for filter in &active {
        let idx = schema
            .column_index(&filter.column)
            .ok_or_else(|| SchemaError::ColumnNotFound(filter.column.clone()))?;
        column_indices.push((idx, &filter.value));
    }
    let mut allowed = BTreeSet::new();
    for row in engine.scan_table(table)? {
        let matches = column_indices.iter().all(|(idx, expected)| {
            row.get(*idx)
                .is_some_and(|value| cmp_value(value, expected) == std::cmp::Ordering::Equal)
        });
        if matches {
            if let Some(pk) = row.get(schema.pk_idx) {
                allowed.insert(value_to_doc_id(pk));
            }
        }
    }
    Ok(Some(allowed))
}

fn execute_stmt<E: Environment>(
    engine: &mut TableEngine<E>,
    stmt: SearchStmt,
    row_filters: &[RowFilter],
) -> Result<QueryResult, SchemaError> {
    match stmt {
        SearchStmt::Create {
            name,
            if_not_exists,
            binding,
            config,
        } => {
            if load_stored(engine, &name)?.is_some() {
                if if_not_exists {
                    return Ok(QueryResult::Command {
                        tag: "CREATE SEARCH INDEX".to_string(),
                    });
                }
                return Err(SchemaError::IndexAlreadyExists(name));
            }
            validate_binding(engine, &binding)?;
            let index = build_index_from_table(engine, &binding, &config)?;
            let mut binding = binding;
            binding.cdc_cursor = if binding.table.is_some() {
                Some(engine.cdc_current_cursor()?)
            } else {
                None
            };
            store_index(engine, &name, &binding, &index)?;
            Ok(QueryResult::Command {
                tag: "CREATE SEARCH INDEX".to_string(),
            })
        }
        SearchStmt::Drop { name, if_exists } => {
            if load_stored(engine, &name)?.is_none() {
                if if_exists {
                    return Ok(QueryResult::Command {
                        tag: "DROP SEARCH INDEX".to_string(),
                    });
                }
                return Err(SchemaError::IndexNotFound(name));
            }
            engine.store_mut().delete(&search_key(&name))?;
            engine.store_mut().flush()?;
            Ok(QueryResult::Command {
                tag: "DROP SEARCH INDEX".to_string(),
            })
        }
        SearchStmt::ShowIndexes => {
            let pairs = engine.store().scan(SEARCH_KEY_PREFIX, SEARCH_KEY_END)?;
            let mut rows = Vec::with_capacity(pairs.len());
            for (key, bytes) in pairs {
                let name = search_name_from_key(&key)?;
                let (binding, index) = decode_stored(&bytes)?;
                rows.push(vec![
                    Value::Text(name),
                    binding.table.map(Value::Text).unwrap_or(Value::Null),
                    Value::Int(index.len() as i64),
                    Value::Text(metric_name(index.config().metric).to_string()),
                ]);
            }
            Ok(QueryResult::Rows {
                columns: vec![
                    ("index_name".to_string(), ColumnType::Text),
                    ("table_name".to_string(), ColumnType::Text),
                    ("documents".to_string(), ColumnType::Int),
                    ("metric".to_string(), ColumnType::Text),
                ],
                rows,
                plan: ScanPlan::Literal,
            })
        }
        SearchStmt::Refresh { name, full } => {
            refresh_search_index_with(engine, &name, full)?;
            Ok(QueryResult::Command {
                tag: "SEARCH REFRESH".to_string(),
            })
        }
        SearchStmt::Query {
            name,
            text,
            vector,
            regex,
            filter,
            facets,
            limit,
            hybrid,
        } => {
            let (mut binding, mut index) = load_stored(engine, &name)?
                .ok_or_else(|| SchemaError::IndexNotFound(name.clone()))?;
            if binding.auto_refresh && binding.table.is_some() {
                refresh_search_index(engine, &name)?;
                let (reloaded_binding, reloaded_index) = load_stored(engine, &name)?
                    .ok_or_else(|| SchemaError::IndexNotFound(name.clone()))?;
                binding = reloaded_binding;
                index = reloaded_index;
            }
            let limit = limit.unwrap_or(10);

            if !facets.is_empty() {
                if text.is_some() || vector.is_some() || regex.is_some() || hybrid.is_some() {
                    return Err(SchemaError::ParseError(
                        "FACET queries support only FILTER clauses, not TEXT, VECTOR, REGEX, or HYBRID"
                            .to_string(),
                    ));
                }
                let allowed = rls_allowed_ids(engine, &binding, row_filters)?;
                let results = index
                    .facets_scoped(filter.as_ref(), allowed.as_ref(), &facets)
                    .map_err(map_search_error)?;
                let mut rows = Vec::new();
                for (request, result) in facets.iter().zip(results) {
                    let label = match request {
                        FacetRequest::Terms { .. } => format!("terms:{}", result.column),
                        FacetRequest::Range { .. } => format!("range:{}", result.column),
                    };
                    for bucket in result.buckets {
                        rows.push(vec![
                            Value::Text(label.clone()),
                            Value::Text(value_to_doc_id(&bucket.key)),
                            Value::Int(bucket.count as i64),
                        ]);
                    }
                }
                return Ok(QueryResult::Rows {
                    columns: vec![
                        ("facet".to_string(), ColumnType::Text),
                        ("bucket".to_string(), ColumnType::Text),
                        ("count".to_string(), ColumnType::Int),
                    ],
                    rows,
                    plan: ScanPlan::FullTableScan,
                });
            }

            if let Some(pattern) = regex {
                if text.is_some() || vector.is_some() || hybrid.is_some() {
                    return Err(SchemaError::ParseError(
                        "REGEX cannot be combined with TEXT, VECTOR, or HYBRID in SEARCH"
                            .to_string(),
                    ));
                }
                let allowed = rls_allowed_ids(engine, &binding, row_filters)?;
                let fetch_limit = if allowed.is_some() {
                    index.len()
                } else {
                    limit
                };
                let mut query = RegexQuery::new(pattern)
                    .case_insensitive(true)
                    .limit(fetch_limit);
                query.filter = filter;
                let mut hits = index.search_regex(&query).map_err(map_search_error)?;
                if let Some(allowed) = allowed {
                    hits.retain(|hit| allowed.contains(&hit.id));
                }
                hits.truncate(limit);
                let mut rows = Vec::with_capacity(hits.len());
                for hit in hits {
                    let doc_text = index
                        .document(&hit.id)
                        .and_then(|doc| doc.text.clone())
                        .map(Value::Text)
                        .unwrap_or(Value::Null);
                    rows.push(vec![
                        Value::Text(hit.id),
                        Value::Float(hit.score),
                        hit.vector_score.map(Value::Float).unwrap_or(Value::Null),
                        hit.text_score.map(Value::Float).unwrap_or(Value::Null),
                        doc_text,
                    ]);
                }
                return Ok(QueryResult::Rows {
                    columns: vec![
                        ("id".to_string(), ColumnType::Text),
                        ("score".to_string(), ColumnType::Float),
                        ("vector_score".to_string(), ColumnType::Float),
                        ("text_score".to_string(), ColumnType::Float),
                        ("text".to_string(), ColumnType::Text),
                    ],
                    rows,
                    plan: ScanPlan::FullTableScan,
                });
            }

            if text.is_none() && vector.is_none() {
                return Err(SchemaError::ParseError(
                    "SEARCH query requires a TEXT or VECTOR clause".to_string(),
                ));
            }
            let allowed = rls_allowed_ids(engine, &binding, row_filters)?;
            let fetch_limit = if allowed.is_some() {
                index.len()
            } else {
                limit
            };
            let mut query = SearchQuery::new();
            query.text = text;
            query.vector = vector;
            query.filter = filter;
            query.limit = fetch_limit;
            if let Some(hybrid) = hybrid {
                query.hybrid = hybrid;
            }
            let mut hits = index.search(&query).map_err(map_search_error)?;
            if let Some(allowed) = allowed {
                hits.retain(|hit| allowed.contains(&hit.id));
            }
            hits.truncate(limit);
            let mut rows = Vec::with_capacity(hits.len());
            for hit in hits {
                let doc_text = index
                    .document(&hit.id)
                    .and_then(|doc| doc.text.clone())
                    .map(Value::Text)
                    .unwrap_or(Value::Null);
                rows.push(vec![
                    Value::Text(hit.id),
                    Value::Float(hit.score),
                    hit.vector_score.map(Value::Float).unwrap_or(Value::Null),
                    hit.text_score.map(Value::Float).unwrap_or(Value::Null),
                    doc_text,
                ]);
            }
            Ok(QueryResult::Rows {
                columns: vec![
                    ("id".to_string(), ColumnType::Text),
                    ("score".to_string(), ColumnType::Float),
                    ("vector_score".to_string(), ColumnType::Float),
                    ("text_score".to_string(), ColumnType::Float),
                    ("text".to_string(), ColumnType::Text),
                ],
                rows,
                plan: ScanPlan::FullTableScan,
            })
        }
    }
}

/// Executes one or more search-management/query statements against the shared engine store.
pub fn execute_search_sql<E: Environment>(
    engine: &mut TableEngine<E>,
    sql: &str,
    row_filters: &[RowFilter],
) -> Result<Vec<QueryResult>, SchemaError> {
    let tokens = lex(sql)?;
    let mut parser = Parser::new(tokens);
    let mut results = Vec::new();
    loop {
        while matches!(parser.peek(), Some(Token::Semicolon)) {
            parser.pos += 1;
        }
        if parser.is_eof() {
            break;
        }
        let stmt = parser.parse_stmt()?;
        results.push(execute_stmt(engine, stmt, row_filters)?);
        if matches!(parser.peek(), Some(Token::Semicolon)) {
            parser.pos += 1;
        } else if !parser.is_eof() {
            return Err(SchemaError::ParseError(format!(
                "expected ';' between search statements, got {:?}",
                parser.peek()
            )));
        }
    }
    if results.is_empty() {
        return Err(SchemaError::ParseError(
            "empty search SQL statement".to_string(),
        ));
    }
    Ok(results)
}
