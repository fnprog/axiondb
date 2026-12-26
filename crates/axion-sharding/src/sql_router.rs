//! Deterministic SQL shard router over shard-local `TableEngine`s with a durable
//! cross-shard two-phase-commit coordinator.
//!
//! Supported SQL subset (anything else fails closed with [`RouterError::Unsupported`]):
//! - `CREATE TABLE ...` / `DROP TABLE ...` (broadcast to every shard)
//! - PK-keyed `INSERT INTO t [(cols...)] VALUES (...)[, (...)]` (rows partitioned by
//!   CRC32C of the order-preserving encoded primary-key value; multi-row inserts
//!   spanning shards use a 2PC transaction)
//! - PK-keyed `UPDATE ... WHERE pk = literal [AND ...]` / `DELETE ... WHERE pk = literal [AND ...]`
//! - `SELECT <list> FROM t [WHERE ...] [GROUP BY cols] [ORDER BY cols] [LIMIT n] [OFFSET n]`
//!   with exact `WHERE pk = literal` point routing, or scatter/gather merge for plain
//!   row selects and `COUNT`/`SUM`/`MIN`/`MAX`/`AVG` aggregate selects (grouped or global)
//! - `ORDER BY` only supports projected column names/aliases or positional ordinals in
//!   scatter mode; joins, CTEs, subqueries, set operations, HAVING, DISTINCT aggregate,
//!   expressions over aggregates, and non-PK DML predicates are unsupported.
//!
//! Cross-shard transactions persist durable prepare/commit intents in a dedicated
//! coordinator `Environment`. Marker rows in the reserved `__axion_sql_txn_applied`
//! table make recovery idempotent: a committed shard is recognized by its marker and
//! replay skips it, while an uncommitted prepared transaction is lost on crash and
//! aborted by recovery.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use axion_hal::{crc32c, Environment, FaultConfig, IoError, IoResult, OsEnv, SimEnv, StorageFile};
use axion_schema::codec::encode_key_value;
use axion_schema::{
    cmp_value, ColumnType, QueryResult, ScanPlan, SchemaError, TableEngine, TableSchema, Value,
};

use crate::control::{IntentStatus, RemoteCoordinator};
use crate::routing::RoutingTable;
use crate::shard_replica::ShardReplication;

pub const TXN_MARKER_TABLE: &str = "__axion_sql_txn_applied";
const INTENT_MAGIC: u32 = 0x4158_5351; // "AXSQ"
const INTENT_VERSION: u32 = 1;
const INTENT_PREFIX: &str = "sql_txn_";
const INTENT_SUFFIX: &str = ".bin";
const COORD_META_PATH: &str = "sql_coordinator_meta.bin";
const COORD_META_MAGIC: u32 = 0x4158_4351; // "AXCQ"
pub(crate) const SQL_RESHARD_STATE_PATH: &str = "sql_reshard_state.bin";
pub(crate) const SQL_RESHARD_STATE_MAGIC: u32 = 0x4158_5352; // "AXSR"
pub(crate) const SQL_RESHARD_STATE_VERSION: u32 = 1;
const MAX_IO_RETRIES: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouterError {
    Sql(String),
    Unsupported(String),
    Conflict(String),
    TxnNotFound(u64),
    CorruptIntent(String),
    SimulatedCrash,
}

impl fmt::Display for RouterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RouterError::Sql(msg) => write!(f, "SQL router error: {msg}"),
            RouterError::Unsupported(msg) => {
                write!(f, "unsupported SQL router statement: {msg}")
            }
            RouterError::Conflict(msg) => write!(f, "SQL router conflict: {msg}"),
            RouterError::TxnNotFound(id) => write!(f, "SQL router transaction {id} not found"),
            RouterError::CorruptIntent(msg) => {
                write!(f, "corrupt SQL transaction intent: {msg}")
            }
            RouterError::SimulatedCrash => write!(f, "simulated coordinator/shard crash"),
        }
    }
}

impl std::error::Error for RouterError {}

impl From<SchemaError> for RouterError {
    fn from(err: SchemaError) -> Self {
        RouterError::Sql(err.to_string())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlTxnOutcome {
    pub txn_id: u64,
    pub shards: Vec<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RecoveryReport {
    pub committed: Vec<u64>,
    pub aborted: Vec<u64>,
}

/// Deterministic fault/crash points for transaction tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnFault {
    /// Crash after persisting the Preparing intent, before preparing any shard.
    CrashAfterPrepareIntent,
    /// Crash after `k` shards have been prepared (rolled back on recovery).
    CrashAfterPartialPrepare(usize),
    /// Crash after all shards are prepared, before the commit decision is durable.
    CrashAfterPrepareBeforeDecision,
    /// Crash after the durable Commit decision, before any shard commits.
    CrashAfterDecisionBeforeCommit,
    /// Crash after `k` shards have committed (recovery completes the rest idempotently).
    CrashAfterShardCommit(usize),
    /// Deterministically fail preparation on the given shard (aborts/rolls back all).
    FailPrepareShard(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TxnStatus {
    Preparing,
    Commit,
    Abort,
}

impl TxnStatus {
    fn tag(self) -> u8 {
        match self {
            TxnStatus::Preparing => 0,
            TxnStatus::Commit => 1,
            TxnStatus::Abort => 2,
        }
    }

    fn from_tag(tag: u8) -> Result<Self, String> {
        match tag {
            0 => Ok(TxnStatus::Preparing),
            1 => Ok(TxnStatus::Commit),
            2 => Ok(TxnStatus::Abort),
            other => Err(format!("unknown transaction intent status {other}")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CoordinatorTxn {
    txn_id: u64,
    status: TxnStatus,
    shard_ops: BTreeMap<usize, Vec<String>>,
}

impl CoordinatorTxn {
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&INTENT_MAGIC.to_le_bytes());
        out.extend_from_slice(&INTENT_VERSION.to_le_bytes());
        out.extend_from_slice(&self.txn_id.to_le_bytes());
        out.push(self.status.tag());
        out.extend_from_slice(&(self.shard_ops.len() as u32).to_le_bytes());
        for (&shard, ops) in &self.shard_ops {
            out.extend_from_slice(&(shard as u32).to_le_bytes());
            out.extend_from_slice(&(ops.len() as u32).to_le_bytes());
            for op in ops {
                push_len_bytes(&mut out, op.as_bytes());
            }
        }
        let crc = crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    fn decode(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() < 4 + 4 + 8 + 1 + 4 + 4 {
            return Err("transaction intent too small".to_string());
        }
        let body_len = bytes.len() - 4;
        let stored_crc = u32::from_le_bytes(bytes[body_len..].try_into().unwrap());
        if crc32c(&bytes[..body_len]) != stored_crc {
            return Err("transaction intent CRC32C mismatch".to_string());
        }
        let mut pos = 0usize;
        let magic = read_u32(bytes, &mut pos)?;
        if magic != INTENT_MAGIC {
            return Err("invalid transaction intent magic".to_string());
        }
        let version = read_u32(bytes, &mut pos)?;
        if version != INTENT_VERSION {
            return Err(format!("unsupported transaction intent version {version}"));
        }
        let txn_id = read_u64(bytes, &mut pos)?;
        let status = TxnStatus::from_tag(read_u8(bytes, &mut pos)?)?;
        let shard_count = read_u32(bytes, &mut pos)? as usize;
        if shard_count > 1_000_000 {
            return Err("invalid transaction intent shard count".to_string());
        }
        let mut shard_ops = BTreeMap::new();
        for _ in 0..shard_count {
            let shard = read_u32(bytes, &mut pos)? as usize;
            let op_count = read_u32(bytes, &mut pos)? as usize;
            if op_count > 1_000_000 {
                return Err("invalid transaction intent operation count".to_string());
            }
            let mut ops = Vec::with_capacity(op_count.min(1024));
            for _ in 0..op_count {
                let raw = read_len_bytes(bytes, &mut pos)?;
                let sql = String::from_utf8(raw)
                    .map_err(|_| "invalid UTF-8 in transaction intent".to_string())?;
                ops.push(sql);
            }
            if shard_ops.insert(shard, ops).is_some() {
                return Err("duplicate shard in transaction intent".to_string());
            }
        }
        if pos != body_len {
            return Err("trailing bytes in transaction intent".to_string());
        }
        Ok(Self {
            txn_id,
            status,
            shard_ops,
        })
    }
}

fn push_len_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

fn read_u8(bytes: &[u8], pos: &mut usize) -> Result<u8, String> {
    if *pos >= bytes.len() {
        return Err("truncated transaction intent".to_string());
    }
    let value = bytes[*pos];
    *pos += 1;
    Ok(value)
}

fn read_u32(bytes: &[u8], pos: &mut usize) -> Result<u32, String> {
    let end = pos
        .checked_add(4)
        .ok_or_else(|| "intent read overflow".to_string())?;
    if end > bytes.len() {
        return Err("truncated transaction intent".to_string());
    }
    let value = u32::from_le_bytes(bytes[*pos..end].try_into().unwrap());
    *pos = end;
    Ok(value)
}

fn read_u64(bytes: &[u8], pos: &mut usize) -> Result<u64, String> {
    let end = pos
        .checked_add(8)
        .ok_or_else(|| "intent read overflow".to_string())?;
    if end > bytes.len() {
        return Err("truncated transaction intent".to_string());
    }
    let value = u64::from_le_bytes(bytes[*pos..end].try_into().unwrap());
    *pos = end;
    Ok(value)
}

fn read_len_bytes(bytes: &[u8], pos: &mut usize) -> Result<Vec<u8>, String> {
    let len = read_u32(bytes, pos)? as usize;
    let end = pos
        .checked_add(len)
        .ok_or_else(|| "intent read overflow".to_string())?;
    if end > bytes.len() {
        return Err("truncated transaction intent".to_string());
    }
    let value = bytes[*pos..end].to_vec();
    *pos = end;
    Ok(value)
}

fn retry_interrupted<T, F: FnMut() -> IoResult<T>>(mut f: F) -> IoResult<T> {
    for _ in 0..MAX_IO_RETRIES {
        match f() {
            Err(IoError::Interrupted) => continue,
            other => return other,
        }
    }
    Err(IoError::Interrupted)
}

pub(crate) fn read_env_file<E: Environment>(env: &mut E, path: &str) -> IoResult<Vec<u8>> {
    if !env.file_exists(path) {
        return Err(IoError::NotFound);
    }
    retry_interrupted(|| {
        let file = env.open_file(path)?;
        let len = file.len()?;
        let len_usize = usize::try_from(len)
            .map_err(|_| IoError::InvalidInput("state file too large".to_string()))?;
        let mut bytes = vec![0u8; len_usize];
        if len_usize > 0 {
            file.read_exact_at(0, &mut bytes)?;
        }
        Ok(bytes)
    })
}

fn write_env_file_atomic<E: Environment>(env: &mut E, path: &str, bytes: &[u8]) -> IoResult<()> {
    let tmp = format!("{path}.tmp");
    retry_interrupted(|| {
        {
            let mut file = env.open_file(&tmp)?;
            file.set_len(0)?;
            file.write_all_at(0, bytes)?;
            file.sync_all()?;
        }
        match retry_interrupted(|| env.rename_file(&tmp, path)) {
            Err(IoError::NotFound) if env.file_exists(path) && !env.file_exists(&tmp) => Ok(()),
            other => other,
        }
    })
}

fn remove_env_file<E: Environment>(env: &mut E, path: &str) -> IoResult<()> {
    if !env.file_exists(path) {
        return Ok(());
    }
    retry_interrupted(|| env.remove_file(path))
}

fn intent_path(txn_id: u64) -> String {
    format!("{INTENT_PREFIX}{txn_id:020}{INTENT_SUFFIX}")
}

fn schema_err(err: RouterError, ctx: &str) -> RouterError {
    match err {
        RouterError::Sql(msg) => RouterError::Sql(format!("{ctx}: {msg}")),
        other => other,
    }
}

// ---------------------------------------------------------------------------
// SQL subset tokenizer/parser
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
enum TokKind {
    Word(String),
    Quoted(String),
    Str(String),
    Number(String),
    Sym(String),
}

#[derive(Debug, Clone)]
struct Token {
    kind: TokKind,
    start: usize,
    end: usize,
}

impl Token {
    fn is_word(&self, expected: &str) -> bool {
        matches!(&self.kind, TokKind::Word(w) if w.eq_ignore_ascii_case(expected))
    }

    fn word(&self) -> Option<&str> {
        match &self.kind {
            TokKind::Word(w) => Some(w.as_str()),
            _ => None,
        }
    }

    fn identifier(&self) -> Option<&str> {
        match &self.kind {
            TokKind::Word(w) | TokKind::Quoted(w) => Some(w.as_str()),
            _ => None,
        }
    }

    fn is_sym(&self, expected: &str) -> bool {
        matches!(&self.kind, TokKind::Sym(s) if s == expected)
    }
}

fn tokenize(sql: &str) -> Result<Vec<Token>, RouterError> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'\'' {
            let start = i;
            i += 1;
            let mut out = String::new();
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        out.push('\'');
                        i += 2;
                        continue;
                    }
                    i += 1;
                    closed = true;
                    break;
                }
                let ch = sql[i..].chars().next().ok_or_else(|| {
                    RouterError::Unsupported("invalid UTF-8 in SQL string".to_string())
                })?;
                out.push(ch);
                i += ch.len_utf8();
            }
            if !closed {
                return Err(RouterError::Unsupported(
                    "unterminated SQL string literal".to_string(),
                ));
            }
            tokens.push(Token {
                kind: TokKind::Str(out),
                start,
                end: i,
            });
            continue;
        }
        if b.is_ascii_digit() {
            let start = i;
            let mut seen_dot = false;
            while i < bytes.len() && (bytes[i].is_ascii_digit() || (!seen_dot && bytes[i] == b'.'))
            {
                if bytes[i] == b'.' {
                    seen_dot = true;
                }
                i += 1;
            }
            if i < bytes.len() && (bytes[i] == b'e' || bytes[i] == b'E') {
                i += 1;
                if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
                    i += 1;
                }
                let exp_start = i;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                if i == exp_start {
                    return Err(RouterError::Unsupported(
                        "malformed numeric literal".to_string(),
                    ));
                }
            }
            tokens.push(Token {
                kind: TokKind::Number(sql[start..i].to_string()),
                start,
                end: i,
            });
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            i += 1;
            while i < bytes.len()
                && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'$')
            {
                i += 1;
            }
            tokens.push(Token {
                kind: TokKind::Word(sql[start..i].to_string()),
                start,
                end: i,
            });
            continue;
        }
        if b == b'"' {
            let start = i;
            i += 1;
            let mut out = String::new();
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'"' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                        out.push('"');
                        i += 2;
                        continue;
                    }
                    i += 1;
                    closed = true;
                    break;
                }
                let ch = sql[i..].chars().next().ok_or_else(|| {
                    RouterError::Unsupported("invalid UTF-8 in quoted identifier".to_string())
                })?;
                out.push(ch);
                i += ch.len_utf8();
            }
            if !closed {
                return Err(RouterError::Unsupported(
                    "unterminated quoted identifier".to_string(),
                ));
            }
            if out.is_empty() {
                return Err(RouterError::Unsupported(
                    "zero-length delimited identifier".to_string(),
                ));
            }
            tokens.push(Token {
                kind: TokKind::Quoted(out),
                start,
                end: i,
            });
            continue;
        }
        let two = if i + 1 < bytes.len() {
            &sql[i..i + 2]
        } else {
            ""
        };
        if matches!(two, "<=" | ">=" | "<>" | "!=") {
            tokens.push(Token {
                kind: TokKind::Sym(two.to_string()),
                start: i,
                end: i + 2,
            });
            i += 2;
            continue;
        }
        if matches!(
            b,
            b'(' | b')' | b',' | b'*' | b'=' | b'<' | b'>' | b'.' | b'+' | b'-'
        ) {
            let start = i;
            i += 1;
            tokens.push(Token {
                kind: TokKind::Sym((b as char).to_string()),
                start,
                end: i,
            });
            continue;
        }
        return Err(RouterError::Unsupported(format!(
            "unexpected character '{}' in SQL",
            b as char
        )));
    }
    Ok(tokens)
}

fn token_raw<'a>(sql: &'a str, tokens: &[Token], start: usize, end: usize) -> &'a str {
    if start >= end || start >= tokens.len() {
        return "";
    }
    let end = end.min(tokens.len());
    sql[tokens[start].start..tokens[end - 1].end].trim()
}

fn parse_literal(tokens: &[Token], idx: usize) -> Result<(Value, usize), RouterError> {
    let Some(tok) = tokens.get(idx) else {
        return Err(RouterError::Unsupported(
            "missing literal value".to_string(),
        ));
    };
    match &tok.kind {
        TokKind::Str(s) => Ok((Value::Text(s.clone()), idx + 1)),
        TokKind::Number(n) => {
            if !n.contains('.') && !n.contains('e') && !n.contains('E') {
                let v = n
                    .parse::<i64>()
                    .map_err(|_| RouterError::Unsupported(format!("invalid integer {n}")))?;
                Ok((Value::Int(v), idx + 1))
            } else {
                let v = n
                    .parse::<f64>()
                    .map_err(|_| RouterError::Unsupported(format!("invalid number {n}")))?;
                Ok((Value::Float(v), idx + 1))
            }
        }
        TokKind::Sym(s) if s == "-" => {
            let (value, next) = parse_literal(tokens, idx + 1)?;
            match value {
                Value::Int(v) => Ok((Value::Int(-v), next)),
                Value::Float(v) => Ok((Value::Float(-v), next)),
                _ => Err(RouterError::Unsupported(
                    "unary minus is only supported on numeric literals".to_string(),
                )),
            }
        }
        TokKind::Word(w) if w.eq_ignore_ascii_case("NULL") => Ok((Value::Null, idx + 1)),
        TokKind::Word(w) if w.eq_ignore_ascii_case("TRUE") => Ok((Value::Bool(true), idx + 1)),
        TokKind::Word(w) if w.eq_ignore_ascii_case("FALSE") => Ok((Value::Bool(false), idx + 1)),
        _ => Err(RouterError::Unsupported(
            "expected a simple literal (number, string, boolean, NULL)".to_string(),
        )),
    }
}

fn sql_literal(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Int(v) => v.to_string(),
        Value::Float(v) => format!("{v:?}"),
        Value::Bool(v) => {
            if *v {
                "TRUE".to_string()
            } else {
                "FALSE".to_string()
            }
        }
        Value::Text(s) => format!("'{}'", s.replace('\'', "''")),
        other => format!("{other:?}"),
    }
}

fn split_top_level_tokens(tokens: &[Token], sep: &str) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut depth = 0usize;
    for (i, tok) in tokens.iter().enumerate() {
        if tok.is_sym("(") {
            depth += 1;
        } else if tok.is_sym(")") {
            depth = depth.saturating_sub(1);
        } else if depth == 0 && tok.is_sym(sep) {
            out.push((start, i));
            start = i + 1;
        }
    }
    out.push((start, tokens.len()));
    out
}

fn unqualify_column(name: &str) -> String {
    name.rsplit('.').next().unwrap_or(name).to_string()
}

fn parse_column_ref(tokens: &[Token]) -> Option<String> {
    match tokens {
        [tok] => match &tok.kind {
            TokKind::Word(w) => Some(unqualify_column(w)),
            TokKind::Quoted(q) => Some(q.clone()),
            _ => None,
        },
        [a, dot, b] if a.identifier().is_some() && dot.is_sym(".") && b.identifier().is_some() => {
            Some(b.identifier().unwrap().to_string())
        }
        _ => None,
    }
}

fn is_select_clause_keyword(tokens: &[Token], idx: usize) -> Option<(&'static str, usize)> {
    let tok = &tokens[idx];
    if tok.is_word("WHERE") {
        return Some(("WHERE", idx + 1));
    }
    if tok.is_word("HAVING") {
        return Some(("HAVING", idx + 1));
    }
    if tok.is_word("LIMIT") {
        return Some(("LIMIT", idx + 1));
    }
    if tok.is_word("OFFSET") {
        return Some(("OFFSET", idx + 1));
    }
    if tok.is_word("GROUP") {
        if tokens.get(idx + 1).map_or(false, |t| t.is_word("BY")) {
            return Some(("GROUP BY", idx + 2));
        }
    }
    if tok.is_word("ORDER") {
        if tokens.get(idx + 1).map_or(false, |t| t.is_word("BY")) {
            return Some(("ORDER BY", idx + 2));
        }
    }
    None
}

struct ParsedSelect {
    table: String,
    select_list: String,
    where_clause: Option<String>,
    group_by: Option<String>,
    having: Option<String>,
    order_by: Option<String>,
    limit: Option<usize>,
    offset: Option<usize>,
    distinct: bool,
}

fn parse_select(sql: &str) -> Result<ParsedSelect, RouterError> {
    let tokens = tokenize(sql)?;
    if tokens.is_empty() || !tokens[0].is_word("SELECT") {
        return Err(RouterError::Unsupported("expected SELECT".to_string()));
    }
    let mut depth = 0usize;
    let mut from_idx = None;
    for (i, tok) in tokens.iter().enumerate().skip(1) {
        if tok.is_sym("(") {
            depth += 1;
        } else if tok.is_sym(")") {
            depth = depth.saturating_sub(1);
        } else if depth == 0 && tok.is_word("FROM") {
            from_idx = Some(i);
            break;
        }
    }
    let from_idx = from_idx.ok_or_else(|| {
        RouterError::Unsupported("SELECT without FROM is unsupported".to_string())
    })?;
    let table_tok = tokens
        .get(from_idx + 1)
        .ok_or_else(|| RouterError::Unsupported("SELECT missing table name".to_string()))?;
    let table = table_tok
        .identifier()
        .ok_or_else(|| RouterError::Unsupported("SELECT table must be an identifier".to_string()))?
        .to_string();
    let select_tokens = &tokens[1..from_idx];
    let distinct = select_tokens
        .first()
        .map_or(false, |t| t.is_word("DISTINCT"));
    if select_tokens.iter().any(|t| t.is_word("TOP")) {
        return Err(RouterError::Unsupported("TOP is unsupported".to_string()));
    }
    if distinct && select_tokens.iter().skip(1).any(|t| t.is_word("DISTINCT")) {
        return Err(RouterError::Unsupported(
            "DISTINCT ON is unsupported".to_string(),
        ));
    }
    let select_list_start = if distinct { 2 } else { 1 };
    let select_list = token_raw(sql, &tokens, select_list_start, from_idx).to_string();

    let mut clauses: BTreeMap<&'static str, (usize, usize)> = BTreeMap::new();
    let mut current: Option<(&'static str, usize)> = None;
    let mut depth = 0usize;
    let mut i = from_idx + 2;
    while i < tokens.len() {
        let tok = &tokens[i];
        if tok.is_sym("(") {
            depth += 1;
            i += 1;
            continue;
        }
        if tok.is_sym(")") {
            if depth == 0 {
                return Err(RouterError::Unsupported(
                    "unbalanced ')' in SELECT".to_string(),
                ));
            }
            depth -= 1;
            i += 1;
            continue;
        }
        if depth == 0 {
            if let Some((name, next_idx)) = is_select_clause_keyword(&tokens, i) {
                if let Some((prev_name, content_start)) = current.take() {
                    clauses.insert(prev_name, (content_start, i));
                }
                if clauses.contains_key(name) || current.is_some() {
                    return Err(RouterError::Unsupported(format!("duplicate {name} clause")));
                }
                current = Some((name, next_idx));
                i = next_idx;
                continue;
            }
            if current.is_none() {
                return Err(RouterError::Unsupported(format!(
                    "unexpected token `{}` after FROM table (joins/aliases are unsupported)",
                    token_raw(sql, &tokens, i, i + 1)
                )));
            }
        }
        i += 1;
    }
    if let Some((name, content_start)) = current {
        clauses.insert(name, (content_start, tokens.len()));
    }

    let clause_raw = |name: &str| -> Option<String> {
        clauses.get(name).and_then(|&(start, end)| {
            let raw = token_raw(sql, &tokens, start, end);
            if raw.is_empty() {
                None
            } else {
                Some(raw.to_string())
            }
        })
    };
    let where_clause = clause_raw("WHERE");
    if clauses.contains_key("WHERE") && where_clause.is_none() {
        return Err(RouterError::Unsupported("empty WHERE clause".to_string()));
    }
    let group_by = clause_raw("GROUP BY");
    let having = clause_raw("HAVING");
    let order_by = clause_raw("ORDER BY");
    let limit = match clause_raw("LIMIT") {
        None => None,
        Some(raw) if raw.eq_ignore_ascii_case("ALL") => None,
        Some(raw) => {
            let value = raw.parse::<usize>().map_err(|_| {
                RouterError::Unsupported(format!("unsupported LIMIT clause `{raw}`"))
            })?;
            Some(value)
        }
    };
    let offset = match clause_raw("OFFSET") {
        None => None,
        Some(raw) => {
            let value = raw.parse::<usize>().map_err(|_| {
                RouterError::Unsupported(format!("unsupported OFFSET clause `{raw}`"))
            })?;
            Some(value)
        }
    };
    Ok(ParsedSelect {
        table,
        select_list,
        where_clause,
        group_by,
        having,
        order_by,
        limit,
        offset,
        distinct,
    })
}

fn point_predicate(where_raw: &str, pk_name: &str) -> Result<Option<Value>, RouterError> {
    let tokens = tokenize(where_raw)?;
    if tokens.len() < 3 {
        return Ok(None);
    }
    if !tokens[0]
        .identifier()
        .map_or(false, |w| w.eq_ignore_ascii_case(pk_name))
        || !tokens[1].is_sym("=")
    {
        return Ok(None);
    }
    let (value, next) = match parse_literal(&tokens, 2) {
        Ok(v) => v,
        Err(_) => return Ok(None),
    };
    if next == tokens.len() {
        return Ok(Some(value));
    }
    if tokens[next].is_word("AND") {
        return Ok(Some(value));
    }
    Ok(None)
}

fn find_table_and_pk_schema<E: Environment>(
    engine: &TableEngine<E>,
    table: &str,
) -> Result<(TableSchema, String), RouterError> {
    if table.starts_with("__axion_sql_") {
        return Err(RouterError::Unsupported(format!(
            "reserved internal table `{table}`"
        )));
    }
    let schema = engine.get_table(table)?;
    let pk_name = schema
        .columns
        .get(schema.pk_idx)
        .map(|c| c.name.clone())
        .ok_or_else(|| {
            RouterError::Unsupported(format!("table `{table}` has no primary key column"))
        })?;
    Ok((schema, pk_name))
}

fn find_column_type(schema: &TableSchema, name: &str) -> Option<ColumnType> {
    schema
        .columns
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case(name))
        .map(|c| c.col_type)
}

// ---------------------------------------------------------------------------
// Statement routing helpers
// ---------------------------------------------------------------------------

struct InsertParsed {
    table: String,
    columns: Option<Vec<String>>,
    rows: Vec<Vec<Value>>,
}

fn parse_insert(sql: &str) -> Result<InsertParsed, RouterError> {
    let tokens = tokenize(sql)?;
    if tokens.len() < 6 || !tokens[0].is_word("INSERT") || !tokens[1].is_word("INTO") {
        return Err(RouterError::Unsupported("expected INSERT INTO".to_string()));
    }
    let table = tokens[2]
        .identifier()
        .ok_or_else(|| RouterError::Unsupported("INSERT table must be an identifier".to_string()))?
        .to_string();
    let mut i = 3usize;
    let mut columns = None;
    if tokens.get(i).map_or(false, |t| t.is_sym("(")) {
        i += 1;
        let mut cols = Vec::new();
        loop {
            let tok = tokens.get(i).ok_or_else(|| {
                RouterError::Unsupported("unterminated INSERT column list".to_string())
            })?;
            let name = tok.identifier().ok_or_else(|| {
                RouterError::Unsupported("INSERT column list must contain identifiers".to_string())
            })?;
            cols.push(name.to_string());
            i += 1;
            match tokens.get(i) {
                Some(t) if t.is_sym(",") => i += 1,
                Some(t) if t.is_sym(")") => {
                    i += 1;
                    break;
                }
                _ => {
                    return Err(RouterError::Unsupported(
                        "malformed INSERT column list".to_string(),
                    ))
                }
            }
        }
        columns = Some(cols);
    }
    if !tokens.get(i).map_or(false, |t| t.is_word("VALUES")) {
        return Err(RouterError::Unsupported(
            "only INSERT ... VALUES is supported".to_string(),
        ));
    }
    i += 1;
    let mut rows = Vec::new();
    loop {
        if !tokens.get(i).map_or(false, |t| t.is_sym("(")) {
            return Err(RouterError::Unsupported(
                "expected '(' starting INSERT VALUES row".to_string(),
            ));
        }
        i += 1;
        let mut row = Vec::new();
        loop {
            let (value, next) = parse_literal(&tokens, i)?;
            row.push(value);
            i = next;
            match tokens.get(i) {
                Some(t) if t.is_sym(",") => i += 1,
                Some(t) if t.is_sym(")") => {
                    i += 1;
                    break;
                }
                _ => {
                    return Err(RouterError::Unsupported(
                        "malformed INSERT VALUES row".to_string(),
                    ))
                }
            }
        }
        rows.push(row);
        match tokens.get(i) {
            Some(t) if t.is_sym(",") => i += 1,
            None => break,
            _ => {
                return Err(RouterError::Unsupported(
                    "trailing tokens in INSERT (ON CONFLICT/returning are unsupported)".to_string(),
                ))
            }
        }
    }
    if rows.is_empty() {
        return Err(RouterError::Unsupported("INSERT has no rows".to_string()));
    }
    Ok(InsertParsed {
        table,
        columns,
        rows,
    })
}

fn parse_update_delete(sql: &str, is_update: bool) -> Result<(String, String), RouterError> {
    let tokens = tokenize(sql)?;
    let table_idx = if is_update {
        if tokens.len() < 4 || !tokens[0].is_word("UPDATE") {
            return Err(RouterError::Unsupported("expected UPDATE".to_string()));
        }
        1
    } else {
        if tokens.len() < 4 || !tokens[0].is_word("DELETE") || !tokens[1].is_word("FROM") {
            return Err(RouterError::Unsupported("expected DELETE FROM".to_string()));
        }
        2
    };
    let table = tokens[table_idx]
        .identifier()
        .ok_or_else(|| RouterError::Unsupported("DML table must be an identifier".to_string()))?
        .to_string();
    let mut depth = 0usize;
    let mut where_idx = None;
    for (i, tok) in tokens.iter().enumerate().skip(table_idx + 1) {
        if tok.is_sym("(") {
            depth += 1;
        } else if tok.is_sym(")") {
            depth = depth.saturating_sub(1);
        } else if depth == 0 && tok.is_word("WHERE") {
            where_idx = Some(i);
            break;
        }
    }
    let where_idx = where_idx.ok_or_else(|| {
        RouterError::Unsupported("routed UPDATE/DELETE requires WHERE pk = literal".to_string())
    })?;
    let where_raw = token_raw(sql, &tokens, where_idx + 1, tokens.len()).to_string();
    if where_raw.is_empty() {
        return Err(RouterError::Unsupported("empty WHERE clause".to_string()));
    }
    Ok((table, where_raw))
}

struct RoutedDml {
    shard_ops: BTreeMap<usize, Vec<String>>,
    insert_rows: Option<usize>,
}

fn rewrite_dml_table(sql: &str, table: &str, new_table: &str) -> Result<String, RouterError> {
    let tokens = tokenize(sql)?;
    let table_idx = if tokens.first().map_or(false, |t| t.is_word("INSERT")) {
        2
    } else if tokens.first().map_or(false, |t| t.is_word("UPDATE")) {
        1
    } else if tokens.first().map_or(false, |t| t.is_word("DELETE")) {
        2
    } else {
        return Err(RouterError::Unsupported(
            "expected INSERT/UPDATE/DELETE for dual-write routing".to_string(),
        ));
    };
    let tok = tokens.get(table_idx).ok_or_else(|| {
        RouterError::Unsupported("DML statement is missing its table name".to_string())
    })?;
    if tok
        .identifier()
        .map_or(true, |w| !w.eq_ignore_ascii_case(table))
    {
        return Err(RouterError::Unsupported(format!(
            "DML table mismatch while routing dual write for `{table}`"
        )));
    }
    let mut out = String::with_capacity(sql.len() + new_table.len());
    out.push_str(&sql[..tok.start]);
    out.push_str(new_table);
    out.push_str(&sql[tok.end..]);
    Ok(out)
}

// ---------------------------------------------------------------------------
// Cluster
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub(crate) struct ActiveTxn {
    txn_id: u64,
    shard_ops: BTreeMap<usize, Vec<String>>,
    prepared: Vec<usize>,
}

/// Deterministic sharded SQL cluster over multiple `TableEngine<E>` shards with
/// a quorum-replicated coordinator journal for 2PC intents and reshard metadata.
pub struct SqlShardCluster<E: Environment = SimEnv> {
    pub(crate) shard_count: usize,
    pub(crate) routing: RoutingTable,
    pub(crate) shards: Vec<TableEngine<E>>,
    pub(crate) shard_prefixes: Vec<String>,
    pub(crate) coordinators: Vec<E>,
    pub(crate) coordinator_active: usize,
    pub(crate) coordinator_down: Vec<bool>,
    pub(crate) coordinator_quorum: usize,
    pub(crate) next_txn_id: u64,
    pub(crate) active: Option<ActiveTxn>,
    pub(crate) pending_reshard: Option<crate::reshard::PendingReshard>,
    pub(crate) next_reshard_op_id: u64,
    pub(crate) reshard_state_generation: u64,
    pub reshard_ops_completed: u64,
    pub dual_writes: u64,
    /// Optional networked coordinator journal/routing backend. When set, 2PC
    /// intents/decisions/high-water and routing-table updates go through the
    /// quorum-replicated control plane instead of only local mirrored dirs.
    pub(crate) network_coordinator: Option<Arc<dyn RemoteCoordinator>>,
    /// Optional bounded synchronous shard replication sink (WAL frames per shard).
    pub(crate) shard_replication: Option<Arc<dyn ShardReplication>>,
    pub(crate) replication_depth: usize,
}

impl SqlShardCluster<SimEnv> {
    /// Creates a deterministic cluster with a uniform version-1 token routing table
    /// and a single local coordinator journal replica.
    pub fn new(seed: u64, shard_count: usize) -> Result<Self, RouterError> {
        let routing = RoutingTable::uniform(shard_count);
        Self::from_parts(seed, routing, 1)
    }

    /// Creates a deterministic cluster with a replicated coordinator journal
    /// (`coordinator_replicas >= 1`, majority quorum).
    pub fn new_replicated(
        seed: u64,
        shard_count: usize,
        coordinator_replicas: usize,
    ) -> Result<Self, RouterError> {
        let routing = RoutingTable::uniform(shard_count);
        Self::from_parts(seed, routing, coordinator_replicas)
    }

    /// Creates a deterministic cluster with an explicit routing table (for
    /// tests/metadata using split/move/merge token ranges; callers are responsible
    /// for moving existing rows when changing the table).
    pub fn with_routing_table(seed: u64, routing: RoutingTable) -> Result<Self, RouterError> {
        Self::from_parts(seed, routing, 1)
    }

    pub fn with_routing_table_replicated(
        seed: u64,
        routing: RoutingTable,
        coordinator_replicas: usize,
    ) -> Result<Self, RouterError> {
        Self::from_parts(seed, routing, coordinator_replicas)
    }

    fn from_parts(
        seed: u64,
        routing: RoutingTable,
        coordinator_replicas: usize,
    ) -> Result<Self, RouterError> {
        let shard_count = routing.shard_count();
        let mut shards = Vec::with_capacity(shard_count);
        let mut prefixes = Vec::with_capacity(shard_count);
        for shard in 0..shard_count {
            let prefix = format!("axion_sql_shard_{shard}");
            let env = SimEnv::new(
                seed.wrapping_add((shard as u64).wrapping_mul(1013))
                    .wrapping_add(7),
                FaultConfig::lossless(),
            );
            let mut engine = TableEngine::open_owned(env, &prefix)?;
            engine.execute_sql(&format!(
                "CREATE TABLE IF NOT EXISTS {TXN_MARKER_TABLE} (txn_id INT PRIMARY KEY)"
            ))?;
            shards.push(engine);
            prefixes.push(prefix);
        }
        let replicas = coordinator_replicas.max(1);
        let mut coordinators = Vec::with_capacity(replicas);
        for replica in 0..replicas {
            coordinators.push(SimEnv::new(
                seed ^ 0x5351_4C43_0000_0001 ^ (replica as u64).wrapping_mul(0x9E37_79B9),
                FaultConfig::lossless(),
            ));
        }
        let quorum = replicas / 2 + 1;
        let down = vec![false; replicas];
        let mut cluster = Self {
            shard_count,
            routing,
            shards,
            shard_prefixes: prefixes,
            coordinators,
            coordinator_active: 0,
            coordinator_down: down,
            coordinator_quorum: quorum,
            next_txn_id: 1,
            active: None,
            pending_reshard: None,
            next_reshard_op_id: 1,
            reshard_state_generation: 0,
            reshard_ops_completed: 0,
            dual_writes: 0,
            network_coordinator: None,
            shard_replication: None,
            replication_depth: 0,
        };
        cluster.load_persisted_state()?;
        Ok(cluster)
    }
}

impl SqlShardCluster<OsEnv> {
    /// Opens a disk-backed SQL sharded cluster over per-shard directories and one
    /// or more coordinator journal directories (majority quorum). Existing
    /// persisted routing/reshard state overrides the default uniform routing table.
    pub fn open_disk_dirs(
        shard_dirs: &[PathBuf],
        coordinator_dirs: &[PathBuf],
    ) -> Result<Self, RouterError> {
        let (shards, coordinators, routing) =
            open_disk_parts(shard_dirs, coordinator_dirs)?;
        Self::from_envs(shards, coordinators, routing)
    }

    /// Opens disk-backed shards/coordinator dirs and attaches the networked
    /// control-plane coordinator for 2PC journal/routing replication.
    pub fn open_disk_dirs_with_network(
        shard_dirs: &[PathBuf],
        coordinator_dirs: &[PathBuf],
        network: Arc<dyn RemoteCoordinator>,
    ) -> Result<Self, RouterError> {
        let (shards, coordinators, routing) =
            open_disk_parts(shard_dirs, coordinator_dirs)?;
        Self::from_envs_with_network(shards, coordinators, routing, network)
    }
}

fn open_disk_parts(
    shard_dirs: &[PathBuf],
    coordinator_dirs: &[PathBuf],
) -> Result<(Vec<(String, OsEnv)>, Vec<OsEnv>, RoutingTable), RouterError> {
    if shard_dirs.is_empty() {
        return Err(RouterError::Sql(
            "sharded cluster requires at least one shard directory".to_string(),
        ));
    }
    if coordinator_dirs.is_empty() {
        return Err(RouterError::Sql(
            "sharded cluster requires at least one coordinator directory".to_string(),
        ));
    }
    let mut shards = Vec::with_capacity(shard_dirs.len());
    for (idx, dir) in shard_dirs.iter().enumerate() {
        let env = OsEnv::new(dir.clone()).map_err(|e| {
            RouterError::Sql(format!(
                "failed to open shard {idx} directory {}: {e}",
                dir.display()
            ))
        })?;
        shards.push((format!("axion_sql_shard_{idx}"), env));
    }
    let mut coordinators = Vec::with_capacity(coordinator_dirs.len());
    for (idx, dir) in coordinator_dirs.iter().enumerate() {
        let env = OsEnv::new(dir.clone()).map_err(|e| {
            RouterError::Sql(format!(
                "failed to open coordinator {idx} directory {}: {e}",
                dir.display()
            ))
        })?;
        coordinators.push(env);
    }
    let routing = RoutingTable::uniform(shards.len());
    Ok((shards, coordinators, routing))
}

impl<E: Environment> SqlShardCluster<E> {
    /// Opens a deterministic cluster over caller-supplied shard and coordinator
    /// environments (e.g. disk-backed `OsEnv` directories or simulated nodes).
    pub fn from_envs(
        shards: Vec<(String, E)>,
        coordinators: Vec<E>,
        routing: RoutingTable,
    ) -> Result<Self, RouterError> {
        Self::from_envs_inner(shards, coordinators, routing, None)
    }

    /// Like [`Self::from_envs`], but attaches a networked coordinator backend
    /// (the control-plane Raft journal/routing table).
    pub fn from_envs_with_network(
        shards: Vec<(String, E)>,
        coordinators: Vec<E>,
        routing: RoutingTable,
        network: Arc<dyn RemoteCoordinator>,
    ) -> Result<Self, RouterError> {
        Self::from_envs_inner(shards, coordinators, routing, Some(network))
    }

    fn from_envs_inner(
        shards: Vec<(String, E)>,
        coordinators: Vec<E>,
        routing: RoutingTable,
        network_coordinator: Option<Arc<dyn RemoteCoordinator>>,
    ) -> Result<Self, RouterError> {
        if shards.is_empty() {
            return Err(RouterError::Sql(
                "sharded cluster requires at least one shard".to_string(),
            ));
        }
        if coordinators.is_empty() && network_coordinator.is_none() {
            return Err(RouterError::Sql(
                "sharded cluster requires at least one coordinator replica".to_string(),
            ));
        }
        if routing.shard_count() != shards.len() {
            return Err(RouterError::Sql(format!(
                "routing table expects {} shards but {} were configured",
                routing.shard_count(),
                shards.len()
            )));
        }
        let mut engines = Vec::with_capacity(shards.len());
        let mut prefixes = Vec::with_capacity(shards.len());
        for (prefix, env) in shards {
            let mut engine = TableEngine::open_owned(env, &prefix)?;
            engine.execute_sql(&format!(
                "CREATE TABLE IF NOT EXISTS {TXN_MARKER_TABLE} (txn_id INT PRIMARY KEY)"
            ))?;
            engines.push(engine);
            prefixes.push(prefix);
        }
        let replica_count = coordinators.len();
        let quorum = if replica_count == 0 { 1 } else { replica_count / 2 + 1 };
        let mut cluster = Self {
            shard_count: engines.len(),
            routing,
            shards: engines,
            shard_prefixes: prefixes,
            coordinators,
            coordinator_active: 0,
            coordinator_down: vec![false; replica_count],
            coordinator_quorum: quorum,
            next_txn_id: 1,
            active: None,
            pending_reshard: None,
            next_reshard_op_id: 1,
            reshard_state_generation: 0,
            reshard_ops_completed: 0,
            dual_writes: 0,
            network_coordinator,
            shard_replication: None,
            replication_depth: 0,
        };
        cluster.load_persisted_state()?;
        Ok(cluster)
    }

    pub fn shard_count(&self) -> usize {
        self.shard_count
    }

    pub fn routing_table(&self) -> &RoutingTable {
        &self.routing
    }

    /// Routes an encoded primary-key value using the active versioned routing table.
    pub fn shard_for_key(&self, key: &[u8]) -> usize {
        self.routing.shard_for_key(key)
    }

    pub fn shard_for_pk(&self, pk: &Value) -> usize {
        self.routing.shard_for_key(&encode_key_value(pk))
    }

    /// Attaches a bounded synchronous shard replication sink. Existing SQL
    /// mutations after this call replicate captured per-shard WAL frames before
    /// returning success, failing closed if the replica quorum is unavailable.
    pub fn attach_shard_replication(&mut self, replication: Arc<dyn ShardReplication>) {
        self.shard_replication = Some(replication);
    }

    pub fn has_shard_replication(&self) -> bool {
        self.shard_replication.is_some()
    }

    pub(crate) fn begin_shard_capture(&mut self) -> Result<bool, RouterError> {
        if self.shard_replication.is_none() {
            return Ok(false);
        }
        if self.replication_depth == 0 {
            for shard in &mut self.shards {
                shard.store_mut().begin_wal_capture();
            }
        }
        self.replication_depth += 1;
        Ok(true)
    }

    pub(crate) fn finish_shard_capture_raw(&mut self, tracked: bool) -> Result<(), String> {
        if !tracked {
            return Ok(());
        }
        self.replication_depth = self.replication_depth.saturating_sub(1);
        if self.replication_depth > 0 {
            return Ok(());
        }
        let Some(rep) = self.shard_replication.clone() else {
            return Ok(());
        };
        let mut frames_per_shard = Vec::with_capacity(self.shards.len());
        for shard in &mut self.shards {
            frames_per_shard.push(shard.store_mut().take_wal_capture());
        }
        for (shard_idx, frames) in frames_per_shard.into_iter().enumerate() {
            if frames.is_empty() {
                continue;
            }
            let engine = &mut self.shards[shard_idx];
            let mut snapshot = || {
                engine
                    .store()
                    .export_snapshot_bytes()
                    .map_err(|e| format!("export shard {shard_idx} snapshot: {e}"))
            };
            rep.replicate_frames(shard_idx, &frames, &mut snapshot)
                .map_err(|e| format!("replicate shard {shard_idx}: {e}"))?;
        }
        Ok(())
    }

    pub(crate) fn finish_shard_capture<T>(
        &mut self,
        tracked: bool,
        result: Result<T, RouterError>,
    ) -> Result<T, RouterError> {
        match self.finish_shard_capture_raw(tracked) {
            Ok(()) => result,
            Err(rep_err) => match result {
                Ok(_) => Err(RouterError::Sql(format!(
                    "shard replication failed: {rep_err}"
                ))),
                Err(err) => Err(RouterError::Sql(format!(
                    "{err}; shard replication failed: {rep_err}"
                ))),
            },
        }
    }

    pub(crate) fn finish_shard_capture_string<T>(
        &mut self,
        tracked: bool,
        result: Result<T, String>,
    ) -> Result<T, String> {
        match self.finish_shard_capture_raw(tracked) {
            Ok(()) => result,
            Err(rep_err) => match result {
                Ok(_) => Err(format!("shard replication failed: {rep_err}")),
                Err(err) => Err(format!("{err}; shard replication failed: {rep_err}")),
            },
        }
    }

    pub fn active_txn_id(&self) -> Option<u64> {
        self.active.as_ref().map(|txn| txn.txn_id)
    }

    /// Direct read-only access to a shard engine (for diagnostics/tests).
    pub fn shard_engine(&self, shard: usize) -> Option<&TableEngine<E>> {
        self.shards.get(shard)
    }

    pub fn coordinator_replica_count(&self) -> usize {
        self.coordinators.len()
    }

    pub fn coordinator_quorum(&self) -> usize {
        self.coordinator_quorum
    }

    pub fn coordinator_active_replica(&self) -> usize {
        self.coordinator_active
    }

    pub fn coordinator_replica_down(&self, index: usize) -> bool {
        self.coordinator_down.get(index).copied().unwrap_or(true)
    }

    pub fn checkpoint(&mut self) -> Result<(), RouterError> {
        for shard in 0..self.shards.len() {
            if let Err(err) = self.shards[shard].checkpoint_owned() {
                return Err(RouterError::Sql(format!(
                    "checkpoint shard {shard} failed: {err}"
                )));
            }
        }
        Ok(())
    }

    fn load_persisted_state(&mut self) -> Result<(), RouterError> {
        self.load_reshard_state()?;
        self.refresh_next_txn_id()?;
        Ok(())
    }

    fn alive_coordinators(&self) -> Vec<usize> {
        (0..self.coordinators.len())
            .filter(|&i| !self.coordinator_down.get(i).copied().unwrap_or(false))
            .collect()
    }

    fn ensure_coordinator_quorum(&self) -> Result<Vec<usize>, RouterError> {
        let alive = self.alive_coordinators();
        if alive.len() < self.coordinator_quorum {
            return Err(RouterError::Sql(format!(
                "coordinator quorum unavailable ({}/{} replicas alive, need {})",
                alive.len(),
                self.coordinators.len(),
                self.coordinator_quorum
            )));
        }
        Ok(alive)
    }

    pub(crate) fn coordinator_write_quorum(
        &mut self,
        path: &str,
        bytes: &[u8],
    ) -> Result<(), RouterError> {
        let alive = self.alive_coordinators();
        let mut successes = 0usize;
        let mut last_err = None;
        for idx in alive {
            match write_env_file_atomic(&mut self.coordinators[idx], path, bytes) {
                Ok(()) => successes += 1,
                Err(err) => last_err = Some(err),
            }
        }
        if successes < self.coordinator_quorum {
            return Err(RouterError::Sql(format!(
                "failed to replicate {path} to coordinator quorum ({successes}/{} written, need {}){}",
                self.coordinators.len(),
                self.coordinator_quorum,
                last_err
                    .map(|err| format!(": {err}"))
                    .unwrap_or_default()
            )));
        }
        Ok(())
    }

    pub(crate) fn coordinator_delete_all(&mut self, path: &str) -> Result<(), RouterError> {
        let alive = self.alive_coordinators();
        if alive.is_empty() {
            return Err(RouterError::Sql(
                "no coordinator replicas available".to_string(),
            ));
        }
        let mut successes = 0usize;
        let mut last_err = None;
        for idx in alive {
            match remove_env_file(&mut self.coordinators[idx], path) {
                Ok(()) => successes += 1,
                Err(err) => last_err = Some(err),
            }
        }
        if successes == 0 {
            return Err(RouterError::Sql(format!(
                "failed to remove {path} from coordinator replicas{}",
                last_err
                    .map(|err| format!(": {err}"))
                    .unwrap_or_default()
            )));
        }
        Ok(())
    }

    fn refresh_next_txn_id(&mut self) -> Result<(), RouterError> {
        if let Some(network) = self.network_coordinator.clone() {
            let high_water = network.high_water().map_err(RouterError::Sql)?;
            let mut max_id = self.next_txn_id.saturating_sub(1).max(high_water);
            for intent in network.load_intents().map_err(RouterError::Sql)? {
                max_id = max_id.max(intent.txn_id);
            }
            if self.next_txn_id <= max_id {
                self.next_txn_id = max_id + 1;
            }
            return Ok(());
        }
        let alive = self.alive_coordinators();
        if alive.len() < self.coordinator_quorum {
            // No quorum at startup/recovery: fail closed instead of guessing the
            // transaction high-water mark.
            return self.ensure_coordinator_quorum().map(|_| ());
        }
        let mut max_id = self.next_txn_id.saturating_sub(1);
        for idx in alive {
            match read_env_file(&mut self.coordinators[idx], COORD_META_PATH) {
                Ok(bytes) => {
                    let last = decode_coord_meta(&bytes).map_err(RouterError::CorruptIntent)?;
                    max_id = max_id.max(last);
                }
                Err(IoError::NotFound) => {}
                Err(err) => {
                    return Err(RouterError::Sql(format!(
                        "failed to read coordinator metadata: {err}"
                    )))
                }
            }
            for path in self.coordinators[idx].list_files() {
                if let Some(id) = parse_intent_id(&path) {
                    max_id = max_id.max(id);
                }
            }
        }
        if self.next_txn_id <= max_id {
            self.next_txn_id = max_id + 1;
        }
        Ok(())
    }

    fn allocate_txn_id(&mut self) -> Result<u64, RouterError> {
        if let Some(network) = self.network_coordinator.clone() {
            let id = network.allocate_txn_id().map_err(RouterError::Sql)?;
            self.next_txn_id = self.next_txn_id.max(id + 1);
            return Ok(id);
        }
        self.ensure_coordinator_quorum()?;
        let mut last = self.next_txn_id.saturating_sub(1);
        let alive = self.alive_coordinators();
        for &idx in &alive {
            match read_env_file(&mut self.coordinators[idx], COORD_META_PATH) {
                Ok(bytes) => {
                    let stored = decode_coord_meta(&bytes).map_err(RouterError::CorruptIntent)?;
                    last = last.max(stored);
                }
                Err(IoError::NotFound) => {}
                Err(err) => {
                    return Err(RouterError::Sql(format!(
                        "failed to read coordinator metadata: {err}"
                    )))
                }
            }
            for path in self.coordinators[idx].list_files() {
                if let Some(id) = parse_intent_id(&path) {
                    last = last.max(id);
                }
            }
        }
        let id = last + 1;
        self.coordinator_write_quorum(COORD_META_PATH, &encode_coord_meta(id))?;
        self.next_txn_id = id + 1;
        Ok(id)
    }

    fn write_intent(&mut self, txn: &CoordinatorTxn) -> Result<(), RouterError> {
        if let Some(network) = self.network_coordinator.clone() {
            let status = match txn.status {
                TxnStatus::Preparing => IntentStatus::Preparing,
                TxnStatus::Commit => IntentStatus::Commit,
                TxnStatus::Abort => IntentStatus::Abort,
            };
            let payload = txn.encode();
            return network
                .put_intent(txn.txn_id, status, &payload)
                .map_err(|e| RouterError::Sql(format!("failed to replicate transaction intent: {e}")));
        }
        let path = intent_path(txn.txn_id);
        self.coordinator_write_quorum(&path, &txn.encode())
            .map_err(|e| RouterError::Sql(format!("failed to persist transaction intent: {e}")))
    }

    fn delete_intent(&mut self, txn_id: u64) -> Result<(), RouterError> {
        if let Some(network) = self.network_coordinator.clone() {
            return network
                .delete_intent(txn_id)
                .map_err(|e| RouterError::Sql(format!("failed to remove transaction intent: {e}")));
        }
        let path = intent_path(txn_id);
        self.coordinator_delete_all(&path)
            .map_err(|e| RouterError::Sql(format!("failed to remove transaction intent: {e}")))
    }

    fn load_intents(&mut self) -> Result<Vec<CoordinatorTxn>, RouterError> {
        if let Some(network) = self.network_coordinator.clone() {
            let intents = network.load_intents().map_err(RouterError::Sql)?;
            let mut merged: BTreeMap<u64, CoordinatorTxn> = BTreeMap::new();
            for intent in intents {
                let txn = CoordinatorTxn::decode(&intent.payload)
                    .map_err(RouterError::CorruptIntent)?;
                if txn.txn_id != intent.txn_id {
                    return Err(RouterError::CorruptIntent(format!(
                        "network journal intent id mismatch: entry {} payload {}",
                        intent.txn_id, txn.txn_id
                    )));
                }
                merged.insert(intent.txn_id, txn);
            }
            return Ok(merged.into_values().collect());
        }
        self.ensure_coordinator_quorum()?;
        let alive = self.alive_coordinators();
        let mut paths: Vec<String> = Vec::new();
        for &idx in &alive {
            for path in self.coordinators[idx].list_files() {
                if path.starts_with(INTENT_PREFIX)
                    && path.ends_with(INTENT_SUFFIX)
                    && !path.ends_with(".tmp")
                {
                    paths.push(path);
                }
            }
        }
        paths.sort();
        paths.dedup();
        let mut merged: BTreeMap<u64, CoordinatorTxn> = BTreeMap::new();
        for path in paths {
            let expected_id = match parse_intent_id(&path) {
                Some(id) => id,
                None => {
                    return Err(RouterError::CorruptIntent(format!(
                        "malformed intent filename {path}"
                    )))
                }
            };
            let expected_path = intent_path(expected_id);
            if path != expected_path {
                return Err(RouterError::CorruptIntent(format!(
                    "intent id/path mismatch: {path} vs {expected_path}"
                )));
            }
            for &idx in &alive {
                if !self.coordinators[idx].file_exists(&path) {
                    continue;
                }
                let bytes = read_env_file(&mut self.coordinators[idx], &path).map_err(|e| {
                    RouterError::Sql(format!("failed to read intent {path}: {e}"))
                })?;
                let txn = CoordinatorTxn::decode(&bytes).map_err(RouterError::CorruptIntent)?;
                if txn.txn_id != expected_id {
                    return Err(RouterError::CorruptIntent(format!(
                        "intent id/path mismatch: {path} contains {}",
                        txn.txn_id
                    )));
                }
                match merged.get(&expected_id) {
                    None => {
                        merged.insert(expected_id, txn);
                    }
                    Some(existing) => {
                        if existing.shard_ops != txn.shard_ops {
                            return Err(RouterError::CorruptIntent(format!(
                                "divergent intent payloads for transaction {expected_id}"
                            )));
                        }
                        if status_rank(txn.status) > status_rank(existing.status) {
                            merged.insert(expected_id, txn);
                        }
                    }
                }
            }
        }
        Ok(merged.into_values().collect())
    }

    /// Simulates loss of one coordinator replica (host down). Committed journal
    /// entries replicated to a quorum remain available on surviving replicas.
    pub fn crash_coordinator_replica(&mut self, index: usize) -> Result<(), RouterError> {
        if index >= self.coordinators.len() {
            return Err(RouterError::Sql(format!(
                "coordinator replica {index} out of range"
            )));
        }
        self.coordinator_down[index] = true;
        Ok(())
    }

    pub fn restart_coordinator_replica(&mut self, index: usize) -> Result<(), RouterError> {
        if index >= self.coordinators.len() {
            return Err(RouterError::Sql(format!(
                "coordinator replica {index} out of range"
            )));
        }
        self.coordinator_down[index] = false;
        Ok(())
    }

    /// Fails over the active coordinator role to a live replica with the most
    /// advanced durable journal metadata.
    pub fn failover_coordinator(&mut self) -> Result<usize, RouterError> {
        let alive = self.ensure_coordinator_quorum()?;
        let mut best = None;
        for idx in alive {
            let mut intents = 0usize;
            let mut max_id = 0u64;
            for path in self.coordinators[idx].list_files() {
                if path.starts_with(INTENT_PREFIX) && path.ends_with(INTENT_SUFFIX) {
                    intents += 1;
                    if let Some(id) = parse_intent_id(&path) {
                        max_id = max_id.max(id);
                    }
                }
            }
            let meta = match read_env_file(&mut self.coordinators[idx], COORD_META_PATH) {
                Ok(bytes) => decode_coord_meta(&bytes).map_err(RouterError::CorruptIntent)?,
                Err(IoError::NotFound) => 0,
                Err(err) => {
                    return Err(RouterError::Sql(format!(
                        "failed to read coordinator replica {idx}: {err}"
                    )))
                }
            };
            let score = (meta, max_id, intents);
            if best.map_or(true, |(_, best_score)| score > best_score) {
                best = Some((idx, score));
            }
        }
        let Some((idx, _)) = best else {
            return Err(RouterError::Sql(
                "no live coordinator replica available for failover".to_string(),
            ));
        };
        self.coordinator_active = idx;
        Ok(idx)
    }

    /// Fails over specifically to a live coordinator replica (tests may target a
    /// lagging replica; recovery merges all reachable quorum journal copies).
    pub fn failover_coordinator_to(&mut self, index: usize) -> Result<usize, RouterError> {
        if index >= self.coordinators.len() {
            return Err(RouterError::Sql(format!(
                "coordinator replica {index} out of range"
            )));
        }
        if self.coordinator_down[index] {
            return Err(RouterError::Sql(format!(
                "coordinator replica {index} is down"
            )));
        }
        self.ensure_coordinator_quorum()?;
        self.coordinator_active = index;
        Ok(index)
    }

    pub(crate) fn ensure_idle(&self) -> Result<(), RouterError> {
        if let Some(active) = &self.active {
            return Err(RouterError::Conflict(format!(
                "transaction {} is prepared; commit or abort it before other SQL",
                active.txn_id
            )));
        }
        Ok(())
    }

    // ---- public SQL API ----

    /// Executes one or more semicolon-separated SQL statements in auto-commit mode.
    pub fn execute_sql(&mut self, sql: &str) -> Result<Vec<QueryResult>, RouterError> {
        let tracked = self.begin_shard_capture()?;
        let result = self.execute_sql_inner(sql);
        self.finish_shard_capture(tracked, result)
    }

    fn execute_sql_inner(&mut self, sql: &str) -> Result<Vec<QueryResult>, RouterError> {
        let statements = split_statements(sql)?;
        if statements.is_empty() {
            return Ok(Vec::new());
        }
        self.ensure_idle()?;
        let mut results = Vec::with_capacity(statements.len());
        for stmt in statements {
            results.push(self.execute_one(&stmt)?);
        }
        Ok(results)
    }

    /// Convenience helper returning the last row-producing result.
    pub fn query(&mut self, sql: &str) -> Result<Vec<Vec<Value>>, RouterError> {
        let results = self.execute_sql(sql)?;
        for result in results.into_iter().rev() {
            if let QueryResult::Rows { rows, .. } = result {
                return Ok(rows);
            }
        }
        Ok(Vec::new())
    }

    fn execute_one(&mut self, sql: &str) -> Result<QueryResult, RouterError> {
        let tokens = tokenize(sql)?;
        if tokens.is_empty() {
            return Ok(QueryResult::Command { tag: String::new() });
        }
        if tokens[0].is_word("SELECT") {
            return self.execute_select(sql);
        }
        if tokens[0].is_word("INSERT") || tokens[0].is_word("UPDATE") || tokens[0].is_word("DELETE")
        {
            let routed = self.route_dml(sql)?;
            if routed.shard_ops.len() == 1 {
                let (&shard, ops) = routed.shard_ops.iter().next().unwrap();
                let mut last = None;
                for op in ops {
                    if let Some(result) = self.shards[shard].execute_sql(op)?.pop() {
                        last = Some(result);
                    }
                }
                return Ok(last.unwrap_or(QueryResult::Command { tag: String::new() }));
            }
            let rows = routed.insert_rows.unwrap_or(0);
            let outcome = self.execute_routed_transaction(routed.shard_ops)?;
            let tag = if rows > 0 {
                format!("INSERT 0 {rows}")
            } else {
                format!("TRANSACTION {}", outcome.shards.len())
            };
            return Ok(QueryResult::Command { tag });
        }
        if tokens[0].is_word("CREATE") || tokens[0].is_word("DROP") {
            return self.broadcast_ddl(sql);
        }
        if tokens[0].is_word("BEGIN")
            || tokens[0].is_word("COMMIT")
            || tokens[0].is_word("ROLLBACK")
        {
            return Err(RouterError::Unsupported(
                "transaction control SQL is not parsed; use prepare_transaction/commit_prepared/abort_prepared or execute_transaction"
                    .to_string(),
            ));
        }
        Err(RouterError::Unsupported(format!(
            "statement starting with `{}` is not supported by the shard router",
            token_raw(sql, &tokens, 0, 1)
        )))
    }

    fn validate_ddl_sql(&self, sql: &str) -> Result<(), RouterError> {
        let tokens = tokenize(sql)?;
        if tokens.is_empty()
            || !(tokens[0].is_word("CREATE") || tokens[0].is_word("DROP"))
        {
            return Err(RouterError::Unsupported(
                "transactional DDL only supports CREATE/DROP statements".to_string(),
            ));
        }
        if tokens.len() >= 3 && tokens[0].is_word("CREATE") && tokens[1].is_word("TABLE") {
            if let Some(name) = tokens[2].identifier() {
                if name.starts_with("__axion_sql_") {
                    return Err(RouterError::Unsupported(format!(
                        "reserved internal table `{name}`"
                    )));
                }
            }
        }
        if tokens.len() >= 3
            && tokens[0].is_word("DROP")
            && tokens[1].is_word("TABLE")
            && tokens[2]
                .identifier()
                .map_or(false, |n| n.starts_with("__axion_sql_"))
        {
            return Err(RouterError::Unsupported(
                "cannot drop reserved internal table".to_string(),
            ));
        }
        Ok(())
    }

    fn broadcast_ddl_batch(
        &mut self,
        statements: &[String],
    ) -> Result<Option<QueryResult>, RouterError> {
        if statements.is_empty() {
            return Ok(None);
        }
        for sql in statements {
            self.validate_ddl_sql(sql)?;
        }
        let mut started: Vec<usize> = Vec::new();
        for shard in 0..self.shard_count {
            if let Err(err) = self.shards[shard].begin_transaction() {
                for &s in &started {
                    let _ = self.shards[s].rollback_transaction();
                }
                return Err(schema_err(err.into(), "DDL broadcast begin"));
            }
            started.push(shard);
        }
        let mut last = None;
        for &shard in &started {
            for sql in statements {
                match self.shards[shard].execute_sql(sql) {
                    Ok(mut results) => {
                        if let Some(res) = results.pop() {
                            last = Some(res);
                        }
                    }
                    Err(err) => {
                        for &s in &started {
                            let _ = self.shards[s].rollback_transaction();
                        }
                        return Err(schema_err(err.into(), "DDL broadcast"));
                    }
                }
            }
        }
        for &shard in &started {
            if let Err(err) = self.shards[shard].commit_transaction() {
                for &remaining in &started {
                    let _ = self.shards[remaining].rollback_transaction();
                }
                return Err(schema_err(err.into(), "DDL broadcast commit"));
            }
        }
        Ok(last)
    }

    fn broadcast_ddl(&mut self, sql: &str) -> Result<QueryResult, RouterError> {
        let last = self.broadcast_ddl_batch(&[sql.to_string()])?;
        Ok(last.unwrap_or(QueryResult::Command {
            tag: "OK".to_string(),
        }))
    }

    /// Atomically applies a batch of DDL statements to every shard in one
    /// per-shard transaction, rolling all shards back if any statement fails.
    pub fn execute_ddl_transaction(
        &mut self,
        statements: &[String],
    ) -> Result<(), RouterError> {
        let tracked = self.begin_shard_capture()?;
        let result = (|| {
            self.ensure_idle()?;
            self.broadcast_ddl_batch(statements)?;
            Ok(())
        })();
        self.finish_shard_capture(tracked, result)
    }

    fn route_insert(&mut self, parsed: &InsertParsed) -> Result<RoutedDml, RouterError> {
        let (schema, pk_name) = {
            let engine: &TableEngine<E> = &self.shards[0];
            find_table_and_pk_schema(engine, &parsed.table)?
        };
        let pk_idx_in_schema = schema.pk_idx;
        let pk_col_type = schema.columns[pk_idx_in_schema].col_type;
        let mut rows_by_shard: BTreeMap<usize, Vec<String>> = BTreeMap::new();
        let mut dual_rows: BTreeMap<(usize, String), Vec<String>> = BTreeMap::new();
        let mut total_rows = 0usize;
        for row in &parsed.rows {
            let pk_pos = match &parsed.columns {
                Some(cols) => cols
                    .iter()
                    .position(|c| c.eq_ignore_ascii_case(&pk_name))
                    .ok_or_else(|| {
                        RouterError::Unsupported(format!(
                            "INSERT must provide primary key column `{pk_name}`"
                        ))
                    })?,
                None => {
                    if row.len() <= pk_idx_in_schema {
                        return Err(RouterError::Unsupported(format!(
                            "INSERT row does not include primary key column `{pk_name}`"
                        )));
                    }
                    pk_idx_in_schema
                }
            };
            let pk_raw = row.get(pk_pos).ok_or_else(|| {
                RouterError::Unsupported("INSERT row is missing the primary key value".to_string())
            })?;
            if pk_raw.is_null() {
                return Err(RouterError::Unsupported(
                    "INSERT primary key must not be NULL".to_string(),
                ));
            }
            let pk_value = pk_raw.coerce_for_column(pk_col_type)?;
            let pk_key = encode_key_value(&pk_value);
            let shard = self.routing.shard_for_key(&pk_key);
            let rendered: Vec<String> = row.iter().map(sql_literal).collect();
            let tuple = format!("({})", rendered.join(", "));
            rows_by_shard
                .entry(shard)
                .or_default()
                .push(tuple.clone());
            if let Some((dest, shadow)) = self.dual_write_shadow_for(&pk_key, shard, &parsed.table) {
                self.dual_writes += 1;
                dual_rows
                    .entry((dest, shadow))
                    .or_default()
                    .push(tuple);
            }
            total_rows += 1;
        }
        let column_clause = match &parsed.columns {
            Some(cols) => format!(" ({})", cols.join(", ")),
            None => String::new(),
        };
        let mut shard_ops: BTreeMap<usize, Vec<String>> = BTreeMap::new();
        for (shard, mut value_groups) in rows_by_shard {
            let sql = if value_groups.len() == 1 {
                format!(
                    "INSERT INTO {}{} VALUES {}",
                    parsed.table,
                    column_clause,
                    value_groups.pop().unwrap()
                )
            } else {
                format!(
                    "INSERT INTO {}{} VALUES {}",
                    parsed.table,
                    column_clause,
                    value_groups.join(", ")
                )
            };
            shard_ops.entry(shard).or_default().push(sql);
        }
        for ((dest, shadow), value_groups) in dual_rows {
            let sql = format!(
                "INSERT INTO {}{} VALUES {}",
                shadow,
                column_clause,
                value_groups.join(", ")
            );
            shard_ops.entry(dest).or_default().push(sql);
        }
        Ok(RoutedDml {
            shard_ops,
            insert_rows: Some(total_rows),
        })
    }

    fn route_dml(&mut self, sql: &str) -> Result<RoutedDml, RouterError> {
        let tokens = tokenize(sql)?;
        if tokens.first().map_or(false, |t| t.is_word("INSERT")) {
            let parsed = parse_insert(sql)?;
            return self.route_insert(&parsed);
        }
        if tokens.first().map_or(false, |t| t.is_word("UPDATE")) {
            let (table, where_raw) = parse_update_delete(sql, true)?;
            let (_, pk_name) = {
                let engine: &TableEngine<E> = &self.shards[0];
                find_table_and_pk_schema(engine, &table)?
            };
            if let Some(pk_raw) = point_predicate(&where_raw, &pk_name)? {
                let schema = self.shards[0].get_table(&table)?;
                let pk_col = &schema.columns[schema.pk_idx];
                let pk = pk_raw.coerce_for_column(pk_col.col_type)?;
                let pk_key = encode_key_value(&pk);
                let shard = self.routing.shard_for_key(&pk_key);
                let mut ops: BTreeMap<usize, Vec<String>> = BTreeMap::new();
                ops.insert(shard, vec![sql.to_string()]);
                if let Some((dest, shadow)) = self.dual_write_shadow_for(&pk_key, shard, &table) {
                    self.dual_writes += 1;
                    let shadow_sql = rewrite_dml_table(sql, &table, &shadow)?;
                    ops.entry(dest).or_default().push(shadow_sql);
                }
                return Ok(RoutedDml {
                    shard_ops: ops,
                    insert_rows: None,
                });
            }
            return Err(RouterError::Unsupported(
                "UPDATE requires a primary-key equality predicate (`WHERE pk = literal`)"
                    .to_string(),
            ));
        }
        if tokens.first().map_or(false, |t| t.is_word("DELETE")) {
            let (table, where_raw) = parse_update_delete(sql, false)?;
            let (_, pk_name) = {
                let engine: &TableEngine<E> = &self.shards[0];
                find_table_and_pk_schema(engine, &table)?
            };
            if let Some(pk_raw) = point_predicate(&where_raw, &pk_name)? {
                let schema = self.shards[0].get_table(&table)?;
                let pk_col = &schema.columns[schema.pk_idx];
                let pk = pk_raw.coerce_for_column(pk_col.col_type)?;
                let pk_key = encode_key_value(&pk);
                let shard = self.routing.shard_for_key(&pk_key);
                let mut ops: BTreeMap<usize, Vec<String>> = BTreeMap::new();
                ops.insert(shard, vec![sql.to_string()]);
                if let Some((dest, shadow)) = self.dual_write_shadow_for(&pk_key, shard, &table) {
                    self.dual_writes += 1;
                    let shadow_sql = rewrite_dml_table(sql, &table, &shadow)?;
                    ops.entry(dest).or_default().push(shadow_sql);
                }
                return Ok(RoutedDml {
                    shard_ops: ops,
                    insert_rows: None,
                });
            }
            return Err(RouterError::Unsupported(
                "DELETE requires a primary-key equality predicate (`WHERE pk = literal`)"
                    .to_string(),
            ));
        }
        Err(RouterError::Unsupported(
            "transactions only support INSERT/UPDATE/DELETE".to_string(),
        ))
    }

    fn route_dml_statements(
        &mut self,
        statements: &[&str],
    ) -> Result<(BTreeMap<usize, Vec<String>>, usize), RouterError> {
        let mut shard_ops: BTreeMap<usize, Vec<String>> = BTreeMap::new();
        let mut count = 0usize;
        for raw in statements {
            let trimmed = strip_trailing_semicolon(raw.trim());
            if trimmed.is_empty() {
                continue;
            }
            let tokens = tokenize(trimmed)?;
            if tokens.is_empty()
                || !(tokens[0].is_word("INSERT")
                    || tokens[0].is_word("UPDATE")
                    || tokens[0].is_word("DELETE"))
            {
                return Err(RouterError::Unsupported(
                    "transactions only support INSERT/UPDATE/DELETE statements".to_string(),
                ));
            }
            let routed = self.route_dml(trimmed)?;
            for (shard, ops) in routed.shard_ops {
                shard_ops.entry(shard).or_default().extend(ops);
            }
            count += 1;
        }
        Ok((shard_ops, count))
    }

    // ---- SELECT execution ----

    fn execute_select(&mut self, sql: &str) -> Result<QueryResult, RouterError> {
        let parsed = parse_select(sql)?;
        if parsed.table.starts_with("__axion_sql_") {
            // Internal marker table reads are allowed for diagnostics/recovery checks.
        }
        let (schema, pk_name) = {
            let engine: &TableEngine<E> = &self.shards[0];
            let schema = engine.get_table(&parsed.table)?;
            let pk_name = schema
                .columns
                .get(schema.pk_idx)
                .map(|c| c.name.clone())
                .ok_or_else(|| {
                    RouterError::Unsupported(format!(
                        "table `{}` has no primary key column",
                        parsed.table
                    ))
                })?;
            (schema, pk_name)
        };
        if let Some(where_raw) = &parsed.where_clause {
            if let Some(pk_raw) = point_predicate(where_raw, &pk_name)? {
                if let Ok(pk) = pk_raw.coerce_for_column(schema.columns[schema.pk_idx].col_type) {
                    let shard = self.routing.shard_for_key(&encode_key_value(&pk));
                    let results = self.shards[shard].execute_sql(sql)?;
                    return Ok(results
                        .into_iter()
                        .next()
                        .unwrap_or(QueryResult::Command { tag: String::new() }));
                }
            }
        }
        // Scatter/gather path.
        let has_aggregate = contains_aggregate_fn(&parsed.select_list)?;
        if parsed.having.is_some() || has_aggregate || parsed.group_by.is_some() {
            self.execute_scatter_aggregate(&parsed, &schema)
        } else {
            self.execute_scatter_rows(&parsed)
        }
    }

    fn execute_scatter_rows(&mut self, parsed: &ParsedSelect) -> Result<QueryResult, RouterError> {
        let order_terms = match &parsed.order_by {
            Some(raw) => parse_order_terms(raw)?,
            None => Vec::new(),
        };
        let mut shard_sql = format!("SELECT {} FROM {}", parsed.select_list, parsed.table);
        if let Some(where_raw) = &parsed.where_clause {
            shard_sql.push_str(" WHERE ");
            shard_sql.push_str(where_raw);
        }
        if let Some(order_raw) = &parsed.order_by {
            shard_sql.push_str(" ORDER BY ");
            shard_sql.push_str(order_raw);
        }
        let mut columns: Option<Vec<(String, ColumnType)>> = None;
        let mut rows: Vec<Vec<Value>> = Vec::new();
        for shard in 0..self.shard_count {
            let results = self.shards[shard].execute_sql(&shard_sql)?;
            let Some(QueryResult::Rows {
                columns: shard_cols,
                rows: shard_rows,
                ..
            }) = results.into_iter().next()
            else {
                return Err(RouterError::Sql(format!(
                    "shard {shard} did not return rows for scatter SELECT"
                )));
            };
            match &columns {
                None => columns = Some(shard_cols),
                Some(expected) => {
                    if expected != &shard_cols {
                        return Err(RouterError::Sql(format!(
                            "shard {shard} returned divergent columns for scatter SELECT"
                        )));
                    }
                }
            }
            rows.extend(shard_rows);
        }
        let columns = columns.unwrap_or_default();
        let order_indices = resolve_order_indices(&order_terms, &columns)?;
        if !order_indices.is_empty() || parsed.distinct {
            sort_rows_by(&mut rows, &order_indices);
        } else {
            // SQL leaves unordered results unspecified; use a deterministic total order.
            sort_rows_by(
                &mut rows,
                &(0..columns.len()).map(|i| (i, true)).collect::<Vec<_>>(),
            );
        }
        if parsed.distinct {
            rows = dedup_rows(rows);
        }
        let rows = apply_offset_limit(rows, parsed.offset, parsed.limit);
        Ok(QueryResult::Rows {
            columns,
            rows,
            plan: ScanPlan::FullTableScan,
        })
    }

    fn execute_scatter_aggregate(
        &mut self,
        parsed: &ParsedSelect,
        schema: &TableSchema,
    ) -> Result<QueryResult, RouterError> {
        if parsed.having.is_some() {
            return Err(RouterError::Unsupported(
                "HAVING is not supported in scatter aggregate SELECT".to_string(),
            ));
        }
        if parsed.distinct {
            return Err(RouterError::Unsupported(
                "DISTINCT is not supported in scatter aggregate SELECT".to_string(),
            ));
        }
        let group_cols = match &parsed.group_by {
            Some(raw) => parse_group_columns(raw)?,
            None => Vec::new(),
        };
        let select_tokens = tokenize(&parsed.select_list)?;
        let items_tokens = split_top_level_tokens(&select_tokens, ",");
        let mut items: Vec<AggSelectItem> = Vec::with_capacity(items_tokens.len());
        let mut agg_specs: Vec<AggSpec> = Vec::new();
        for (start, end) in items_tokens {
            if start >= end {
                return Err(RouterError::Unsupported(
                    "empty SELECT item in aggregate query".to_string(),
                ));
            }
            let mut slice = &select_tokens[start..end];
            let mut alias = None;
            let mut depth = 0usize;
            let mut as_idx = None;
            for (i, tok) in slice.iter().enumerate() {
                if tok.is_sym("(") {
                    depth += 1;
                } else if tok.is_sym(")") {
                    depth = depth.saturating_sub(1);
                } else if depth == 0 && tok.is_word("AS") {
                    as_idx = Some(i);
                }
            }
            if let Some(pos) = as_idx {
                if pos + 2 != slice.len() {
                    return Err(RouterError::Unsupported(
                        "malformed SELECT item alias".to_string(),
                    ));
                }
                let alias_word = slice[pos + 1]
                    .identifier()
                    .ok_or_else(|| {
                        RouterError::Unsupported("alias must be an identifier".to_string())
                    })?
                    .to_string();
                alias = Some(alias_word);
                slice = &slice[..pos];
            }
            if let Some(col) = parse_column_ref(slice) {
                if !group_cols.iter().any(|g| g.eq_ignore_ascii_case(&col)) {
                    return Err(RouterError::Unsupported(format!(
                        "column `{col}` must appear in GROUP BY for scatter aggregate SELECT"
                    )));
                }
                items.push(AggSelectItem::Column { name: col, alias });
                continue;
            }
            let spec = parse_agg_call(slice)?;
            let agg_index = agg_specs.len();
            agg_specs.push(spec);
            items.push(AggSelectItem::Aggregate {
                index: agg_index,
                alias,
            });
        }
        if agg_specs.is_empty() && group_cols.is_empty() {
            return Err(RouterError::Unsupported(
                "aggregate scatter SELECT has no aggregates".to_string(),
            ));
        }
        let mut partial_select: Vec<String> = Vec::new();
        for col in &group_cols {
            partial_select.push(col.clone());
        }
        let mut partial_widths = Vec::with_capacity(agg_specs.len());
        for spec in &agg_specs {
            match &spec.arg {
                AggArg::Star => {
                    partial_select.push("COUNT(*)".to_string());
                    partial_widths.push(1usize);
                }
                AggArg::Column(col) => {
                    if find_column_type(schema, col).is_none() {
                        return Err(RouterError::Sql(format!(
                            "unknown column `{col}` in aggregate"
                        )));
                    }
                    match spec.kind {
                        AggKind::Count => {
                            partial_select.push(format!("COUNT({col})"));
                            partial_widths.push(1);
                        }
                        AggKind::Sum => {
                            partial_select.push(format!("SUM({col})"));
                            partial_widths.push(1);
                        }
                        AggKind::Min => {
                            partial_select.push(format!("MIN({col})"));
                            partial_widths.push(1);
                        }
                        AggKind::Max => {
                            partial_select.push(format!("MAX({col})"));
                            partial_widths.push(1);
                        }
                        AggKind::Avg => {
                            partial_select.push(format!("SUM({col})"));
                            partial_select.push(format!("COUNT({col})"));
                            partial_widths.push(2);
                        }
                    }
                }
            }
        }
        let mut shard_sql = format!("SELECT {} FROM {}", partial_select.join(", "), parsed.table);
        if let Some(where_raw) = &parsed.where_clause {
            shard_sql.push_str(" WHERE ");
            shard_sql.push_str(where_raw);
        }
        if !group_cols.is_empty() {
            shard_sql.push_str(" GROUP BY ");
            shard_sql.push_str(&group_cols.join(", "));
        }
        let mut groups: BTreeMap<GroupKey, Vec<MergedAgg>> = BTreeMap::new();
        for shard in 0..self.shard_count {
            let results = self.shards[shard].execute_sql(&shard_sql)?;
            let Some(QueryResult::Rows { rows, .. }) = results.into_iter().next() else {
                return Err(RouterError::Sql(format!(
                    "shard {shard} did not return rows for aggregate SELECT"
                )));
            };
            let expected_width = group_cols.len() + partial_widths.iter().sum::<usize>();
            for row in rows {
                if row.len() != expected_width {
                    return Err(RouterError::Sql(format!(
                        "shard {shard} aggregate row width {} != expected {expected_width}",
                        row.len()
                    )));
                }
                let key = GroupKey(row[..group_cols.len()].to_vec());
                let entry = groups
                    .entry(key)
                    .or_insert_with(|| agg_specs.iter().map(|s| MergedAgg::new(s)).collect());
                let mut cursor = group_cols.len();
                for (idx, spec) in agg_specs.iter().enumerate() {
                    let width = partial_widths[idx];
                    entry[idx].merge(spec, &row[cursor..cursor + width])?;
                    cursor += width;
                }
            }
        }
        // Global aggregate over an empty table still returns one row.
        if group_cols.is_empty() && groups.is_empty() {
            groups.insert(
                GroupKey(Vec::new()),
                agg_specs.iter().map(|s| MergedAgg::new(s)).collect(),
            );
        }
        // Build output columns from table schema.
        let mut out_columns: Vec<(String, ColumnType)> = Vec::with_capacity(items.len());
        for item in &items {
            match item {
                AggSelectItem::Column { name, alias } => {
                    let col_type = find_column_type(schema, name)
                        .ok_or_else(|| RouterError::Sql(format!("unknown column `{name}`")))?;
                    out_columns.push((alias.clone().unwrap_or_else(|| name.clone()), col_type));
                }
                AggSelectItem::Aggregate { index, alias } => {
                    let spec = &agg_specs[*index];
                    let name = alias
                        .clone()
                        .unwrap_or_else(|| spec.kind.name().to_string());
                    let col_type = match (&spec.kind, &spec.arg) {
                        (AggKind::Count, _) => ColumnType::Int,
                        (AggKind::Avg, _) => ColumnType::Float,
                        (_, AggArg::Column(col)) => {
                            find_column_type(schema, col).ok_or_else(|| {
                                RouterError::Sql(format!("unknown column `{col}` in aggregate"))
                            })?
                        }
                        (_, AggArg::Star) => ColumnType::Int,
                    };
                    out_columns.push((name, col_type));
                }
            }
        }
        let order_terms = match &parsed.order_by {
            Some(raw) => parse_order_terms(raw)?,
            None => Vec::new(),
        };
        let order_indices = resolve_order_indices(&order_terms, &out_columns)?;
        let mut out_rows = Vec::with_capacity(groups.len());
        for (key, states) in groups {
            let mut row = Vec::with_capacity(items.len());
            for item in &items {
                match item {
                    AggSelectItem::Column { name, .. } => {
                        let pos = group_cols
                            .iter()
                            .position(|g| g.eq_ignore_ascii_case(name))
                            .ok_or_else(|| {
                                RouterError::Unsupported(format!(
                                    "group column `{name}` is not in GROUP BY"
                                ))
                            })?;
                        row.push(key.0[pos].clone());
                    }
                    AggSelectItem::Aggregate { index, .. } => {
                        row.push(states[*index].finish(&agg_specs[*index]));
                    }
                }
            }
            out_rows.push(row);
        }
        if !order_indices.is_empty() || parsed.order_by.is_some() {
            sort_rows_by(&mut out_rows, &order_indices);
        }
        let out_rows = apply_offset_limit(out_rows, parsed.offset, parsed.limit);
        Ok(QueryResult::Rows {
            columns: out_columns,
            rows: out_rows,
            plan: ScanPlan::FullTableScan,
        })
    }

    // ---- transactions ----

    /// Prepares and atomically commits a list of DML statements. Single-shard
    /// statements use a shard-local `TableEngine` transaction; multi-shard writes
    /// use the quorum-replicated coordinator with marker-idempotent commit recovery.
    pub fn execute_transaction(
        &mut self,
        statements: &[&str],
    ) -> Result<SqlTxnOutcome, RouterError> {
        let tracked = self.begin_shard_capture()?;
        let result = self.execute_transaction_inner(statements);
        self.finish_shard_capture(tracked, result)
    }

    fn execute_transaction_inner(
        &mut self,
        statements: &[&str],
    ) -> Result<SqlTxnOutcome, RouterError> {
        let mut crash = |_cluster: &mut Self| {
            Err(RouterError::Sql(
                "deterministic crash injection requires the SimEnv cluster constructor"
                    .to_string(),
            ))
        };
        self.execute_transaction_impl(statements, None, &mut crash)
    }

    fn execute_transaction_impl(
        &mut self,
        statements: &[&str],
        fault: Option<TxnFault>,
        crash: &mut dyn FnMut(&mut Self) -> Result<(), RouterError>,
    ) -> Result<SqlTxnOutcome, RouterError> {
        self.ensure_idle()?;
        let (shard_ops, count) = self.route_dml_statements(statements)?;
        if count == 0 || shard_ops.is_empty() {
            return Err(RouterError::Unsupported(
                "transaction has no DML statements".to_string(),
            ));
        }
        if shard_ops.len() == 1 && fault.is_none() {
            let (&shard, ops) = shard_ops.iter().next().unwrap();
            let txn_id = self.allocate_txn_id()?;
            self.shards[shard].begin_transaction()?;
            for op in ops {
                if let Err(err) = self.shards[shard].execute_sql(op) {
                    let _ = self.shards[shard].rollback_transaction();
                    return Err(err.into());
                }
            }
            self.shards[shard].commit_transaction()?;
            return Ok(SqlTxnOutcome {
                txn_id,
                shards: vec![shard],
            });
        }
        let _txn_id = self.prepare_ops_impl(shard_ops, fault, crash)?;
        match fault {
            Some(fault) => self.commit_active_with_fault_impl(Some(fault), crash),
            None => self.commit_active_with_fault_impl(None, crash),
        }
    }

    /// Durably prepares a cross-shard (or single-shard) transaction and returns its
    /// id. While prepared, other SQL is rejected with [`RouterError::Conflict`].
    pub fn prepare_transaction(&mut self, statements: &[&str]) -> Result<u64, RouterError> {
        let tracked = self.begin_shard_capture()?;
        let result = self.prepare_transaction_inner(statements);
        self.finish_shard_capture(tracked, result)
    }

    fn prepare_transaction_inner(&mut self, statements: &[&str]) -> Result<u64, RouterError> {
        self.ensure_idle()?;
        if self.pending_reshard.is_some() {
            return Err(RouterError::Conflict(
                "cannot prepare a transaction while a resharding operation is in progress"
                    .to_string(),
            ));
        }
        let (shard_ops, count) = self.route_dml_statements(statements)?;
        if count == 0 || shard_ops.is_empty() {
            return Err(RouterError::Unsupported(
                "transaction has no DML statements".to_string(),
            ));
        }
        let mut crash = |_cluster: &mut Self| {
            Err(RouterError::Sql(
                "deterministic crash injection requires the SimEnv cluster constructor"
                    .to_string(),
            ))
        };
        self.prepare_ops_impl(shard_ops, None, &mut crash)
    }

    /// Commits a previously prepared transaction (durable Commit decision first).
    pub fn commit_prepared(&mut self, txn_id: u64) -> Result<SqlTxnOutcome, RouterError> {
        let tracked = self.begin_shard_capture()?;
        let result = self.commit_prepared_inner(txn_id);
        self.finish_shard_capture(tracked, result)
    }

    fn commit_prepared_inner(&mut self, txn_id: u64) -> Result<SqlTxnOutcome, RouterError> {
        let Some(active) = &self.active else {
            return Err(RouterError::TxnNotFound(txn_id));
        };
        if active.txn_id != txn_id {
            return Err(RouterError::Conflict(format!(
                "transaction {} is prepared, not {txn_id}",
                active.txn_id
            )));
        }
        let mut crash = |_cluster: &mut Self| {
            Err(RouterError::Sql(
                "deterministic crash injection requires the SimEnv cluster constructor"
                    .to_string(),
            ))
        };
        self.commit_active_with_fault_impl(None, &mut crash)
    }

    /// Aborts a previously prepared transaction, rolling back all prepared shards.
    pub fn abort_prepared(&mut self, txn_id: u64) -> Result<(), RouterError> {
        let tracked = self.begin_shard_capture()?;
        let result = self.abort_prepared_inner(txn_id);
        self.finish_shard_capture(tracked, result)
    }

    fn abort_prepared_inner(&mut self, txn_id: u64) -> Result<(), RouterError> {
        let Some(active) = &self.active else {
            return Err(RouterError::TxnNotFound(txn_id));
        };
        if active.txn_id != txn_id {
            return Err(RouterError::Conflict(format!(
                "transaction {} is prepared, not {txn_id}",
                active.txn_id
            )));
        }
        let active = self.active.take().unwrap();
        for &shard in &active.prepared {
            let _ = self.shards[shard].rollback_transaction();
        }
        self.delete_intent(active.txn_id)?;
        Ok(())
    }

    fn prepare_ops_impl(
        &mut self,
        shard_ops: BTreeMap<usize, Vec<String>>,
        fault: Option<TxnFault>,
        crash: &mut dyn FnMut(&mut Self) -> Result<(), RouterError>,
    ) -> Result<u64, RouterError> {
        self.ensure_idle()?;
        let txn_id = self.allocate_txn_id()?;
        let intent = CoordinatorTxn {
            txn_id,
            status: TxnStatus::Preparing,
            shard_ops: shard_ops.clone(),
        };
        self.write_intent(&intent)?;
        if fault == Some(TxnFault::CrashAfterPrepareIntent) {
            crash(self)?;
            return Err(RouterError::SimulatedCrash);
        }
        let mut prepared: Vec<usize> = Vec::new();
        for (&shard, ops) in &shard_ops {
            if let Some(TxnFault::FailPrepareShard(target)) = fault {
                if target == shard {
                    for &s in &prepared {
                        let _ = self.shards[s].rollback_transaction();
                    }
                    let _ = self.delete_intent(txn_id);
                    return Err(RouterError::Sql(format!(
                        "injected prepare failure on shard {shard}"
                    )));
                }
            }
            if let Err(err) = self.prepare_one_shard(shard, txn_id, ops) {
                for &s in &prepared {
                    let _ = self.shards[s].rollback_transaction();
                }
                let _ = self.shards[shard].rollback_transaction();
                let _ = self.delete_intent(txn_id);
                return Err(err);
            }
            prepared.push(shard);
            if let Some(TxnFault::CrashAfterPartialPrepare(k)) = fault {
                if prepared.len() >= k {
                    crash(self)?;
                    return Err(RouterError::SimulatedCrash);
                }
            }
        }
        if fault == Some(TxnFault::CrashAfterPrepareBeforeDecision) {
            crash(self)?;
            return Err(RouterError::SimulatedCrash);
        }
        self.active = Some(ActiveTxn {
            txn_id,
            shard_ops,
            prepared,
        });
        Ok(txn_id)
    }

    fn prepare_one_shard(
        &mut self,
        shard: usize,
        txn_id: u64,
        ops: &[String],
    ) -> Result<(), RouterError> {
        let engine = &mut self.shards[shard];
        engine.begin_transaction()?;
        let result = (|| -> Result<(), SchemaError> {
            engine.execute_sql(&format!(
                "INSERT INTO {TXN_MARKER_TABLE} (txn_id) VALUES ({txn_id})"
            ))?;
            for op in ops {
                engine.execute_sql(op)?;
            }
            Ok(())
        })();
        if let Err(err) = result {
            let _ = engine.rollback_transaction();
            return Err(schema_err(err.into(), &format!("prepare shard {shard}")));
        }
        Ok(())
    }

    fn commit_active_with_fault_impl(
        &mut self,
        fault: Option<TxnFault>,
        crash: &mut dyn FnMut(&mut Self) -> Result<(), RouterError>,
    ) -> Result<SqlTxnOutcome, RouterError> {
        let Some(active) = self.active.clone() else {
            return Err(RouterError::TxnNotFound(0));
        };
        let intent = CoordinatorTxn {
            txn_id: active.txn_id,
            status: TxnStatus::Commit,
            shard_ops: active.shard_ops.clone(),
        };
        self.write_intent(&intent)?;
        if fault == Some(TxnFault::CrashAfterDecisionBeforeCommit) {
            crash(self)?;
            return Err(RouterError::SimulatedCrash);
        }
        let mut committed = 0usize;
        for &shard in &active.prepared {
            self.shards[shard].commit_transaction()?;
            committed += 1;
            if let Some(TxnFault::CrashAfterShardCommit(k)) = fault {
                if committed >= k {
                    crash(self)?;
                    return Err(RouterError::SimulatedCrash);
                }
            }
        }
        self.delete_intent(active.txn_id)?;
        self.active = None;
        let mut shards: Vec<usize> = active.shard_ops.keys().copied().collect();
        shards.sort_unstable();
        Ok(SqlTxnOutcome {
            txn_id: active.txn_id,
            shards,
        })
    }

    fn execute_routed_transaction(
        &mut self,
        shard_ops: BTreeMap<usize, Vec<String>>,
    ) -> Result<SqlTxnOutcome, RouterError> {
        let mut crash = |_cluster: &mut Self| {
            Err(RouterError::Sql(
                "deterministic crash injection requires the SimEnv cluster constructor"
                    .to_string(),
            ))
        };
        self.prepare_ops_impl(shard_ops, None, &mut crash)?;
        self.commit_active_with_fault_impl(None, &mut crash)
    }

    // ---- recovery ----

    /// Resolves all durable transaction intents: Preparing/Abort intents are
    /// aborted (no shard may have applied them), Commit intents are applied
    /// idempotently using marker rows, and then removed.
    pub fn recover(&mut self) -> Result<RecoveryReport, RouterError> {
        let tracked = self.begin_shard_capture()?;
        let result = self.recover_inner();
        self.finish_shard_capture(tracked, result)
    }

    fn recover_inner(&mut self) -> Result<RecoveryReport, RouterError> {
        let mut crash = |_cluster: &mut Self| {
            Err(RouterError::Sql(
                "deterministic crash injection requires the SimEnv cluster constructor"
                    .to_string(),
            ))
        };
        self.recover_impl(None, &mut crash)
    }

    fn recover_impl(
        &mut self,
        crash_after: Option<usize>,
        crash: &mut dyn FnMut(&mut Self) -> Result<(), RouterError>,
    ) -> Result<RecoveryReport, RouterError> {
        if self.active.is_some() {
            return Err(RouterError::Conflict(
                "active prepared transaction must be committed or aborted before recovery"
                    .to_string(),
            ));
        }
        let intents = self.load_intents()?;
        let mut report = RecoveryReport::default();
        let mut applied_shards = 0usize;
        for txn in intents {
            self.next_txn_id = self.next_txn_id.max(txn.txn_id + 1);
            match txn.status {
                TxnStatus::Preparing | TxnStatus::Abort => {
                    self.delete_intent(txn.txn_id)?;
                    report.aborted.push(txn.txn_id);
                }
                TxnStatus::Commit => {
                    for (&shard, ops) in &txn.shard_ops {
                        if self.shard_has_marker(shard, txn.txn_id)? {
                            continue;
                        }
                        let engine = &mut self.shards[shard];
                        engine.begin_transaction()?;
                        let result = (|| -> Result<(), SchemaError> {
                            engine.execute_sql(&format!(
                                "INSERT INTO {TXN_MARKER_TABLE} (txn_id) VALUES ({})",
                                txn.txn_id
                            ))?;
                            for op in ops {
                                engine.execute_sql(op)?;
                            }
                            Ok(())
                        })();
                        if let Err(err) = result {
                            let _ = engine.rollback_transaction();
                            return Err(schema_err(
                                err.into(),
                                &format!("recover commit shard {shard} txn {}", txn.txn_id),
                            ));
                        }
                        engine.commit_transaction()?;
                        applied_shards += 1;
                        if let Some(limit) = crash_after {
                            if applied_shards >= limit {
                                crash(self)?;
                                return Err(RouterError::SimulatedCrash);
                            }
                        }
                    }
                    self.delete_intent(txn.txn_id)?;
                    report.committed.push(txn.txn_id);
                }
            }
        }
        self.refresh_next_txn_id()?;
        Ok(report)
    }

    fn shard_has_marker(&mut self, shard: usize, txn_id: u64) -> Result<bool, RouterError> {
        let sql = format!("SELECT txn_id FROM {TXN_MARKER_TABLE} WHERE txn_id = {txn_id}");
        let results = self.shards[shard].execute_sql(&sql)?;
        match results.into_iter().next() {
            Some(QueryResult::Rows { rows, .. }) => Ok(!rows.is_empty()),
            _ => Ok(false),
        }
    }

    pub fn pending_intents(&mut self) -> Result<Vec<u64>, RouterError> {
        Ok(self.load_intents()?.into_iter().map(|t| t.txn_id).collect())
    }
}

impl SqlShardCluster<SimEnv> {
    pub fn execute_transaction_with_fault(
        &mut self,
        statements: &[&str],
        fault: Option<TxnFault>,
    ) -> Result<SqlTxnOutcome, RouterError> {
        let mut crash = |cluster: &mut Self| cluster.crash_and_reopen();
        self.execute_transaction_impl(statements, fault, &mut crash)
    }

    /// Recovery with deterministic crash injection after applying `n` shards.
    pub fn recover_with_crash_after_shards(
        &mut self,
        n: usize,
    ) -> Result<RecoveryReport, RouterError> {
        let mut crash = |cluster: &mut Self| cluster.crash_and_reopen();
        self.recover_impl(Some(n), &mut crash)
    }

    /// Simulates an abrupt crash: rolls back/drops all open shard transactions,
    /// crashes every durable environment, and reopens shards/coordinator journals
    /// from durable files (reloading routing/reshard state and txn high-water).
    pub fn crash_and_reopen(&mut self) -> Result<(), RouterError> {
        self.active = None;
        let old_shards = std::mem::take(&mut self.shards);
        let prefixes = self.shard_prefixes.clone();
        let mut reopened = Vec::with_capacity(old_shards.len());
        for (i, engine) in old_shards.into_iter().enumerate() {
            let mut env = engine.into_env().ok_or_else(|| {
                RouterError::Sql(format!("shard {i} engine does not own its environment"))
            })?;
            env.crash();
            let engine = TableEngine::open_owned(env, &prefixes[i])
                .map_err(|e| schema_err(e.into(), &format!("reopen shard {i}")))?;
            reopened.push(engine);
        }
        for coordinator in &mut self.coordinators {
            coordinator.crash();
        }
        self.shards = reopened;
        self.load_persisted_state()?;
        Ok(())
    }
}

fn status_rank(status: TxnStatus) -> u8 {
    match status {
        TxnStatus::Preparing => 0,
        TxnStatus::Commit => 1,
        TxnStatus::Abort => 2,
    }
}

fn encode_coord_meta(last_allocated: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(20);
    out.extend_from_slice(&COORD_META_MAGIC.to_le_bytes());
    out.extend_from_slice(&1u32.to_le_bytes());
    out.extend_from_slice(&last_allocated.to_le_bytes());
    let crc = crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

fn decode_coord_meta(bytes: &[u8]) -> Result<u64, String> {
    if bytes.len() != 20 {
        return Err("invalid coordinator metadata size".to_string());
    }
    let stored = u32::from_le_bytes(bytes[16..20].try_into().unwrap());
    if crc32c(&bytes[..16]) != stored {
        return Err("coordinator metadata CRC32C mismatch".to_string());
    }
    if u32::from_le_bytes(bytes[0..4].try_into().unwrap()) != COORD_META_MAGIC {
        return Err("invalid coordinator metadata magic".to_string());
    }
    if u32::from_le_bytes(bytes[4..8].try_into().unwrap()) != 1 {
        return Err("unsupported coordinator metadata version".to_string());
    }
    Ok(u64::from_le_bytes(bytes[8..16].try_into().unwrap()))
}

fn parse_intent_id(path: &str) -> Option<u64> {
    let rest = path
        .strip_prefix(INTENT_PREFIX)?
        .strip_suffix(INTENT_SUFFIX)?;
    rest.parse::<u64>().ok()
}

/// Splits a SQL script into semicolon-terminated statements using the router's
/// string/comment-aware splitter (shared by PGWire session handling).
pub fn split_sql_statements(sql: &str) -> Result<Vec<String>, RouterError> {
    split_statements(sql)
}

fn split_statements(sql: &str) -> Result<Vec<String>, RouterError> {
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut in_str = false;
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if in_str {
            if b == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_str = false;
            }
            i += 1;
            continue;
        }
        if b == b'\'' {
            in_str = true;
            i += 1;
            continue;
        }
        if b == b';' {
            let stmt = sql[start..i].trim();
            if !stmt.is_empty() {
                out.push(stmt.to_string());
            }
            start = i + 1;
        }
        i += 1;
    }
    if in_str {
        return Err(RouterError::Unsupported(
            "unterminated SQL string literal".to_string(),
        ));
    }
    let tail = sql[start..].trim();
    if !tail.is_empty() {
        out.push(tail.to_string());
    }
    Ok(out)
}

fn strip_trailing_semicolon(sql: &str) -> &str {
    sql.trim().trim_end_matches(';').trim()
}

fn contains_aggregate_fn(select_list: &str) -> Result<bool, RouterError> {
    let tokens = tokenize(select_list)?;
    for i in 0..tokens.len() {
        if let Some(word) = tokens[i].word() {
            if matches!(
                word.to_ascii_lowercase().as_str(),
                "count" | "sum" | "min" | "max" | "avg"
            ) && tokens.get(i + 1).map_or(false, |t| t.is_sym("("))
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn parse_group_columns(raw: &str) -> Result<Vec<String>, RouterError> {
    let tokens = tokenize(raw)?;
    let mut cols = Vec::new();
    for (start, end) in split_top_level_tokens(&tokens, ",") {
        let slice = &tokens[start..end];
        let col = parse_column_ref(slice).ok_or_else(|| {
            RouterError::Unsupported(
                "GROUP BY in scatter mode only supports column references".to_string(),
            )
        })?;
        cols.push(col);
    }
    if cols.is_empty() {
        return Err(RouterError::Unsupported("empty GROUP BY".to_string()));
    }
    Ok(cols)
}

#[derive(Debug, Clone)]
enum OrderKey {
    Ordinal(usize),
    Name(String),
}

#[derive(Debug, Clone)]
struct OrderTerm {
    key: OrderKey,
    asc: bool,
}

fn parse_order_terms(raw: &str) -> Result<Vec<OrderTerm>, RouterError> {
    let tokens = tokenize(raw)?;
    let mut terms = Vec::new();
    for (start, end) in split_top_level_tokens(&tokens, ",") {
        let mut slice = &tokens[start..end];
        if slice.is_empty() {
            return Err(RouterError::Unsupported("empty ORDER BY term".to_string()));
        }
        let mut asc = true;
        if let Some(last) = slice.last() {
            if last.is_word("ASC") {
                slice = &slice[..slice.len() - 1];
            } else if last.is_word("DESC") {
                asc = false;
                slice = &slice[..slice.len() - 1];
            }
        }
        let key = if slice.len() == 1 {
            match &slice[0].kind {
                TokKind::Number(n) => {
                    let ord = n.parse::<usize>().map_err(|_| {
                        RouterError::Unsupported(format!("invalid ORDER BY ordinal `{n}`"))
                    })?;
                    if ord == 0 {
                        return Err(RouterError::Unsupported(
                            "ORDER BY ordinal must be >= 1".to_string(),
                        ));
                    }
                    OrderKey::Ordinal(ord - 1)
                }
                TokKind::Word(w) => OrderKey::Name(w.clone()),
                TokKind::Quoted(w) => OrderKey::Name(w.clone()),
                _ => {
                    return Err(RouterError::Unsupported(
                        "ORDER BY term must be a column/alias or ordinal".to_string(),
                    ))
                }
            }
        } else if let Some(col) = parse_column_ref(slice) {
            OrderKey::Name(col)
        } else {
            return Err(RouterError::Unsupported(
                "ORDER BY in scatter mode only supports column references/ordinals".to_string(),
            ));
        };
        terms.push(OrderTerm { key, asc });
    }
    Ok(terms)
}

fn resolve_order_indices(
    terms: &[OrderTerm],
    columns: &[(String, ColumnType)],
) -> Result<Vec<(usize, bool)>, RouterError> {
    let mut out = Vec::with_capacity(terms.len());
    for term in terms {
        let idx = match &term.key {
            OrderKey::Ordinal(i) => {
                if *i >= columns.len() {
                    return Err(RouterError::Unsupported(format!(
                        "ORDER BY ordinal {} out of range",
                        i + 1
                    )));
                }
                *i
            }
            OrderKey::Name(name) => columns
                .iter()
                .position(|(n, _)| n.eq_ignore_ascii_case(name))
                .ok_or_else(|| {
                    RouterError::Unsupported(format!(
                        "scatter ORDER BY column `{name}` must appear in the projected result"
                    ))
                })?,
        };
        out.push((idx, term.asc));
    }
    Ok(out)
}

fn sort_rows_by(rows: &mut [Vec<Value>], order: &[(usize, bool)]) {
    rows.sort_by(|a, b| {
        for &(idx, asc) in order {
            let ord = match (a.get(idx), b.get(idx)) {
                (Some(x), Some(y)) => cmp_value(x, y),
                (None, None) => Ordering::Equal,
                (None, Some(_)) => Ordering::Less,
                (Some(_), None) => Ordering::Greater,
            };
            let ord = if asc { ord } else { ord.reverse() };
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    });
}

fn rows_equal(a: &[Value], b: &[Value]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(x, y)| cmp_value(x, y) == Ordering::Equal)
}

fn dedup_rows(rows: Vec<Vec<Value>>) -> Vec<Vec<Value>> {
    let mut out: Vec<Vec<Value>> = Vec::with_capacity(rows.len());
    for row in rows {
        if !out.iter().any(|existing| rows_equal(existing, &row)) {
            out.push(row);
        }
    }
    out
}

fn apply_offset_limit(
    rows: Vec<Vec<Value>>,
    offset: Option<usize>,
    limit: Option<usize>,
) -> Vec<Vec<Value>> {
    let start = offset.unwrap_or(0).min(rows.len());
    let mut iter = rows.into_iter().skip(start);
    match limit {
        Some(limit) => iter.by_ref().take(limit).collect(),
        None => iter.collect(),
    }
}

// ---- aggregate scatter helpers ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AggKind {
    Count,
    Sum,
    Min,
    Max,
    Avg,
}

impl AggKind {
    fn name(self) -> &'static str {
        match self {
            AggKind::Count => "count",
            AggKind::Sum => "sum",
            AggKind::Min => "min",
            AggKind::Max => "max",
            AggKind::Avg => "avg",
        }
    }
}

#[derive(Debug, Clone)]
enum AggArg {
    Star,
    Column(String),
}

#[derive(Debug, Clone)]
struct AggSpec {
    kind: AggKind,
    arg: AggArg,
}

#[derive(Debug, Clone)]
enum AggSelectItem {
    Column { name: String, alias: Option<String> },
    Aggregate { index: usize, alias: Option<String> },
}

fn parse_agg_call(tokens: &[Token]) -> Result<AggSpec, RouterError> {
    if tokens.len() < 4 {
        return Err(RouterError::Unsupported(
            "scatter aggregate SELECT supports only plain COUNT/SUM/MIN/MAX/AVG(...) items"
                .to_string(),
        ));
    }
    let func = tokens[0]
        .word()
        .ok_or_else(|| RouterError::Unsupported("expected aggregate function".to_string()))?
        .to_ascii_lowercase();
    let kind = match func.as_str() {
        "count" => AggKind::Count,
        "sum" => AggKind::Sum,
        "min" => AggKind::Min,
        "max" => AggKind::Max,
        "avg" => AggKind::Avg,
        _ => {
            return Err(RouterError::Unsupported(format!(
                "unsupported scatter aggregate function `{func}`"
            )))
        }
    };
    if !tokens[1].is_sym("(") || !tokens[tokens.len() - 1].is_sym(")") {
        return Err(RouterError::Unsupported(
            "malformed aggregate call in scatter SELECT".to_string(),
        ));
    }
    let inner = &tokens[2..tokens.len() - 1];
    let arg = if inner.len() == 1 && inner[0].is_sym("*") {
        if kind != AggKind::Count {
            return Err(RouterError::Unsupported(
                "only COUNT(*) accepts `*` in scatter aggregate SELECT".to_string(),
            ));
        }
        AggArg::Star
    } else if let Some(col) = parse_column_ref(inner) {
        AggArg::Column(col)
    } else {
        return Err(RouterError::Unsupported(
            "scatter aggregate arguments must be a column reference or *".to_string(),
        ));
    };
    Ok(AggSpec { kind, arg })
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct GroupKey(Vec<Value>);

impl Ord for GroupKey {
    fn cmp(&self, other: &Self) -> Ordering {
        for (a, b) in self.0.iter().zip(&other.0) {
            let ord = cmp_value(a, b);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        self.0.len().cmp(&other.0.len())
    }
}

impl PartialOrd for GroupKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone)]
enum MergedAgg {
    Count(i64),
    Sum {
        has: bool,
        all_int: bool,
        int_sum: i64,
        float_sum: f64,
    },
    Min(Option<Value>),
    Max(Option<Value>),
    Avg {
        count: i64,
        sum: f64,
    },
}

impl MergedAgg {
    fn new(spec: &AggSpec) -> Self {
        match spec.kind {
            AggKind::Count => MergedAgg::Count(0),
            AggKind::Sum => MergedAgg::Sum {
                has: false,
                all_int: true,
                int_sum: 0,
                float_sum: 0.0,
            },
            AggKind::Min => MergedAgg::Min(None),
            AggKind::Max => MergedAgg::Max(None),
            AggKind::Avg => MergedAgg::Avg { count: 0, sum: 0.0 },
        }
    }

    fn merge(&mut self, spec: &AggSpec, partials: &[Value]) -> Result<(), RouterError> {
        match self {
            MergedAgg::Count(count) => match partials.first() {
                Some(Value::Int(v)) => *count += *v,
                Some(Value::Null) | None => {}
                other => {
                    return Err(RouterError::Sql(format!(
                        "unexpected COUNT partial {other:?}"
                    )))
                }
            },
            MergedAgg::Sum {
                has,
                all_int,
                int_sum,
                float_sum,
            } => match partials.first() {
                Some(Value::Int(v)) => {
                    if !*has {
                        *has = true;
                        *all_int = true;
                        *int_sum = 0;
                        *float_sum = 0.0;
                    }
                    if *all_int {
                        *int_sum = int_sum.wrapping_add(*v);
                    } else {
                        *float_sum += *v as f64;
                    }
                }
                Some(Value::Float(v)) => {
                    if !*has {
                        *has = true;
                        *all_int = false;
                        *int_sum = 0;
                        *float_sum = 0.0;
                    }
                    if *all_int {
                        *float_sum = *int_sum as f64;
                        *all_int = false;
                    }
                    *float_sum += *v;
                }
                Some(Value::Null) | None => {}
                other => {
                    return Err(RouterError::Sql(format!(
                        "unexpected SUM partial {other:?}"
                    )))
                }
            },
            MergedAgg::Min(best) => {
                if let Some(value) = partials.first() {
                    if !value.is_null() {
                        match best {
                            None => *best = Some(value.clone()),
                            Some(current) => {
                                if cmp_value(value, current) == Ordering::Less {
                                    *best = Some(value.clone());
                                }
                            }
                        }
                    }
                }
            }
            MergedAgg::Max(best) => {
                if let Some(value) = partials.first() {
                    if !value.is_null() {
                        match best {
                            None => *best = Some(value.clone()),
                            Some(current) => {
                                if cmp_value(value, current) == Ordering::Greater {
                                    *best = Some(value.clone());
                                }
                            }
                        }
                    }
                }
            }
            MergedAgg::Avg { count, sum } => {
                if partials.len() != 2 {
                    return Err(RouterError::Sql(
                        "AVG merge expected SUM and COUNT partials".to_string(),
                    ));
                }
                let part_count = match &partials[1] {
                    Value::Int(v) => *v,
                    Value::Null => 0,
                    other => {
                        return Err(RouterError::Sql(format!(
                            "unexpected AVG COUNT partial {other:?}"
                        )))
                    }
                };
                if part_count > 0 {
                    match &partials[0] {
                        Value::Int(v) => *sum += *v as f64,
                        Value::Float(v) => *sum += *v,
                        Value::Null => {}
                        other => {
                            return Err(RouterError::Sql(format!(
                                "unexpected AVG SUM partial {other:?}"
                            )))
                        }
                    }
                    *count += part_count;
                }
            }
        }
        let _ = spec;
        Ok(())
    }

    fn finish(&self, spec: &AggSpec) -> Value {
        let _ = spec;
        match self {
            MergedAgg::Count(c) => Value::Int(*c),
            MergedAgg::Sum {
                has,
                all_int,
                int_sum,
                float_sum,
            } => {
                if !*has {
                    Value::Null
                } else if *all_int {
                    Value::Int(*int_sum)
                } else {
                    Value::Float(*float_sum)
                }
            }
            MergedAgg::Min(best) | MergedAgg::Max(best) => best.clone().unwrap_or(Value::Null),
            MergedAgg::Avg { count, sum } => {
                if *count == 0 {
                    Value::Null
                } else {
                    Value::Float(*sum / *count as f64)
                }
            }
        }
    }
}
