//! PostgreSQL Wire Protocol v3 message codec, stream server, and lightweight test client.

use std::collections::{BTreeMap, VecDeque};
use std::io::{self, ErrorKind, Read, Write};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::time::Instant;

use axion_hal::{Environment, IoError};
use axion_metrics::{
    timeout_exceeded, Metrics, QosError, QosLease, QosLimits, QosRegistry, QuotaUsage, ServiceClass,
};
use axion_schema::types::{format_date, format_timestamp, parse_date, parse_timestamp};
use axion_schema::{ColumnType, QueryResult, RowFilter, SchemaError, TableEngine, Value};
use axion_search::sql::execute_search_sql;

use crate::audit::AuditLog;
use crate::copy::{
    copy_field_literal, encode_copy_output, parse_copy_input, parse_copy_statement, CopyCommand,
    CopyDirection, CopyTarget,
};
use crate::auth::{
    check_session_sql_permission, generate_scram_nonce, scram_client_final, scram_client_first,
    scram_server_start, scram_verify_server_final, ApiKeyError, AuthRateLimiter, PgAuthConfig,
    PgRole, PgServerConfig, PgSession, SCRAM_SHA_256, SQLSTATE_QUOTA_EXCEEDED,
};
use crate::ldap::PasswordAuthenticator;

fn next_sql_word(sql: &str, start: usize) -> Option<(&str, usize)> {
    let bytes = sql.as_bytes();
    let mut i = start;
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
                return None;
            }
            continue;
        }
        break;
    }
    if i >= bytes.len() || !(bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
        return None;
    }
    let mut j = i + 1;
    while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
        j += 1;
    }
    Some((&sql[i..j], j))
}

/// Allocation-free equivalent of `axion_search::sql::is_search_sql`.
fn is_search_sql(sql: &str) -> bool {
    let Some((first, end)) = next_sql_word(sql, 0) else {
        return false;
    };
    if first.eq_ignore_ascii_case("search") {
        return true;
    }
    if first.eq_ignore_ascii_case("create")
        || first.eq_ignore_ascii_case("drop")
        || first.eq_ignore_ascii_case("show")
    {
        return next_sql_word(sql, end)
            .is_some_and(|(word, _)| word.eq_ignore_ascii_case("search"));
    }
    false
}

fn execute_sql_routed<E: Environment>(
    engine: &mut TableEngine<E>,
    sql: &str,
    filters: &[RowFilter],
) -> Result<Vec<QueryResult>, SchemaError> {
    if is_search_sql(sql) {
        if engine.transaction_aborted() {
            return Err(SchemaError::TransactionAborted);
        }
        let result = execute_search_sql(engine, sql, filters);
        if result.is_err() {
            engine.mark_transaction_error();
        }
        result
    } else {
        engine.execute_sql_with_row_filters(sql, filters)
    }
}

fn graph_sql_execute(
    hook: &Arc<dyn crate::GraphSqlHook>,
    sql: &str,
    read_only: bool,
) -> ExecOutcome {
    match hook.execute(sql, read_only) {
        Ok(out) => (
            Ok(out.results),
            if out.in_transaction { b'T' } else { b'I' },
        ),
        Err(err) => (
            Err(err),
            if hook.in_transaction() { b'E' } else { b'I' },
        ),
    }
}

fn route_execute<E: Environment>(
    engine: &mut TableEngine<E>,
    session: u64,
    sql: &str,
    filters: &[RowFilter],
    graph_hook: Option<&Arc<dyn crate::GraphSqlHook>>,
    read_only: bool,
    router: Option<&Arc<dyn crate::SqlRoutingHook<E>>>,
) -> Result<ExecOutcome, SchemaError> {
    if let Some(hook) = graph_hook {
        if hook.handles(sql) {
            return Ok(graph_sql_execute(hook, sql, read_only));
        }
    }
    if is_search_sql(sql) {
        return Ok(engine.run_in_session(session, |engine| {
            let result = execute_sql_routed(engine, sql, filters);
            let status = engine.transaction_status();
            (result, status)
        }));
    }
    if let Some(router) = router {
        if router.can_route(sql, filters) {
            let routed = engine.run_in_session(session, |engine| match router.route_sql(engine, sql, filters) {
                Ok(Some(results)) => Some((Ok(results), engine.transaction_status())),
                Ok(None) => None,
                Err(err) => {
                    engine.mark_transaction_error();
                    Some((Err(err), engine.transaction_status()))
                }
            });
            if let Some(outcome) = routed {
                return Ok(outcome);
            }
        }
    }
    let requests = [(session, sql, filters)];
    let (mut results, mut statuses) =
        engine.execute_sql_group_with_sessions_and_status(&requests)?;
    Ok((
        results.pop().unwrap_or_else(|| Ok(Vec::new())),
        statuses.pop().unwrap_or(b'I'),
    ))
}

fn check_permission_for(
    config: &PgServerConfig,
    session: &PgSession,
    sql: &str,
) -> Result<(), String> {
    if let Some(key_id) = &session.api_key_id {
        let now = unix_now_secs();
        match config.api_keys.get(key_id) {
            Some(meta) if meta.revoked => {
                return Err(format!("permission denied: API key {key_id} revoked"));
            }
            Some(meta) if meta.expires_at.is_some_and(|expires| expires <= now) => {
                return Err(format!("permission denied: API key {key_id} expired"));
            }
            Some(_) => {}
            None => {
                return Err(format!("permission denied: API key {key_id} revoked or unknown"));
            }
        }
    }
    if let Some(hook) = config.graph_hook.as_ref().filter(|h| h.handles(sql)) {
        if !session.table_scopes.is_empty() || !session.index_scopes.is_empty() {
            return Err(
                "permission denied: table/index-scoped API keys cannot execute graph SQL"
                    .to_string(),
            );
        }
        if session.role == PgRole::ReadOnly && hook.is_write(sql) {
            return Err(format!(
                "permission denied: role {} cannot execute graph write statements",
                session.role.as_str()
            ));
        }
        if !config.row_policies.is_empty()
            || !config.claim_policies.is_empty()
            || !config.tenant_policies.is_empty()
        {
            let filters = config.resolve_row_filters(session, sql)?;
            if !filters.is_empty() {
                return Err(
                    "permission denied: row-level/tenant policies do not apply to graph SQL"
                        .to_string(),
                );
            }
        }
        return Ok(());
    }
    check_session_sql_permission(session, sql)
}

const SSL_REQUEST_CODE: i32 = 80_877_103;
const CANCEL_REQUEST_CODE: i32 = 80_877_102;
const PROTOCOL_V3_CODE: i32 = 196_608; // 3.0

fn read_i32_be<R: Read>(r: &mut R) -> io::Result<i32> {
    let mut buf = [0u8; 4];
    r.read_exact(&mut buf)?;
    Ok(i32::from_be_bytes(buf))
}

fn read_u8_opt<R: Read>(r: &mut R) -> io::Result<Option<u8>> {
    let mut buf = [0u8; 1];
    match r.read(&mut buf) {
        Ok(0) => Ok(None),
        Ok(_) => Ok(Some(buf[0])),
        Err(e) if e.kind() == ErrorKind::UnexpectedEof => Ok(None),
        Err(e) => Err(e),
    }
}

fn write_msg<W: Write>(w: &mut W, tag: u8, body: &[u8]) -> io::Result<()> {
    let len = i32::try_from(4 + body.len())
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "message too large"))?;
    let len_bytes = len.to_be_bytes();
    // Keep small protocol messages in one stack buffer so raw sockets get one write.
    const STACK_FRAME: usize = 640;
    if body.len() <= STACK_FRAME - 5 {
        let mut frame = [0u8; STACK_FRAME];
        frame[0] = tag;
        frame[1..5].copy_from_slice(&len_bytes);
        frame[5..5 + body.len()].copy_from_slice(body);
        w.write_all(&frame[..5 + body.len()])
    } else {
        let mut header = [0u8; 5];
        header[0] = tag;
        header[1..5].copy_from_slice(&len_bytes);
        w.write_all(&header)?;
        w.write_all(body)
    }
}

/// Reusable per-connection write buffer. All protocol messages for one response are
/// appended here and sent with a single `write_all` when the protocol boundary flushes.
struct OutBuf<S> {
    inner: S,
    buf: Vec<u8>,
    rbuf: Vec<u8>,
    rpos: usize,
    rlen: usize,
}

impl<S: Read> Read for OutBuf<S> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        if self.rpos < self.rlen {
            let n = out.len().min(self.rlen - self.rpos);
            out[..n].copy_from_slice(&self.rbuf[self.rpos..self.rpos + n]);
            self.rpos += n;
            return Ok(n);
        }
        // Read a whole small frontend message (header + payload) in one recv.
        const READ_BUF: usize = 16 * 1024;
        if out.len() >= READ_BUF {
            return self.inner.read(out);
        }
        if self.rbuf.len() < READ_BUF {
            self.rbuf.resize(READ_BUF, 0);
        }
        let n = self.inner.read(&mut self.rbuf[..READ_BUF])?;
        if n == 0 {
            return Ok(0);
        }
        let copy = out.len().min(n);
        out[..copy].copy_from_slice(&self.rbuf[..copy]);
        self.rpos = copy;
        self.rlen = n;
        Ok(copy)
    }
}

impl<S: Write> Write for OutBuf<S> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn write_all(&mut self, data: &[u8]) -> io::Result<()> {
        self.buf.extend_from_slice(data);
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        if !self.buf.is_empty() {
            let result = self.inner.write_all(&self.buf);
            self.buf.clear();
            result?;
            if self.buf.capacity() > 1 << 20 {
                self.buf.shrink_to(64 * 1024);
            }
        }
        self.inner.flush()
    }
}

impl<S: Write> OutBuf<S> {
    fn new(inner: S) -> Self {
        Self {
            inner,
            buf: Vec::with_capacity(8 * 1024),
            rbuf: Vec::new(),
            rpos: 0,
            rlen: 0,
        }
    }

    fn start_msg(&mut self, tag: u8) -> usize {
        let pos = self.buf.len();
        self.buf.push(tag);
        self.buf.extend_from_slice(&[0u8; 4]);
        pos
    }

    fn finish_msg(&mut self, pos: usize) -> io::Result<()> {
        let len = i32::try_from(self.buf.len() - pos - 1)
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "message too large"))?;
        self.buf[pos + 1..pos + 5].copy_from_slice(&len.to_be_bytes());
        Ok(())
    }

    fn write_ready_for_query(&mut self, status: u8) -> io::Result<()> {
        let pos = self.start_msg(b'Z');
        self.buf.push(status);
        self.finish_msg(pos)
    }

    fn write_command_complete(&mut self, tag: &str) -> io::Result<()> {
        let pos = self.start_msg(b'C');
        self.buf.extend_from_slice(tag.as_bytes());
        self.buf.push(0);
        self.finish_msg(pos)
    }

    fn write_select_complete(&mut self, rows: usize) -> io::Result<()> {
        let pos = self.start_msg(b'C');
        self.buf.extend_from_slice(b"SELECT ");
        let mut digits = [0u8; 20];
        let mut idx = digits.len();
        let mut value = rows as u64;
        loop {
            idx -= 1;
            digits[idx] = b'0' + (value % 10) as u8;
            value /= 10;
            if value == 0 {
                break;
            }
        }
        self.buf.extend_from_slice(&digits[idx..]);
        self.buf.push(0);
        self.finish_msg(pos)
    }

    fn write_row_description(
        &mut self,
        columns: &[(String, ColumnType)],
        formats: Option<&[i16]>,
    ) -> io::Result<()> {
        let col_count = i16::try_from(columns.len())
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "too many columns"))?;
        let pos = self.start_msg(b'T');
        self.buf.extend_from_slice(&col_count.to_be_bytes());
        for (idx, (name, col_type)) in columns.iter().enumerate() {
            self.buf.extend_from_slice(name.as_bytes());
            self.buf.push(0);
            self.buf.extend_from_slice(&0i32.to_be_bytes());
            self.buf.extend_from_slice(&0i16.to_be_bytes());
            self.buf.extend_from_slice(&col_type.pg_oid().to_be_bytes());
            self.buf.extend_from_slice(&col_type.type_size().to_be_bytes());
            self.buf.extend_from_slice(&(-1i32).to_be_bytes());
            let format = formats
                .and_then(|values| values.get(idx).copied())
                .unwrap_or(0);
            self.buf.extend_from_slice(&format.to_be_bytes());
        }
        self.finish_msg(pos)
    }

    fn write_text_row(&mut self, row: &[Value]) -> io::Result<()> {
        let col_count = i16::try_from(row.len())
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "too many columns"))?;
        let pos = self.start_msg(b'D');
        self.buf.extend_from_slice(&col_count.to_be_bytes());
        for value in row {
            self.push_text_cell(value)?;
        }
        self.finish_msg(pos)
    }

    fn push_text_cell(&mut self, value: &Value) -> io::Result<()> {
        if matches!(value, Value::Null) {
            self.buf.extend_from_slice(&(-1i32).to_be_bytes());
            return Ok(());
        }
        let len_pos = self.buf.len();
        self.buf.extend_from_slice(&[0u8; 4]);
        let start = self.buf.len();
        append_pg_text_value(value, &mut self.buf);
        let len = i32::try_from(self.buf.len() - start)
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "cell too large"))?;
        self.buf[len_pos..len_pos + 4].copy_from_slice(&len.to_be_bytes());
        Ok(())
    }

    fn write_mixed_row(
        &mut self,
        row: &[Value],
        columns: &[(String, ColumnType)],
        formats: &[i16],
    ) -> Result<(), String> {
        if row.len() != columns.len() || columns.len() != formats.len() {
            return Err("result row/column/format count mismatch".to_string());
        }
        let col_count =
            i16::try_from(row.len()).map_err(|_| "too many columns".to_string())?;
        let pos = self.start_msg(b'D');
        self.buf.extend_from_slice(&col_count.to_be_bytes());
        for ((value, (_, column_type)), format) in row.iter().zip(columns).zip(formats) {
            match format {
                0 => {
                    if matches!(value, Value::Null) {
                        self.buf.extend_from_slice(&(-1i32).to_be_bytes());
                    } else {
                        let len_pos = self.buf.len();
                        self.buf.extend_from_slice(&[0u8; 4]);
                        let start = self.buf.len();
                        append_pg_text_value(value, &mut self.buf);
                        let len = i32::try_from(self.buf.len() - start)
                            .map_err(|_| "cell too large".to_string())?;
                        self.buf[len_pos..len_pos + 4].copy_from_slice(&len.to_be_bytes());
                    }
                }
                1 => {
                    if matches!(value, Value::Null) {
                        self.buf.extend_from_slice(&(-1i32).to_be_bytes());
                    } else {
                        let len_pos = self.buf.len();
                        self.buf.extend_from_slice(&[0u8; 4]);
                        let start = self.buf.len();
                        append_pg_binary_value(*column_type, value, &mut self.buf)?;
                        let len = i32::try_from(self.buf.len() - start)
                            .map_err(|_| "cell too large".to_string())?;
                        self.buf[len_pos..len_pos + 4].copy_from_slice(&len.to_be_bytes());
                    }
                }
                other => {
                    return Err(format!(
                        "unsupported result format code {other} for column OID {}",
                        column_type.pg_oid()
                    ))
                }
            }
        }
        self.finish_msg(pos).map_err(|e| e.to_string())
    }

    fn write_string_row(&mut self, cells: &[Option<String>]) -> io::Result<()> {
        let col_count = i16::try_from(cells.len())
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "too many columns"))?;
        let pos = self.start_msg(b'D');
        self.buf.extend_from_slice(&col_count.to_be_bytes());
        for cell in cells {
            match cell {
                None => self.buf.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(text) => {
                    let len = i32::try_from(text.len())
                        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "cell too large"))?;
                    self.buf.extend_from_slice(&len.to_be_bytes());
                    self.buf.extend_from_slice(text.as_bytes());
                }
            }
        }
        self.finish_msg(pos)
    }
}

fn append_pg_i64(out: &mut Vec<u8>, value: i64) {
    let mut digits = [0u8; 20];
    let mut idx = digits.len();
    let negative = value < 0;
    let mut remaining = value.unsigned_abs();
    loop {
        idx -= 1;
        digits[idx] = b'0' + (remaining % 10) as u8;
        remaining /= 10;
        if remaining == 0 {
            break;
        }
    }
    if negative {
        out.push(b'-');
    }
    out.extend_from_slice(&digits[idx..]);
}

fn append_pg_text_value(value: &Value, out: &mut Vec<u8>) {
    use std::io::Write as _;
    match value {
        Value::Null => {}
        Value::Int(v) => append_pg_i64(out, *v),
        Value::Float(v) => {
            let norm = if *v == 0.0 { 0.0 } else { *v };
            let _ = write!(out, "{norm}");
        }
        Value::Bool(b) => out.push(if *b { b't' } else { b'f' }),
        Value::Text(s) => out.extend_from_slice(s.as_bytes()),
        Value::Blob(bytes) => {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            out.extend_from_slice(b"\\x");
            for &byte in bytes {
                out.push(HEX[(byte >> 4) as usize]);
                out.push(HEX[(byte & 0x0f) as usize]);
            }
        }
        Value::Date(days) => out.extend_from_slice(format_date(*days).as_bytes()),
        Value::Timestamp(micros) => {
            out.extend_from_slice(format_timestamp(*micros).as_bytes())
        }
        Value::TimestampTz(micros) => {
            out.extend_from_slice(axion_schema::format_timestamptz(*micros).as_bytes())
        }
        Value::Uuid(bytes) => out.extend_from_slice(axion_schema::format_uuid(bytes).as_bytes()),
        Value::Jsonb(value) => out.extend_from_slice(value.to_json_string().as_bytes()),
        Value::Array(items) => {
            out.extend_from_slice(axion_schema::format_array(items).as_bytes())
        }
        Value::Inet(addr) => out.extend_from_slice(axion_schema::format_inet(addr).as_bytes()),
    }
}

fn append_pg_binary_value(
    column_type: ColumnType,
    value: &Value,
    out: &mut Vec<u8>,
) -> Result<(), String> {
    const PG_EPOCH_DAYS: i32 = 10_957;
    const PG_EPOCH_MICROS: i64 = 10_957 * 86_400_000_000;
    match value {
        Value::Null => Ok(()),
        Value::Int(v) => match column_type {
            ColumnType::Int => {
                out.extend_from_slice(&v.to_be_bytes());
                Ok(())
            }
            ColumnType::Float => {
                out.extend_from_slice(&(*v as f64).to_be_bytes());
                Ok(())
            }
            other => Err(format!(
                "cannot encode INT value in binary for OID {}",
                other.pg_oid()
            )),
        },
        Value::Float(v) => match column_type {
            ColumnType::Float => {
                out.extend_from_slice(&v.to_be_bytes());
                Ok(())
            }
            other => Err(format!(
                "cannot encode FLOAT value in binary for OID {}",
                other.pg_oid()
            )),
        },
        Value::Bool(v) => match column_type {
            ColumnType::Bool => {
                out.push(u8::from(*v));
                Ok(())
            }
            other => Err(format!(
                "cannot encode BOOL value in binary for OID {}",
                other.pg_oid()
            )),
        },
        Value::Text(v) => match column_type {
            ColumnType::Text => {
                out.extend_from_slice(v.as_bytes());
                Ok(())
            }
            other => Err(format!(
                "cannot encode TEXT value in binary for OID {}",
                other.pg_oid()
            )),
        },
        Value::Blob(v) => match column_type {
            ColumnType::Blob => {
                out.extend_from_slice(v);
                Ok(())
            }
            other => Err(format!(
                "cannot encode BYTEA value in binary for OID {}",
                other.pg_oid()
            )),
        },
        Value::Date(days) => match column_type {
            ColumnType::Date => {
                let pg_days = days.checked_sub(PG_EPOCH_DAYS).ok_or_else(|| {
                    "date out of range for PostgreSQL binary format".to_string()
                })?;
                out.extend_from_slice(&pg_days.to_be_bytes());
                Ok(())
            }
            other => Err(format!(
                "cannot encode DATE value in binary for OID {}",
                other.pg_oid()
            )),
        },
        Value::Timestamp(micros) => match column_type {
            ColumnType::Timestamp => {
                let pg_micros = micros.checked_sub(PG_EPOCH_MICROS).ok_or_else(|| {
                    "timestamp out of range for PostgreSQL binary format".to_string()
                })?;
                out.extend_from_slice(&pg_micros.to_be_bytes());
                Ok(())
            }
            other => Err(format!(
                "cannot encode TIMESTAMP value in binary for OID {}",
                other.pg_oid()
            )),
        },
        Value::TimestampTz(micros) => match column_type {
            ColumnType::TimestampTz => {
                let pg_micros = micros.checked_sub(PG_EPOCH_MICROS).ok_or_else(|| {
                    "timestamptz out of range for PostgreSQL binary format".to_string()
                })?;
                out.extend_from_slice(&pg_micros.to_be_bytes());
                Ok(())
            }
            other => Err(format!(
                "cannot encode TIMESTAMPTZ value in binary for OID {}",
                other.pg_oid()
            )),
        },
        Value::Uuid(bytes) => match column_type {
            ColumnType::Uuid => {
                out.extend_from_slice(bytes);
                Ok(())
            }
            other => Err(format!(
                "cannot encode UUID value in binary for OID {}",
                other.pg_oid()
            )),
        },
        Value::Array(_) => match column_type {
            ColumnType::Array => Err("ARRAY binary encoding is not supported".to_string()),
            other => Err(format!(
                "cannot encode ARRAY value in binary for OID {}",
                other.pg_oid()
            )),
        },
        Value::Inet(addr) => match column_type {
            ColumnType::Inet => {
                let text = axion_schema::format_inet(addr);
                out.push(if addr.family == 4 { 2 } else { 3 });
                out.extend_from_slice(&addr.prefix.to_be_bytes());
                let len = if addr.family == 4 { 4 } else { 16 };
                out.push(if addr.family == 4 { 4 } else { 16 });
                out.push(0); // is_cidr = false
                out.extend_from_slice(&addr.addr[..len]);
                let _ = text;
                Ok(())
            }
            other => Err(format!(
                "cannot encode INET value in binary for OID {}",
                other.pg_oid()
            )),
        },
        Value::Jsonb(v) => match column_type {
            ColumnType::Jsonb => {
                out.push(1); // jsonb binary format version
                out.extend_from_slice(v.to_json_string().as_bytes());
                Ok(())
            }
            other => Err(format!(
                "cannot encode JSONB value in binary for OID {}",
                other.pg_oid()
            )),
        },
    }
}

fn send_auth_ok<W: Write>(w: &mut W) -> io::Result<()> {
    write_msg(w, b'R', &0i32.to_be_bytes())
}

fn send_param_status<W: Write>(w: &mut W, name: &str, val: &str) -> io::Result<()> {
    let mut body = Vec::with_capacity(name.len() + val.len() + 2);
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    body.extend_from_slice(val.as_bytes());
    body.push(0);
    write_msg(w, b'S', &body)
}

fn send_backend_key_data<W: Write>(w: &mut W, pid: i32, secret: i32) -> io::Result<()> {
    let mut body = [0u8; 8];
    body[0..4].copy_from_slice(&pid.to_be_bytes());
    body[4..8].copy_from_slice(&secret.to_be_bytes());
    write_msg(w, b'K', &body)
}

fn send_ready_for_query<W: Write>(w: &mut W, status: u8) -> io::Result<()> {
    write_msg(w, b'Z', &[status])
}

fn send_empty_query<W: Write>(w: &mut W) -> io::Result<()> {
    write_msg(w, b'I', &[])
}

fn send_command_complete<W: Write>(w: &mut W, tag: &str) -> io::Result<()> {
    let mut body = Vec::with_capacity(tag.len() + 1);
    body.extend_from_slice(tag.as_bytes());
    body.push(0);
    write_msg(w, b'C', &body)
}

fn send_error_response<W: Write>(w: &mut W, sqlstate: &str, message: &str) -> io::Result<()> {
    let mut body = Vec::with_capacity(32 + message.len());
    body.push(b'S');
    body.extend_from_slice(b"ERROR\0");
    body.push(b'C');
    body.extend_from_slice(sqlstate.as_bytes());
    body.push(0);
    body.push(b'M');
    body.extend_from_slice(message.as_bytes());
    body.push(0);
    body.push(0);
    write_msg(w, b'E', &body)
}

fn send_row_description<W: Write>(w: &mut W, columns: &[(String, ColumnType)]) -> io::Result<()> {
    send_row_description_with_formats(w, columns, None)
}

fn send_row_description_with_formats<W: Write>(
    w: &mut W,
    columns: &[(String, ColumnType)],
    formats: Option<&[i16]>,
) -> io::Result<()> {
    let col_count = i16::try_from(columns.len())
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "too many columns"))?;
    let mut body = Vec::with_capacity(2 + columns.len() * 24);
    body.extend_from_slice(&col_count.to_be_bytes());
    for (idx, (name, col_type)) in columns.iter().enumerate() {
        body.extend_from_slice(name.as_bytes());
        body.push(0);
        body.extend_from_slice(&0i32.to_be_bytes()); // table OID
        body.extend_from_slice(&0i16.to_be_bytes()); // column attr num
        body.extend_from_slice(&col_type.pg_oid().to_be_bytes());
        body.extend_from_slice(&col_type.type_size().to_be_bytes());
        body.extend_from_slice(&(-1i32).to_be_bytes()); // type modifier
        let format = formats
            .and_then(|values| values.get(idx).copied())
            .unwrap_or(0);
        body.extend_from_slice(&format.to_be_bytes());
    }
    write_msg(w, b'T', &body)
}

fn send_copy_out_response<W: Write>(w: &mut W, columns: usize) -> io::Result<()> {
    let col_count = i16::try_from(columns)
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "too many columns"))?;
    let mut body = Vec::with_capacity(3 + columns * 2);
    body.push(0); // text format
    body.extend_from_slice(&col_count.to_be_bytes());
    for _ in 0..columns {
        body.extend_from_slice(&0i16.to_be_bytes());
    }
    write_msg(w, b'H', &body)
}

fn send_copy_in_response<W: Write>(w: &mut W, columns: usize) -> io::Result<()> {
    let col_count = i16::try_from(columns)
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "too many columns"))?;
    let mut body = Vec::with_capacity(3 + columns * 2);
    body.push(0); // text format
    body.extend_from_slice(&col_count.to_be_bytes());
    for _ in 0..columns {
        body.extend_from_slice(&0i16.to_be_bytes());
    }
    write_msg(w, b'G', &body)
}

fn send_copy_data<W: Write>(w: &mut W, data: &[u8]) -> io::Result<()> {
    write_msg(w, b'd', data)
}

fn send_copy_done<W: Write>(w: &mut W) -> io::Result<()> {
    write_msg(w, b'c', &[])
}

fn resolve_result_formats(codes: &[i16], columns: usize) -> Result<Vec<i16>, String> {
    if codes.is_empty() {
        Ok(vec![0; columns])
    } else if codes.len() == 1 {
        Ok(vec![codes[0]; columns])
    } else if codes.len() == columns {
        Ok(codes.to_vec())
    } else {
        Err(format!(
            "bind message supplies {} result formats but query has {} columns",
            codes.len(),
            columns
        ))
    }
}

type ExecOutcome = (Result<Vec<QueryResult>, SchemaError>, u8);

/// Result returned by a custom PGWire backend callback:
/// `(query results or schema error, transaction status byte I/T/E)`.
pub type PgBackendOutcome = (Result<Vec<QueryResult>, SchemaError>, u8);

/// Reusable PostgreSQL Wire Protocol v3 connection frontend for non-`TableEngine`
/// backends (for example the sharded SQL cluster router). It reuses the same
/// startup/SCRAM/API-key/JWT/LDAP/TLS authentication, RBAC/read-only/RLS policy
/// checks, simple and extended query protocol, parameter binding, COPY, QoS,
/// audit and metrics paths as [`crate::PgServer`]; only SQL execution is delegated
/// to the caller's callback. Transaction state is tracked by the backend through
/// the returned status byte.
pub struct PgBackendServer {
    config: PgServerConfig,
    audit: Arc<AuditLog>,
    metrics: Arc<Metrics>,
    auth_limiter: Arc<AuthRateLimiter>,
}

impl PgBackendServer {
    pub fn new(config: PgServerConfig) -> io::Result<Self> {
        crate::admin_auth::validate_admin_auth(&config.admin_token, &config.admin_tokens)
            .map_err(|msg| io::Error::new(io::ErrorKind::InvalidInput, msg))?;
        if config.audit_max_entries == Some(0) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "audit_max_entries must be > 0",
            ));
        }
        if config.max_pending_queries == Some(0) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_pending_queries must be > 0",
            ));
        }
        let log = AuditLog::new();
        log.set_max_entries(config.audit_max_entries);
        let audit = Arc::new(log);
        let metrics = Arc::new(Metrics::new());
        metrics.set("pgwire_connections_active", &[], 0);
        metrics.set(
            "pgwire_connections_limit",
            &[],
            config.max_connections.unwrap_or(0) as u64,
        );
        let auth_limiter = Arc::new(AuthRateLimiter::new(
            config.auth_max_failures,
            config.auth_failure_window_secs,
            config.auth_lockout_secs,
        ));
        Ok(Self {
            config,
            audit,
            metrics,
            auth_limiter,
        })
    }

    pub fn config(&self) -> &PgServerConfig {
        &self.config
    }

    pub fn audit_log(&self) -> Arc<AuditLog> {
        Arc::clone(&self.audit)
    }

    pub fn metrics(&self) -> Arc<Metrics> {
        Arc::clone(&self.metrics)
    }

    /// Serves one already-accepted PostgreSQL connection using the backend callback.
    pub fn serve_stream<S, F>(&self, stream: S, execute_sql: F) -> io::Result<()>
    where
        S: Read + Write,
        F: FnMut(u64, &str, &[RowFilter], ServiceClass) -> PgBackendOutcome,
    {
        serve_stream_config_with(
            stream,
            &self.config,
            &self.audit,
            Some(&self.metrics),
            &self.auth_limiter,
            execute_sql,
        )
    }
}

pub const DEFAULT_MAX_PENDING_QUERIES: usize = 1024;
/// Cap the engine-lock hold of one group-commit batch while keeping FIFO batching fair.
const MAX_GROUP_BATCH_JOBS: usize = 64;

struct CommitJob {
    session: u64,
    sql: String,
    filters: Vec<RowFilter>,
    class: ServiceClass,
    reply: mpsc::SyncSender<ExecOutcome>,
}

struct CommitQueue {
    jobs: VecDeque<CommitJob>,
    closed: bool,
    in_flight: bool,
    /// Jobs currently held by the committer/direct path but not yet completed.
    in_flight_jobs: usize,
}

struct CommitterShared {
    queue: Mutex<CommitQueue>,
    cv: Condvar,
}

struct CommitterControl {
    shared: Arc<CommitterShared>,
}

impl Drop for CommitterControl {
    fn drop(&mut self) {
        let mut queue = self
            .shared
            .queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        queue.closed = true;
        self.shared.cv.notify_all();
    }
}

struct InFlightGuard {
    shared: Arc<CommitterShared>,
    metrics: Arc<Metrics>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        let mut queue = self
            .shared
            .queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        queue.in_flight = false;
        queue.in_flight_jobs = 0;
        self.metrics.set(
            "pgwire_query_queue_depth",
            &[],
            queue.jobs.len() as u64,
        );
        self.shared.cv.notify_all();
    }
}

/// Serializes SQL execution through one committer thread so concurrent clients share a single
/// WAL `sync_all()` per drained batch of queries. With a single active client connection the
/// query runs directly on the connection thread under the same engine mutex, unless the
/// queue or a committer batch is already active.
pub(crate) struct GroupCommitter<E: Environment> {
    control: Arc<CommitterControl>,
    metrics: Arc<Metrics>,
    engine: Arc<Mutex<TableEngine<E>>>,
    active_connections: Arc<AtomicUsize>,
    ha_hook: Option<Arc<dyn crate::HaReplicationHook>>,
    graph_hook: Option<Arc<dyn crate::GraphSqlHook>>,
    read_only: bool,
    max_pending_queries: usize,
    router: Option<Arc<dyn crate::SqlRoutingHook<E>>>,
}

impl<E: Environment> Clone for GroupCommitter<E> {
    fn clone(&self) -> Self {
        Self {
            control: Arc::clone(&self.control),
            metrics: Arc::clone(&self.metrics),
            engine: Arc::clone(&self.engine),
            active_connections: Arc::clone(&self.active_connections),
            ha_hook: self.ha_hook.clone(),
            graph_hook: self.graph_hook.clone(),
            read_only: self.read_only,
            max_pending_queries: self.max_pending_queries,
            router: self.router.clone(),
        }
    }
}

fn ha_precheck(
    hook: &Option<Arc<dyn crate::HaReplicationHook>>,
    graph_hook: &Option<Arc<dyn crate::GraphSqlHook>>,
    read_only: bool,
    sql: &str,
) -> Result<(), SchemaError> {
    let effective_read_only =
        read_only || hook.as_ref().is_some_and(|h| h.is_read_only());
    if effective_read_only {
        if let Some(graph) = graph_hook.as_ref().filter(|g| g.handles(sql)) {
            if graph.is_write(sql) {
                return Err(SchemaError::PermissionDenied(
                    "read-only mode denies graph mutation statements".to_string(),
                ));
            }
        } else {
            crate::auth::check_sql_read_only(sql)
                .map_err(SchemaError::PermissionDenied)?;
        }
    }
    if let Some(hook) = hook {
        hook.check_fenced()
            .map_err(SchemaError::PermissionDenied)?;
        hook.check_read()
            .map_err(SchemaError::PermissionDenied)?;
    }
    Ok(())
}

impl<E> GroupCommitter<E>
where
    E: Environment + Send + 'static,
    E::File: Send,
{
    pub(crate) fn spawn_with_metrics(
        engine: Arc<Mutex<TableEngine<E>>>,
        metrics: Arc<Metrics>,
        active_connections: Arc<AtomicUsize>,
        ha_hook: Option<Arc<dyn crate::HaReplicationHook>>,
        graph_hook: Option<Arc<dyn crate::GraphSqlHook>>,
        read_only: bool,
        max_pending_queries: usize,
        router: Option<Arc<dyn crate::SqlRoutingHook<E>>>,
    ) -> Self {
        metrics.set(
            "pgwire_query_queue_depth",
            &[],
            0,
        );
        metrics.set(
            "pgwire_query_queue_limit",
            &[],
            max_pending_queries as u64,
        );
        let shared = Arc::new(CommitterShared {
            queue: Mutex::new(CommitQueue {
                jobs: VecDeque::new(),
                closed: false,
                in_flight: false,
                in_flight_jobs: 0,
            }),
            cv: Condvar::new(),
        });
        let worker_shared = Arc::clone(&shared);
        let worker_metrics = Arc::clone(&metrics);
        let worker_engine = Arc::clone(&engine);
        let worker_hook = ha_hook.clone();
        let worker_graph = graph_hook.clone();
        let worker_router = router.clone();
        std::thread::Builder::new()
            .name("axion-group-commit".to_string())
            .spawn(move || {
                committer_loop(
                    worker_engine,
                    worker_shared,
                    worker_metrics,
                    worker_hook,
                    worker_graph,
                    read_only,
                    worker_router,
                )
            })
            .expect("failed to spawn group commit thread");
        Self {
            control: Arc::new(CommitterControl { shared }),
            metrics,
            engine,
            active_connections,
            ha_hook,
            graph_hook,
            read_only,
            max_pending_queries,
            router,
        }
    }

    pub(crate) fn execute(
        &self,
        session: u64,
        sql: &str,
        filters: &[RowFilter],
        class: ServiceClass,
    ) -> ExecOutcome {
        enum Route {
            Direct,
            Queued(mpsc::Receiver<ExecOutcome>),
            Rejected,
        }
        let route = {
            let mut queue = self
                .control
                .shared
                .queue
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if queue.closed {
                self.metrics.inc_many(&[
                    ("pgwire_queries_total", &[], 1),
                    ("pgwire_queries_by_class_total", &[("class", class.as_str())], 1),
                ]);
                return (
                    Err(SchemaError::Io(IoError::Other(
                        "group committer closed".to_string(),
                    ))),
                    b'I',
                );
            }
            if self.active_connections.load(Ordering::SeqCst) <= 1
                && queue.jobs.is_empty()
                && !queue.in_flight
            {
                queue.in_flight = true;
                queue.in_flight_jobs = 1;
                self.metrics.set("pgwire_query_queue_depth", &[], 1);
                Route::Direct
            } else if queue.jobs.len() + queue.in_flight_jobs >= self.max_pending_queries {
                Route::Rejected
            } else {
                let (tx, rx) = mpsc::sync_channel(1);
                queue.jobs.push_back(CommitJob {
                    session,
                    sql: sql.to_string(),
                    filters: filters.to_vec(),
                    class,
                    reply: tx,
                });
                let depth = queue.jobs.len() + queue.in_flight_jobs;
                self.metrics
                    .set("pgwire_query_queue_depth", &[], depth as u64);
                self.control.shared.cv.notify_one();
                Route::Queued(rx)
            }
        };
        match route {
            Route::Direct => {
                self.metrics.inc_many(&[
                    ("pgwire_queries_total", &[], 1),
                    ("pgwire_queries_by_class_total", &[("class", class.as_str())], 1),
                    ("group_commit_batches_total", &[], 1),
                    ("group_commit_jobs_total", &[], 1),
                ]);
                let _flight = InFlightGuard {
                    shared: Arc::clone(&self.control.shared),
                    metrics: Arc::clone(&self.metrics),
                };
                let effective_read_only = self.read_only
                    || self.ha_hook.as_ref().is_some_and(|h| h.is_read_only());
                if let Err(err) = ha_precheck(
                    &self.ha_hook,
                    &self.graph_hook,
                    self.read_only,
                    sql,
                ) {
                    self.metrics.inc("pgwire_query_errors_total", &[], 1);
                    return (Err(err), b'I');
                }
                if let Some(graph) = self
                    .graph_hook
                    .as_ref()
                    .filter(|hook| hook.handles(sql))
                {
                    let outcome = graph_sql_execute(graph, sql, effective_read_only);
                    if outcome.0.is_err() {
                        self.metrics.inc("pgwire_query_errors_total", &[], 1);
                    }
                    return outcome;
                }
                let outcome = match self.engine.lock() {
                    Ok(mut guard) => {
                        let capture = self.ha_hook.is_some();
                        if capture {
                            guard.store_mut().begin_wal_capture();
                        }
                        let exec = route_execute(                            &mut guard,
                            session,
                            sql,
                            filters,
                            self.graph_hook.as_ref(),
                            effective_read_only,
                            self.router.as_ref(),
                        );
                        let frames = if capture {
                            guard.store_mut().take_wal_capture()
                        } else {
                            Vec::new()
                        };
                        match exec {
                            Ok((result, status)) => {
                                if !frames.is_empty() {
                                    if let Some(hook) = &self.ha_hook {
                                        if let Err(msg) = hook.replicate(&frames) {
                                            Ok((
                                                Err(SchemaError::PermissionDenied(format!(
                                                    "HA replication failed: {msg}"
                                                ))),
                                                b'I',
                                            ))
                                        } else {
                                            Ok((result, status))
                                        }
                                    } else {
                                        Ok((result, status))
                                    }
                                } else {
                                    Ok((result, status))
                                }
                            }
                            Err(err) => {
                                if !frames.is_empty() {
                                    if let Some(hook) = &self.ha_hook {
                                        let _ = hook.replicate(&frames);
                                    }
                                }
                                Err(err)
                            }
                        }
                    }
                    Err(_) => Err(SchemaError::Io(IoError::Other(
                        "TableEngine mutex poisoned".to_string(),
                    ))),
                };
                match outcome {
                    Ok((result, status)) => {
                        if result.is_err() {
                            self.metrics.inc("pgwire_query_errors_total", &[], 1);
                        }
                        (result, status)
                    }
                    Err(err) => {
                        self.metrics.inc_many(&[
                            ("group_commit_batches_failed_total", &[], 1),
                            ("pgwire_query_errors_total", &[], 1),
                        ]);
                        (Err(err), b'I')
                    }
                }
            }
            Route::Queued(rx) => {
                self.metrics.inc_many(&[
                    ("pgwire_queries_total", &[], 1),
                    ("pgwire_queries_by_class_total", &[("class", class.as_str())], 1),
                ]);
                rx.recv().unwrap_or_else(|_| {
                    (
                        Err(SchemaError::Io(IoError::Other(
                            "group committer stopped".to_string(),
                        ))),
                        b'I',
                    )
                })
            }
            Route::Rejected => {
                self.metrics.inc_many(&[
                    ("pgwire_queries_total", &[], 1),
                    ("pgwire_queries_by_class_total", &[("class", class.as_str())], 1),
                    ("pgwire_query_errors_total", &[], 1),
                    (
                        "pgwire_query_queue_rejections_total",
                        &[("reason", "queue_full"), ("class", class.as_str())],
                        1,
                    ),
                ]);
                (
                    Err(SchemaError::Overloaded(format!(
                        "too many pending queries; query queue full (max_pending_queries={})",
                        self.max_pending_queries
                    ))),
                    b'I',
                )
            }
        }
    }
}

fn committer_loop<E>(
    engine: Arc<Mutex<TableEngine<E>>>,
    shared: Arc<CommitterShared>,
    metrics: Arc<Metrics>,
    ha_hook: Option<Arc<dyn crate::HaReplicationHook>>,
    graph_hook: Option<Arc<dyn crate::GraphSqlHook>>,
    read_only: bool,
    router: Option<Arc<dyn crate::SqlRoutingHook<E>>>,
) where
    E: Environment + Send + 'static,
    E::File: Send,
{
    loop {
        let jobs = {
            let mut queue = shared
                .queue
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            loop {
                if queue.in_flight || queue.jobs.is_empty() {
                    if queue.closed && queue.jobs.is_empty() && !queue.in_flight {
                        return;
                    }
                    queue = shared
                        .cv
                        .wait(queue)
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    continue;
                }
                let take = queue.jobs.len().min(MAX_GROUP_BATCH_JOBS);
                let mut jobs: Vec<CommitJob> = queue.jobs.drain(..take).collect();
                queue.in_flight_jobs = jobs.len();
                metrics.set(
                    "pgwire_query_queue_depth",
                    &[],
                    (queue.jobs.len() + queue.in_flight_jobs) as u64,
                );
                // Higher service classes are executed first within each group-commit batch.
                jobs.sort_by(|a, b| b.class.priority().cmp(&a.class.priority()));
                queue.in_flight = true;
                break jobs;
            }
        };
        let _flight = InFlightGuard {
            shared: Arc::clone(&shared),
            metrics: Arc::clone(&metrics),
        };
        metrics.inc_many(&[
            ("group_commit_batches_total", &[], 1),
            ("group_commit_jobs_total", &[], jobs.len() as u64),
        ]);

        let any_search = jobs.iter().any(|job| is_search_sql(&job.sql));
        let any_graph = jobs
            .iter()
            .any(|job| graph_hook.as_ref().is_some_and(|h| h.handles(&job.sql)));
        let batch_read_only =
            read_only || ha_hook.as_ref().is_some_and(|h| h.is_read_only());
        if !batch_read_only {
            if let Some(hook) = &ha_hook {
                if let Err(msg) = hook.check_fenced() {
                    let err = SchemaError::PermissionDenied(msg);
                    metrics.inc("group_commit_batches_failed_total", &[], 1);
                    metrics.inc("pgwire_query_errors_total", &[], jobs.len() as u64);
                    for job in jobs {
                        let _ = job.reply.send((Err(err.clone()), b'I'));
                    }
                    continue;
                }
            }
        }
        let read_prechecks = if batch_read_only {
            Some(
                jobs.iter()
                    .map(|job| ha_precheck(&ha_hook, &graph_hook, true, &job.sql))
                    .collect::<Vec<_>>(),
            )
        } else {
            None
        };
        let outcome = match engine.lock() {
            Ok(mut guard) => {
                if batch_read_only {
                    let mut per_job = Vec::with_capacity(jobs.len());
                    let mut statuses = Vec::with_capacity(jobs.len());
                    for (idx, job) in jobs.iter().enumerate() {
                        if let Some(Err(err)) = read_prechecks.as_ref().map(|p| &p[idx]) {
                            per_job.push(Err(err.clone()));
                            statuses.push(b'I');
                            continue;
                        }
                        let (result, status) = guard.run_in_session(job.session, |engine| {
                            if let Some(graph) = graph_hook
                                .as_ref()
                                .filter(|h| h.handles(&job.sql))
                            {
                                return graph_sql_execute(graph, &job.sql, true);
                            }
                            let routed = router.as_ref().and_then(|r| {
                                match r.route_sql(engine, &job.sql, &job.filters) {
                                    Ok(Some(results)) => Some(Ok(results)),
                                    Ok(None) => None,
                                    Err(err) => {
                                        engine.mark_transaction_error();
                                        Some(Err(err))
                                    }
                                }
                            });
                            let result = match routed {
                                Some(result) => result,
                                None => execute_sql_routed(engine, &job.sql, &job.filters),
                            };
                            (result, engine.transaction_status())
                        });
                        per_job.push(result);
                        statuses.push(status);
                    }
                    Ok((per_job, statuses))
                } else {
                    let capture = ha_hook.is_some();
                    if capture {
                        guard.store_mut().begin_wal_capture();
                    }
                    let all_routable = !any_search
                        && router.as_ref().is_some_and(|r| {
                            jobs.iter()
                                .all(|job| r.can_route(&job.sql, &job.filters))
                        });
                    let exec = if any_search || any_graph || all_routable {
                        let mut per_job = Vec::with_capacity(jobs.len());
                        let mut statuses = Vec::with_capacity(jobs.len());
                        for job in &jobs {
                            let (result, status) = guard.run_in_session(job.session, |engine| {
                                if let Some(graph) = graph_hook
                                    .as_ref()
                                    .filter(|h| h.handles(&job.sql))
                                {
                                    return graph_sql_execute(
                                        graph,
                                        &job.sql,
                                        batch_read_only,
                                    );
                                }
                                if let Some(r) = router.as_ref() {
                                    if r.can_route(&job.sql, &job.filters) {
                                        let routed = match r.route_sql(
                                            engine,
                                            &job.sql,
                                            &job.filters,
                                        ) {
                                            Ok(Some(results)) => Some(Ok(results)),
                                            Ok(None) => None,
                                            Err(err) => {
                                                engine.mark_transaction_error();
                                                Some(Err(err))
                                            }
                                        };
                                        if let Some(result) = routed {
                                            return (result, engine.transaction_status());
                                        }
                                    }
                                }
                                let result = execute_sql_routed(engine, &job.sql, &job.filters);
                                (result, engine.transaction_status())
                            });
                            per_job.push(result);
                            statuses.push(status);
                        }
                        Ok((per_job, statuses))
                    } else {
                        let requests: Vec<(u64, &str, &[RowFilter])> = jobs
                            .iter()
                            .map(|job| {
                                (job.session, job.sql.as_str(), job.filters.as_slice())
                            })
                            .collect();
                        guard.execute_sql_group_with_sessions_and_status(&requests)
                    };
                    let frames = if capture {
                        guard.store_mut().take_wal_capture()
                    } else {
                        Vec::new()
                    };
                    match exec {
                        Ok((mut per_job, statuses)) => {
                            if !frames.is_empty() {
                                if let Some(hook) = &ha_hook {
                                    if let Err(msg) = hook.replicate(&frames) {
                                        let err = SchemaError::PermissionDenied(format!(
                                            "HA replication failed: {msg}"
                                        ));
                                        per_job = vec![Err(err); per_job.len()];
                                    }
                                }
                            }
                            Ok((per_job, statuses))
                        }
                        Err(err) => {
                            if !frames.is_empty() {
                                if let Some(hook) = &ha_hook {
                                    let _ = hook.replicate(&frames);
                                }
                            }
                            Err(err)
                        }
                    }
                }
            }
            Err(_) => Err(SchemaError::Io(IoError::Other(
                "TableEngine mutex poisoned".to_string(),
            ))),
        };

        match outcome {
            Ok((per_job, statuses)) => {
                for (job, (result, status)) in
                    jobs.into_iter().zip(per_job.into_iter().zip(statuses))
                {
                    if result.is_err() {
                        metrics.inc("pgwire_query_errors_total", &[], 1);
                    }
                    let _ = job.reply.send((result, status));
                }
            }
            Err(err) => {
                metrics.inc("group_commit_batches_failed_total", &[], 1);
                metrics.inc("pgwire_query_errors_total", &[], jobs.len() as u64);
                for job in jobs {
                    let _ = job.reply.send((Err(err.clone()), b'I'));
                }
            }
        }
    }
}

/// Serves a single PostgreSQL Wire Protocol v3 connection over any `Read + Write` stream
/// using the legacy unauthenticated/plaintext configuration.
pub fn serve_stream<S: Read + Write, E: Environment>(
    stream: S,
    engine: &Arc<Mutex<TableEngine<E>>>,
) -> io::Result<()> {
    serve_stream_with_config(stream, engine, &PgServerConfig::default())
}

/// Serves one connection with explicit SCRAM/TLS configuration.
pub fn serve_stream_with_config<S: Read + Write, E: Environment>(
    stream: S,
    engine: &Arc<Mutex<TableEngine<E>>>,
    config: &PgServerConfig,
) -> io::Result<()> {
    let audit = AuditLog::new();
    let limiter = AuthRateLimiter::new(
        config.auth_max_failures,
        config.auth_failure_window_secs,
        config.auth_lockout_secs,
    );
    serve_stream_config_with(stream, config, &audit, None, &limiter, |session, sql, filters, _class| {
        let effective_read_only =
            config.read_only || config.ha_hook.as_ref().is_some_and(|h| h.is_read_only());
        if let Err(err) = ha_precheck(&config.ha_hook, &config.graph_hook, config.read_only, sql) {
            return (Err(err), b'I');
        }
        if let Some(graph) = config.graph_hook.as_ref().filter(|h| h.handles(sql)) {
            return graph_sql_execute(graph, sql, effective_read_only);
        }
        let mut guard = match engine.lock() {
            Ok(guard) => guard,
            Err(_) => {
                return (
                    Err(SchemaError::Io(IoError::Other(
                        "TableEngine mutex poisoned".to_string(),
                    ))),
                    b'I',
                )
            }
        };
        let capture = config.ha_hook.is_some();
        if capture {
            guard.store_mut().begin_wal_capture();
        }
        let (result, status) = guard.run_in_session(session, |engine| {
            let result = execute_sql_routed(engine, sql, filters);
            let status = engine.transaction_status();
            (result, status)
        });
        let frames = if capture {
            guard.store_mut().take_wal_capture()
        } else {
            Vec::new()
        };
        if !frames.is_empty() {
            if let Some(hook) = &config.ha_hook {
                if let Err(msg) = hook.replicate(&frames) {
                    return (
                        Err(SchemaError::PermissionDenied(format!(
                            "HA replication failed: {msg}"
                        ))),
                        b'I',
                    );
                }
            }
        }
        (result, status)
    })
}

pub(crate) fn serve_stream_with_committer_config<S: Read + Write, E>(
    stream: S,
    committer: &GroupCommitter<E>,
    config: &PgServerConfig,
    audit: &AuditLog,
    metrics: &Arc<Metrics>,
    auth_limiter: &Arc<AuthRateLimiter>,
) -> io::Result<()>
where
    E: Environment + Send + 'static,
    E::File: Send,
{
    serve_stream_config_with(
        stream,
        config,
        audit,
        Some(metrics),
        auth_limiter,
        |session, sql, filters, class| committer.execute(session, sql, filters, class),
    )
}

enum StartupPacket {
    SslRequest,
    Cancel,
    Startup(Vec<u8>),
    Unsupported,
}

fn read_startup_packet<R: Read>(stream: &mut R) -> io::Result<Option<StartupPacket>> {
    let len = match read_i32_be(stream) {
        Ok(l) => l,
        Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    };
    if len < 8 || len > 1_048_576 {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("invalid startup packet length: {len}"),
        ));
    }
    let code = read_i32_be(stream)?;
    let rest_len = (len - 8) as usize;
    let mut rest = vec![0u8; rest_len];
    if rest_len > 0 {
        stream.read_exact(&mut rest)?;
    }
    Ok(Some(match code {
        SSL_REQUEST_CODE => StartupPacket::SslRequest,
        CANCEL_REQUEST_CODE => StartupPacket::Cancel,
        PROTOCOL_V3_CODE => StartupPacket::Startup(rest),
        _ => StartupPacket::Unsupported,
    }))
}

fn parse_startup_params(bytes: &[u8]) -> io::Result<BTreeMap<String, String>> {
    let mut params = BTreeMap::new();
    let mut parts = bytes.split(|&b| b == 0);
    loop {
        let key_bytes = match parts.next() {
            Some(part) if !part.is_empty() => part,
            _ => break,
        };
        let value_bytes = parts.next().ok_or_else(|| {
            io::Error::new(ErrorKind::InvalidData, "odd number of startup parameters")
        })?;
        let key = String::from_utf8(key_bytes.to_vec())
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "startup key is not UTF-8"))?;
        let value = String::from_utf8(value_bytes.to_vec())
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "startup value is not UTF-8"))?;
        params.insert(key, value);
    }
    Ok(params)
}

fn read_frontend_message_into<R: Read>(
    stream: &mut R,
    payload: &mut Vec<u8>,
) -> io::Result<Option<u8>> {
    let Some(tag) = read_u8_opt(stream)? else {
        return Ok(None);
    };
    let len = read_i32_be(stream)?;
    if len < 4 || len > 16 * 1024 * 1024 {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("invalid message length: {len}"),
        ));
    }
    let payload_len = (len - 4) as usize;
    if payload.capacity() > (1 << 20) && payload_len < 64 * 1024 {
        payload.shrink_to(64 * 1024);
    }
    payload.clear();
    payload.resize(payload_len, 0);
    if payload_len > 0 {
        stream.read_exact(payload)?;
    }
    Ok(Some(tag))
}

fn read_frontend_message<R: Read>(stream: &mut R) -> io::Result<Option<(u8, Vec<u8>)>> {
    let mut payload = Vec::new();
    Ok(read_frontend_message_into(stream, &mut payload)?.map(|tag| (tag, payload)))
}

fn reject_auth<S: Write>(stream: &mut S, sqlstate: &str, msg: &str) -> io::Result<bool> {
    send_error_response(stream, sqlstate, msg)?;
    stream.flush()?;
    Ok(false)
}

fn authenticate_scram<S: Read + Write>(
    stream: &mut S,
    auth: &PgAuthConfig,
    user: &str,
) -> io::Result<bool> {
    // AuthenticationSASL: auth code 10 followed by mechanism list ("SCRAM-SHA-256\0\0").
    let mut body = Vec::new();
    body.extend_from_slice(&10i32.to_be_bytes());
    body.extend_from_slice(SCRAM_SHA_256.as_bytes());
    body.push(0);
    body.push(0);
    write_msg(stream, b'R', &body)?;
    stream.flush()?;

    let Some((tag, payload)) = read_frontend_message(stream)? else {
        return Ok(false);
    };
    if tag != b'p' {
        return reject_auth(stream, "08P01", "expected SASL initial response");
    }
    let Some(nul) = payload.iter().position(|&b| b == 0) else {
        return reject_auth(stream, "08P01", "malformed SASL initial response");
    };
    if &payload[..nul] != SCRAM_SHA_256.as_bytes() {
        return reject_auth(stream, "28000", "unsupported SASL mechanism");
    }
    let rest = &payload[nul + 1..];
    if rest.len() < 4 {
        return reject_auth(stream, "08P01", "malformed SASL initial response");
    }
    let response_len = i32::from_be_bytes(rest[..4].try_into().unwrap());
    if response_len < 0 || rest.len() < 4 + response_len as usize {
        return reject_auth(stream, "08P01", "malformed SASL initial response");
    }
    let client_first = match std::str::from_utf8(&rest[4..4 + response_len as usize]) {
        Ok(text) => text,
        Err(_) => return reject_auth(stream, "08P01", "SASL response is not UTF-8"),
    };

    let password = match auth.credentials.get(user) {
        Some(password) => password.clone(),
        None => match generate_scram_nonce() {
            Ok(dummy) => dummy,
            Err(err) => return Err(io::Error::new(ErrorKind::Other, err)),
        },
    };
    let (server_first, state) =
        match scram_server_start(user, &password, client_first, auth.iterations) {
            Ok(result) => result,
            Err(_) => return reject_auth(stream, "28P01", "password authentication failed"),
        };

    let mut body = Vec::new();
    body.extend_from_slice(&11i32.to_be_bytes());
    body.extend_from_slice(server_first.as_bytes());
    write_msg(stream, b'R', &body)?;
    stream.flush()?;

    let Some((tag, payload)) = read_frontend_message(stream)? else {
        return Ok(false);
    };
    if tag != b'p' {
        return reject_auth(stream, "08P01", "expected SASL response");
    }
    let client_final = match std::str::from_utf8(&payload) {
        Ok(text) => text,
        Err(_) => return reject_auth(stream, "08P01", "SASL response is not UTF-8"),
    };
    let server_final = match state.finish(client_final) {
        Ok(value) => value,
        Err(_) => return reject_auth(stream, "28P01", "password authentication failed"),
    };

    let mut body = Vec::new();
    body.extend_from_slice(&12i32.to_be_bytes());
    body.extend_from_slice(server_final.as_bytes());
    write_msg(stream, b'R', &body)?;
    stream.flush()?;
    Ok(true)
}

fn read_cleartext_password<S: Read + Write>(stream: &mut S) -> io::Result<Option<String>> {
    let body = 3i32.to_be_bytes();
    write_msg(stream, b'R', &body)?;
    stream.flush()?;
    let Some((tag, payload)) = read_frontend_message(stream)? else {
        return Ok(None);
    };
    if tag != b'p' {
        return Ok(None);
    }
    let bytes = if payload.last() == Some(&0) {
        &payload[..payload.len() - 1]
    } else {
        &payload[..]
    };
    Ok(std::str::from_utf8(bytes).ok().map(str::to_string))
}

fn pilot_authenticate_password(
    stream: &mut (impl Read + Write),
    authenticator: &dyn PasswordAuthenticator,
    user: &str,
) -> io::Result<Result<crate::ldap::AuthenticatedIdentity, crate::ldap::AuthError>> {
    let Some(password) = read_cleartext_password(stream)? else {
        return Ok(Err(crate::ldap::AuthError::Malformed(
            "expected cleartext password message".to_string(),
        )));
    };
    Ok(authenticator.authenticate(user, &password))
}

struct SessionQosGuard {
    qos: Arc<QosRegistry>,
    session_id: u64,
}

impl Drop for SessionQosGuard {
    fn drop(&mut self) {
        self.qos.unregister_session(self.session_id);
    }
}

struct QosQueryState {
    _lease: QosLease,
    limits: QosLimits,
    started: Option<Instant>,
}

fn record_qos_failure(
    audit: &AuditLog,
    metrics: Option<&Arc<Metrics>>,
    session: &PgSession,
    sql: &str,
    sqlstate: &str,
    err: QosError,
) -> (String, String) {
    let message = err.to_string();
    let subject = session.quota_subject();
    if let Some(metrics) = metrics {
        metrics.inc(
            "pgwire_qos_rejections_total",
            &[("reason", err.reason()), ("subject", subject.as_str())],
            1,
        );
        match err {
            QosError::Timeout { .. } => {
                metrics.inc("pgwire_query_timeouts_total", &[], 1);
            }
            QosError::Cancelled { .. } => {
                metrics.inc("pgwire_query_cancelled_total", &[], 1);
            }
            _ => {}
        }
    }
    audit.record(
        &session.user,
        session.role,
        sql,
        false,
        format!("{sqlstate}: {message}"),
    );
    (sqlstate.to_string(), message)
}

fn begin_qos(
    config: &PgServerConfig,
    session: &PgSession,
    class: ServiceClass,
    cancel: &axion_metrics::CancellationToken,
    audit: &AuditLog,
    metrics: Option<&Arc<Metrics>>,
    sql: &str,
) -> Result<QosQueryState, (String, String)> {
    let subject = session.quota_subject_cow();
    let (lease, limits) = match config.qos.try_acquire_with_limits(
        subject.as_ref(),
        session.tenant.as_deref(),
        class,
    ) {
        Ok(acquired) => acquired,
        Err(err) => {
            return Err(record_qos_failure(
                audit, metrics, session, sql, "53400", err,
            ))
        }
    };
    if cancel.is_cancelled() {
        return Err(record_qos_failure(
            audit,
            metrics,
            session,
            sql,
            "57014",
            QosError::Cancelled {
                subject: subject.into_owned(),
            },
        ));
    }
    if limits.query_timeout_ms == Some(0) {
        return Err(record_qos_failure(
            audit,
            metrics,
            session,
            sql,
            "57014",
            QosError::Timeout {
                subject: subject.into_owned(),
                timeout_ms: 0,
                elapsed_ms: 0,
            },
        ));
    }
    Ok(QosQueryState {
        _lease: lease,
        limits,
        started: limits.query_timeout_ms.map(|_| Instant::now()),
    })
}

fn finish_qos(
    _config: &PgServerConfig,
    session: &PgSession,
    _class: ServiceClass,
    cancel: &axion_metrics::CancellationToken,
    sql: &str,
    state: &QosQueryState,
    rows: u64,
    bytes: u64,
    audit: &AuditLog,
    metrics: Option<&Arc<Metrics>>,
) -> Result<(), (String, String)> {
    if cancel.is_cancelled() {
        return Err(record_qos_failure(
            audit,
            metrics,
            session,
            sql,
            "57014",
            QosError::Cancelled {
                subject: session.quota_subject(),
            },
        ));
    }
    if let Some(limit) = state.limits.query_timeout_ms {
        let elapsed_ms = state
            .started
            .map_or(0, |started| started.elapsed().as_millis().min(u64::MAX as u128) as u64);
        if timeout_exceeded(elapsed_ms, limit) {
            return Err(record_qos_failure(
                audit,
                metrics,
                session,
                sql,
                "57014",
                QosError::Timeout {
                    subject: session.quota_subject(),
                    timeout_ms: limit,
                    elapsed_ms,
                },
            ));
        }
    }
    if let Some(limit) = state.limits.max_rows_per_query {
        if rows > limit {
            return Err(record_qos_failure(
                audit,
                metrics,
                session,
                sql,
                "53400",
                QosError::RowsLimit {
                    subject: session.quota_subject(),
                    rows,
                    limit,
                },
            ));
        }
    }
    if let Some(limit) = state.limits.max_bytes_per_query {
        if bytes > limit {
            return Err(record_qos_failure(
                audit,
                metrics,
                session,
                sql,
                "53400",
                QosError::BytesLimit {
                    subject: session.quota_subject(),
                    bytes,
                    limit,
                },
            ));
        }
    }
    Ok(())
}

fn quote_copy_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn mark_copy_transaction_error<F>(
    execute_sql: &mut F,
    txn_session_id: u64,
    txn_status: &mut u8,
    row_filters: &[RowFilter],
    service_class: ServiceClass,
) where
    F: FnMut(u64, &str, &[RowFilter], ServiceClass) -> ExecOutcome,
{
    if *txn_status == b'T' {
        // A guaranteed parse failure makes the engine mark the active transaction aborted.
        let (_, status) = execute_sql(txn_session_id, "!", row_filters, service_class);
        *txn_status = status;
    }
}

fn send_ready_after_copy<S: Write>(
    stream: &mut S,
    txn_status: u8,
) -> io::Result<()> {
    send_ready_for_query(stream, txn_status)?;
    stream.flush()
}

fn send_copy_error_ready<S: Write>(
    stream: &mut S,
    audit: &AuditLog,
    session: &PgSession,
    sql: &str,
    sqlstate: &str,
    message: &str,
    txn_status: u8,
) -> io::Result<()> {
    audit.record(
        &session.user,
        session.role,
        sql,
        false,
        format!("{sqlstate}: {message}"),
    );
    send_error_response(stream, sqlstate, message)?;
    send_ready_after_copy(stream, txn_status)
}

#[allow(clippy::too_many_arguments)]
fn run_copy_to<S: Write, F>(
    stream: &mut S,
    cmd: &CopyCommand,
    original_sql: &str,
    session: &PgSession,
    config: &PgServerConfig,
    audit: &AuditLog,
    metrics: Option<&Arc<Metrics>>,
    execute_sql: &mut F,
    txn_session_id: u64,
    service_class: ServiceClass,
    cancel_token: &axion_metrics::CancellationToken,
    qos_state: &QosQueryState,
    row_filters: &[RowFilter],
    txn_status: &mut u8,
) -> io::Result<()>
where
    F: FnMut(u64, &str, &[RowFilter], ServiceClass) -> ExecOutcome,
{
    let select_sql = match &cmd.target {
        CopyTarget::Table(table) => {
            let projection = match &cmd.columns {
                Some(columns) => columns
                    .iter()
                    .map(|column| quote_copy_ident(column))
                    .collect::<Vec<_>>()
                    .join(", "),
                None => "*".to_string(),
            };
            format!("SELECT {projection} FROM {}", quote_copy_ident(table))
        }
        CopyTarget::Query(query) => query.trim().trim_end_matches(';').trim().to_string(),
    };
    let (exec_result, status) = execute_sql(txn_session_id, &select_sql, row_filters, service_class);
    *txn_status = status;
    let results = match exec_result {
        Ok(results) => results,
        Err(err) => {
            let message = format!("COPY TO STDOUT: {err}");
            return send_copy_error_ready(
                stream,
                audit,
                session,
                original_sql,
                err.sqlstate(),
                &message,
                *txn_status,
            );
        }
    };
    let (rows_count, bytes_count) = result_row_and_byte_counts(&results);
    if let Err((sqlstate, message)) = finish_qos(
        config,
        session,
        service_class,
        cancel_token,
        original_sql,
        qos_state,
        rows_count,
        bytes_count,
        audit,
        metrics,
    ) {
        send_error_response(stream, &sqlstate, &message)?;
        return send_ready_after_copy(stream, *txn_status);
    }
    if let Err(ex) = charge_quota(
        config,
        session,
        QuotaUsage {
            rows: rows_count,
            bytes: bytes_count,
            ..Default::default()
        },
        audit,
        metrics,
        original_sql,
    ) {
        send_error_response(stream, SQLSTATE_QUOTA_EXCEEDED, &ex.to_string())?;
        return send_ready_after_copy(stream, *txn_status);
    }
    let Some(QueryResult::Rows { columns, rows, .. }) = results.into_iter().next() else {
        let message = "COPY TO STDOUT query did not return rows".to_string();
        return send_copy_error_ready(
            stream,
            audit,
            session,
            original_sql,
            "0A000",
            &message,
            *txn_status,
        );
    };
    audit.record_ok(&session.user, session.role, original_sql);
    let chunks = encode_copy_output(&columns, &rows, cmd.format, cmd.header);
    send_copy_out_response(stream, columns.len())?;
    for chunk in chunks {
        send_copy_data(stream, &chunk)?;
    }
    send_copy_done(stream)?;
    send_command_complete(stream, &format!("COPY {}", rows.len()))?;
    send_ready_after_copy(stream, *txn_status)
}

#[allow(clippy::too_many_arguments)]
fn run_copy_from<S: Read + Write, F>(
    stream: &mut S,
    cmd: &CopyCommand,
    original_sql: &str,
    session: &PgSession,
    config: &PgServerConfig,
    audit: &AuditLog,
    metrics: Option<&Arc<Metrics>>,
    execute_sql: &mut F,
    txn_session_id: u64,
    service_class: ServiceClass,
    cancel_token: &axion_metrics::CancellationToken,
    qos_state: &QosQueryState,
    row_filters: &[RowFilter],
    txn_status: &mut u8,
) -> io::Result<()>
where
    F: FnMut(u64, &str, &[RowFilter], ServiceClass) -> ExecOutcome,
{
    let CopyTarget::Table(table) = &cmd.target else {
        let message = "COPY FROM STDIN requires a table target".to_string();
        return send_copy_error_ready(
            stream,
            audit,
            session,
            original_sql,
            "42601",
            &message,
            *txn_status,
        );
    };
    let probe_projection = match &cmd.columns {
        Some(columns) => columns
            .iter()
            .map(|column| quote_copy_ident(column))
            .collect::<Vec<_>>()
            .join(", "),
        None => "*".to_string(),
    };
    let probe_sql = format!(
        "SELECT {probe_projection} FROM {} LIMIT 0",
        quote_copy_ident(table)
    );
    let (probe_result, status) = execute_sql(txn_session_id, &probe_sql, row_filters, service_class);
    *txn_status = status;
    let schema = match probe_result {
        Ok(results) => match results.into_iter().next() {
            Some(QueryResult::Rows { columns, .. }) => columns,
            _ => {
                let message = "COPY FROM STDIN target did not expose table columns".to_string();
                return send_copy_error_ready(
                    stream,
                    audit,
                    session,
                    original_sql,
                    "0A000",
                    &message,
                    *txn_status,
                );
            }
        },
        Err(err) => {
            let message = format!("COPY FROM STDIN: {err}");
            return send_copy_error_ready(
                stream,
                audit,
                session,
                original_sql,
                err.sqlstate(),
                &message,
                *txn_status,
            );
        }
    };

    send_copy_in_response(stream, schema.len())?;
    stream.flush()?;

    let mut data = Vec::new();
    let mut copy_fail: Option<String> = None;
    let mut protocol_error: Option<String> = None;
    loop {
        let Some((tag, payload)) = read_frontend_message(stream)? else {
            return Ok(());
        };
        match tag {
            b'd' => {
                if copy_fail.is_none() && protocol_error.is_none() {
                    data.extend_from_slice(&payload);
                }
            }
            b'c' => break,
            b'f' => {
                let text = payload
                    .split(|&b| b == 0)
                    .next()
                    .unwrap_or(&[])
                    .to_vec();
                copy_fail = Some(String::from_utf8_lossy(&text).to_string());
                break;
            }
            b'H' => stream.flush()?,
            b'X' => return Ok(()),
            other => {
                protocol_error = Some(format!(
                    "unexpected frontend message '{}' during COPY FROM STDIN",
                    other as char
                ));
                break;
            }
        }
    }
    if let Some(message) = protocol_error {
        return send_copy_error_ready(
            stream,
            audit,
            session,
            original_sql,
            "08P01",
            &message,
            *txn_status,
        );
    }
    if let Some(message) = copy_fail {
        mark_copy_transaction_error(
            execute_sql,
            txn_session_id,
            txn_status,
            row_filters,
            service_class,
        );
        let message = format!("COPY from stdin failed: {message}");
        return send_copy_error_ready(
            stream,
            audit,
            session,
            original_sql,
            "57014",
            &message,
            *txn_status,
        );
    }

    let parsed = match parse_copy_input(&data, cmd.format, cmd.header, schema.len()) {
        Ok(rows) => rows,
        Err(message) => {
            mark_copy_transaction_error(
                execute_sql,
                txn_session_id,
                txn_status,
                row_filters,
                service_class,
            );
            let message = format!("COPY FROM STDIN: {message}");
            return send_copy_error_ready(
                stream,
                audit,
                session,
                original_sql,
                "22P04",
                &message,
                *txn_status,
            );
        }
    };
    let rows_count = parsed.len() as u64;
    let bytes_count = data.len() as u64;
    let mut groups = Vec::with_capacity(parsed.len());
    for (row_idx, fields) in parsed.iter().enumerate() {
        let mut literals = Vec::with_capacity(fields.len());
        for (field, (_, column_type)) in fields.iter().zip(&schema) {
            match copy_field_literal(field.as_deref(), *column_type) {
                Ok(literal) => literals.push(literal),
                Err((sqlstate, message)) => {
                    mark_copy_transaction_error(
                        execute_sql,
                        txn_session_id,
                        txn_status,
                        row_filters,
                        service_class,
                    );
                    let message = format!("COPY FROM STDIN row {}: {message}", row_idx + 1);
                    return send_copy_error_ready(
                        stream,
                        audit,
                        session,
                        original_sql,
                        &sqlstate,
                        &message,
                        *txn_status,
                    );
                }
            }
        }
        groups.push(format!("({})", literals.join(", ")));
    }
    if let Err((sqlstate, message)) = finish_qos(
        config,
        session,
        service_class,
        cancel_token,
        original_sql,
        qos_state,
        rows_count,
        bytes_count,
        audit,
        metrics,
    ) {
        send_error_response(stream, &sqlstate, &message)?;
        return send_ready_after_copy(stream, *txn_status);
    }
    if rows_count == 0 {
        audit.record_ok(&session.user, session.role, original_sql);
        send_command_complete(stream, "COPY 0")?;
        return send_ready_after_copy(stream, *txn_status);
    }
    let columns_sql = schema
        .iter()
        .map(|(name, _)| quote_copy_ident(name))
        .collect::<Vec<_>>()
        .join(", ");
    let insert_sql = format!(
        "INSERT INTO {} ({columns_sql}) VALUES {};",
        quote_copy_ident(table),
        groups.join(", ")
    );
    let (insert_result, status) =
        execute_sql(txn_session_id, &insert_sql, row_filters, service_class);
    *txn_status = status;
    match insert_result {
        Ok(_) => {
            if let Err(ex) = charge_quota(
                config,
                session,
                QuotaUsage {
                    rows: rows_count,
                    bytes: bytes_count,
                    ..Default::default()
                },
                audit,
                metrics,
                original_sql,
            ) {
                send_error_response(stream, SQLSTATE_QUOTA_EXCEEDED, &ex.to_string())?;
                return send_ready_after_copy(stream, *txn_status);
            }
            audit.record_ok(&session.user, session.role, original_sql);
            send_command_complete(stream, &format!("COPY {rows_count}"))?;
        }
        Err(err) => {
            let message = format!("COPY FROM STDIN: {err}");
            return send_copy_error_ready(
                stream,
                audit,
                session,
                original_sql,
                err.sqlstate(),
                &message,
                *txn_status,
            );
        }
    }
    send_ready_after_copy(stream, *txn_status)
}

fn serve_stream_config_with<S, F>(
    mut stream: S,
    config: &PgServerConfig,
    audit: &AuditLog,
    metrics: Option<&Arc<Metrics>>,
    auth_limiter: &AuthRateLimiter,
    execute_sql: F,
) -> io::Result<()>
where
    S: Read + Write,
    F: FnMut(u64, &str, &[RowFilter], ServiceClass) -> ExecOutcome,
{
    loop {
        match read_startup_packet(&mut stream)? {
            None | Some(StartupPacket::Cancel) => return Ok(()),
            Some(StartupPacket::SslRequest) => {
                if let Some(tls) = &config.tls {
                    stream.write_all(b"S")?;
                    stream.flush()?;
                    let connector = rustls::ServerConnection::new(Arc::clone(tls))
                        .map_err(|e| io::Error::new(ErrorKind::Other, e.to_string()))?;
                    let tls_stream = rustls::StreamOwned::new(connector, stream);
                    return serve_after_startup(
                        tls_stream,
                        config,
                        audit,
                        metrics,
                        auth_limiter,
                        execute_sql,
                        None,
                        true,
                    );
                }
                stream.write_all(b"N")?;
                stream.flush()?;
            }
            Some(StartupPacket::Unsupported) => {
                send_error_response(&mut stream, "0A000", "unsupported protocol version")?;
                stream.flush()?;
                return Ok(());
            }
            Some(StartupPacket::Startup(params)) => {
                if config.require_tls {
                    send_error_response(&mut stream, "28000", "TLS connection required")?;
                    stream.flush()?;
                    return Ok(());
                }
                return serve_after_startup(
                    stream,
                    config,
                    audit,
                    metrics,
                    auth_limiter,
                    execute_sql,
                    Some(params),
                    false,
                );
            }
        }
    }
}

struct PreparedStatement {
    sql: String,
    param_oids: Vec<i32>,
}

struct Portal {
    sql: String,
    literals: Vec<String>,
    result_formats: Vec<i16>,
    result: Option<Vec<QueryResult>>,
    cursor: usize,
    complete: bool,
}

struct MsgCursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> MsgCursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn read_u8(&mut self) -> Result<u8, String> {
        let byte = *self
            .bytes
            .get(self.pos)
            .ok_or_else(|| "truncated frontend message".to_string())?;
        self.pos += 1;
        Ok(byte)
    }

    fn read_i16(&mut self) -> Result<i16, String> {
        if self.pos + 2 > self.bytes.len() {
            return Err("truncated frontend message".to_string());
        }
        let value = i16::from_be_bytes(self.bytes[self.pos..self.pos + 2].try_into().unwrap());
        self.pos += 2;
        Ok(value)
    }

    fn read_i32(&mut self) -> Result<i32, String> {
        if self.pos + 4 > self.bytes.len() {
            return Err("truncated frontend message".to_string());
        }
        let value = i32::from_be_bytes(self.bytes[self.pos..self.pos + 4].try_into().unwrap());
        self.pos += 4;
        Ok(value)
    }

    fn read_bytes(&mut self, len: usize) -> Result<&'a [u8], String> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| "frontend message length overflow".to_string())?;
        if end > self.bytes.len() {
            return Err("truncated frontend message".to_string());
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_cstring(&mut self) -> Result<String, String> {
        let rest = &self.bytes[self.pos..];
        let nul = rest
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| "unterminated cstring in frontend message".to_string())?;
        let text = std::str::from_utf8(&rest[..nul])
            .map_err(|_| "invalid UTF-8 in frontend message".to_string())?
            .to_string();
        self.pos += nul + 1;
        Ok(text)
    }

    fn is_finished(&self) -> bool {
        self.pos == self.bytes.len()
    }
}

fn quote_sql_string(text: &str) -> Result<String, String> {
    if text.contains('\0') {
        return Err("NUL byte in text parameter".to_string());
    }
    Ok(format!("'{}'", text.replace('\'', "''")))
}

fn literal_for_text(oid: i32, text: &str) -> Result<String, String> {
    match oid {
        20 | 21 | 23 | 26 => text
            .trim()
            .parse::<i64>()
            .map(|v| v.to_string())
            .map_err(|_| format!("invalid integer parameter: {text}")),
        700 | 701 => {
            let value = text
                .trim()
                .parse::<f64>()
                .map_err(|_| format!("invalid float parameter: {text}"))?;
            if !value.is_finite() {
                return Err("non-finite float parameter is unsupported".to_string());
            }
            Ok(value.to_string())
        }
        16 => match text.trim().to_ascii_lowercase().as_str() {
            "t" | "true" | "1" | "yes" | "on" => Ok("true".to_string()),
            "f" | "false" | "0" | "no" | "off" => Ok("false".to_string()),
            _ => Err(format!("invalid bool parameter: {text}")),
        },
        25 | 1043 | 19 => quote_sql_string(text),
        1082 => parse_date(text)
            .map(|d| format!("DATE '{}'", format_date(d)))
            .ok_or_else(|| format!("invalid date parameter: {text}")),
        1114 => parse_timestamp(text)
            .map(|t| format!("TIMESTAMP '{}'", format_timestamp(t)))
            .ok_or_else(|| format!("invalid timestamp parameter: {text}")),
        0 => {
            let trimmed = text.trim();
            if let Ok(v) = trimmed.parse::<i64>() {
                return Ok(v.to_string());
            }
            if trimmed.contains('.') || trimmed.contains('e') || trimmed.contains('E') {
                if let Ok(v) = trimmed.parse::<f64>() {
                    if v.is_finite() {
                        return Ok(v.to_string());
                    }
                }
            }
            match trimmed.to_ascii_lowercase().as_str() {
                "true" => return Ok("true".to_string()),
                "false" => return Ok("false".to_string()),
                "null" => return Ok("NULL".to_string()),
                _ => quote_sql_string(text),
            }
        }
        other => Err(format!("unsupported parameter OID {other}")),
    }
}

fn literal_for_binary(oid: i32, bytes: &[u8]) -> Result<String, String> {
    match oid {
        20 | 26 if bytes.len() == 8 => {
            Ok(i64::from_be_bytes(bytes.try_into().unwrap()).to_string())
        }
        21 if bytes.len() == 2 => Ok(i16::from_be_bytes(bytes.try_into().unwrap()).to_string()),
        23 if bytes.len() == 4 => Ok(i32::from_be_bytes(bytes.try_into().unwrap()).to_string()),
        700 if bytes.len() == 4 => {
            let v = f32::from_be_bytes(bytes.try_into().unwrap()) as f64;
            if !v.is_finite() {
                return Err("non-finite float parameter is unsupported".to_string());
            }
            Ok(v.to_string())
        }
        701 if bytes.len() == 8 => {
            let v = f64::from_be_bytes(bytes.try_into().unwrap());
            if !v.is_finite() {
                return Err("non-finite float parameter is unsupported".to_string());
            }
            Ok(v.to_string())
        }
        16 if bytes.len() == 1 => Ok(if bytes[0] != 0 { "true" } else { "false" }.to_string()),
        25 | 1043 | 19 => {
            let text = std::str::from_utf8(bytes)
                .map_err(|_| "invalid UTF-8 text parameter".to_string())?;
            quote_sql_string(text)
        }
        1082 if bytes.len() == 4 => {
            let days = i32::from_be_bytes(bytes.try_into().unwrap()) + 10_957;
            Ok(format!("DATE '{}'", format_date(days)))
        }
        1114 if bytes.len() == 8 => {
            let micros = i64::from_be_bytes(bytes.try_into().unwrap())
                .checked_add(10_957 * 86_400_000_000)
                .ok_or_else(|| "timestamp parameter overflow".to_string())?;
            Ok(format!("TIMESTAMP '{}'", format_timestamp(micros)))
        }
        other => Err(format!(
            "unsupported binary parameter format for OID {other} ({} bytes)",
            bytes.len()
        )),
    }
}

/// Scans outside strings/comments and replaces `$n` placeholders with SQL literals.
fn substitute_parameters(sql: &str, literals: &[String]) -> Result<String, String> {
    let bytes = sql.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(sql.len() + 16);
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            let start = i;
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            out.extend_from_slice(&bytes[start..i]);
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            let start = i;
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            if i + 1 >= bytes.len() {
                return Err("unterminated block comment".to_string());
            }
            i += 2;
            out.extend_from_slice(&bytes[start..i]);
            continue;
        }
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
                return Err("unterminated quoted SQL literal/identifier".to_string());
            }
            out.extend_from_slice(&bytes[start..i]);
            continue;
        }
        if b == b'$' && i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit() {
            let start = i + 1;
            let mut end = start;
            while end < bytes.len() && bytes[end].is_ascii_digit() {
                end += 1;
            }
            let idx: usize = sql[start..end]
                .parse()
                .map_err(|_| "invalid parameter index".to_string())?;
            if idx == 0 || idx > literals.len() {
                return Err(format!("no value supplied for parameter ${idx}"));
            }
            out.extend_from_slice(literals[idx - 1].as_bytes());
            i = end;
            continue;
        }
        out.push(b);
        i += 1;
    }
    String::from_utf8(out).map_err(|_| "SQL is not valid UTF-8".to_string())
}

fn max_param_index(sql: &str) -> usize {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let mut max_idx = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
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
            i = (i + 2).min(bytes.len());
            continue;
        }
        if b == b'\'' || b == b'"' {
            let quote = b;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == quote {
                    if i + 1 < bytes.len() && bytes[i + 1] == quote {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }
        if b == b'$' && i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit() {
            let start = i + 1;
            let mut end = start;
            while end < bytes.len() && bytes[end].is_ascii_digit() {
                end += 1;
            }
            if let Ok(idx) = sql[start..end].parse::<usize>() {
                max_idx = max_idx.max(idx);
            }
            i = end;
            continue;
        }
        i += 1;
    }
    max_idx
}

fn send_parse_complete<W: Write>(w: &mut W) -> io::Result<()> {
    write_msg(w, b'1', &[])
}

fn send_bind_complete<W: Write>(w: &mut W) -> io::Result<()> {
    write_msg(w, b'2', &[])
}

fn send_close_complete<W: Write>(w: &mut W) -> io::Result<()> {
    write_msg(w, b'3', &[])
}

fn send_no_data<W: Write>(w: &mut W) -> io::Result<()> {
    write_msg(w, b'n', &[])
}

fn send_portal_suspended<W: Write>(w: &mut W) -> io::Result<()> {
    write_msg(w, b's', &[])
}

fn send_parameter_description<W: Write>(w: &mut W, oids: &[i32]) -> io::Result<()> {
    let count = i16::try_from(oids.len())
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "too many parameters"))?;
    let mut body = Vec::with_capacity(2 + oids.len() * 4);
    body.extend_from_slice(&count.to_be_bytes());
    for oid in oids {
        body.extend_from_slice(&oid.to_be_bytes());
    }
    write_msg(w, b't', &body)
}

fn is_row_returning_sql(sql: &str) -> bool {
    let trimmed = sql.trim_start();
    let upper = trimmed
        .chars()
        .take_while(|c| c.is_ascii_alphabetic())
        .collect::<String>()
        .to_ascii_uppercase();
    if upper == "SEARCH" {
        let rest = trimmed[upper.len()..].trim_start();
        let next: String = rest
            .chars()
            .take_while(|c| c.is_ascii_alphabetic())
            .collect();
        return !next.eq_ignore_ascii_case("refresh");
    }
    matches!(upper.as_str(), "SELECT" | "SHOW")
}

fn unix_now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
}

fn result_row_and_byte_counts(results: &[QueryResult]) -> (u64, u64) {
    let mut total_rows = 0u64;
    let mut total_bytes = 0u64;
    let mut scratch = Vec::new();
    for result in results {
        match result {
            QueryResult::Rows { columns, rows, .. } => {
                for (name, _) in columns {
                    total_bytes = total_bytes.saturating_add(name.len() as u64);
                }
                total_rows = total_rows.saturating_add(rows.len() as u64);
                for row in rows {
                    for value in row {
                        let len = match value {
                            Value::Null => 0,
                            Value::Text(text) => text.len(),
                            Value::Blob(bytes) => 2 + bytes.len() * 2,
                            Value::Int(v) => {
                                let mut n = v.unsigned_abs();
                                let mut digits = 1usize;
                                while n >= 10 {
                                    n /= 10;
                                    digits += 1;
                                }
                                digits + usize::from(*v < 0)
                            }
                            Value::Bool(_) => 1,
                            _ => {
                                scratch.clear();
                                append_pg_text_value(value, &mut scratch);
                                scratch.len()
                            }
                        };
                        total_bytes = total_bytes.saturating_add(len as u64);
                    }
                }
            }
            QueryResult::Command { tag } => {
                total_bytes = total_bytes.saturating_add(tag.len() as u64);
            }
        }
    }
    (total_rows, total_bytes)
}

fn charge_quota(
    config: &PgServerConfig,
    session: &PgSession,
    delta: QuotaUsage,
    audit: &AuditLog,
    metrics: Option<&Arc<Metrics>>,
    sql: &str,
) -> Result<(), axion_metrics::QuotaExceeded> {
    let subject = session.quota_subject_cow();
    match config.quotas.consume(
        subject.as_ref(),
        session.tenant.as_deref(),
        session.role.as_str(),
        delta,
    ) {
        Ok(()) => Ok(()),
        Err(exceeded) => {
            if let Some(metrics) = metrics {
                metrics.inc(
                    "pgwire_quota_rejections_total",
                    &[
                        ("subject", subject.as_ref()),
                        ("resource", exceeded.resource.as_str()),
                    ],
                    1,
                );
            }
            audit.record(
                &session.user,
                session.role,
                sql,
                false,
                format!("{SQLSTATE_QUOTA_EXCEEDED}: {exceeded}"),
            );
            Err(exceeded)
        }
    }
}

fn show_introspection(
    sql: &str,
    session: &PgSession,
    config: &PgServerConfig,
) -> Option<Result<(Vec<String>, Vec<Vec<Option<String>>>), (String, String)>> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let mut parts = trimmed.split_whitespace();
    let first = parts.next()?;
    if !first.eq_ignore_ascii_case("SHOW") {
        return None;
    }
    let second = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    match second.to_ascii_uppercase().as_str() {
        "API_KEYS" => {
            if session.role != PgRole::Admin {
                return Some(Err((
                    "42501".to_string(),
                    "permission denied: API key introspection requires admin role".to_string(),
                )));
            }
            let columns = vec![
                "id".to_string(),
                "user".to_string(),
                "role".to_string(),
                "tenant".to_string(),
                "tables".to_string(),
                "indexes".to_string(),
                "claims".to_string(),
                "created_at".to_string(),
                "expires_at".to_string(),
                "revoked".to_string(),
            ];
            let rows = config
                .api_keys
                .list()
                .into_iter()
                .map(|meta| {
                    let claims = meta
                        .claims
                        .iter()
                        .map(|(k, v)| format!("{k}={v}"))
                        .collect::<Vec<_>>()
                        .join(";");
                    vec![
                        Some(meta.id),
                        Some(meta.user),
                        Some(meta.role.as_str().to_string()),
                        meta.tenant,
                        Some(meta.tables.join(",")),
                        Some(meta.indexes.join(",")),
                        Some(claims),
                        Some(meta.created_at.to_string()),
                        meta.expires_at.map(|ts| ts.to_string()),
                        Some(meta.revoked.to_string()),
                    ]
                })
                .collect();
            Some(Ok((columns, rows)))
        }
        "QUOTAS" => {
            let columns = vec![
                "subject".to_string(),
                "queries".to_string(),
                "rows".to_string(),
                "bytes".to_string(),
                "max_queries".to_string(),
                "max_rows".to_string(),
                "max_bytes".to_string(),
            ];
            let opt = |value: Option<u64>| value.map(|v| v.to_string());
            if session.role == PgRole::Admin {
                let rows = config
                    .quotas
                    .snapshot()
                    .into_iter()
                    .map(|snapshot| {
                        vec![
                            Some(snapshot.subject),
                            Some(snapshot.usage.queries.to_string()),
                            Some(snapshot.usage.rows.to_string()),
                            Some(snapshot.usage.bytes.to_string()),
                            opt(snapshot.limits.max_queries),
                            opt(snapshot.limits.max_rows),
                            opt(snapshot.limits.max_bytes),
                        ]
                    })
                    .collect();
                Some(Ok((columns, rows)))
            } else {
                let subject = session.quota_subject();
                let usage = config.quotas.usage(&subject);
                let limits = config.quotas.limits_for(
                    &subject,
                    session.tenant.as_deref(),
                    session.role.as_str(),
                );
                let rows = vec![vec![
                    Some(subject),
                    Some(usage.queries.to_string()),
                    Some(usage.rows.to_string()),
                    Some(usage.bytes.to_string()),
                    opt(limits.max_queries),
                    opt(limits.max_rows),
                    opt(limits.max_bytes),
                ]];
                Some(Ok((columns, rows)))
            }
        }
        "QOS" => {
            let columns = vec![
                "scope".to_string(),
                "name".to_string(),
                "max_concurrent".to_string(),
                "max_rows_per_query".to_string(),
                "max_bytes_per_query".to_string(),
                "query_timeout_ms".to_string(),
                "active".to_string(),
            ];
            let opt = |value: Option<u64>| value.map(|v| v.to_string());
            let class = session
                .service_class()
                .unwrap_or(config.default_service_class);
            if session.role == PgRole::Admin {
                let (active_subjects, active_tenants) = config.qos.active_counts();
                let mut rows = Vec::new();
                for (class, limits) in config.qos.class_limits() {
                    rows.push(vec![
                        Some("class".to_string()),
                        Some(class.as_str().to_string()),
                        limits.max_concurrent.map(|v| v.to_string()),
                        opt(limits.max_rows_per_query),
                        opt(limits.max_bytes_per_query),
                        opt(limits.query_timeout_ms),
                        Some("0".to_string()),
                    ]);
                }
                for (tenant, limits) in config.qos.tenant_limits() {
                    rows.push(vec![
                        Some("tenant".to_string()),
                        Some(tenant.clone()),
                        limits.max_concurrent.map(|v| v.to_string()),
                        opt(limits.max_rows_per_query),
                        opt(limits.max_bytes_per_query),
                        opt(limits.query_timeout_ms),
                        Some(
                            active_tenants
                                .get(&tenant)
                                .copied()
                                .unwrap_or(0)
                                .to_string(),
                        ),
                    ]);
                }
                for (subject, limits) in config.qos.subject_limits() {
                    rows.push(vec![
                        Some("subject".to_string()),
                        Some(subject.clone()),
                        limits.max_concurrent.map(|v| v.to_string()),
                        opt(limits.max_rows_per_query),
                        opt(limits.max_bytes_per_query),
                        opt(limits.query_timeout_ms),
                        Some(
                            active_subjects
                                .get(&subject)
                                .copied()
                                .unwrap_or(0)
                                .to_string(),
                        ),
                    ]);
                }
                Some(Ok((columns, rows)))
            } else {
                let subject = session.quota_subject();
                let limits =
                    config
                        .qos
                        .effective_limits(&subject, session.tenant.as_deref(), class);
                let active = active_for_scope(&config.qos, &subject, session.tenant.as_deref());
                let row = vec![
                    Some("effective".to_string()),
                    Some(subject),
                    limits.max_concurrent.map(|v| v.to_string()),
                    opt(limits.max_rows_per_query),
                    opt(limits.max_bytes_per_query),
                    opt(limits.query_timeout_ms),
                    Some(active.to_string()),
                ];
                Some(Ok((columns, vec![row])))
            }
        }
        _ => None,
    }
}

fn active_for_scope(qos: &QosRegistry, subject: &str, tenant: Option<&str>) -> u32 {
    let subject_active = qos.active_for_subject(subject);
    let tenant_active = tenant.map(|t| qos.active_for_tenant(t)).unwrap_or(0);
    subject_active.max(tenant_active)
}

fn record_auth_lockout(
    auth_limiter: &AuthRateLimiter,
    metrics: Option<&Arc<Metrics>>,
    method: &str,
    user: &str,
    now: u64,
) {
    if auth_limiter.record_failure(user, now).is_some() {
        if let Some(metrics) = metrics {
            metrics.inc("pgwire_auth_lockouts_total", &[("method", method)], 1);
        }
    }
}

fn serve_after_startup<S, F>(
    stream: S,
    config: &PgServerConfig,
    audit: &AuditLog,
    metrics: Option<&Arc<Metrics>>,
    auth_limiter: &AuthRateLimiter,
    mut execute_sql: F,
    mut first_startup: Option<Vec<u8>>,
    tls_active: bool,
) -> io::Result<()>
where
    S: Read + Write,
    F: FnMut(u64, &str, &[RowFilter], ServiceClass) -> ExecOutcome,
{
    let mut stream = OutBuf::new(stream);
    static NEXT_PGWIRE_SESSION_ID: AtomicU64 = AtomicU64::new(1);
    let txn_session_id = NEXT_PGWIRE_SESSION_ID.fetch_add(1, Ordering::Relaxed);
    let params_bytes = loop {
        if let Some(params) = first_startup.take() {
            break params;
        }
        match read_startup_packet(&mut stream)? {
            None | Some(StartupPacket::Cancel) => return Ok(()),
            Some(StartupPacket::SslRequest) => {
                stream.write_all(b"N")?;
                stream.flush()?;
            }
            Some(StartupPacket::Unsupported) => {
                send_error_response(&mut stream, "0A000", "unsupported protocol version")?;
                stream.flush()?;
                return Ok(());
            }
            Some(StartupPacket::Startup(params)) => {
                if config.require_tls && !tls_active {
                    send_error_response(&mut stream, "28000", "TLS connection required")?;
                    stream.flush()?;
                    return Ok(());
                }
                break params;
            }
        }
    };
    let params = parse_startup_params(&params_bytes)?;
    let user = params.get("user").cloned().unwrap_or_default();

    let key_param = params
        .get("api_key")
        .map(|value| (value.as_str(), false))
        .or_else(|| {
            params
                .get("tenant_token")
                .map(|value| (value.as_str(), true))
        });
    let jwt_param = params.get("jwt").map(String::as_str);
    let auth_method = if let Some((_, is_tenant)) = key_param {
        if is_tenant { "tenant_token" } else { "api_key" }
    } else if jwt_param.is_some() {
        "jwt"
    } else if let Some(authenticator) = &config.authenticator {
        authenticator.method()
    } else if config.auth.is_some() {
        "scram"
    } else {
        "missing"
    };
    let auth_now = unix_now_secs();
    if config.auth_required() {
        if let Some(retry_after) = auth_limiter.retry_after(&user, auth_now) {
            if let Some(metrics) = metrics {
                metrics.inc(
                    "pgwire_auth_rate_limited_total",
                    &[("method", auth_method)],
                    1,
                );
            }
            audit.record(
                &user,
                PgRole::ReadOnly,
                "<authenticate>",
                false,
                format!(
                    "28000: too many failed authentication attempts; retry after {retry_after}s"
                ),
            );
            reject_auth(
                &mut stream,
                "28000",
                "too many failed authentication attempts; try again later",
            )?;
            return Ok(());
        }
    }
    let mut send_auth_ok_flag = !config.auth_required();
    let session = if let Some((token, is_tenant_token)) = key_param {
        match config.api_keys.authenticate(token, unix_now_secs()) {
            Ok(metadata) => {
                if is_tenant_token && metadata.tenant.is_none() {
                    if let Some(metrics) = metrics {
                        metrics.inc(
                            "pgwire_auth_failures_total",
                            &[("method", "tenant_token")],
                            1,
                        );
                    }
                    record_auth_lockout(auth_limiter, metrics, "tenant_token", &user, auth_now);
                    audit.record(
                        &user,
                        PgRole::ReadOnly,
                        "<authenticate>",
                        false,
                        "28000: invalid tenant token",
                    );
                    reject_auth(&mut stream, "28000", "invalid tenant token")?;
                    return Ok(());
                }
                if let Some(metrics) = metrics {
                    metrics.inc("pgwire_auth_success_total", &[("method", "api_key")], 1);
                }
                auth_limiter.record_success(&user);
                send_auth_ok_flag = true;
                PgSession::from_api_key(&metadata)
            }
            Err(err) => {
                if let Some(metrics) = metrics {
                    metrics.inc("pgwire_auth_failures_total", &[("method", "api_key")], 1);
                }
                record_auth_lockout(auth_limiter, metrics, "api_key", &user, auth_now);
                let detail = match err {
                    ApiKeyError::Expired => "28000: API key expired",
                    ApiKeyError::Revoked => "28000: API key revoked",
                    _ => "28000: invalid API key",
                };
                audit.record(&user, PgRole::ReadOnly, "<authenticate>", false, detail);
                reject_auth(&mut stream, "28000", detail)?;
                return Ok(());
            }
        }
    } else if let Some(token) = jwt_param {
        match &config.jwt {
            Some(jwt) => match jwt.validate(token, unix_now_secs()) {
                Ok(identity) => {
                    if let Some(metrics) = metrics {
                        metrics.inc("pgwire_auth_success_total", &[("method", "jwt")], 1);
                    }
                    auth_limiter.record_success(&user);
                    send_auth_ok_flag = true;
                    PgSession::from_jwt(&identity)
                }
                Err(err) => {
                    if let Some(metrics) = metrics {
                        metrics.inc("pgwire_auth_failures_total", &[("method", "jwt")], 1);
                    }
                    record_auth_lockout(auth_limiter, metrics, "jwt", &user, auth_now);
                    let detail = format!("28000: JWT authentication failed: {err}");
                    audit.record(&user, PgRole::ReadOnly, "<authenticate>", false, &detail);
                    reject_auth(&mut stream, "28000", &detail)?;
                    return Ok(());
                }
            },
            None => {
                if let Some(metrics) = metrics {
                    metrics.inc("pgwire_auth_failures_total", &[("method", "jwt")], 1);
                }
                record_auth_lockout(auth_limiter, metrics, "jwt", &user, auth_now);
                audit.record(
                    &user,
                    PgRole::ReadOnly,
                    "<authenticate>",
                    false,
                    "28000: JWT authentication is not configured",
                );
                reject_auth(&mut stream, "28000", "JWT authentication is not configured")?;
                return Ok(());
            }
        }
    } else if let Some(authenticator) = &config.authenticator {
        match pilot_authenticate_password(&mut stream, authenticator.as_ref(), &user)? {
            Ok(identity) => {
                if let Some(metrics) = metrics {
                    metrics.inc(
                        "pgwire_auth_success_total",
                        &[("method", authenticator.method())],
                        1,
                    );
                }
                auth_limiter.record_success(&user);
                send_auth_ok_flag = true;
                PgSession::from_authenticator(&identity)
            }
            Err(err) => {
                if let Some(metrics) = metrics {
                    metrics.inc(
                        "pgwire_auth_failures_total",
                        &[("method", authenticator.method())],
                        1,
                    );
                }
                record_auth_lockout(
                    auth_limiter,
                    metrics,
                    authenticator.method(),
                    &user,
                    auth_now,
                );
                let detail = format!("28000: authentication failed: {err}");
                audit.record(&user, PgRole::ReadOnly, "<authenticate>", false, &detail);
                reject_auth(&mut stream, "28000", "authentication failed")?;
                return Ok(());
            }
        }
    } else if let Some(auth) = &config.auth {
        if !authenticate_scram(&mut stream, auth, &user)? {
            if let Some(metrics) = metrics {
                metrics.inc("pgwire_auth_failures_total", &[("method", "scram")], 1);
            }
            record_auth_lockout(auth_limiter, metrics, "scram", &user, auth_now);
            audit.record(
                &user,
                PgRole::ReadOnly,
                "<authenticate>",
                false,
                "28000: password authentication failed",
            );
            return Ok(());
        }
        if let Some(metrics) = metrics {
            metrics.inc("pgwire_auth_success_total", &[("method", "scram")], 1);
        }
        auth_limiter.record_success(&user);
        send_auth_ok_flag = true;
        PgSession {
            user: user.clone(),
            role: auth.role_for(&user).unwrap_or(PgRole::ReadOnly),
            tenant: None,
            claims: BTreeMap::new(),
            table_scopes: Vec::new(),
            index_scopes: Vec::new(),
            key_id: None,
            api_key_id: None,
        }
    } else if config.auth_required() {
        if let Some(metrics) = metrics {
            metrics.inc("pgwire_auth_failures_total", &[("method", "missing")], 1);
        }
        record_auth_lockout(auth_limiter, metrics, "missing", &user, auth_now);
        audit.record(
            &user,
            PgRole::ReadOnly,
            "<authenticate>",
            false,
            "28000: authentication required",
        );
        reject_auth(&mut stream, "28000", "authentication required")?;
        return Ok(());
    } else {
        PgSession {
            user: user.clone(),
            role: PgRole::Admin,
            tenant: None,
            claims: BTreeMap::new(),
            table_scopes: Vec::new(),
            index_scopes: Vec::new(),
            key_id: None,
            api_key_id: None,
        }
    };
    if send_auth_ok_flag {
        send_auth_ok(&mut stream)?;
    }
    let service_class = session
        .service_class()
        .unwrap_or(config.default_service_class);
    let (session_id, cancel_token) = config.qos.register_session(service_class);
    let _session_guard = SessionQosGuard {
        qos: Arc::clone(&config.qos),
        session_id,
    };
    send_param_status(&mut stream, "server_version", "16.0 (AxionDB)")?;
    send_param_status(&mut stream, "client_encoding", "UTF8")?;
    send_param_status(&mut stream, "standard_conforming_strings", "on")?;
    send_backend_key_data(&mut stream, session_id.min(i32::MAX as u64) as i32, 42)?;
    send_ready_for_query(&mut stream, b'I')?;
    stream.flush()?;

    // Query message loop (simple + extended query protocol)
    let mut prepared: BTreeMap<String, PreparedStatement> = BTreeMap::new();
    let mut portals: BTreeMap<String, Portal> = BTreeMap::new();
    let mut in_extended_error = false;
    let mut txn_status = b'I';
    let rollback_filters = config
        .resolve_row_filters(&session, "ROLLBACK")
        .unwrap_or_default();

    let loop_result = (|| -> io::Result<()> {
    let mut pending_flush = false;
    let mut msg_buf: Vec<u8> = Vec::new();
    loop {
        if pending_flush {
            stream.flush()?;
        }
        let Some(tag) = read_frontend_message_into(&mut stream, &mut msg_buf)? else {
            break;
        };
        pending_flush = true;
        if in_extended_error && tag != b'S' && tag != b'X' {
            continue;
        }
        match tag {
            b'X' => {
                return Ok(());
            }
            b'Q' => {
                in_extended_error = false;
                let payload = &msg_buf[..];
                let sql_bytes = payload.strip_suffix(&[0]).unwrap_or(payload);
                let sql = match std::str::from_utf8(sql_bytes) {
                    Ok(s) => s,
                    Err(e) => {
                        send_error_response(&mut stream, "22021", &format!("invalid UTF-8: {e}"))?;
                        send_ready_for_query(&mut stream, txn_status)?;
                        stream.flush()?;
                        continue;
                    }
                };

                if let Some(introspection) = show_introspection(&sql, &session, config) {
                    match introspection {
                        Ok((columns, rows)) => {
                            audit.record_ok(&session.user, session.role, &sql);
                            let col_defs: Vec<(String, ColumnType)> = columns
                                .iter()
                                .map(|name| (name.clone(), ColumnType::Text))
                                .collect();
                            send_row_description(&mut stream, &col_defs)?;
                            for row in &rows {
                                stream.write_string_row(row)?;
                            }
                            send_command_complete(&mut stream, &format!("SELECT {}", rows.len()))?;
                        }
                        Err((sqlstate, message)) => {
                            audit.record(
                                &session.user,
                                session.role,
                                &sql,
                                false,
                                format!("{sqlstate}: {message}"),
                            );
                            send_error_response(&mut stream, &sqlstate, &message)?;
                        }
                    }
                    send_ready_for_query(&mut stream, txn_status)?;
                    stream.flush()?;
                    continue;
                }

                if let Err(message) = check_permission_for(config, &session, &sql) {
                    audit.record(
                        &session.user,
                        session.role,
                        &sql,
                        false,
                        format!("42501: {message}"),
                    );
                    send_error_response(&mut stream, "42501", &message)?;
                    send_ready_for_query(&mut stream, txn_status)?;
                    stream.flush()?;
                    continue;
                }
                if let Err(ex) = charge_quota(
                    config,
                    &session,
                    QuotaUsage {
                        queries: 1,
                        ..Default::default()
                    },
                    audit,
                    metrics,
                    &sql,
                ) {
                    send_error_response(&mut stream, SQLSTATE_QUOTA_EXCEEDED, &ex.to_string())?;
                    send_ready_for_query(&mut stream, txn_status)?;
                    stream.flush()?;
                    continue;
                }
                let row_filters = match config.resolve_row_filters(&session, &sql) {
                    Ok(filters) => filters,
                    Err(message) => {
                        audit.record(
                            &session.user,
                            session.role,
                            &sql,
                            false,
                            format!("42501: {message}"),
                        );
                        send_error_response(&mut stream, "42501", &message)?;
                        send_ready_for_query(&mut stream, txn_status)?;
                        stream.flush()?;
                        continue;
                    }
                };

                let qos_state = match begin_qos(
                    config,
                    &session,
                    service_class,
                    &cancel_token,
                    audit,
                    metrics,
                    &sql,
                ) {
                    Ok(state) => state,
                    Err((sqlstate, message)) => {
                        send_error_response(&mut stream, &sqlstate, &message)?;
                        send_ready_for_query(&mut stream, txn_status)?;
                        stream.flush()?;
                        continue;
                    }
                };
                match parse_copy_statement(&sql) {
                    Ok(Some(copy_cmd)) => {
                        match copy_cmd.direction {
                            CopyDirection::ToStdout => {
                                run_copy_to(
                                    &mut stream,
                                    &copy_cmd,
                                    &sql,
                                    &session,
                                    config,
                                    audit,
                                    metrics,
                                    &mut execute_sql,
                                    txn_session_id,
                                    service_class,
                                    &cancel_token,
                                    &qos_state,
                                    &row_filters,
                                    &mut txn_status,
                                )?;
                            }
                            CopyDirection::FromStdin => {
                                run_copy_from(
                                    &mut stream,
                                    &copy_cmd,
                                    &sql,
                                    &session,
                                    config,
                                    audit,
                                    metrics,
                                    &mut execute_sql,
                                    txn_session_id,
                                    service_class,
                                    &cancel_token,
                                    &qos_state,
                                    &row_filters,
                                    &mut txn_status,
                                )?;
                            }
                        }
                        continue;
                    }
                    Ok(None) => {}
                    Err(message) => {
                        mark_copy_transaction_error(
                            &mut execute_sql,
                            txn_session_id,
                            &mut txn_status,
                            &row_filters,
                            service_class,
                        );
                        send_copy_error_ready(
                            &mut stream,
                            audit,
                            &session,
                            &sql,
                            "42601",
                            &format!("COPY: {message}"),
                            txn_status,
                        )?;
                        continue;
                    }
                }
                let (exec_result, status) =
                    execute_sql(txn_session_id, &sql, &row_filters, service_class);
                txn_status = status;
                match exec_result {
                    Ok(results) => {
                        let (rows, bytes) = result_row_and_byte_counts(&results);
                        if let Err((sqlstate, message)) = finish_qos(
                            config,
                            &session,
                            service_class,
                            &cancel_token,
                            &sql,
                            &qos_state,
                            rows,
                            bytes,
                            audit,
                            metrics,
                        ) {
                            send_error_response(&mut stream, &sqlstate, &message)?;
                            send_ready_for_query(&mut stream, txn_status)?;
                            stream.flush()?;
                            continue;
                        }
                        if let Err(ex) = charge_quota(
                            config,
                            &session,
                            QuotaUsage {
                                rows,
                                bytes,
                                ..Default::default()
                            },
                            audit,
                            metrics,
                            &sql,
                        ) {
                            send_error_response(
                                &mut stream,
                                SQLSTATE_QUOTA_EXCEEDED,
                                &ex.to_string(),
                            )?;
                            send_ready_for_query(&mut stream, txn_status)?;
                            stream.flush()?;
                            continue;
                        }
                        audit.record_ok(&session.user, session.role, &sql);
                        if results.is_empty() {
                            send_empty_query(&mut stream)?;
                        } else {
                            for res in results {
                                match res {
                                    QueryResult::Rows { columns, rows, .. } => {
                                        stream.write_row_description(&columns, None)?;
                                        let row_count = rows.len();
                                        for row in rows {
                                            stream.write_text_row(&row)?;
                                        }
                                        stream.write_select_complete(row_count)?;
                                    }
                                    QueryResult::Command { tag } => {
                                        stream.write_command_complete(&tag)?;
                                    }
                                }
                            }
                        }
                    }
                    Err(err) => {
                        audit.record(
                            &session.user,
                            session.role,
                            &sql,
                            false,
                            format!("{}: {err}", err.sqlstate()),
                        );
                        send_error_response(&mut stream, err.sqlstate(), &err.to_string())?;
                    }
                }
                stream.write_ready_for_query(txn_status)?;
                stream.flush()?;
            }
            b'P' => {
                let mut cursor = MsgCursor::new(&msg_buf);
                let parsed = (|| -> Result<(String, String, Vec<i32>), String> {
                    let stmt_name = cursor.read_cstring()?;
                    let sql = cursor.read_cstring()?;
                    let count = cursor.read_i16()?;
                    if count < 0 {
                        return Err("negative parameter count".to_string());
                    }
                    let mut oids = Vec::with_capacity(count as usize);
                    for _ in 0..count {
                        oids.push(cursor.read_i32()?);
                    }
                    if !cursor.is_finished() {
                        return Err("trailing bytes in Parse message".to_string());
                    }
                    Ok((stmt_name, sql, oids))
                })();
                match parsed {
                    Ok((name, sql, mut oids)) => {
                        let required = max_param_index(&sql);
                        if oids.len() < required {
                            oids.resize(required, 0);
                        }
                        prepared.insert(
                            name,
                            PreparedStatement {
                                sql,
                                param_oids: oids,
                            },
                        );
                        send_parse_complete(&mut stream)?;
                    }
                    Err(msg) => {
                        send_error_response(&mut stream, "08P01", &msg)?;
                        in_extended_error = true;
                    }
                }
            }
            b'B' => {
                let mut cursor = MsgCursor::new(&msg_buf);
                let parsed =
                    (|| -> Result<(String, String, Vec<(i16, Option<Vec<u8>>)>, Vec<i16>), String> {
                        let portal_name = cursor.read_cstring()?;
                        let stmt_name = cursor.read_cstring()?;
                        let fmt_count = cursor.read_i16()?;
                        if fmt_count < 0 {
                            return Err("negative parameter format count".to_string());
                        }
                        let mut formats = Vec::with_capacity(fmt_count as usize);
                        for _ in 0..fmt_count {
                            formats.push(cursor.read_i16()?);
                        }
                        let param_count = cursor.read_i16()?;
                        if param_count < 0 {
                            return Err("negative parameter count".to_string());
                        }
                        let param_count = param_count as usize;
                        if !(formats.is_empty()
                            || formats.len() == 1
                            || formats.len() == param_count)
                        {
                            return Err("parameter format count mismatch".to_string());
                        }
                        let mut raw = Vec::with_capacity(param_count);
                        for idx in 0..param_count {
                            let format = if formats.len() == 1 {
                                formats[0]
                            } else if formats.len() == param_count {
                                formats[idx]
                            } else {
                                0
                            };
                            let len = cursor.read_i32()?;
                            if len < 0 {
                                raw.push((format, None));
                            } else {
                                raw.push((format, Some(cursor.read_bytes(len as usize)?.to_vec())));
                            }
                        }
                        let res_fmt_count = cursor.read_i16()?;
                        if res_fmt_count < 0 {
                            return Err("negative result format count".to_string());
                        }
                        let mut result_formats = Vec::with_capacity(res_fmt_count as usize);
                        for _ in 0..res_fmt_count {
                            let fmt = cursor.read_i16()?;
                            if fmt != 0 && fmt != 1 {
                                return Err(format!(
                                    "unsupported result format code {fmt}; only text (0) and binary (1) are supported"
                                ));
                            }
                            result_formats.push(fmt);
                        }
                        if !cursor.is_finished() {
                            return Err("trailing bytes in Bind message".to_string());
                        }
                        Ok((portal_name, stmt_name, raw, result_formats))
                    })();
                match parsed {
                    Ok((portal_name, stmt_name, raw_params, result_formats)) => {
                        let Some(stmt) = prepared.get(&stmt_name) else {
                            send_error_response(
                                &mut stream,
                                "26000",
                                &format!("prepared statement \"{stmt_name}\" does not exist"),
                            )?;
                            in_extended_error = true;
                            continue;
                        };
                        let required = max_param_index(&stmt.sql).max(stmt.param_oids.len());
                        if raw_params.len() != required {
                            send_error_response(
                                &mut stream,
                                "08P01",
                                "bind parameter count does not match statement",
                            )?;
                            in_extended_error = true;
                            continue;
                        }
                        let mut literals = Vec::with_capacity(raw_params.len());
                        let mut conv_err = None;
                        for (idx, (format, data)) in raw_params.iter().enumerate() {
                            let oid = stmt.param_oids.get(idx).copied().unwrap_or(0);
                            let literal = match data {
                                None => Ok("NULL".to_string()),
                                Some(bytes) if *format == 0 => std::str::from_utf8(bytes)
                                    .map_err(|_| "text parameter is not UTF-8".to_string())
                                    .and_then(|text| literal_for_text(oid, text)),
                                Some(bytes) if *format == 1 => literal_for_binary(oid, bytes),
                                Some(_) => Err("unsupported parameter format code".to_string()),
                            };
                            match literal {
                                Ok(lit) => literals.push(lit),
                                Err(err) => {
                                    conv_err = Some(err);
                                    break;
                                }
                            }
                        }
                        if let Some(err) = conv_err {
                            send_error_response(&mut stream, "22P02", &err)?;
                            in_extended_error = true;
                            continue;
                        }
                        portals.insert(
                            portal_name,
                            Portal {
                                sql: stmt.sql.clone(),
                                literals,
                                result_formats,
                                result: None,
                                cursor: 0,
                                complete: false,
                            },
                        );
                        send_bind_complete(&mut stream)?;
                    }
                    Err(msg) => {
                        send_error_response(&mut stream, "08P01", &msg)?;
                        in_extended_error = true;
                    }
                }
            }
            b'D' => {
                let mut cursor = MsgCursor::new(&msg_buf);
                let parsed = (|| -> Result<(u8, String), String> {
                    let target = cursor.read_u8()?;
                    let name = cursor.read_cstring()?;
                    if !cursor.is_finished() {
                        return Err("trailing bytes in Describe message".to_string());
                    }
                    Ok((target, name))
                })();
                match parsed {
                    Ok((b'S', stmt_name)) => {
                        let Some(stmt) = prepared.get(&stmt_name) else {
                            send_error_response(
                                &mut stream,
                                "26000",
                                "prepared statement does not exist",
                            )?;
                            in_extended_error = true;
                            continue;
                        };
                        send_parameter_description(&mut stream, &stmt.param_oids)?;
                        if is_row_returning_sql(&stmt.sql) {
                            let dummy = vec!["NULL".to_string(); stmt.param_oids.len()];
                            match substitute_parameters(&stmt.sql, &dummy) {
                                Ok(sql) => {
                                    if let Err(message) =
                                        check_permission_for(config, &session, &sql)
                                    {
                                        send_error_response(&mut stream, "42501", &message)?;
                                        in_extended_error = true;
                                        continue;
                                    }
                                    let filters = match config.resolve_row_filters(&session, &sql) {
                                        Ok(filters) => filters,
                                        Err(message) => {
                                            send_error_response(&mut stream, "42501", &message)?;
                                            in_extended_error = true;
                                            continue;
                                        }
                                    };
                                    let (res, status) =
                                        execute_sql(txn_session_id, &sql, &filters, service_class);
                                    txn_status = status;
                                    match res {
                                        Ok(results) => {
                                            if let Some(QueryResult::Rows { columns, .. }) =
                                                results.first()
                                            {
                                                send_row_description(&mut stream, columns)?;
                                            } else {
                                                send_no_data(&mut stream)?;
                                            }
                                        }
                                        Err(err) => {
                                            send_error_response(
                                                &mut stream,
                                                err.sqlstate(),
                                                &err.to_string(),
                                            )?;
                                            in_extended_error = true;
                                        }
                                    }
                                }
                                Err(err) => {
                                    send_error_response(&mut stream, "08P01", &err)?;
                                    in_extended_error = true;
                                }
                            }
                        } else {
                            send_no_data(&mut stream)?;
                        }
                    }
                    Ok((b'P', portal_name)) => {
                        let Some(portal) = portals.get(&portal_name) else {
                            send_error_response(&mut stream, "34000", "portal does not exist")?;
                            in_extended_error = true;
                            continue;
                        };
                        let portal_result_formats = portal.result_formats.clone();
                        if is_row_returning_sql(&portal.sql) {
                            match substitute_parameters(&portal.sql, &portal.literals) {
                                Ok(sql) => {
                                    if let Err(message) =
                                        check_permission_for(config, &session, &sql)
                                    {
                                        send_error_response(&mut stream, "42501", &message)?;
                                        in_extended_error = true;
                                        continue;
                                    }
                                    let filters = match config.resolve_row_filters(&session, &sql) {
                                        Ok(filters) => filters,
                                        Err(message) => {
                                            send_error_response(&mut stream, "42501", &message)?;
                                            in_extended_error = true;
                                            continue;
                                        }
                                    };
                                    let (res, status) =
                                        execute_sql(txn_session_id, &sql, &filters, service_class);
                                    txn_status = status;
                                    match res {
                                        Ok(results) => {
                                            if let Some(QueryResult::Rows { columns, .. }) =
                                                results.first()
                                            {
                                                match resolve_result_formats(
                                                    &portal_result_formats,
                                                    columns.len(),
                                                ) {
                                                    Ok(formats) => {
                                                        send_row_description_with_formats(
                                                            &mut stream,
                                                            columns,
                                                            Some(&formats),
                                                        )?
                                                    }
                                                    Err(message) => {
                                                        send_error_response(
                                                            &mut stream,
                                                            "08P01",
                                                            &message,
                                                        )?;
                                                        in_extended_error = true;
                                                    }
                                                }
                                            } else {
                                                send_no_data(&mut stream)?;
                                            }
                                        }
                                        Err(err) => {
                                            send_error_response(
                                                &mut stream,
                                                err.sqlstate(),
                                                &err.to_string(),
                                            )?;
                                            in_extended_error = true;
                                        }
                                    }
                                }
                                Err(err) => {
                                    send_error_response(&mut stream, "08P01", &err)?;
                                    in_extended_error = true;
                                }
                            }
                        } else {
                            send_no_data(&mut stream)?;
                        }
                    }
                    Ok((_other, _)) => {
                        send_error_response(&mut stream, "08P01", "invalid Describe target")?;
                        in_extended_error = true;
                    }
                    Err(msg) => {
                        send_error_response(&mut stream, "08P01", &msg)?;
                        in_extended_error = true;
                    }
                }
            }
            b'E' => {
                let mut cursor = MsgCursor::new(&msg_buf);
                let parsed = (|| -> Result<(String, i32), String> {
                    let portal_name = cursor.read_cstring()?;
                    let max_rows = cursor.read_i32()?;
                    if !cursor.is_finished() {
                        return Err("trailing bytes in Execute message".to_string());
                    }
                    if max_rows < 0 {
                        return Err("negative max_rows".to_string());
                    }
                    Ok((portal_name, max_rows))
                })();
                match parsed {
                    Ok((portal_name, max_rows)) => {
                        let qos_state = match begin_qos(
                            config,
                            &session,
                            service_class,
                            &cancel_token,
                            audit,
                            metrics,
                            "<extended>",
                        ) {
                            Ok(state) => state,
                            Err((sqlstate, message)) => {
                                send_error_response(&mut stream, &sqlstate, &message)?;
                                in_extended_error = true;
                                continue;
                            }
                        };
                        let Some(portal) = portals.get_mut(&portal_name) else {
                            send_error_response(&mut stream, "34000", "portal does not exist")?;
                            in_extended_error = true;
                            continue;
                        };
                        if portal.complete {
                            send_command_complete(&mut stream, "SELECT 0")?;
                            continue;
                        }
                        if portal.result.is_none() {
                            let sql = match substitute_parameters(&portal.sql, &portal.literals) {
                                Ok(sql) => sql,
                                Err(err) => {
                                    send_error_response(&mut stream, "08P01", &err)?;
                                    in_extended_error = true;
                                    continue;
                                }
                            };
                            if let Err(message) = check_permission_for(config, &session, &sql) {
                                audit.record(
                                    &session.user,
                                    session.role,
                                    &sql,
                                    false,
                                    format!("42501: {message}"),
                                );
                                send_error_response(&mut stream, "42501", &message)?;
                                in_extended_error = true;
                                continue;
                            }
                            if let Err(ex) = charge_quota(
                                config,
                                &session,
                                QuotaUsage {
                                    queries: 1,
                                    ..Default::default()
                                },
                                audit,
                                metrics,
                                &sql,
                            ) {
                                send_error_response(
                                    &mut stream,
                                    SQLSTATE_QUOTA_EXCEEDED,
                                    &ex.to_string(),
                                )?;
                                in_extended_error = true;
                                continue;
                            }
                            let filters = match config.resolve_row_filters(&session, &sql) {
                                Ok(filters) => filters,
                                Err(message) => {
                                    audit.record(
                                        &session.user,
                                        session.role,
                                        &sql,
                                        false,
                                        format!("42501: {message}"),
                                    );
                                    send_error_response(&mut stream, "42501", &message)?;
                                    in_extended_error = true;
                                    continue;
                                }
                            };
                            let (exec_result, status) =
                                execute_sql(txn_session_id, &sql, &filters, service_class);
                            txn_status = status;
                            match exec_result {
                                Ok(results) => {
                                    let (rows, bytes) = result_row_and_byte_counts(&results);
                                    if let Err((sqlstate, message)) = finish_qos(
                                        config,
                                        &session,
                                        service_class,
                                        &cancel_token,
                                        &sql,
                                        &qos_state,
                                        rows,
                                        bytes,
                                        audit,
                                        metrics,
                                    ) {
                                        send_error_response(&mut stream, &sqlstate, &message)?;
                                        in_extended_error = true;
                                        continue;
                                    }
                                    if let Err(ex) = charge_quota(
                                        config,
                                        &session,
                                        QuotaUsage {
                                            rows,
                                            bytes,
                                            ..Default::default()
                                        },
                                        audit,
                                        metrics,
                                        &sql,
                                    ) {
                                        send_error_response(
                                            &mut stream,
                                            SQLSTATE_QUOTA_EXCEEDED,
                                            &ex.to_string(),
                                        )?;
                                        in_extended_error = true;
                                        continue;
                                    }
                                    audit.record_ok(&session.user, session.role, &sql);
                                    portal.result = Some(results);
                                }
                                Err(err) => {
                                    audit.record(
                                        &session.user,
                                        session.role,
                                        &sql,
                                        false,
                                        format!("{}: {err}", err.sqlstate()),
                                    );
                                    send_error_response(
                                        &mut stream,
                                        err.sqlstate(),
                                        &err.to_string(),
                                    )?;
                                    in_extended_error = true;
                                    continue;
                                }
                            }
                        }
                        let results = portal.result.take().unwrap_or_default();
                        let portal_result_formats = portal.result_formats.clone();
                        let mut suspended_remaining = Vec::new();
                        let mut suspended = false;
                        let mut result_error = false;
                        for res in results {
                            match res {
                                QueryResult::Rows {
                                    columns,
                                    rows,
                                    plan,
                                } => {
                                    let formats = match resolve_result_formats(
                                        &portal_result_formats,
                                        columns.len(),
                                    ) {
                                        Ok(formats) => formats,
                                        Err(message) => {
                                            send_error_response(&mut stream, "08P01", &message)?;
                                            in_extended_error = true;
                                            result_error = true;
                                            break;
                                        }
                                    };
                                    let start = portal.cursor.min(rows.len());
                                    let remaining = rows.len() - start;
                                    let take = if max_rows > 0 {
                                        (max_rows as usize).min(remaining)
                                    } else {
                                        remaining
                                    };
                                    let checkpoint = stream.buf.len();
                                    let mut encode_error = None;
                                    for row in &rows[start..start + take] {
                                        if let Err(message) =
                                            stream.write_mixed_row(row, &columns, &formats)
                                        {
                                            stream.buf.truncate(checkpoint);
                                            encode_error = Some(message);
                                            break;
                                        }
                                    }
                                    if let Some(message) = encode_error {
                                        send_error_response(
                                            &mut stream,
                                            "0A000",
                                            &format!("binary result encoding failed: {message}"),
                                        )?;
                                        in_extended_error = true;
                                        result_error = true;
                                        break;
                                    }
                                    portal.cursor = start + take;
                                    if take < remaining {
                                        suspended = true;
                                        send_portal_suspended(&mut stream)?;
                                        suspended_remaining.push(QueryResult::Rows {
                                            columns,
                                            rows,
                                            plan,
                                        });
                                        break;
                                    } else {
                                        send_command_complete(
                                            &mut stream,
                                            &format!("SELECT {}", rows.len()),
                                        )?;
                                        portal.complete = true;
                                    }
                                }
                                QueryResult::Command { tag } => {
                                    send_command_complete(&mut stream, &tag)?;
                                    portal.complete = true;
                                }
                            }
                        }
                        if result_error {
                            continue;
                        }
                        if suspended {
                            portal.result = Some(suspended_remaining);
                        } else {
                            portal.result = None;
                        }
                    }
                    Err(msg) => {
                        send_error_response(&mut stream, "08P01", &msg)?;
                        in_extended_error = true;
                    }
                }
            }
            b'C' => {
                let mut cursor = MsgCursor::new(&msg_buf);
                let parsed = (|| -> Result<(u8, String), String> {
                    let target = cursor.read_u8()?;
                    let name = cursor.read_cstring()?;
                    if !cursor.is_finished() {
                        return Err("trailing bytes in Close message".to_string());
                    }
                    Ok((target, name))
                })();
                match parsed {
                    Ok((b'S', name)) => {
                        prepared.remove(&name);
                        send_close_complete(&mut stream)?;
                    }
                    Ok((b'P', name)) => {
                        portals.remove(&name);
                        send_close_complete(&mut stream)?;
                    }
                    Ok(_) => {
                        send_error_response(&mut stream, "08P01", "invalid Close target")?;
                        in_extended_error = true;
                    }
                    Err(msg) => {
                        send_error_response(&mut stream, "08P01", &msg)?;
                        in_extended_error = true;
                    }
                }
            }
            b'H' => {
                stream.flush()?;
            }
            b'S' => {
                in_extended_error = false;
                send_ready_for_query(&mut stream, txn_status)?;
                stream.flush()?;
            }
            _ => {
                send_error_response(
                    &mut stream,
                    "0A000",
                    &format!("unsupported frontend message '{}'", tag as char),
                )?;
                send_ready_for_query(&mut stream, txn_status)?;
                stream.flush()?;
            }
        }
    }
    Ok(())
    })();
    if txn_status != b'I' {
        let _ = execute_sql(txn_session_id, "ROLLBACK", &rollback_filters, service_class);
    }

    loop_result
}

/// Decoded result of a query executed via `PgClient`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PgQueryOutput {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Option<String>>>,
    pub commands: Vec<String>,
    pub error: Option<(String, String)>, // (sqlstate, message)
    /// Format code declared for each result column (0 = text, 1 = binary).
    pub column_formats: Vec<i16>,
    /// Raw DataRow cells (text bytes for format 0, binary payload for format 1).
    pub raw_rows: Vec<Vec<Option<Vec<u8>>>>,
}

/// Result of `PgClient::copy_out`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PgCopyOut {
    pub format: u8,
    pub column_formats: Vec<i16>,
    pub data: Vec<u8>,
    pub command: Option<String>,
    pub error: Option<(String, String)>, // (sqlstate, message)
}

/// Result of `PgClient::copy_in`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PgCopyIn {
    pub rows: u64,
    pub command: Option<String>,
    pub error: Option<(String, String)>, // (sqlstate, message)
}

/// Minimal PostgreSQL Wire Protocol v3 client for integration testing.
pub struct PgClient<S: Read + Write> {
    stream: S,
}

fn start_session<S: Read + Write>(
    mut stream: S,
    user: &str,
    database: &str,
    password: Option<&str>,
    extra: &[(&str, &str)],
) -> io::Result<PgClient<S>> {
    let mut params = Vec::new();
    params.extend_from_slice(b"user\0");
    params.extend_from_slice(user.as_bytes());
    params.push(0);
    params.extend_from_slice(b"database\0");
    params.extend_from_slice(database.as_bytes());
    params.push(0);
    for (key, value) in extra {
        params.extend_from_slice(key.as_bytes());
        params.push(0);
        params.extend_from_slice(value.as_bytes());
        params.push(0);
    }
    params.push(0);

    let total_len = (8 + params.len()) as i32;
    stream.write_all(&total_len.to_be_bytes())?;
    stream.write_all(&PROTOCOL_V3_CODE.to_be_bytes())?;
    stream.write_all(&params)?;
    stream.flush()?;

    let mut client_first_bare: Option<String> = None;
    let mut expected_server_final: Option<String> = None;

    loop {
        let mut hdr = [0u8; 5];
        stream.read_exact(&mut hdr)?;
        let tag = hdr[0];
        let len = i32::from_be_bytes(hdr[1..5].try_into().unwrap());
        if len < 4 {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "invalid backend message",
            ));
        }
        let mut body = vec![0u8; (len - 4) as usize];
        if !body.is_empty() {
            stream.read_exact(&mut body)?;
        }

        match tag {
            b'R' => {
                if body.len() < 4 {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "truncated auth message",
                    ));
                }
                let auth_type = i32::from_be_bytes(body[..4].try_into().unwrap());
                match auth_type {
                    0 => {}
                    3 => {
                        let password = password.unwrap_or("");
                        let mut payload = password.as_bytes().to_vec();
                        payload.push(0);
                        write_msg(&mut stream, b'p', &payload)?;
                        stream.flush()?;
                    }
                    10 => {
                        let mut supported = false;
                        for mech in body[4..].split(|&b| b == 0) {
                            if mech == SCRAM_SHA_256.as_bytes() {
                                supported = true;
                                break;
                            }
                        }
                        if !supported {
                            return Err(io::Error::new(
                                ErrorKind::InvalidData,
                                "server requested unsupported SASL mechanism",
                            ));
                        }
                        let _ = password.ok_or_else(|| {
                            io::Error::new(
                                ErrorKind::PermissionDenied,
                                "server requires SCRAM password",
                            )
                        })?;
                        let nonce = generate_scram_nonce()
                            .map_err(|e| io::Error::new(ErrorKind::Other, e))?;
                        let (full, bare) = scram_client_first(user, &nonce)
                            .map_err(|e| io::Error::new(ErrorKind::InvalidData, e))?;
                        client_first_bare = Some(bare);
                        let mut payload = Vec::new();
                        payload.extend_from_slice(SCRAM_SHA_256.as_bytes());
                        payload.push(0);
                        payload.extend_from_slice(&(full.len() as i32).to_be_bytes());
                        payload.extend_from_slice(full.as_bytes());
                        write_msg(&mut stream, b'p', &payload)?;
                        stream.flush()?;
                    }
                    11 => {
                        let server_first = std::str::from_utf8(&body[4..]).map_err(|_| {
                            io::Error::new(ErrorKind::InvalidData, "invalid SCRAM server-first")
                        })?;
                        let password = password.ok_or_else(|| {
                            io::Error::new(
                                ErrorKind::PermissionDenied,
                                "server requires SCRAM password",
                            )
                        })?;
                        let bare = client_first_bare.as_ref().ok_or_else(|| {
                            io::Error::new(ErrorKind::InvalidData, "missing SCRAM client-first")
                        })?;
                        let finish = scram_client_final(password, bare, server_first)
                            .map_err(|e| io::Error::new(ErrorKind::PermissionDenied, e))?;
                        expected_server_final = Some(finish.expected_server_final);
                        write_msg(&mut stream, b'p', finish.client_final.as_bytes())?;
                        stream.flush()?;
                    }
                    12 => {
                        let server_final = std::str::from_utf8(&body[4..]).map_err(|_| {
                            io::Error::new(ErrorKind::InvalidData, "invalid SCRAM server-final")
                        })?;
                        let expected = expected_server_final.as_ref().ok_or_else(|| {
                            io::Error::new(ErrorKind::InvalidData, "unexpected SCRAM server-final")
                        })?;
                        scram_verify_server_final(expected, server_final)
                            .map_err(|e| io::Error::new(ErrorKind::PermissionDenied, e))?;
                    }
                    other => {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            format!("unsupported authentication type {other}"),
                        ));
                    }
                }
            }
            b'E' => {
                let (code, message) = decode_error_response(&body);
                return Err(io::Error::new(
                    ErrorKind::PermissionDenied,
                    format!("startup rejected: {code} {message}"),
                ));
            }
            b'Z' => break,
            _ => {}
        }
    }

    Ok(PgClient { stream })
}

impl<S: Read + Write> PgClient<S> {
    /// Performs optional SSL negotiation followed by the v3.0 `StartupMessage` handshake
    /// (no password; compatible with legacy unauthenticated servers).
    pub fn connect(stream: S, user: &str, database: &str, try_ssl: bool) -> io::Result<Self> {
        Self::connect_with_password(stream, user, database, None, try_ssl)
    }

    /// Connects with optional plaintext or SSL-request negotiation and SCRAM password auth.
    pub fn connect_with_password(
        mut stream: S,
        user: &str,
        database: &str,
        password: Option<&str>,
        try_ssl: bool,
    ) -> io::Result<Self> {
        if try_ssl {
            let mut ssl_pkt = Vec::with_capacity(8);
            ssl_pkt.extend_from_slice(&8i32.to_be_bytes());
            ssl_pkt.extend_from_slice(&SSL_REQUEST_CODE.to_be_bytes());
            stream.write_all(&ssl_pkt)?;
            stream.flush()?;
            let mut reply = [0u8; 1];
            stream.read_exact(&mut reply)?;
            if reply[0] != b'N' {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    if reply[0] == b'S' {
                        "server requires TLS; use PgClient::connect_tls".to_string()
                    } else {
                        format!("unexpected SSL reply: {}", reply[0])
                    },
                ));
            }
        }
        start_session(stream, user, database, password, &[])
    }

    /// Connects using a scoped API key presented as the `api_key` startup parameter.
    pub fn connect_with_api_key(
        mut stream: S,
        user: &str,
        database: &str,
        api_key: &str,
        try_ssl: bool,
    ) -> io::Result<Self> {
        if try_ssl {
            let mut ssl_pkt = Vec::with_capacity(8);
            ssl_pkt.extend_from_slice(&8i32.to_be_bytes());
            ssl_pkt.extend_from_slice(&SSL_REQUEST_CODE.to_be_bytes());
            stream.write_all(&ssl_pkt)?;
            stream.flush()?;
            let mut reply = [0u8; 1];
            stream.read_exact(&mut reply)?;
            if reply[0] != b'N' {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    if reply[0] == b'S' {
                        "server requires TLS; use connect_tls".to_string()
                    } else {
                        format!("unexpected SSL reply: {}", reply[0])
                    },
                ));
            }
        }
        start_session(stream, user, database, None, &[("api_key", api_key)])
    }

    /// Connects using a JWT presented as the `jwt` startup parameter.
    pub fn connect_with_jwt(
        mut stream: S,
        user: &str,
        database: &str,
        jwt: &str,
        try_ssl: bool,
    ) -> io::Result<Self> {
        if try_ssl {
            let mut ssl_pkt = Vec::with_capacity(8);
            ssl_pkt.extend_from_slice(&8i32.to_be_bytes());
            ssl_pkt.extend_from_slice(&SSL_REQUEST_CODE.to_be_bytes());
            stream.write_all(&ssl_pkt)?;
            stream.flush()?;
            let mut reply = [0u8; 1];
            stream.read_exact(&mut reply)?;
            if reply[0] != b'N' {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    if reply[0] == b'S' {
                        "server requires TLS; use connect_tls".to_string()
                    } else {
                        format!("unexpected SSL reply: {}", reply[0])
                    },
                ));
            }
        }
        start_session(stream, user, database, None, &[("jwt", jwt)])
    }

    /// Connects using a tenant token presented as the `tenant_token` startup parameter.
    pub fn connect_with_tenant_token(
        mut stream: S,
        database: &str,
        tenant_token: &str,
        try_ssl: bool,
    ) -> io::Result<Self> {
        if try_ssl {
            let mut ssl_pkt = Vec::with_capacity(8);
            ssl_pkt.extend_from_slice(&8i32.to_be_bytes());
            ssl_pkt.extend_from_slice(&SSL_REQUEST_CODE.to_be_bytes());
            stream.write_all(&ssl_pkt)?;
            stream.flush()?;
            let mut reply = [0u8; 1];
            stream.read_exact(&mut reply)?;
            if reply[0] != b'N' {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    if reply[0] == b'S' {
                        "server requires TLS; use connect_tls".to_string()
                    } else {
                        format!("unexpected SSL reply: {}", reply[0])
                    },
                ));
            }
        }
        start_session(
            stream,
            "tenant",
            database,
            None,
            &[("tenant_token", tenant_token)],
        )
    }

    /// Performs SSLRequest, wraps the stream in rustls TLS, then runs startup/SCRAM.
    pub fn connect_tls(
        mut stream: S,
        user: &str,
        database: &str,
        password: Option<&str>,
        tls_config: Arc<rustls::ClientConfig>,
        server_name: &str,
    ) -> io::Result<PgClient<rustls::StreamOwned<rustls::ClientConnection, S>>> {
        let mut ssl_pkt = Vec::with_capacity(8);
        ssl_pkt.extend_from_slice(&8i32.to_be_bytes());
        ssl_pkt.extend_from_slice(&SSL_REQUEST_CODE.to_be_bytes());
        stream.write_all(&ssl_pkt)?;
        stream.flush()?;
        let mut reply = [0u8; 1];
        stream.read_exact(&mut reply)?;
        if reply[0] != b'S' {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("server refused TLS: {}", reply[0]),
            ));
        }
        let server_name = rustls::pki_types::ServerName::try_from(server_name.to_string())
            .map_err(|e| io::Error::new(ErrorKind::InvalidInput, e.to_string()))?;
        let conn = rustls::ClientConnection::new(tls_config, server_name)
            .map_err(|e| io::Error::new(ErrorKind::Other, e.to_string()))?;
        let tls_stream = rustls::StreamOwned::new(conn, stream);
        start_session(tls_stream, user, database, password, &[])
    }

    pub fn query(&mut self, sql: &str) -> io::Result<PgQueryOutput> {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        write_msg(&mut self.stream, b'Q', &payload)?;
        self.stream.flush()?;
        self.read_query_output()
    }

    /// Executes a parameterized statement through the extended query protocol
    /// (Parse/Bind/Describe portal/Execute/Sync) with text-format parameters.
    pub fn query_extended(
        &mut self,
        sql: &str,
        params: &[Option<&str>],
    ) -> io::Result<PgQueryOutput> {
        self.query_extended_formats(sql, params, &[])
    }

    /// Executes a parameterized extended-protocol statement with explicit result format
    /// codes (0 = text, 1 = binary; empty = all text, one value = all columns, or one per column).
    pub fn query_extended_formats(
        &mut self,
        sql: &str,
        params: &[Option<&str>],
        result_formats: &[i16],
    ) -> io::Result<PgQueryOutput> {
        let mut parse_body = Vec::new();
        parse_body.push(0);
        parse_body.extend_from_slice(sql.as_bytes());
        parse_body.push(0);
        parse_body.extend_from_slice(&0i16.to_be_bytes());
        write_msg(&mut self.stream, b'P', &parse_body)?;

        let mut bind_body = Vec::new();
        bind_body.push(0); // portal
        bind_body.push(0); // statement
        bind_body.extend_from_slice(&0i16.to_be_bytes()); // no explicit parameter formats
        bind_body.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for param in params {
            match param {
                None => bind_body.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(text) => {
                    let bytes = text.as_bytes();
                    bind_body.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    bind_body.extend_from_slice(bytes);
                }
            }
        }
        bind_body.extend_from_slice(&(result_formats.len() as i16).to_be_bytes());
        for format in result_formats {
            bind_body.extend_from_slice(&format.to_be_bytes());
        }
        write_msg(&mut self.stream, b'B', &bind_body)?;

        write_msg(&mut self.stream, b'D', &[b'P', 0])?;
        let mut exec_body = Vec::new();
        exec_body.push(0);
        exec_body.extend_from_slice(&0i32.to_be_bytes());
        write_msg(&mut self.stream, b'E', &exec_body)?;
        write_msg(&mut self.stream, b'S', &[])?;
        self.stream.flush()?;
        self.read_query_output()
    }

    fn read_query_output(&mut self) -> io::Result<PgQueryOutput> {
        let mut out = PgQueryOutput::default();
        let mut current_oids: Vec<i32> = Vec::new();
        let mut current_formats: Vec<i16> = Vec::new();
        loop {
            let (tag, body) = read_backend_message(&mut self.stream)?;
            match tag {
                b'T' => {
                    let info = decode_row_description_info(&body)?;
                    out.columns = info.names;
                    out.column_formats = info.formats.clone();
                    current_oids = info.oids;
                    current_formats = info.formats;
                }
                b'D' => {
                    let (decoded, raw) =
                        decode_data_row_with_formats(&body, &current_formats, &current_oids)?;
                    out.rows.push(decoded);
                    out.raw_rows.push(raw);
                }
                b'C' => {
                    let text = String::from_utf8_lossy(body.strip_suffix(&[0]).unwrap_or(&body))
                        .to_string();
                    out.commands.push(text);
                }
                b'E' => out.error = Some(decode_error_response(&body)),
                b'Z' => break,
                _ => {}
            }
        }
        Ok(out)
    }

    /// Runs `COPY ... TO STDOUT` and returns the concatenated CopyData payload plus framing info.
    pub fn copy_out(&mut self, sql: &str) -> io::Result<PgCopyOut> {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        write_msg(&mut self.stream, b'Q', &payload)?;
        self.stream.flush()?;
        let mut out = PgCopyOut::default();
        loop {
            let (tag, body) = read_backend_message(&mut self.stream)?;
            match tag {
                b'H' => {
                    if body.len() < 3 {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            "truncated CopyOutResponse",
                        ));
                    }
                    out.format = body[0];
                    let count = i16::from_be_bytes(body[1..3].try_into().unwrap());
                    if count < 0 || body.len() != 3 + count as usize * 2 {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            "invalid CopyOutResponse column formats",
                        ));
                    }
                    out.column_formats = (0..count as usize)
                        .map(|idx| {
                            i16::from_be_bytes(
                                body[3 + idx * 2..5 + idx * 2].try_into().unwrap(),
                            )
                        })
                        .collect();
                }
                b'd' => out.data.extend_from_slice(&body),
                b'c' => {}
                b'C' => {
                    out.command = Some(
                        String::from_utf8_lossy(body.strip_suffix(&[0]).unwrap_or(&body))
                            .to_string(),
                    );
                }
                b'E' => out.error = Some(decode_error_response(&body)),
                b'Z' => break,
                _ => {}
            }
        }
        Ok(out)
    }

    /// Runs `COPY ... FROM STDIN`, streaming `data` as CopyData and finishing with CopyDone.
    pub fn copy_in(&mut self, sql: &str, data: &[u8]) -> io::Result<PgCopyIn> {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        write_msg(&mut self.stream, b'Q', &payload)?;
        self.stream.flush()?;
        let mut out = PgCopyIn::default();
        loop {
            let (tag, body) = read_backend_message(&mut self.stream)?;
            match tag {
                b'G' => break,
                b'C' => {
                    let text = String::from_utf8_lossy(body.strip_suffix(&[0]).unwrap_or(&body))
                        .to_string();
                    out.command = Some(text);
                }
                b'E' => out.error = Some(decode_error_response(&body)),
                b'Z' => return Ok(out),
                _ => {}
            }
        }
        for chunk in data.chunks(64 * 1024) {
            write_msg(&mut self.stream, b'd', chunk)?;
        }
        write_msg(&mut self.stream, b'c', &[])?;
        self.stream.flush()?;
        loop {
            let (tag, body) = read_backend_message(&mut self.stream)?;
            match tag {
                b'C' => {
                    let text = String::from_utf8_lossy(body.strip_suffix(&[0]).unwrap_or(&body))
                        .to_string();
                    if let Some(count) = text.strip_prefix("COPY ") {
                        out.rows = count.trim().parse().unwrap_or(0);
                    }
                    out.command = Some(text);
                }
                b'E' => out.error = Some(decode_error_response(&body)),
                b'Z' => break,
                _ => {}
            }
        }
        Ok(out)
    }

    pub fn close(mut self) -> io::Result<()> {
        write_msg(&mut self.stream, b'X', &[])?;
        self.stream.flush()
    }
}

fn read_backend_message<R: Read>(stream: &mut R) -> io::Result<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 5];
    stream.read_exact(&mut hdr)?;
    let tag = hdr[0];
    let len = i32::from_be_bytes(hdr[1..5].try_into().unwrap());
    if len < 4 {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "invalid backend message",
        ));
    }
    let mut body = vec![0u8; (len - 4) as usize];
    if !body.is_empty() {
        stream.read_exact(&mut body)?;
    }
    Ok((tag, body))
}

struct RowDescriptionInfo {
    names: Vec<String>,
    oids: Vec<i32>,
    formats: Vec<i16>,
}

fn decode_row_description_info(body: &[u8]) -> io::Result<RowDescriptionInfo> {
    if body.len() < 2 {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "bad RowDescription",
        ));
    }
    let count = i16::from_be_bytes(body[0..2].try_into().unwrap());
    if count < 0 {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "negative RowDescription column count",
        ));
    }
    let count = count as usize;
    let mut pos = 2usize;
    let mut names = Vec::with_capacity(count);
    let mut oids = Vec::with_capacity(count);
    let mut formats = Vec::with_capacity(count);
    for _ in 0..count {
        let nul = body[pos..]
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "bad RowDescription"))?;
        let name = String::from_utf8_lossy(&body[pos..pos + nul]).to_string();
        pos += nul + 1;
        if pos + 18 > body.len() {
            return Err(io::Error::new(ErrorKind::InvalidData, "bad RowDescription"));
        }
        let oid = i32::from_be_bytes(body[pos + 6..pos + 10].try_into().unwrap());
        let format = i16::from_be_bytes(body[pos + 16..pos + 18].try_into().unwrap());
        pos += 18;
        names.push(name);
        oids.push(oid);
        formats.push(format);
    }
    Ok(RowDescriptionInfo {
        names,
        oids,
        formats,
    })
}

fn decode_data_row_raw(body: &[u8]) -> io::Result<Vec<Option<Vec<u8>>>> {
    if body.len() < 2 {
        return Err(io::Error::new(ErrorKind::InvalidData, "bad DataRow"));
    }
    let count = i16::from_be_bytes(body[0..2].try_into().unwrap());
    if count < 0 {
        return Err(io::Error::new(ErrorKind::InvalidData, "bad DataRow"));
    }
    let mut pos = 2usize;
    let mut row = Vec::with_capacity(count as usize);
    for _ in 0..count {
        if pos + 4 > body.len() {
            return Err(io::Error::new(ErrorKind::InvalidData, "bad DataRow"));
        }
        let len = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
        pos += 4;
        if len < 0 {
            row.push(None);
        } else {
            let len = len as usize;
            if pos + len > body.len() {
                return Err(io::Error::new(ErrorKind::InvalidData, "bad DataRow"));
            }
            row.push(Some(body[pos..pos + len].to_vec()));
            pos += len;
        }
    }
    Ok(row)
}

fn binary_cell_to_text(oid: i32, bytes: &[u8]) -> io::Result<String> {
    const PG_EPOCH_DAYS: i32 = 10_957;
    const PG_EPOCH_MICROS: i64 = 10_957 * 86_400_000_000;
    let bad = |what: &str| {
        io::Error::new(
            ErrorKind::InvalidData,
            format!("invalid binary {what} value for OID {oid}"),
        )
    };
    match oid {
        16 => {
            if bytes.len() != 1 {
                return Err(bad("bool"));
            }
            Ok(if bytes[0] != 0 { "t" } else { "f" }.to_string())
        }
        20 => {
            if bytes.len() != 8 {
                return Err(bad("int8"));
            }
            Ok(i64::from_be_bytes(bytes.try_into().unwrap()).to_string())
        }
        21 => {
            if bytes.len() != 2 {
                return Err(bad("int2"));
            }
            Ok(i16::from_be_bytes(bytes.try_into().unwrap()).to_string())
        }
        23 => {
            if bytes.len() != 4 {
                return Err(bad("int4"));
            }
            Ok(i32::from_be_bytes(bytes.try_into().unwrap()).to_string())
        }
        26 => {
            if bytes.len() != 4 {
                return Err(bad("oid"));
            }
            Ok(u32::from_be_bytes(bytes.try_into().unwrap()).to_string())
        }
        700 => {
            if bytes.len() != 4 {
                return Err(bad("float4"));
            }
            let value = f32::from_be_bytes(bytes.try_into().unwrap());
            Ok(if value == 0.0 { 0.0 } else { value }.to_string())
        }
        701 => {
            if bytes.len() != 8 {
                return Err(bad("float8"));
            }
            let value = f64::from_be_bytes(bytes.try_into().unwrap());
            Ok(if value == 0.0 { 0.0 } else { value }.to_string())
        }
        17 => {
            let mut text = String::with_capacity(2 + bytes.len() * 2);
            text.push_str("\\x");
            for byte in bytes {
                text.push_str(&format!("{byte:02x}"));
            }
            Ok(text)
        }
        19 | 25 | 1043 => Ok(String::from_utf8_lossy(bytes).to_string()),
        1082 => {
            if bytes.len() != 4 {
                return Err(bad("date"));
            }
            let days = i32::from_be_bytes(bytes.try_into().unwrap())
                .checked_add(PG_EPOCH_DAYS)
                .ok_or_else(|| bad("date"))?;
            Ok(format_date(days))
        }
        1114 => {
            if bytes.len() != 8 {
                return Err(bad("timestamp"));
            }
            let micros = i64::from_be_bytes(bytes.try_into().unwrap())
                .checked_add(PG_EPOCH_MICROS)
                .ok_or_else(|| bad("timestamp"))?;
            Ok(format_timestamp(micros))
        }
        other => Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("unsupported binary result OID {other}"),
        )),
    }
}

fn decode_data_row_with_formats(
    body: &[u8],
    formats: &[i16],
    oids: &[i32],
) -> io::Result<(Vec<Option<String>>, Vec<Option<Vec<u8>>>)> {
    let raw = decode_data_row_raw(body)?;
    let mut decoded = Vec::with_capacity(raw.len());
    for (idx, cell) in raw.iter().enumerate() {
        match cell {
            None => decoded.push(None),
            Some(bytes) => {
                let format = formats.get(idx).copied().unwrap_or(0);
                match format {
                    0 => decoded.push(Some(String::from_utf8_lossy(bytes).to_string())),
                    1 => {
                        let oid = oids.get(idx).copied().unwrap_or(0);
                        decoded.push(Some(binary_cell_to_text(oid, bytes)?));
                    }
                    other => {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            format!("unsupported result format code {other}"),
                        ))
                    }
                }
            }
        }
    }
    Ok((decoded, raw))
}

fn decode_error_response(body: &[u8]) -> (String, String) {
    let mut pos = 0usize;
    let mut code = String::new();
    let mut msg = String::new();
    while pos < body.len() {
        let field = body[pos];
        pos += 1;
        if field == 0 {
            break;
        }
        let nul = body[pos..]
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(body.len() - pos);
        let val = String::from_utf8_lossy(&body[pos..pos + nul]).to_string();
        pos += nul + 1;
        match field {
            b'C' => code = val,
            b'M' => msg = val,
            _ => {}
        }
    }
    (code, msg)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn temporal_parameter_literals_and_oids() {
        assert_eq!(ColumnType::Date.pg_oid(), 1082);
        assert_eq!(ColumnType::Date.type_size(), 4);
        assert_eq!(ColumnType::Timestamp.pg_oid(), 1114);
        assert_eq!(ColumnType::Timestamp.type_size(), 8);

        assert_eq!(
            literal_for_text(1082, " 2024-02-29 ").unwrap(),
            "DATE '2024-02-29'"
        );
        assert!(literal_for_text(1082, "2023-02-29").is_err());
        assert_eq!(
            literal_for_text(1114, "2024-01-02 03:04:05.500000").unwrap(),
            "TIMESTAMP '2024-01-02 03:04:05.5'"
        );
        assert!(literal_for_text(1114, "2024-01-02 24:00:00").is_err());

        // PostgreSQL binary epochs start at 2000-01-01 (10957 days after Unix epoch).
        assert_eq!(
            literal_for_binary(1082, &0i32.to_be_bytes()).unwrap(),
            "DATE '2000-01-01'"
        );
        assert_eq!(
            literal_for_binary(1114, &0i64.to_be_bytes()).unwrap(),
            "TIMESTAMP '2000-01-01 00:00:00'"
        );
    }

    #[test]
    fn row_description_writes_temporal_oids_and_sizes() {
        let columns = vec![
            ("d".to_string(), ColumnType::Date),
            ("ts".to_string(), ColumnType::Timestamp),
        ];
        let mut out = Vec::new();
        send_row_description(&mut out, &columns).unwrap();
        assert_eq!(out[0], b'T');
        let body = &out[5..];
        assert_eq!(i16::from_be_bytes(body[0..2].try_into().unwrap()), 2);
        let mut pos = 2usize;
        for expected in [(1082i32, 4i16), (1114, 8)] {
            let nul = body[pos..].iter().position(|&b| b == 0).unwrap();
            pos += nul + 1 + 4 + 2;
            let oid = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
            let size = i16::from_be_bytes(body[pos + 4..pos + 6].try_into().unwrap());
            assert_eq!((oid, size), expected);
            pos += 4 + 2 + 4 + 2;
        }
        assert_eq!(pos, body.len());
    }

    #[derive(Default)]
    struct RecordingWriter {
        writes: Vec<Vec<u8>>,
        data: Vec<u8>,
    }

    impl Write for RecordingWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.writes.push(buf.to_vec());
            self.data.extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    struct CountingReader {
        data: Vec<u8>,
        pos: usize,
        reads: usize,
    }

    impl Read for CountingReader {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.reads += 1;
            let n = (self.data.len() - self.pos).min(buf.len());
            buf[..n].copy_from_slice(&self.data[self.pos..self.pos + n]);
            self.pos += n;
            Ok(n)
        }
    }

    impl Write for CountingReader {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn buffered_input_coalesces_small_messages_into_one_read() {
        let mut raw = Vec::new();
        write_msg(&mut raw, b'Q', b"SELECT 1\0").unwrap();
        write_msg(&mut raw, b'Q', b"SELECT 2\0").unwrap();
        let reader = CountingReader {
            data: raw,
            pos: 0,
            reads: 0,
        };
        let mut stream = OutBuf::new(reader);
        let mut payload = Vec::new();
        let tag = read_frontend_message_into(&mut stream, &mut payload)
            .unwrap()
            .unwrap();
        assert_eq!(tag, b'Q');
        assert_eq!(payload, b"SELECT 1\0");
        assert_eq!(stream.inner.reads, 1);
        let tag = read_frontend_message_into(&mut stream, &mut payload)
            .unwrap()
            .unwrap();
        assert_eq!(tag, b'Q');
        assert_eq!(payload, b"SELECT 2\0");
        assert_eq!(stream.inner.reads, 1);
    }

    #[test]
    fn buffered_output_flushes_one_response_in_one_write() {
        let mut out = OutBuf::new(RecordingWriter::default());
        write_msg(&mut out, b'T', b"abc").unwrap();
        send_ready_for_query(&mut out, b'I').unwrap();
        send_command_complete(&mut out, "SELECT 1").unwrap();
        assert!(out.inner.writes.is_empty());
        out.flush().unwrap();
        assert_eq!(out.inner.writes.len(), 1);

        let mut expected = Vec::new();
        write_msg(&mut expected, b'T', b"abc").unwrap();
        send_ready_for_query(&mut expected, b'I').unwrap();
        send_command_complete(&mut expected, "SELECT 1").unwrap();
        assert_eq!(out.inner.data, expected);

        // Buffer is reusable across responses without extra writes for small batches.
        out.write_text_row(&[Value::Int(7)]).unwrap();
        out.flush().unwrap();
        assert_eq!(out.inner.writes.len(), 2);
        assert_eq!(
            out.inner.data[expected.len()..],
            {
                let mut row = Vec::new();
                row.push(b'D');
                row.extend_from_slice(&11i32.to_be_bytes());
                row.extend_from_slice(&1i16.to_be_bytes());
                row.extend_from_slice(&1i32.to_be_bytes());
                row.push(b'7');
                row
            }
        );
    }

    fn expected_data_row(cells: &[Option<&[u8]>]) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&(cells.len() as i16).to_be_bytes());
        for cell in cells {
            match cell {
                None => body.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(bytes) => {
                    body.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    body.extend_from_slice(bytes);
                }
            }
        }
        let mut msg = Vec::new();
        msg.push(b'D');
        msg.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
        msg.extend_from_slice(&body);
        msg
    }

    #[test]
    fn text_rows_encode_directly_without_intermediate_cells() {
        let rows = vec![
            vec![Value::Null],
            vec![Value::Int(-42)],
            vec![Value::Bool(true)],
            vec![Value::Text("a\\b".to_string())],
            vec![Value::Blob(vec![0, 0xab])],
        ];
        let expected = [
            expected_data_row(&[None]),
            expected_data_row(&[Some(b"-42")]),
            expected_data_row(&[Some(b"t")]),
            expected_data_row(&[Some(b"a\\b")]),
            expected_data_row(&[Some(b"\\x00ab")]),
        ];
        let mut out = OutBuf::new(RecordingWriter::default());
        for row in &rows {
            out.write_text_row(row).unwrap();
        }
        out.flush().unwrap();
        let actual = out.inner.data;
        let mut offset = 0;
        for expected_msg in expected {
            assert_eq!(&actual[offset..offset + expected_msg.len()], &expected_msg[..]);
            offset += expected_msg.len();
        }
        assert_eq!(offset, actual.len());
    }

    #[test]
    fn mixed_rows_match_protocol_bytes() {
        let columns = vec![
            ("i".to_string(), ColumnType::Int),
            ("t".to_string(), ColumnType::Text),
            ("n".to_string(), ColumnType::Text),
            ("b".to_string(), ColumnType::Bool),
        ];
        let formats = [1i16, 0, 0, 1];
        let row = vec![
            Value::Int(7),
            Value::Text("hi".to_string()),
            Value::Null,
            Value::Bool(true),
        ];
        let mut out = OutBuf::new(RecordingWriter::default());
        out.write_mixed_row(&row, &columns, &formats).unwrap();
        out.flush().unwrap();
        assert_eq!(
            out.inner.data,
            expected_data_row(&[
                Some(&7i64.to_be_bytes()),
                Some(b"hi"),
                None,
                Some(&[1u8]),
            ])
        );

        // An unsupported format returns an error; the caller truncates the buffer.
        let mut out = OutBuf::new(RecordingWriter::default());
        let checkpoint = out.buf.len();
        assert!(out
            .write_mixed_row(&row, &columns, &[0, 0, 0, 2])
            .is_err());
        out.buf.truncate(checkpoint);
        assert!(out.buf.is_empty());
    }
}
