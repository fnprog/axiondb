//! PostgreSQL logical replication (`pgoutput`) source subset over blocking `std::net`.
//!
//! Supported protocol subset:
//! - TCP startup with optional `SSLRequest` and rustls TLS (`TlsClientConfig`: CA, SNI/server
//!   name, optional mTLS client cert, explicit insecure test hook), plus `StartupMessage`
//!   carrying `user`, `database`, and `replication=database`.
//! - `AuthenticationOk`, cleartext password, MD5 password, and SCRAM-SHA-256 SASL auth.
//! - Simple query messages for `CREATE_REPLICATION_SLOT <slot> LOGICAL pgoutput` and
//!   `START_REPLICATION SLOT <slot> LOGICAL <lsn> (proto_version '1', publication '<pub>')`.
//! - `CopyBothResponse` (`W`), client StandbyStatusUpdate replies, and `CopyData` frames
//!   carrying `XLogData` (`w`) and primary `Keepalive` (`k`).
//! - `pgoutput` text protocol messages: `Relation`, `Begin`, `Commit`, `Insert`, `Update`,
//!   `Delete`, and `Truncate`. Transactions are buffered (bounded) and applied atomically at
//!   `Commit`; `Truncate` clears mapped tables through schema-aware row deletes.
//!
//! Limitations: no binary `pgoutput`, one `pgoutput` message per `XLogData` payload, no
//! two-phase transactions, no protocol-level rollback message (pgoutput only streams commits;
//! incomplete buffers are discarded on stream error/reconnect).

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::time::Duration;

use axion_hal::Environment;
use axion_schema::TableEngine;

use crate::auth::{
    generate_nonce, postgres_md5_password, scram_client_final, scram_client_first,
    scram_verify_server_final,
};
use crate::error::ConnectorError;
use crate::http::{RetryPolicy, RetryTrace};
use crate::json::JsonValue;
use crate::mapping::{SourceMapping, SourceOp, SourceRecord};
use crate::source::{process_source_record, ChangeSource, IngestOptions, IngestReport};
use crate::state::SourceCheckpoint;
use crate::tls::{connect_tls, host_from_addr, ReadWrite, TlsClientConfig};

pub const MAX_PG_FRAME_BYTES: usize = 64 * 1024 * 1024;

/// PostgreSQL log sequence number (64-bit WAL position), formatted as `X/Y` hex.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Lsn(pub u64);

impl Lsn {
    pub fn parse(text: &str) -> Result<Self, ConnectorError> {
        let text = text.trim();
        let (hi, lo) = text.split_once('/').ok_or_else(|| {
            ConnectorError::Protocol(format!("invalid PostgreSQL LSN \"{text}\""))
        })?;
        let hi = u64::from_str_radix(hi, 16)
            .map_err(|_| ConnectorError::Protocol(format!("invalid PostgreSQL LSN \"{text}\"")))?;
        let lo = u64::from_str_radix(lo, 16)
            .map_err(|_| ConnectorError::Protocol(format!("invalid PostgreSQL LSN \"{text}\"")))?;
        if hi > u32::MAX as u64 || lo > u32::MAX as u64 {
            return Err(ConnectorError::Protocol(format!(
                "invalid PostgreSQL LSN \"{text}\""
            )));
        }
        Ok(Lsn((hi << 32) | lo))
    }
}

impl std::fmt::Display for Lsn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:X}/{:X}", self.0 >> 32, self.0 & 0xFFFF_FFFF)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgColumn {
    pub flags: u8,
    pub name: String,
    pub type_oid: u32,
    pub type_modifier: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgRelation {
    pub id: u32,
    pub namespace: String,
    pub name: String,
    pub replica_identity: u8,
    pub columns: Vec<PgColumn>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgField {
    Null,
    Text(String),
    /// Unchanged TOAST value in an `UPDATE` new tuple; omitted from mapped fields.
    UnchangedToast,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgTuple {
    pub fields: Vec<PgField>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgTupleKind {
    Old,
    Key,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgOutputMessage {
    Relation(PgRelation),
    Begin {
        final_lsn: Lsn,
        commit_time: i64,
        xid: u32,
    },
    Commit {
        flags: u8,
        commit_lsn: Lsn,
        end_lsn: Lsn,
        commit_time: i64,
    },
    Insert {
        relation_id: u32,
        tuple: PgTuple,
    },
    Update {
        relation_id: u32,
        old_tuple: Option<(PgTupleKind, PgTuple)>,
        new_tuple: PgTuple,
    },
    Delete {
        relation_id: u32,
        old_tuple: (PgTupleKind, PgTuple),
    },
    Truncate {
        options: u8,
        relation_ids: Vec<u32>,
    },
}

/// Decoded payload of a PostgreSQL streaming replication `CopyData` message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgCopyData {
    XLogData {
        wal_start: Lsn,
        wal_end: Lsn,
        server_time: i64,
        data: Vec<u8>,
    },
    Keepalive {
        wal_end: Lsn,
        server_time: i64,
        reply_requested: bool,
    },
}

struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.data.len().saturating_sub(self.pos)
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], ConnectorError> {
        if self.remaining() < n {
            return Err(ConnectorError::Protocol(
                "truncated PostgreSQL protocol message".to_string(),
            ));
        }
        let out = &self.data[self.pos..self.pos + n];
        self.pos += n;
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8, ConnectorError> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, ConnectorError> {
        let b = self.take(2)?;
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }

    fn u32(&mut self) -> Result<u32, ConnectorError> {
        let b = self.take(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn i32(&mut self) -> Result<i32, ConnectorError> {
        Ok(self.u32()? as i32)
    }

    fn u64(&mut self) -> Result<u64, ConnectorError> {
        let b = self.take(8)?;
        Ok(u64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn i64(&mut self) -> Result<i64, ConnectorError> {
        Ok(self.u64()? as i64)
    }

    fn cstr(&mut self) -> Result<String, ConnectorError> {
        let rest = &self.data[self.pos..];
        let nul = rest.iter().position(|&b| b == 0).ok_or_else(|| {
            ConnectorError::Protocol("unterminated PostgreSQL string".to_string())
        })?;
        let bytes = &rest[..nul];
        self.pos += nul + 1;
        String::from_utf8(bytes.to_vec())
            .map_err(|_| ConnectorError::Protocol("PostgreSQL string is not UTF-8".to_string()))
    }

    fn finish(&self) -> Result<(), ConnectorError> {
        if self.remaining() == 0 {
            Ok(())
        } else {
            Err(ConnectorError::Protocol(format!(
                "trailing {} bytes in PostgreSQL protocol message",
                self.remaining()
            )))
        }
    }
}

fn parse_tuple(r: &mut Reader<'_>) -> Result<PgTuple, ConnectorError> {
    let ncols = r.u16()? as usize;
    if ncols > 65_535 {
        return Err(ConnectorError::Protocol(
            "invalid pgoutput tuple width".into(),
        ));
    }
    let mut fields = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        match r.u8()? {
            b'n' => fields.push(PgField::Null),
            b't' => {
                let len = r.i32()?;
                if len < 0 {
                    return Err(ConnectorError::Protocol(
                        "negative pgoutput tuple field length".to_string(),
                    ));
                }
                let bytes = r.take(len as usize)?;
                let text = String::from_utf8(bytes.to_vec()).map_err(|_| {
                    ConnectorError::Protocol("pgoutput text field is not UTF-8".to_string())
                })?;
                fields.push(PgField::Text(text));
            }
            b'u' => fields.push(PgField::UnchangedToast),
            other => {
                return Err(ConnectorError::Protocol(format!(
                    "unknown pgoutput tuple column kind {}",
                    other as char
                )))
            }
        }
    }
    Ok(PgTuple { fields })
}

/// Decodes one `pgoutput` text-protocol logical replication message.
pub fn decode_pgoutput_message(payload: &[u8]) -> Result<PgOutputMessage, ConnectorError> {
    if payload.is_empty() {
        return Err(ConnectorError::Protocol(
            "empty pgoutput message".to_string(),
        ));
    }
    let tag = payload[0];
    let mut r = Reader::new(&payload[1..]);
    let msg = match tag {
        b'R' => {
            let id = r.u32()?;
            let namespace = r.cstr()?;
            let name = r.cstr()?;
            let replica_identity = r.u8()?;
            let ncols = r.u16()?;
            let mut columns = Vec::with_capacity(ncols as usize);
            for _ in 0..ncols {
                columns.push(PgColumn {
                    flags: r.u8()?,
                    name: r.cstr()?,
                    type_oid: r.u32()?,
                    type_modifier: r.i32()?,
                });
            }
            PgOutputMessage::Relation(PgRelation {
                id,
                namespace,
                name,
                replica_identity,
                columns,
            })
        }
        b'B' => PgOutputMessage::Begin {
            final_lsn: Lsn(r.u64()?),
            commit_time: r.i64()?,
            xid: r.u32()?,
        },
        b'C' => PgOutputMessage::Commit {
            flags: r.u8()?,
            commit_lsn: Lsn(r.u64()?),
            end_lsn: Lsn(r.u64()?),
            commit_time: r.i64()?,
        },
        b'I' => {
            let relation_id = r.u32()?;
            match r.u8()? {
                b'N' => {}
                other => {
                    return Err(ConnectorError::Protocol(format!(
                        "expected pgoutput new tuple marker 'N', got {}",
                        other as char
                    )))
                }
            }
            PgOutputMessage::Insert {
                relation_id,
                tuple: parse_tuple(&mut r)?,
            }
        }
        b'U' => {
            let relation_id = r.u32()?;
            if r.remaining() == 0 {
                return Err(ConnectorError::Protocol(
                    "truncated pgoutput Update message".to_string(),
                ));
            }
            let mut old_tuple = None;
            match r.data[r.pos] {
                b'O' | b'K' => {
                    let kind = if r.u8()? == b'O' {
                        PgTupleKind::Old
                    } else {
                        PgTupleKind::Key
                    };
                    old_tuple = Some((kind, parse_tuple(&mut r)?));
                }
                _ => {}
            }
            match r.u8()? {
                b'N' => {}
                other => {
                    return Err(ConnectorError::Protocol(format!(
                        "expected pgoutput new tuple marker 'N', got {}",
                        other as char
                    )))
                }
            }
            PgOutputMessage::Update {
                relation_id,
                old_tuple,
                new_tuple: parse_tuple(&mut r)?,
            }
        }
        b'D' => {
            let relation_id = r.u32()?;
            let kind = match r.u8()? {
                b'O' => PgTupleKind::Old,
                b'K' => PgTupleKind::Key,
                other => {
                    return Err(ConnectorError::Protocol(format!(
                        "expected pgoutput old tuple marker 'O'/'K', got {}",
                        other as char
                    )))
                }
            };
            PgOutputMessage::Delete {
                relation_id,
                old_tuple: (kind, parse_tuple(&mut r)?),
            }
        }
        b'T' => {
            let nrels = r.u32()?;
            let options = r.u8()?;
            if nrels > 100_000 {
                return Err(ConnectorError::Protocol(
                    "pgoutput Truncate relation count too large".to_string(),
                ));
            }
            let mut relation_ids = Vec::with_capacity(nrels as usize);
            for _ in 0..nrels {
                relation_ids.push(r.u32()?);
            }
            PgOutputMessage::Truncate {
                options,
                relation_ids,
            }
        }
        other => {
            return Err(ConnectorError::Protocol(format!(
                "unsupported pgoutput message tag {} (0x{other:02x})",
                other as char
            )))
        }
    };
    r.finish()?;
    Ok(msg)
}

/// Decodes the payload of a PostgreSQL `CopyData` message from the walsender.
pub fn decode_copy_data(payload: &[u8]) -> Result<PgCopyData, ConnectorError> {
    if payload.is_empty() {
        return Err(ConnectorError::Protocol("empty CopyData payload".into()));
    }
    let mut r = Reader::new(&payload[1..]);
    match payload[0] {
        b'w' => {
            let wal_start = Lsn(r.u64()?);
            let wal_end = Lsn(r.u64()?);
            let server_time = r.i64()?;
            let data = r.data[r.pos..].to_vec();
            Ok(PgCopyData::XLogData {
                wal_start,
                wal_end,
                server_time,
                data,
            })
        }
        b'k' => {
            let wal_end = Lsn(r.u64()?);
            let server_time = r.i64()?;
            let flags = r.u8()?;
            r.finish()?;
            Ok(PgCopyData::Keepalive {
                wal_end,
                server_time,
                reply_requested: flags & 1 != 0,
            })
        }
        other => Err(ConnectorError::Protocol(format!(
            "unknown replication CopyData tag {} (0x{other:02x})",
            other as char
        ))),
    }
}

/// Configures a PostgreSQL logical replication source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgReplicationConfig {
    /// `host:port` of the PostgreSQL server.
    pub addr: String,
    pub user: String,
    pub database: String,
    pub password: Option<String>,
    pub slot: String,
    pub publication: String,
    pub create_slot: bool,
    pub send_ssl_request: bool,
    pub tls: Option<TlsClientConfig>,
    /// Maximum buffered bytes in one `Begin`..`Commit` transaction before it is rejected.
    pub max_transaction_bytes: usize,
    pub timeout: Duration,
    pub retry: RetryPolicy,
    pub sleep_enabled: bool,
}

impl PgReplicationConfig {
    pub fn new(
        addr: impl Into<String>,
        user: impl Into<String>,
        database: impl Into<String>,
        slot: impl Into<String>,
        publication: impl Into<String>,
    ) -> Self {
        Self {
            addr: addr.into(),
            user: user.into(),
            database: database.into(),
            password: None,
            slot: slot.into(),
            publication: publication.into(),
            create_slot: true,
            send_ssl_request: true,
            tls: None,
            max_transaction_bytes: MAX_PG_FRAME_BYTES,
            timeout: Duration::from_millis(500),
            retry: RetryPolicy::default(),
            sleep_enabled: false,
        }
    }

    pub fn with_password(mut self, password: impl Into<String>) -> Self {
        self.password = Some(password.into());
        self
    }

    pub fn with_retry(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn with_sleep(mut self, sleep_enabled: bool) -> Self {
        self.sleep_enabled = sleep_enabled;
        self
    }

    pub fn with_create_slot(mut self, create_slot: bool) -> Self {
        self.create_slot = create_slot;
        self
    }

    pub fn with_ssl_request(mut self, send_ssl_request: bool) -> Self {
        self.send_ssl_request = send_ssl_request;
        self
    }

    pub fn with_tls(mut self, tls: TlsClientConfig) -> Self {
        self.tls = Some(tls);
        self
    }

    pub fn with_tls_ca_pem(mut self, ca_pem: impl Into<Vec<u8>>) -> Self {
        let mut tls = self.tls.take().unwrap_or_default();
        tls.ca_pem = Some(ca_pem.into());
        self.tls = Some(tls);
        self
    }

    pub fn with_tls_server_name(mut self, server_name: impl Into<String>) -> Self {
        let mut tls = self.tls.take().unwrap_or_default();
        tls.server_name = Some(server_name.into());
        self.tls = Some(tls);
        self
    }

    pub fn with_tls_insecure_skip_verify(mut self, insecure: bool) -> Self {
        let mut tls = self.tls.take().unwrap_or_default();
        tls.insecure_skip_verify = insecure;
        self.tls = Some(tls);
        self
    }

    pub fn with_max_transaction_bytes(mut self, bytes: usize) -> Self {
        self.max_transaction_bytes = bytes.max(1);
        self
    }
}

fn validate_identifier(kind: &str, value: &str) -> Result<(), ConnectorError> {
    if value.is_empty()
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(ConnectorError::Config(format!(
            "invalid PostgreSQL {kind} identifier \"{value}\""
        )));
    }
    Ok(())
}

fn parse_error_response(body: &[u8]) -> (Option<String>, String) {
    let mut sqlstate = None;
    let mut message = String::new();
    let mut pos = 0;
    while pos < body.len() {
        let field = body[pos];
        pos += 1;
        if field == 0 {
            break;
        }
        let rest = &body[pos..];
        let nul = match rest.iter().position(|&b| b == 0) {
            Some(nul) => nul,
            None => break,
        };
        let value = String::from_utf8_lossy(&rest[..nul]).into_owned();
        pos += nul + 1;
        match field {
            b'C' => sqlstate = Some(value),
            b'M' => message = value,
            _ => {}
        }
    }
    (sqlstate, message)
}

enum FrameRead {
    Frame(u8, Vec<u8>),
    Idle,
    Eof,
}

struct PgConnection {
    stream: Box<dyn ReadWrite>,
}

impl PgConnection {
    fn write_frame(&mut self, tag: u8, payload: &[u8]) -> Result<(), ConnectorError> {
        let len = (payload.len() + 4) as i32;
        self.stream.write_all(&[tag])?;
        self.stream.write_all(&len.to_be_bytes())?;
        self.stream.write_all(payload)?;
        self.stream.flush()?;
        Ok(())
    }

    fn write_query(&mut self, sql: &str) -> Result<(), ConnectorError> {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        self.write_frame(b'Q', &payload)
    }

    fn read_frame(&mut self) -> Result<FrameRead, ConnectorError> {
        let mut tag = [0u8; 1];
        match self.stream.read(&mut tag) {
            Ok(0) => return Ok(FrameRead::Eof),
            Ok(_) => {}
            Err(err)
                if err.kind() == std::io::ErrorKind::WouldBlock
                    || err.kind() == std::io::ErrorKind::TimedOut =>
            {
                return Ok(FrameRead::Idle)
            }
            Err(err) => return Err(err.into()),
        }
        let mut len_buf = [0u8; 4];
        self.stream.read_exact(&mut len_buf)?;
        let len = i32::from_be_bytes(len_buf);
        if len < 4 || len as usize - 4 > MAX_PG_FRAME_BYTES {
            return Err(ConnectorError::Protocol(format!(
                "invalid PostgreSQL message length {len}"
            )));
        }
        let mut body = vec![0u8; len as usize - 4];
        self.stream.read_exact(&mut body)?;
        Ok(FrameRead::Frame(tag[0], body))
    }

    fn send_standby_status(
        &mut self,
        write_lsn: Lsn,
        flush_lsn: Lsn,
        apply_lsn: Lsn,
        reply_requested: bool,
    ) -> Result<(), ConnectorError> {
        let mut payload = Vec::with_capacity(34);
        payload.push(b'r');
        payload.extend_from_slice(&write_lsn.0.to_be_bytes());
        payload.extend_from_slice(&flush_lsn.0.to_be_bytes());
        payload.extend_from_slice(&apply_lsn.0.to_be_bytes());
        payload.extend_from_slice(&0i64.to_be_bytes());
        payload.push(u8::from(reply_requested));
        self.write_frame(b'd', &payload)
    }
}

fn expect_frame(conn: &mut PgConnection, context: &str) -> Result<(u8, Vec<u8>), ConnectorError> {
    match conn.read_frame()? {
        FrameRead::Frame(tag, body) => Ok((tag, body)),
        FrameRead::Eof => Err(ConnectorError::Io(format!(
            "postgres connection closed during {context}"
        ))),
        FrameRead::Idle => Err(ConnectorError::Io(format!(
            "postgres connection timed out during {context}"
        ))),
    }
}

fn run_simple_query(conn: &mut PgConnection, sql: &str) -> Result<(), (Option<String>, String)> {
    if let Err(err) = conn.write_query(sql) {
        return Err((None, err.to_string()));
    }
    let mut first_error = None;
    loop {
        match conn.read_frame() {
            Ok(FrameRead::Frame(b'Z', _)) => break,
            Ok(FrameRead::Frame(b'E', body)) => {
                let err = parse_error_response(&body);
                if first_error.is_none() {
                    first_error = Some(err);
                }
            }
            Ok(FrameRead::Frame(_, _)) => {}
            Ok(FrameRead::Eof) => return Err((None, "postgres connection closed".to_string())),
            Ok(FrameRead::Idle) => return Err((None, "postgres query timed out".to_string())),
            Err(err) => return Err((None, err.to_string())),
        }
    }
    match first_error {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

fn connect_and_start(
    config: &PgReplicationConfig,
    start_lsn: Lsn,
) -> Result<PgConnection, ConnectorError> {
    validate_identifier("slot", &config.slot)?;
    validate_identifier("publication", &config.publication)?;
    let tcp = TcpStream::connect(&config.addr)?;
    tcp.set_read_timeout(Some(config.timeout))?;
    tcp.set_write_timeout(Some(config.timeout))?;
    let mut tcp = Some(tcp);
    let mut tls_stream: Option<Box<dyn ReadWrite>> = None;
    if config.send_ssl_request {
        let raw = tcp.as_mut().expect("tcp present before upgrade");
        // SSLRequest: length 8, code 80877103 (0x04D2162F).
        raw.write_all(&[0, 0, 0, 8, 0x04, 0xD2, 0x16, 0x2F])?;
        raw.flush()?;
        let mut reply = [0u8; 1];
        raw.read_exact(&mut reply)?;
        match reply[0] {
            b'N' => {
                if config.tls.is_some() {
                    return Err(ConnectorError::Protocol(
                        "PostgreSQL server declined TLS (SSLRequest replied N)".to_string(),
                    ));
                }
            }
            b'S' => {
                let tls_config = config.tls.as_ref().ok_or_else(|| {
                    ConnectorError::Protocol(
                        "PostgreSQL server requires TLS but no TLS config is set".to_string(),
                    )
                })?;
                let raw = tcp.take().expect("tcp present for TLS upgrade");
                tls_stream = Some(connect_tls(raw, tls_config, host_from_addr(&config.addr))?);
            }
            other => {
                return Err(ConnectorError::Protocol(format!(
                    "unexpected SSLRequest reply byte 0x{other:02x}"
                )))
            }
        }
    } else if config.tls.is_some() {
        return Err(ConnectorError::Config(
            "PostgreSQL TLS configured but send_ssl_request is disabled".to_string(),
        ));
    }
    let stream: Box<dyn ReadWrite> = match tls_stream {
        Some(stream) => stream,
        None => Box::new(tcp.take().expect("tcp present when TLS not negotiated")),
    };
    let mut conn = PgConnection { stream };
    // StartupMessage: protocol 3.0, key/value parameters, terminator.
    let mut startup = Vec::new();
    startup.extend_from_slice(&196_608i32.to_be_bytes());
    for (key, value) in [
        ("user", config.user.as_str()),
        ("database", config.database.as_str()),
        ("replication", "database"),
        ("client_encoding", "UTF8"),
    ] {
        startup.extend_from_slice(key.as_bytes());
        startup.push(0);
        startup.extend_from_slice(value.as_bytes());
        startup.push(0);
    }
    startup.push(0);
    let len = (startup.len() + 4) as i32;
    conn.stream.write_all(&len.to_be_bytes())?;
    conn.stream.write_all(&startup)?;
    conn.stream.flush()?;

    let mut authenticated = false;
    let mut scram_bare: Option<String> = None;
    let mut scram_expected: Option<String> = None;
    let mut scram_done = false;
    loop {
        let (tag, body) = expect_frame(&mut conn, "startup authentication")?;
        match tag {
            b'R' => {
                let mut r = Reader::new(&body);
                let code = r.i32()?;
                match code {
                    0 => {
                        if scram_bare.is_some() && !scram_done {
                            return Err(ConnectorError::Protocol(
                                "PostgreSQL SCRAM authentication ended without server final"
                                    .to_string(),
                            ));
                        }
                        authenticated = true;
                    }
                    3 => {
                        if r.remaining() != 0 {
                            return Err(ConnectorError::Protocol(
                                "malformed AuthenticationCleartextPassword".into(),
                            ));
                        }
                        let password = config.password.as_deref().ok_or_else(|| {
                            ConnectorError::Protocol(
                                "PostgreSQL requested a password but none was configured"
                                    .to_string(),
                            )
                        })?;
                        let mut payload = password.as_bytes().to_vec();
                        payload.push(0);
                        conn.write_frame(b'p', &payload)?;
                    }
                    5 => {
                        let salt: [u8; 4] = r
                            .take(4)?
                            .try_into()
                            .map_err(|_| ConnectorError::Protocol("bad MD5 salt".into()))?;
                        r.finish()?;
                        let password = config.password.as_deref().ok_or_else(|| {
                            ConnectorError::Protocol(
                                "PostgreSQL requested a password but none was configured"
                                    .to_string(),
                            )
                        })?;
                        let response = postgres_md5_password(&config.user, password, &salt);
                        let mut payload = response.into_bytes();
                        payload.push(0);
                        conn.write_frame(b'p', &payload)?;
                    }
                    10 => {
                        let mut mechanisms = Vec::new();
                        while r.remaining() > 0 {
                            let mech = r.cstr()?;
                            if mech.is_empty() {
                                break;
                            }
                            mechanisms.push(mech);
                        }
                        r.finish()?;
                        if !mechanisms.iter().any(|m| m == "SCRAM-SHA-256") {
                            return Err(ConnectorError::Protocol(format!(
                                "PostgreSQL server offered unsupported SASL mechanisms {mechanisms:?}"
                            )));
                        }
                        let password = config.password.as_deref().ok_or_else(|| {
                            ConnectorError::Protocol(
                                "PostgreSQL requested SASL auth but no password was configured"
                                    .to_string(),
                            )
                        })?;
                        let _ = password;
                        let nonce = generate_nonce()?;
                        let (client_first, bare) = scram_client_first(&config.user, &nonce)
                            .map_err(|e| {
                                ConnectorError::Protocol(format!("SCRAM client-first error: {e}"))
                            })?;
                        let mut payload = Vec::new();
                        payload.extend_from_slice(b"SCRAM-SHA-256");
                        payload.push(0);
                        payload.extend_from_slice(&(client_first.len() as i32).to_be_bytes());
                        payload.extend_from_slice(client_first.as_bytes());
                        conn.write_frame(b'p', &payload)?;
                        scram_bare = Some(bare);
                    }
                    11 => {
                        let server_first =
                            std::str::from_utf8(r.take(r.remaining())?).map_err(|_| {
                                ConnectorError::Protocol(
                                    "PostgreSQL SCRAM server-first is not UTF-8".to_string(),
                                )
                            })?;
                        let password = config.password.as_deref().ok_or_else(|| {
                            ConnectorError::Protocol(
                                "PostgreSQL SCRAM password missing".to_string(),
                            )
                        })?;
                        let bare = scram_bare.as_deref().ok_or_else(|| {
                            ConnectorError::Protocol(
                                "unexpected PostgreSQL SCRAM continue".to_string(),
                            )
                        })?;
                        let finish =
                            scram_client_final(password, bare, server_first).map_err(|e| {
                                ConnectorError::Protocol(format!(
                                    "PostgreSQL SCRAM server challenge error: {e}"
                                ))
                            })?;
                        conn.write_frame(b'p', finish.client_final.as_bytes())?;
                        scram_expected = Some(finish.expected_server_final);
                    }
                    12 => {
                        let server_final =
                            std::str::from_utf8(r.take(r.remaining())?).map_err(|_| {
                                ConnectorError::Protocol(
                                    "PostgreSQL SCRAM server-final is not UTF-8".to_string(),
                                )
                            })?;
                        let expected = scram_expected.take().ok_or_else(|| {
                            ConnectorError::Protocol(
                                "unexpected PostgreSQL SCRAM final message".to_string(),
                            )
                        })?;
                        scram_verify_server_final(&expected, server_final).map_err(|e| {
                            ConnectorError::Protocol(format!(
                                "PostgreSQL SCRAM server verification failed: {e}"
                            ))
                        })?;
                        scram_done = true;
                    }
                    other => {
                        return Err(ConnectorError::Protocol(format!(
                            "unsupported PostgreSQL authentication method {other}"
                        )))
                    }
                }
            }
            b'S' | b'K' | b'N' => {}
            b'Z' => {
                if !authenticated {
                    return Err(ConnectorError::Protocol(
                        "PostgreSQL server skipped authentication".to_string(),
                    ));
                }
                break;
            }
            b'E' => {
                let (sqlstate, message) = parse_error_response(&body);
                return Err(ConnectorError::Protocol(format!(
                    "PostgreSQL startup error [{}]: {message}",
                    sqlstate.unwrap_or_else(|| "?".into())
                )));
            }
            other => {
                return Err(ConnectorError::Protocol(format!(
                    "unexpected PostgreSQL startup message '{}'",
                    other as char
                )))
            }
        }
    }

    if config.create_slot {
        let sql = format!("CREATE_REPLICATION_SLOT {} LOGICAL pgoutput", config.slot);
        if let Err((sqlstate, message)) = run_simple_query(&mut conn, &sql) {
            let exists = sqlstate.as_deref() == Some("42710")
                || message.to_ascii_lowercase().contains("already exists");
            if !exists {
                return Err(ConnectorError::Protocol(format!(
                    "CREATE_REPLICATION_SLOT failed [{}]: {message}",
                    sqlstate.unwrap_or_else(|| "?".into())
                )));
            }
        }
    }

    let sql = format!(
        "START_REPLICATION SLOT {} LOGICAL {} (proto_version '1', publication '{}')",
        config.slot, start_lsn, config.publication
    );
    conn.write_query(&sql)?;
    loop {
        let (tag, body) = expect_frame(&mut conn, "START_REPLICATION")?;
        match tag {
            b'W' => {
                let mut r = Reader::new(&body);
                let _format = r.u8()?;
                let ncols = r.u16()? as usize;
                for _ in 0..ncols {
                    let _ = r.u16()?;
                }
                r.finish()?;
                return Ok(conn);
            }
            b'E' => {
                let (sqlstate, message) = parse_error_response(&body);
                return Err(ConnectorError::Protocol(format!(
                    "START_REPLICATION failed [{}]: {message}",
                    sqlstate.unwrap_or_else(|| "?".into())
                )));
            }
            b'S' | b'K' | b'N' => {}
            b'Z' => {
                return Err(ConnectorError::Protocol(
                    "START_REPLICATION did not enter copy-both mode".to_string(),
                ))
            }
            other => {
                return Err(ConnectorError::Protocol(format!(
                    "unexpected PostgreSQL message '{}' during START_REPLICATION",
                    other as char
                )))
            }
        }
    }
}

fn parse_pg_token(token: &str) -> Result<Lsn, ConnectorError> {
    if token.is_empty() {
        return Ok(Lsn(0));
    }
    let raw = token.strip_prefix("pg:").unwrap_or(token);
    Lsn::parse(raw)
}

fn decode_hex(s: &str) -> Result<Vec<u8>, ConnectorError> {
    if s.len() % 2 != 0 {
        return Err(ConnectorError::Mapping("bytea hex has odd length".into()));
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    let bytes = s.as_bytes();
    for pair in bytes.chunks(2) {
        let hi = (pair[0] as char)
            .to_digit(16)
            .ok_or_else(|| ConnectorError::Mapping("invalid hex digit in bytea".to_string()))?;
        let lo = (pair[1] as char)
            .to_digit(16)
            .ok_or_else(|| ConnectorError::Mapping("invalid hex digit in bytea".to_string()))?;
        out.push(((hi << 4) | lo) as u8);
    }
    Ok(out)
}

fn field_to_json(field: &PgField, type_oid: u32) -> Result<Option<JsonValue>, ConnectorError> {
    match field {
        PgField::Null => Ok(Some(JsonValue::Null)),
        PgField::UnchangedToast => Ok(None),
        PgField::Text(text) => {
            let value = match type_oid {
                16 => match text.as_str() {
                    "t" | "true" | "1" => JsonValue::Bool(true),
                    "f" | "false" | "0" => JsonValue::Bool(false),
                    _ => {
                        return Err(ConnectorError::Mapping(format!(
                            "invalid PostgreSQL bool value \"{text}\""
                        )))
                    }
                },
                20 | 21 | 23 | 26 => JsonValue::Int(text.parse::<i64>().map_err(|_| {
                    ConnectorError::Mapping(format!("invalid PostgreSQL integer value \"{text}\""))
                })?),
                700 | 701 => JsonValue::Float(text.parse::<f64>().map_err(|_| {
                    ConnectorError::Mapping(format!("invalid PostgreSQL float value \"{text}\""))
                })?),
                17 => {
                    let hex = text.strip_prefix("\\x").unwrap_or(text);
                    let _ = decode_hex(hex)?;
                    let mut obj = BTreeMap::new();
                    obj.insert("$blob".to_string(), JsonValue::Str(hex.to_string()));
                    JsonValue::Object(obj)
                }
                _ => JsonValue::Str(text.clone()),
            };
            Ok(Some(value))
        }
    }
}

fn tuple_to_map(
    relation: &PgRelation,
    tuple: &PgTuple,
) -> Result<BTreeMap<String, JsonValue>, ConnectorError> {
    if tuple.fields.len() != relation.columns.len() {
        return Err(ConnectorError::Protocol(format!(
            "pgoutput tuple has {} columns but relation {} requires {}",
            tuple.fields.len(),
            relation.name,
            relation.columns.len()
        )));
    }
    let mut map = BTreeMap::new();
    for (col, field) in relation.columns.iter().zip(tuple.fields.iter()) {
        if let Some(value) = field_to_json(field, col.type_oid)? {
            map.insert(col.name.clone(), value);
        }
    }
    Ok(map)
}

fn build_record(
    relations: &BTreeMap<u32, PgRelation>,
    relation_id: u32,
    op: SourceOp,
    old_tuple: Option<(&PgTuple, PgTupleKind)>,
    new_tuple: Option<&PgTuple>,
    id: String,
) -> Result<SourceRecord, ConnectorError> {
    let relation = relations.get(&relation_id).ok_or_else(|| {
        ConnectorError::Protocol(format!(
            "pgoutput message references unknown relation id {relation_id}"
        ))
    })?;
    let table = Some(relation.name.clone());
    match op {
        SourceOp::Upsert => {
            let new_tuple = new_tuple.ok_or_else(|| {
                ConnectorError::Protocol("update/insert missing new tuple".to_string())
            })?;
            let data = tuple_to_map(relation, new_tuple)?;
            let key = old_tuple
                .map(|(tuple, _)| tuple_to_map(relation, tuple))
                .transpose()?;
            Ok(SourceRecord {
                id: Some(id),
                op: SourceOp::Upsert,
                table,
                data: Some(data),
                key,
                cursor: None,
            })
        }
        SourceOp::Delete => {
            let (old, _) = old_tuple
                .ok_or_else(|| ConnectorError::Protocol("delete missing old tuple".to_string()))?;
            let key = tuple_to_map(relation, old)?;
            Ok(SourceRecord {
                id: Some(id),
                op: SourceOp::Delete,
                table,
                data: None,
                key: Some(key),
                cursor: None,
            })
        }
    }
}

enum PgTxnOp {
    Record(SourceRecord),
    Truncate { relation_names: Vec<String> },
}

/// Streaming PostgreSQL logical-replication source over `pgoutput`.
pub struct PgReplicationSource {
    pub config: PgReplicationConfig,
    conn: Option<PgConnection>,
    relations: BTreeMap<u32, PgRelation>,
    pending: Vec<PgTxnOp>,
    in_txn: bool,
    txn_bytes: usize,
    txn_record_seq: usize,
    last_trace: RetryTrace,
}

impl PgReplicationSource {
    pub fn new(config: PgReplicationConfig) -> Self {
        Self {
            config,
            conn: None,
            relations: BTreeMap::new(),
            pending: Vec::new(),
            in_txn: false,
            txn_bytes: 0,
            txn_record_seq: 0,
            last_trace: RetryTrace::default(),
        }
    }

    pub fn last_trace(&self) -> &RetryTrace {
        &self.last_trace
    }

    pub fn poll<E: Environment>(
        &mut self,
        engine: &mut TableEngine<E>,
        mapping: &SourceMapping,
        checkpoint_path: &Path,
        options: &IngestOptions,
    ) -> Result<IngestReport, ConnectorError> {
        self.poll_impl(engine, mapping, checkpoint_path, options)
    }

    fn poll_impl<E: Environment>(
        &mut self,
        engine: &mut TableEngine<E>,
        mapping: &SourceMapping,
        checkpoint_path: &Path,
        options: &IngestOptions,
    ) -> Result<IngestReport, ConnectorError> {
        let mut checkpoint = match SourceCheckpoint::load(checkpoint_path)? {
            Some(checkpoint) => checkpoint,
            None => SourceCheckpoint::new("pg:0/0"),
        };
        let current_lsn = parse_pg_token(&checkpoint.token)?;
        let mut report = IngestReport::default();
        let mut trace = RetryTrace::default();
        let max_attempts = self.config.retry.max_attempts.max(1);
        let mut attempts = 0u32;
        let mut record_line = 0u64;

        loop {
            attempts += 1;
            trace.attempts = attempts;
            if self.conn.is_none() {
                match connect_and_start(&self.config, current_lsn) {
                    Ok(conn) => {
                        self.conn = Some(conn);
                        self.relations.clear();
                        self.pending.clear();
                        self.in_txn = false;
                        self.txn_bytes = 0;
                        self.txn_record_seq = 0;
                    }
                    Err(err) => {
                        let retryable = matches!(err, ConnectorError::Io(_));
                        trace.last_error = Some(err.to_string());
                        if retryable && attempts < max_attempts {
                            let delay = self.config.retry.delay_after_failed_attempt(attempts);
                            trace.delays.push(delay);
                            if self.config.sleep_enabled && delay > 0 {
                                std::thread::sleep(Duration::from_millis(delay));
                            }
                            continue;
                        }
                        self.last_trace = trace.clone();
                        if retryable {
                            return Err(ConnectorError::RetryExhausted {
                                attempts,
                                last: err.to_string(),
                            });
                        }
                        return Err(err);
                    }
                }
            }

            enum PollEvent {
                Commit(Lsn),
                Idle,
            }
            let outcome: Result<PollEvent, ConnectorError> = {
                let conn = self.conn.as_mut().expect("connection checked above");
                loop {
                    let frame = match conn.read_frame() {
                        Ok(FrameRead::Frame(tag, body)) => (tag, body),
                        Ok(FrameRead::Eof) => {
                            break Err(ConnectorError::Io(
                                "postgres replication connection closed".to_string(),
                            ))
                        }
                        Ok(FrameRead::Idle) => break Ok(PollEvent::Idle),
                        Err(err) => break Err(err),
                    };
                    let (tag, body) = frame;
                    match tag {
                        b'd' => {
                            let copy = match decode_copy_data(&body) {
                                Ok(copy) => copy,
                                Err(err) => break Err(err),
                            };
                            match copy {
                                PgCopyData::Keepalive {
                                    wal_end,
                                    reply_requested,
                                    ..
                                } => {
                                    if reply_requested {
                                        if let Err(err) = conn.send_standby_status(
                                            current_lsn,
                                            current_lsn,
                                            current_lsn,
                                            false,
                                        ) {
                                            break Err(err);
                                        }
                                    }
                                    let _ = wal_end;
                                }
                                PgCopyData::XLogData {
                                    wal_start, data, ..
                                } => {
                                    if self.in_txn {
                                        self.txn_bytes = self.txn_bytes.saturating_add(data.len());
                                        if self.txn_bytes > self.config.max_transaction_bytes {
                                            break Err(ConnectorError::Protocol(format!(
                                                "pgoutput transaction exceeds configured limit of {} bytes ({} bytes buffered)",
                                                self.config.max_transaction_bytes, self.txn_bytes
                                            )));
                                        }
                                    }
                                    let msg = match decode_pgoutput_message(&data) {
                                        Ok(msg) => msg,
                                        Err(err) => break Err(err),
                                    };
                                    match msg {
                                        PgOutputMessage::Relation(relation) => {
                                            self.relations.insert(relation.id, relation);
                                        }
                                        PgOutputMessage::Begin { .. } => {
                                            self.pending.clear();
                                            self.in_txn = true;
                                            self.txn_bytes = 0;
                                            self.txn_record_seq = 0;
                                        }
                                        PgOutputMessage::Commit { end_lsn, .. } => {
                                            break Ok(PollEvent::Commit(end_lsn));
                                        }
                                        PgOutputMessage::Insert { relation_id, tuple } => {
                                            let id = format!(
                                                "pg:{}:{}",
                                                wal_start.0, self.txn_record_seq
                                            );
                                            self.txn_record_seq += 1;
                                            match build_record(
                                                &self.relations,
                                                relation_id,
                                                SourceOp::Upsert,
                                                None,
                                                Some(&tuple),
                                                id,
                                            ) {
                                                Ok(rec) => self.pending.push(PgTxnOp::Record(rec)),
                                                Err(err) => break Err(err),
                                            }
                                        }
                                        PgOutputMessage::Update {
                                            relation_id,
                                            old_tuple,
                                            new_tuple,
                                        } => {
                                            let id = format!(
                                                "pg:{}:{}",
                                                wal_start.0, self.txn_record_seq
                                            );
                                            self.txn_record_seq += 1;
                                            let old_ref = old_tuple
                                                .as_ref()
                                                .map(|(kind, tuple)| (tuple, *kind));
                                            match build_record(
                                                &self.relations,
                                                relation_id,
                                                SourceOp::Upsert,
                                                old_ref,
                                                Some(&new_tuple),
                                                id,
                                            ) {
                                                Ok(rec) => self.pending.push(PgTxnOp::Record(rec)),
                                                Err(err) => break Err(err),
                                            }
                                        }
                                        PgOutputMessage::Delete {
                                            relation_id,
                                            old_tuple,
                                        } => {
                                            let id = format!(
                                                "pg:{}:{}",
                                                wal_start.0, self.txn_record_seq
                                            );
                                            self.txn_record_seq += 1;
                                            let old_ref = Some((&old_tuple.1, old_tuple.0));
                                            match build_record(
                                                &self.relations,
                                                relation_id,
                                                SourceOp::Delete,
                                                old_ref,
                                                None,
                                                id,
                                            ) {
                                                Ok(rec) => self.pending.push(PgTxnOp::Record(rec)),
                                                Err(err) => break Err(err),
                                            }
                                        }
                                        PgOutputMessage::Truncate { relation_ids, .. } => {
                                            let mut relation_names =
                                                Vec::with_capacity(relation_ids.len());
                                            let mut missing = None;
                                            for relation_id in relation_ids {
                                                match self.relations.get(&relation_id) {
                                                    Some(rel) => {
                                                        relation_names.push(rel.name.clone())
                                                    }
                                                    None => {
                                                        missing = Some(relation_id);
                                                        break;
                                                    }
                                                }
                                            }
                                            if let Some(relation_id) = missing {
                                                break Err(ConnectorError::Protocol(format!(
                                                    "pgoutput Truncate references unknown relation id {relation_id}"
                                                )));
                                            }
                                            self.pending.push(PgTxnOp::Truncate { relation_names });
                                        }
                                    }
                                }
                            }
                        }
                        b'E' => {
                            let (sqlstate, message) = parse_error_response(&body);
                            break Err(ConnectorError::Protocol(format!(
                                "PostgreSQL replication error [{}]: {message}",
                                sqlstate.unwrap_or_else(|| "?".into())
                            )));
                        }
                        b'c' => {
                            break Err(ConnectorError::Io("postgres CopyDone received".to_string()))
                        }
                        b'C' | b'Z' | b'S' | b'K' | b'N' => {}
                        other => {
                            break Err(ConnectorError::Protocol(format!(
                                "unexpected PostgreSQL replication message '{}'",
                                other as char
                            )))
                        }
                    }
                }
            };

            match outcome {
                Ok(PollEvent::Commit(end_lsn)) => {
                    let ops = std::mem::take(&mut self.pending);
                    self.in_txn = false;
                    self.txn_bytes = 0;
                    self.txn_record_seq = 0;
                    if let Err(err) = apply_pg_transaction(
                        engine,
                        mapping,
                        &mut checkpoint,
                        &mut report,
                        &mut record_line,
                        &ops,
                        options.strict,
                    ) {
                        // Roll back already done inside the helper; drop the connection so the
                        // next poll replays from the last persisted checkpoint.
                        self.conn = None;
                        self.pending.clear();
                        self.last_trace = trace;
                        return Err(err);
                    }
                    let committed = if end_lsn.0 != 0 { end_lsn } else { current_lsn };
                    checkpoint.token = format!("pg:{committed}");
                    if let Err(err) = checkpoint.save(checkpoint_path) {
                        self.conn = None;
                        self.last_trace = trace;
                        return Err(err);
                    }
                    report.token = checkpoint.token.clone();
                    self.last_trace = trace;
                    return Ok(report);
                }
                Ok(PollEvent::Idle) => {
                    checkpoint.token = format!("pg:{current_lsn}");
                    checkpoint.save(checkpoint_path)?;
                    report.token = checkpoint.token.clone();
                    self.last_trace = trace;
                    return Ok(report);
                }
                Err(err) => {
                    self.conn = None;
                    self.pending.clear();
                    self.in_txn = false;
                    self.txn_bytes = 0;
                    self.txn_record_seq = 0;
                    let retryable = matches!(err, ConnectorError::Io(_));
                    trace.last_error = Some(err.to_string());
                    if retryable && attempts < max_attempts {
                        let delay = self.config.retry.delay_after_failed_attempt(attempts);
                        trace.delays.push(delay);
                        if self.config.sleep_enabled && delay > 0 {
                            std::thread::sleep(Duration::from_millis(delay));
                        }
                        continue;
                    }
                    self.last_trace = trace;
                    if retryable {
                        return Err(ConnectorError::RetryExhausted {
                            attempts,
                            last: err.to_string(),
                        });
                    }
                    return Err(err);
                }
            }
        }
    }
}

fn apply_pg_transaction<E: Environment>(
    engine: &mut TableEngine<E>,
    mapping: &SourceMapping,
    checkpoint: &mut SourceCheckpoint,
    report: &mut IngestReport,
    record_line: &mut u64,
    ops: &[PgTxnOp],
    strict: bool,
) -> Result<(), ConnectorError> {
    if engine.in_transaction() {
        return Err(ConnectorError::Config(
            "cannot apply PostgreSQL transaction while engine transaction is active".to_string(),
        ));
    }
    engine.begin_transaction()?;
    let result = (|| -> Result<(), ConnectorError> {
        for op in ops {
            match op {
                PgTxnOp::Record(record) => {
                    *record_line += 1;
                    process_source_record(
                        engine,
                        mapping,
                        checkpoint,
                        report,
                        *record_line,
                        record,
                        strict,
                    )?;
                }
                PgTxnOp::Truncate { relation_names } => {
                    for relation_name in relation_names {
                        let table = mapping.resolve_table(Some(relation_name))?;
                        let rows = engine.scan_table(&table)?;
                        if !rows.is_empty() {
                            engine.delete_rows(&table, &rows)?;
                        }
                    }
                }
            }
        }
        Ok(())
    })();
    match result {
        Ok(()) => {
            if let Err(err) = engine.commit_transaction() {
                let _ = engine.rollback_transaction();
                return Err(err.into());
            }
            Ok(())
        }
        Err(err) => {
            let _ = engine.rollback_transaction();
            Err(err)
        }
    }
}

impl ChangeSource for PgReplicationSource {
    fn poll<E: Environment>(
        &mut self,
        engine: &mut TableEngine<E>,
        mapping: &SourceMapping,
        checkpoint_path: &Path,
        options: &IngestOptions,
    ) -> Result<IngestReport, ConnectorError> {
        self.poll_impl(engine, mapping, checkpoint_path, options)
    }
}
