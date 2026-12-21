//! PostgreSQL Wire Protocol v3 message codec, stream server, and lightweight test client.

use std::collections::{BTreeMap, VecDeque};
use std::io::{self, ErrorKind, Read, Write};
use std::sync::{mpsc, Arc, Condvar, Mutex};

use axion_hal::{Environment, IoError};
use axion_metrics::Metrics;
use axion_schema::{ColumnType, QueryResult, SchemaError, TableEngine};

use crate::auth::{
    check_sql_permission, generate_scram_nonce, scram_client_final, scram_client_first,
    scram_server_start, scram_verify_server_final, PgAuthConfig, PgRole, PgServerConfig,
    SCRAM_SHA_256,
};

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
    w.write_all(&[tag])?;
    w.write_all(&len.to_be_bytes())?;
    w.write_all(body)?;
    Ok(())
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
    let col_count = i16::try_from(columns.len())
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "too many columns"))?;
    let mut body = Vec::with_capacity(2 + columns.len() * 24);
    body.extend_from_slice(&col_count.to_be_bytes());
    for (name, col_type) in columns {
        body.extend_from_slice(name.as_bytes());
        body.push(0);
        body.extend_from_slice(&0i32.to_be_bytes()); // table OID
        body.extend_from_slice(&0i16.to_be_bytes()); // column attr num
        body.extend_from_slice(&col_type.pg_oid().to_be_bytes());
        body.extend_from_slice(&col_type.type_size().to_be_bytes());
        body.extend_from_slice(&(-1i32).to_be_bytes()); // type modifier
        body.extend_from_slice(&0i16.to_be_bytes()); // text format
    }
    write_msg(w, b'T', &body)
}

fn send_data_row<W: Write>(w: &mut W, cells: &[Option<String>]) -> io::Result<()> {
    let col_count = i16::try_from(cells.len())
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "too many columns"))?;
    let mut body = Vec::with_capacity(2 + cells.len() * 12);
    body.extend_from_slice(&col_count.to_be_bytes());
    for cell in cells {
        match cell {
            None => body.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(text) => {
                let bytes = text.as_bytes();
                let len = i32::try_from(bytes.len())
                    .map_err(|_| io::Error::new(ErrorKind::InvalidData, "cell too large"))?;
                body.extend_from_slice(&len.to_be_bytes());
                body.extend_from_slice(bytes);
            }
        }
    }
    write_msg(w, b'D', &body)
}

struct CommitJob {
    sql: String,
    reply: mpsc::SyncSender<Result<Vec<QueryResult>, SchemaError>>,
}

struct CommitQueue {
    jobs: VecDeque<CommitJob>,
    closed: bool,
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

/// Serializes SQL execution through one committer thread so concurrent clients share a single
/// WAL `sync_all()` per drained batch of queries.
#[derive(Clone)]
pub(crate) struct GroupCommitter {
    control: Arc<CommitterControl>,
    metrics: Arc<Metrics>,
}

impl GroupCommitter {
    pub(crate) fn spawn_with_metrics<E>(
        engine: Arc<Mutex<TableEngine<E>>>,
        metrics: Arc<Metrics>,
    ) -> Self
    where
        E: Environment + Send + 'static,
        E::File: Send,
    {
        let shared = Arc::new(CommitterShared {
            queue: Mutex::new(CommitQueue {
                jobs: VecDeque::new(),
                closed: false,
            }),
            cv: Condvar::new(),
        });
        let worker_shared = Arc::clone(&shared);
        let worker_metrics = Arc::clone(&metrics);
        std::thread::Builder::new()
            .name("axion-group-commit".to_string())
            .spawn(move || committer_loop(engine, worker_shared, worker_metrics))
            .expect("failed to spawn group commit thread");
        Self {
            control: Arc::new(CommitterControl { shared }),
            metrics,
        }
    }

    pub(crate) fn execute(&self, sql: &str) -> Result<Vec<QueryResult>, SchemaError> {
        self.metrics.inc("pgwire_queries_total", &[], 1);
        let (tx, rx) = mpsc::sync_channel(1);
        {
            let mut queue = self
                .control
                .shared
                .queue
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if queue.closed {
                return Err(SchemaError::Io(IoError::Other(
                    "group committer closed".to_string(),
                )));
            }
            queue.jobs.push_back(CommitJob {
                sql: sql.to_string(),
                reply: tx,
            });
            self.control.shared.cv.notify_one();
        }
        rx.recv().unwrap_or_else(|_| {
            Err(SchemaError::Io(IoError::Other(
                "group committer stopped".to_string(),
            )))
        })
    }
}

fn committer_loop<E>(
    engine: Arc<Mutex<TableEngine<E>>>,
    shared: Arc<CommitterShared>,
    metrics: Arc<Metrics>,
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
            while queue.jobs.is_empty() && !queue.closed {
                queue = shared
                    .cv
                    .wait(queue)
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
            }
            if queue.jobs.is_empty() && queue.closed {
                return;
            }
            queue.jobs.drain(..).collect::<Vec<_>>()
        };
        metrics.inc("group_commit_batches_total", &[], 1);
        metrics.inc("group_commit_jobs_total", &[], jobs.len() as u64);

        let sqls: Vec<&str> = jobs.iter().map(|job| job.sql.as_str()).collect();
        let outcome = match engine.lock() {
            Ok(mut guard) => guard.execute_sql_group(&sqls),
            Err(_) => Err(SchemaError::Io(IoError::Other(
                "TableEngine mutex poisoned".to_string(),
            ))),
        };

        match outcome {
            Ok(per_job) => {
                for (job, result) in jobs.into_iter().zip(per_job) {
                    if result.is_err() {
                        metrics.inc("pgwire_query_errors_total", &[], 1);
                    }
                    let _ = job.reply.send(result);
                }
            }
            Err(err) => {
                metrics.inc("group_commit_batches_failed_total", &[], 1);
                metrics.inc("pgwire_query_errors_total", &[], jobs.len() as u64);
                for job in jobs {
                    let _ = job.reply.send(Err(err.clone()));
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
    serve_stream_config_with(stream, config, |sql| {
        let mut guard = engine.lock().map_err(|_| {
            SchemaError::Io(IoError::Other("TableEngine mutex poisoned".to_string()))
        })?;
        guard.execute_sql(sql)
    })
}

pub(crate) fn serve_stream_with_committer_config<S: Read + Write>(
    stream: S,
    committer: &GroupCommitter,
    config: &PgServerConfig,
) -> io::Result<()> {
    serve_stream_config_with(stream, config, |sql| committer.execute(sql))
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

fn read_frontend_message<R: Read>(stream: &mut R) -> io::Result<Option<(u8, Vec<u8>)>> {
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
    let mut payload = vec![0u8; payload_len];
    if payload_len > 0 {
        stream.read_exact(&mut payload)?;
    }
    Ok(Some((tag, payload)))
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

fn serve_stream_config_with<S, F>(
    mut stream: S,
    config: &PgServerConfig,
    execute_sql: F,
) -> io::Result<()>
where
    S: Read + Write,
    F: FnMut(&str) -> Result<Vec<QueryResult>, SchemaError>,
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
                    return serve_after_startup(tls_stream, config, execute_sql, None, true);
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
                return serve_after_startup(stream, config, execute_sql, Some(params), false);
            }
        }
    }
}

fn serve_after_startup<S, F>(
    mut stream: S,
    config: &PgServerConfig,
    mut execute_sql: F,
    mut first_startup: Option<Vec<u8>>,
    tls_active: bool,
) -> io::Result<()>
where
    S: Read + Write,
    F: FnMut(&str) -> Result<Vec<QueryResult>, SchemaError>,
{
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

    let role = if let Some(auth) = &config.auth {
        if !authenticate_scram(&mut stream, auth, &user)? {
            return Ok(());
        }
        auth.role_for(&user).unwrap_or(PgRole::ReadOnly)
    } else {
        send_auth_ok(&mut stream)?;
        PgRole::Admin
    };
    send_param_status(&mut stream, "server_version", "16.0 (AxionDB)")?;
    send_param_status(&mut stream, "client_encoding", "UTF8")?;
    send_param_status(&mut stream, "standard_conforming_strings", "on")?;
    send_backend_key_data(&mut stream, 1, 42)?;
    send_ready_for_query(&mut stream, b'I')?;
    stream.flush()?;

    // Query message loop
    while let Some((tag, mut payload)) = read_frontend_message(&mut stream)? {
        match tag {
            b'X' => return Ok(()),
            b'Q' => {
                if payload.last() == Some(&0) {
                    payload.pop();
                }
                let sql = match String::from_utf8(payload) {
                    Ok(s) => s,
                    Err(e) => {
                        send_error_response(&mut stream, "22021", &format!("invalid UTF-8: {e}"))?;
                        send_ready_for_query(&mut stream, b'I')?;
                        stream.flush()?;
                        continue;
                    }
                };

                if let Err(message) = check_sql_permission(role, &sql) {
                    send_error_response(&mut stream, "42501", &message)?;
                    send_ready_for_query(&mut stream, b'I')?;
                    stream.flush()?;
                    continue;
                }

                match execute_sql(&sql) {
                    Ok(results) => {
                        if results.is_empty() {
                            send_empty_query(&mut stream)?;
                        } else {
                            for res in results {
                                match res {
                                    QueryResult::Rows { columns, rows, .. } => {
                                        send_row_description(&mut stream, &columns)?;
                                        let row_count = rows.len();
                                        for row in rows {
                                            let cells: Vec<Option<String>> = row
                                                .iter()
                                                .map(|v| v.format_pg_text())
                                                .collect();
                                            send_data_row(&mut stream, &cells)?;
                                        }
                                        send_command_complete(
                                            &mut stream,
                                            &format!("SELECT {row_count}"),
                                        )?;
                                    }
                                    QueryResult::Command { tag } => {
                                        send_command_complete(&mut stream, &tag)?;
                                    }
                                }
                            }
                        }
                    }
                    Err(err) => {
                        send_error_response(&mut stream, err.sqlstate(), &err.to_string())?;
                    }
                }
                send_ready_for_query(&mut stream, b'I')?;
                stream.flush()?;
            }
            b'S' => {
                send_ready_for_query(&mut stream, b'I')?;
                stream.flush()?;
            }
            _ => {
                send_error_response(
                    &mut stream,
                    "0A000",
                    &format!("unsupported frontend message '{}'", tag as char),
                )?;
                send_ready_for_query(&mut stream, b'I')?;
                stream.flush()?;
            }
        }
    }

    Ok(())
}

/// Decoded result of a simple query executed via `PgClient`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PgQueryOutput {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Option<String>>>,
    pub commands: Vec<String>,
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
) -> io::Result<PgClient<S>> {
    let mut params = Vec::new();
    params.extend_from_slice(b"user\0");
    params.extend_from_slice(user.as_bytes());
    params.push(0);
    params.extend_from_slice(b"database\0");
    params.extend_from_slice(database.as_bytes());
    params.push(0);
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
            return Err(io::Error::new(ErrorKind::InvalidData, "invalid backend message"));
        }
        let mut body = vec![0u8; (len - 4) as usize];
        if !body.is_empty() {
            stream.read_exact(&mut body)?;
        }

        match tag {
            b'R' => {
                if body.len() < 4 {
                    return Err(io::Error::new(ErrorKind::InvalidData, "truncated auth message"));
                }
                let auth_type = i32::from_be_bytes(body[..4].try_into().unwrap());
                match auth_type {
                    0 => {}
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
        start_session(stream, user, database, password)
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
        start_session(tls_stream, user, database, password)
    }

    pub fn query(&mut self, sql: &str) -> io::Result<PgQueryOutput> {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        write_msg(&mut self.stream, b'Q', &payload)?;
        self.stream.flush()?;

        let mut out = PgQueryOutput::default();
        loop {
            let mut hdr = [0u8; 5];
            self.stream.read_exact(&mut hdr)?;
            let tag = hdr[0];
            let len = i32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
            let mut body = vec![0u8; len - 4];
            if !body.is_empty() {
                self.stream.read_exact(&mut body)?;
            }

            match tag {
                b'T' => out.columns = decode_row_description(&body)?,
                b'D' => out.rows.push(decode_data_row(&body)?),
                b'C' => {
                    let s = String::from_utf8_lossy(body.strip_suffix(&[0]).unwrap_or(&body))
                        .to_string();
                    out.commands.push(s);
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

fn decode_row_description(body: &[u8]) -> io::Result<Vec<String>> {
    let count = i16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
    let mut pos = 2usize;
    let mut cols = Vec::with_capacity(count);
    for _ in 0..count {
        let nul = body[pos..]
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "bad RowDescription"))?;
        let name = String::from_utf8_lossy(&body[pos..pos + nul]).to_string();
        pos += nul + 1 + 18; // skip fixed 18-byte column metadata
        cols.push(name);
    }
    Ok(cols)
}

fn decode_data_row(body: &[u8]) -> io::Result<Vec<Option<String>>> {
    let count = i16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
    let mut pos = 2usize;
    let mut row = Vec::with_capacity(count);
    for _ in 0..count {
        let len = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
        pos += 4;
        if len < 0 {
            row.push(None);
        } else {
            let l = len as usize;
            let text = String::from_utf8_lossy(&body[pos..pos + l]).to_string();
            pos += l;
            row.push(Some(text));
        }
    }
    Ok(row)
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
