use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use axion_cdc_connectors::kafka_protocol::*;
use axion_cdc_connectors::{
    decode_copy_data, decode_pgoutput_message, ConnectorError, IngestOptions, KafkaClient,
    KafkaClientConfig, KafkaProducer, KafkaSink, KafkaSource, KafkaSourceConfig, KafkaStartOffset,
    Lsn, PgCopyData, PgField, PgOutputMessage, PgReplicationConfig, PgReplicationSource,
    PgTupleKind, RetryPolicy, SinkDispatcher, SourceCheckpoint, SourceMapping,
};
use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{ChangeSink, TableEngine, Value};

static NEXT_DIR: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "axion_cdc_pg_kafka_{}_{}_{}",
            label,
            std::process::id(),
            NEXT_DIR.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn create_items(engine: &mut TableEngine<SimEnv>) {
    engine
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT, qty INT DEFAULT 0);")
        .unwrap();
}

fn row_values(engine: &TableEngine<SimEnv>) -> Vec<Vec<Value>> {
    let mut rows = engine.scan_table("items").unwrap();
    rows.sort_by_key(|row| match &row[0] {
        Value::Int(v) => *v,
        _ => 0,
    });
    rows
}

// ---------------------------------------------------------------------------
// PostgreSQL mock server and protocol builders
// ---------------------------------------------------------------------------

struct PgMock {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    log: Arc<Mutex<Vec<String>>>,
    handle: Option<JoinHandle<()>>,
}

impl PgMock {
    fn start<F>(handler: F) -> Self
    where
        F: Fn(usize, &mut TcpStream, &Arc<Mutex<Vec<String>>>) + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_thread = stop.clone();
        let log = Arc::new(Mutex::new(Vec::new()));
        let log_thread = log.clone();
        let handle = thread::spawn(move || {
            let mut conn_index = 0usize;
            while !stop_thread.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                        let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
                        let idx = conn_index;
                        conn_index += 1;
                        handler(idx, &mut stream, &log_thread);
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            addr,
            stop,
            log,
            handle: Some(handle),
        }
    }

    fn log(&self) -> Vec<String> {
        self.log.lock().unwrap().clone()
    }
}

impl Drop for PgMock {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn pg_write_frame(stream: &mut TcpStream, tag: u8, body: &[u8]) -> std::io::Result<()> {
    stream.write_all(&[tag])?;
    stream.write_all(&((body.len() + 4) as i32).to_be_bytes())?;
    stream.write_all(body)?;
    stream.flush()
}

fn pg_read_frame(stream: &mut TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut tag = [0u8; 1];
    stream.read_exact(&mut tag)?;
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;
    let len = i32::from_be_bytes(len_buf);
    let mut body = vec![0u8; (len - 4) as usize];
    stream.read_exact(&mut body)?;
    Ok((tag[0], body))
}

fn pg_cstr(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes)
        .trim_end_matches('\0')
        .to_string()
}

fn pg_read_startup(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    loop {
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf)?;
        let len = i32::from_be_bytes(len_buf);
        let mut payload = vec![0u8; (len - 4) as usize];
        stream.read_exact(&mut payload)?;
        let code = i32::from_be_bytes(payload[0..4].try_into().unwrap());
        if code == 80_877_103 {
            stream.write_all(b"N")?;
            stream.flush()?;
            continue;
        }
        if code != 196_608 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("bad startup code {code}"),
            ));
        }
        return Ok(payload[4..].to_vec());
    }
}

fn pg_parse_params(mut bytes: &[u8]) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    loop {
        if bytes.is_empty() || bytes[0] == 0 {
            break;
        }
        let end = bytes.iter().position(|&b| b == 0).unwrap();
        let key = String::from_utf8_lossy(&bytes[..end]).to_string();
        bytes = &bytes[end + 1..];
        let end = bytes.iter().position(|&b| b == 0).unwrap();
        let val = String::from_utf8_lossy(&bytes[..end]).to_string();
        bytes = &bytes[end + 1..];
        out.insert(key, val);
    }
    out
}

fn pg_error_body(sqlstate: &str, message: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.push(b'S');
    body.extend_from_slice(b"ERROR\0");
    body.push(b'C');
    body.extend_from_slice(sqlstate.as_bytes());
    body.push(0);
    body.push(b'M');
    body.extend_from_slice(message.as_bytes());
    body.push(0);
    body.push(0);
    body
}

fn pg_handshake(
    stream: &mut TcpStream,
    log: &Arc<Mutex<Vec<String>>>,
    require_password: bool,
) -> std::io::Result<()> {
    let params_bytes = pg_read_startup(stream)?;
    let params = pg_parse_params(&params_bytes);
    log.lock().unwrap().push(format!(
        "startup user={} database={} replication={}",
        params.get("user").map(String::as_str).unwrap_or(""),
        params.get("database").map(String::as_str).unwrap_or(""),
        params.get("replication").map(String::as_str).unwrap_or("")
    ));
    if require_password {
        let mut auth = Vec::new();
        auth.extend_from_slice(&3i32.to_be_bytes());
        pg_write_frame(stream, b'R', &auth)?;
        let (tag, body) = pg_read_frame(stream)?;
        if tag != b'p' {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "expected password message",
            ));
        }
        log.lock()
            .unwrap()
            .push(format!("password={}", pg_cstr(&body)));
    }
    let mut ok = Vec::new();
    ok.extend_from_slice(&0i32.to_be_bytes());
    pg_write_frame(stream, b'R', &ok)?;
    // ParameterStatus
    let mut ps = Vec::new();
    ps.extend_from_slice(b"server_version\0");
    ps.extend_from_slice(b"16.0\0");
    pg_write_frame(stream, b'S', &ps)?;
    pg_write_frame(stream, b'Z', b"I")?;
    Ok(())
}

fn pg_cstr_push(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(s.as_bytes());
    out.push(0);
}

fn pg_tuple(fields: &[Option<&str>]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&(fields.len() as u16).to_be_bytes());
    for field in fields {
        match field {
            None => out.push(b'n'),
            Some(text) => {
                out.push(b't');
                out.extend_from_slice(&(text.len() as i32).to_be_bytes());
                out.extend_from_slice(text.as_bytes());
            }
        }
    }
    out
}

fn pg_relation(relid: u32, name: &str, cols: &[(&str, u32)]) -> Vec<u8> {
    let mut out = vec![b'R'];
    out.extend_from_slice(&relid.to_be_bytes());
    pg_cstr_push(&mut out, "public");
    pg_cstr_push(&mut out, name);
    out.push(b'd');
    out.extend_from_slice(&(cols.len() as u16).to_be_bytes());
    for (name, oid) in cols {
        out.push(1); // flags
        pg_cstr_push(&mut out, name);
        out.extend_from_slice(&oid.to_be_bytes());
        out.extend_from_slice(&(-1i32).to_be_bytes());
    }
    out
}

fn pg_begin(final_lsn: u64, xid: u32) -> Vec<u8> {
    let mut out = vec![b'B'];
    out.extend_from_slice(&final_lsn.to_be_bytes());
    out.extend_from_slice(&0i64.to_be_bytes());
    out.extend_from_slice(&xid.to_be_bytes());
    out
}

fn pg_commit(commit_lsn: u64, end_lsn: u64) -> Vec<u8> {
    let mut out = vec![b'C'];
    out.push(0);
    out.extend_from_slice(&commit_lsn.to_be_bytes());
    out.extend_from_slice(&end_lsn.to_be_bytes());
    out.extend_from_slice(&0i64.to_be_bytes());
    out
}

fn pg_insert(relid: u32, fields: &[Option<&str>]) -> Vec<u8> {
    let mut out = vec![b'I'];
    out.extend_from_slice(&relid.to_be_bytes());
    out.push(b'N');
    out.extend_from_slice(&pg_tuple(fields));
    out
}

fn pg_update(relid: u32, old_key: Option<&[Option<&str>]>, new_fields: &[Option<&str>]) -> Vec<u8> {
    let mut out = vec![b'U'];
    out.extend_from_slice(&relid.to_be_bytes());
    if let Some(old) = old_key {
        out.push(b'K');
        out.extend_from_slice(&pg_tuple(old));
    }
    out.push(b'N');
    out.extend_from_slice(&pg_tuple(new_fields));
    out
}

fn pg_delete(relid: u32, old_fields: &[Option<&str>]) -> Vec<u8> {
    let mut out = vec![b'D'];
    out.extend_from_slice(&relid.to_be_bytes());
    out.push(b'K');
    out.extend_from_slice(&pg_tuple(old_fields));
    out
}

fn pg_truncate(relids: &[u32]) -> Vec<u8> {
    let mut out = vec![b'T'];
    out.extend_from_slice(&(relids.len() as u32).to_be_bytes());
    out.push(1); // cascade
    for id in relids {
        out.extend_from_slice(&id.to_be_bytes());
    }
    out
}

fn pg_send_xlog(
    stream: &mut TcpStream,
    wal_start: u64,
    wal_end: u64,
    msg: &[u8],
) -> std::io::Result<()> {
    let mut payload = vec![b'w'];
    payload.extend_from_slice(&wal_start.to_be_bytes());
    payload.extend_from_slice(&wal_end.to_be_bytes());
    payload.extend_from_slice(&0i64.to_be_bytes());
    payload.extend_from_slice(msg);
    pg_write_frame(stream, b'd', &payload)
}

fn pg_send_keepalive(stream: &mut TcpStream, wal_end: u64, reply: bool) -> std::io::Result<()> {
    let mut payload = vec![b'k'];
    payload.extend_from_slice(&wal_end.to_be_bytes());
    payload.extend_from_slice(&0i64.to_be_bytes());
    payload.push(u8::from(reply));
    pg_write_frame(stream, b'd', &payload)
}

const ITEMS_COLS: &[(&str, u32)] = &[("item_id", 23), ("item_name", 25), ("amount", 23)];

fn pg_send_txn_one(stream: &mut TcpStream, log: &Arc<Mutex<Vec<String>>>) -> std::io::Result<()> {
    pg_send_keepalive(stream, 0x100, true)?;
    let (tag, body) = pg_read_frame(stream)?;
    if tag == b'd' && !body.is_empty() && body[0] == b'r' {
        log.lock().unwrap().push("standby_status".to_string());
    }
    pg_send_xlog(
        stream,
        0x100,
        0x108,
        &pg_relation(16384, "orders", ITEMS_COLS),
    )?;
    pg_send_xlog(stream, 0x108, 0x110, &pg_begin(0x1A0, 42))?;
    pg_send_xlog(
        stream,
        0x110,
        0x118,
        &pg_insert(16384, &[Some("1"), Some("apple"), Some("5")]),
    )?;
    pg_send_xlog(
        stream,
        0x118,
        0x120,
        &pg_insert(16384, &[Some("2"), Some("pear"), Some("7")]),
    )?;
    pg_send_xlog(
        stream,
        0x120,
        0x128,
        &pg_update(
            16384,
            Some(&[Some("1"), Some("apple"), Some("5")]),
            &[Some("1"), Some("apple2"), Some("6")],
        ),
    )?;
    pg_send_xlog(
        stream,
        0x130,
        0x138,
        &pg_delete(16384, &[Some("2"), Some("pear"), Some("7")]),
    )?;
    pg_send_xlog(stream, 0x198, 0x1A0, &pg_commit(0x198, 0x1A0))?;
    Ok(())
}

fn pg_send_txn_two(stream: &mut TcpStream) -> std::io::Result<()> {
    pg_send_xlog(
        stream,
        0x200,
        0x208,
        &pg_relation(16384, "orders", ITEMS_COLS),
    )?;
    pg_send_xlog(stream, 0x208, 0x210, &pg_begin(0x220, 43))?;
    pg_send_xlog(
        stream,
        0x210,
        0x218,
        &pg_insert(16384, &[Some("3"), Some("plum"), Some("9")]),
    )?;
    pg_send_xlog(stream, 0x218, 0x220, &pg_commit(0x218, 0x220))?;
    Ok(())
}

fn pg_start_stream(stream: &mut TcpStream, log: &Arc<Mutex<Vec<String>>>) -> std::io::Result<bool> {
    loop {
        let (tag, body) = pg_read_frame(stream)?;
        match tag {
            b'Q' => {
                let query = pg_cstr(&body);
                log.lock().unwrap().push(format!("query:{query}"));
                if query.starts_with("CREATE_REPLICATION_SLOT") {
                    // Exercise duplicate-slot tolerance on every connection.
                    let err = pg_error_body("42710", "replication slot already exists");
                    pg_write_frame(stream, b'E', &err)?;
                    pg_write_frame(stream, b'Z', b"I")?;
                } else if query.starts_with("START_REPLICATION") {
                    pg_write_frame(stream, b'W', &[0, 0, 0])?;
                    return Ok(true);
                } else {
                    pg_write_frame(stream, b'C', b"OK\0")?;
                    pg_write_frame(stream, b'Z', b"I")?;
                }
            }
            b'X' => return Ok(false),
            _ => {}
        }
    }
}

fn pg_items_mapping() -> SourceMapping {
    SourceMapping::new("orders")
        .with_table("orders", "items")
        .with_column("item_id", "id")
        .with_column("item_name", "name")
        .with_column("amount", "qty")
}

// ---------------------------------------------------------------------------
// Kafka mock broker
// ---------------------------------------------------------------------------

#[derive(Default)]
struct KafkaMockState {
    log: Vec<String>,
    records: BTreeMap<String, Vec<KafkaRecord>>,
    fail_produce: usize,
    fail_produce_code: i16,
    drop_fetch: usize,
}

struct KafkaMock {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    state: Arc<Mutex<KafkaMockState>>,
    handle: Option<JoinHandle<()>>,
}

impl KafkaMock {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_thread = stop.clone();
        let state = Arc::new(Mutex::new(KafkaMockState::default()));
        let state_thread = state.clone();
        let handle = thread::spawn(move || {
            while !stop_thread.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                        let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
                        let state = state_thread.clone();
                        thread::spawn(move || {
                            kafka_handle_conn(&mut stream, addr, &state);
                        });
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            addr,
            stop,
            state,
            handle: Some(handle),
        }
    }

    fn push_record(&self, topic: &str, partition: i32, value: Option<&[u8]>) {
        let mut state = self.state.lock().unwrap();
        let records = state
            .records
            .entry(format!("{topic}:{partition}"))
            .or_default();
        let offset = records.len() as i64;
        records.push(KafkaRecord {
            offset,
            timestamp: 1000 + offset,
            key: None,
            value: value.map(|v| v.to_vec()),
            headers: Vec::new(),
        });
    }

    fn log(&self) -> Vec<String> {
        self.state.lock().unwrap().log.clone()
    }

    fn records(&self, topic: &str, partition: i32) -> Vec<KafkaRecord> {
        self.state
            .lock()
            .unwrap()
            .records
            .get(&format!("{topic}:{partition}"))
            .cloned()
            .unwrap_or_default()
    }

    fn set_fail_produce(&self, times: usize, code: i16) {
        let mut state = self.state.lock().unwrap();
        state.fail_produce = times;
        state.fail_produce_code = code;
    }

    fn set_drop_fetch(&self, times: usize) {
        self.state.lock().unwrap().drop_fetch = times;
    }
}

impl Drop for KafkaMock {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn kafka_handle_conn(
    stream: &mut TcpStream,
    broker_addr: SocketAddr,
    state: &Arc<Mutex<KafkaMockState>>,
) {
    loop {
    let payload = match read_frame(stream) {
        Ok(Some(payload)) => payload,
        _ => return,
    };
    let request = match decode_request(&payload) {
        Ok(request) => request,
        Err(_) => return,
    };
    let mut st = state.lock().unwrap();
    let response_body = match (request.api_key, request.api_version) {
        (API_API_VERSIONS, 0) => {
            st.log.push("api_versions".to_string());
            encode_api_versions_response(&ApiVersionsResponse {
                error_code: 0,
                versions: vec![
                    ApiVersionRange {
                        api_key: API_PRODUCE,
                        min_version: 0,
                        max_version: 3,
                    },
                    ApiVersionRange {
                        api_key: API_FETCH,
                        min_version: 0,
                        max_version: 4,
                    },
                    ApiVersionRange {
                        api_key: API_LIST_OFFSETS,
                        min_version: 0,
                        max_version: 2,
                    },
                    ApiVersionRange {
                        api_key: API_METADATA,
                        min_version: 0,
                        max_version: 1,
                    },
                    ApiVersionRange {
                        api_key: API_API_VERSIONS,
                        min_version: 0,
                        max_version: 0,
                    },
                ],
            })
        }
        (API_METADATA, 0) => {
            let topics = match decode_metadata_request_body(&request.body) {
                Ok(topics) => topics,
                Err(_) => return,
            };
            st.log.push(format!("metadata {topics:?}"));
            let mut topic_names = topics.clone();
            if topic_names.is_empty() {
                for key in st.records.keys() {
                    if let Some((topic, _)) = key.split_once(':') {
                        if !topic_names.iter().any(|t| t == topic) {
                            topic_names.push(topic.to_string());
                        }
                    }
                }
            }
            let topics = topic_names
                .into_iter()
                .map(|topic| TopicMetadata {
                    error_code: 0,
                    topic,
                    partitions: vec![
                        PartitionMetadata {
                            error_code: 0,
                            partition: 0,
                            leader: 0,
                            replicas: vec![0],
                            isr: vec![0],
                        },
                        PartitionMetadata {
                            error_code: 0,
                            partition: 1,
                            leader: 0,
                            replicas: vec![0],
                            isr: vec![0],
                        },
                    ],
                })
                .collect();
            encode_metadata_response(&MetadataResponse {
                brokers: vec![Broker {
                    node_id: 0,
                    host: broker_addr.ip().to_string(),
                    port: broker_addr.port() as i32,
                }],
                topics,
            })
        }
        (API_LIST_OFFSETS, 0) => {
            let (topic, partition, timestamp) =
                match decode_list_offsets_request_body(&request.body) {
                    Ok(parsed) => parsed,
                    Err(_) => return,
                };
            st.log
                .push(format!("list_offsets {topic}[{partition}] ts={timestamp}"));
            let len = st
                .records
                .get(&format!("{topic}:{partition}"))
                .map(|v| v.len() as i64)
                .unwrap_or(0);
            let offset = if timestamp == -2 {
                0
            } else if timestamp == -1 {
                len
            } else {
                timestamp.min(len)
            };
            encode_list_offsets_response(&topic, partition, 0, &[offset])
        }
        (API_PRODUCE, 3) => {
            let produce = match decode_produce_request_body(&request.body) {
                Ok(produce) => produce,
                Err(_) => return,
            };
            let records = decode_record_batches(&produce.records).unwrap_or_default();
            let header = |range: std::ops::Range<usize>, default: i64| -> i64 {
                if produce.records.len() >= range.end {
                    let bytes: [u8; 8] = produce.records[range].try_into().unwrap();
                    i64::from_be_bytes(bytes)
                } else {
                    default
                }
            };
            let producer_id = header(43..51, -1);
            let producer_epoch = if produce.records.len() >= 53 {
                i16::from_be_bytes(produce.records[51..53].try_into().unwrap()) as i64
            } else {
                -1
            };
            let base_sequence = if produce.records.len() >= 57 {
                i32::from_be_bytes(produce.records[53..57].try_into().unwrap()) as i64
            } else {
                -1
            };
            st.log.push(format!(
                "produce {}[{}] n={} pid={} epoch={} seq={}",
                produce.topic,
                produce.partition,
                records.len(),
                producer_id,
                producer_epoch,
                base_sequence
            ));
            if st.fail_produce > 0 {
                st.fail_produce -= 1;
                let code = st.fail_produce_code;
                encode_produce_response(
                    &produce.topic,
                    produce.partition,
                    code,
                    &ProduceResult {
                        base_offset: -1,
                        log_append_time_ms: -1,
                    },
                )
            } else {
                let key = format!("{}:{}", produce.topic, produce.partition);
                let existing = st.records.entry(key).or_default();
                let base = existing.len() as i64;
                for (idx, mut record) in records.into_iter().enumerate() {
                    record.offset = base + idx as i64;
                    existing.push(record);
                }
                encode_produce_response(
                    &produce.topic,
                    produce.partition,
                    0,
                    &ProduceResult {
                        base_offset: base,
                        log_append_time_ms: -1,
                    },
                )
            }
        }
        (API_FETCH, 4) => {
            let fetch = match decode_fetch_request_body(&request.body) {
                Ok(fetch) => fetch,
                Err(_) => return,
            };
            st.log.push(format!(
                "fetch {}[{}] offset={}",
                fetch.topic, fetch.partition, fetch.offset
            ));
            if st.drop_fetch > 0 {
                st.drop_fetch -= 1;
                st.log.push("dropped_fetch".to_string());
                return;
            }
            let key = format!("{}:{}", fetch.topic, fetch.partition);
            let all = st.records.get(&key).cloned().unwrap_or_default();
            let high_watermark = all.len() as i64;
            let batch_records: Vec<KafkaRecord> = all
                .into_iter()
                .filter(|r| r.offset >= fetch.offset)
                .collect();
            let batch = if batch_records.is_empty() {
                Vec::new()
            } else {
                let base = batch_records[0].offset;
                let min_ts = batch_records.iter().map(|r| r.timestamp).min().unwrap_or(0);
                let max_ts = batch_records.iter().map(|r| r.timestamp).max().unwrap_or(0);
                encode_record_batch(&batch_records, base, -1, -1, -1, min_ts, max_ts)
            };
            encode_fetch_response(&fetch.topic, fetch.partition, 0, high_watermark, &batch)
        }
        _ => return,
    };
    let _ = write_frame(
        stream,
        &encode_response(request.correlation_id, &response_body),
    );
    }
}

// ---------------------------------------------------------------------------
// PostgreSQL tests
// ---------------------------------------------------------------------------

#[test]
fn pg_replication_decoder_malformed_and_copy_frames() {
    assert!(matches!(
        decode_pgoutput_message(&[]),
        Err(ConnectorError::Protocol(_))
    ));
    assert!(matches!(
        decode_pgoutput_message(&[b'I', 0, 0]),
        Err(ConnectorError::Protocol(_))
    ));
    assert!(matches!(
        decode_pgoutput_message(&[b'Z', 0]),
        Err(ConnectorError::Protocol(_))
    ));
    // Truncated Insert tuple
    let mut truncated = vec![b'I'];
    truncated.extend_from_slice(&1u32.to_be_bytes());
    truncated.push(b'N');
    truncated.extend_from_slice(&2u16.to_be_bytes()); // 2 columns, none present
    assert!(matches!(
        decode_pgoutput_message(&truncated),
        Err(ConnectorError::Protocol(_))
    ));
    // Valid Truncate decode
    let msg = decode_pgoutput_message(&pg_truncate(&[7, 8])).unwrap();
    assert_eq!(
        msg,
        PgOutputMessage::Truncate {
            options: 1,
            relation_ids: vec![7, 8],
        }
    );
    // Update with key tuple and Delete decode
    let upd = decode_pgoutput_message(&pg_update(5, Some(&[Some("1")]), &[Some("1"), Some("x")]))
        .unwrap();
    match upd {
        PgOutputMessage::Update {
            relation_id,
            old_tuple,
            new_tuple,
        } => {
            assert_eq!(relation_id, 5);
            let (kind, tuple) = old_tuple.unwrap();
            assert_eq!(kind, PgTupleKind::Key);
            assert_eq!(tuple.fields, vec![PgField::Text("1".into())]);
            assert_eq!(
                new_tuple.fields,
                vec![PgField::Text("1".into()), PgField::Text("x".into())]
            );
        }
        other => panic!("unexpected {other:?}"),
    }
    // CopyData frames: keepalive, xlog, malformed/unknown tags
    let mut ka = vec![b'k'];
    ka.extend_from_slice(&77u64.to_be_bytes());
    ka.extend_from_slice(&0i64.to_be_bytes());
    ka.push(1);
    match decode_copy_data(&ka).unwrap() {
        PgCopyData::Keepalive {
            wal_end,
            reply_requested,
            ..
        } => {
            assert_eq!(wal_end, Lsn(77));
            assert!(reply_requested);
        }
        other => panic!("unexpected {other:?}"),
    }
    match decode_copy_data(&{
        let mut x = vec![b'w'];
        x.extend_from_slice(&1u64.to_be_bytes());
        x.extend_from_slice(&2u64.to_be_bytes());
        x.extend_from_slice(&0i64.to_be_bytes());
        x.extend_from_slice(b"payload");
        x
    })
    .unwrap()
    {
        PgCopyData::XLogData {
            wal_start,
            wal_end,
            data,
            ..
        } => {
            assert_eq!(wal_start, Lsn(1));
            assert_eq!(wal_end, Lsn(2));
            assert_eq!(data, b"payload");
        }
        other => panic!("unexpected {other:?}"),
    }
    assert!(matches!(
        decode_copy_data(&[b'x', 0, 0]),
        Err(ConnectorError::Protocol(_))
    ));
    assert!(matches!(
        decode_copy_data(&[b'w', 0]),
        Err(ConnectorError::Protocol(_))
    ));
    assert_eq!(Lsn::parse("1/A").unwrap(), Lsn(0x1_0000_000A));
    assert_eq!(Lsn::parse("1/A").unwrap().to_string(), "1/A");
}

#[test]
fn pg_replication_flow_auth_keepalive_resume_and_dedupe() {
    let dir = TempDir::new("pg_flow");
    let checkpoint = dir.0.join("pg.checkpoint");
    let server = PgMock::start(|conn_index, stream, log| {
        if pg_handshake(stream, log, true).is_err() {
            return;
        }
        let started = match pg_start_stream(stream, log) {
            Ok(started) => started,
            Err(_) => return,
        };
        if !started {
            return;
        }
        if conn_index < 2 {
            let _ = pg_send_txn_one(stream, log);
        } else {
            let _ = pg_send_txn_two(stream);
        }
    });
    let mut env = SimEnv::new(8101, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "pg_flow").unwrap();
    create_items(&mut engine);
    let mapping = pg_items_mapping();
    let mut source = PgReplicationSource::new(
        PgReplicationConfig::new(server.addr.to_string(), "axion", "axion", "slot1", "pub1")
            .with_password("secret")
            .with_retry(RetryPolicy::new(2, 5, 20))
            .with_timeout(Duration::from_millis(1000)),
    );
    let options = IngestOptions::default();

    let report = source
        .poll(&mut engine, &mapping, &checkpoint, &options)
        .unwrap();
    assert_eq!(report.applied, 4);
    assert_eq!(report.duplicates, 0);
    assert_eq!(report.malformed, 0);
    assert_eq!(
        report.outcomes,
        vec![
            axion_cdc_connectors::ApplyOutcome::Inserted,
            axion_cdc_connectors::ApplyOutcome::Inserted,
            axion_cdc_connectors::ApplyOutcome::Updated,
            axion_cdc_connectors::ApplyOutcome::Deleted,
        ]
    );
    let rows = row_values(&engine);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0],
        vec![Value::Int(1), Value::Text("apple2".into()), Value::Int(6)]
    );
    let saved = SourceCheckpoint::load(&checkpoint).unwrap().unwrap();
    assert_eq!(saved.token, "pg:0/1A0");
    assert_eq!(saved.seen.len(), 4);
    assert!(saved.seen.contains("pg:272:0")); // 0x110
    assert_eq!(source.last_trace().attempts, 1);

    // The first connection was closed by the server after Commit. The next poll hits EOF,
    // reconnects, resends CREATE_REPLICATION_SLOT (duplicate tolerated), and resumes the
    // server-side replay from the checkpointed LSN. Replayed record ids are deduped.
    let report = source
        .poll(&mut engine, &mapping, &checkpoint, &options)
        .unwrap();
    assert_eq!(report.applied, 0);
    assert_eq!(report.duplicates, 4);
    assert_eq!(report.token, "pg:0/1A0");
    assert_eq!(source.last_trace().attempts, 2);
    assert_eq!(source.last_trace().delays, vec![5]);

    let report = source
        .poll(&mut engine, &mapping, &checkpoint, &options)
        .unwrap();
    assert_eq!(report.applied, 1);
    assert_eq!(
        report.outcomes,
        vec![axion_cdc_connectors::ApplyOutcome::Inserted]
    );
    assert_eq!(report.token, "pg:0/220");
    let rows = row_values(&engine);
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[1],
        vec![Value::Int(3), Value::Text("plum".into()), Value::Int(9)]
    );
    let saved = SourceCheckpoint::load(&checkpoint).unwrap().unwrap();
    assert_eq!(saved.token, "pg:0/220");
    assert!(saved.seen.contains("pg:528:0")); // 0x210

    let log = server.log();
    assert!(log
        .iter()
        .any(|l| l.contains("startup user=axion database=axion replication=database")));
    assert_eq!(
        log.iter()
            .filter(|l| l.as_str() == "password=secret")
            .count(),
        3
    );
    assert_eq!(
        log.iter()
            .filter(|l| l.as_str() == "standby_status")
            .count(),
        2
    );
    assert!(log.iter().any(|l| l.contains("LOGICAL 0/0")));
    assert_eq!(
        log.iter().filter(|l| l.contains("LOGICAL 0/1A0")).count(),
        2
    );
}

#[test]
fn pg_replication_malformed_stream_fails_without_retry() {
    let dir = TempDir::new("pg_malformed");
    let checkpoint = dir.0.join("pg.checkpoint");
    let server = PgMock::start(|_idx, stream, log| {
        if pg_handshake(stream, log, false).is_err() {
            return;
        }
        if !matches!(pg_start_stream(stream, log), Ok(true)) {
            return;
        }
        // XLogData containing a truncated pgoutput Insert message.
        let mut bad = vec![b'I'];
        bad.extend_from_slice(&16384u32.to_be_bytes());
        bad.push(b'N');
        bad.extend_from_slice(&1u16.to_be_bytes());
        let _ = pg_send_xlog(stream, 10, 20, &bad);
    });
    let mut env = SimEnv::new(8102, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "pg_malformed").unwrap();
    create_items(&mut engine);
    let mapping = pg_items_mapping();
    let mut source = PgReplicationSource::new(
        PgReplicationConfig::new(server.addr.to_string(), "axion", "axion", "slot1", "pub1")
            .with_retry(RetryPolicy::new(3, 5, 20))
            .with_timeout(Duration::from_millis(1000)),
    );
    let err = source
        .poll(
            &mut engine,
            &mapping,
            &checkpoint,
            &IngestOptions::default(),
        )
        .unwrap_err();
    assert!(matches!(err, ConnectorError::Protocol(_)), "{err:?}");
    assert_eq!(source.last_trace().attempts, 1);
    assert!(!checkpoint.exists());
    let log = server.log();
    assert_eq!(
        log.iter()
            .filter(|l| l.contains("START_REPLICATION"))
            .count(),
        1
    );
}

#[test]
fn pg_replication_retries_connect_and_resumes_from_checkpoint() {
    let dir = TempDir::new("pg_retry");
    let checkpoint = dir.0.join("pg.checkpoint");
    let server = PgMock::start(|idx, stream, log| {
        if idx == 0 {
            // Drop the first connection immediately after accepting (client retries).
            return;
        }
        if pg_handshake(stream, log, false).is_err() {
            return;
        }
        if !matches!(pg_start_stream(stream, log), Ok(true)) {
            return;
        }
        let _ = pg_send_xlog(
            stream,
            0x300,
            0x308,
            &pg_relation(16384, "orders", ITEMS_COLS),
        );
        let _ = pg_send_xlog(stream, 0x308, 0x310, &pg_begin(0x330, 7));
        let _ = pg_send_xlog(
            stream,
            0x310,
            0x318,
            &pg_insert(16384, &[Some("5"), Some("fig"), Some("2")]),
        );
        let _ = pg_send_xlog(stream, 0x318, 0x330, &pg_commit(0x318, 0x330));
    });
    let mut env = SimEnv::new(8103, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "pg_retry").unwrap();
    create_items(&mut engine);
    let mapping = pg_items_mapping();
    let mut source = PgReplicationSource::new(
        PgReplicationConfig::new(server.addr.to_string(), "axion", "axion", "slot1", "pub1")
            .with_retry(RetryPolicy::new(3, 13, 100))
            .with_timeout(Duration::from_millis(1000)),
    );
    let report = source
        .poll(
            &mut engine,
            &mapping,
            &checkpoint,
            &IngestOptions::default(),
        )
        .unwrap();
    assert_eq!(report.applied, 1);
    assert_eq!(report.token, "pg:0/330");
    assert_eq!(source.last_trace().attempts, 2);
    assert_eq!(source.last_trace().delays, vec![13]);
    let rows = row_values(&engine);
    assert_eq!(
        rows[0],
        vec![Value::Int(5), Value::Text("fig".into()), Value::Int(2)]
    );
}

#[test]
fn pg_replication_strict_commit_failure_is_atomic_and_keeps_checkpoint() {
    let dir = TempDir::new("pg_atomic");
    let checkpoint = dir.0.join("pg.checkpoint");
    let server = PgMock::start(|_idx, stream, log| {
        if pg_handshake(stream, log, false).is_err() {
            return;
        }
        if !matches!(pg_start_stream(stream, log), Ok(true)) {
            return;
        }
        let _ = pg_send_xlog(
            stream,
            0x100,
            0x108,
            &pg_relation(16384, "orders", ITEMS_COLS),
        );
        let _ = pg_send_xlog(stream, 0x108, 0x110, &pg_begin(0x140, 9));
        let _ = pg_send_xlog(
            stream,
            0x110,
            0x118,
            &pg_insert(16384, &[Some("1"), Some("apple"), Some("5")]),
        );
        // Missing primary key column -> record error in strict mode.
        let _ = pg_send_xlog(
            stream,
            0x118,
            0x120,
            &pg_insert(16384, &[None, Some("bad"), Some("1")]),
        );
        let _ = pg_send_xlog(stream, 0x120, 0x140, &pg_commit(0x120, 0x140));
    });
    let mut env = SimEnv::new(8110, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "pg_atomic").unwrap();
    create_items(&mut engine);
    engine
        .execute_sql("INSERT INTO items VALUES (99, 'seed', 1);")
        .unwrap();
    let mapping = pg_items_mapping();
    let mut source = PgReplicationSource::new(
        PgReplicationConfig::new(server.addr.to_string(), "axion", "axion", "slot1", "pub1")
            .with_retry(RetryPolicy::new(1, 5, 20))
            .with_timeout(Duration::from_millis(1000)),
    );
    let err = source
        .poll(
            &mut engine,
            &mapping,
            &checkpoint,
            &IngestOptions { strict: true },
        )
        .unwrap_err();
    assert!(
        matches!(err, ConnectorError::MalformedRecord { .. }),
        "{err:?}"
    );
    // First insert of the failed transaction must have been rolled back.
    let rows = row_values(&engine);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0],
        vec![Value::Int(99), Value::Text("seed".into()), Value::Int(1)]
    );
    assert!(!checkpoint.exists());
}

#[test]
fn pg_replication_truncate_clears_mapped_table_and_ignores_other_tables() {
    let dir = TempDir::new("pg_truncate");
    let checkpoint = dir.0.join("pg.checkpoint");
    let server = PgMock::start(|_idx, stream, log| {
        if pg_handshake(stream, log, false).is_err() {
            return;
        }
        if !matches!(pg_start_stream(stream, log), Ok(true)) {
            return;
        }
        let _ = pg_send_xlog(
            stream,
            0x400,
            0x408,
            &pg_relation(16384, "orders", ITEMS_COLS),
        );
        let _ = pg_send_xlog(stream, 0x408, 0x410, &pg_begin(0x430, 12));
        let _ = pg_send_xlog(stream, 0x410, 0x418, &pg_truncate(&[16384]));
        let _ = pg_send_xlog(stream, 0x430, 0x438, &pg_commit(0x430, 0x438));
    });
    let mut env = SimEnv::new(8111, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "pg_truncate").unwrap();
    create_items(&mut engine);
    engine
        .execute_sql(
            "INSERT INTO items VALUES (1, 'a', 1), (2, 'b', 2);
             CREATE TABLE untouched (id INT PRIMARY KEY, v TEXT);
             INSERT INTO untouched VALUES (1, 'keep');",
        )
        .unwrap();
    let mapping = pg_items_mapping();
    let mut source = PgReplicationSource::new(
        PgReplicationConfig::new(server.addr.to_string(), "axion", "axion", "slot1", "pub1")
            .with_retry(RetryPolicy::new(1, 5, 20))
            .with_timeout(Duration::from_millis(1000)),
    );
    let report = source
        .poll(
            &mut engine,
            &mapping,
            &checkpoint,
            &IngestOptions::default(),
        )
        .unwrap();
    assert_eq!(report.applied, 0);
    assert_eq!(report.token, "pg:0/438");
    assert!(row_values(&engine).is_empty());
    assert_eq!(engine.scan_table("untouched").unwrap().len(), 1);
    assert_eq!(
        SourceCheckpoint::load(&checkpoint).unwrap().unwrap().token,
        "pg:0/438"
    );
}

#[test]
fn pg_replication_rejects_oversized_transaction_and_discards_buffer() {
    let dir = TempDir::new("pg_oversize");
    let checkpoint = dir.0.join("pg.checkpoint");
    let server = PgMock::start(|_idx, stream, log| {
        if pg_handshake(stream, log, false).is_err() {
            return;
        }
        if !matches!(pg_start_stream(stream, log), Ok(true)) {
            return;
        }
        let _ = pg_send_xlog(
            stream,
            0x500,
            0x508,
            &pg_relation(16384, "orders", ITEMS_COLS),
        );
        let _ = pg_send_xlog(stream, 0x508, 0x510, &pg_begin(0x540, 13));
        let _ = pg_send_xlog(
            stream,
            0x510,
            0x518,
            &pg_insert(16384, &[Some("1"), Some("apple"), Some("5")]),
        );
        let _ = pg_send_xlog(stream, 0x518, 0x540, &pg_commit(0x518, 0x540));
    });
    let mut env = SimEnv::new(8112, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "pg_oversize").unwrap();
    create_items(&mut engine);
    let mapping = pg_items_mapping();
    let mut source = PgReplicationSource::new(
        PgReplicationConfig::new(server.addr.to_string(), "axion", "axion", "slot1", "pub1")
            .with_max_transaction_bytes(32)
            .with_retry(RetryPolicy::new(3, 5, 20))
            .with_timeout(Duration::from_millis(1000)),
    );
    let err = source
        .poll(
            &mut engine,
            &mapping,
            &checkpoint,
            &IngestOptions::default(),
        )
        .unwrap_err();
    assert!(matches!(err, ConnectorError::Protocol(_)), "{err:?}");
    assert!(
        err.to_string().contains("exceeds configured limit"),
        "{err}"
    );
    assert_eq!(source.last_trace().attempts, 1);
    assert!(row_values(&engine).is_empty());
    assert!(!checkpoint.exists());
}

// ---------------------------------------------------------------------------
// Kafka tests
// ---------------------------------------------------------------------------

#[test]
fn kafka_wire_api_versions_metadata_and_malformed_frames() {
    let broker = KafkaMock::start();
    let mut client = KafkaClient::new(
        KafkaClientConfig::new(broker.addr.to_string())
            .with_client_id("test-client")
            .with_retry(RetryPolicy::new(2, 5, 10)),
    );
    let versions = client.api_versions().unwrap();
    assert_eq!(versions.error_code, 0);
    assert!(versions
        .versions
        .iter()
        .any(|v| v.api_key == API_FETCH && v.max_version >= 4));
    assert!(versions
        .versions
        .iter()
        .any(|v| v.api_key == API_PRODUCE && v.max_version >= 3));
    let meta = client.metadata(Some(&["items".to_string()])).unwrap();
    assert_eq!(meta.brokers.len(), 1);
    assert_eq!(meta.brokers[0].port as u16, broker.addr.port());
    assert_eq!(meta.topics[0].topic, "items");
    assert_eq!(meta.topics[0].partitions.len(), 2);
    assert_eq!(meta.topics[0].partitions[0].leader, 0);
    assert_eq!(client.last_trace().attempts, 1);

    // Request/response framing round-trip.
    let payload = encode_request(API_METADATA, 0, 42, "cid", &[1, 2, 3]);
    let req = decode_request(&payload).unwrap();
    assert_eq!(req.api_key, API_METADATA);
    assert_eq!(req.correlation_id, 42);
    assert_eq!(req.client_id, "cid");
    assert_eq!(req.body, vec![1, 2, 3]);
    let resp = encode_response(42, b"body");
    let (corr, body) = decode_response(&resp).unwrap();
    assert_eq!(corr, 42);
    assert_eq!(body, b"body");

    // Record batch round-trip and CRC/malformed batch rejection.
    let records = vec![
        KafkaRecord {
            offset: 0,
            timestamp: 10,
            key: Some(b"k".to_vec()),
            value: Some(b"v".to_vec()),
            headers: vec![("h".into(), b"1".to_vec())],
        },
        KafkaRecord {
            offset: 1,
            timestamp: 12,
            key: None,
            value: None,
            headers: Vec::new(),
        },
    ];
    let mut batch = encode_record_batch(&records, 7, 9, 1, 3, 10, 12);
    let decoded = decode_record_batches(&batch).unwrap();
    assert_eq!(decoded.len(), 2);
    assert_eq!(decoded[0].offset, 7);
    assert_eq!(decoded[1].offset, 8);
    assert_eq!(decoded[0].key, records[0].key);
    assert_eq!(decoded[0].value, records[0].value);
    assert_eq!(decoded[0].headers, records[0].headers);
    assert_eq!(decoded[1].value, None);
    assert_eq!(decoded[1].timestamp, 12);
    let last = batch.len() - 2;
    batch[last] ^= 0xFF;
    assert!(matches!(
        decode_record_batches(&batch),
        Err(ConnectorError::Protocol(_))
    ));
    assert!(matches!(
        decode_record_batches(&[0u8; 10]),
        Err(ConnectorError::Protocol(_))
    ));
    let short = encode_record_batch(&records[..1], 0, -1, -1, -1, 10, 10);
    assert!(matches!(
        decode_record_batches(&short[..short.len() - 3]),
        Err(ConnectorError::Protocol(_))
    ));
}

#[test]
fn kafka_source_resume_retry_dedupe_strict_and_tombstone() {
    let dir = TempDir::new("kafka_source");
    let checkpoint = dir.0.join("kafka.checkpoint");
    let broker = KafkaMock::start();
    let push = |value: Option<&str>| {
        broker.push_record("items", 1, value.map(str::as_bytes));
    };
    push(Some(
        r#"{"op":"upsert","data":{"id":1,"name":"apple","qty":5}}"#,
    ));
    push(Some("not json"));
    push(Some(
        r#"{"op":"upsert","data":{"id":2,"name":"pear","qty":7}}"#,
    ));
    push(None); // tombstone
    push(Some(r#"{"op":"delete","key":{"id":1}}"#));

    let mut env = SimEnv::new(8201, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "kafka_source").unwrap();
    create_items(&mut engine);
    let mapping = SourceMapping::new("items");
    let config = KafkaSourceConfig::new(broker.addr.to_string(), "items", 1)
        .with_start_offset(KafkaStartOffset::Earliest)
        .with_retry(RetryPolicy::new(3, 7, 20))
        .with_timeout(Duration::from_millis(1000));
    let mut source = KafkaSource::new(config.clone());
    let report = source
        .poll(
            &mut engine,
            &mapping,
            &checkpoint,
            &IngestOptions::default(),
        )
        .unwrap();
    assert_eq!(report.applied, 3);
    assert_eq!(report.malformed, 1);
    assert_eq!(report.token, "kafka:items:1:5");
    assert_eq!(
        report.outcomes,
        vec![
            axion_cdc_connectors::ApplyOutcome::Inserted,
            axion_cdc_connectors::ApplyOutcome::Inserted,
            axion_cdc_connectors::ApplyOutcome::Deleted,
        ]
    );
    let rows = row_values(&engine);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0],
        vec![Value::Int(2), Value::Text("pear".into()), Value::Int(7)]
    );
    let saved = SourceCheckpoint::load(&checkpoint).unwrap().unwrap();
    assert_eq!(saved.token, "kafka:items:1:5");
    assert!(saved.seen.contains("kafka:items:1:0"));
    assert!(saved.seen.contains("kafka:items:1:2"));
    assert!(saved.seen.contains("kafka:items:1:4"));
    assert!(!saved.seen.contains("kafka:items:1:1"));
    assert!(!saved.seen.contains("kafka:items:1:3"));
    let log = broker.log();
    assert!(log
        .iter()
        .any(|l| l.contains("list_offsets items[1] ts=-2")));
    assert!(log.iter().any(|l| l.contains("fetch items[1] offset=0")));

    // New source instance resumes from the persisted offset; the broker drops the first fetch
    // response once to exercise transport retry/backoff.
    push(Some(
        r#"{"op":"upsert","data":{"id":3,"name":"plum","qty":9}}"#,
    ));
    broker.set_drop_fetch(1);
    let mut source2 = KafkaSource::new(config.clone());
    let report = source2
        .poll(
            &mut engine,
            &mapping,
            &checkpoint,
            &IngestOptions::default(),
        )
        .unwrap();
    assert_eq!(report.applied, 1);
    assert_eq!(report.token, "kafka:items:1:6");
    assert_eq!(source2.last_trace().attempts, 2);
    assert_eq!(source2.last_trace().delays, vec![7]);
    let log = broker.log();
    assert!(log.iter().any(|l| l == "dropped_fetch"));
    assert!(log.iter().any(|l| l.contains("fetch items[1] offset=5")));

    // Rewind only the offset token while keeping the dedupe set: replayed offset 5 is skipped
    // and the newly appended offset 6 is applied.
    let mut checkpoint_state = SourceCheckpoint::load(&checkpoint).unwrap().unwrap();
    checkpoint_state.token = "kafka:items:1:5".to_string();
    checkpoint_state.save(&checkpoint).unwrap();
    push(Some(
        r#"{"op":"upsert","data":{"id":4,"name":"kiwi","qty":1}}"#,
    ));
    let mut source3 = KafkaSource::new(config.clone());
    let report = source3
        .poll(
            &mut engine,
            &mapping,
            &checkpoint,
            &IngestOptions::default(),
        )
        .unwrap();
    assert_eq!(report.duplicates, 1);
    assert_eq!(report.applied, 1);
    assert_eq!(report.token, "kafka:items:1:7");
    assert_eq!(row_values(&engine).len(), 3);

    // Strict mode leaves the malformed record unconsumed at its offset.
    push(Some("{broken"));
    let strict = IngestOptions { strict: true };
    let err = source3
        .poll(&mut engine, &mapping, &checkpoint, &strict)
        .unwrap_err();
    assert!(matches!(err, ConnectorError::MalformedRecord { .. }));
    assert_eq!(
        SourceCheckpoint::load(&checkpoint).unwrap().unwrap().token,
        "kafka:items:1:7"
    );
    let report = source3
        .poll(
            &mut engine,
            &mapping,
            &checkpoint,
            &IngestOptions::default(),
        )
        .unwrap();
    assert_eq!(report.malformed, 1);
    assert_eq!(report.applied, 0);
    assert_eq!(report.token, "kafka:items:1:8");

    // Checkpoint from a different partition is rejected.
    let bad_checkpoint = dir.0.join("bad_partition.checkpoint");
    SourceCheckpoint::new("kafka:items:0:4")
        .save(&bad_checkpoint)
        .unwrap();
    let mut other_config = config;
    other_config.partition = 1;
    let mut other = KafkaSource::new(other_config);
    let err = other
        .poll(
            &mut engine,
            &mapping,
            &bad_checkpoint,
            &IngestOptions::default(),
        )
        .unwrap_err();
    assert!(matches!(err, ConnectorError::Config(_)));
}

#[test]
fn kafka_sink_dispatcher_producer_retry_idempotence_and_errors() {
    let dir = TempDir::new("kafka_sink");
    let checkpoint = dir.0.join("dispatch.checkpoint");
    let broker = KafkaMock::start();
    broker.push_record("changes", 0, Some(b"existing"));
    let mut env = SimEnv::new(8202, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "kafka_sink").unwrap();
    create_items(&mut engine);
    engine
        .execute_sql("INSERT INTO items VALUES (1, 'a', 1), (2, 'b', 2);")
        .unwrap();

    // Fail the first two Produce attempts with retriable REQUEST_TIMED_OUT.
    broker.set_fail_produce(2, ERROR_REQUEST_TIMED_OUT);
    let client = KafkaClient::new(
        KafkaClientConfig::new(broker.addr.to_string())
            .with_retry(RetryPolicy::new(4, 10, 100))
            .with_timeout(Duration::from_millis(1000)),
    );
    let producer = KafkaProducer::new(client).with_producer_id(77, 2);
    let mut sink = KafkaSink::from_producer(producer, "changes", 0).with_timestamp_ms(1234);
    let mut dispatcher = SinkDispatcher::open(&checkpoint, Some("items")).unwrap();
    let report = dispatcher.run_once(&engine, &mut sink).unwrap();
    assert_eq!(report.delivered, 2);
    assert_eq!(report.cursor_after, 2);
    assert_eq!(sink.last_trace().attempts, 3);
    assert_eq!(sink.last_trace().delays, vec![10, 20]);
    assert_eq!(
        axion_cdc_connectors::load_cursor(&checkpoint).unwrap(),
        Some(2)
    );
    assert_eq!(sink.producer().next_sequence("changes", 0), Some(2));

    let log = broker.log();
    let produce_lines: Vec<&String> = log.iter().filter(|l| l.starts_with("produce ")).collect();
    assert_eq!(produce_lines.len(), 3);
    assert!(produce_lines
        .iter()
        .all(|l| l.contains("produce changes[0] n=2 pid=77 epoch=2 seq=0")));
    let stored = broker.records("changes", 0);
    assert_eq!(stored.len(), 3);
    assert_eq!(stored[0].value.as_deref(), Some(b"existing".as_slice()));
    let first_event =
        parse_json_value(std::str::from_utf8(stored[1].value.as_deref().unwrap()).unwrap());
    let second_event =
        parse_json_value(std::str::from_utf8(stored[2].value.as_deref().unwrap()).unwrap());
    let first_obj = first_event.as_object().unwrap();
    let second_obj = second_event.as_object().unwrap();
    assert!(matches!(
        first_obj.get("seq"),
        Some(axion_cdc_connectors::JsonValue::Int(1))
    ));
    assert!(matches!(
        second_obj.get("seq"),
        Some(axion_cdc_connectors::JsonValue::Int(2))
    ));
    assert!(!stored[1].key.as_ref().unwrap().is_empty());

    // Next batch advances the idempotent producer sequence to 2.
    engine
        .execute_sql("INSERT INTO items VALUES (3, 'c', 3);")
        .unwrap();
    let report = dispatcher.run_once(&engine, &mut sink).unwrap();
    assert_eq!(report.delivered, 1);
    assert_eq!(sink.producer().next_sequence("changes", 0), Some(3));
    let log = broker.log();
    let last_produce = log
        .iter()
        .rev()
        .find(|l| l.starts_with("produce "))
        .unwrap();
    assert!(last_produce.contains("seq=2"), "{last_produce}");
    let stored = broker.records("changes", 0);
    assert_eq!(stored.len(), 4);
    assert_eq!(stored[3].offset, 3);

    // Non-retriable broker error fails immediately without retry.
    broker.set_fail_produce(1, 10);
    let events = engine.changes_since(None, None, None).unwrap().events;
    let err = sink.emit_events(&events[..1]).unwrap_err();
    assert!(matches!(err, ConnectorError::Broker { code: 10, .. }));
    assert_eq!(sink.last_trace().attempts, 1);
    assert!(sink.last_trace().delays.is_empty());

    // ChangeSink trait path also delivers events.
    let before = broker.records("changes", 0).len();
    engine
        .execute_sql("INSERT INTO items VALUES (4, 'd', 4);")
        .unwrap();
    let events = engine.changes_since(None, None, None).unwrap().events;
    sink.emit(&events[events.len() - 1..]).unwrap();
    assert_eq!(broker.records("changes", 0).len(), before + 1);
}

fn parse_json_value(text: &str) -> axion_cdc_connectors::JsonValue {
    axion_cdc_connectors::parse_json(text).unwrap()
}
