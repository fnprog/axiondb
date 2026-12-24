use std::collections::BTreeMap;
use std::io::{self, Cursor, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use axion_cdc_connectors::auth::postgres_md5_password;
use axion_cdc_connectors::kafka_protocol::*;
use axion_cdc_connectors::tls::ReadWrite;
use axion_cdc_connectors::{
    ConnectorError, IngestOptions, KafkaClient, KafkaClientConfig, KafkaProducer,
    KafkaSaslMechanism, KafkaSource, KafkaSourceConfig, KafkaStartOffset, PgReplicationConfig,
    PgReplicationSource, RetryPolicy, SourceMapping, TlsClientConfig,
};
use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{TableEngine, Value};
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use ring::{digest, hmac, pbkdf2};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ServerConfig, ServerConnection, StreamOwned};

const SERVER_CERT: &[u8] = include_bytes!("fixtures/server_cert.pem");
const SERVER_KEY: &[u8] = include_bytes!("fixtures/server_key.pem");
const CA_CERT: &[u8] = include_bytes!("fixtures/ca_cert.pem");

static NEXT_DIR: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "axion_cdc_security_{}_{}_{}",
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

#[allow(deprecated)]
fn server_tls_config() -> Arc<ServerConfig> {
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut &SERVER_CERT[..])
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut &SERVER_KEY[..])
        .unwrap()
        .unwrap();
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
    Arc::new(config)
}

fn accept_tls_stream(tcp: TcpStream, config: Arc<ServerConfig>) -> io::Result<Box<dyn ReadWrite>> {
    let conn = ServerConnection::new(config)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    let mut stream = StreamOwned::new(conn, tcp);
    while stream.conn.is_handshaking() {
        stream.conn.complete_io(&mut stream.sock)?;
    }
    Ok(Box::new(stream))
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
// Minimal server-side SCRAM-SHA-256 test helper
// ---------------------------------------------------------------------------

fn sha256(data: &[u8]) -> [u8; 32] {
    let d = digest::digest(&digest::SHA256, data);
    let mut out = [0u8; 32];
    out.copy_from_slice(d.as_ref());
    out
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let k = hmac::Key::new(hmac::HMAC_SHA256, key);
    let tag = hmac::sign(&k, data);
    let mut out = [0u8; 32];
    out.copy_from_slice(tag.as_ref());
    out
}

fn pbkdf2_sha256(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
    let mut out = [0u8; 32];
    pbkdf2::derive(
        pbkdf2::PBKDF2_HMAC_SHA256,
        std::num::NonZeroU32::new(iterations).unwrap(),
        salt,
        password,
        &mut out,
    );
    out
}

fn scram_attr<'a>(msg: &'a str, name: &str) -> Option<&'a str> {
    msg.split(',')
        .find_map(|part| part.strip_prefix(&format!("{name}=")))
}

struct TestScramServer {
    client_first_bare: String,
    server_first: String,
    combined_nonce: String,
    stored_key: [u8; 32],
    server_key: [u8; 32],
}

fn test_scram_challenge(
    client_first: &str,
    password: &str,
    expected_user: &str,
) -> Result<(String, TestScramServer), String> {
    let bare = client_first
        .strip_prefix("n,,")
        .ok_or_else(|| "bad gs2".to_string())?;
    let user = scram_attr(bare, "n").ok_or_else(|| "missing user".to_string())?;
    if user != expected_user {
        return Err("user mismatch".into());
    }
    let client_nonce = scram_attr(bare, "r").ok_or_else(|| "missing nonce".to_string())?;
    let combined_nonce = format!("{client_nonce}serverNonce");
    let salt = b"0123456789abcdef";
    let iterations = 4096u32;
    let server_first = format!(
        "r={combined_nonce},s={},i={iterations}",
        STANDARD.encode(salt)
    );
    let salted = pbkdf2_sha256(password.as_bytes(), salt, iterations);
    let client_key = hmac_sha256(&salted, b"Client Key");
    let stored_key = sha256(&client_key);
    let server_key = hmac_sha256(&salted, b"Server Key");
    Ok((
        server_first.clone(),
        TestScramServer {
            client_first_bare: bare.to_string(),
            server_first,
            combined_nonce,
            stored_key,
            server_key,
        },
    ))
}

impl TestScramServer {
    fn finish(&self, client_final: &str) -> Result<String, String> {
        let proof_pos = client_final.rfind(",p=").ok_or("missing proof")?;
        let proof_b64 = &client_final[proof_pos + 3..];
        let without_proof = &client_final[..proof_pos];
        if scram_attr(without_proof, "r") != Some(self.combined_nonce.as_str()) {
            return Err("nonce mismatch".into());
        }
        let proof = STANDARD.decode(proof_b64).map_err(|_| "bad proof b64")?;
        if proof.len() != 32 {
            return Err("bad proof len".into());
        }
        let auth_message = format!(
            "{},{},{}",
            self.client_first_bare, self.server_first, without_proof
        );
        let client_sig = hmac_sha256(&self.stored_key, auth_message.as_bytes());
        let mut recovered = [0u8; 32];
        for i in 0..32 {
            recovered[i] = proof[i] ^ client_sig[i];
        }
        if sha256(&recovered) != self.stored_key {
            return Err("proof mismatch".into());
        }
        let server_sig = hmac_sha256(&self.server_key, auth_message.as_bytes());
        Ok(format!("v={}", STANDARD.encode(server_sig)))
    }
}

// ---------------------------------------------------------------------------
// PostgreSQL mock helpers
// ---------------------------------------------------------------------------

fn pg_write_frame<W: Write + ?Sized>(stream: &mut W, tag: u8, body: &[u8]) -> io::Result<()> {
    stream.write_all(&[tag])?;
    stream.write_all(&((body.len() + 4) as i32).to_be_bytes())?;
    stream.write_all(body)?;
    stream.flush()
}

fn pg_read_frame<R: Read + ?Sized>(stream: &mut R) -> io::Result<(u8, Vec<u8>)> {
    let mut tag = [0u8; 1];
    stream.read_exact(&mut tag)?;
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;
    let len = i32::from_be_bytes(len_buf);
    let mut body = vec![0u8; (len - 4) as usize];
    stream.read_exact(&mut body)?;
    Ok((tag[0], body))
}

fn pg_read_startup_raw<R: Read + ?Sized>(stream: &mut R) -> io::Result<(i32, Vec<u8>)> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;
    let len = i32::from_be_bytes(len_buf);
    let mut payload = vec![0u8; (len - 4) as usize];
    stream.read_exact(&mut payload)?;
    let code = i32::from_be_bytes(payload[0..4].try_into().unwrap());
    Ok((code, payload[4..].to_vec()))
}

fn pg_cstr(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes)
        .trim_end_matches('\0')
        .to_string()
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
        out.push(1);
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

fn pg_send_xlog<W: Write + ?Sized>(
    stream: &mut W,
    wal_start: u64,
    wal_end: u64,
    msg: &[u8],
) -> io::Result<()> {
    let mut payload = vec![b'w'];
    payload.extend_from_slice(&wal_start.to_be_bytes());
    payload.extend_from_slice(&wal_end.to_be_bytes());
    payload.extend_from_slice(&0i64.to_be_bytes());
    payload.extend_from_slice(msg);
    pg_write_frame(stream, b'd', &payload)
}

fn pg_send_committed_insert<W: Write + ?Sized>(stream: &mut W) -> io::Result<()> {
    let cols = [("item_id", 23), ("item_name", 25), ("amount", 23)];
    pg_send_xlog(stream, 0x100, 0x108, &pg_relation(16384, "orders", &cols))?;
    pg_send_xlog(stream, 0x108, 0x110, &pg_begin(0x130, 5))?;
    pg_send_xlog(
        stream,
        0x110,
        0x118,
        &pg_insert(16384, &[Some("1"), Some("apple"), Some("5")]),
    )?;
    pg_send_xlog(stream, 0x118, 0x130, &pg_commit(0x118, 0x130))
}

fn pg_stream_queries<R: Read + Write + ?Sized>(stream: &mut R) -> io::Result<()> {
    loop {
        let (tag, body) = pg_read_frame(stream)?;
        match tag {
            b'Q' => {
                let query = pg_cstr(&body);
                if query.starts_with("CREATE_REPLICATION_SLOT") {
                    let mut err = Vec::new();
                    err.push(b'S');
                    err.extend_from_slice(b"ERROR\0");
                    err.push(b'C');
                    err.extend_from_slice(b"42710");
                    err.push(0);
                    err.push(b'M');
                    err.extend_from_slice(b"already exists");
                    err.push(0);
                    err.push(0);
                    pg_write_frame(stream, b'E', &err)?;
                    pg_write_frame(stream, b'Z', b"I")?;
                } else if query.starts_with("START_REPLICATION") {
                    pg_write_frame(stream, b'W', &[0, 0, 0])?;
                    return Ok(());
                } else {
                    pg_write_frame(stream, b'C', b"OK\0")?;
                    pg_write_frame(stream, b'Z', b"I")?;
                }
            }
            b'X' => return Ok(()),
            _ => {}
        }
    }
}

fn pg_send_auth_ok<R: Write + ?Sized>(stream: &mut R) -> io::Result<()> {
    let mut ok = Vec::new();
    ok.extend_from_slice(&0i32.to_be_bytes());
    pg_write_frame(stream, b'R', &ok)?;
    let mut ps = Vec::new();
    ps.extend_from_slice(b"server_version\0");
    ps.extend_from_slice(b"16.0\0");
    pg_write_frame(stream, b'S', &ps)?;
    pg_write_frame(stream, b'Z', b"I")
}

fn pg_startup_params(bytes: &[u8]) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let mut cur = bytes;
    while !cur.is_empty() && cur[0] != 0 {
        let end = cur.iter().position(|&b| b == 0).unwrap();
        let key = String::from_utf8_lossy(&cur[..end]).to_string();
        cur = &cur[end + 1..];
        let end = cur.iter().position(|&b| b == 0).unwrap();
        let val = String::from_utf8_lossy(&cur[..end]).to_string();
        cur = &cur[end + 1..];
        out.insert(key, val);
    }
    out
}

// ---------------------------------------------------------------------------
// PostgreSQL auth/TLS tests
// ---------------------------------------------------------------------------

#[test]
fn pg_tls_scram_sha_256_replication_and_tls_verification() {
    let dir = TempDir::new("pg_tls_scram");
    let checkpoint = dir.0.join("pg.checkpoint");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let log = Arc::new(Mutex::new(Vec::<String>::new()));
    let log_thread = log.clone();
    let handle = thread::spawn(move || {
        let (mut raw, _) = listener.accept().unwrap();
        raw.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        let (code, _) = pg_read_startup_raw(&mut raw).unwrap();
        assert_eq!(code, 80_877_103);
        raw.write_all(b"S").unwrap();
        raw.flush().unwrap();
        let mut stream = accept_tls_stream(raw, server_tls_config()).unwrap();
        let (code, params) = pg_read_startup_raw(stream.as_mut()).unwrap();
        assert_eq!(code, 196_608);
        let params = pg_startup_params(&params);
        log_thread
            .lock()
            .unwrap()
            .push(format!("tls_startup user={}", params.get("user").unwrap()));
        // AuthenticationSASL: SCRAM-SHA-256
        let mut body = 10i32.to_be_bytes().to_vec();
        body.extend_from_slice(b"SCRAM-SHA-256\0\0");
        pg_write_frame(stream.as_mut(), b'R', &body).unwrap();
        let (tag, body) = pg_read_frame(stream.as_mut()).unwrap();
        assert_eq!(tag, b'p');
        let nul = body.iter().position(|&b| b == 0).unwrap();
        assert_eq!(&body[..nul], b"SCRAM-SHA-256");
        let len = i32::from_be_bytes(body[nul + 1..nul + 5].try_into().unwrap());
        let client_first = std::str::from_utf8(&body[nul + 5..nul + 5 + len as usize]).unwrap();
        let (server_first, scram) =
            test_scram_challenge(client_first, "scram-secret", "axion").unwrap();
        let mut body = 11i32.to_be_bytes().to_vec();
        body.extend_from_slice(server_first.as_bytes());
        pg_write_frame(stream.as_mut(), b'R', &body).unwrap();
        let (tag, body) = pg_read_frame(stream.as_mut()).unwrap();
        assert_eq!(tag, b'p');
        let client_final = std::str::from_utf8(&body).unwrap();
        let server_final = scram.finish(client_final).unwrap();
        let mut body = 12i32.to_be_bytes().to_vec();
        body.extend_from_slice(server_final.as_bytes());
        pg_write_frame(stream.as_mut(), b'R', &body).unwrap();
        pg_send_auth_ok(stream.as_mut()).unwrap();
        pg_stream_queries(stream.as_mut()).unwrap();
        pg_send_committed_insert(stream.as_mut()).unwrap();
        log_thread.lock().unwrap().push("scram_ok".to_string());
        let _ = stream.flush();
    });
    let mut env = SimEnv::new(8120, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "pg_tls_scram").unwrap();
    create_items(&mut engine);
    let mapping = SourceMapping::new("orders")
        .with_table("orders", "items")
        .with_column("item_id", "id")
        .with_column("item_name", "name")
        .with_column("amount", "qty");
    let config = PgReplicationConfig::new(addr.to_string(), "axion", "axion", "slot1", "pub1")
        .with_password("scram-secret")
        .with_tls(
            TlsClientConfig::new()
                .with_ca_pem(CA_CERT)
                .with_server_name("localhost"),
        )
        .with_retry(RetryPolicy::new(1, 5, 20))
        .with_timeout(Duration::from_millis(1000));
    let mut source = PgReplicationSource::new(config.clone());
    let report = source
        .poll(
            &mut engine,
            &mapping,
            &checkpoint,
            &IngestOptions::default(),
        )
        .unwrap();
    assert_eq!(report.applied, 1);
    assert_eq!(report.token, "pg:0/130");
    assert_eq!(
        row_values(&engine)[0],
        vec![Value::Int(1), Value::Text("apple".into()), Value::Int(5)]
    );
    assert!(log.lock().unwrap().iter().any(|l| l == "scram_ok"));
    handle.join().unwrap();

    // Verification failure with an untrusted CA / wrong name fails before authentication.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let bad_addr = listener.local_addr().unwrap();
    let bad_handle = thread::spawn(move || {
        if let Ok((mut raw, _)) = listener.accept() {
            let _ = pg_read_startup_raw(&mut raw);
            let _ = raw.write_all(b"S");
            let _ = raw.flush();
            let _ = accept_tls_stream(raw, server_tls_config());
        }
    });
    let bad_checkpoint = dir.0.join("bad.checkpoint");
    let mut bad_source = PgReplicationSource::new(
        PgReplicationConfig::new(bad_addr.to_string(), "axion", "axion", "slot1", "pub1")
            .with_password("scram-secret")
            .with_tls(
                TlsClientConfig::new()
                    .with_ca_pem(CA_CERT)
                    .with_server_name("wrong.example"),
            )
            .with_retry(RetryPolicy::new(1, 5, 20))
            .with_timeout(Duration::from_millis(500)),
    );
    let err = bad_source
        .poll(
            &mut engine,
            &mapping,
            &bad_checkpoint,
            &IngestOptions::default(),
        )
        .unwrap_err();
    assert!(
        matches!(err, ConnectorError::Protocol(_) | ConnectorError::Io(_)),
        "{err:?}"
    );
    assert!(!bad_checkpoint.exists());
    let _ = bad_handle.join();
}

#[test]
fn pg_md5_auth_and_insecure_tls_test_hook() {
    let dir = TempDir::new("pg_md5");
    let checkpoint = dir.0.join("pg.checkpoint");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let log = Arc::new(Mutex::new(Vec::<String>::new()));
    let log_thread = log.clone();
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        // SSLRequest -> N (plain connection).
        let (code, _) = pg_read_startup_raw(&mut stream).unwrap();
        assert_eq!(code, 80_877_103);
        stream.write_all(b"N").unwrap();
        let (code, _) = pg_read_startup_raw(&mut stream).unwrap();
        assert_eq!(code, 196_608);
        let salt = [1u8, 2, 3, 4];
        let mut body = 5i32.to_be_bytes().to_vec();
        body.extend_from_slice(&salt);
        pg_write_frame(&mut stream, b'R', &body).unwrap();
        let (tag, body) = pg_read_frame(&mut stream).unwrap();
        assert_eq!(tag, b'p');
        let expected = postgres_md5_password("axion", "md5secret", &salt);
        assert_eq!(pg_cstr(&body), expected);
        log_thread.lock().unwrap().push("md5_ok".to_string());
        pg_send_auth_ok(&mut stream).unwrap();
        pg_stream_queries(&mut stream).unwrap();
        pg_send_committed_insert(&mut stream).unwrap();
    });
    let mut engine =
        TableEngine::open(&mut SimEnv::new(8121, FaultConfig::lossless()), "pg_md5").unwrap();
    create_items(&mut engine);
    let mapping = SourceMapping::new("orders")
        .with_table("orders", "items")
        .with_column("item_id", "id")
        .with_column("item_name", "name")
        .with_column("amount", "qty");
    let mut source = PgReplicationSource::new(
        PgReplicationConfig::new(addr.to_string(), "axion", "axion", "slot1", "pub1")
            .with_password("md5secret")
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
    assert_eq!(report.applied, 1);
    assert_eq!(log.lock().unwrap().as_slice(), ["md5_ok"]);
    handle.join().unwrap();

    // Insecure TLS test hook accepts the test certificate without a CA.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let tls_addr = listener.local_addr().unwrap();
    let tls_handle = thread::spawn(move || {
        let (mut raw, _) = listener.accept().unwrap();
        let (code, _) = pg_read_startup_raw(&mut raw).unwrap();
        assert_eq!(code, 80_877_103);
        raw.write_all(b"S").unwrap();
        raw.flush().unwrap();
        let mut stream = accept_tls_stream(raw, server_tls_config()).unwrap();
        let (code, _) = pg_read_startup_raw(stream.as_mut()).unwrap();
        assert_eq!(code, 196_608);
        pg_send_auth_ok(stream.as_mut()).unwrap();
        pg_stream_queries(stream.as_mut()).unwrap();
        pg_send_committed_insert(stream.as_mut()).unwrap();
        let _ = stream.flush();
    });
    let checkpoint2 = dir.0.join("pg2.checkpoint");
    let mut engine2 = TableEngine::open(
        &mut SimEnv::new(8122, FaultConfig::lossless()),
        "pg_insecure",
    )
    .unwrap();
    create_items(&mut engine2);
    let mut source2 = PgReplicationSource::new(
        PgReplicationConfig::new(tls_addr.to_string(), "axion", "axion", "slot1", "pub1")
            .with_tls(TlsClientConfig::new().with_insecure_skip_verify(true))
            .with_retry(RetryPolicy::new(1, 5, 20))
            .with_timeout(Duration::from_millis(1000)),
    );
    let report = source2
        .poll(
            &mut engine2,
            &mapping,
            &checkpoint2,
            &IngestOptions::default(),
        )
        .unwrap();
    assert_eq!(report.applied, 1);
    tls_handle.join().unwrap();
}

// ---------------------------------------------------------------------------
// Kafka TLS/SASL mock
// ---------------------------------------------------------------------------

#[derive(Default)]
struct KafkaSecMockState {
    log: Vec<String>,
    fetch_records: Vec<KafkaRecord>,
}

struct KafkaSecMock {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    state: Arc<Mutex<KafkaSecMockState>>,
    handle: Option<JoinHandle<()>>,
}

impl KafkaSecMock {
    fn start(tls: bool, sasl: Option<(KafkaSaslMechanism, &'static str)>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_thread = stop.clone();
        let state = Arc::new(Mutex::new(KafkaSecMockState::default()));
        let state_thread = state.clone();
        let tls_config = if tls { Some(server_tls_config()) } else { None };
        let handle = thread::spawn(move || {
            while !stop_thread.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((tcp, _)) => {
                        let _ = tcp.set_read_timeout(Some(Duration::from_secs(3)));
                        let _ = tcp.set_write_timeout(Some(Duration::from_secs(3)));
                        let state = state_thread.clone();
                        let tls_config = tls_config.clone();
                        let sasl = sasl;
                        let addr = addr;
                        thread::spawn(move || {
                            let stream: Box<dyn ReadWrite> = match tls_config {
                                Some(cfg) => match accept_tls_stream(tcp, cfg) {
                                    Ok(s) => s,
                                    Err(_) => return,
                                },
                                None => Box::new(tcp),
                            };
                            kafka_sec_conn(stream, addr, sasl, state);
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

    fn push_record(&self, value: &str) {
        let mut state = self.state.lock().unwrap();
        let offset = state.fetch_records.len() as i64;
        state.fetch_records.push(KafkaRecord {
            offset,
            timestamp: 1000 + offset,
            key: None,
            value: Some(value.as_bytes().to_vec()),
            headers: Vec::new(),
        });
    }

    fn log(&self) -> Vec<String> {
        self.state.lock().unwrap().log.clone()
    }
}

impl Drop for KafkaSecMock {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn kafka_sec_conn(
    mut stream: Box<dyn ReadWrite>,
    addr: SocketAddr,
    sasl: Option<(KafkaSaslMechanism, &'static str)>,
    state: Arc<Mutex<KafkaSecMockState>>,
) {
    let mut sasl_done = sasl.is_none();
    let mut selected_mechanism: Option<KafkaSaslMechanism> = None;
    let mut scram_server: Option<TestScramServer> = None;
    let mut scram_stage = 0u8;
    loop {
        let payload = match read_frame(stream.as_mut()) {
            Ok(Some(payload)) => payload,
            _ => return,
        };
        let request = match decode_request(&payload) {
            Ok(request) => request,
            Err(_) => return,
        };
        let response_body: Option<Vec<u8>>;
        match (request.api_key, request.api_version) {
            (API_SASL_HANDSHAKE, 1) => {
                let mut dec = Decoder::new(&request.body);
                let mechanism = match dec.string() {
                    Ok(m) => m,
                    Err(_) => return,
                };
                state
                    .lock()
                    .unwrap()
                    .log
                    .push(format!("sasl_handshake {mechanism}"));
                match sasl {
                    Some((expected, _)) if mechanism == expected.as_str() => {
                        selected_mechanism = Some(expected);
                        response_body =
                            Some(encode_sasl_handshake_response(0, &[expected.as_str()]));
                    }
                    Some((expected, _)) => {
                        response_body =
                            Some(encode_sasl_handshake_response(33, &[expected.as_str()]));
                    }
                    None => {
                        response_body = Some(encode_sasl_handshake_response(33, &[]));
                    }
                }
            }
            (API_SASL_AUTHENTICATE, 0) => {
                let auth_bytes = match decode_sasl_authenticate_request_body(&request.body) {
                    Ok(bytes) => bytes,
                    Err(_) => {
                        let body = encode_sasl_authenticate_response(58, Some("malformed"), b"");
                        let _ = write_frame(
                            stream.as_mut(),
                            &encode_response(request.correlation_id, &body),
                        );
                        continue;
                    }
                };
                let Some((expected_mech, password)) = sasl else {
                    return;
                };
                if selected_mechanism != Some(expected_mech) {
                    response_body = Some(encode_sasl_authenticate_response(
                        58,
                        Some("no handshake"),
                        b"",
                    ));
                } else {
                    match expected_mech {
                        KafkaSaslMechanism::Plain => {
                            let expected = format!("\0kafka\0{password}");
                            if auth_bytes == expected.as_bytes() {
                                sasl_done = true;
                                state.lock().unwrap().log.push("sasl_plain_ok".to_string());
                                response_body =
                                    Some(encode_sasl_authenticate_response(0, None, b""));
                            } else {
                                response_body = Some(encode_sasl_authenticate_response(
                                    58,
                                    Some("bad credentials"),
                                    b"",
                                ));
                            }
                        }
                        KafkaSaslMechanism::ScramSha256 => {
                            if scram_stage == 0 {
                                let client_first = std::str::from_utf8(&auth_bytes).unwrap_or("");
                                match test_scram_challenge(client_first, password, "kafka") {
                                    Ok((server_first, server)) => {
                                        scram_server = Some(server);
                                        scram_stage = 1;
                                        response_body = Some(encode_sasl_authenticate_response(
                                            0,
                                            None,
                                            server_first.as_bytes(),
                                        ));
                                    }
                                    Err(msg) => {
                                        response_body = Some(encode_sasl_authenticate_response(
                                            58,
                                            Some(&msg),
                                            b"",
                                        ));
                                    }
                                }
                            } else {
                                let client_final = std::str::from_utf8(&auth_bytes).unwrap_or("");
                                let result = scram_server
                                    .as_ref()
                                    .map(|s| s.finish(client_final))
                                    .unwrap_or_else(|| Err("no challenge".into()));
                                match result {
                                    Ok(server_final) => {
                                        sasl_done = true;
                                        state.lock().unwrap().log.push("sasl_scram_ok".to_string());
                                        response_body = Some(encode_sasl_authenticate_response(
                                            0,
                                            None,
                                            server_final.as_bytes(),
                                        ));
                                    }
                                    Err(msg) => {
                                        response_body = Some(encode_sasl_authenticate_response(
                                            58,
                                            Some(&msg),
                                            b"",
                                        ));
                                    }
                                }
                            }
                        }
                    }
                }
            }
            _ if !sasl_done => {
                let body = encode_sasl_authenticate_response(58, Some("not authenticated"), b"");
                let _ = write_frame(
                    stream.as_mut(),
                    &encode_response(request.correlation_id, &body),
                );
                continue;
            }
            (API_API_VERSIONS, 0) => {
                state.lock().unwrap().log.push("api_versions".to_string());
                response_body = Some(encode_api_versions_response(&ApiVersionsResponse {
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
                            api_key: API_METADATA,
                            min_version: 0,
                            max_version: 1,
                        },
                    ],
                }));
            }
            (API_METADATA, 0) => {
                let topics = decode_metadata_request_body(&request.body).unwrap_or_default();
                state
                    .lock()
                    .unwrap()
                    .log
                    .push(format!("metadata {topics:?}"));
                let topic_names: Vec<String> = if topics.is_empty() {
                    vec!["items".to_string()]
                } else {
                    topics
                };
                response_body = Some(encode_metadata_response(&MetadataResponse {
                    brokers: vec![Broker {
                        node_id: 0,
                        host: addr.ip().to_string(),
                        port: addr.port() as i32,
                    }],
                    topics: topic_names
                        .into_iter()
                        .map(|topic| TopicMetadata {
                            error_code: 0,
                            topic,
                            partitions: vec![PartitionMetadata {
                                error_code: 0,
                                partition: 0,
                                leader: 0,
                                replicas: vec![0],
                                isr: vec![0],
                            }],
                        })
                        .collect(),
                }));
            }
            (API_PRODUCE, 3) => {
                let produce = match decode_produce_request_body(&request.body) {
                    Ok(p) => p,
                    Err(_) => return,
                };
                let count = decode_record_batches(&produce.records)
                    .map(|r| r.len())
                    .unwrap_or(0);
                state.lock().unwrap().log.push(format!(
                    "produce {}[{}] n={count}",
                    produce.topic, produce.partition
                ));
                response_body = Some(encode_produce_response(
                    &produce.topic,
                    produce.partition,
                    0,
                    &ProduceResult {
                        base_offset: 0,
                        log_append_time_ms: -1,
                    },
                ));
            }
            (API_FETCH, 4) => {
                let fetch = match decode_fetch_request_body(&request.body) {
                    Ok(f) => f,
                    Err(_) => return,
                };
                state
                    .lock()
                    .unwrap()
                    .log
                    .push(format!("fetch {}[{}]", fetch.topic, fetch.partition));
                let all = state.lock().unwrap().fetch_records.clone();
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
                response_body = Some(encode_fetch_response(
                    &fetch.topic,
                    fetch.partition,
                    0,
                    batch_records.len() as i64,
                    &batch,
                ));
            }
            _ => return,
        }
        let body = match response_body {
            Some(body) => body,
            None => return,
        };
        if write_frame(
            stream.as_mut(),
            &encode_response(request.correlation_id, &body),
        )
        .is_err()
        {
            return;
        }
    }
}

#[test]
fn kafka_tls_sasl_plain_produce_and_scram_fetch() {
    // PLAIN over TLS.
    let tls_mock = KafkaSecMock::start(true, Some((KafkaSaslMechanism::Plain, "kafka-secret")));
    let tls_client = KafkaClient::new(
        KafkaClientConfig::new(tls_mock.addr.to_string())
            .with_tls(
                TlsClientConfig::new()
                    .with_ca_pem(CA_CERT)
                    .with_server_name("localhost")
                    .with_client_cert_pem(SERVER_CERT, SERVER_KEY),
            )
            .with_sasl_plain("kafka", "kafka-secret")
            .with_retry(RetryPolicy::new(1, 5, 20))
            .with_timeout(Duration::from_millis(1000)),
    );
    let mut producer = KafkaProducer::new(tls_client);
    let result = producer
        .produce_records(
            "items",
            0,
            &[KafkaRecord {
                offset: 0,
                timestamp: 1,
                key: Some(b"k".to_vec()),
                value: Some(b"v".to_vec()),
                headers: Vec::new(),
            }],
        )
        .unwrap();
    assert_eq!(result.base_offset, 0);
    let meta = producer
        .client_mut()
        .metadata(Some(&["items".to_string()]))
        .unwrap();
    assert_eq!(meta.brokers.len(), 1);
    let log = tls_mock.log();
    assert!(log.iter().any(|l| l == "sasl_handshake PLAIN"), "{log:?}");
    assert!(log.iter().any(|l| l == "sasl_plain_ok"), "{log:?}");
    assert!(log.iter().any(|l| l == "produce items[0] n=1"), "{log:?}");
    // Metadata and Produce reused one authenticated connection/session.
    assert_eq!(
        log.iter().filter(|l| l.as_str() == "sasl_handshake PLAIN").count(),
        1,
        "{log:?}"
    );
    assert_eq!(
        log.iter().filter(|l| l.as_str() == "sasl_plain_ok").count(),
        1,
        "{log:?}"
    );

    // SCRAM-SHA-256 over plain TCP, including a fetch through KafkaSource.
    let scram_mock = KafkaSecMock::start(
        false,
        Some((KafkaSaslMechanism::ScramSha256, "kafka-secret")),
    );
    scram_mock.push_record(r#"{"op":"upsert","data":{"id":1,"name":"apple","qty":5}}"#);
    let dir = TempDir::new("kafka_scram");
    let checkpoint = dir.0.join("kafka.checkpoint");
    let mut engine = TableEngine::open(
        &mut SimEnv::new(8123, FaultConfig::lossless()),
        "kafka_scram",
    )
    .unwrap();
    create_items(&mut engine);
    let mapping = SourceMapping::new("items");
    let config = KafkaSourceConfig::new(scram_mock.addr.to_string(), "items", 0)
        .with_client(
            KafkaClientConfig::new(scram_mock.addr.to_string())
                .with_sasl_scram_sha_256("kafka", "kafka-secret")
                .with_retry(RetryPolicy::new(1, 5, 20))
                .with_timeout(Duration::from_millis(1000)),
        )
        .with_start_offset(KafkaStartOffset::Offset(0));
    let mut source = KafkaSource::new(config);
    let report = source
        .poll(
            &mut engine,
            &mapping,
            &checkpoint,
            &IngestOptions::default(),
        )
        .unwrap();
    assert_eq!(report.applied, 1);
    assert_eq!(report.token, "kafka:items:0:1");
    assert_eq!(row_values(&engine).len(), 1);
    let log = scram_mock.log();
    assert!(
        log.iter().any(|l| l == "sasl_handshake SCRAM-SHA-256"),
        "{log:?}"
    );
    assert!(log.iter().any(|l| l == "sasl_scram_ok"), "{log:?}");

    // Wrong credentials fail with a broker SASL authentication error (not retried as success).
    let bad_mock = KafkaSecMock::start(
        false,
        Some((KafkaSaslMechanism::ScramSha256, "kafka-secret")),
    );
    let mut bad_client = KafkaClient::new(
        KafkaClientConfig::new(bad_mock.addr.to_string())
            .with_sasl_scram_sha_256("kafka", "wrong-password")
            .with_retry(RetryPolicy::new(2, 5, 20))
            .with_timeout(Duration::from_millis(1000)),
    );
    let err = bad_client.metadata(None).unwrap_err();
    assert!(
        matches!(
            err,
            ConnectorError::Protocol(_) | ConnectorError::Broker { .. }
        ),
        "{err:?}"
    );
    assert_eq!(bad_client.last_trace().attempts, 1);

    // TLS certificate verification is enforced by default.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let bad_tls_addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        if let Ok((raw, _)) = listener.accept() {
            let _ = accept_tls_stream(raw, server_tls_config());
        }
    });
    let mut strict_client = KafkaClient::new(
        KafkaClientConfig::new(bad_tls_addr.to_string())
            .with_tls(
                TlsClientConfig::new()
                    .with_ca_pem(CA_CERT)
                    .with_server_name("wrong.example"),
            )
            .with_retry(RetryPolicy::new(1, 5, 20))
            .with_timeout(Duration::from_millis(500)),
    );
    let err = strict_client.api_versions().unwrap_err();
    assert!(
        matches!(err, ConnectorError::Protocol(_) | ConnectorError::Io(_)),
        "{err:?}"
    );
    let _ = handle.join();
}

#[test]
fn kafka_size_limits_malformed_frames_and_compression_rejection() {
    // Oversized record rejected before producing (validation happens before any network I/O).
    let mut producer = KafkaProducer::new(KafkaClient::new(
        KafkaClientConfig::new("127.0.0.1:1".to_string()).with_max_record_bytes(16),
    ));
    let err = producer
        .produce_records(
            "items",
            0,
            &[KafkaRecord {
                offset: 0,
                timestamp: 0,
                key: None,
                value: Some(vec![b'x'; 32]),
                headers: Vec::new(),
            }],
        )
        .unwrap_err();
    assert!(matches!(err, ConnectorError::Protocol(_)), "{err:?}");
    assert!(err.to_string().contains("exceeds limit"), "{err}");

    // Oversized incoming frame rejected from the length prefix without allocation.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let _ = read_frame(&mut stream);
            let _ = stream.write_all(&2000i32.to_be_bytes());
            let _ = stream.write_all(&vec![0u8; 64]);
            let _ = stream.flush();
        }
    });
    let mut limited = KafkaClient::new(
        KafkaClientConfig::new(addr.to_string())
            .with_max_frame_bytes(64)
            .with_retry(RetryPolicy::new(3, 5, 20))
            .with_timeout(Duration::from_millis(500)),
    );
    let err = limited.api_versions().unwrap_err();
    assert!(matches!(err, ConnectorError::Protocol(_)), "{err:?}");
    assert!(err.to_string().contains("frame length"), "{err}");
    assert_eq!(limited.last_trace().attempts, 1);
    let _ = handle.join();

    // Protocol malformed frame lengths (negative / zero) and record limits.
    assert!(read_frame(&mut Cursor::new(vec![0xff, 0xff, 0xff, 0xff])).is_err());
    assert!(read_frame(&mut Cursor::new(vec![0, 0, 0, 0])).is_err());
    assert!(read_frame_limited(
        &mut Cursor::new({
            let mut b = 100i32.to_be_bytes().to_vec();
            b.extend_from_slice(&vec![0u8; 10]);
            b
        }),
        32
    )
    .is_err());

    let records = vec![KafkaRecord {
        offset: 0,
        timestamp: 10,
        key: None,
        value: Some(vec![b'a'; 100]),
        headers: Vec::new(),
    }];
    let batch = encode_record_batch(&records, 0, -1, -1, -1, 10, 10);
    assert!(matches!(
        decode_record_batches_limited(&batch, 32),
        Err(ConnectorError::Protocol(_))
    ));

    // Set compression codec bits (lz4=3) with a valid CRC32C -> explicit unsupported error.
    let mut compressed = encode_record_batch(
        &[KafkaRecord {
            offset: 0,
            timestamp: 10,
            key: None,
            value: Some(b"v".to_vec()),
            headers: Vec::new(),
        }],
        0,
        -1,
        -1,
        -1,
        10,
        10,
    );
    compressed[22] = (compressed[22] & !0x07) | 3;
    let crc = crc32c(&compressed[21..]);
    compressed[17..21].copy_from_slice(&crc.to_be_bytes());
    let err = decode_record_batches(&compressed).unwrap_err();
    assert!(matches!(err, ConnectorError::Protocol(_)), "{err:?}");
    assert!(err.to_string().contains("compression"), "{err}");
}
