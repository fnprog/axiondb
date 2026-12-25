use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use axion_crypto::{
    envelope_key_id, envelope_open, envelope_seal, open_bytes_with_algorithm, rewrap_envelope,
    seal_bytes_with_algorithm, CryptoAlgorithm, FipsAttestation, FipsPolicy, HttpKmsProvider,
    KeyProvider,
};
use axion_hal::{FaultConfig, SimEnv};

#[derive(Default)]
struct MockKmsState {
    keys: BTreeMap<String, [u8; 32]>,
    active: String,
    revoked: BTreeSet<String>,
    fail_status: Option<u16>,
    malformed_next: bool,
    delay: Option<Duration>,
    last_authorization: Option<String>,
    requests: usize,
}

struct MockKmsServer {
    url: String,
    state: Arc<Mutex<MockKmsState>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockKmsServer {
    fn start(state: MockKmsState) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let state = Arc::new(Mutex::new(state));
        let stop = Arc::new(AtomicBool::new(false));
        let thread_state = Arc::clone(&state);
        let thread_stop = Arc::clone(&stop);
        let handle = thread::spawn(move || {
            while !thread_stop.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((stream, _)) => handle_connection(stream, &thread_state),
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(1));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            url: format!("http://127.0.0.1:{}", addr.port()),
            state,
            stop,
            handle: Some(handle),
        }
    }

    fn state(&self) -> Arc<Mutex<MockKmsState>> {
        Arc::clone(&self.state)
    }
}

impl Drop for MockKmsServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn handle_connection(mut stream: TcpStream, state: &Arc<Mutex<MockKmsState>>) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
    let mut raw = Vec::new();
    let mut buf = [0u8; 1024];
    let header_end = loop {
        let n = match stream.read(&mut buf) {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        raw.extend_from_slice(&buf[..n]);
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if raw.len() > 64 * 1024 {
            return;
        }
    };
    let header_text = String::from_utf8_lossy(&raw[..header_end]).into_owned();
    let mut lines = header_text.split("\r\n");
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let path = parts.next().unwrap_or("").to_string();
    let mut content_length = 0usize;
    let mut authorization = None;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                content_length = value.trim().parse().unwrap_or(0);
            } else if name.eq_ignore_ascii_case("authorization") {
                authorization = Some(value.trim().to_string());
            }
        }
    }
    let body_start = header_end + 4;
    while raw.len() < body_start + content_length {
        match stream.read(&mut buf) {
            Ok(0) | Err(_) => return,
            Ok(n) => raw.extend_from_slice(&buf[..n]),
        }
    }
    let body = String::from_utf8_lossy(&raw[body_start..body_start + content_length]).into_owned();

    let (delay, malformed, fail) = {
        let mut state = state.lock().unwrap();
        state.requests += 1;
        state.last_authorization = authorization;
        (
            state.delay,
            std::mem::take(&mut state.malformed_next),
            state.fail_status.take(),
        )
    };
    if let Some(delay) = delay {
        thread::sleep(delay);
    }
    if malformed {
        let _ = stream.write_all(b"not-http\r\n\r\n");
        return;
    }
    if let Some(status) = fail {
        write_response(&mut stream, status, "{\"error\":\"scripted failure\"}");
        return;
    }
    let mut state = state.lock().unwrap();
    let (status, response_body) = dispatch(&mut state, &method, &path, &body);
    write_response(&mut stream, status, &response_body);
}

fn write_response(stream: &mut TcpStream, status: u16, body: &str) {
    let response = format!(
        "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.flush();
}

fn dispatch(
    state: &mut MockKmsState,
    method: &str,
    path: &str,
    body: &str,
) -> (u16, String) {
    match (method, path) {
        ("GET", "/v1/keys/active") => {
            if state.active.is_empty() {
                (404, "{\"error\":\"no active key\"}".to_string())
            } else {
                (200, format!("{{\"key_id\":\"{}\"}}", state.active))
            }
        }
        ("GET", "/v1/keys") => {
            let ids: Vec<String> = state
                .keys
                .keys()
                .filter(|id| !state.revoked.contains(*id))
                .map(|id| format!("\"{id}\""))
                .collect();
            (200, format!("{{\"key_ids\":[{}]}}", ids.join(",")))
        }
        ("POST", "/v1/rotate") => {
            let key_id = match extract_json_string(body, "key_id") {
                Ok(id) => id,
                Err(err) => return (400, format!("{{\"error\":\"{err}\"}}")),
            };
            if !state.keys.contains_key(&key_id) || state.revoked.contains(&key_id) {
                return (404, "{\"error\":\"unknown key\"}".to_string());
            }
            state.active = key_id;
            (200, "{}".to_string())
        }
        ("POST", "/v1/wrap") => {
            let key_id = match extract_json_string(body, "key_id") {
                Ok(v) => v,
                Err(_) => return (400, "{\"error\":\"bad key_id\"}".to_string()),
            };
            if state.revoked.contains(&key_id) {
                return (403, "{\"error\":\"key revoked\"}".to_string());
            }
            let Some(master) = state.keys.get(&key_id).copied() else {
                return (404, "{\"error\":\"unknown key\"}".to_string());
            };
            let algorithm = match extract_json_string(body, "algorithm")
                .ok()
                .and_then(|s| CryptoAlgorithm::parse(&s).ok())
            {
                Some(algorithm) => algorithm,
                None => return (400, "{\"error\":\"bad algorithm\"}".to_string()),
            };
            let nonce = match extract_json_string(body, "nonce").and_then(|s| hex_decode(&s)) {
                Ok(v) => v,
                Err(_) => return (400, "{\"error\":\"bad nonce\"}".to_string()),
            };
            let aad = match extract_json_string(body, "aad").and_then(|s| hex_decode(&s)) {
                Ok(v) => v,
                Err(_) => return (400, "{\"error\":\"bad aad\"}".to_string()),
            };
            let plaintext = match extract_json_string(body, "plaintext").and_then(|s| hex_decode(&s))
            {
                Ok(v) => v,
                Err(_) => return (400, "{\"error\":\"bad plaintext\"}".to_string()),
            };
            match seal_bytes_with_algorithm(&master, algorithm, &nonce, &aad, &plaintext) {
                Ok(wrapped) => (200, format!("{{\"wrapped\":\"{}\"}}", hex_encode(&wrapped))),
                Err(_) => (400, "{\"error\":\"wrap failed\"}".to_string()),
            }
        }
        ("POST", "/v1/unwrap") => {
            let key_id = match extract_json_string(body, "key_id") {
                Ok(v) => v,
                Err(_) => return (400, "{\"error\":\"bad key_id\"}".to_string()),
            };
            if state.revoked.contains(&key_id) {
                return (403, "{\"error\":\"key revoked\"}".to_string());
            }
            let Some(master) = state.keys.get(&key_id).copied() else {
                return (404, "{\"error\":\"unknown key\"}".to_string());
            };
            let algorithm = match extract_json_string(body, "algorithm")
                .ok()
                .and_then(|s| CryptoAlgorithm::parse(&s).ok())
            {
                Some(algorithm) => algorithm,
                None => return (400, "{\"error\":\"bad algorithm\"}".to_string()),
            };
            let nonce = match extract_json_string(body, "nonce").and_then(|s| hex_decode(&s)) {
                Ok(v) => v,
                Err(_) => return (400, "{\"error\":\"bad nonce\"}".to_string()),
            };
            let aad = match extract_json_string(body, "aad").and_then(|s| hex_decode(&s)) {
                Ok(v) => v,
                Err(_) => return (400, "{\"error\":\"bad aad\"}".to_string()),
            };
            let wrapped = match extract_json_string(body, "wrapped").and_then(|s| hex_decode(&s)) {
                Ok(v) => v,
                Err(_) => return (400, "{\"error\":\"bad wrapped\"}".to_string()),
            };
            match open_bytes_with_algorithm(&master, algorithm, &nonce, &aad, &wrapped) {
                Ok(plaintext) => (200, format!("{{\"plaintext\":\"{}\"}}", hex_encode(&plaintext))),
                Err(_) => (400, "{\"error\":\"unwrap failed\"}".to_string()),
            }
        }
        ("POST", path) if path.starts_with("/v1/keys/") && path.ends_with("/revoke") => {
            let key_id = path
                .trim_start_matches("/v1/keys/")
                .trim_end_matches("/revoke");
            state.revoked.insert(key_id.to_string());
            if state.active == key_id {
                state.active.clear();
            }
            (200, "{}".to_string())
        }
        _ => (404, "{\"error\":\"not found\"}".to_string()),
    }
}

fn extract_json_string(body: &str, field: &str) -> Result<String, String> {
    let needle = format!("\"{field}\"");
    let idx = body.find(&needle).ok_or_else(|| "missing field".to_string())?;
    let rest = body[idx + needle.len()..].trim_start();
    let rest = rest.strip_prefix(':').ok_or_else(|| "missing colon".to_string())?;
    let rest = rest.trim_start();
    let rest = rest.strip_prefix('"').ok_or_else(|| "not string".to_string())?;
    let end = rest.find('"').ok_or_else(|| "unterminated".to_string())?;
    let value = &rest[..end];
    if value.contains('\\') || value.chars().any(|c| c.is_control()) {
        return Err("escaped/control characters unsupported".to_string());
    }
    Ok(value.to_string())
}

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn hex_decode(hex: &str) -> Result<Vec<u8>, String> {
    if hex.len() % 2 != 0 {
        return Err("odd hex".to_string());
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    for i in (0..hex.len()).step_by(2) {
        let byte = u8::from_str_radix(&hex[i..i + 2], 16).map_err(|_| "bad hex".to_string())?;
        out.push(byte);
    }
    Ok(out)
}

fn mock_state() -> MockKmsState {
    let mut keys = BTreeMap::new();
    keys.insert("k1".to_string(), [0x11; 32]);
    keys.insert("k2".to_string(), [0x22; 32]);
    MockKmsState {
        keys,
        active: "k1".to_string(),
        ..MockKmsState::default()
    }
}

fn attestation() -> FipsAttestation {
    FipsAttestation::new(
        "mock-hsm",
        "Mock FIPS 140-3 module (test-only)",
        "MOCK-CERT-1234",
    )
}

#[test]
fn http_kms_wrap_unwrap_rotate_revoke_and_strict_fips() {
    let server = MockKmsServer::start(mock_state());
    let provider = HttpKmsProvider::new(&server.url, CryptoAlgorithm::Aes256Gcm, Some(1000))
        .unwrap()
        .with_fips_attestation(attestation())
        .with_policy(FipsPolicy::fips_strict())
        .with_bearer_token("test-token");

    assert_eq!(provider.active_key_id().unwrap(), "k1");
    assert_eq!(provider.key_ids(), vec!["k1".to_string(), "k2".to_string()]);
    assert!(provider.resolve("k1").is_err());
    provider.reload().unwrap();
    assert_eq!(
        server.state().lock().unwrap().last_authorization.as_deref(),
        Some("Bearer test-token")
    );

    let mut env = SimEnv::new(9001, FaultConfig::lossless());
    let (key_id, sealed) = envelope_seal(&mut env, &provider, b"aad", b"fips-secret").unwrap();
    assert_eq!(key_id, "k1");
    assert_eq!(envelope_key_id(&sealed).unwrap(), "k1");
    assert_eq!(
        u32::from_le_bytes(sealed[4..8].try_into().unwrap()),
        axion_crypto::ENVELOPE_KEY_VERSION_AES256_GCM
    );
    assert_eq!(
        envelope_open(&mut env, &provider, b"aad", &sealed).unwrap(),
        b"fips-secret"
    );
    assert!(envelope_open(&mut env, &provider, b"other-aad", &sealed).is_err());
    let mut tampered = sealed.clone();
    let last = tampered.len() - 1;
    tampered[last] ^= 1;
    assert!(envelope_open(&mut env, &provider, b"aad", &tampered).is_err());

    provider.rotate("k2").unwrap();
    assert_eq!(provider.active_key_id().unwrap(), "k2");
    let (new_id, new_sealed) = envelope_seal(&mut env, &provider, b"aad", b"rotated").unwrap();
    assert_eq!(new_id, "k2");
    assert_eq!(
        envelope_open(&mut env, &provider, b"aad", &new_sealed).unwrap(),
        b"rotated"
    );
    let (rewrap_id, rewrapped) = rewrap_envelope(&mut env, &provider, b"aad", &sealed).unwrap();
    assert_eq!(rewrap_id, "k2");
    assert_eq!(
        envelope_open(&mut env, &provider, b"aad", &rewrapped).unwrap(),
        b"fips-secret"
    );

    provider.revoke("k1").unwrap();
    assert!(envelope_open(&mut env, &provider, b"aad", &sealed).is_err());
    assert_eq!(
        envelope_open(&mut env, &provider, b"aad", &rewrapped).unwrap(),
        b"fips-secret"
    );
    assert!(!provider.key_ids().contains(&"k1".to_string()));

    let strict_x = HttpKmsProvider::new(&server.url, CryptoAlgorithm::XChaCha20Poly1305, Some(1000))
        .unwrap()
        .with_fips_attestation(attestation())
        .with_policy(FipsPolicy::fips_strict());
    let err = envelope_seal(&mut env, &strict_x, b"aad", b"x").unwrap_err();
    assert!(err.to_string().contains("AES-256-GCM"), "got {err}");

    let unattested = HttpKmsProvider::new(&server.url, CryptoAlgorithm::Aes256Gcm, Some(1000))
        .unwrap()
        .with_policy(FipsPolicy::fips_strict());
    let err = envelope_seal(&mut env, &unattested, b"aad", b"x").unwrap_err();
    assert!(err.to_string().contains("attested"), "got {err}");
    assert!(server.state().lock().unwrap().requests > 0);
}

#[test]
fn http_kms_errors_malformed_and_timeout_fail_closed() {
    let server = MockKmsServer::start(mock_state());
    let provider = HttpKmsProvider::new(&server.url, CryptoAlgorithm::Aes256Gcm, Some(500)).unwrap();
    let mut env = SimEnv::new(9002, FaultConfig::lossless());

    server.state().lock().unwrap().fail_status = Some(500);
    let err = provider.active_key_id().unwrap_err();
    assert!(err.to_string().contains("500"), "got {err}");
    server.state().lock().unwrap().fail_status = Some(403);
    let err = envelope_seal(&mut env, &provider, b"aad", b"x").unwrap_err();
    assert!(err.to_string().contains("403"), "got {err}");

    server.state().lock().unwrap().malformed_next = true;
    assert!(provider.active_key_id().is_err());

    let fast_provider =
        HttpKmsProvider::new(&server.url, CryptoAlgorithm::Aes256Gcm, Some(100)).unwrap();
    server.state().lock().unwrap().delay = Some(Duration::from_millis(300));
    let err = fast_provider.active_key_id().unwrap_err();
    assert!(err.to_string().contains("timed out"), "got {err}");
    server.state().lock().unwrap().delay = None;
    thread::sleep(Duration::from_millis(320));
    assert_eq!(provider.active_key_id().unwrap(), "k1");

    assert!(HttpKmsProvider::new(
        "https://127.0.0.1:8443",
        CryptoAlgorithm::Aes256Gcm,
        Some(500)
    )
    .is_err());
    assert!(HttpKmsProvider::new(
        "http://192.0.2.10:8080",
        CryptoAlgorithm::Aes256Gcm,
        Some(500)
    )
    .is_err());
    assert!(HttpKmsProvider::new_allow_insecure_remote(
        "http://192.0.2.10:8080",
        CryptoAlgorithm::Aes256Gcm,
        Some(500)
    )
    .is_ok());
    assert!(HttpKmsProvider::new(
        "ftp://127.0.0.1:21",
        CryptoAlgorithm::Aes256Gcm,
        Some(500)
    )
    .is_err());
    assert!(HttpKmsProvider::new(
        "http://127.0.0.1",
        CryptoAlgorithm::Aes256Gcm,
        Some(500)
    )
    .is_err());
    assert!(HttpKmsProvider::new(
        "http://127.0.0.1:0",
        CryptoAlgorithm::Aes256Gcm,
        Some(500)
    )
    .is_err());
}
