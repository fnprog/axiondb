use std::collections::{BTreeMap, VecDeque};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axion_hal::OsEnv;
use axion_pgwire::{
    load_tls_config, HttpResponse, JwtConfig, JwtError, OidcConfig, OidcHttpTransport, PgClient,
    PgRole, PgServer, PgServerConfig,
};
use axion_schema::TableEngine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use ring::rand::SystemRandom;
use ring::signature::{self, EcdsaKeyPair, KeyPair};

struct EsKey {
    kid: String,
    key_pair: EcdsaKeyPair,
    jwk: String,
}

fn ec_key(kid: &str) -> EsKey {
    let rng = SystemRandom::new();
    let pkcs8 =
        EcdsaKeyPair::generate_pkcs8(&signature::ECDSA_P256_SHA256_FIXED_SIGNING, &rng).unwrap();
    let key_pair = EcdsaKeyPair::from_pkcs8(
        &signature::ECDSA_P256_SHA256_FIXED_SIGNING,
        pkcs8.as_ref(),
        &rng,
    )
    .unwrap();
    let public = key_pair.public_key().as_ref();
    assert_eq!(public.len(), 65);
    let x = URL_SAFE_NO_PAD.encode(&public[1..33]);
    let y = URL_SAFE_NO_PAD.encode(&public[33..65]);
    let jwk = format!(
        "{{\"kty\":\"EC\",\"crv\":\"P-256\",\"kid\":\"{kid}\",\"use\":\"sig\",\"alg\":\"ES256\",\"x\":\"{x}\",\"y\":\"{y}\"}}"
    );
    EsKey {
        kid: kid.to_string(),
        key_pair,
        jwk,
    }
}

fn jwks(keys: &[&EsKey]) -> String {
    let entries: Vec<&str> = keys.iter().map(|key| key.jwk.as_str()).collect();
    format!("{{\"keys\":[{}]}}", entries.join(","))
}

fn sign_es256(kid: &str, payload: &str, key: &EcdsaKeyPair) -> String {
    let header = format!("{{\"alg\":\"ES256\",\"kid\":\"{kid}\",\"typ\":\"JWT\"}}");
    let signing_input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header.as_bytes()),
        URL_SAFE_NO_PAD.encode(payload.as_bytes())
    );
    let signature = key
        .sign(&SystemRandom::new(), signing_input.as_bytes())
        .unwrap();
    format!(
        "{signing_input}.{}",
        URL_SAFE_NO_PAD.encode(signature.as_ref())
    )
}

fn es_token(
    key: &EsKey,
    sub: &str,
    role: &str,
    tenant: &str,
    issuer: &str,
    audience: &str,
    exp: u64,
) -> String {
    let payload = format!(
        "{{\"sub\":\"{sub}\",\"iss\":\"{issuer}\",\"aud\":\"{audience}\",\"exp\":{exp},\"role\":\"{role}\",\"tenant\":\"{tenant}\"}}"
    );
    sign_es256(&key.kid, &payload, &key.key_pair)
}

#[derive(Clone)]
enum MockReply {
    Response(HttpResponse),
    Error(String),
}

#[derive(Clone, Default)]
struct MockTransport {
    replies: Arc<Mutex<VecDeque<MockReply>>>,
    requests: Arc<Mutex<Vec<(String, Vec<(String, String)>)>>>,
}

impl MockTransport {
    fn new(replies: Vec<MockReply>) -> Self {
        Self {
            replies: Arc::new(Mutex::new(replies.into())),
            requests: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn requests(&self) -> Vec<(String, Vec<(String, String)>)> {
        self.requests.lock().unwrap().clone()
    }
}

impl OidcHttpTransport for MockTransport {
    fn get(&self, url: &str, headers: &[(String, String)]) -> Result<HttpResponse, String> {
        self.requests
            .lock()
            .unwrap()
            .push((url.to_string(), headers.to_vec()));
        match self.replies.lock().unwrap().pop_front() {
            Some(MockReply::Response(response)) => Ok(response),
            Some(MockReply::Error(err)) => Err(err),
            None => Err("no scripted mock response".to_string()),
        }
    }
}

fn mock_response(status: u16, headers: &[(&str, &str)], body: &str) -> MockReply {
    MockReply::Response(HttpResponse {
        status,
        headers: headers
            .iter()
            .map(|(name, value)| (name.to_ascii_lowercase(), value.to_string()))
            .collect::<BTreeMap<_, _>>(),
        body: body.as_bytes().to_vec(),
    })
}

fn header_value<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("axiondb_pgwire_oidc_{tag}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn oidc_jwks_cache_etag_rotation_and_fail_closed() {
    let k1 = ec_key("k1");
    let k2 = ec_key("k2");
    let k3 = ec_key("k3");
    let mock = MockTransport::new(vec![
        mock_response(
            200,
            &[("etag", "\"v1\""), ("cache-control", "max-age=60")],
            &jwks(&[&k1]),
        ),
        mock_response(
            304,
            &[("etag", "\"v1\""), ("cache-control", "max-age=60")],
            "",
        ),
        mock_response(
            200,
            &[("etag", "\"v2\""), ("cache-control", "max-age=300")],
            &jwks(&[&k2]),
        ),
    ]);
    let oidc = OidcConfig::jwks("https://idp.example/jwks")
        .with_cache_ttl_secs(300)
        .with_min_refresh_interval_secs(5)
        .with_transport(Arc::new(mock.clone()));
    let cfg = JwtConfig::new()
        .with_issuer("https://issuer.example")
        .with_audience("axiondb")
        .with_oidc(oidc);
    let token1 = es_token(
        &k1,
        "alice",
        "editor",
        "acme",
        "https://issuer.example",
        "axiondb",
        2000,
    );
    let identity = cfg.validate(&token1, 1000).unwrap();
    assert_eq!(identity.user, "alice");
    assert_eq!(identity.role, PgRole::ReadWrite);
    assert_eq!(identity.tenant.as_deref(), Some("acme"));
    assert_eq!(mock.requests().len(), 1);
    assert_eq!(mock.requests()[0].0, "https://idp.example/jwks");
    assert_eq!(header_value(&mock.requests()[0].1, "If-None-Match"), None);

    // Fresh cache is reused without another HTTP request.
    assert!(cfg.validate(&token1, 1050).is_ok());
    assert_eq!(mock.requests().len(), 1);

    let token2 = es_token(
        &k2,
        "bob",
        "reader",
        "acme",
        "https://issuer.example",
        "axiondb",
        3000,
    );
    // Unknown kid is rate-limited inside min_refresh_interval_secs.
    assert!(matches!(
        cfg.validate(&token2, 1001),
        Err(JwtError::UnknownKey(_))
    ));
    assert_eq!(mock.requests().len(), 1);

    // After the interval, unknown kid forces a conditional refresh (304 keeps keys).
    assert!(matches!(
        cfg.validate(&token2, 1006),
        Err(JwtError::UnknownKey(_))
    ));
    let requests = mock.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        header_value(&requests[1].1, "If-None-Match"),
        Some("\"v1\"")
    );
    // 304 extended expiry to 1066, so t=1060 is still served from cache.
    assert!(cfg.validate(&token1, 1060).is_ok());
    assert_eq!(mock.requests().len(), 2);

    // Expiry triggers a full refresh; rotated JWKS replaces keys atomically.
    let identity2 = cfg.validate(&token2, 1066).unwrap();
    assert_eq!(identity2.user, "bob");
    assert_eq!(identity2.role, PgRole::ReadOnly);
    let requests = mock.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(
        header_value(&requests[2].1, "If-None-Match"),
        Some("\"v1\"")
    );
    // Removed old key is no longer accepted.
    assert!(matches!(
        cfg.validate(&token1, 1067),
        Err(JwtError::UnknownKey(_))
    ));
    assert_eq!(mock.requests().len(), 3);

    // NextUpdate, network errors, HTTP errors, and invalid JWKS all fail closed.
    let mock2 = MockTransport::new(vec![
        mock_response(
            200,
            &[("cache-control", "max-age=300")],
            &format!("{{\"keys\":[{}],\"next_update\":1030}}", k1.jwk),
        ),
        MockReply::Error("connection refused".to_string()),
        mock_response(500, &[], "upstream failure"),
        mock_response(200, &[], "not-json"),
        mock_response(200, &[], &jwks(&[&k3])),
    ]);
    let oidc2 = OidcConfig::jwks("https://idp.example/jwks")
        .with_cache_ttl_secs(300)
        .with_min_refresh_interval_secs(0)
        .with_transport(Arc::new(mock2.clone()));
    let cfg2 = JwtConfig::new()
        .with_issuer("https://issuer.example")
        .with_audience("axiondb")
        .with_oidc(oidc2);
    assert!(cfg2.validate(&token1, 1000).is_ok());
    // next_update=1030 forces refresh before max-age expiry; network failure fails closed.
    let err = cfg2.validate(&token1, 1030).unwrap_err();
    assert!(matches!(&err, JwtError::Oidc(msg) if msg.contains("connection refused")));
    assert!(matches!(
        cfg2.validate(&token1, 1031),
        Err(JwtError::Oidc(_))
    ));
    assert!(matches!(
        cfg2.validate(&token1, 1032),
        Err(JwtError::Oidc(_))
    ));
    let token3 = es_token(
        &k3,
        "carol",
        "reader",
        "acme",
        "https://issuer.example",
        "axiondb",
        3000,
    );
    assert_eq!(cfg2.validate(&token3, 1033).unwrap().user, "carol");
}

#[test]
fn oidc_discovery_caches_document_and_checks_issuer() {
    let k1 = ec_key("k1");
    let mock = MockTransport::new(vec![
        mock_response(
            200,
            &[("cache-control", "max-age=100"), ("etag", "\"d1\"")],
            "{\"issuer\":\"https://issuer.example\",\"jwks_uri\":\"https://idp.example/keys\"}",
        ),
        mock_response(
            200,
            &[("cache-control", "max-age=100"), ("etag", "\"j1\"")],
            &jwks(&[&k1]),
        ),
    ]);
    let oidc = OidcConfig::discovery("https://idp.example/.well-known/openid-configuration")
        .with_issuer("https://issuer.example")
        .with_cache_ttl_secs(300)
        .with_min_refresh_interval_secs(5)
        .with_transport(Arc::new(mock.clone()));
    let cfg = JwtConfig::new()
        .with_issuer("https://issuer.example")
        .with_audience("axiondb")
        .with_oidc(oidc);
    let token = es_token(
        &k1,
        "alice",
        "reader",
        "acme",
        "https://issuer.example",
        "axiondb",
        5000,
    );
    assert_eq!(cfg.validate(&token, 2000).unwrap().user, "alice");
    let requests = mock.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[0].0,
        "https://idp.example/.well-known/openid-configuration"
    );
    assert_eq!(requests[1].0, "https://idp.example/keys");
    // Both discovery and JWKS remain cached.
    assert!(cfg.validate(&token, 2001).is_ok());
    assert_eq!(mock.requests().len(), 2);

    // Discovery issuer mismatch fails closed.
    let mock_bad = MockTransport::new(vec![mock_response(
        200,
        &[],
        "{\"issuer\":\"https://evil.example\",\"jwks_uri\":\"https://idp.example/keys\"}",
    )]);
    let oidc_bad = OidcConfig::discovery("https://idp.example/.well-known/openid-configuration")
        .with_issuer("https://issuer.example")
        .with_transport(Arc::new(mock_bad.clone()));
    let cfg_bad = JwtConfig::new().with_oidc(oidc_bad);
    let err = cfg_bad.validate(&token, 2000).unwrap_err();
    assert!(matches!(&err, JwtError::Oidc(msg) if msg.contains("does not match")));
    assert_eq!(mock_bad.requests().len(), 1);
}

#[test]
fn pgwire_oidc_discovery_over_http_and_key_rotation() {
    let k1 = ec_key("k1");
    let k2 = ec_key("k2");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let current_jwks = Arc::new(Mutex::new(jwks(&[&k1])));
    let stop = Arc::new(AtomicBool::new(false));
    listener.set_nonblocking(true).unwrap();
    let current = Arc::clone(&current_jwks);
    let stop_server = Arc::clone(&stop);
    let server = thread::spawn(move || {
        let discovery =
            format!("{{\"issuer\":\"axion-oidc\",\"jwks_uri\":\"http://{addr}/jwks\"}}");
        while !stop_server.load(Ordering::SeqCst) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 512];
                    loop {
                        match stream.read(&mut tmp) {
                            Ok(0) => break,
                            Ok(n) => {
                                buf.extend_from_slice(&tmp[..n]);
                                if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                                    break;
                                }
                            }
                            Err(_) => break,
                        }
                    }
                    let request = String::from_utf8_lossy(&buf);
                    let path = request
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let (status, body) = if path.starts_with("/discovery") {
                        ("200 OK", discovery.clone())
                    } else if path.starts_with("/jwks") {
                        ("200 OK", current.lock().unwrap().clone())
                    } else {
                        ("404 Not Found", String::new())
                    };
                    let response = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nCache-Control: max-age=0\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(response.as_bytes());
                    let _ = stream.flush();
                }
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(2));
                }
                Err(_) => break,
            }
        }
    });

    let dir = temp_dir("http");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "oidc_db").unwrap()));
    let jwt = JwtConfig::new()
        .with_issuer("axion-oidc")
        .with_audience("axiondb")
        .with_oidc(
            OidcConfig::discovery(format!("http://{addr}/discovery"))
                .with_cache_ttl_secs(0)
                .with_min_refresh_interval_secs(0)
                .with_timeout(Duration::from_secs(2)),
        );
    let config = PgServerConfig::default().with_jwt(jwt);
    let pg = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let pg_addr = pg.local_addr().unwrap();
    let pg_srv = Arc::clone(&pg);
    let accept = thread::spawn(move || {
        for _ in 0..3 {
            let _ = pg_srv.accept_one();
        }
    });

    let exp = now_secs() + 3600;
    let token1 = es_token(&k1, "alice", "reader", "acme", "axion-oidc", "axiondb", exp);
    let mut client1 = PgClient::connect_with_jwt(
        TcpStream::connect(pg_addr).unwrap(),
        "alice",
        "axiondb",
        &token1,
        false,
    )
    .unwrap();
    assert!(client1.query("SELECT 1;").unwrap().error.is_none());
    client1.close().unwrap();

    // Rotate the served JWKS to k2; the next startup refreshes and accepts k2.
    *current_jwks.lock().unwrap() = jwks(&[&k2]);
    let token2 = es_token(&k2, "bob", "editor", "acme", "axion-oidc", "axiondb", exp);
    let mut client2 = PgClient::connect_with_jwt(
        TcpStream::connect(pg_addr).unwrap(),
        "bob",
        "axiondb",
        &token2,
        false,
    )
    .unwrap();
    assert!(client2.query("SELECT 1;").unwrap().error.is_none());
    client2.close().unwrap();

    // The removed key k1 is rejected after rotation.
    let old = PgClient::connect_with_jwt(
        TcpStream::connect(pg_addr).unwrap(),
        "alice",
        "axiondb",
        &token1,
        false,
    );
    assert!(matches!(old, Err(ref e) if e.kind() == std::io::ErrorKind::PermissionDenied));

    accept.join().unwrap();
    stop.store(true, Ordering::SeqCst);
    server.join().unwrap();
    let metrics = pg.metrics();
    assert!(metrics.get("pgwire_auth_success_total", &[("method", "jwt")]) >= 2);
    assert!(metrics.get("pgwire_auth_failures_total", &[("method", "jwt")]) >= 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn oidc_https_jwks_std_transport_trusts_configured_ca() {
    let k1 = ec_key("k1");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let tls_server = load_tls_config(
        include_bytes!("fixtures/server_cert.pem"),
        include_bytes!("fixtures/server_key.pem"),
    )
    .unwrap();
    let body = jwks(&[&k1]);
    let server = thread::spawn(move || {
        let (tcp, _) = listener.accept().unwrap();
        let _ = tcp.set_read_timeout(Some(Duration::from_secs(2)));
        let conn = rustls::ServerConnection::new(tls_server).unwrap();
        let mut tls = rustls::StreamOwned::new(conn, tcp);
        let mut buf = Vec::new();
        let mut tmp = [0u8; 512];
        loop {
            match tls.read(&mut tmp) {
                Ok(0) => break,
                Ok(n) => {
                    buf.extend_from_slice(&tmp[..n]);
                    if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nCache-Control: max-age=60\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = tls.write_all(response.as_bytes());
        let _ = tls.flush();
    });

    // HTTPS without a trusted CA config fails closed before connecting.
    let cfg_no_ca = JwtConfig::new().with_oidc(OidcConfig::jwks(format!(
        "https://127.0.0.1:{}/jwks",
        addr.port()
    )));
    let token = es_token(
        &k1,
        "alice",
        "reader",
        "acme",
        "https://issuer.example",
        "axiondb",
        2000,
    );
    let err = cfg_no_ca.validate(&token, 1000).unwrap_err();
    assert!(matches!(&err, JwtError::Oidc(msg) if msg.contains("ClientConfig")));

    let oidc = OidcConfig::jwks(format!("https://127.0.0.1:{}/jwks", addr.port()))
        .with_tls_ca_pem(include_bytes!("fixtures/ca_cert.pem"))
        .unwrap()
        .with_timeout(Duration::from_secs(2));
    let cfg = JwtConfig::new().with_oidc(oidc);
    let identity = cfg.validate(&token, 1000).unwrap();
    assert_eq!(identity.user, "alice");
    assert_eq!(identity.role, PgRole::ReadOnly);
    server.join().unwrap();
}
