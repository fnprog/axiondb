use std::collections::{BTreeMap, VecDeque};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use axion_pgwire::{
    load_client_tls_config, load_client_tls_config_with_identity, JwtConfig, OidcConfig,
    OidcHttpTransport, OidcRuntime, StdOidcHttpTransport,
};
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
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

fn token(key: &EsKey, sub: &str, exp: u64) -> String {
    let header = format!(
        "{{\"alg\":\"ES256\",\"kid\":\"{}\",\"typ\":\"JWT\"}}",
        key.kid
    );
    let payload = format!(
        "{{\"sub\":\"{sub}\",\"iss\":\"https://issuer.example\",\"aud\":\"axiondb\",\"exp\":{exp},\"role\":\"reader\"}}"
    );
    let signing_input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header.as_bytes()),
        URL_SAFE_NO_PAD.encode(payload.as_bytes())
    );
    let signature = key
        .key_pair
        .sign(&SystemRandom::new(), signing_input.as_bytes())
        .unwrap();
    format!(
        "{signing_input}.{}",
        URL_SAFE_NO_PAD.encode(signature.as_ref())
    )
}

fn read_http_head(stream: &mut impl Read) -> String {
    let mut buf = Vec::new();
    let mut byte = [0u8; 1];
    while stream.read_exact(&mut byte).is_ok() {
        buf.push(byte[0]);
        if buf.len() >= 4 && &buf[buf.len() - 4..] == b"\r\n\r\n" {
            break;
        }
    }
    String::from_utf8_lossy(&buf).into_owned()
}

fn http_response(status: &str, headers: &[(&str, &str)], body: &str) -> String {
    let mut out = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n", body.len());
    for (name, value) in headers {
        out.push_str(&format!("{name}: {value}\r\n"));
    }
    out.push_str("\r\n");
    out.push_str(body);
    out
}

#[test]
fn oidc_http_redirect_follows_bounded_and_strips_headers() {
    let target = TcpListener::bind("127.0.0.1:0").unwrap();
    let target_addr = target.local_addr().unwrap();
    let target_server = thread::spawn(move || {
        let (mut stream, _) = target.accept().unwrap();
        let head = read_http_head(&mut stream);
        let response = http_response("200 OK", &[], "ok");
        stream.write_all(response.as_bytes()).unwrap();
        head
    });

    let first = TcpListener::bind("127.0.0.1:0").unwrap();
    let first_addr = first.local_addr().unwrap();
    let first_server = thread::spawn(move || {
        let (mut stream, _) = first.accept().unwrap();
        let head = read_http_head(&mut stream);
        let location = format!("http://{target_addr}/final");
        let response = http_response("307 Temporary Redirect", &[("Location", &location)], "");
        stream.write_all(response.as_bytes()).unwrap();
        head
    });

    let transport = StdOidcHttpTransport::new(Duration::from_secs(2), None)
        .with_env_proxy(false)
        .with_max_redirects(3);
    let headers = vec![
        ("Authorization".to_string(), "Bearer secret".to_string()),
        ("Cookie".to_string(), "sid=abc".to_string()),
        ("If-None-Match".to_string(), "\"tag1\"".to_string()),
    ];
    let response = transport
        .get(&format!("http://{first_addr}/start"), &headers)
        .unwrap();
    assert_eq!(response.status, 200);
    let first_head = first_server.join().unwrap();
    let target_head = target_server.join().unwrap();
    assert!(first_head.contains("Authorization: Bearer secret"));
    assert!(first_head.contains("If-None-Match: \"tag1\""));
    assert!(!target_head.to_ascii_lowercase().contains("authorization:"));
    assert!(!target_head.to_ascii_lowercase().contains("cookie:"));
    assert!(!target_head.to_ascii_lowercase().contains("if-none-match:"));

    // Bounded redirect hops fail closed.
    let loop_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let loop_addr = loop_listener.local_addr().unwrap();
    let loop_server = thread::spawn(move || {
        for _ in 0..3 {
            let (mut stream, _) = loop_listener.accept().unwrap();
            let _ = read_http_head(&mut stream);
            let location = format!("http://{loop_addr}/loop");
            let response = http_response("302 Found", &[("Location", &location)], "");
            let _ = stream.write_all(response.as_bytes());
        }
    });
    let transport = StdOidcHttpTransport::new(Duration::from_secs(2), None)
        .with_env_proxy(false)
        .with_max_redirects(2);
    let err = transport
        .get(&format!("http://{loop_addr}/loop"), &[])
        .unwrap_err();
    assert!(err.contains("too many HTTP redirects"), "{err}");
    loop_server.join().unwrap();
}

#[test]
fn oidc_https_to_http_redirect_downgrade_rejected() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server_tls = axion_pgwire::load_tls_config(
        include_bytes!("fixtures/server_cert.pem"),
        include_bytes!("fixtures/server_key.pem"),
    )
    .unwrap();
    let server = thread::spawn(move || {
        let (tcp, _) = listener.accept().unwrap();
        let _ = tcp.set_read_timeout(Some(Duration::from_secs(2)));
        let conn = rustls::ServerConnection::new(server_tls).unwrap();
        let mut tls = rustls::StreamOwned::new(conn, tcp);
        let _ = read_http_head(&mut tls);
        let response = http_response(
            "302 Found",
            &[("Location", "http://127.0.0.1:9/jwks")],
            "",
        );
        let _ = tls.write_all(response.as_bytes());
        let _ = tls.flush();
    });
    let transport = StdOidcHttpTransport::new(
        Duration::from_secs(2),
        Some(load_client_tls_config(include_bytes!("fixtures/ca_cert.pem")).unwrap()),
    )
    .with_env_proxy(false);
    let err = transport
        .get(&format!("https://127.0.0.1:{}/jwks", addr.port()), &[])
        .unwrap_err();
    assert!(err.contains("downgrade"), "{err}");
    server.join().unwrap();
}

#[derive(Clone)]
struct DynamicJwksTransport {
    body: Arc<Mutex<String>>,
    requests: Arc<AtomicUsize>,
}

impl OidcHttpTransport for DynamicJwksTransport {
    fn get(
        &self,
        _url: &str,
        _headers: &[(String, String)],
    ) -> Result<axion_pgwire::HttpResponse, String> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        Ok(axion_pgwire::HttpResponse {
            status: 200,
            headers: BTreeMap::from([("cache-control".to_string(), "max-age=300".to_string())]),
            body: self.body.lock().unwrap().as_bytes().to_vec(),
        })
    }
}

#[test]
fn oidc_background_refresh_rotates_keys_and_stops_on_drop() {
    let k1 = ec_key("k1");
    let k2 = ec_key("k2");
    let transport = DynamicJwksTransport {
        body: Arc::new(Mutex::new(jwks(&[&k1]))),
        requests: Arc::new(AtomicUsize::new(0)),
    };
    let oidc = OidcConfig::jwks("https://idp.example/jwks")
        .with_cache_ttl_secs(300)
        .with_min_refresh_interval_secs(3600)
        .with_transport(Arc::new(transport.clone()))
        .with_background_refresh(Duration::from_millis(20));
    let cfg = JwtConfig::new()
        .with_issuer("https://issuer.example")
        .with_audience("axiondb")
        .with_oidc(oidc);
    let token1 = token(&k1, "alice", 4000);
    let token2 = token(&k2, "bob", 4000);
    assert_eq!(cfg.validate(&token1, 1000).unwrap().user, "alice");

    *transport.body.lock().unwrap() = jwks(&[&k2]);
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if cfg.validate(&token2, 1001).is_ok() {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    // Background refresh updated the cache; no synchronous validate triggered it
    // because min_refresh_interval_secs rate-limits unknown-kid refreshes.
    assert_eq!(cfg.validate(&token2, 1001).unwrap().user, "bob");
    assert!(cfg.validate(&token1, 1002).is_err());
    assert!(transport.requests.load(Ordering::SeqCst) >= 2);

    drop(cfg);
    let after_drop = transport.requests.load(Ordering::SeqCst);
    thread::sleep(Duration::from_millis(120));
    assert_eq!(transport.requests.load(Ordering::SeqCst), after_drop);
}

#[test]
fn oidc_refresh_now_is_deterministic() {
    let k1 = ec_key("k1");
    let k2 = ec_key("k2");
    let replies = Arc::new(Mutex::new(VecDeque::from([
        jwks(&[&k1]),
        jwks(&[&k2]),
    ])));
    let requests = Arc::new(AtomicUsize::new(0));
    struct Scripted {
        replies: Arc<Mutex<VecDeque<String>>>,
        requests: Arc<AtomicUsize>,
    }
    impl OidcHttpTransport for Scripted {
        fn get(
            &self,
            _url: &str,
            _headers: &[(String, String)],
        ) -> Result<axion_pgwire::HttpResponse, String> {
            self.requests.fetch_add(1, Ordering::SeqCst);
            let body = self
                .replies
                .lock()
                .unwrap()
                .pop_front()
                .ok_or_else(|| "no scripted response".to_string())?;
            Ok(axion_pgwire::HttpResponse {
                status: 200,
                headers: BTreeMap::from([(
                    "cache-control".to_string(),
                    "max-age=300".to_string(),
                )]),
                body: body.into_bytes(),
            })
        }
    }
    let oidc = OidcConfig::jwks("https://idp.example/jwks")
        .with_transport(Arc::new(Scripted {
            replies,
            requests: Arc::clone(&requests),
        }));
    let cfg = JwtConfig::new()
        .with_issuer("https://issuer.example")
        .with_audience("axiondb")
        .with_oidc(oidc);
    let runtime = cfg.oidc.as_ref().unwrap().clone();
    runtime.refresh_now(1000).unwrap();
    runtime.refresh_now(1001).unwrap();
    assert_eq!(requests.load(Ordering::SeqCst), 2);
    assert_eq!(cfg.validate(&token(&k2, "bob", 4000), 1005).unwrap().user, "bob");
    // Ensure OidcRuntime remains directly constructible.
    let _direct = OidcRuntime::new(OidcConfig::jwks("https://idp.example/jwks"));
}

#[test]
fn oidc_tls_ca_file_system_roots_precedence_and_client_identity() {
    let k1 = ec_key("k1");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server_tls = axion_pgwire::load_tls_config(
        include_bytes!("fixtures/server_cert.pem"),
        include_bytes!("fixtures/server_key.pem"),
    )
    .unwrap();
    let body = jwks(&[&k1]);
    let server = thread::spawn(move || {
        let (tcp, _) = listener.accept().unwrap();
        let _ = tcp.set_read_timeout(Some(Duration::from_secs(2)));
        let conn = rustls::ServerConnection::new(server_tls).unwrap();
        let mut tls = rustls::StreamOwned::new(conn, tcp);
        let _ = read_http_head(&mut tls);
        let response = http_response(
            "200 OK",
            &[("Cache-Control", "max-age=60")],
            &body,
        );
        let _ = tls.write_all(response.as_bytes());
        let _ = tls.flush();
    });
    let ca_path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/ca_cert.pem");
    let oidc = OidcConfig::jwks(format!("https://127.0.0.1:{}/jwks", addr.port()))
        .with_tls_ca_file(ca_path)
        .unwrap()
        .with_timeout(Duration::from_secs(2));
    let cfg = JwtConfig::new().with_oidc(oidc);
    assert_eq!(
        cfg.validate(&token(&k1, "alice", 4000), 1000).unwrap().user,
        "alice"
    );
    server.join().unwrap();

    // Explicit TLS config wins over with_system_roots regardless of order.
    let explicit = load_client_tls_config(include_bytes!("fixtures/ca_cert.pem")).unwrap();
    let oidc = OidcConfig::jwks("https://idp.example/jwks")
        .with_tls_config(Arc::clone(&explicit))
        .with_system_roots()
        .unwrap();
    assert!(Arc::ptr_eq(oidc.tls_config.as_ref().unwrap(), &explicit));

    // Client identity loader parses PEM cert/key and fails closed on missing key.
    let identity = load_client_tls_config_with_identity(
        include_bytes!("fixtures/ca_cert.pem"),
        include_bytes!("fixtures/server_cert.pem"),
        include_bytes!("fixtures/server_key.pem"),
    )
    .unwrap();
    let _ = Arc::new(identity);
    assert!(load_client_tls_config_with_identity(
        include_bytes!("fixtures/ca_cert.pem"),
        include_bytes!("fixtures/server_cert.pem"),
        b"not a key",
    )
    .is_err());
    // with_tls_ca_pem_and_client_identity builds a usable OIDC config.
    OidcConfig::jwks(format!("https://127.0.0.1:{}/jwks", addr.port()))
        .with_tls_ca_pem_and_client_identity(
            include_bytes!("fixtures/ca_cert.pem"),
            include_bytes!("fixtures/server_cert.pem"),
            include_bytes!("fixtures/server_key.pem"),
        )
        .unwrap();
    // System CA loader uses SSL_CERT_FILE or the standard bundle path and reports errors.
    match axion_pgwire::load_system_client_tls_config() {
        Ok(_) => {}
        Err(err) => assert!(err.to_string().contains("system CA bundle"), "{err}"),
    }
}

#[test]
fn oidc_http_proxy_absolute_form_and_https_connect() {
    let k1 = ec_key("k1");
    let body = jwks(&[&k1]);

    // HTTP proxy receives absolute-form request without resolving the target host.
    let proxy_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let proxy_addr = proxy_listener.local_addr().unwrap();
    let proxy_body = body.clone();
    let proxy = thread::spawn(move || {
        let (mut stream, _) = proxy_listener.accept().unwrap();
        let head = read_http_head(&mut stream);
        let response = http_response("200 OK", &[("Cache-Control", "max-age=60")], &proxy_body);
        stream.write_all(response.as_bytes()).unwrap();
        head
    });
    let oidc = OidcConfig::jwks("http://idp.invalid/jwks")
        .with_http_proxy(format!("http://{proxy_addr}"))
        .with_timeout(Duration::from_secs(2));
    let cfg = JwtConfig::new().with_oidc(oidc);
    assert_eq!(
        cfg.validate(&token(&k1, "alice", 4000), 1000).unwrap().user,
        "alice"
    );
    let proxy_head = proxy.join().unwrap();
    assert!(
        proxy_head.starts_with("GET http://idp.invalid/jwks HTTP/1.1"),
        "{proxy_head}"
    );

    // HTTPS CONNECT proxy tunnels TLS to a local TLS server.
    let tls_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let tls_addr = tls_listener.local_addr().unwrap();
    let server_tls = axion_pgwire::load_tls_config(
        include_bytes!("fixtures/server_cert.pem"),
        include_bytes!("fixtures/server_key.pem"),
    )
    .unwrap();
    let tls_body = body.clone();
    let tls_server = thread::spawn(move || {
        let (tcp, _) = tls_listener.accept().unwrap();
        let _ = tcp.set_read_timeout(Some(Duration::from_secs(2)));
        let conn = rustls::ServerConnection::new(server_tls).unwrap();
        let mut tls = rustls::StreamOwned::new(conn, tcp);
        let _ = read_http_head(&mut tls);
        let response = http_response("200 OK", &[("Cache-Control", "max-age=60")], &tls_body);
        let _ = tls.write_all(response.as_bytes());
        let _ = tls.flush();
    });
    let connect_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let connect_addr = connect_listener.local_addr().unwrap();
    let connect_proxy = thread::spawn(move || {
        let (mut client, _) = connect_listener.accept().unwrap();
        let head = read_http_head(&mut client);
        let target = head
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .unwrap_or("")
            .to_string();
        let mut upstream = TcpStream::connect(&target).unwrap();
        client
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .unwrap();
        let mut client_reader = client.try_clone().unwrap();
        let mut upstream_writer = upstream.try_clone().unwrap();
        let c2u = thread::spawn(move || {
            let _ = std::io::copy(&mut client_reader, &mut upstream_writer);
            let _ = upstream_writer.shutdown(std::net::Shutdown::Write);
        });
        let _ = std::io::copy(&mut upstream, &mut client);
        let _ = client.shutdown(std::net::Shutdown::Write);
        let _ = c2u.join();
        head
    });
    let oidc = OidcConfig::jwks(format!("https://127.0.0.1:{}/jwks", tls_addr.port()))
        .with_tls_ca_pem(include_bytes!("fixtures/ca_cert.pem"))
        .unwrap()
        .with_https_proxy(format!("http://{connect_addr}"))
        .with_timeout(Duration::from_secs(3));
    let cfg = JwtConfig::new().with_oidc(oidc);
    assert_eq!(
        cfg.validate(&token(&k1, "alice", 4000), 1000).unwrap().user,
        "alice"
    );
    let connect_head = connect_proxy.join().unwrap();
    assert!(
        connect_head.starts_with(&format!("CONNECT 127.0.0.1:{}", tls_addr.port())),
        "{connect_head}"
    );
    tls_server.join().unwrap();
}

#[test]
fn oidc_https_proxy_absolute_form_with_basic_auth() {
    let k1 = ec_key("k1");
    let body = jwks(&[&k1]);
    let proxy_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let proxy_addr = proxy_listener.local_addr().unwrap();
    let proxy_tls = axion_pgwire::load_tls_config(
        include_bytes!("fixtures/server_cert.pem"),
        include_bytes!("fixtures/server_key.pem"),
    )
    .unwrap();
    let proxy = thread::spawn(move || {
        let (tcp, _) = proxy_listener.accept().unwrap();
        let conn = rustls::ServerConnection::new(proxy_tls).unwrap();
        let mut tls = rustls::StreamOwned::new(conn, tcp);
        let _ = tls.sock.set_read_timeout(Some(Duration::from_secs(2)));
        let head = read_http_head(&mut tls);
        let response = http_response("200 OK", &[("Cache-Control", "max-age=60")], &body);
        tls.write_all(response.as_bytes()).unwrap();
        tls.flush().unwrap();
        head
    });
    let oidc = OidcConfig::jwks("http://idp.invalid/jwks")
        .with_tls_ca_pem(include_bytes!("fixtures/ca_cert.pem"))
        .unwrap()
        .with_http_proxy(format!("https://alice:p%40ss@127.0.0.1:{}", proxy_addr.port()))
        .with_timeout(Duration::from_secs(2));
    let cfg = JwtConfig::new().with_oidc(oidc);
    assert_eq!(
        cfg.validate(&token(&k1, "alice", 4000), 1000).unwrap().user,
        "alice"
    );
    let head = proxy.join().unwrap();
    assert!(head.starts_with("GET http://idp.invalid/jwks HTTP/1.1"), "{head}");
    let expected = format!("Proxy-Authorization: Basic {}", STANDARD.encode("alice:p@ss"));
    assert!(head.contains(&expected), "{head}");
}

#[test]
fn oidc_https_proxy_connect_tunnels_nested_tls_with_basic_auth() {
    let k1 = ec_key("k1");
    let body = jwks(&[&k1]);
    let tls_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let tls_addr = tls_listener.local_addr().unwrap();
    let server_tls = axion_pgwire::load_tls_config(
        include_bytes!("fixtures/server_cert.pem"),
        include_bytes!("fixtures/server_key.pem"),
    )
    .unwrap();
    let tls_body = body.clone();
    let tls_server = thread::spawn(move || {
        let (tcp, _) = tls_listener.accept().unwrap();
        let _ = tcp.set_read_timeout(Some(Duration::from_secs(3)));
        let conn = rustls::ServerConnection::new(server_tls).unwrap();
        let mut tls = rustls::StreamOwned::new(conn, tcp);
        let head = read_http_head(&mut tls);
        let response = http_response("200 OK", &[("Cache-Control", "max-age=60")], &tls_body);
        let _ = tls.write_all(response.as_bytes());
        let _ = tls.flush();
        head
    });
    let proxy_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let proxy_addr = proxy_listener.local_addr().unwrap();
    let proxy_tls = axion_pgwire::load_tls_config(
        include_bytes!("fixtures/server_cert.pem"),
        include_bytes!("fixtures/server_key.pem"),
    )
    .unwrap();
    let proxy = thread::spawn(move || {
        let (tcp, _) = proxy_listener.accept().unwrap();
        let conn = rustls::ServerConnection::new(proxy_tls).unwrap();
        let mut tls = rustls::StreamOwned::new(conn, tcp);
        let _ = tls.sock.set_read_timeout(Some(Duration::from_secs(3)));
        let head = read_http_head(&mut tls);
        let target = head
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .unwrap_or("")
            .to_string();
        let mut upstream = TcpStream::connect(&target).unwrap();
        tls.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .unwrap();
        tls.flush().unwrap();
        // Relay the inner TLS tunnel using short blocking read timeouts so both
        // directions make progress without splitting the rustls connection.
        let _ = tls.sock.set_read_timeout(Some(Duration::from_millis(20)));
        let _ = upstream.set_read_timeout(Some(Duration::from_millis(20)));
        let _ = upstream.set_write_timeout(Some(Duration::from_secs(2)));
        let mut buf = [0u8; 16 * 1024];
        let mut client_open = true;
        let mut upstream_open = true;
        let deadline = Instant::now() + Duration::from_secs(4);
        while (client_open || upstream_open) && Instant::now() < deadline {
            if client_open {
                match tls.read(&mut buf) {
                    Ok(0) => client_open = false,
                    Ok(n) => {
                        upstream.write_all(&buf[..n]).unwrap();
                        upstream.flush().unwrap();
                    }
                    Err(err)
                        if matches!(
                            err.kind(),
                            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                        ) => {}
                    Err(_) => client_open = false,
                }
            }
            if upstream_open {
                match upstream.read(&mut buf) {
                    Ok(0) => upstream_open = false,
                    Ok(n) => {
                        tls.write_all(&buf[..n]).unwrap();
                        tls.flush().unwrap();
                    }
                    Err(err)
                        if matches!(
                            err.kind(),
                            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                        ) => {}
                    Err(_) => upstream_open = false,
                }
            }
        }
        head
    });
    let oidc = OidcConfig::jwks(format!("https://127.0.0.1:{}/jwks", tls_addr.port()))
        .with_tls_ca_pem(include_bytes!("fixtures/ca_cert.pem"))
        .unwrap()
        .with_https_proxy(format!("https://alice:secret@127.0.0.1:{}", proxy_addr.port()))
        .with_timeout(Duration::from_secs(3));
    let cfg = JwtConfig::new().with_oidc(oidc);
    assert_eq!(
        cfg.validate(&token(&k1, "alice", 4000), 1000).unwrap().user,
        "alice"
    );
    let head = proxy.join().unwrap();
    assert!(
        head.starts_with(&format!("CONNECT 127.0.0.1:{}", tls_addr.port())),
        "{head}"
    );
    let expected = format!("Proxy-Authorization: Basic {}", STANDARD.encode("alice:secret"));
    assert!(head.contains(&expected), "{head}");
    let target_head = tls_server.join().unwrap();
    assert!(target_head.starts_with("GET /jwks HTTP/1.1"), "{target_head}");
    assert!(
        !target_head.to_ascii_lowercase().contains("proxy-authorization"),
        "proxy credentials leaked to target: {target_head}"
    );
}
