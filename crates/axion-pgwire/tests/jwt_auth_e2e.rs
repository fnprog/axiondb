use std::collections::BTreeMap;
use std::io;
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use axion_hal::OsEnv;
use axion_pgwire::{JwtConfig, JwtError, PgClient, PgRole, PgServer, PgServerConfig};
use axion_schema::TableEngine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine as _;
use ring::{hmac, rand::SystemRandom, rsa, signature};

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("axiondb_pgwire_jwt_{tag}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn b64(data: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(data)
}

fn sign_hs256(header: &str, payload: &str, secret: &[u8]) -> String {
    let signing_input = format!("{}.{}", b64(header.as_bytes()), b64(payload.as_bytes()));
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
    let tag = hmac::sign(&key, signing_input.as_bytes());
    format!("{signing_input}.{}", b64(tag.as_ref()))
}

fn hs_token(sub: &str, role: &str, tenant: Option<&str>, extra: &str) -> String {
    let exp = now_secs() + 3600;
    let nbf = now_secs().saturating_sub(10);
    let tenant_field = tenant
        .map(|t| format!(",\"tenant\":\"{t}\""))
        .unwrap_or_default();
    let payload = format!(
        "{{\"sub\":\"{sub}\",\"iss\":\"axion-idp\",\"aud\":\"axiondb\",\"exp\":{exp},\"nbf\":{nbf},\"role\":\"{role}\"{tenant_field}{extra}}}"
    );
    sign_hs256(r#"{"alg":"HS256","typ":"JWT"}"#, &payload, b"jwt-secret")
}

#[test]
fn jwt_claims_roles_rls_scope_and_invalid_tokens_tcp() {
    let dir = temp_dir("hs256");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "jwt_db").unwrap()));
    let jwt = JwtConfig::new()
        .with_hs256_secret(b"jwt-secret".to_vec())
        .with_issuer("axion-idp")
        .with_audience("axiondb")
        .with_role_mapping("docs-writer", PgRole::ReadWrite)
        .with_role_mapping("docs-reader", PgRole::ReadOnly)
        .with_table_scopes_claim("tables")
        .with_service_class_claim("service_class");
    let config = PgServerConfig::default()
        .with_jwt(jwt)
        .with_tenant_policy("docs", "tenant")
        .with_claim_row_policy("team", "docs", "team");
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || {
        for _ in 0..8 {
            srv.accept_one().unwrap();
        }
    });

    let admin_token = hs_token("jwt-admin", "admin", None, "");
    let mut admin = PgClient::connect_with_jwt(
        TcpStream::connect(addr).unwrap(),
        "ignored",
        "axiondb",
        &admin_token,
        false,
    )
    .unwrap();
    assert!(admin
        .query("CREATE TABLE docs (id INT PRIMARY KEY, tenant TEXT NOT NULL, team TEXT NOT NULL, body TEXT NOT NULL);")
        .unwrap()
        .error
        .is_none());
    assert!(admin
        .query("CREATE TABLE secrets (id INT PRIMARY KEY, body TEXT NOT NULL);")
        .unwrap()
        .error
        .is_none());
    assert!(admin
        .query("INSERT INTO docs VALUES (1,'acme','alpha','a1'),(2,'acme','beta','b1'),(3,'globex','alpha','g1');")
        .unwrap()
        .error
        .is_none());
    assert!(admin
        .query("INSERT INTO secrets VALUES (1,'hidden');")
        .unwrap()
        .error
        .is_none());
    admin.close().unwrap();

    let writer_token = hs_token(
        "svc-acme",
        "docs-writer",
        Some("acme"),
        r#","team":"alpha","tables":["docs"],"service_class":"high""#,
    );
    let mut writer = PgClient::connect_with_jwt(
        TcpStream::connect(addr).unwrap(),
        "svc-acme",
        "axiondb",
        &writer_token,
        false,
    )
    .unwrap();
    let rows = writer
        .query("SELECT id, tenant, team, body FROM docs ORDER BY id;")
        .unwrap();
    assert!(rows.error.is_none(), "error: {:?}", rows.error);
    assert_eq!(rows.rows.len(), 1);
    assert_eq!(
        rows.rows[0],
        vec![
            Some("1".to_string()),
            Some("acme".to_string()),
            Some("alpha".to_string()),
            Some("a1".to_string()),
        ]
    );
    let scope_denied = writer.query("SELECT body FROM secrets;").unwrap();
    assert_eq!(scope_denied.error.as_ref().unwrap().0, "42501");
    assert!(scope_denied
        .error
        .as_ref()
        .unwrap()
        .1
        .contains("not scoped to table"));
    writer.close().unwrap();

    let reader_token = hs_token(
        "svc-reader",
        "docs-reader",
        Some("acme"),
        r#","team":"beta","tables":["docs"]"#,
    );
    let mut reader = PgClient::connect_with_jwt(
        TcpStream::connect(addr).unwrap(),
        "svc-reader",
        "axiondb",
        &reader_token,
        false,
    )
    .unwrap();
    let denied = reader
        .query("INSERT INTO docs VALUES (4,'acme','beta','bad');")
        .unwrap();
    assert_eq!(denied.error.as_ref().unwrap().0, "42501");
    let beta_rows = reader.query("SELECT id FROM docs;").unwrap();
    assert_eq!(beta_rows.rows, vec![vec![Some("2".to_string())]]);
    reader.close().unwrap();

    // Expired token.
    let expired_payload = format!(
        "{{\"sub\":\"old\",\"iss\":\"axion-idp\",\"aud\":\"axiondb\",\"exp\":{},\"role\":\"docs-reader\"}}",
        now_secs().saturating_sub(60)
    );
    let expired = sign_hs256(
        r#"{"alg":"HS256","typ":"JWT"}"#,
        &expired_payload,
        b"jwt-secret",
    );
    let expired_result = PgClient::connect_with_jwt(
        TcpStream::connect(addr).unwrap(),
        "old",
        "axiondb",
        &expired,
        false,
    );
    assert!(matches!(expired_result, Err(ref e) if e.kind() == io::ErrorKind::PermissionDenied));

    // Invalid signature.
    let bad_sig = sign_hs256(
        r#"{"alg":"HS256","typ":"JWT"}"#,
        &format!(
            "{{\"sub\":\"svc\",\"iss\":\"axion-idp\",\"aud\":\"axiondb\",\"exp\":{},\"role\":\"admin\"}}",
            now_secs() + 3600
        ),
        b"wrong-secret",
    );
    let bad_result = PgClient::connect_with_jwt(
        TcpStream::connect(addr).unwrap(),
        "svc",
        "axiondb",
        &bad_sig,
        false,
    );
    assert!(matches!(bad_result, Err(ref e) if e.kind() == io::ErrorKind::PermissionDenied));

    // Not-yet-valid token.
    let nbf_payload = format!(
        "{{\"sub\":\"future\",\"iss\":\"axion-idp\",\"aud\":\"axiondb\",\"exp\":{},\"nbf\":{},\"role\":\"docs-reader\"}}",
        now_secs() + 7200,
        now_secs() + 3600
    );
    let not_yet = sign_hs256(
        r#"{"alg":"HS256","typ":"JWT"}"#,
        &nbf_payload,
        b"jwt-secret",
    );
    let not_yet_result = PgClient::connect_with_jwt(
        TcpStream::connect(addr).unwrap(),
        "future",
        "axiondb",
        &not_yet,
        false,
    );
    assert!(matches!(not_yet_result, Err(ref e) if e.kind() == io::ErrorKind::PermissionDenied));

    // Wrong issuer and audience.
    let wrong_iss = sign_hs256(
        r#"{"alg":"HS256","typ":"JWT"}"#,
        &format!(
            "{{\"sub\":\"x\",\"iss\":\"evil-idp\",\"aud\":\"axiondb\",\"exp\":{},\"role\":\"docs-reader\"}}",
            now_secs() + 3600
        ),
        b"jwt-secret",
    );
    let wrong_iss_result = PgClient::connect_with_jwt(
        TcpStream::connect(addr).unwrap(),
        "x",
        "axiondb",
        &wrong_iss,
        false,
    );
    assert!(matches!(wrong_iss_result, Err(ref e) if e.kind() == io::ErrorKind::PermissionDenied));
    let wrong_aud = sign_hs256(
        r#"{"alg":"HS256","typ":"JWT"}"#,
        &format!(
            "{{\"sub\":\"x\",\"iss\":\"axion-idp\",\"aud\":\"other\",\"exp\":{},\"role\":\"docs-reader\"}}",
            now_secs() + 3600
        ),
        b"jwt-secret",
    );
    let wrong_aud_result = PgClient::connect_with_jwt(
        TcpStream::connect(addr).unwrap(),
        "x",
        "axiondb",
        &wrong_aud,
        false,
    );
    assert!(matches!(wrong_aud_result, Err(ref e) if e.kind() == io::ErrorKind::PermissionDenied));
    accept.join().unwrap();

    let metrics = server.metrics();
    assert!(metrics.get("pgwire_auth_success_total", &[("method", "jwt")]) >= 3);
    assert!(metrics.get("pgwire_auth_failures_total", &[("method", "jwt")]) >= 4);
    assert_eq!(
        metrics.get("pgwire_queries_by_class_total", &[("class", "high")]),
        1
    );
    let audit = server.audit_log().entries();
    assert!(audit
        .iter()
        .any(|entry| !entry.success && entry.detail.starts_with("28000:")));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn jwt_rs256_signature_and_static_jwks_validation() {
    // Test-only RSA keypair fixture (2048-bit, generated with openssl, not used in production).
    const PKCS8_B64: &str = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQCUmfG8cWTXRJgtPtw+u6VUjGDglCi7LgE7e6ikUtR0u1HU5ff2zI7XcOJRMyHpsjLS4py+X+iqTr90fxfA+cQeODm9GWw7OkD83XCTlbde9wOYf28Ivg5Awk2R4VEmK6adB98LBQnoxcMEQ7m7s22uxYh77xI017ZqXNitTV6fA5+Ey3B6WOnGy59uisc5dLCZdgBUoiDAbFE1GeFK8pb7roNfbyFV20khR1HGbxa9lMECp1Egv+TVN3HczA0QAnuvjtBvBptOLADKL86umeee+IFALDYytlS5iSksWRsXiktaSOzkdchSjrecw9MH7ILuIfBUwwDfbZq6lvFILrkLAgMBAAECggEABorV3xC0T9tFQo4HRFEem5+n5DtMT8axZzJaimGF2Qh7jH6oxsTaxRbDNVqlnj7/iH6m8qVmU5kun1e5GVXlvIQyhpDH+GjoKOSBlah8b5c7IUulp8zg88OaMVdU1fQLXH6Bjgqlal91O+AqHTQZGsi3lD1CSpv0pq96b/woCPgep2FSyWeAWrskgA1qBUpRU3XA7JzcY/hw7qpDzPghzXjmrgqVkWTgB3AtDT67XYViEGSsn2269kTQ222xjyxb3Y6woBmHrPy0PZqR5hKE2VRmGLm948L43KgdUikYv0Hx6DI1F8gYY8GY/aUIw8cRqTihsXvAai1KDEnvcA3PAQKBgQDQgvadOsH9dvNBX/8py9ejThfieoEzo/wc2N0Pb0+QKFzBSLwTFAB8Cj87OXZ9XoQb9DPxm4woTJ3TrgvPgRT+4RADFcdiWm8cO21iaNSj4sd2DEGfIUekEKK/pOPJdgV+PDL2hrtUnB0eY8+OUql0Q0ogaUTmyf3KfiThUH+xyQKBgQC2cfsy1DUNPNf2YS9k4LBW1lU1xnNpA+Bj/vh145GglzhPbpohEZu9VA5QgnYt0JDrDOgLZnjZCzjtL1pMCEBDncQM3VCDnMEK6yN4/ez9mNPf7HpUGHQx4C1z+WcZ/67QANsNnOnBr2fzMoEvlCchGKh4bWAfPHFU0/0WpwLeMwKBgDH58dolpzF1PUDCHYqLDRhbM2ZZLnaOK3NOl02HxG4s/m5lXI7GEIeqfRVY5ImQCeIZWgni2mkeVAXUhYgqzDl7ADd9FNkCC/ecVs9riOvvAxfMQD4/38f3JMsCXoZ+/zoOe7iS+nuBH4mVKr5WGb+AEVhLYvReHbJXIcfPX4vhAoGBAJ4hjssQeOb/XGPU+kIiKVUqsnJIjlFwJbYmEW4Ej300dH8MaxTMcUMZLssDOLEe++xupFT1PTtJ6c5SY55Q7HpurLVFwXpBjGQNSBKfbCClrMaB7ckj5Nox5tOFUKKNJRRuGW7kGQtiH+P/W09ExuF9wM+YZV7NgaE3mD5hBTBXAoGAWsf0BFaL2PegJ15C348AdK65Zn2wdMFOerZfo2CLttF+Qs/2t9rbKTstTdepnsjHiKiGHb2fJy2zPtPx4J4IWaCnrERAuJGX2RG6DtgWu9CQNQu0z4MJPkurt4L9St0vmAIao1cWIe1alNDJYqpdIWKkEcn4etnVJWsBPuQTtqo=";
    const N_B64: &str = "lJnxvHFk10SYLT7cPrulVIxg4JQouy4BO3uopFLUdLtR1OX39syO13DiUTMh6bIy0uKcvl_oqk6_dH8XwPnEHjg5vRlsOzpA_N1wk5W3XvcDmH9vCL4OQMJNkeFRJiumnQffCwUJ6MXDBEO5u7NtrsWIe-8SNNe2alzYrU1enwOfhMtweljpxsufborHOXSwmXYAVKIgwGxRNRnhSvKW-66DX28hVdtJIUdRxm8WvZTBAqdRIL_k1Tdx3MwNEAJ7r47QbwabTiwAyi_OrpnnnviBQCw2MrZUuYkpLFkbF4pLWkjs5HXIUo63nMPTB-yC7iHwVMMA322aupbxSC65Cw";
    const E_B64: &str = "AQAB";
    let der = STANDARD.decode(PKCS8_B64).unwrap();
    let key_pair = rsa::KeyPair::from_pkcs8(&der).unwrap();
    let jwks = format!(
        "{{\"keys\":[{{\"kty\":\"RSA\",\"kid\":\"rsa1\",\"use\":\"sig\",\"alg\":\"RS256\",\"n\":\"{N_B64}\",\"e\":\"{E_B64}\"}}]}}"
    );
    let cfg = JwtConfig::new()
        .with_jwks_json(&jwks)
        .unwrap()
        .with_issuer("axion-idp")
        .with_audience("axiondb");
    let claims = BTreeMap::from([("sub", "rsa-user"), ("tenant", "acme")]);
    let _ = claims;
    let payload = format!(
        "{{\"sub\":\"rsa-user\",\"iss\":\"axion-idp\",\"aud\":\"axiondb\",\"exp\":{},\"roles\":[\"reader\",\"editor\"],\"tenant\":\"acme\"}}",
        now_secs() + 3600
    );
    let signing_input = format!(
        "{}.{}",
        b64(br#"{"alg":"RS256","kid":"rsa1","typ":"JWT"}"#),
        b64(payload.as_bytes())
    );
    let rng = SystemRandom::new();
    let mut sig = vec![0u8; key_pair.public().modulus_len()];
    key_pair
        .sign(
            &signature::RSA_PKCS1_SHA256,
            &rng,
            signing_input.as_bytes(),
            &mut sig,
        )
        .unwrap();
    let token = format!("{signing_input}.{}", b64(&sig));
    let identity = cfg.validate(&token, now_secs()).unwrap();
    assert_eq!(identity.user, "rsa-user");
    assert_eq!(identity.role, PgRole::ReadWrite);
    assert_eq!(identity.tenant.as_deref(), Some("acme"));

    // Tampered signature fails.
    let mut bad = token.clone().into_bytes();
    let last = bad.len() - 2;
    bad[last] = if bad[last] == b'A' { b'B' } else { b'A' };
    assert_eq!(
        cfg.validate(&String::from_utf8(bad).unwrap(), now_secs())
            .unwrap_err(),
        JwtError::InvalidSignature
    );
    // Unknown kid fails.
    let unknown_kid = format!(
        "{}.{}",
        b64(br#"{"alg":"RS256","kid":"missing"}"#),
        b64(payload.as_bytes())
    );
    assert!(matches!(
        cfg.validate(&format!("{unknown_kid}.{}", b64(&sig)), now_secs()),
        Err(JwtError::UnknownKey(_))
    ));
    let _ = N_B64;
}
