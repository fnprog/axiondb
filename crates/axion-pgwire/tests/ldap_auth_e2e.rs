use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;

use axion_hal::OsEnv;
use axion_pgwire::{
    ApiKeySpec, AuthenticatedIdentity, LdapAuthenticator, LdapConfig, PgClient, PgRole, PgServer,
    PgServerConfig, StaticAuthenticator,
};
use axion_schema::TableEngine;

fn temp_dir(tag: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("axiondb_pgwire_ldap_{tag}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn read_ldap_request(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut header = [0u8; 2];
    stream.read_exact(&mut header)?;
    let len = if header[1] & 0x80 == 0 {
        header[1] as usize
    } else {
        let count = (header[1] & 0x7f) as usize;
        let mut len_bytes = vec![0u8; count];
        stream.read_exact(&mut len_bytes)?;
        len_bytes
            .iter()
            .fold(0usize, |acc, b| (acc << 8) | *b as usize)
    };
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body)?;
    let mut out = header.to_vec();
    out.extend_from_slice(&body);
    Ok(out)
}

fn send_bind_result(stream: &mut TcpStream, code: u8) -> io::Result<()> {
    // LDAPMessage ::= SEQUENCE { messageID 1, BindResponse [APPLICATION 1] { ENUM resultCode, "" , "" } }
    let bind_resp = [0x61, 0x07, 0x0a, 0x01, code, 0x04, 0x00, 0x04, 0x00];
    let mut message = vec![0x02, 0x01, 0x01];
    message.extend_from_slice(&bind_resp);
    let mut out = vec![0x30, message.len() as u8];
    out.extend_from_slice(&message);
    stream.write_all(&out)?;
    stream.flush()
}

#[test]
fn ldap_simple_bind_group_mapping_and_tenant_rls_tcp() {
    let dir = temp_dir("ldap");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "ldap_db").unwrap()));
    let ldap_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let ldap_addr = ldap_listener.local_addr().unwrap();
    let ldap_server = thread::spawn(move || {
        for _ in 0..2 {
            let (mut stream, _) = ldap_listener.accept().unwrap();
            let request = read_ldap_request(&mut stream).unwrap();
            let code = if request.windows(7).any(|w| w == b"good-pw") {
                0
            } else {
                49
            };
            send_bind_result(&mut stream, code).unwrap();
        }
    });
    let ldap = LdapAuthenticator::new(
        LdapConfig::new(ldap_addr.to_string(), "dc=example,dc=org")
            .with_group_membership("alice", ["editors"])
            .with_group_role("editors", PgRole::ReadWrite)
            .with_group_tenant("editors", "acme")
            .with_service_class("high"),
    );
    let config = PgServerConfig::default()
        .with_authenticator(Arc::new(ldap))
        .with_tenant_policy("docs", "tenant");
    let admin_key = config
        .api_keys
        .create(ApiKeySpec::new("admin", PgRole::Admin).with_id("adm"))
        .unwrap();
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || {
        for _ in 0..4 {
            srv.accept_one().unwrap();
        }
    });

    let mut admin = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "admin",
        "axiondb",
        &admin_key.api_key,
        false,
    )
    .unwrap();
    assert!(admin
        .query("CREATE TABLE docs (id INT PRIMARY KEY, tenant TEXT NOT NULL, body TEXT NOT NULL);")
        .unwrap()
        .error
        .is_none());
    assert!(admin
        .query("INSERT INTO docs VALUES (1,'acme','a1'),(2,'globex','g1');")
        .unwrap()
        .error
        .is_none());
    admin.close().unwrap();

    let wrong = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "alice",
        "axiondb",
        Some("bad-pw"),
        false,
    );
    assert!(matches!(wrong, Err(ref e) if e.kind() == io::ErrorKind::PermissionDenied));

    let mut alice = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "alice",
        "axiondb",
        Some("good-pw"),
        false,
    )
    .unwrap();
    let rows = alice
        .query("SELECT id, tenant, body FROM docs ORDER BY id;")
        .unwrap();
    assert!(rows.error.is_none(), "error: {:?}", rows.error);
    assert_eq!(
        rows.rows,
        vec![vec![
            Some("1".to_string()),
            Some("acme".to_string()),
            Some("a1".to_string()),
        ]]
    );
    assert!(alice
        .query("INSERT INTO docs VALUES (3,'acme','a2');")
        .unwrap()
        .error
        .is_none());
    let cross = alice
        .query("INSERT INTO docs VALUES (4,'globex','bad');")
        .unwrap();
    assert_eq!(cross.error.as_ref().unwrap().0, "42501");
    alice.close().unwrap();

    // A missing password never reaches the LDAP server and is rejected in PGWire cleartext auth.
    let missing_pw = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "alice",
        "axiondb",
        None,
        false,
    );
    assert!(matches!(missing_pw, Err(ref e) if e.kind() == io::ErrorKind::PermissionDenied));
    accept.join().unwrap();
    ldap_server.join().unwrap();

    let metrics = server.metrics();
    assert!(metrics.get("pgwire_auth_success_total", &[("method", "ldap")]) >= 1);
    assert!(metrics.get("pgwire_auth_failures_total", &[("method", "ldap")]) >= 1);
    assert!(metrics.get("pgwire_queries_by_class_total", &[("class", "high")]) >= 2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn static_authenticator_identity_claims_and_rls_tcp() {
    let dir = temp_dir("static");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(
        TableEngine::open(&mut env, "static_db").unwrap(),
    ));
    let identity = {
        let mut id = AuthenticatedIdentity::new("svc-beta", PgRole::ReadOnly);
        id.tenant = Some("acme".to_string());
        id.claims = BTreeMap::from([("team".to_string(), "beta".to_string())]);
        id.table_scopes = vec!["docs".to_string()];
        id
    };
    let auth = StaticAuthenticator::new().with_user_identity("svc-beta", "pw-beta", identity);
    let config = PgServerConfig::default()
        .with_authenticator(Arc::new(auth))
        .with_tenant_policy("docs", "tenant")
        .with_claim_row_policy("team", "docs", "team");
    let admin_key = config
        .api_keys
        .create(ApiKeySpec::new("admin", PgRole::Admin).with_id("adm"))
        .unwrap();
    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || {
        for _ in 0..3 {
            srv.accept_one().unwrap();
        }
    });
    let mut admin = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "admin",
        "axiondb",
        &admin_key.api_key,
        false,
    )
    .unwrap();
    assert!(admin
        .query("CREATE TABLE docs (id INT PRIMARY KEY, tenant TEXT NOT NULL, team TEXT NOT NULL, body TEXT NOT NULL);")
        .unwrap()
        .error
        .is_none());
    assert!(admin
        .query("INSERT INTO docs VALUES (1,'acme','beta','b1'),(2,'acme','alpha','a1');")
        .unwrap()
        .error
        .is_none());
    admin.close().unwrap();

    let wrong = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "svc-beta",
        "axiondb",
        Some("wrong"),
        false,
    );
    assert!(matches!(wrong, Err(ref e) if e.kind() == io::ErrorKind::PermissionDenied));

    let mut client = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "svc-beta",
        "axiondb",
        Some("pw-beta"),
        false,
    )
    .unwrap();
    let rows = client
        .query("SELECT id, body FROM docs ORDER BY id;")
        .unwrap();
    assert!(rows.error.is_none(), "error: {:?}", rows.error);
    assert_eq!(
        rows.rows,
        vec![vec![Some("1".to_string()), Some("b1".to_string())]]
    );
    let denied = client
        .query("INSERT INTO docs VALUES (3,'acme','beta','x');")
        .unwrap();
    assert_eq!(denied.error.as_ref().unwrap().0, "42501");
    client.close().unwrap();
    accept.join().unwrap();
    assert_eq!(
        server.metrics().get(
            "pgwire_auth_success_total",
            &[("method", "static_password")]
        ),
        1
    );
    let _ = std::fs::remove_dir_all(&dir);
}
