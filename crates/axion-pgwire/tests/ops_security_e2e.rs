use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;

use axion_hal::OsEnv;
use axion_pgwire::{
    ApiKeySpec, PgAuthConfig, PgClient, PgRole, PgServer, PgServerConfig, QuotaLimits,
    SQLSTATE_QUOTA_EXCEEDED,
};
use axion_schema::TableEngine;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("axiondb_pgwire_ops_{tag}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn http_request(addr: SocketAddr, request: &str) -> String {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    stream.flush().unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

#[test]
fn test_api_key_auth_rbac_scopes_and_revocation_tcp() {
    let dir = temp_dir("apikey");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "api_db").unwrap()));
    let config = PgServerConfig {
        auth: Some(
            PgAuthConfig::new().with_user_role("scram_admin", "pw", PgRole::Admin),
        ),
        tls: None,
        require_tls: false,
        row_policies: BTreeMap::new(),
        ..PgServerConfig::default()
    };
    let admin_created = config
        .api_keys
        .create(ApiKeySpec::new("admin", PgRole::Admin).with_id("adm"))
        .unwrap();
    let reader_created = config
        .api_keys
        .create(
            ApiKeySpec::new("reader", PgRole::ReadOnly)
                .with_id("rd")
                .with_tables(["docs"]),
        )
        .unwrap();
    let writer_created = config
        .api_keys
        .create(
            ApiKeySpec::new("writer", PgRole::ReadWrite)
                .with_id("wr")
                .with_tables(["docs"]),
        )
        .unwrap();
    let expired = config
        .api_keys
        .create(
            ApiKeySpec::new("old", PgRole::Admin)
                .with_id("exp")
                .with_expires_at(1),
        )
        .unwrap();
    assert!(!config.api_keys.to_json().contains(&admin_created.api_key));
    assert!(!config.api_keys.to_json().contains("hash"));
    assert_eq!(config.api_keys.len(), 4);

    let server = Arc::new(
        PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap(),
    );
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || {
        for _ in 0..7 {
            srv.accept_one().unwrap();
        }
    });

    // Malformed and expired API keys are rejected at startup.
    let malformed = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "admin",
        "axiondb",
        "not-a-key",
        false,
    );
    assert!(matches!(malformed, Err(ref e) if e.kind() == io::ErrorKind::PermissionDenied));
    let expired_attempt = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "old",
        "axiondb",
        &expired.api_key,
        false,
    );
    assert!(matches!(
        expired_attempt,
        Err(ref e) if e.kind() == io::ErrorKind::PermissionDenied
    ));

    // Existing SCRAM auth continues to work alongside API keys.
    let mut scram = PgClient::connect_with_password(
        TcpStream::connect(addr).unwrap(),
        "scram_admin",
        "axiondb",
        Some("pw"),
        false,
    )
    .unwrap();
    assert!(scram.query("SELECT 1;").unwrap().error.is_none());
    scram.close().unwrap();

    let mut admin = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "ignored-user",
        "axiondb",
        &admin_created.api_key,
        false,
    )
    .unwrap();
    assert!(admin
        .query("CREATE TABLE docs (id INT PRIMARY KEY, body TEXT NOT NULL);")
        .unwrap()
        .error
        .is_none());
    assert!(admin
        .query("CREATE TABLE secrets (id INT PRIMARY KEY, body TEXT NOT NULL);")
        .unwrap()
        .error
        .is_none());
    assert!(admin
        .query("INSERT INTO docs VALUES (1, 'hello');")
        .unwrap()
        .error
        .is_none());
    assert!(admin
        .query("INSERT INTO secrets VALUES (1, 'hidden');")
        .unwrap()
        .error
        .is_none());
    let keys = admin.query("SHOW API_KEYS;").unwrap();
    assert!(keys.error.is_none(), "error: {:?}", keys.error);
    assert_eq!(keys.columns, vec![
        "id", "user", "role", "tenant", "tables", "indexes", "claims", "created_at",
        "expires_at", "revoked"
    ]);
    assert_eq!(keys.rows.len(), 4);
    assert!(keys.rows.iter().any(|row| row[0].as_deref() == Some("adm")));
    admin.close().unwrap();

    let mut reader = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "reader",
        "axiondb",
        &reader_created.api_key,
        false,
    )
    .unwrap();
    let allowed = reader.query("SELECT body FROM docs WHERE id = 1;").unwrap();
    assert!(allowed.error.is_none());
    assert_eq!(allowed.rows, vec![vec![Some("hello".to_string())]]);
    let role_denied = reader.query("INSERT INTO docs VALUES (2, 'x');").unwrap();
    assert_eq!(role_denied.error.as_ref().unwrap().0, "42501");
    let scope_denied = reader.query("SELECT body FROM secrets;").unwrap();
    assert_eq!(scope_denied.error.as_ref().unwrap().0, "42501");
    assert!(scope_denied
        .error
        .as_ref()
        .unwrap()
        .1
        .contains("not scoped to table"));
    let show_denied = reader.query("SHOW API_KEYS;").unwrap();
    assert_eq!(show_denied.error.as_ref().unwrap().0, "42501");
    reader.close().unwrap();

    let mut writer = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "writer",
        "axiondb",
        &writer_created.api_key,
        false,
    )
    .unwrap();
    assert!(writer
        .query("INSERT INTO docs VALUES (2, 'writer');")
        .unwrap()
        .error
        .is_none());
    let write_scope_denied = writer.query("INSERT INTO secrets VALUES (2, 'bad');").unwrap();
    assert_eq!(write_scope_denied.error.as_ref().unwrap().0, "42501");
    writer.close().unwrap();

    assert!(server.api_keys().revoke("rd"));
    let revoked = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "reader",
        "axiondb",
        &reader_created.api_key,
        false,
    );
    assert!(matches!(revoked, Err(ref e) if e.kind() == io::ErrorKind::PermissionDenied));
    accept.join().unwrap();

    let list = server.api_keys().list();
    assert_eq!(list.len(), 4);
    let rd = list.iter().find(|meta| meta.id == "rd").unwrap();
    assert!(rd.revoked);
    assert_eq!(rd.tables, vec!["docs"]);
    assert!(list.iter().all(|meta| !meta.id.is_empty()));
    let audit = server.audit_log().entries();
    assert!(audit.iter().any(|e| e.detail.contains("28000")));
    let metrics = server.metrics();
    assert!(metrics.get("pgwire_auth_failures_total", &[("method", "api_key")]) >= 2);
    assert!(metrics.get("pgwire_auth_success_total", &[("method", "api_key")]) >= 2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_tenant_token_claim_injection_and_isolation_tcp() {
    let dir = temp_dir("tenant");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "tenant_db").unwrap()));
    let config = PgServerConfig::default()
        .with_tenant_policy("docs", "tenant")
        .with_claim_row_policy("team", "docs", "team");
    let admin_key = config
        .api_keys
        .create(ApiKeySpec::new("admin", PgRole::Admin).with_id("adm"))
        .unwrap();
    let acme = config
        .api_keys
        .create(
            ApiKeySpec::new("svc-acme", PgRole::ReadWrite)
                .with_id("acme-token")
                .with_tenant("acme")
                .with_claim("team", "alpha")
                .with_tables(["docs"]),
        )
        .unwrap();
    let beta = config
        .api_keys
        .create(
            ApiKeySpec::new("svc-beta", PgRole::ReadWrite)
                .with_id("beta-token")
                .with_tenant("acme")
                .with_claim("team", "beta")
                .with_tables(["docs"]),
        )
        .unwrap();
    let tenantless = config
        .api_keys
        .create(
            ApiKeySpec::new("wanderer", PgRole::ReadWrite)
                .with_id("no-tenant")
                .with_tables(["docs"]),
        )
        .unwrap();

    let server = Arc::new(
        PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap(),
    );
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || {
        for _ in 0..5 {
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
        .query(
            "INSERT INTO docs VALUES
                (1, 'acme', 'alpha', 'a1'),
                (2, 'acme', 'beta', 'b1'),
                (3, 'globex', 'alpha', 'g1');",
        )
        .unwrap()
        .error
        .is_none());
    admin.close().unwrap();

    let mut acme_client = PgClient::connect_with_tenant_token(
        TcpStream::connect(addr).unwrap(),
        "axiondb",
        &acme.api_key,
        false,
    )
    .unwrap();
    let rows = acme_client
        .query("SELECT id, tenant, team, body FROM docs ORDER BY id;")
        .unwrap();
    assert!(rows.error.is_none(), "error: {:?}", rows.error);
    assert_eq!(
        rows.rows,
        vec![vec![
            Some("1".to_string()),
            Some("acme".to_string()),
            Some("alpha".to_string()),
            Some("a1".to_string()),
        ]]
    );
    assert!(acme_client
        .query("INSERT INTO docs VALUES (4, 'acme', 'alpha', 'a2');")
        .unwrap()
        .error
        .is_none());
    let cross_tenant = acme_client
        .query("INSERT INTO docs VALUES (5, 'globex', 'alpha', 'bad');")
        .unwrap();
    assert_eq!(cross_tenant.error.as_ref().unwrap().0, "42501");
    acme_client.close().unwrap();

    let mut beta_client = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "svc-beta",
        "axiondb",
        &beta.api_key,
        false,
    )
    .unwrap();
    let beta_rows = beta_client
        .query("SELECT id, team FROM docs ORDER BY id;")
        .unwrap();
    assert_eq!(
        beta_rows.rows,
        vec![vec![Some("2".to_string()), Some("beta".to_string())]]
    );
    beta_client.close().unwrap();

    let mut no_tenant = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "wanderer",
        "axiondb",
        &tenantless.api_key,
        false,
    )
    .unwrap();
    let denied = no_tenant.query("SELECT id FROM docs;").unwrap();
    assert_eq!(denied.error.as_ref().unwrap().0, "42501");
    assert!(denied
        .error
        .as_ref()
        .unwrap()
        .1
        .contains("tenant claim required"));
    no_tenant.close().unwrap();

    // A non-tenant key is rejected when presented as a tenant token.
    let rejected = PgClient::connect_with_tenant_token(
        TcpStream::connect(addr).unwrap(),
        "axiondb",
        &tenantless.api_key,
        false,
    );
    assert!(matches!(rejected, Err(ref e) if e.kind() == io::ErrorKind::PermissionDenied));
    accept.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_queries_rows_bytes_and_tenant_quotas_with_metrics_and_audit() {
    let dir = temp_dir("quotas");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "quota_db").unwrap()));
    let config = PgServerConfig::default()
        .with_quota("writer", QuotaLimits::new().with_max_queries(2))
        .with_quota("rowuser", QuotaLimits::new().with_max_rows(2))
        .with_role_quota(PgRole::ReadOnly, QuotaLimits::new().with_max_bytes(10))
        .with_tenant_quota("acme", QuotaLimits::new().with_max_queries(1));
    let admin_key = config
        .api_keys
        .create(ApiKeySpec::new("admin", PgRole::Admin).with_id("adm"))
        .unwrap();
    let writer_key = config
        .api_keys
        .create(
            ApiKeySpec::new("writer", PgRole::ReadWrite)
                .with_id("wr")
                .with_tables(["q"]),
        )
        .unwrap();
    let row_key = config
        .api_keys
        .create(
            ApiKeySpec::new("rowuser", PgRole::ReadOnly)
                .with_id("rw")
                .with_tables(["q"]),
        )
        .unwrap();
    let reader_key = config
        .api_keys
        .create(
            ApiKeySpec::new("reader", PgRole::ReadOnly)
                .with_id("rd")
                .with_tables(["q"]),
        )
        .unwrap();
    let acme_key = config
        .api_keys
        .create(
            ApiKeySpec::new("tenant-user", PgRole::ReadOnly)
                .with_id("acme")
                .with_tenant("acme")
                .with_tables(["q"]),
        )
        .unwrap();

    let server = Arc::new(
        PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap(),
    );
    let addr = server.local_addr().unwrap();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || {
        for _ in 0..6 {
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
        .query("CREATE TABLE q (id INT PRIMARY KEY, v TEXT NOT NULL);")
        .unwrap()
        .error
        .is_none());
    assert!(admin
        .query("INSERT INTO q VALUES (1, 'abcdefghij'), (2, 'klmnopqrst'), (3, 'uvwxyz0123');")
        .unwrap()
        .error
        .is_none());
    admin.close().unwrap();

    let mut writer = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "writer",
        "axiondb",
        &writer_key.api_key,
        false,
    )
    .unwrap();
    assert!(writer.query("SELECT id FROM q WHERE id = 1;").unwrap().error.is_none());
    assert!(writer.query("SELECT id FROM q WHERE id = 2;").unwrap().error.is_none());
    let denied = writer.query("SELECT id FROM q WHERE id = 3;").unwrap();
    let (code, message) = denied.error.as_ref().unwrap();
    assert_eq!(code, SQLSTATE_QUOTA_EXCEEDED);
    assert!(message.contains("quota exceeded for writer: queries limit 2"));
    let shown = writer.query("SHOW QUOTAS;").unwrap();
    assert!(shown.error.is_none());
    assert_eq!(shown.rows.len(), 1);
    assert_eq!(shown.rows[0][0].as_deref(), Some("writer"));
    assert_eq!(shown.rows[0][1].as_deref(), Some("2"));
    assert_eq!(shown.rows[0][4].as_deref(), Some("2"));
    writer.close().unwrap();

    let mut row_user = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "rowuser",
        "axiondb",
        &row_key.api_key,
        false,
    )
    .unwrap();
    assert!(row_user.query("SELECT id FROM q WHERE id = 1;").unwrap().error.is_none());
    assert!(row_user.query("SELECT id FROM q WHERE id = 2;").unwrap().error.is_none());
    let denied = row_user.query("SELECT id FROM q WHERE id = 3;").unwrap();
    assert_eq!(denied.error.as_ref().unwrap().0, SQLSTATE_QUOTA_EXCEEDED);
    assert!(denied.error.as_ref().unwrap().1.contains("rows limit 2"));
    row_user.close().unwrap();

    let mut reader = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "reader",
        "axiondb",
        &reader_key.api_key,
        false,
    )
    .unwrap();
    let denied = reader
        .query("SELECT v FROM q WHERE id = 1;")
        .unwrap();
    assert_eq!(denied.error.as_ref().unwrap().0, SQLSTATE_QUOTA_EXCEEDED);
    assert!(denied.error.as_ref().unwrap().1.contains("bytes limit 10"));
    reader.close().unwrap();

    let mut tenant_client = PgClient::connect_with_tenant_token(
        TcpStream::connect(addr).unwrap(),
        "axiondb",
        &acme_key.api_key,
        false,
    )
    .unwrap();
    assert!(tenant_client
        .query("SELECT id FROM q WHERE id = 1;")
        .unwrap()
        .error
        .is_none());
    let denied = tenant_client.query("SELECT id FROM q WHERE id = 1;").unwrap();
    assert_eq!(denied.error.as_ref().unwrap().0, SQLSTATE_QUOTA_EXCEEDED);
    assert!(denied
        .error
        .as_ref()
        .unwrap()
        .1
        .contains("tenant:acme"));
    tenant_client.close().unwrap();

    // Reset a subject's counters and verify the budget is restored.
    assert_eq!(server.quotas().usage("writer").queries, 2);
    assert!(server.quotas().reset("writer"));
    let mut writer2 = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "writer",
        "axiondb",
        &writer_key.api_key,
        false,
    )
    .unwrap();
    assert!(writer2.query("SELECT id FROM q WHERE id = 1;").unwrap().error.is_none());
    writer2.close().unwrap();
    accept.join().unwrap();

    assert_eq!(server.quotas().usage("writer").queries, 1);
    assert_eq!(server.quotas().usage("rowuser").rows, 2);
    assert_eq!(server.quotas().usage("tenant:acme").queries, 1);
    let metrics = server.metrics();
    assert_eq!(
        metrics.get(
            "pgwire_quota_rejections_total",
            &[("subject", "writer"), ("resource", "queries")]
        ),
        1
    );
    assert_eq!(
        metrics.get(
            "pgwire_quota_rejections_total",
            &[("subject", "rowuser"), ("resource", "rows")]
        ),
        1
    );
    assert_eq!(
        metrics.get(
            "pgwire_quota_rejections_total",
            &[("subject", "reader"), ("resource", "bytes")]
        ),
        1
    );
    assert_eq!(
        metrics.get(
            "pgwire_quota_rejections_total",
            &[("subject", "tenant:acme"), ("resource", "queries")]
        ),
        1
    );
    let audit = server.audit_log().entries();
    let quota_failures: Vec<_> = audit
        .iter()
        .filter(|entry| !entry.success && entry.detail.starts_with("53400:"))
        .collect();
    assert_eq!(quota_failures.len(), 4);
    assert!(quota_failures
        .iter()
        .any(|entry| entry.user == "writer" && entry.detail.contains("queries limit 2")));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_admin_http_surface_health_metrics_config_audit_keys_and_quotas() {
    let dir = temp_dir("admin");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "admin_db").unwrap()));
    let config = PgServerConfig::default()
        .with_admin_token("top-secret")
        .with_quota("writer", QuotaLimits::new().with_max_queries(5));
    let admin_key = config
        .api_keys
        .create(ApiKeySpec::new("admin", PgRole::Admin).with_id("adm"))
        .unwrap();
    let server = Arc::new(
        PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap(),
    );
    let addr = server.local_addr().unwrap();
    let admin = server.spawn_admin_http_server("127.0.0.1:0").unwrap();
    let admin_addr = admin.local_addr();

    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || srv.accept_one().unwrap());
    let mut client = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "admin",
        "axiondb",
        &admin_key.api_key,
        false,
    )
    .unwrap();
    assert!(client.query("SELECT 1;").unwrap().error.is_none());
    client.close().unwrap();
    accept.join().unwrap();

    let health = http_request(admin_addr, "GET /health HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(health.starts_with("HTTP/1.1 200 OK"));
    assert!(health.contains("{\"status\":\"ok\"}"));

    let unauthorized = http_request(admin_addr, "GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(unauthorized.starts_with("HTTP/1.1 401 Unauthorized"));
    let wrong_token = http_request(
        admin_addr,
        "GET /metrics HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer nope\r\n\r\n",
    );
    assert!(wrong_token.starts_with("HTTP/1.1 401 Unauthorized"));

    let metrics = http_request(
        admin_addr,
        "GET /metrics HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer top-secret\r\n\r\n",
    );
    assert!(metrics.starts_with("HTTP/1.1 200 OK"));
    assert!(metrics.contains("pgwire_queries_total"));
    assert!(metrics.contains("pgwire_auth_success_total"));

    let audit = http_request(
        admin_addr,
        "GET /audit HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer top-secret\r\n\r\n",
    );
    assert!(audit.contains("{\"entries\":["));
    assert!(audit.contains("SELECT 1;"));
    assert!(audit.contains("\"user\":\"admin\""));

    let config_resp = http_request(
        admin_addr,
        "GET /config HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer top-secret\r\n\r\n",
    );
    assert!(config_resp.contains("\"auth_required\":true"));
    assert!(config_resp.contains("\"api_key_count\":1"));
    assert!(config_resp.contains("\"admin_auth_required\":true"));

    let keys = http_request(
        admin_addr,
        "GET /keys HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer top-secret\r\n\r\n",
    );
    assert!(keys.contains("\"id\":\"adm\""));
    assert!(!keys.contains(&admin_key.api_key));
    assert!(!keys.contains("hash"));

    let quotas = http_request(
        admin_addr,
        "GET /quotas HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer top-secret\r\n\r\n",
    );
    assert!(quotas.contains("\"writer\""));
    assert!(quotas.contains("\"max_queries\":5"));

    let revoke = http_request(
        admin_addr,
        "POST /keys/adm/revoke HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer top-secret\r\n\r\n",
    );
    assert!(revoke.starts_with("HTTP/1.1 200 OK"));
    assert!(revoke.contains("\"revoked\":true"));
    assert!(server.api_keys().get("adm").unwrap().revoked);
    let missing_revoke = http_request(
        admin_addr,
        "POST /keys/missing/revoke HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer top-secret\r\n\r\n",
    );
    assert!(missing_revoke.starts_with("HTTP/1.1 404 Not Found"));

    let reset = http_request(
        admin_addr,
        "POST /quotas/writer/reset HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer top-secret\r\n\r\n",
    );
    assert!(reset.starts_with("HTTP/1.1 200 OK"));
    assert!(reset.contains("\"reset\":\"writer\""));

    let malformed = http_request(admin_addr, "BROKEN\r\n\r\n");
    assert!(malformed.starts_with("HTTP/1.1 400 Bad Request"));
    let method_not_allowed = http_request(
        admin_addr,
        "POST /metrics HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer top-secret\r\n\r\n",
    );
    assert!(method_not_allowed.starts_with("HTTP/1.1 405 Method Not Allowed"));
    let not_found = http_request(
        admin_addr,
        "GET /unknown HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer top-secret\r\n\r\n",
    );
    assert!(not_found.starts_with("HTTP/1.1 404 Not Found"));

    let _ = std::fs::remove_dir_all(&dir);
}
