use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;

use axion_hal::OsEnv;
use axion_metrics::{QosLimits, ServiceClass};
use axion_pgwire::{
    ApiKeySpec, PgClient, PgRole, PgServer, PgServerConfig, SQLSTATE_QUOTA_EXCEEDED,
};
use axion_schema::TableEngine;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("axiondb_pgwire_qos_{tag}_{}", std::process::id()));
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
fn qos_per_query_caps_timeouts_cancellation_concurrency_and_admin_tcp() {
    let dir = temp_dir("all");
    let mut env = OsEnv::new(dir.clone()).unwrap();
    let engine = Arc::new(Mutex::new(TableEngine::open(&mut env, "qos_db").unwrap()));
    let config = PgServerConfig::default()
        .with_admin_token("admin-secret")
        .with_qos_subject("rowuser", QosLimits::new().with_max_rows_per_query(1))
        .with_qos_subject("byteuser", QosLimits::new().with_max_bytes_per_query(4))
        .with_qos_subject("timeoutuser", QosLimits::new().with_query_timeout_ms(0))
        .with_qos_subject("concuser", QosLimits::new().with_max_concurrent(1))
        .with_qos_class(
            ServiceClass::High,
            QosLimits::new().with_max_rows_per_query(1),
        )
        .with_qos_tenant("acme", QosLimits::new().with_max_concurrent(1));
    let qos = Arc::clone(&config.qos);
    let admin_key = config
        .api_keys
        .create(ApiKeySpec::new("admin", PgRole::Admin).with_id("adm"))
        .unwrap();
    let row_key = config
        .api_keys
        .create(
            ApiKeySpec::new("rowuser", PgRole::ReadOnly)
                .with_id("row")
                .with_tables(["q"]),
        )
        .unwrap();
    let byte_key = config
        .api_keys
        .create(
            ApiKeySpec::new("byteuser", PgRole::ReadOnly)
                .with_id("byte")
                .with_tables(["q"]),
        )
        .unwrap();
    let timeout_key = config
        .api_keys
        .create(
            ApiKeySpec::new("timeoutuser", PgRole::ReadOnly)
                .with_id("timeout")
                .with_tables(["q"]),
        )
        .unwrap();
    let class_key = config
        .api_keys
        .create(
            ApiKeySpec::new("classuser", PgRole::ReadOnly)
                .with_id("class")
                .with_claim("service_class", "high")
                .with_tables(["q"]),
        )
        .unwrap();
    let conc_key = config
        .api_keys
        .create(
            ApiKeySpec::new("concuser", PgRole::ReadOnly)
                .with_id("conc")
                .with_tables(["q"]),
        )
        .unwrap();
    let acme_key = config
        .api_keys
        .create(
            ApiKeySpec::new("acme-user", PgRole::ReadOnly)
                .with_id("acme")
                .with_tenant("acme")
                .with_tables(["q"]),
        )
        .unwrap();
    let cancel_key = config
        .api_keys
        .create(
            ApiKeySpec::new("canceluser", PgRole::ReadOnly)
                .with_id("cancel")
                .with_tables(["q"]),
        )
        .unwrap();

    let server = Arc::new(PgServer::bind_with_config("127.0.0.1:0", engine, config).unwrap());
    let addr = server.local_addr().unwrap();
    let admin = server.spawn_admin_http_server("127.0.0.1:0").unwrap();
    let admin_addr = admin.local_addr();
    let srv = Arc::clone(&server);
    let accept = thread::spawn(move || {
        for _ in 0..8 {
            srv.accept_one().unwrap();
        }
    });

    // Admin setup + SHOW QOS introspection.
    let mut admin_client = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "admin",
        "axiondb",
        &admin_key.api_key,
        false,
    )
    .unwrap();
    assert!(admin_client
        .query("CREATE TABLE q (id INT PRIMARY KEY, v TEXT NOT NULL);")
        .unwrap()
        .error
        .is_none());
    assert!(admin_client
        .query("INSERT INTO q VALUES (1,'abcdef'),(2,'ghijkl'),(3,'mnopqr');")
        .unwrap()
        .error
        .is_none());
    let show_qos = admin_client.query("SHOW QOS;").unwrap();
    assert!(show_qos.error.is_none(), "error: {:?}", show_qos.error);
    assert_eq!(
        show_qos.columns,
        vec![
            "scope",
            "name",
            "max_concurrent",
            "max_rows_per_query",
            "max_bytes_per_query",
            "query_timeout_ms",
            "active"
        ]
    );
    assert!(show_qos
        .rows
        .iter()
        .any(|row| row[0].as_deref() == Some("subject") && row[1].as_deref() == Some("rowuser")));
    assert!(show_qos
        .rows
        .iter()
        .any(|row| row[0].as_deref() == Some("class") && row[1].as_deref() == Some("high")));
    assert!(show_qos
        .rows
        .iter()
        .any(|row| row[0].as_deref() == Some("tenant") && row[1].as_deref() == Some("acme")));
    admin_client.close().unwrap();

    // Per-query row cap.
    let mut client = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "rowuser",
        "axiondb",
        &row_key.api_key,
        false,
    )
    .unwrap();
    assert!(client
        .query("SELECT id FROM q WHERE id = 1;")
        .unwrap()
        .error
        .is_none());
    let rows_denied = client.query("SELECT id FROM q ORDER BY id;").unwrap();
    assert_eq!(
        rows_denied.error.as_ref().unwrap().0,
        SQLSTATE_QUOTA_EXCEEDED
    );
    assert!(rows_denied
        .error
        .as_ref()
        .unwrap()
        .1
        .contains("qos row limit"));
    client.close().unwrap();

    // Per-query byte cap.
    let mut client = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "byteuser",
        "axiondb",
        &byte_key.api_key,
        false,
    )
    .unwrap();
    let bytes_denied = client.query("SELECT v FROM q WHERE id = 1;").unwrap();
    assert_eq!(
        bytes_denied.error.as_ref().unwrap().0,
        SQLSTATE_QUOTA_EXCEEDED
    );
    assert!(bytes_denied
        .error
        .as_ref()
        .unwrap()
        .1
        .contains("qos byte limit"));
    client.close().unwrap();

    // Zero timeout fails immediately with query_canceled (57014).
    let mut client = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "timeoutuser",
        "axiondb",
        &timeout_key.api_key,
        false,
    )
    .unwrap();
    let timed_out = client.query("SELECT id FROM q WHERE id = 1;").unwrap();
    assert_eq!(timed_out.error.as_ref().unwrap().0, "57014");
    assert!(timed_out.error.as_ref().unwrap().1.contains("timeout"));
    client.close().unwrap();

    // Service class limit applies (high class: max 1 row).
    let mut client = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "classuser",
        "axiondb",
        &class_key.api_key,
        false,
    )
    .unwrap();
    let class_denied = client.query("SELECT id FROM q ORDER BY id;").unwrap();
    assert_eq!(
        class_denied.error.as_ref().unwrap().0,
        SQLSTATE_QUOTA_EXCEEDED
    );
    assert!(class_denied
        .error
        .as_ref()
        .unwrap()
        .1
        .contains("qos row limit"));
    client.close().unwrap();

    // Concurrency limit enforced against active lease; releases after drop.
    let held = qos
        .try_acquire("concuser", None, ServiceClass::Normal)
        .unwrap();
    let mut client = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "concuser",
        "axiondb",
        &conc_key.api_key,
        false,
    )
    .unwrap();
    let conc_denied = client.query("SELECT id FROM q WHERE id = 1;").unwrap();
    assert_eq!(
        conc_denied.error.as_ref().unwrap().0,
        SQLSTATE_QUOTA_EXCEEDED
    );
    assert!(conc_denied
        .error
        .as_ref()
        .unwrap()
        .1
        .contains("qos concurrency limit"));
    drop(held);
    assert!(client
        .query("SELECT id FROM q WHERE id = 1;")
        .unwrap()
        .error
        .is_none());
    client.close().unwrap();

    // Per-tenant concurrency limit.
    let tenant_held = qos
        .try_acquire("another-user", Some("acme"), ServiceClass::Normal)
        .unwrap();
    let mut client = PgClient::connect_with_tenant_token(
        TcpStream::connect(addr).unwrap(),
        "axiondb",
        &acme_key.api_key,
        false,
    )
    .unwrap();
    let tenant_denied = client.query("SELECT id FROM q WHERE id = 1;").unwrap();
    assert_eq!(
        tenant_denied.error.as_ref().unwrap().0,
        SQLSTATE_QUOTA_EXCEEDED
    );
    assert!(tenant_denied.error.as_ref().unwrap().1.contains("(tenant)"));
    drop(tenant_held);
    assert!(client
        .query("SELECT id FROM q WHERE id = 1;")
        .unwrap()
        .error
        .is_none());
    client.close().unwrap();

    // Cancellation via admin HTTP: cancel -> query 57014, clear -> query succeeds.
    let mut client = PgClient::connect_with_api_key(
        TcpStream::connect(addr).unwrap(),
        "canceluser",
        "axiondb",
        &cancel_key.api_key,
        false,
    )
    .unwrap();
    assert!(client
        .query("SELECT id FROM q WHERE id = 1;")
        .unwrap()
        .error
        .is_none());
    let session_id = *qos.session_ids().iter().max().unwrap();
    let qos_json = http_request(
        admin_addr,
        "GET /qos HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\n\r\n",
    );
    assert!(qos_json.starts_with("HTTP/1.1 200 OK"));
    assert!(qos_json.contains(&format!("\"id\":{session_id}")));
    let cancel_resp = http_request(
        admin_addr,
        &format!(
            "POST /qos/cancel/{session_id} HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\n\r\n"
        ),
    );
    assert!(cancel_resp.starts_with("HTTP/1.1 200 OK"));
    assert!(cancel_resp.contains("\"cancelled\":true"));
    let cancelled = client.query("SELECT id FROM q WHERE id = 1;").unwrap();
    assert_eq!(cancelled.error.as_ref().unwrap().0, "57014");
    assert!(cancelled.error.as_ref().unwrap().1.contains("cancelled"));
    let clear_resp = http_request(
        admin_addr,
        &format!(
            "POST /qos/clear/{session_id} HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\n\r\n"
        ),
    );
    assert!(clear_resp.starts_with("HTTP/1.1 200 OK"));
    assert!(client
        .query("SELECT id FROM q WHERE id = 1;")
        .unwrap()
        .error
        .is_none());
    client.close().unwrap();
    accept.join().unwrap();

    // Admin HTTP config/metrics/audit surface includes QoS + new auth surfaces.
    let config_resp = http_request(
        admin_addr,
        "GET /config HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\n\r\n",
    );
    assert!(config_resp.contains("\"jwt_enabled\":false"));
    assert!(config_resp.contains("\"authenticator\":null"));
    let metrics_resp = http_request(
        admin_addr,
        "GET /metrics HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\n\r\n",
    );
    assert!(metrics_resp.contains("pgwire_qos_rejections_total"));
    assert!(metrics_resp.contains("pgwire_query_timeouts_total"));
    assert!(metrics_resp.contains("pgwire_query_cancelled_total"));
    assert!(metrics_resp.contains("pgwire_queries_by_class_total"));
    let audit_resp = http_request(
        admin_addr,
        "GET /audit HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\n\r\n",
    );
    assert!(audit_resp.contains("qos row limit"));
    assert!(audit_resp.contains("qos concurrency limit"));
    assert!(audit_resp.contains("qos query timeout"));
    assert!(audit_resp.contains("qos query cancelled"));
    let missing_cancel = http_request(
        admin_addr,
        "POST /qos/cancel/9999 HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\n\r\n",
    );
    assert!(missing_cancel.starts_with("HTTP/1.1 404 Not Found"));
    let bad_id = http_request(
        admin_addr,
        "POST /qos/cancel/not-a-number HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\n\r\n",
    );
    assert!(bad_id.starts_with("HTTP/1.1 400 Bad Request"));
    let cancel_all = http_request(
        admin_addr,
        "POST /qos/cancel-all HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer admin-secret\r\n\r\n",
    );
    assert!(cancel_all.starts_with("HTTP/1.1 200 OK"));

    let metrics = server.metrics();
    assert!(
        metrics.get(
            "pgwire_qos_rejections_total",
            &[("reason", "rows"), ("subject", "rowuser")]
        ) >= 1
    );
    assert!(
        metrics.get(
            "pgwire_qos_rejections_total",
            &[("reason", "bytes"), ("subject", "byteuser")]
        ) >= 1
    );
    assert!(
        metrics.get(
            "pgwire_qos_rejections_total",
            &[("reason", "timeout"), ("subject", "timeoutuser")]
        ) >= 1
    );
    assert!(
        metrics.get(
            "pgwire_qos_rejections_total",
            &[("reason", "cancelled"), ("subject", "canceluser")]
        ) >= 1
    );
    assert!(
        metrics.get(
            "pgwire_qos_rejections_total",
            &[("reason", "concurrency"), ("subject", "concuser")]
        ) >= 1
    );
    assert!(metrics.get("pgwire_query_timeouts_total", &[]) >= 1);
    assert!(metrics.get("pgwire_query_cancelled_total", &[]) >= 1);
    let _ = std::fs::remove_dir_all(&dir);
}
