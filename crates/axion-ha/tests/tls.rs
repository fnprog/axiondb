mod common;

use std::io::Write;
use std::net::TcpStream;
use std::time::Duration;

use axion_ha::proto::{self, MSG_STATUS, MSG_STATUS_OK};
use axion_ha::{query_status, query_status_tls, HaRole, HaTlsConfig};
use common::*;

fn primary_role() -> HaRole {
    HaRole::Primary {
        promote: false,
        force_promote: false,
    }
}

#[test]
fn tls_server_auth_replication_and_status_work_without_plaintext_fallback() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let peers = make_peers(&["a", "b"], &[a_addr.clone(), b_addr.clone()]);
    let tls = tls_config(false, false, None, "ca_cert.pem");
    let mut oa = StartOpts::new("a", temp_dir("tls_a"), a_addr.clone(), peers.clone(), primary_role());
    oa.tls = Some(tls.clone());
    let a = Node::start(oa);
    let mut ob = StartOpts::new("b", temp_dir("tls_b"), b_addr, peers, HaRole::Standby);
    ob.primary_addr = Some(a_addr.clone());
    ob.tls = Some(tls.clone());
    let b = Node::start(ob);

    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY, v TEXT);");
    a.expect_ok("INSERT INTO t VALUES (1, 'tls');");
    let lsn = a.latest_lsn();
    wait_until(Duration::from_secs(5), "tls standby catches up", || b.latest_lsn() == lsn);
    assert_eq!(b.checksum(), a.checksum());

    let built = tls.build().unwrap().unwrap();
    let status = query_status_tls(&a_addr, TOKEN, Duration::from_secs(2), Some(&built)).unwrap();
    assert_eq!(status.node_id, "a");
    assert_eq!(status.role_str(), "primary");

    // Plaintext client to TLS listener is rejected (never served plaintext).
    let mut plain = TcpStream::connect(&a_addr).unwrap();
    plain.set_read_timeout(Some(Duration::from_millis(500))).unwrap();
    plain.set_write_timeout(Some(Duration::from_millis(500))).unwrap();
    let mut body = Vec::new();
    proto::Enc(&mut body).str(TOKEN);
    proto::write_frame(&mut plain, MSG_STATUS, &body).unwrap();
    let _ = plain.flush();
    match proto::read_frame(&mut plain) {
        Ok((tag, _)) => assert_ne!(tag, MSG_STATUS_OK, "TLS listener answered plaintext"),
        Err(_) => {}
    }

    // Plaintext status query also fails closed.
    assert!(query_status(&a_addr, TOKEN, Duration::from_millis(500)).is_err());
}

#[test]
fn mtls_requires_client_certificate_and_rejects_missing_or_untrusted_identity() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let peers = make_peers(&["a", "b"], &[a_addr.clone(), b_addr.clone()]);
    let tls = tls_config(true, true, None, "ca_cert.pem");
    let mut oa = StartOpts::new("a", temp_dir("mtls_a"), a_addr.clone(), peers.clone(), primary_role());
    oa.tls = Some(tls.clone());
    let a = Node::start(oa);
    let mut ob = StartOpts::new("b", temp_dir("mtls_b"), b_addr, peers, HaRole::Standby);
    ob.primary_addr = Some(a_addr.clone());
    ob.tls = Some(tls.clone());
    let b = Node::start(ob);

    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY);");
    a.expect_ok("INSERT INTO t VALUES (1);");
    let lsn = a.latest_lsn();
    wait_until(Duration::from_secs(5), "mtls standby catches up", || b.latest_lsn() == lsn);
    assert_eq!(b.checksum(), a.checksum());

    // Client trusts the CA but presents no client certificate: server rejects mTLS.
    let no_identity = HaTlsConfig {
        ca: Some(fixture("ca_cert.pem")),
        ..HaTlsConfig::default()
    };
    let no_identity = no_identity.build_client_only().unwrap().unwrap();
    assert!(query_status_tls(
        &a_addr,
        TOKEN,
        Duration::from_millis(800),
        Some(&no_identity)
    )
    .is_err());

    let client_only = tls_config(false, true, None, "ca_cert.pem")
        .build_client_only()
        .unwrap()
        .unwrap();
    assert!(query_status_tls(
        &a_addr,
        TOKEN,
        Duration::from_secs(2),
        Some(&client_only)
    )
    .is_ok());
}

#[test]
fn wrong_ca_and_wrong_hostname_fail_closed() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let peers = make_peers(&["a", "b"], &[a_addr.clone(), b_addr.clone()]);
    let tls = tls_config(false, false, None, "ca_cert.pem");
    let mut oa = StartOpts::new("a", temp_dir("wrong_a"), a_addr.clone(), peers.clone(), primary_role());
    oa.tls = Some(tls.clone());
    let a = Node::start(oa);
    let mut ob = StartOpts::new("b", temp_dir("wrong_b"), b_addr, peers, HaRole::Standby);
    ob.primary_addr = Some(a_addr.clone());
    ob.tls = Some(tls);
    let b = Node::start(ob);
    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY);");
    a.expect_ok("INSERT INTO t VALUES (1);");
    let lsn = a.latest_lsn();
    wait_until(Duration::from_secs(5), "standby catches up", || b.latest_lsn() == lsn);

    let wrong_ca = HaTlsConfig {
        ca: Some(fixture("wrong_ca_cert.pem")),
        ..HaTlsConfig::default()
    }
    .build_client_only()
    .unwrap()
    .unwrap();
    assert!(query_status_tls(
        &a_addr,
        TOKEN,
        Duration::from_millis(800),
        Some(&wrong_ca)
    )
    .is_err());

    let wrong_name = HaTlsConfig {
        ca: Some(fixture("ca_cert.pem")),
        server_name: Some("wrong.example".to_string()),
        ..HaTlsConfig::default()
    }
    .build_client_only()
    .unwrap()
    .unwrap();
    assert!(query_status_tls(
        &a_addr,
        TOKEN,
        Duration::from_millis(800),
        Some(&wrong_name)
    )
    .is_err());
}

#[test]
fn malformed_or_partial_tls_pem_fails_closed_and_token_is_redacted() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let peers = make_peers(&["a", "b"], &[a_addr.clone(), b_addr.clone()]);
    let bad = temp_dir("tls_bad").join("bad.pem");
    std::fs::write(&bad, b"not a pem").unwrap();

    let mut opts = StartOpts::new(
        "a",
        temp_dir("tls_bad_a"),
        a_addr.clone(),
        peers.clone(),
        primary_role(),
    );
    opts.tls = Some(HaTlsConfig {
        cert: Some(bad.clone()),
        key: Some(private_fixture("server_key.pem")),
        ca: Some(fixture("ca_cert.pem")),
        ..HaTlsConfig::default()
    });
    let err = Node::try_start(opts).err().expect("malformed cert must fail");
    assert!(err.contains("PEM") || err.contains("certificate"), "{err}");

    let mut missing_key = StartOpts::new(
        "a",
        temp_dir("tls_missing_a"),
        a_addr,
        peers.clone(),
        primary_role(),
    );
    missing_key.tls = Some(HaTlsConfig {
        cert: Some(fixture("server_cert.pem")),
        ..HaTlsConfig::default()
    });
    let err = Node::try_start(missing_key)
        .err()
        .expect("partial TLS config must fail");
    assert!(err.contains("HA TLS"), "{err}");

    let mut require_without_identity = StartOpts::new(
        "a",
        temp_dir("tls_req_a"),
        free_addr(),
        peers.clone(),
        primary_role(),
    );
    require_without_identity.tls = Some(tls_config(true, false, None, "ca_cert.pem"));
    let err = Node::try_start(require_without_identity)
        .err()
        .expect("mTLS without client identity must fail");
    assert!(err.contains("mTLS"), "{err}");

    let mut ha = axion_ha::HaConfig::new(
        "a",
        primary_role(),
        free_addr(),
        peers,
        temp_dir("tls_dbg"),
    );
    ha.token = Some("super-secret-ha-token".to_string());
    ha.tls_cert = Some(fixture("server_cert.pem"));
    ha.tls_key = Some(private_fixture("server_key.pem"));
    ha.tls_ca = Some(fixture("ca_cert.pem"));
    let dbg = format!("{ha:?}");
    assert!(!dbg.contains("super-secret-ha-token"), "{dbg}");
    assert!(dbg.contains("<redacted>"), "{dbg}");
}
