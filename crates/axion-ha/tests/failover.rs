mod common;

use axion_ha::HaRole;
use common::*;
use std::time::Duration;

fn role_primary() -> HaRole {
    HaRole::Primary {
        promote: false,
        force_promote: false,
    }
}

#[test]
fn quorum_failure_fences_primary_without_acknowledging_write() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let peers = make_peers(&["a", "b"], &[a_addr.clone(), b_addr.clone()]);
    let a_dir = temp_dir("qf_a");
    let b_dir = temp_dir("qf_b");
    let mut opts_a = StartOpts::new("a", a_dir.clone(), a_addr.clone(), peers.clone(), role_primary());
    opts_a.quorum_timeout = Duration::from_millis(350);
    let a = Node::start(opts_a.clone());
    let b_dir_keep = b_dir.clone();
    let mut opts_b = StartOpts::new("b", b_dir, b_addr, peers.clone(), HaRole::Standby);
    opts_b.primary_addr = Some(a_addr.clone());
    let b = Node::start(opts_b);

    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY, v TEXT);");
    a.expect_ok("INSERT INTO t VALUES (1, 'acked');");
    let lsn_before = a.latest_lsn();
    wait_until(Duration::from_secs(5), "b caught up", || b.latest_lsn() == lsn_before);
    b.stop();
    // Give the primary time to notice the closed standby session.
    std::thread::sleep(Duration::from_millis(150));

    let out = a.query("INSERT INTO t VALUES (2, 'unacked');");
    assert!(out.error.is_some(), "write without quorum must not be acknowledged: {out:?}");
    let status = a.status();
    assert!(status.fenced, "primary must fence after quorum failure");
    assert!(status.last_error.contains("quorum not reached"), "{}", status.last_error);

    // Every subsequent statement is rejected by the fenced primary.
    let denied = a.query("SELECT * FROM t;");
    assert!(denied.error.is_some(), "fenced primary must reject SQL");
    let denied_write = a.query("INSERT INTO t VALUES (3, 'never');");
    assert!(denied_write.error.is_some());

    // A fenced primary data directory refuses writable primary restart.
    a.stop();
    std::thread::sleep(Duration::from_millis(80));
    let mut restart = opts_a;
    restart.quorum_timeout = Duration::from_millis(350);
    let err = Node::try_start(restart).err().unwrap_or_else(|| panic!("fenced primary restart must fail"));
    assert!(err.contains("fenced"), "unexpected restart error: {err}");

    // The old standby state (offline) contains only the acknowledged row; we
    // verify this by reopening its engine after the fenced primary test.
    let check_env = axion_hal::OsEnv::new(b_dir_keep).unwrap();
    let mut check_engine = axion_schema::TableEngine::open_owned(check_env, PREFIX).unwrap();
    let out = check_engine.execute_sql("SELECT COUNT(*) AS n FROM t;").unwrap();
    match &out[0] {
        axion_schema::QueryResult::Rows { rows, .. } => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][0], axion_schema::Value::Int(1));
        }
        other => panic!("unexpected select result: {other:?}"),
    }
}

#[test]
fn majority_promotion_fences_live_old_primary_and_new_primary_commits() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let a_dir = temp_dir("promo_a");
    let b_dir = temp_dir("promo_b");
    let c_dir = temp_dir("promo_c");
    let a = Node::start(StartOpts::new("a", a_dir.clone(), a_addr.clone(), peers.clone(), role_primary()));
    let mut ob = StartOpts::new("b", b_dir.clone(), b_addr.clone(), peers.clone(), HaRole::Standby);
    ob.primary_addr = Some(a_addr.clone());
    let b = Node::start(ob.clone());
    let mut oc = StartOpts::new("c", c_dir, c_addr.clone(), peers.clone(), HaRole::Standby);
    oc.primary_addr = Some(a_addr.clone());
    let c = Node::start(oc.clone());

    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY, v TEXT);");
    a.expect_ok("INSERT INTO t VALUES (1, 'one');");
    a.expect_ok("INSERT INTO t VALUES (2, 'two');");
    let base_lsn = a.latest_lsn();
    wait_until(Duration::from_secs(5), "b and c caught up", || {
        b.latest_lsn() == base_lsn && c.latest_lsn() == base_lsn
    });
    assert_eq!(b.checksum(), a.checksum());
    assert_eq!(c.checksum(), a.checksum());
    let base_checksum = a.checksum();

    // Stop only the promoted standby; leave old primary A and C running.
    b.stop();
    std::thread::sleep(Duration::from_millis(100));
    let mut promote = StartOpts::new(
        "b",
        b_dir,
        b_addr.clone(),
        peers.clone(),
        HaRole::Primary { promote: true, force_promote: false },
    );
    promote.primary_addr = None;
    let b2 = Node::start(promote);
    let bs = b2.status();
    assert_eq!(bs.role_str(), "primary");
    assert_eq!(bs.epoch, 2, "promotion must bump epoch");
    assert!(!bs.fenced);
    assert_eq!(b2.checksum(), base_checksum);

    // Old primary A was reachable during the vote and must be fenced immediately.
    wait_until(Duration::from_secs(3), "old primary fenced", || a.status().fenced);
    let old_status = a.status();
    assert!(old_status.fenced);
    assert_eq!(old_status.epoch, 2);
    assert!(a.query("INSERT INTO t VALUES (99, 'split-brain');").error.is_some());
    assert!(a.query("SELECT * FROM t;").error.is_some());

    // C discovers the new epoch-2 primary and replicates from it.
    wait_until(Duration::from_secs(5), "c sees epoch 2", || {
        c.status().epoch == 2 && c.status().last_index == b2.status().last_index
    });
    b2.expect_ok("INSERT INTO t VALUES (3, 'three');");
    let new_lsn = b2.latest_lsn();
    wait_until(Duration::from_secs(5), "c catches up to new primary", || {
        c.latest_lsn() == new_lsn
    });
    assert_eq!(c.checksum(), b2.checksum());
    let out = c.expect_ok("SELECT COUNT(*) AS n FROM t;");
    assert_eq!(row_text(&out, 0, 0), "3");

    // Restarting the old primary directory as a writable primary fails closed.
    a.stop();
    std::thread::sleep(Duration::from_millis(80));
    let restart_err = Node::try_start(StartOpts::new(
        "a",
        a_dir,
        a_addr,
        peers,
        role_primary(),
    ))
    .err()
    .unwrap_or_else(|| panic!("fenced old primary restart must fail"));
    assert!(
        restart_err.contains("fenced") || restart_err.contains("stale"),
        "unexpected old-primary restart error: {restart_err}"
    );
}

#[test]
fn forced_two_node_promotion_refuses_stale_old_primary_restart() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let peers = make_peers(&["a", "b"], &[a_addr.clone(), b_addr.clone()]);
    let a_dir = temp_dir("force_a");
    let b_dir = temp_dir("force_b");
    let a = Node::start(StartOpts::new("a", a_dir.clone(), a_addr.clone(), peers.clone(), role_primary()));
    let mut ob = StartOpts::new("b", b_dir.clone(), b_addr.clone(), peers.clone(), HaRole::Standby);
    ob.primary_addr = Some(a_addr.clone());
    let b = Node::start(ob);

    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY);");
    a.expect_ok("INSERT INTO t VALUES (1);");
    let lsn = a.latest_lsn();
    wait_until(Duration::from_secs(5), "b caught up", || b.latest_lsn() == lsn);
    // Simulate primary A being down and standby B stopped before takeover.
    a.stop();
    b.stop();
    std::thread::sleep(Duration::from_millis(100));

    let mut opts_b = StartOpts::new(
        "b",
        b_dir,
        b_addr,
        peers.clone(),
        HaRole::Primary { promote: true, force_promote: true },
    );
    opts_b.quorum_timeout = Duration::from_millis(400);
    let b2 = Node::start(opts_b);
    let bs = b2.status();
    assert_eq!(bs.role_str(), "primary");
    assert_eq!(bs.epoch, 2);
    assert!(bs.force_single, "forced promotion must record single-node quorum override");
    // Forced single-node commit works even though A is down.
    b2.expect_ok("INSERT INTO t VALUES (2);");
    assert_eq!(b2.latest_lsn(), lsn + 1);

    // Old primary A restarted without promotion sees epoch 2 via startup probe and refuses.
    let err = Node::try_start(StartOpts::new("a", a_dir, a_addr, peers, role_primary()));
    let msg = err.err().unwrap_or_else(|| panic!("stale old primary must refuse writable startup"));
    assert!(
        msg.contains("stale") || msg.contains("fenced"),
        "unexpected old primary error: {msg}"
    );
    // New primary still healthy and not split.
    let out = b2.expect_ok("SELECT COUNT(*) AS n FROM t;");
    assert_eq!(row_text(&out, 0, 0), "2");
}
