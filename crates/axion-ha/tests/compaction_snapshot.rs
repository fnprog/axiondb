mod common;

use std::fs;
use std::time::Duration;

use axion_ha::state::{self, ROLE_STANDBY};
use axion_ha::HaRole;
use common::*;

fn primary_role() -> HaRole {
    HaRole::Primary {
        promote: false,
        force_promote: false,
    }
}

#[test]
fn compaction_compacts_log_and_lagging_standby_bootstraps_from_snapshot_then_tail() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let a_dir = temp_dir("cmp_a");
    let b_dir = temp_dir("cmp_b");
    let c_dir = temp_dir("cmp_c");
    let mut oa = StartOpts::new("a", a_dir.clone(), a_addr.clone(), peers.clone(), primary_role());
    oa.compact_after_entries = Some(0);
    oa.compact_after_bytes = Some(0);
    let a = Node::start(oa);
    let mut ob = StartOpts::new("b", b_dir.clone(), b_addr.clone(), peers.clone(), HaRole::Standby);
    ob.primary_addr = Some(a_addr.clone());
    let b = Node::start(ob);
    let mut oc = StartOpts::new("c", c_dir, c_addr, peers.clone(), HaRole::Standby);
    oc.primary_addr = Some(a_addr.clone());
    let c = Node::start(oc);

    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY, v TEXT NOT NULL);");
    for i in 1..=2 {
        a.expect_ok(&format!("INSERT INTO t VALUES ({i}, 'row-{i}');"));
    }
    let lsn0 = a.latest_lsn();
    wait_until(Duration::from_secs(5), "b/c initial catchup", || {
        b.latest_lsn() == lsn0 && c.latest_lsn() == lsn0
    });
    let b_old_index = b.status().last_index;

    b.stop();
    std::thread::sleep(Duration::from_millis(120));
    for i in 3..=10 {
        a.expect_ok(&format!("INSERT INTO t VALUES ({i}, 'row-{i}');"));
    }
    let pre_compact_lsn = a.latest_lsn();
    wait_until(Duration::from_secs(5), "c catches up pre-compaction", || {
        c.latest_lsn() == pre_compact_lsn
    });
    let before = a.status();
    assert!(before.log_entries > 0 && before.log_bytes > 8, "{before:?}");
    let log_path = a_dir.join(".axion-ha-log");
    let log_len_before = fs::metadata(&log_path).unwrap().len();

    let meta = a
        .primary
        .as_ref()
        .unwrap()
        .compact_log(&a.engine)
        .unwrap()
        .expect("compaction must produce snapshot");
    let after = a.status();
    assert_eq!(after.compactions, 1);
    assert_eq!(after.base_index, meta.index);
    assert_eq!(after.base_lsn, meta.lsn);
    assert_eq!(after.snapshot_index, meta.index);
    assert_eq!(after.snapshot_lsn, meta.lsn);
    assert_eq!(after.log_entries, 0);
    assert_eq!(after.log_bytes, 8);
    assert!(after.log_bytes < before.log_bytes);
    assert!(log_len_before > 8);
    assert_eq!(fs::metadata(&log_path).unwrap().len(), 8);
    assert_eq!(a.latest_lsn(), meta.lsn);
    let persisted = state::load_state(&a_dir).unwrap().unwrap();
    assert_eq!(persisted.base_index, meta.index);
    assert_eq!(persisted.base_lsn, meta.lsn);
    assert_eq!(persisted.snapshot, Some(meta));
    assert!(a_dir.join(".axion-ha-snapshot").exists());
    let snap_len = fs::metadata(a_dir.join(".axion-ha-snapshot")).unwrap().len();
    assert_eq!(snap_len, 56 + meta.bytes);

    // Tail writes after the snapshot use the compacted log.
    for i in 11..=12 {
        a.expect_ok(&format!("INSERT INTO t VALUES ({i}, 'row-{i}');"));
    }
    let final_lsn = a.latest_lsn();
    wait_until(Duration::from_secs(5), "c catches up tail", || c.latest_lsn() == final_lsn);
    assert!(a.status().last_index > meta.index);
    assert!(a.status().log_entries > 0);

    // Lagging standby is behind base_index and must receive a snapshot over the HA protocol.
    let mut ob2 = StartOpts::new("b", b_dir, b_addr, peers, HaRole::Standby);
    ob2.primary_addr = Some(a_addr);
    let b2 = Node::start(ob2);
    wait_until(Duration::from_secs(8), "b snapshot bootstraps and resumes tail", || {
        b2.latest_lsn() == final_lsn
    });
    assert_eq!(b2.checksum(), a.checksum());
    assert_eq!(b2.checksum(), c.checksum());
    let bs = b2.status();
    assert_eq!(bs.base_index, meta.index);
    assert_eq!(bs.base_lsn, meta.lsn);
    assert_eq!(bs.snapshot_index, meta.index);
    assert_eq!(bs.last_index, a.status().last_index);
    assert!(bs.last_index > b_old_index);
    let out = b2.expect_ok("SELECT COUNT(*) AS n FROM t;");
    assert_eq!(row_text(&out, 0, 0), "12");
    let out_c = c.expect_ok("SELECT COUNT(*) AS n FROM t;");
    assert_eq!(row_text(&out_c, 0, 0), "12");
}

#[test]
fn auto_compaction_online_fresh_standby_snapshot_corruption_retry_and_reinstall() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let a_dir = temp_dir("auto_a");
    let b_dir = temp_dir("auto_b");
    let c_dir = temp_dir("auto_c");
    let mut oa = StartOpts::new("a", a_dir.clone(), a_addr.clone(), peers.clone(), primary_role());
    oa.compact_after_entries = Some(3);
    oa.compact_after_bytes = Some(0);
    let a = Node::start(oa);
    let mut oc = StartOpts::new("c", c_dir, c_addr, peers.clone(), HaRole::Standby);
    oc.primary_addr = Some(a_addr.clone());
    let c = Node::start(oc);

    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY, v TEXT NOT NULL);");
    for i in 1..=6 {
        a.expect_ok(&format!("INSERT INTO t VALUES ({i}, 'v{i}');"));
    }
    wait_until(Duration::from_secs(5), "auto compaction runs", || {
        let s = a.status();
        s.compactions > 0 && s.snapshot_index > 0 && s.base_index > 0
    });
    let lsn1 = a.latest_lsn();
    wait_until(Duration::from_secs(5), "c catches up", || c.latest_lsn() == lsn1);
    let snap_meta = a.status();
    assert!(snap_meta.snapshot_index > 0);
    assert!(a_dir.join(".axion-ha-snapshot").exists());

    // Fresh empty standby bootstraps online from the primary snapshot (no offline backup).
    let mut ob = StartOpts::new("b", b_dir.clone(), b_addr.clone(), peers.clone(), HaRole::Standby);
    ob.primary_addr = Some(a_addr.clone());
    let b = Node::start(ob);
    wait_until(Duration::from_secs(8), "fresh b snapshot bootstraps", || {
        b.latest_lsn() == lsn1
    });
    assert_eq!(b.checksum(), a.checksum());
    let bs = b.status();
    assert!(bs.snapshot_index > 0);
    assert_eq!(bs.last_index, a.status().last_index);
    let out = b.expect_ok("SELECT COUNT(*) AS n FROM t;");
    assert_eq!(row_text(&out, 0, 0), "6");
    let b_last_index = bs.last_index;
    let b_last_lsn = b.latest_lsn();
    b.stop();
    std::thread::sleep(Duration::from_millis(120));

    for i in 7..=10 {
        a.expect_ok(&format!("INSERT INTO t VALUES ({i}, 'v{i}');"));
    }
    wait_until(Duration::from_secs(5), "second auto compaction advances base", || {
        let s = a.status();
        s.base_index > b_last_index && s.snapshot_index > 0
    });
    let lsn2 = a.latest_lsn();
    wait_until(Duration::from_secs(5), "c catches up second phase", || c.latest_lsn() == lsn2);

    // Corrupt the primary snapshot file: standby must fail closed and keep its old state.
    let snap_path = a_dir.join(".axion-ha-snapshot");
    let saved_snapshot = fs::read(&snap_path).unwrap();
    fs::write(&snap_path, b"corrupted snapshot bytes").unwrap();
    let mut ob2 = StartOpts::new("b", b_dir.clone(), b_addr.clone(), peers.clone(), HaRole::Standby);
    ob2.primary_addr = Some(a_addr.clone());
    let b2 = Node::start(ob2);
    wait_until(Duration::from_secs(5), "standby reports snapshot error", || {
        b2.status().last_error.contains("snapshot")
    });
    assert_eq!(b2.latest_lsn(), b_last_lsn, "corrupt snapshot must not be applied");
    assert_eq!(b2.status().last_index, b_last_index);
    b2.stop();
    std::thread::sleep(Duration::from_millis(120));

    // Restore the snapshot file; a fresh standby start retries and succeeds.
    fs::write(&snap_path, &saved_snapshot).unwrap();
    let mut ob3 = StartOpts::new("b", b_dir.clone(), b_addr.clone(), peers.clone(), HaRole::Standby);
    ob3.primary_addr = Some(a_addr.clone());
    let b3 = Node::start(ob3);
    wait_until(Duration::from_secs(8), "standby retries snapshot and catches up", || {
        b3.latest_lsn() == lsn2
    });
    assert_eq!(b3.checksum(), a.checksum());
    assert!(b3.status().snapshot_index >= snap_meta.snapshot_index);
    assert_eq!(b3.status().last_index, a.status().last_index);
    let b_last_index2 = b3.status().last_index;
    b3.stop();
    std::thread::sleep(Duration::from_millis(120));

    // Compact again while B is offline; restarting B re-installs the snapshot idempotently.
    for i in 11..=14 {
        a.expect_ok(&format!("INSERT INTO t VALUES ({i}, 'v{i}');"));
    }
    wait_until(Duration::from_secs(5), "third compaction advances base", || {
        let s = a.status();
        s.base_index > b_last_index2
    });
    let lsn3 = a.latest_lsn();
    wait_until(Duration::from_secs(5), "c catches up third phase", || c.latest_lsn() == lsn3);
    let mut ob4 = StartOpts::new("b", b_dir, b_addr, peers, HaRole::Standby);
    ob4.primary_addr = Some(a_addr);
    let b4 = Node::start(ob4);
    wait_until(Duration::from_secs(8), "standby re-installs snapshot and catches up", || {
        b4.latest_lsn() == lsn3
    });
    assert_eq!(b4.checksum(), a.checksum());
    assert_eq!(b4.checksum(), c.checksum());
    let out = b4.expect_ok("SELECT COUNT(*) AS n FROM t;");
    assert_eq!(row_text(&out, 0, 0), "14");
}

#[test]
fn crash_windows_reconcile_primary_log_and_standby_snapshot_state() {
    // 1) Primary crash after snapshot/state commit but before log compaction:
    //    startup must filter stale entries covered by the base snapshot.
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let a_dir = temp_dir("crash_a");
    let a = Node::start({
        let mut oa = StartOpts::new("a", a_dir.clone(), a_addr.clone(), peers.clone(), primary_role());
        oa.compact_after_entries = Some(0);
        oa.compact_after_bytes = Some(0);
        oa
    });
    let mut ob = StartOpts::new("b", temp_dir("crash_b"), b_addr.clone(), peers.clone(), HaRole::Standby);
    ob.primary_addr = Some(a_addr.clone());
    let b = Node::start(ob);
    let mut oc = StartOpts::new("c", temp_dir("crash_c"), c_addr, peers.clone(), HaRole::Standby);
    oc.primary_addr = Some(a_addr.clone());
    let c = Node::start(oc);
    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY);");
    for i in 1..=4 {
        a.expect_ok(&format!("INSERT INTO t VALUES ({i});"));
    }
    let lsn = a.latest_lsn();
    wait_until(Duration::from_secs(5), "cluster catchup", || {
        b.latest_lsn() == lsn && c.latest_lsn() == lsn
    });
    let checksum = a.checksum();
    let log_path = a_dir.join(".axion-ha-log");
    let old_log = fs::read(&log_path).unwrap();
    assert!(old_log.len() > 8);
    let meta = a.primary.as_ref().unwrap().compact_log(&a.engine).unwrap().unwrap();
    b.stop();
    c.stop();
    a.stop();
    std::thread::sleep(Duration::from_millis(100));
    // Simulate crash before log rewrite: state/snapshot reference new base, log still old.
    fs::write(&log_path, &old_log).unwrap();
    let a2 = Node::start({
        let mut oa = StartOpts::new("a", a_dir.clone(), a_addr.clone(), peers.clone(), primary_role());
        oa.compact_after_entries = Some(0);
        oa.compact_after_bytes = Some(0);
        oa
    });
    let s = a2.status();
    assert_eq!(s.base_index, meta.index);
    assert_eq!(s.base_lsn, meta.lsn);
    assert_eq!(s.snapshot_index, meta.index);
    assert_eq!(s.compactions, 1);
    assert_eq!(a2.latest_lsn(), meta.lsn);
    assert_eq!(a2.checksum(), checksum);
    assert_eq!(state::read_log(&log_path).unwrap().len(), 0);
    assert_eq!(fs::metadata(&log_path).unwrap().len(), 8);
    a2.stop();
    std::thread::sleep(Duration::from_millis(100));

    // Corrupt snapshot with referenced state must fail closed on restart.
    let snap_path = a_dir.join(".axion-ha-snapshot");
    let saved = fs::read(&snap_path).unwrap();
    let mut bad = saved.clone();
    bad[60] ^= 0xff;
    fs::write(&snap_path, &bad).unwrap();
    let restart_err = Node::try_start(StartOpts::new(
        "a",
        a_dir.clone(),
        a_addr.clone(),
        peers.clone(),
        primary_role(),
    ))
    .err()
    .expect("corrupt snapshot must fail restart");
    assert!(
        restart_err.contains("snapshot") || restart_err.contains("CRC"),
        "{restart_err}"
    );
    fs::write(&snap_path, &saved).unwrap();

    // 2) Standby crash after LSM snapshot install but before HA state save:
    //    startup reconciles state from the durable snapshot file and engine LSN.
    let a3 = Node::start({
        let mut oa = StartOpts::new("a", a_dir, a_addr.clone(), peers.clone(), primary_role());
        oa.compact_after_entries = Some(0);
        oa.compact_after_bytes = Some(0);
        oa
    });
    let cfg_addr = free_addr();
    let peers_b = make_peers(&["a", "b", "c"], &[a_addr.clone(), b_addr.clone(), cfg_addr.clone()]);
    // Start C so A retains quorum while B bootstraps.
    let mut oc2 = StartOpts::new("c", temp_dir("crash_c2"), cfg_addr, peers_b.clone(), HaRole::Standby);
    oc2.primary_addr = Some(a_addr.clone());
    let c2 = Node::start(oc2);
    let a3_checksum = a3.checksum();
    let meta2 = a3.primary.as_ref().unwrap().compact_log(&a3.engine).unwrap().unwrap();
    assert_eq!(a3_checksum, a3.checksum());

    let b_dir = temp_dir("crash_b2");
    let old_state = state::NodeState::new("b", ROLE_STANDBY, 1, 0);
    state::save_state(&b_dir, &old_state).unwrap();
    let old_state_bytes = fs::read(b_dir.join(".axion-ha-state")).unwrap();
    let b_addr2 = peers_b.iter().find(|p| p.id == "b").unwrap().addr.clone();
    let mut ob2 = StartOpts::new("b", b_dir.clone(), b_addr2.clone(), peers_b.clone(), HaRole::Standby);
    ob2.primary_addr = Some(a_addr.clone());
    let b2 = Node::start(ob2);
    wait_until(Duration::from_secs(8), "b snapshot at base", || {
        b2.status().last_index == meta2.index
    });
    assert_eq!(b2.checksum(), a3_checksum);
    b2.stop();
    std::thread::sleep(Duration::from_millis(100));
    // Restore pre-snapshot HA state while engine + snapshot file are at snapshot LSN.
    fs::write(b_dir.join(".axion-ha-state"), &old_state_bytes).unwrap();
    let mut ob3 = StartOpts::new("b", b_dir.clone(), b_addr2.clone(), peers_b.clone(), HaRole::Standby);
    ob3.primary_addr = Some(a_addr);
    let b3 = Node::start(ob3);
    let bs = b3.status();
    assert_eq!(bs.base_index, meta2.index);
    assert_eq!(bs.base_lsn, meta2.lsn);
    assert_eq!(bs.snapshot_index, meta2.index);
    assert_eq!(bs.last_index, meta2.index);
    assert_eq!(b3.latest_lsn(), meta2.lsn);
    assert_eq!(b3.checksum(), a3_checksum);
    assert_eq!(
        state::load_state(&b_dir).unwrap().unwrap().snapshot,
        Some(meta2)
    );
    // Continue replicating after reconciliation.
    a3.expect_ok("INSERT INTO t VALUES (99);");
    let new_lsn = a3.latest_lsn();
    wait_until(Duration::from_secs(5), "c2 catches up tail", || c2.latest_lsn() == new_lsn);
    wait_until(Duration::from_secs(5), "b3 catches up tail", || b3.latest_lsn() == new_lsn);
    assert_eq!(b3.checksum(), a3.checksum());
    assert_eq!(c2.checksum(), a3.checksum());
}
