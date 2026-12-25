mod common;

use std::fs;
use std::time::Duration;

use axion_ha::state;
use axion_ha::HaRole;
use common::*;

fn primary_role() -> HaRole {
    HaRole::Primary {
        promote: false,
        force_promote: false,
    }
}

#[test]
fn manual_promotion_creates_snapshot_and_lagging_standby_online_resnapshots() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let a_dir = temp_dir("resnap_a");
    let b_dir = temp_dir("resnap_b");
    let c_dir = temp_dir("resnap_c");
    let a = Node::start(StartOpts::new(
        "a",
        a_dir.clone(),
        a_addr.clone(),
        peers.clone(),
        primary_role(),
    ));
    let mut ob = StartOpts::new(
        "b",
        b_dir.clone(),
        b_addr.clone(),
        peers.clone(),
        HaRole::Standby,
    );
    ob.primary_addr = Some(a_addr.clone());
    let b = Node::start(ob.clone());
    let mut oc = StartOpts::new("c", c_dir.clone(), c_addr.clone(), peers.clone(), HaRole::Standby);
    oc.primary_addr = Some(a_addr.clone());
    let c = Node::start(oc.clone());

    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY, v TEXT);");
    a.expect_ok("INSERT INTO t VALUES (1, 'base');");
    let lsn0 = a.latest_lsn();
    wait_until(Duration::from_secs(5), "initial standbys catch up", || {
        b.latest_lsn() == lsn0 && c.latest_lsn() == lsn0
    });

    c.stop();
    std::thread::sleep(Duration::from_millis(100));
    a.expect_ok("INSERT INTO t VALUES (2, 'ahead');");
    let lsn1 = a.latest_lsn();
    wait_until(Duration::from_secs(5), "b catches ahead write", || {
        b.latest_lsn() == lsn1
    });
    b.stop();
    std::thread::sleep(Duration::from_millis(100));
    let mut promote = StartOpts::new(
        "b",
        b_dir.clone(),
        b_addr.clone(),
        peers.clone(),
        HaRole::Primary {
            promote: true,
            force_promote: false,
        },
    );
    promote.primary_addr = None;
    let b2 = Node::start(promote);
    let bs = b2.status();
    assert_eq!(bs.role_str(), "primary");
    assert_eq!(bs.epoch, 2);
    assert!(bs.base_index > 1 && bs.base_lsn >= lsn1, "{bs:?}");
    assert_eq!(bs.snapshot_index, bs.base_index, "{bs:?}");
    assert_eq!(bs.snapshot_lsn, bs.base_lsn, "{bs:?}");
    assert!(bs.compactions >= 1);
    assert!(b_dir.join(".axion-ha-snapshot").exists());
    let persisted = state::load_state(&b_dir).unwrap().unwrap();
    assert!(persisted.snapshot.is_some());
    assert_eq!(persisted.base_index, bs.base_index);

    let c2 = Node::start(StartOpts {
        primary_addr: Some(a_addr.clone()),
        ..oc.clone()
    });
    wait_until(Duration::from_secs(8), "lagging c snapshot-bootstraps", || {
        c2.latest_lsn() == lsn1 && c2.status().snapshot_index == bs.snapshot_index
    });
    assert_eq!(c2.checksum(), b2.checksum());
    assert_eq!(c2.status().epoch, 2);
    let out = c2.expect_ok("SELECT COUNT(*) AS n FROM t;");
    assert_eq!(row_text(&out, 0, 0), "2");

    b2.expect_ok("INSERT INTO t VALUES (3, 'after');");
    let lsn2 = b2.latest_lsn();
    wait_until(Duration::from_secs(5), "c follows promoted tail", || {
        c2.latest_lsn() == lsn2
    });
    assert_eq!(c2.checksum(), b2.checksum());
}

#[test]
fn primary_without_snapshot_lazily_creates_one_for_lagging_standby() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let a_dir = temp_dir("lazy_a");
    let b_dir = temp_dir("lazy_b");
    let c_dir = temp_dir("lazy_c");
    let mut oa = StartOpts::new(
        "a",
        a_dir.clone(),
        a_addr.clone(),
        peers.clone(),
        primary_role(),
    );
    oa.compact_after_entries = Some(0);
    oa.compact_after_bytes = Some(0);
    let opts_a = oa.clone();
    let a = Node::start(oa);
    let mut ob = StartOpts::new(
        "b",
        b_dir,
        b_addr.clone(),
        peers.clone(),
        HaRole::Standby,
    );
    ob.primary_addr = Some(a_addr.clone());
    let b = Node::start(ob);
    let mut oc = StartOpts::new(
        "c",
        c_dir,
        c_addr.clone(),
        peers.clone(),
        HaRole::Standby,
    );
    oc.primary_addr = Some(a_addr.clone());
    let c = Node::start(oc.clone());

    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY, v TEXT);");
    a.expect_ok("INSERT INTO t VALUES (1, 'one');");
    a.expect_ok("INSERT INTO t VALUES (2, 'two');");
    let lag_lsn = a.latest_lsn();
    wait_until(Duration::from_secs(5), "standbys catch up before c stops", || {
        b.latest_lsn() == lag_lsn && c.latest_lsn() == lag_lsn
    });
    let lag_index = c.status().last_index;
    c.stop();
    std::thread::sleep(Duration::from_millis(100));

    a.expect_ok("INSERT INTO t VALUES (3, 'three');");
    let base_lsn = a.latest_lsn();
    wait_until(Duration::from_secs(5), "b catches up before compaction", || {
        b.latest_lsn() == base_lsn
    });
    let meta = a
        .primary
        .as_ref()
        .unwrap()
        .compact_log(&a.engine)
        .unwrap()
        .expect("manual compaction produces snapshot");
    assert!(meta.index > lag_index);
    a.stop();
    std::thread::sleep(Duration::from_millis(80));

    // Simulate a primary that has an advanced base/log but no snapshot file
    // (e.g. legacy/manual promotion state). On-demand creation must supply a
    // snapshot to the lagging standby without offline re-bootstrap.
    fs::remove_file(a_dir.join(".axion-ha-snapshot")).unwrap();
    let mut st = state::load_state(&a_dir).unwrap().unwrap();
    st.snapshot = None;
    state::save_state(&a_dir, &st).unwrap();
    let a2 = Node::start(opts_a);
    assert_eq!(a2.status().snapshot_index, 0);
    assert_eq!(a2.status().base_index, meta.index);
    assert!(!a_dir.join(".axion-ha-snapshot").exists());

    let c2 = Node::start(oc);
    wait_until(Duration::from_secs(8), "lazy snapshot bootstraps lagging standby", || {
        c2.latest_lsn() == base_lsn
            && c2.status().snapshot_index == meta.index
            && c2.checksum() == a2.checksum()
    });
    let as_status = a2.status();
    assert!(as_status.snapshot_index >= meta.index);
    assert!(a_dir.join(".axion-ha-snapshot").exists());
    assert_eq!(c2.status().snapshot_index, as_status.snapshot_index);
    assert_eq!(c2.checksum(), a2.checksum());

    a2.expect_ok("INSERT INTO t VALUES (4, 'four');");
    let lsn4 = a2.latest_lsn();
    wait_until(Duration::from_secs(5), "both standbys follow lazy-snapshot base", || {
        b.latest_lsn() == lsn4 && c2.latest_lsn() == lsn4
    });
    assert_eq!(b.checksum(), a2.checksum());
    assert_eq!(c2.checksum(), a2.checksum());
}
