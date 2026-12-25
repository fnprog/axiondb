mod common;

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
