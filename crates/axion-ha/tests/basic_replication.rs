mod common;

use common::*;
use axion_ha::HaRole;
use std::time::Duration;

#[test]
fn sql_replication_quorum_readonly_standby_and_checksums() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let addrs = vec![a_addr.clone(), b_addr.clone(), c_addr.clone()];
    let peers = make_peers(&["a", "b", "c"], &addrs);
    let a_dir = temp_dir("basic_a");
    let b_dir = temp_dir("basic_b");
    let c_dir = temp_dir("basic_c");
    let a = Node::start(StartOpts::new(
        "a",
        a_dir,
        a_addr.clone(),
        peers.clone(),
        HaRole::Primary { promote: false, force_promote: false },
    ));
    let mut ob = StartOpts::new("b", b_dir, b_addr, peers.clone(), HaRole::Standby);
    ob.primary_addr = Some(a_addr.clone());
    let b = Node::start(ob);
    let mut oc = StartOpts::new("c", c_dir, c_addr, peers, HaRole::Standby);
    oc.primary_addr = Some(a_addr.clone());
    let c = Node::start(oc);

    a.expect_ok("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);");
    a.expect_ok("INSERT INTO items VALUES (1, 'one');");
    a.expect_ok("INSERT INTO items VALUES (2, 'two');");
    let out = a.expect_ok("SELECT id, name FROM items ORDER BY id;");
    assert_eq!(out.rows.len(), 2);

    let mut ca = a.connect();
    for sql in [
        "BEGIN;",
        "INSERT INTO items VALUES (3, 'three');",
        "UPDATE items SET name = 'one-updated' WHERE id = 1;",
        "DELETE FROM items WHERE id = 2;",
    ] {
        let out = ca.query(sql).unwrap();
        assert!(out.error.is_none(), "{sql}: {:?}", out.error);
    }
    let commit = ca.query("COMMIT;").unwrap();
    assert!(commit.error.is_none(), "{:?}", commit.error);

    let before_idx = a.status().last_index;
    let before_cksum = a.checksum();
    assert!(ca.query("BEGIN;").unwrap().error.is_none());
    let staged = ca.query("INSERT INTO items VALUES (99, 'rolled-back');").unwrap();
    assert!(staged.error.is_none(), "{:?}", staged.error);
    assert_eq!(a.checksum(), before_cksum, "rollback not committed yet");
    let rollback = ca.query("ROLLBACK;").unwrap();
    assert!(rollback.error.is_none());
    assert_eq!(a.checksum(), before_cksum);
    assert_eq!(a.status().last_index, before_idx);

    let primary_lsn = a.latest_lsn();
    wait_until(Duration::from_secs(5), "standbys catch up", || {
        b.latest_lsn() == primary_lsn && c.latest_lsn() == primary_lsn
    });
    assert_eq!(b.checksum(), a.checksum());
    assert_eq!(c.checksum(), a.checksum());
    assert_eq!(b.checksum(), c.checksum());

    let rb = b.expect_ok("SELECT id, name FROM items ORDER BY id;");
    assert_eq!(rb.rows.len(), 2);
    assert_eq!(row_text(&rb, 0, 1), "one-updated");
    assert_eq!(row_text(&rb, 1, 1), "three");
    let rc = c.expect_ok("SELECT COUNT(*) AS n FROM items;");
    assert_eq!(row_text(&rc, 0, 0), "2");

    for sql in [
        "INSERT INTO items VALUES (10, 'bad');",
        "UPDATE items SET name = 'bad';",
        "DELETE FROM items;",
        "CREATE TABLE bad (id INT PRIMARY KEY);",
        "DROP TABLE items;",
    ] {
        let out = b.query(sql);
        assert!(out.error.is_some(), "standby must reject: {sql}");
        let (sqlstate, _) = out.error.unwrap();
        assert_eq!(sqlstate, "42501", "permission denied SQLSTATE for {sql}");
    }
    let mut cb = b.connect();
    let copy = cb.copy_in("COPY items FROM STDIN;", b"10\tbad\n").unwrap();
    assert!(copy.error.is_some(), "standby must reject COPY FROM");
    assert_eq!(b.checksum(), a.checksum());
    assert_eq!(b.status().last_index, a.status().last_index);

    a.expect_ok("INSERT INTO items VALUES (4, 'four');");
    let out = a.expect_ok("SELECT COUNT(*) AS n FROM items;");
    assert_eq!(row_text(&out, 0, 0), "3");
    let new_lsn = a.latest_lsn();
    wait_until(Duration::from_secs(5), "standbys catch up after write", || {
        b.latest_lsn() == new_lsn && c.latest_lsn() == new_lsn
    });
    assert_eq!(b.checksum(), a.checksum());
    assert_eq!(c.checksum(), a.checksum());
}
