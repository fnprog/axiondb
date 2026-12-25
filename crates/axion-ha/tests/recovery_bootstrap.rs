mod common;

use std::time::Duration;

use axion_backup::{backup_table_engine_owned, restore_backup, BackupOptions, RestoreOptions};
use axion_ha::HaRole;
use axion_hal::OsEnv;
use common::*;

fn primary_role() -> HaRole {
    HaRole::Primary {
        promote: false,
        force_promote: false,
    }
}

#[test]
fn standby_reconnects_resumes_after_checkpoint_and_offline_downtime() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let a_dir = temp_dir("resume_a");
    let b_dir = temp_dir("resume_b");
    let c_dir = temp_dir("resume_c");
    let a = Node::start(StartOpts::new("a", a_dir, a_addr.clone(), peers.clone(), primary_role()));
    let mut ob = StartOpts::new("b", b_dir.clone(), b_addr.clone(), peers.clone(), HaRole::Standby);
    ob.primary_addr = Some(a_addr.clone());
    let b = Node::start(ob.clone());
    let mut oc = StartOpts::new("c", c_dir, c_addr, peers.clone(), HaRole::Standby);
    oc.primary_addr = Some(a_addr.clone());
    let c = Node::start(oc);

    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY, v TEXT);");
    a.expect_ok("INSERT INTO t VALUES (1, 'one');");
    let lsn1 = a.latest_lsn();
    wait_until(Duration::from_secs(5), "b/c initial catchup", || {
        b.latest_lsn() == lsn1 && c.latest_lsn() == lsn1
    });

    // Take B offline; A continues with quorum from C only (N=3 majority=2).
    b.stop();
    std::thread::sleep(Duration::from_millis(120));
    for i in 2..=6 {
        a.expect_ok(&format!("INSERT INTO t VALUES ({i}, 'row-{i}');"));
    }
    // Rotate/checkpoint primary WAL generation; frames must still be in HA log.
    a.checkpoint();
    // More writes after checkpoint.
    for i in 7..=8 {
        a.expect_ok(&format!("INSERT INTO t VALUES ({i}, 'row-{i}');"));
    }
    let lsn_final = a.latest_lsn();
    wait_until(Duration::from_secs(5), "c catches up", || c.latest_lsn() == lsn_final);
    assert_eq!(c.checksum(), a.checksum());

    // Restart B from its persisted state; it must resume and catch up via HA log.
    let mut ob2 = StartOpts::new("b", b_dir, b_addr, peers, HaRole::Standby);
    ob2.primary_addr = Some(a_addr);
    let b2 = Node::start(ob2);
    wait_until(Duration::from_secs(5), "b resumes and catches up", || {
        b2.latest_lsn() == lsn_final
    });
    assert_eq!(b2.checksum(), a.checksum());
    assert_eq!(b2.checksum(), c.checksum());
    let out = b2.expect_ok("SELECT COUNT(*) AS n FROM t;");
    assert_eq!(row_text(&out, 0, 0), "8");
    assert_eq!(b2.status().last_index, a.status().last_index);
}

#[test]
fn backup_restore_bootstrap_catches_up_through_ha_log_after_wal_rotation() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let a_dir = temp_dir("boot_a");
    let b_dir = temp_dir("boot_b");
    let c_dir = temp_dir("boot_c");
    let a = Node::start(StartOpts::new("a", a_dir, a_addr.clone(), peers.clone(), primary_role()));
    let mut ob = StartOpts::new("b", b_dir, b_addr.clone(), peers.clone(), HaRole::Standby);
    ob.primary_addr = Some(a_addr.clone());
    let b = Node::start(ob);
    let mut oc = StartOpts::new("c", c_dir, c_addr, peers.clone(), HaRole::Standby);
    oc.primary_addr = Some(a_addr.clone());
    let c = Node::start(oc);

    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY, v TEXT);");
    for i in 1..=3 {
        a.expect_ok(&format!("INSERT INTO t VALUES ({i}, 'pre-{i}');"));
    }
    let lsn_backup = a.latest_lsn();
    wait_until(Duration::from_secs(5), "b/c pre-backup catchup", || {
        b.latest_lsn() == lsn_backup && c.latest_lsn() == lsn_backup
    });
    let backup_checksum = a.checksum();

    // Create an online-consistent physical backup while primary is running.
    let repo_dir = temp_dir("boot_repo");
    let mut repo_env = OsEnv::new(repo_dir.clone()).unwrap();
    let backup_report = {
        let mut guard = a.engine.lock().unwrap();
        backup_table_engine_owned(&mut guard, &mut repo_env, "", &BackupOptions::default()).unwrap()
    };
    assert_eq!(backup_report.manifest.backup_lsn, lsn_backup);
    let _ = backup_checksum;

    // Write post-backup rows and rotate the primary WAL; HA log still retains frames.
    for i in 4..=7 {
        a.expect_ok(&format!("INSERT INTO t VALUES ({i}, 'post-{i}');"));
    }
    a.checkpoint();
    a.expect_ok("INSERT INTO t VALUES (8, 'post-8');");
    let lsn_final = a.latest_lsn();
    wait_until(Duration::from_secs(5), "c post-backup catchup", || c.latest_lsn() == lsn_final);

    // Stop old B, restore backup into a brand-new data dir for node "b", and start it
    // as a standby with no HA state file: it must baseline at the backup LSN and catch up.
    b.stop();
    std::thread::sleep(Duration::from_millis(120));
    let restored_dir = temp_dir("boot_b_restored");
    let mut target_env = OsEnv::new(restored_dir.clone()).unwrap();
    let restore_report = restore_backup(
        &mut repo_env,
        "",
        &mut target_env,
        PREFIX,
        &RestoreOptions::default(),
    )
    .unwrap();
    assert_eq!(restore_report.restored_lsn, lsn_backup);
    drop(target_env);
    // Target dir must not contain stale HA state from the original node.
    assert!(!restored_dir.join(".axion-ha-state").exists());

    let mut ob2 = StartOpts::new(
        "b",
        restored_dir,
        b_addr,
        peers,
        HaRole::Standby,
    );
    ob2.primary_addr = Some(a_addr.clone());
    let b2 = Node::start(ob2);
    wait_until(Duration::from_secs(5), "restored standby catches up", || {
        b2.latest_lsn() == lsn_final
    });
    assert_eq!(b2.checksum(), a.checksum());
    assert_eq!(b2.checksum(), c.checksum());
    let out = b2.expect_ok("SELECT COUNT(*) AS n FROM t;");
    assert_eq!(row_text(&out, 0, 0), "8");
    assert_eq!(b2.status().last_index, a.status().last_index);
}

#[test]
fn primary_restart_recovers_unlogged_wal_tail_into_ha_log() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let a_dir = temp_dir("tail_a");
    let a = Node::start(StartOpts::new(
        "a",
        a_dir.clone(),
        a_addr.clone(),
        peers.clone(),
        primary_role(),
    ));
    let mut ob = StartOpts::new("b", temp_dir("tail_b"), b_addr, peers.clone(), HaRole::Standby);
    ob.primary_addr = Some(a_addr.clone());
    let b = Node::start(ob);
    let mut oc = StartOpts::new("c", temp_dir("tail_c"), c_addr, peers.clone(), HaRole::Standby);
    oc.primary_addr = Some(a_addr.clone());
    let c = Node::start(oc);
    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY);");
    a.expect_ok("INSERT INTO t VALUES (1);");
    let lsn1 = a.latest_lsn();
    wait_until(Duration::from_secs(5), "b/c catch up lsn1", || {
        b.latest_lsn() == lsn1 && c.latest_lsn() == lsn1
    });
    let idx1 = a.status().last_index;

    // Simulate a crash window where the local LSM WAL advanced without the HA
    // log entry being appended (direct engine write bypassing the SQL HA hook).
    {
        let mut guard = a.engine.lock().unwrap();
        guard.execute_sql("INSERT INTO t VALUES (2);").unwrap();
    }
    let lsn2 = a.latest_lsn();
    assert_eq!(lsn2, lsn1 + 1);
    a.stop();
    std::thread::sleep(Duration::from_millis(120));

    // Restart primary on the same data dir; startup must recover the WAL tail into
    // the HA log and then replicate it to reconnecting standbys.
    let a2 = Node::start(StartOpts::new(
        "a",
        a_dir,
        a_addr,
        peers,
        primary_role(),
    ));
    assert_eq!(a2.status().last_index, idx1 + 1);
    assert_eq!(a2.latest_lsn(), lsn2);
    wait_until(Duration::from_secs(5), "b/c catch up recovered tail", || {
        b.latest_lsn() == lsn2 && c.latest_lsn() == lsn2
    });
    assert_eq!(b.checksum(), a2.checksum());
    assert_eq!(c.checksum(), a2.checksum());
    let out = b.expect_ok("SELECT COUNT(*) AS n FROM t;");
    assert_eq!(row_text(&out, 0, 0), "2");
    a2.expect_ok("INSERT INTO t VALUES (3);");
    let lsn3 = a2.latest_lsn();
    wait_until(Duration::from_secs(5), "b/c catch up new write", || {
        b.latest_lsn() == lsn3 && c.latest_lsn() == lsn3
    });
    assert_eq!(b.checksum(), a2.checksum());
    assert_eq!(c.checksum(), a2.checksum());
}
