mod common;

use std::process::Command;
use std::time::Duration;

use axion_ha::state;
use axion_ha::{HaPeer, HaRole};
use common::*;

fn primary_role() -> HaRole {
    HaRole::Primary {
        promote: false,
        force_promote: false,
    }
}

fn auto_opts(
    id: &str,
    dir: std::path::PathBuf,
    addr: String,
    peers: Vec<HaPeer>,
    role: HaRole,
    primary_addr: Option<String>,
) -> StartOpts {
    let mut o = StartOpts::new(id, dir, addr, peers, role);
    o.auto_election = true;
    o.election_timeout = Duration::from_millis(450);
    o.heartbeat_interval = Duration::from_millis(60);
    o.leader_lease = Duration::from_millis(250);
    o.primary_addr = primary_addr;
    o
}

fn is_primary(node: &Node) -> bool {
    let s = node.status();
    s.role_str() == "primary" && !s.fenced && !s.read_only
}

#[test]
fn dynamic_membership_add_standby_promote_voter_remove_dead_and_quorum_failure() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let d_addr = free_addr();
    let peers3 = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let a = Node::start(StartOpts::new(
        "a",
        temp_dir("mem_a"),
        a_addr.clone(),
        peers3.clone(),
        primary_role(),
    ));
    let mut ob = StartOpts::new(
        "b",
        temp_dir("mem_b"),
        b_addr.clone(),
        peers3.clone(),
        HaRole::Standby,
    );
    ob.primary_addr = Some(a_addr.clone());
    let b = Node::start(ob);
    let c_dir = temp_dir("mem_c");
    let mut oc = StartOpts::new(
        "c",
        c_dir.clone(),
        c_addr.clone(),
        peers3.clone(),
        HaRole::Standby,
    );
    oc.primary_addr = Some(a_addr.clone());
    let c = Node::start(oc);

    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY, v TEXT);");
    a.expect_ok("INSERT INTO t VALUES (1, 'base');");
    let lsn0 = a.latest_lsn();
    wait_until(Duration::from_secs(5), "initial replication", || {
        b.latest_lsn() == lsn0 && c.latest_lsn() == lsn0
    });
    let primary = a.primary.as_ref().unwrap();

    let err = primary
        .add_member("d", &d_addr, true)
        .expect_err("offline new voter must be rejected");
    let msg = err.to_string();
    assert!(msg.contains("unreachable") || msg.contains("behind"), "{msg}");
    assert_eq!(primary.membership().version, 0);

    let exe = env!("CARGO_BIN_EXE_axion-ha");
    let out = Command::new(exe)
        .args([
            "add-member",
            "--addr",
            &a_addr,
            "--token",
            TOKEN,
            "--id",
            "d",
            "--member-addr",
            &d_addr,
            "--standby",
            "--timeout-ms",
            "2000",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("membership_version=1"),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let mem1 = primary.membership();
    assert_eq!(mem1.version, 1);
    assert_eq!(mem1.members.len(), 4);
    assert_eq!(
        mem1.members.iter().find(|m| m.id == "d").unwrap().voter,
        false
    );

    let peers4 = make_peers(
        &["a", "b", "c", "d"],
        &[
            a_addr.clone(),
            b_addr.clone(),
            c_addr.clone(),
            d_addr.clone(),
        ],
    );
    let d_dir = temp_dir("mem_d");
    let mut od = StartOpts::new(
        "d",
        d_dir.clone(),
        d_addr.clone(),
        peers4,
        HaRole::Standby,
    );
    od.primary_addr = Some(a_addr.clone());
    let d = Node::start(od);
    wait_until(Duration::from_secs(6), "new standby learns membership and catches up", || {
        let ds = d.status();
        ds.membership_version == 1
            && ds.members.len() == 4
            && d.latest_lsn() == lsn0
    });
    assert!(d.is_read_only());

    let mem2 = primary.add_member("d", &d_addr, true).unwrap();
    assert_eq!(mem2.version, 2);
    assert_eq!(mem2.members.iter().filter(|m| m.voter).count(), 4);
    assert!((mem2.members.iter().find(|m| m.id == "d").unwrap()).voter);

    a.expect_ok("INSERT INTO t VALUES (2, 'four');");
    let lsn2 = a.latest_lsn();
    wait_until(Duration::from_secs(5), "four-node replication", || {
        b.latest_lsn() == lsn2 && c.latest_lsn() == lsn2 && d.latest_lsn() == lsn2
    });

    b.stop();
    std::thread::sleep(Duration::from_millis(120));
    let mem3 = primary.remove_member("b").unwrap();
    assert_eq!(mem3.version, 3);
    assert_eq!(mem3.members.len(), 3);
    assert!(mem3.members.iter().all(|m| m.id != "b"));
    assert_eq!(mem3.members.iter().filter(|m| m.voter).count(), 3);

    assert!(primary.remove_member("a").is_err());
    assert!(primary.remove_member("nope").is_err());

    a.expect_ok("INSERT INTO t VALUES (3, 'after-remove');");
    let lsn3 = a.latest_lsn();
    wait_until(Duration::from_secs(5), "remaining members replicate", || {
        c.latest_lsn() == lsn3 && d.latest_lsn() == lsn3
    });

    c.stop();
    d.stop();
    std::thread::sleep(Duration::from_millis(120));
    let err = primary
        .remove_member("d")
        .expect_err("membership change without old quorum must fail");
    let msg = err.to_string();
    assert!(msg.contains("old config votes") || msg.contains("quorum"), "{msg}");
    let mem_after = primary.membership();
    assert_eq!(mem_after.version, 3);
    assert_eq!(mem_after.members.len(), 3);
    let persisted = state::load_state(&a.dir).unwrap().unwrap();
    assert_eq!(persisted.membership_version, 3);
    assert!(persisted.pending_membership.is_none());

    let mut oc2 = StartOpts::new(
        "c",
        c_dir.clone(),
        c_addr.clone(),
        peers3,
        HaRole::Standby,
    );
    oc2.primary_addr = Some(a_addr.clone());
    let c2 = Node::start(oc2);
    wait_until(Duration::from_secs(5), "c rejoins membership v3", || {
        c2.status().membership_version == 3 && c2.latest_lsn() == a.latest_lsn()
    });
    a.expect_ok("INSERT INTO t VALUES (4, 'still-writable');");
    let lsn4 = a.latest_lsn();
    wait_until(Duration::from_secs(5), "c replicates after failed change", || {
        c2.latest_lsn() == lsn4
    });
}

#[test]
fn pending_membership_config_is_inactive_and_cleared_on_primary_restart() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let peers = make_peers(&["a", "b"], &[a_addr.clone(), b_addr.clone()]);
    let dir = temp_dir("mem_crash_a");
    let opts = StartOpts::new("a", dir.clone(), a_addr.clone(), peers.clone(), primary_role());
    let a = Node::start(opts.clone());
    a.stop();
    std::thread::sleep(Duration::from_millis(80));

    let mut st = state::load_state(&dir).unwrap().unwrap();
    st.pending_membership = Some((
        1,
        vec![
            axion_ha::HaMember {
                id: "a".into(),
                addr: a_addr.clone(),
                voter: true,
            },
            axion_ha::HaMember {
                id: "b".into(),
                addr: b_addr.clone(),
                voter: true,
            },
        ],
    ));
    state::save_state(&dir, &st).unwrap();

    let a2 = Node::start(opts);
    let mem = a2.primary.as_ref().unwrap().membership();
    assert_eq!(mem.version, 0, "uncommitted prepared config must not activate");
    assert_eq!(mem.members.len(), 2);
    let persisted = state::load_state(&dir).unwrap().unwrap();
    assert!(persisted.pending_membership.is_none());
}

#[test]
fn auto_drain_hands_off_and_promote_other_transfers_to_specific_target() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let a_dir = temp_dir("handoff_a");
    let a = Node::start(auto_opts(
        "a",
        a_dir.clone(),
        a_addr.clone(),
        peers.clone(),
        primary_role(),
        None,
    ));
    let b = Node::start(auto_opts(
        "b",
        temp_dir("handoff_b"),
        b_addr.clone(),
        peers.clone(),
        HaRole::Standby,
        Some(a_addr.clone()),
    ));
    let c = Node::start(auto_opts(
        "c",
        temp_dir("handoff_c"),
        c_addr.clone(),
        peers.clone(),
        HaRole::Standby,
        Some(a_addr.clone()),
    ));
    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY, v TEXT);");
    a.expect_ok("INSERT INTO t VALUES (1, 'base');");
    let lsn0 = a.latest_lsn();
    wait_until(Duration::from_secs(5), "standbys catch up baseline", || {
        b.latest_lsn() == lsn0 && c.latest_lsn() == lsn0
    });

    let drained = a.primary.as_ref().unwrap().drain().unwrap();
    assert!(drained.fenced);
    assert!(a.query("INSERT INTO t VALUES (2, 'drained');").error.is_some());
    wait_until(Duration::from_secs(6), "auto standbys elect after drain", || {
        is_primary(&b) ^ is_primary(&c)
    });
    let (leader, follower) = if is_primary(&b) { (&b, &c) } else { (&c, &b) };
    leader.expect_ok("INSERT INTO t VALUES (2, 'after-drain');");
    let lsn1 = leader.latest_lsn();
    wait_until(Duration::from_secs(5), "follower catches drained handoff", || {
        follower.latest_lsn() == lsn1
    });
    assert_eq!(follower.checksum(), leader.checksum());

    a.stop();
    let a2 = Node::start(auto_opts(
        "a",
        a_dir,
        a_addr.clone(),
        peers.clone(),
        HaRole::Standby,
        Some(leader.ha_addr.clone()),
    ));
    wait_until(Duration::from_secs(6), "old drained primary rejoins read-only", || {
        a2.is_read_only() && a2.latest_lsn() == lsn1
    });

    let target = follower;
    let old_epoch = leader.status().epoch;
    let transferred = leader
        .standby
        .as_ref()
        .unwrap()
        .promote_other(&target.id)
        .unwrap();
    assert_eq!(transferred.role_str(), "primary");
    assert!(!transferred.fenced);
    assert!(transferred.epoch > old_epoch);
    wait_until(Duration::from_secs(6), "target becomes primary and old leader demotes", || {
        is_primary(target) && !is_primary(leader) && leader.is_read_only()
    });
    target.expect_ok("INSERT INTO t VALUES (3, 'after-transfer');");
    let lsn2 = target.latest_lsn();
    wait_until(Duration::from_secs(8), "all nodes converge after targeted transfer", || {
        leader.latest_lsn() == lsn2
            && a2.latest_lsn() == lsn2
            && follower.latest_lsn() == lsn2
    });
    assert_eq!(leader.checksum(), target.checksum());
    assert_eq!(a2.checksum(), target.checksum());
    assert!(!is_primary(&a2));
}
