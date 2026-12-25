mod common;

use std::time::Duration;

use axion_ha::HaRole;
use common::proxy::PartitionNet;
use common::*;

fn primary_role() -> HaRole {
    HaRole::Primary {
        promote: false,
        force_promote: false,
    }
}

fn auto_opts_for_net(
    id: &str,
    net: &PartitionNet,
    role: HaRole,
    preferred: Option<&str>,
) -> StartOpts {
    let peers = net.peers_for(id);
    let addr = net.real_addr(id);
    let mut o = StartOpts::new(id, temp_dir(&format!("net_{id}")), addr, peers.clone(), role);
    o.auto_election = true;
    o.election_timeout = Duration::from_millis(450);
    o.heartbeat_interval = Duration::from_millis(60);
    o.leader_lease = Duration::from_millis(250);
    if let Some(pref) = preferred {
        o.primary_addr = peers
            .iter()
            .find(|p| p.id == pref)
            .map(|p| p.addr.clone());
    }
    o
}

fn static_opts_for_net(
    id: &str,
    net: &PartitionNet,
    role: HaRole,
    preferred: Option<&str>,
) -> StartOpts {
    let peers = net.peers_for(id);
    let addr = net.real_addr(id);
    let mut o = StartOpts::new(id, temp_dir(&format!("nets_{id}")), addr, peers.clone(), role);
    if let Some(pref) = preferred {
        o.primary_addr = peers
            .iter()
            .find(|p| p.id == pref)
            .map(|p| p.addr.clone());
    }
    o
}

fn is_primary(node: &Node) -> bool {
    let s = node.status();
    s.role_str() == "primary" && !s.fenced && !s.read_only
}

#[test]
fn three_node_packet_partition_majority_continues_minority_standby_no_promotion_and_heal_catches_up() {
    let ids = ["a", "b", "c"];
    let addrs: Vec<String> = ids.iter().map(|_| free_addr()).collect();
    let net = PartitionNet::new(&ids, &addrs);
    let a = Node::start(auto_opts_for_net("a", &net, primary_role(), None));
    let b = Node::start(auto_opts_for_net("b", &net, HaRole::Standby, Some("a")));
    let c = Node::start(auto_opts_for_net("c", &net, HaRole::Standby, Some("a")));

    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY, v TEXT);");
    a.expect_ok("INSERT INTO t VALUES (1, 'base');");
    let lsn0 = a.latest_lsn();
    wait_until(Duration::from_secs(5), "all three catch up baseline", || {
        b.latest_lsn() == lsn0 && c.latest_lsn() == lsn0
    });

    net.isolate(&["c"], &ids, true);
    wait_until(Duration::from_secs(5), "majority side writes while c isolated", || {
        a.expect_ok("INSERT INTO t VALUES (2, 'majority');").error.is_none()
    });
    let lsn1 = a.latest_lsn();
    wait_until(Duration::from_secs(5), "b replicates across majority link", || {
        b.latest_lsn() == lsn1
    });
    std::thread::sleep(Duration::from_millis(1200));
    assert!(!is_primary(&c), "minority standby must not promote: {:?}", c.status());
    assert!(c.is_read_only());
    assert!(!c.status().fenced);
    assert_eq!(c.latest_lsn(), lsn0);
    assert!(a.status().lease_valid, "majority primary keeps lease: {:?}", a.status());

    net.isolate(&["c"], &ids, false);
    wait_until(Duration::from_secs(8), "healed c catches up", || {
        c.latest_lsn() == lsn1 && c.status().epoch >= a.status().epoch
    });
    assert_eq!(c.checksum(), a.checksum());
    assert_eq!(c.checksum(), b.checksum());
    assert!(c.is_read_only());
    assert!(!is_primary(&c));
    assert!(is_primary(&a));
}

#[test]
fn three_node_packet_partition_fences_isolated_primary_majority_elects_and_old_primary_rejoins() {
    let ids = ["a", "b", "c"];
    let addrs: Vec<String> = ids.iter().map(|_| free_addr()).collect();
    let net = PartitionNet::new(&ids, &addrs);
    let a = Node::start(auto_opts_for_net("a", &net, primary_role(), None));
    let b = Node::start(auto_opts_for_net("b", &net, HaRole::Standby, Some("a")));
    let c = Node::start(auto_opts_for_net("c", &net, HaRole::Standby, Some("a")));

    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY, v TEXT);");
    a.expect_ok("INSERT INTO t VALUES (1, 'base');");
    let lsn0 = a.latest_lsn();
    wait_until(Duration::from_secs(5), "baseline replication", || {
        b.latest_lsn() == lsn0 && c.latest_lsn() == lsn0
    });

    net.isolate(&["a"], &ids, true);
    wait_until(Duration::from_secs(6), "isolated old primary fences and majority elects", || {
        a.status().fenced && (is_primary(&b) ^ is_primary(&c))
    });
    assert!(a.query("INSERT INTO t VALUES (99, 'split');").error.is_some());
    let (leader, follower) = if is_primary(&b) { (&b, &c) } else { (&c, &b) };
    let new_epoch = leader.status().epoch;
    assert!(new_epoch >= 2, "majority leader must bump epoch: {:?}", leader.status());
    leader.expect_ok("INSERT INTO t VALUES (2, 'new');");
    let lsn1 = leader.latest_lsn();
    wait_until(Duration::from_secs(5), "majority follower catches up", || {
        follower.latest_lsn() == lsn1
    });
    assert_eq!(a.latest_lsn(), lsn0, "isolated old primary must not advance");

    net.isolate(&["a"], &ids, false);
    std::thread::sleep(Duration::from_millis(300));
    assert!(a.status().fenced);
    assert!(is_primary(leader) && !is_primary(&a) && !is_primary(follower));
    a.stop();
    let a2 = Node::start(auto_opts_for_net("a", &net, HaRole::Standby, None));
    wait_until(Duration::from_secs(8), "rejoined old primary catches up read-only", || {
        a2.is_read_only() && a2.latest_lsn() == lsn1
    });
    assert_eq!(a2.checksum(), leader.checksum());
    assert!(!is_primary(&a2));
    let out = a2.expect_ok("SELECT COUNT(*) AS n FROM t;");
    assert_eq!(row_text(&out, 0, 0), "2");
}

#[test]
fn five_node_packet_partition_two_node_minority_never_promotes_majority_three_continues() {
    let ids = ["a", "b", "c", "d", "e"];
    let addrs: Vec<String> = ids.iter().map(|_| free_addr()).collect();
    let net = PartitionNet::new(&ids, &addrs);
    let a = Node::start(auto_opts_for_net("a", &net, primary_role(), None));
    let b = Node::start(auto_opts_for_net("b", &net, HaRole::Standby, Some("a")));
    let c = Node::start(auto_opts_for_net("c", &net, HaRole::Standby, Some("a")));
    let d = Node::start(auto_opts_for_net("d", &net, HaRole::Standby, Some("a")));
    let e = Node::start(auto_opts_for_net("e", &net, HaRole::Standby, Some("a")));
    let followers = [&b, &c, &d, &e];

    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY, v TEXT);");
    a.expect_ok("INSERT INTO t VALUES (1, 'base');");
    let lsn0 = a.latest_lsn();
    wait_until(Duration::from_secs(6), "five-node baseline catchup", || {
        followers.iter().all(|n| n.latest_lsn() == lsn0)
    });

    net.isolate(&["a", "b"], &ids, true);
    wait_until(Duration::from_secs(8), "five-node majority elects and old primary fences", || {
        a.status().fenced
            && [&c, &d, &e].iter().filter(|n| is_primary(n)).count() == 1
    });
    std::thread::sleep(Duration::from_millis(1200));
    assert!(!is_primary(&a) && !is_primary(&b), "minority pair must not promote");
    let majority_nodes = [&c, &d, &e];
    let leader_idx = majority_nodes.iter().position(|n| is_primary(n)).unwrap();
    let leader = majority_nodes[leader_idx];
    assert_eq!(
        majority_nodes.iter().filter(|n| is_primary(n)).count(),
        1,
        "exactly one majority primary"
    );

    leader.expect_ok("INSERT INTO t VALUES (2, 'majority-five');");
    let lsn1 = leader.latest_lsn();
    wait_until(Duration::from_secs(6), "majority three converge", || {
        majority_nodes.iter().all(|n| n.latest_lsn() == lsn1)
    });
    assert_eq!(a.latest_lsn(), lsn0);
    assert_eq!(b.latest_lsn(), lsn0);

    net.isolate(&["a", "b"], &ids, false);
    wait_until(Duration::from_secs(8), "minority standby b rejoins and catches up", || {
        b.is_read_only() && b.latest_lsn() == lsn1
    });
    assert!(!is_primary(&b));
    assert!(a.status().fenced);
    a.stop();
    let a2 = Node::start(auto_opts_for_net("a", &net, HaRole::Standby, None));
    wait_until(Duration::from_secs(8), "old primary a rejoins read-only", || {
        a2.is_read_only() && a2.latest_lsn() == lsn1
    });
    assert_eq!(a2.checksum(), leader.checksum());
    assert_eq!(b.checksum(), leader.checksum());
    assert_eq!(
        [&b, &c, &d, &e].iter().filter(|n| is_primary(n)).count(),
        1,
        "exactly one surviving primary (the target leader)"
    );
    assert!(is_primary(leader));
    let out = leader.expect_ok("SELECT COUNT(*) AS n FROM t;");
    assert_eq!(row_text(&out, 0, 0), "2");
}

#[test]
fn packet_proxy_delay_drop_duplicate_reorder_heals_and_converges() {
    let ids = ["a", "b", "c"];
    let addrs: Vec<String> = ids.iter().map(|_| free_addr()).collect();
    let net = PartitionNet::new(&ids, &addrs);
    let a = Node::start(static_opts_for_net("a", &net, primary_role(), None));
    let b = Node::start(static_opts_for_net("b", &net, HaRole::Standby, Some("a")));
    let c = Node::start(static_opts_for_net("c", &net, HaRole::Standby, Some("a")));

    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY, v TEXT);");
    a.expect_ok("INSERT INTO t VALUES (1, 'base');");
    let lsn0 = a.latest_lsn();
    wait_until(Duration::from_secs(5), "static baseline catchup", || {
        b.latest_lsn() == lsn0 && c.latest_lsn() == lsn0
    });

    for (src, dst) in [("a", "b"), ("b", "a")] {
        net.set_delay(src, dst, 4);
        net.set_drop_every(src, dst, 13);
        net.set_duplicate_every(src, dst, 17);
        net.set_reorder(src, dst, true);
    }
    for i in 2..=6 {
        a.expect_ok(&format!("INSERT INTO t VALUES ({i}, 'fault-{i}');"));
    }
    let lsn_faults = a.latest_lsn();
    wait_until(Duration::from_secs(5), "c replicates while b link faulty", || {
        c.latest_lsn() == lsn_faults
    });

    net.clear_faults();
    wait_until(Duration::from_secs(10), "faulty standby b recovers and catches up", || {
        b.latest_lsn() == lsn_faults
    });
    assert_eq!(b.checksum(), a.checksum());
    assert_eq!(b.checksum(), c.checksum());
    let out = b.expect_ok("SELECT COUNT(*) AS n FROM t;");
    assert_eq!(row_text(&out, 0, 0), "6");
}
