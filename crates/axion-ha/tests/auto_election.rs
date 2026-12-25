mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use axion_ha::state;
use axion_ha::{HaConfig, HaPeer, HaRole, HaStandby};
use common::*;

fn primary_role() -> HaRole {
    HaRole::Primary {
        promote: false,
        force_promote: false,
    }
}

fn auto_start_opts(id: &str, dir: std::path::PathBuf, addr: String, peers: Vec<HaPeer>, role: HaRole, primary_addr: Option<String>) -> StartOpts {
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
fn three_node_auto_primary_crash_elects_leader_and_writes_continue() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let a_dir = temp_dir("auto_crash_a");
    let b_dir = temp_dir("auto_crash_b");
    let c_dir = temp_dir("auto_crash_c");
    let a = Node::start(auto_start_opts(
        "a", a_dir, a_addr.clone(), peers.clone(), primary_role(), None,
    ));
    let b = Node::start(auto_start_opts(
        "b", b_dir.clone(), b_addr.clone(), peers.clone(), HaRole::Standby, Some(a_addr.clone()),
    ));
    let c = Node::start(auto_start_opts(
        "c", c_dir.clone(), c_addr.clone(), peers.clone(), HaRole::Standby, Some(a_addr.clone()),
    ));
    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY, v TEXT);");
    a.expect_ok("INSERT INTO t VALUES (1, 'before');");
    let lsn1 = a.latest_lsn();
    wait_until(Duration::from_secs(5), "standbys catch up", || {
        b.latest_lsn() == lsn1 && c.latest_lsn() == lsn1
    });

    // Kill the primary. One standby must detect unreachable primary, win a
    // majority election, and serve writes through its PGWire endpoint.
    a.stop();
    wait_until(Duration::from_secs(6), "one auto standby becomes primary", || {
        is_primary(&b) ^ is_primary(&c)
    });
    let (leader, follower) = if is_primary(&b) { (&b, &c) } else { (&c, &b) };
    let ls = leader.status();
    assert!(ls.auto_election);
    assert!(ls.epoch >= 2, "election must bump epoch: {ls:?}");
    assert!(!ls.fenced);
    assert!(ls.lease_valid, "new leader must hold an active lease: {ls:?}");
    assert_eq!(ls.role_str(), "primary");
    assert!(leader.wait_for_index(ls.last_index, Duration::from_secs(1)).is_ok());

    // Promotion is persisted durably with epoch and lease metadata.
    let persisted = state::load_state(&leader.dir).unwrap().unwrap();
    assert_eq!(persisted.role, state::ROLE_PRIMARY);
    assert_eq!(persisted.epoch, ls.epoch);
    assert_eq!(persisted.lease_epoch, ls.epoch);
    assert!(persisted.lease_expires_at_ms > 0);

    leader.expect_ok("INSERT INTO t VALUES (2, 'after');");
    let lsn2 = leader.latest_lsn();
    assert!(lsn2 > lsn1);
    wait_until(Duration::from_secs(6), "remaining standby replicates from elected leader", || {
        follower.latest_lsn() == lsn2
    });
    assert_eq!(follower.checksum(), leader.checksum());
    let out = follower.expect_ok("SELECT COUNT(*) AS n FROM t;");
    assert_eq!(row_text(&out, 0, 0), "2");
    let out = leader.expect_ok("SELECT COUNT(*) AS n FROM t;");
    assert_eq!(row_text(&out, 0, 0), "2");
    assert!(follower.status().epoch >= ls.epoch);
    assert!(follower.is_read_only());
}

#[test]
fn minority_partition_does_not_promote_and_old_primary_fences_then_rejoins_readonly() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let a_dir = temp_dir("auto_part_a");
    let b_dir = temp_dir("auto_part_b");
    let c_dir = temp_dir("auto_part_c");
    let a = Node::start(auto_start_opts(
        "a", a_dir.clone(), a_addr.clone(), peers.clone(), primary_role(), None,
    ));
    let b = Node::start(auto_start_opts(
        "b", b_dir.clone(), b_addr.clone(), peers.clone(), HaRole::Standby, Some(a_addr.clone()),
    ));
    let c = Node::start(auto_start_opts(
        "c", c_dir.clone(), c_addr.clone(), peers.clone(), HaRole::Standby, Some(a_addr.clone()),
    ));
    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY, v TEXT);");
    a.expect_ok("INSERT INTO t VALUES (1, 'base');");
    let lsn1 = a.latest_lsn();
    wait_until(Duration::from_secs(5), "b/c catch up", || {
        b.latest_lsn() == lsn1 && c.latest_lsn() == lsn1
    });

    // Isolate old primary A and one standby C from the majority: A loses its
    // lease/quorum and fences; B alone (1/3) must never promote.
    b.stop();
    c.stop();
    wait_until(Duration::from_secs(3), "old primary fences on lease/quorum loss", || {
        a.status().fenced
    });
    let st = a.status();
    assert!(!st.lease_valid);
    assert!(st.last_error.contains("lease") || st.last_error.contains("quorum"), "{}", st.last_error);
    assert!(a.query("INSERT INTO t VALUES (2, 'split');").error.is_some());
    assert!(a.query("SELECT COUNT(*) FROM t;").error.is_some());

    // Restart B and C together: with A fenced/isolated, B/C majority elect a
    // leader and continue writes; A stays unavailable in its minority.
    let b2 = Node::start(auto_start_opts(
        "b", b_dir.clone(), b_addr.clone(), peers.clone(), HaRole::Standby, Some(a_addr.clone()),
    ));
    let c2 = Node::start(auto_start_opts(
        "c", c_dir.clone(), c_addr.clone(), peers.clone(), HaRole::Standby, Some(a_addr.clone()),
    ));
    wait_until(Duration::from_secs(6), "b/c majority elects leader", || {
        is_primary(&b2) ^ is_primary(&c2)
    });
    let (leader, follower) = if is_primary(&b2) { (&b2, &c2) } else { (&c2, &b2) };
    leader.expect_ok("INSERT INTO t VALUES (3, 'majority');");
    let lsn3 = leader.latest_lsn();
    wait_until(Duration::from_secs(5), "follower catches up majority write", || {
        follower.latest_lsn() == lsn3
    });

    // Old primary A cannot write (fenced) and restarting it as an auto standby
    // demotes it to read-only, never a second writable primary.
    assert!(a.query("INSERT INTO t VALUES (4, 'stale');").error.is_some());
    a.stop();
    let a2 = Node::start(auto_start_opts(
        "a", a_dir, a_addr.clone(), peers, HaRole::Standby, Some(leader.ha_addr.clone()),
    ));
    wait_until(Duration::from_secs(5), "old primary rejoins read-only", || {
        a2.is_read_only() && a2.status().last_index >= leader.status().last_index
    });
    assert!(a2.status().epoch >= leader.status().epoch);
    assert!(!is_primary(&a2), "rejoined old primary must stay read-only");
    assert!(a2.query("INSERT INTO t VALUES (5, 'readonly');").error.is_some());
    let out = a2.expect_ok("SELECT COUNT(*) AS n FROM t;");
    assert_eq!(row_text(&out, 0, 0), "2");
    assert_eq!(a2.checksum(), leader.checksum());
}

#[test]
fn minority_single_standby_never_promotes() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let a = Node::start(auto_start_opts(
        "a", temp_dir("min_a"), a_addr.clone(), peers.clone(), primary_role(), None,
    ));
    let b = Node::start(auto_start_opts(
        "b", temp_dir("min_b"), b_addr.clone(), peers.clone(), HaRole::Standby, Some(a_addr.clone()),
    ));
    let c = Node::start(auto_start_opts(
        "c", temp_dir("min_c"), c_addr.clone(), peers, HaRole::Standby, Some(a_addr.clone()),
    ));
    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY);");
    a.expect_ok("INSERT INTO t VALUES (1);");
    let lsn = a.latest_lsn();
    wait_until(Duration::from_secs(5), "catchup", || b.latest_lsn() == lsn && c.latest_lsn() == lsn);
    // Stop primary and one standby; remaining standby is a 1/3 minority.
    a.stop();
    c.stop();
    thread::sleep(Duration::from_millis(1200));
    let sb = b.status();
    assert_eq!(sb.role_str(), "standby");
    assert!(sb.read_only);
    assert!(b.query("INSERT INTO t VALUES (2);").error.is_some());
}

#[test]
fn two_node_auto_election_is_rejected_with_arbiter_guidance() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let peers = make_peers(&["a", "b"], &[a_addr.clone(), b_addr.clone()]);
    let mut cfg = HaConfig::new(
        "b",
        HaRole::Standby,
        b_addr,
        peers,
        temp_dir("two_auto"),
    );
    cfg.auto_election = true;
    cfg.heartbeat_interval = Duration::from_millis(50);
    cfg.leader_lease = Duration::from_millis(200);
    cfg.election_timeout = Duration::from_millis(400);
    let err = axion_ha::validate_quorum(&cfg).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("3 voters"), "{msg}");
    assert!(msg.contains("arbiter") || msg.contains("force-promote"), "{msg}");
    let err2 = validate_pair_start(cfg, &a_addr);
    assert!(err2.contains("auto_election"), "{err2}");
}

fn validate_pair_start(cfg: HaConfig, _addr: &str) -> String {
    let dir = cfg.state_dir.clone();
    let env = axion_hal::OsEnv::new(dir).unwrap();
    let engine = Arc::new(std::sync::Mutex::new(
        axion_schema::TableEngine::open_owned(env, PREFIX).unwrap(),
    ));
    match HaStandby::start(engine, cfg) {
        Ok(_) => panic!("2-node auto election must be rejected"),
        Err(err) => err.to_string(),
    }
}

#[test]
fn concurrent_transactions_continue_after_auto_failover_without_acked_loss_or_duplicates() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let a = Node::start(auto_start_opts(
        "a", temp_dir("auto_conc_a"), a_addr.clone(), peers.clone(), primary_role(), None,
    ));
    let b = Node::start(auto_start_opts(
        "b", temp_dir("auto_conc_b"), b_addr.clone(), peers.clone(), HaRole::Standby, Some(a_addr.clone()),
    ));
    let c = Node::start(auto_start_opts(
        "c", temp_dir("auto_conc_c"), c_addr.clone(), peers.clone(), HaRole::Standby, Some(a_addr.clone()),
    ));
    a.expect_ok("CREATE TABLE ledger (id INT PRIMARY KEY, worker INT NOT NULL);");
    a.expect_ok("INSERT INTO ledger VALUES (0, 0);");
    let lsn = a.latest_lsn();
    wait_until(Duration::from_secs(5), "initial replication", || {
        b.latest_lsn() == lsn && c.latest_lsn() == lsn
    });

    let stop = Arc::new(AtomicBool::new(false));
    let a_pg = a.pg_addr;
    let b_pg = b.pg_addr;
    let c_pg = c.pg_addr;
    let mut handles = Vec::new();
    let acked = Arc::new(std::sync::Mutex::new(Vec::<i64>::new()));
    for worker in 0..2i64 {
        let stop = Arc::clone(&stop);
        let acked = Arc::clone(&acked);
        handles.push(thread::spawn(move || {
            let mut next_id = 1 + worker * 100;
            while !stop.load(Ordering::SeqCst) {
                let id = next_id;
                next_id += 1;
                let mut committed = false;
                for pg in [a_pg, b_pg, c_pg] {
                    let ok = (|| -> bool {
                        let Ok(stream) = std::net::TcpStream::connect_timeout(&pg, Duration::from_millis(150)) else {
                            return false;
                        };
                        let Ok(mut client) = axion_pgwire::PgClient::connect(stream, "postgres", "axiondb", false) else {
                            return false;
                        };
                        if let Ok(out) = client.query("BEGIN;") {
                            if out.error.is_some() {
                                return false;
                            }
                        } else {
                            return false;
                        }
                        let sql = format!("INSERT INTO ledger VALUES ({id}, {worker});");
                        match client.query(&sql) {
                            Ok(out) if out.error.is_none() => {}
                            _ => {
                                let _ = client.query("ROLLBACK;");
                                return false;
                            }
                        }
                        match client.query("COMMIT;") {
                            Ok(out) if out.error.is_none() => true,
                            _ => false,
                        }
                    })();
                    if ok {
                        acked.lock().unwrap().push(id);
                        committed = true;
                        break;
                    }
                }
                if !committed {
                    thread::sleep(Duration::from_millis(40));
                }
            }
        }));
    }
    // Let a few transactions commit on A, then crash A mid-flight.
    wait_until(Duration::from_secs(5), "some concurrent tx commit before failover", || {
        a.engine.lock().unwrap().store().latest_lsn() > lsn + 4
    });
    a.stop();
    wait_until(Duration::from_secs(6), "auto leader elected", || {
        is_primary(&b) ^ is_primary(&c)
    });
    let (leader, follower) = if is_primary(&b) { (&b, &c) } else { (&c, &b) };
    // Let retry loops succeed against the new leader for a while.
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while std::time::Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    stop.store(true, Ordering::SeqCst);
    for h in handles {
        h.join().unwrap();
    }
    let acked_ids = acked.lock().unwrap().clone();
    assert!(acked_ids.len() >= 4, "expected writes to continue after failover, got {}", acked_ids.len());
    let mut dedup = acked_ids.clone();
    dedup.sort_unstable();
    dedup.dedup();
    assert_eq!(dedup.len(), acked_ids.len(), "duplicate acked ids observed");
    let lsn_final = leader.latest_lsn();
    wait_until(Duration::from_secs(8), "follower converges after failover", || {
        follower.latest_lsn() == lsn_final
    });
    assert_eq!(follower.checksum(), leader.checksum());
    // Every acknowledged row must survive failover exactly once. An attempt whose
    // COMMIT returned an error during the failover window may still be present as an
    // in-doubt committed row (Raft-style leader completeness); that is not acked loss
    // and primary-key uniqueness rules out duplicates.
    let out = leader.expect_ok("SELECT id FROM ledger ORDER BY id;");
    let mut ids: Vec<i64> = out
        .rows
        .iter()
        .map(|r| r[0].as_deref().unwrap().parse::<i64>().unwrap())
        .collect();
    assert!(ids.contains(&0), "baseline row lost");
    for id in &acked_ids {
        assert!(ids.contains(id), "acknowledged id {id} lost after failover");
    }
    ids.sort_unstable();
    let before = ids.len();
    ids.dedup();
    assert_eq!(before, ids.len(), "duplicate rows after failover");
    assert!(ids.len() >= acked_ids.len() + 1);
    let out_f = follower.expect_ok("SELECT COUNT(*) AS n FROM ledger;");
    assert_eq!(row_text(&out_f, 0, 0), ids.len().to_string());
}

#[test]
fn follower_read_consistency_status_wait_for_index_and_staleness_bound() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let a = Node::start(StartOpts::new(
        "a", temp_dir("read_a"), a_addr.clone(), peers.clone(), primary_role(),
    ));
    let mut ob = StartOpts::new(
        "b", temp_dir("read_b"), b_addr.clone(), peers.clone(), HaRole::Standby,
    );
    ob.primary_addr = Some(a_addr.clone());
    ob.read_max_staleness = Some(Duration::from_millis(300));
    let b = Node::start(ob);
    let mut oc = StartOpts::new("c", temp_dir("read_c"), c_addr.clone(), peers, HaRole::Standby);
    oc.primary_addr = Some(a_addr.clone());
    let c = Node::start(oc);

    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY);");
    a.expect_ok("INSERT INTO t VALUES (1);");
    let idx = a.status().last_index;
    let lsn = a.latest_lsn();
    let waited = b.wait_for_index(idx, Duration::from_secs(3)).unwrap();
    assert_eq!(waited.applied_index, idx);
    assert_eq!(waited.applied_lsn, lsn);
    assert_eq!(waited.last_index, idx);
    assert_eq!(waited.local_lsn, lsn);
    assert_eq!(waited.read_only, true);
    wait_until(Duration::from_secs(3), "b sees zero known lag", || {
        let s = b.status();
        s.primary_last_index >= idx && s.lag_entries == 0 && s.primary_contact_age_ms.is_some()
    });
    assert!(b.wait_for_index(idx + 99, Duration::from_millis(80)).is_err());
    assert_eq!(b.applied_index(), idx);
    assert_eq!(b.applied_lsn(), lsn);

    // Bounded-staleness guard on SQL reads: fresh standby reads work; after
    // primary loss beyond max_staleness, reads fail closed instead of serving
    // unbounded stale data. C has no staleness guard and still reads locally.
    let out = b.expect_ok("SELECT COUNT(*) AS n FROM t;");
    assert_eq!(row_text(&out, 0, 0), "1");
    a.stop();
    wait_until(Duration::from_secs(5), "b staleness guard trips", || {
        b.query("SELECT COUNT(*) AS n FROM t;").error.is_some()
    });
    let c_out = c.expect_ok("SELECT COUNT(*) AS n FROM t;");
    assert_eq!(row_text(&c_out, 0, 0), "1");
    let cs = c.status();
    assert!(cs.primary_contact_age_ms.unwrap_or(0) > 0);
    assert!(!cs.auto_election);
    assert!(cs.read_only);
}

#[test]
fn five_node_auto_failover_keeps_majority_quorum() {
    let addrs: Vec<String> = (0..5).map(|_| free_addr()).collect();
    let ids = ["a", "b", "c", "d", "e"];
    let peers = make_peers(&ids, &addrs);
    let mut nodes = Vec::new();
    for (i, id) in ids.iter().enumerate() {
        let role = if i == 0 { primary_role() } else { HaRole::Standby };
        let primary_addr = if i == 0 { None } else { Some(addrs[0].clone()) };
        nodes.push(Node::start(auto_start_opts(
            id,
            temp_dir(&format!("five_{id}")),
            addrs[i].clone(),
            peers.clone(),
            role,
            primary_addr,
        )));
    }
    let primary = nodes.remove(0);
    primary.expect_ok("CREATE TABLE t (id INT PRIMARY KEY);");
    primary.expect_ok("INSERT INTO t VALUES (1);");
    let lsn = primary.latest_lsn();
    wait_until(Duration::from_secs(5), "all 4 standbys catch up", || {
        nodes.iter().all(|n| n.latest_lsn() == lsn)
    });
    primary.stop();
    wait_until(Duration::from_secs(6), "exactly one of 4 standbys elected", || {
        nodes.iter().filter(|n| is_primary(n)).count() == 1
    });
    let leader_idx = nodes.iter().position(is_primary).unwrap();
    let leader = &nodes[leader_idx];
    let epoch = leader.status().epoch;
    assert!(epoch >= 2);
    leader.expect_ok("INSERT INTO t VALUES (2);");
    let lsn2 = leader.latest_lsn();
    wait_until(Duration::from_secs(6), "at least majority of 5 replicate new write", || {
        nodes.iter().filter(|n| n.latest_lsn() == lsn2).count() >= 3
    });
    // All remaining standbys eventually converge on the new epoch.
    wait_until(Duration::from_secs(6), "all surviving nodes converge", || {
        nodes.iter().all(|n| n.latest_lsn() == lsn2 && n.status().epoch >= epoch)
    });
    let leader = &nodes[leader_idx];
    for (i, n) in nodes.iter().enumerate() {
        if i == leader_idx {
            continue;
        }
        assert!(!is_primary(n));
        assert_eq!(n.checksum(), leader.checksum());
    }
    let out = leader.expect_ok("SELECT COUNT(*) AS n FROM t;");
    assert_eq!(row_text(&out, 0, 0), "2");
}
