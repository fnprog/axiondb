mod common;

use std::fs;
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

use axion_ha::state::{self, LogEntry, NodeState, ROLE_PRIMARY};
use axion_ha::{HaMember, HaRole, JointMembership, MembershipLogPhase, MembershipLogRecord};
use common::*;

fn primary_role() -> HaRole {
    HaRole::Primary {
        promote: false,
        force_promote: false,
    }
}

fn member(id: &str, addr: &str, voter: bool) -> HaMember {
    HaMember {
        id: id.to_string(),
        addr: addr.to_string(),
        voter,
    }
}

fn put_u32(buf: &mut Vec<u8>, v: u32) {
    buf.extend_from_slice(&v.to_le_bytes());
}
fn put_u64(buf: &mut Vec<u8>, v: u64) {
    buf.extend_from_slice(&v.to_le_bytes());
}
fn put_str(buf: &mut Vec<u8>, s: &str) {
    put_u32(buf, s.len() as u32);
    buf.extend_from_slice(s.as_bytes());
}

fn legacy_state_bytes(version: u32, node_id: &str, epoch: u64, membership_version: u64) -> Vec<u8> {
    let mut body = Vec::new();
    put_u32(&mut body, 0x4158_4841);
    put_u32(&mut body, version);
    put_str(&mut body, node_id);
    body.push(ROLE_PRIMARY);
    put_u64(&mut body, epoch);
    put_str(&mut body, "");
    body.push(0);
    put_u64(&mut body, 3); // base_index
    put_u64(&mut body, 7); // base_lsn
    put_u64(&mut body, 1); // base_log_epoch
    put_u64(&mut body, 3);
    put_u64(&mut body, 1);
    put_u64(&mut body, 7);
    body.push(0); // pending
    if version >= 2 {
        body.push(0); // snapshot
        put_u64(&mut body, 2); // compactions
    }
    if version >= 3 {
        put_u64(&mut body, 2); // lease_epoch
        put_u64(&mut body, 123456); // lease_expires_at_ms
    }
    if version >= 4 {
        put_u64(&mut body, membership_version);
        put_u32(&mut body, 2);
        for (id, voter) in [("a", true), ("b", true)] {
            put_str(&mut body, id);
            put_str(
                &mut body,
                &format!("127.0.0.1:{}", if id == "a" { 7000 } else { 7001 }),
            );
            body.push(if voter { 1 } else { 0 });
        }
        body.push(0); // pending membership
    }
    let crc = axion_hal::crc32c(&body);
    put_u32(&mut body, crc);
    body
}

#[test]
fn legacy_v1_to_v4_state_decode_and_membership_log_records() {
    for version in 1..=4u32 {
        let dir = temp_dir(&format!("legacy_state_v{version}"));
        let bytes = legacy_state_bytes(version, "a", 5, if version >= 4 { 2 } else { 0 });
        fs::write(dir.join(".axion-ha-state"), bytes).unwrap();
        let st = state::load_state(&dir).unwrap().unwrap();
        assert_eq!(st.node_id, "a");
        assert_eq!(st.epoch, 5);
        assert_eq!(st.base_lsn, 7);
        assert_eq!(st.last_index, 3);
        assert_eq!(st.compactions, if version >= 2 { 2 } else { 0 });
        assert_eq!(st.lease_epoch, if version >= 3 { 2 } else { 0 });
        assert_eq!(st.membership_version, if version >= 4 { 2 } else { 0 });
        assert_eq!(st.members.len(), if version >= 4 { 2 } else { 0 });
        assert!(st.pending_membership.is_none());
        assert!(st.joint_membership.is_none());
    }

    // v5 roundtrip with an active joint configuration.
    let dir = temp_dir("state_v5_joint");
    let mut st = NodeState::new("a", ROLE_PRIMARY, 1, 0);
    st.membership_version = 1;
    st.members = vec![
        member("a", "127.0.0.1:1", true),
        member("b", "127.0.0.1:2", true),
    ];
    st.joint_membership = Some(JointMembership {
        version: 2,
        old_members: st.members.clone(),
        new_members: vec![
            member("a", "127.0.0.1:1", true),
            member("b", "127.0.0.1:2", true),
            member("c", "127.0.0.1:3", true),
        ],
    });
    state::save_state(&dir, &st).unwrap();
    assert_eq!(state::load_state(&dir).unwrap().unwrap(), st);

    // Membership log records survive append/read with WAL frames ordered before/after.
    let log_dir = temp_dir("membership_log");
    let log_path = log_dir.join(".axion-ha-log");
    let joint = MembershipLogRecord {
        phase: MembershipLogPhase::Joint,
        version: 0,
        old_members: st.members.clone(),
        new_members: st.joint_membership.as_ref().unwrap().new_members.clone(),
    };
    let final_rec = MembershipLogRecord {
        phase: MembershipLogPhase::Final,
        version: 0,
        old_members: joint.old_members.clone(),
        new_members: joint.new_members.clone(),
    };
    let entries = vec![
        LogEntry {
            index: 1,
            epoch: 1,
            primary_lsn: 1,
            payload: b"wal-frame-1".to_vec(),
        },
        LogEntry {
            index: 2,
            epoch: 1,
            primary_lsn: 1,
            payload: state::encode_membership_log_payload(&joint),
        },
        LogEntry {
            index: 3,
            epoch: 1,
            primary_lsn: 2,
            payload: b"wal-frame-2".to_vec(),
        },
        LogEntry {
            index: 4,
            epoch: 1,
            primary_lsn: 2,
            payload: state::encode_membership_log_payload(&final_rec),
        },
    ];
    state::append_log(&log_path, &entries).unwrap();
    let read = state::read_log(&log_path).unwrap();
    assert_eq!(read, entries);
    assert_eq!(
        state::decode_membership_log_payload(&read[1].payload)
            .unwrap()
            .unwrap(),
        joint
    );
    assert_eq!(
        state::decode_membership_log_payload(&read[3].payload)
            .unwrap()
            .unwrap(),
        final_rec
    );
    assert!(state::decode_membership_log_payload(&read[0].payload)
        .unwrap()
        .is_none());

    // Membership record that advances the WAL LSN must be rejected as corrupt ordering.
    let mut bad = entries.clone();
    bad[1].primary_lsn = 2;
    let bad_path = log_dir.join(".axion-ha-log.bad");
    state::write_log_atomic(&bad_path, &bad).unwrap();
    assert!(state::read_log(&bad_path).is_err());
}

#[test]
fn joint_quorum_needs_new_majority_and_heals_with_new_voter_then_fails_closed() {
    // Re-run the joint add-voter scenario deterministically: start d before
    // stopping c so new majority can be formed via a+b+d.
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let d_addr = free_addr();
    let peers3 = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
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
    let old_members = vec![
        member("a", &a_addr, true),
        member("b", &b_addr, true),
        member("c", &c_addr, true),
    ];
    let new_members = vec![
        member("a", &a_addr, true),
        member("b", &b_addr, true),
        member("c", &c_addr, true),
        member("d", &d_addr, true),
    ];
    let a_dir = temp_dir("joint2_a");
    let mut st = NodeState::new("a", ROLE_PRIMARY, 1, 0);
    st.membership_version = 0;
    st.members = old_members.clone();
    st.joint_membership = Some(JointMembership {
        version: 1,
        old_members: old_members.clone(),
        new_members: new_members.clone(),
    });
    state::save_state(&a_dir, &st).unwrap();

    let mut oa = StartOpts::new(
        "a",
        a_dir.clone(),
        a_addr.clone(),
        peers3.clone(),
        primary_role(),
    );
    oa.quorum_timeout = Duration::from_millis(700);
    oa.io_timeout = Duration::from_millis(250);
    let a = Node::start(oa);
    let mut ob = StartOpts::new(
        "b",
        temp_dir("joint2_b"),
        b_addr.clone(),
        peers3.clone(),
        HaRole::Standby,
    );
    ob.primary_addr = Some(a_addr.clone());
    let b = Node::start(ob);
    let mut oc = StartOpts::new(
        "c",
        temp_dir("joint2_c"),
        c_addr.clone(),
        peers3.clone(),
        HaRole::Standby,
    );
    oc.primary_addr = Some(a_addr.clone());
    let c = Node::start(oc);
    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY, v TEXT);");
    let lsn0 = a.latest_lsn();
    wait_until(
        Duration::from_secs(5),
        "b/c catch up joint baseline",
        || b.latest_lsn() == lsn0 && c.latest_lsn() == lsn0,
    );

    // Stop c and bring up d: old majority a+b, new majority a+b+d (3/4).
    c.stop();
    std::thread::sleep(Duration::from_millis(150));
    let mut od = StartOpts::new(
        "d",
        temp_dir("joint2_d"),
        d_addr.clone(),
        peers4.clone(),
        HaRole::Standby,
    );
    od.primary_addr = Some(a_addr.clone());
    let d = Node::start(od);
    wait_until(
        Duration::from_secs(6),
        "d joins joint config and catches up",
        || d.status().joint_membership.is_some() && d.latest_lsn() == lsn0,
    );
    a.expect_ok("INSERT INTO t VALUES (1, 'joint-majority');");
    let lsn1 = a.latest_lsn();
    wait_until(
        Duration::from_secs(5),
        "b and d replicate joint write",
        || b.latest_lsn() == lsn1 && d.latest_lsn() == lsn1,
    );

    // Now stop d too: old majority a+b is still available, but new majority is
    // only 2/4 (a+b), so the write must not be acknowledged and primary fences.
    d.stop();
    std::thread::sleep(Duration::from_millis(150));
    let err = a
        .query("INSERT INTO t VALUES (2, 'must-not-ack');")
        .error
        .expect("write without new-config majority must fail");
    let err_text = format!("{err:?}").to_lowercase();
    assert!(
        err_text.contains("quorum") || err_text.contains("new"),
        "unexpected error: {err:?}"
    );
    let status = a.status();
    assert!(
        status.fenced,
        "primary must fence after losing quorum: {status:?}"
    );
    assert!(status.local_lsn >= lsn1);
}

#[test]
fn crash_before_and_after_final_commit_recovery() {
    // Crash before final commit: joint + uncommitted final log entry + pending.
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let peers = make_peers(&["a", "b"], &[a_addr.clone(), b_addr.clone()]);
    let old_members = vec![member("a", &a_addr, true), member("b", &b_addr, true)];
    let new_members = vec![
        member("a", &a_addr, true),
        member("b", &b_addr, true),
        member("c", &c_addr, true),
    ];
    let joint = MembershipLogRecord {
        phase: MembershipLogPhase::Joint,
        version: 1,
        old_members: old_members.clone(),
        new_members: new_members.clone(),
    };
    let final_rec = MembershipLogRecord {
        phase: MembershipLogPhase::Final,
        version: 1,
        old_members: old_members.clone(),
        new_members: new_members.clone(),
    };
    let before_dir = temp_dir("crash_before_final");
    let mut st = NodeState::new("a", ROLE_PRIMARY, 1, 0);
    st.joint_membership = Some(JointMembership {
        version: 1,
        old_members: old_members.clone(),
        new_members: new_members.clone(),
    });
    st.pending_membership = Some((1, new_members.clone()));
    state::save_state(&before_dir, &st).unwrap();
    state::append_log(
        &before_dir.join(".axion-ha-log"),
        &[
            LogEntry {
                index: 1,
                epoch: 1,
                primary_lsn: 0,
                payload: state::encode_membership_log_payload(&joint),
            },
            LogEntry {
                index: 2,
                epoch: 1,
                primary_lsn: 0,
                payload: state::encode_membership_log_payload(&final_rec),
            },
        ],
    )
    .unwrap();
    let before_opts = StartOpts::new(
        "a",
        before_dir.clone(),
        a_addr.clone(),
        peers.clone(),
        primary_role(),
    );
    let before = Node::start(before_opts);
    let status = before.status();
    assert_eq!(
        status.membership_version, 0,
        "final must not activate before commit"
    );
    assert_eq!(
        status.members.len(),
        if status.membership_version > 0 { 3 } else { 2 }
    );
    assert_eq!(
        status.joint_membership.as_ref().map(|j| j.version),
        Some(1),
        "joint phase must be recovered"
    );
    let persisted = state::load_state(&before_dir).unwrap().unwrap();
    assert!(persisted.joint_membership.is_some());
    assert!(persisted.pending_membership.is_none());
    let log_after = state::read_log(&before_dir.join(".axion-ha-log")).unwrap();
    assert_eq!(
        log_after.len(),
        1,
        "uncommitted final log entry must be discarded"
    );
    assert_eq!(
        state::decode_membership_log_payload(&log_after[0].payload)
            .unwrap()
            .unwrap()
            .phase,
        MembershipLogPhase::Joint
    );
    before.stop();

    // Crash after final commit: state committed final, log keeps joint+final.
    let after_dir = temp_dir("crash_after_final");
    let mut st = NodeState::new("a", ROLE_PRIMARY, 1, 0);
    st.membership_version = 1;
    st.members = new_members.clone();
    state::save_state(&after_dir, &st).unwrap();
    state::append_log(
        &after_dir.join(".axion-ha-log"),
        &[
            LogEntry {
                index: 1,
                epoch: 1,
                primary_lsn: 0,
                payload: state::encode_membership_log_payload(&joint),
            },
            LogEntry {
                index: 2,
                epoch: 1,
                primary_lsn: 0,
                payload: state::encode_membership_log_payload(&final_rec),
            },
        ],
    )
    .unwrap();
    let after_opts = StartOpts::new("a", after_dir.clone(), a_addr, peers, primary_role());
    let after = Node::start(after_opts);
    let status = after.status();
    assert_eq!(status.membership_version, 1);
    assert_eq!(status.members.len(), 3);
    assert!(status.joint_membership.is_none());
    let persisted = state::load_state(&after_dir).unwrap().unwrap();
    assert_eq!(persisted.membership_version, 1);
    assert_eq!(persisted.members.len(), 3);
    assert!(persisted.joint_membership.is_none());
    assert_eq!(
        state::read_log(&after_dir.join(".axion-ha-log"))
            .unwrap()
            .len(),
        2
    );
    after.stop();
}

fn send_membership_frame(
    addr: &str,
    tag: u8,
    frame: &axion_ha::proto::MembershipFrame,
) -> axion_ha::proto::MembershipReply {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    axion_ha::proto::write_frame(
        &mut stream,
        tag,
        &axion_ha::proto::encode_membership_frame(frame),
    )
    .unwrap();
    let (reply_tag, body) = axion_ha::proto::read_frame(&mut stream).unwrap();
    assert_eq!(reply_tag, axion_ha::proto::MSG_MEMBERSHIP_OK);
    axion_ha::proto::decode_membership_reply(&body).unwrap()
}

#[test]
fn concurrent_change_rejected_and_stale_membership_frames_rejected() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let peers = make_peers(&["a", "b"], &[a_addr.clone(), b_addr.clone()]);
    let a = Node::start(StartOpts::new(
        "a",
        temp_dir("conc_a"),
        a_addr.clone(),
        peers.clone(),
        primary_role(),
    ));
    let mut ob = StartOpts::new(
        "b",
        temp_dir("conc_b"),
        b_addr.clone(),
        peers,
        HaRole::Standby,
    );
    ob.primary_addr = Some(a_addr.clone());
    let b = Node::start(ob);
    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY);");

    // Hold a connection open in a listening backlog so the first membership
    // prepare blocks on its IO timeout while holding the reconfig slot.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let c_addr = listener.local_addr().unwrap().to_string();
    let primary = a.primary.as_ref().unwrap().clone();
    let c_addr_thread = c_addr.clone();
    let first = std::thread::spawn(move || primary.add_member("c", &c_addr_thread, false));
    std::thread::sleep(Duration::from_millis(120));
    let err = a
        .primary
        .as_ref()
        .unwrap()
        .remove_member("b")
        .expect_err("concurrent membership change must be rejected");
    assert!(
        err.to_string().contains("in progress"),
        "unexpected error: {err}"
    );
    let mem = first.join().unwrap().unwrap();
    assert_eq!(mem.version, 1);
    assert_eq!(mem.members.len(), 3);
    drop(listener);
    wait_until(Duration::from_secs(5), "b sees membership v1", || {
        b.status().membership_version == 1
    });

    let new_members = vec![
        member("a", &a_addr, true),
        member("b", &b_addr, true),
        member("c", &c_addr, false),
    ];
    let altered = vec![member("a", &a_addr, true), member("b", &b_addr, true)];
    for addr in [&a_addr, &b_addr] {
        let stale = send_membership_frame(
            addr,
            axion_ha::proto::MSG_MEMBERSHIP_PREPARE,
            &axion_ha::proto::MembershipFrame {
                token: TOKEN.to_string(),
                version: 1,
                primary_id: "a".to_string(),
                members: altered.clone(),
            },
        );
        assert!(
            !stale.accepted,
            "stale membership version accepted: {stale:?}"
        );
        assert!(stale.reason.contains("stale"), "{}", stale.reason);

        let skip = send_membership_frame(
            addr,
            axion_ha::proto::MSG_MEMBERSHIP_PREPARE,
            &axion_ha::proto::MembershipFrame {
                token: TOKEN.to_string(),
                version: 3,
                primary_id: "a".to_string(),
                members: new_members.clone(),
            },
        );
        assert!(
            !skip.accepted,
            "non-next membership version accepted: {skip:?}"
        );
        assert!(skip.reason.contains("not next"), "{}", skip.reason);

        let uncoordinated = send_membership_frame(
            addr,
            axion_ha::proto::MSG_MEMBERSHIP_COMMIT,
            &axion_ha::proto::MembershipFrame {
                token: TOKEN.to_string(),
                version: 2,
                primary_id: "a".to_string(),
                members: new_members.clone(),
            },
        );
        assert!(
            !uncoordinated.accepted,
            "commit without durable joint config accepted: {uncoordinated:?}"
        );
        assert!(
            uncoordinated.reason.contains("joint") || uncoordinated.reason.contains("not next"),
            "{}",
            uncoordinated.reason
        );
    }
    assert_eq!(a.primary.as_ref().unwrap().membership().version, 1);
    assert_eq!(b.status().membership_version, 1);
    let _ = (a, b);
}

#[test]
fn stale_primary_heartbeat_version_is_rejected_without_regressing_membership() {
    use axion_ha::proto::*;
    use axion_ha::state::ROLE_STANDBY;

    let fake_a = free_addr();
    let b_addr = free_addr();
    let listener = TcpListener::bind(&fake_a).unwrap();
    let members = vec![member("a", &fake_a, true), member("b", &b_addr, true)];
    let dir = temp_dir("stale_primary_b");
    let mut st = NodeState::new("b", ROLE_STANDBY, 1, 0);
    st.membership_version = 2;
    st.members = members.clone();
    state::save_state(&dir, &st).unwrap();

    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let (tag, body) = read_frame(&mut stream).unwrap();
        assert_eq!(tag, MSG_JOIN);
        let join = decode_join(&body).unwrap();
        assert_eq!(join.node_id, "b");
        write_frame(
            &mut stream,
            MSG_HELLO_OK,
            &encode_join_reply(&JoinReply {
                epoch: 1,
                baseline_index: 0,
                baseline_log_epoch: 0,
                baseline_lsn: 0,
                primary_id: "a".to_string(),
            }),
        )
        .unwrap();
        write_frame(
            &mut stream,
            MSG_HEARTBEAT,
            &encode_heartbeat(&HeartbeatFrame {
                epoch: 1,
                leader_id: "a".to_string(),
                last_index: 0,
                last_log_epoch: 0,
                local_lsn: 0,
                membership_version: 1,
                members,
                joint_membership: None,
            }),
        )
        .unwrap();
        let _ = stream.shutdown(std::net::Shutdown::Both);
    });

    let peers = make_peers(&["a", "b"], &[fake_a.clone(), b_addr.clone()]);
    let mut opts = StartOpts::new("b", dir.clone(), b_addr, peers, HaRole::Standby);
    opts.primary_addr = Some(fake_a);
    let b = Node::start(opts);
    wait_until(
        Duration::from_secs(5),
        "standby rejects stale primary heartbeat",
        || b.status().last_error.contains("stale primary heartbeat"),
    );
    let status = b.status();
    assert_eq!(status.membership_version, 2);
    assert_eq!(status.members.len(), 2);
    assert!(state::load_state(&dir)
        .unwrap()
        .unwrap()
        .joint_membership
        .is_none());
    b.stop();
    server.join().unwrap();
}

#[test]
fn joint_quorum_intersection_safety_property() {
    use axion_ha::quorum_from_members;
    // Single-voter addition: old {a,b,c}, new {a,b,c,d}.
    let old_members = vec![
        member("a", "a", true),
        member("b", "b", true),
        member("c", "c", true),
    ];
    let new_members = vec![
        member("a", "a", true),
        member("b", "b", true),
        member("c", "c", true),
        member("d", "d", true),
    ];
    let old_q = quorum_from_members(&old_members, None).unwrap();
    let new_q = quorum_from_members(&new_members, None).unwrap();
    let subsets = |ids: &[&str], min: usize| -> Vec<Vec<String>> {
        let n = ids.len();
        let mut out = Vec::new();
        for mask in 1usize..(1 << n) {
            if mask.count_ones() as usize >= min {
                out.push(
                    ids.iter()
                        .enumerate()
                        .filter(|(i, _)| mask & (1 << i) != 0)
                        .map(|(_, s)| s.to_string())
                        .collect(),
                );
            }
        }
        out
    };
    let old_ids = ["a", "b", "c"];
    let new_ids = ["a", "b", "c", "d"];
    let old_quorums = subsets(&old_ids, old_q.majority);
    let new_quorums = subsets(&new_ids, new_q.majority);
    let intersects = |a: &[String], b: &[String]| a.iter().any(|x| b.contains(x));
    // Joint quorum = (old majority) UNION (new majority). It must intersect any
    // old-config quorum, any new-config quorum, and any other joint quorum.
    let mut joint_quorums = Vec::new();
    for o in &old_quorums {
        for n in &new_quorums {
            let mut j = o.clone();
            for id in n {
                if !j.contains(id) {
                    j.push(id.clone());
                }
            }
            joint_quorums.push(j);
        }
    }
    for j in &joint_quorums {
        for o in &old_quorums {
            assert!(intersects(j, o), "joint {j:?} disjoint from old {o:?}");
        }
        for n in &new_quorums {
            assert!(intersects(j, n), "joint {j:?} disjoint from new {n:?}");
        }
        for j2 in &joint_quorums {
            assert!(intersects(j, j2), "joint {j:?} disjoint from joint {j2:?}");
        }
    }
    // Single-change old/new config majorities also intersect (remove one voter).
    let old4 = vec![
        member("a", "a", true),
        member("b", "b", true),
        member("c", "c", true),
        member("d", "d", true),
    ];
    let old4_q = quorum_from_members(&old4, None).unwrap();
    let old4_ids = ["a", "b", "c", "d"];
    for o in &subsets(&old4_ids, old4_q.majority) {
        for n in &subsets(&old_ids, old_q.majority) {
            assert!(
                intersects(o, n),
                "old4 quorum {o:?} disjoint from removed-config quorum {n:?}"
            );
        }
    }
}

#[test]
fn joint_timeout_abort_deferred_then_heal_and_retry_commits_final() {
    // Active joint config removing e: old {a,b,c,d,e} -> new {a,b,c,d}.
    let ids = ["a", "b", "c", "d", "e"];
    let addrs: Vec<String> = (0..5).map(|_| free_addr()).collect();
    let peers = make_peers(&ids, &addrs);
    let old_members: Vec<HaMember> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| member(id, &addrs[i], true))
        .collect();
    let new_members = old_members[..4].to_vec();
    let a_addr = addrs[0].clone();
    let a_dir = temp_dir("abort_timeout_a");
    let mut st = NodeState::new("a", ROLE_PRIMARY, 1, 0);
    st.membership_version = 0;
    st.members = old_members.clone();
    st.joint_membership = Some(JointMembership {
        version: 1,
        old_members: old_members.clone(),
        new_members: new_members.clone(),
    });
    state::save_state(&a_dir, &st).unwrap();

    let mut oa = StartOpts::new(
        "a",
        a_dir.clone(),
        a_addr.clone(),
        peers.clone(),
        primary_role(),
    );
    oa.quorum_timeout = Duration::from_millis(350);
    oa.io_timeout = Duration::from_millis(200);
    let a = Node::start(oa);
    wait_until(
        Duration::from_secs(3),
        "startup rollback deferred with no peers",
        || a.status().last_error.contains("rollback deferred"),
    );

    let mut nodes = Vec::new();
    let mut dirs = std::collections::BTreeMap::new();
    dirs.insert("a".to_string(), a_dir.clone());
    for i in 1..5 {
        let id = ids[i];
        let dir = temp_dir(&format!("abort_timeout_{id}"));
        dirs.insert(id.to_string(), dir.clone());
        let mut o = StartOpts::new(
            id,
            dir,
            addrs[i].clone(),
            peers.clone(),
            HaRole::Standby,
        );
        o.primary_addr = Some(a_addr.clone());
        nodes.push((id, Node::start(o)));
    }
    wait_until(
        Duration::from_secs(5),
        "b/c/d/e learn joint config",
        || {
            nodes
                .iter()
                .all(|(_, n)| n.status().joint_membership.as_ref().map(|j| j.version) == Some(1))
        },
    );

    // Keep old majority a+b+e (3/5) but lose new majority a+b (2/4) by
    // stopping c and d (e is the removed member and does not vote in new).
    let stop_idx = |id: &str| nodes.iter().position(|(nid, _)| *nid == id).unwrap();
    let c_idx = stop_idx("c");
    let (_, c) = nodes.remove(c_idx);
    c.stop();
    let d_idx = nodes.iter().position(|(nid, _)| *nid == "d").unwrap();
    let (_, d) = nodes.remove(d_idx);
    d.stop();
    std::thread::sleep(Duration::from_millis(80));
    let err = a
        .primary
        .as_ref()
        .unwrap()
        .remove_member("e")
        .expect_err("final commit without new majority must fail");
    let err_text = err.to_string().to_lowercase();
    assert!(
        err_text.contains("quorum") || err_text.contains("rollback") || err_text.contains("new"),
        "unexpected error: {err}"
    );
    let status = a.status();
    assert_eq!(
        status.joint_membership.as_ref().map(|j| j.version),
        Some(1),
        "joint config must remain active without both quorums: {status:?}"
    );
    assert_eq!(status.membership_version, 0);
    assert_eq!(status.members.len(), 5);
    assert!(
        status.last_error.contains("rollback"),
        "expected rollback diagnostic, got {:?}",
        status.last_error
    );
    // Writes would require both old+new quorums (and no new majority exists),
    // so do not attempt a write until the healed retry commits Final.

    // Heal c and d from their retained joint state; retry the same change.
    for (id, addr_idx) in [("c", 2usize), ("d", 3usize)] {
        let mut o = StartOpts::new(
            id,
            dirs.get(id).unwrap().clone(),
            addrs[addr_idx].clone(),
            peers.clone(),
            HaRole::Standby,
        );
        o.primary_addr = Some(a_addr.clone());
        nodes.push((id, Node::start(o)));
    }
    wait_until(
        Duration::from_secs(5),
        "healed c/d reconnect and learn joint",
        || {
            nodes
                .iter()
                .filter(|(id, _)| *id == "c" || *id == "d")
                .all(|(_, n)| {
                    n.status().joint_membership.as_ref().map(|j| j.version) == Some(1)
                })
        },
    );
    let membership = a
        .primary
        .as_ref()
        .unwrap()
        .remove_member("e")
        .expect("retry of same joint change commits after heal");
    assert_eq!(membership.version, 1);
    assert_eq!(membership.members.len(), 4);
    assert!(membership.members.iter().all(|m| m.id != "e"));
    let status = a.status();
    assert!(status.joint_membership.is_none());
    assert_eq!(status.membership_version, 1);
    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY);");
    a.expect_ok("INSERT INTO t VALUES (1);");
    wait_until(Duration::from_secs(5), "healed members converge final config", || {
        nodes
            .iter()
            .filter(|(id, _)| *id != "e")
            .all(|(_, n)| n.status().membership_version == 1)
    });
}

#[test]
fn startup_recovery_auto_aborts_joint_with_both_quorums_and_restores_old_config() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let d_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c", "d"],
        &[
            a_addr.clone(),
            b_addr.clone(),
            c_addr.clone(),
            d_addr.clone(),
        ],
    );
    let old_members = vec![
        member("a", &a_addr, true),
        member("b", &b_addr, true),
        member("c", &c_addr, true),
        member("d", &d_addr, true),
    ];
    let new_members = vec![
        member("a", &a_addr, true),
        member("c", &c_addr, true),
        member("d", &d_addr, true),
    ];
    let a_dir = temp_dir("abort_startup_a");
    let mut st = NodeState::new("a", ROLE_PRIMARY, 1, 0);
    st.membership_version = 0;
    st.members = old_members.clone();
    st.joint_membership = Some(JointMembership {
        version: 1,
        old_members: old_members.clone(),
        new_members: new_members.clone(),
    });
    state::save_state(&a_dir, &st).unwrap();

    let mut standby_opts = Vec::new();
    for (id, addr) in [("b", &b_addr), ("c", &c_addr), ("d", &d_addr)] {
        let mut o = StartOpts::new(
            id,
            temp_dir(&format!("abort_startup_{id}")),
            addr.clone(),
            peers.clone(),
            HaRole::Standby,
        );
        o.primary_addr = Some(a_addr.clone());
        standby_opts.push(o);
    }
    let b = Node::start(standby_opts.remove(0));
    let c = Node::start(standby_opts.remove(0));
    let d = Node::start(standby_opts.remove(0));

    let mut oa = StartOpts::new(
        "a",
        a_dir.clone(),
        a_addr.clone(),
        peers.clone(),
        primary_role(),
    );
    oa.quorum_timeout = Duration::from_millis(900);
    oa.io_timeout = Duration::from_millis(250);
    let a = Node::start(oa);
    wait_until(
        Duration::from_secs(5),
        "startup recovery auto-aborts joint config",
        || {
            let s = a.status();
            s.joint_membership.is_none()
                && s.last_error.contains("safely aborted")
        },
    );
    let status = a.status();
    assert_eq!(status.membership_version, 0);
    assert_eq!(status.members.len(), 4);
    assert!(status.members.iter().any(|m| m.id == "b"));
    let converge_deadline = std::time::Instant::now() + Duration::from_secs(5);
    while [&b, &c, &d].iter().any(|n| {
        let s = n.status();
        s.joint_membership.is_some() || s.membership_version != 0
    }) && std::time::Instant::now() < converge_deadline
    {
        std::thread::sleep(Duration::from_millis(20));
    }
    for (id, n) in [("b", &b), ("c", &c), ("d", &d)] {
        let s = n.status();
        assert!(
            s.joint_membership.is_none() && s.membership_version == 0,
            "{id} failed to converge on aborted old config: {s:?}"
        );
    }
    let log = state::read_log(&a_dir.join(".axion-ha-log")).unwrap();
    let phases: Vec<MembershipLogPhase> = log
        .iter()
        .filter_map(|e| state::decode_membership_log_payload(&e.payload).unwrap())
        .map(|r| r.phase)
        .collect();
    assert_eq!(
        phases,
        vec![MembershipLogPhase::Joint, MembershipLogPhase::Abort]
    );
    // Old config is writable again.
    a.expect_ok("CREATE TABLE t (id INT PRIMARY KEY);");
    a.expect_ok("INSERT INTO t VALUES (1);");
    let _ = (b, c, d);
}

#[test]
fn joint_state_compaction_preserves_joint_config_and_reconstructs_log_record() {
    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let d_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let old_members = vec![
        member("a", &a_addr, true),
        member("b", &b_addr, true),
        member("c", &c_addr, true),
    ];
    let new_members = vec![
        member("a", &a_addr, true),
        member("b", &b_addr, true),
        member("c", &c_addr, true),
        member("d", &d_addr, true),
    ];
    let a_dir = temp_dir("abort_compact_a");
    let mut st = NodeState::new("a", ROLE_PRIMARY, 1, 0);
    st.members = old_members.clone();
    st.joint_membership = Some(JointMembership {
        version: 1,
        old_members: old_members.clone(),
        new_members: new_members.clone(),
    });
    state::save_state(&a_dir, &st).unwrap();
    let a = Node::start(StartOpts::new(
        "a",
        a_dir.clone(),
        a_addr.clone(),
        peers.clone(),
        primary_role(),
    ));
    let meta = a
        .primary
        .as_ref()
        .unwrap()
        .compact_log(&a.engine)
        .unwrap()
        .expect("compaction during joint phase must snapshot state");
    assert_eq!(
        a.status().joint_membership.as_ref().map(|j| j.version),
        Some(1)
    );
    a.stop();
    std::thread::sleep(Duration::from_millis(80));
    let a2 = Node::start(StartOpts::new(
        "a",
        a_dir.clone(),
        a_addr,
        peers,
        primary_role(),
    ));
    let status = a2.status();
    assert_eq!(status.snapshot_index, meta.index);
    assert_eq!(
        status.joint_membership.as_ref().map(|j| j.version),
        Some(1),
        "compaction must not lose active joint configuration: {status:?}"
    );
    let log = state::read_log(&a_dir.join(".axion-ha-log")).unwrap();
    assert!(
        log.iter().any(|e| {
            state::decode_membership_log_payload(&e.payload)
                .unwrap()
                .is_some_and(|rec| rec.phase == MembershipLogPhase::Joint && rec.version == 1)
        }),
        "Joint record must be reconstructed after crashing past compaction"
    );
    assert!(state::load_state(&a_dir)
        .unwrap()
        .unwrap()
        .joint_membership
        .is_some());
}
