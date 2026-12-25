mod common;

use std::net::TcpListener;
use std::time::Duration;

use axion_ha::proto::*;
use axion_ha::state::{self, NodeState, PendingApply, ROLE_STANDBY};
use axion_ha::HaRole;
use axion_hal::OsEnv;
use axion_schema::TableEngine;
use axion_storage::StorageEngine;
use common::*;

fn source_frames() -> (Vec<axion_storage::WalFrame>, u64) {
    let dir = temp_dir("proto_src");
    let env = OsEnv::new(dir).unwrap();
    let mut engine = TableEngine::open_owned(env, PREFIX).unwrap();
    engine.store_mut().begin_wal_capture();
    engine
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v TEXT NOT NULL);")
        .unwrap();
    engine
        .execute_sql("INSERT INTO t VALUES (1, 'a');")
        .unwrap();
    engine
        .execute_sql("INSERT INTO t VALUES (2, 'b');")
        .unwrap();
    let frames = engine.store_mut().take_wal_capture();
    assert!(frames.len() >= 3, "expected multiple WAL frames, got {}", frames.len());
    assert_eq!(frames[0].lsn, 1);
    let checksum = engine.store().committed_state_checksum().unwrap();
    (frames, checksum)
}

#[test]
fn standby_handles_duplicate_frames_and_recovers_from_gap_reorder() {
    let (frames, expected_checksum) = source_frames();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let fake_a_addr = listener.local_addr().unwrap().to_string();
    let b_addr = free_addr();
    let peers = make_peers(&["a", "b"], &[fake_a_addr.clone(), b_addr.clone()]);
    let b_dir = temp_dir("proto_b");
    let server_frames = frames.clone();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        stream.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
        let (tag, body) = read_frame(&mut stream).unwrap();
        assert_eq!(tag, MSG_JOIN);
        let join = decode_join(&body).unwrap();
        assert_eq!(join.node_id, "b");
        assert_eq!(join.last_index, 0);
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
        let send_entry = |stream: &mut std::net::TcpStream, index: u64, frame: &axion_storage::WalFrame| {
            let ef = EntryFrame {
                index,
                epoch: 1,
                primary_lsn: frame.lsn,
                payload: frame.payload.clone(),
            };
            write_frame(stream, MSG_ENTRY, &encode_entry(&ef)).unwrap();
        };
        let read_ack = |stream: &mut std::net::TcpStream| -> AckFrame {
            let (tag, body) = read_frame(stream).unwrap();
            assert_eq!(tag, MSG_ACK);
            decode_ack(&body).unwrap()
        };
        // First connection: entry 1, duplicate entry 1, then a gap (index 3).
        send_entry(&mut stream, 1, &server_frames[0]);
        let ack = read_ack(&mut stream);
        assert_eq!(ack.last_index, 1);
        assert_eq!(ack.local_lsn, server_frames[0].lsn);
        send_entry(&mut stream, 1, &server_frames[0]); // duplicate
        let ack = read_ack(&mut stream);
        assert_eq!(ack.last_index, 1, "duplicate must not be applied twice");
        // Reordered/gap frame: index 3 before index 2.
        send_entry(&mut stream, 3, &server_frames[1]);
        // Standby rejects the gap and closes; next read should fail or yield an error.
        let _ = read_frame(&mut stream);

        // Second connection: standby must resume at index 1 and accept ordered entries.
        let (mut stream, _) = listener.accept().unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        stream.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
        let (tag, body) = read_frame(&mut stream).unwrap();
        assert_eq!(tag, MSG_JOIN);
        let join = decode_join(&body).unwrap();
        assert_eq!(join.last_index, 1);
        assert_eq!(join.local_lsn, server_frames[0].lsn);
        write_frame(
            &mut stream,
            MSG_HELLO_OK,
            &encode_join_reply(&JoinReply {
                epoch: 1,
                baseline_index: 1,
                baseline_log_epoch: 1,
                baseline_lsn: server_frames[0].lsn,
                primary_id: "a".to_string(),
            }),
        )
        .unwrap();
        for (i, frame) in server_frames.iter().enumerate().skip(1) {
            send_entry(&mut stream, (i + 1) as u64, frame);
            let ack = read_ack(&mut stream);
            assert_eq!(ack.last_index, (i + 1) as u64);
        }
    });

    let mut opts = StartOpts::new("b", b_dir, b_addr, peers, HaRole::Standby);
    opts.primary_addr = Some(fake_a_addr);
    let b = Node::start(opts);
    wait_until(Duration::from_secs(5), "standby applies all frames after retry", || {
        b.status().last_index == frames.len() as u64
    });
    assert_eq!(b.checksum(), expected_checksum);
    let out = b.expect_ok("SELECT COUNT(*) AS n FROM t;");
    assert_eq!(row_text(&out, 0, 0), "2");
    b.stop();
    server.join().unwrap();
}

#[test]
fn pending_state_reconciles_crash_before_and_after_apply() {
    let (frames, _) = source_frames();
    let fake_a = free_addr();
    let b_addr = free_addr();
    let peers = make_peers(&["a", "b"], &[fake_a.clone(), b_addr.clone()]);

    // Crash before applying: pending says entry 1 was in flight, engine LSN is still 0.
    let dir1 = temp_dir("pending_before");
    let mut st = NodeState::new("b", ROLE_STANDBY, 1, 0);
    st.pending = Some(PendingApply {
        index: 1,
        epoch: 1,
        lsn: frames[0].lsn,
        log_epoch: 1,
    });
    state::save_state(&dir1, &st).unwrap();
    let mut opts1 = StartOpts::new("b", dir1.clone(), b_addr.clone(), peers.clone(), HaRole::Standby);
    opts1.primary_addr = Some(fake_a.clone());
    let n1 = Node::start(opts1);
    let s1 = n1.status();
    assert_eq!(s1.last_index, 0);
    assert_eq!(s1.local_lsn, 0);
    let persisted = state::load_state(&dir1).unwrap().unwrap();
    assert!(persisted.pending.is_none(), "unapplied pending must be cleared");
    n1.stop();

    // Crash after applying frame 1 to LSM but before finalizing HA state.
    let dir2 = temp_dir("pending_after");
    {
        let env = OsEnv::new(dir2.clone()).unwrap();
        let mut engine = TableEngine::open_owned(env, PREFIX).unwrap();
        let lsn = engine
            .store_mut()
            .apply_replicated_wal_frame(&frames[0].payload)
            .unwrap();
        engine.store_mut().flush().unwrap();
        assert_eq!(lsn, frames[0].lsn);
    }
    let mut st2 = NodeState::new("b", ROLE_STANDBY, 1, 0);
    st2.pending = Some(PendingApply {
        index: 1,
        epoch: 1,
        lsn: frames[0].lsn,
        log_epoch: 1,
    });
    state::save_state(&dir2, &st2).unwrap();
    let mut opts2 = StartOpts::new("b", dir2.clone(), b_addr, peers, HaRole::Standby);
    opts2.primary_addr = Some(fake_a);
    let n2 = Node::start(opts2);
    let s2 = n2.status();
    assert_eq!(s2.last_index, 1);
    assert_eq!(s2.local_lsn, frames[0].lsn);
    let persisted = state::load_state(&dir2).unwrap().unwrap();
    assert!(persisted.pending.is_none(), "applied pending must be finalized");
    assert_eq!(persisted.last_index, 1);
    n2.stop();
}

#[test]
fn protocol_frames_roundtrip_and_reject_corruption() {
    let req = JoinRequest {
        token: "t".into(),
        node_id: "n".into(),
        epoch: 7,
        last_index: 9,
        local_lsn: 11,
        last_log_epoch: 7,
    };
    let enc = encode_join(&req);
    let dec = decode_join(&enc).unwrap();
    assert_eq!(dec.epoch, 7);
    assert_eq!(dec.node_id, "n");
    let mut bad = enc.clone();
    bad.pop();
    assert!(decode_join(&bad).is_err());
    let entry = EntryFrame {
        index: 2,
        epoch: 3,
        primary_lsn: 4,
        payload: vec![1, 2, 3],
    };
    let enc = encode_entry(&entry);
    assert_eq!(decode_entry(&enc).unwrap(), entry);
    let mut bad = enc.clone();
    bad.push(0);
    assert!(decode_entry(&bad).is_err());
}

#[test]
fn snapshot_frames_and_durable_snapshot_file_reject_corruption() {
    let start = SnapshotStart {
        epoch: 3,
        base_index: 10,
        base_lsn: 20,
        base_log_epoch: 3,
        total_len: 4,
        crc32c: axion_hal::crc32c(b"data"),
        state_checksum: 99,
        primary_id: "a".into(),
    };
    let enc = encode_snapshot_start(&start);
    assert_eq!(decode_snapshot_start(&enc).unwrap(), start);
    let mut bad = enc.clone();
    bad.push(0);
    assert!(decode_snapshot_start(&bad).is_err());

    let chunk = SnapshotChunk {
        offset: 0,
        crc32c: axion_hal::crc32c(b"data"),
        data: b"data".to_vec(),
    };
    let enc = encode_snapshot_chunk(&chunk);
    assert_eq!(decode_snapshot_chunk(&enc).unwrap(), chunk);
    let mut bad = enc.clone();
    bad.pop();
    assert!(decode_snapshot_chunk(&bad).is_err());

    let end = SnapshotEnd {
        base_index: 10,
        total_len: 4,
        crc32c: axion_hal::crc32c(b"data"),
    };
    assert_eq!(decode_snapshot_end(&encode_snapshot_end(&end)).unwrap(), end);

    let meta = state::SnapshotMeta {
        index: 10,
        lsn: 20,
        log_epoch: 3,
        bytes: 4,
        crc32c: axion_hal::crc32c(b"data"),
        state_checksum: 99,
    };
    let file = state::encode_snapshot_file(&meta, b"data").unwrap();
    let (dec_meta, payload) = state::decode_snapshot_file(&file).unwrap();
    assert_eq!(dec_meta, meta);
    assert_eq!(payload, b"data");
    let mut corrupt_payload = file.clone();
    corrupt_payload[57] ^= 1;
    assert!(state::decode_snapshot_file(&corrupt_payload).is_err());
    let mut corrupt_header = file;
    corrupt_header[10] ^= 1;
    assert!(state::decode_snapshot_file(&corrupt_header).is_err());
}

#[test]
fn status_hint_propagates_leader_epoch_and_resets_standby_election_state() {
    use axion_ha::proto::{Enc, MSG_STATUS_HINT};

    let a_addr = free_addr();
    let b_addr = free_addr();
    let c_addr = free_addr();
    let peers = make_peers(
        &["a", "b", "c"],
        &[a_addr.clone(), b_addr.clone(), c_addr.clone()],
    );
    let dir = temp_dir("status_hint_b");
    let mut opts = StartOpts::new(
        "b",
        dir.clone(),
        b_addr.clone(),
        peers,
        HaRole::Standby,
    );
    opts.auto_election = true;
    opts.election_timeout = Duration::from_millis(200);
    opts.heartbeat_interval = Duration::from_millis(40);
    opts.leader_lease = Duration::from_millis(120);
    let b = Node::start(opts);

    let mut stream = std::net::TcpStream::connect(&b_addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let mut body = Vec::new();
    {
        let mut enc = Enc(&mut body);
        enc.str(TOKEN);
        enc.str("a");
        enc.u64(5);
    }
    write_frame(&mut stream, MSG_STATUS_HINT, &body).unwrap();
    let (tag, reply) = read_frame(&mut stream).unwrap();
    assert_eq!(tag, MSG_STATUS_OK);
    let status = decode_status_reply(&reply).unwrap();
    assert_eq!(status.epoch, 5, "hint must be adopted before replying: {status:?}");
    assert_eq!(status.role_str(), "standby");
    let persisted = state::load_state(&dir).unwrap().unwrap();
    assert_eq!(persisted.epoch, 5);
    assert_eq!(persisted.voted_for, "a");
    b.stop();
}
