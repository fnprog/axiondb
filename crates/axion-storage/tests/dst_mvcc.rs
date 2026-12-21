use axion_hal::{DeterministicRng, Environment, FaultConfig, IoError, SimEnv, StorageFile};
use axion_storage::{RowStore, StorageEngine, Txn, TxnError, WriteBatch};

fn acct_key(id: usize) -> Vec<u8> {
    format!("acct:{id:02}").into_bytes()
}

fn decode_u64(bytes: &[u8]) -> u64 {
    assert_eq!(bytes.len(), 8, "expected 8-byte u64 balance");
    u64::from_le_bytes(bytes.try_into().unwrap())
}

#[test]
fn test_mvcc_snapshot_isolation_and_conflicts() {
    let mut env = SimEnv::new(1001, FaultConfig::lossless());
    let mut store = RowStore::open(&mut env, "mvcc").unwrap();

    store.put(b"a", b"1").unwrap();
    store.put(b"b", b"2").unwrap();
    store.put(b"c", b"3").unwrap();

    // Pin a read snapshot before subsequent writes and deletes.
    let snap1 = store.begin_snapshot();
    assert_eq!(snap1.read_ts(), 3);

    store.put(b"a", b"1-v2").unwrap();
    store.delete(b"b").unwrap();
    store.put(b"d", b"4").unwrap();

    // Snapshot sees the world as of ts=3.
    assert_eq!(store.get_at(&snap1, b"a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(store.get_at(&snap1, b"b").unwrap(), Some(b"2".to_vec()));
    assert_eq!(store.get_at(&snap1, b"d").unwrap(), None);
    assert_eq!(
        store.scan_at(&snap1, b"a", b"z").unwrap(),
        vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"2".to_vec()),
            (b"c".to_vec(), b"3".to_vec()),
        ]
    );

    // Latest view sees updated state.
    assert_eq!(store.get(b"a").unwrap(), Some(b"1-v2".to_vec()));
    assert_eq!(store.get(b"b").unwrap(), None);
    assert_eq!(store.get(b"d").unwrap(), Some(b"4".to_vec()));

    // Concurrent transactions: read-your-own-writes + First-Committer-Wins.
    let mut t1 = store.begin_txn();
    let mut t2 = store.begin_txn();

    t1.put(b"a", b"t1-val");
    assert_eq!(t1.get(&store, b"a").unwrap(), Some(b"t1-val".to_vec()));
    t1.delete(b"c");
    assert_eq!(
        t1.scan(&store, b"a", b"z").unwrap(),
        vec![
            (b"a".to_vec(), b"t1-val".to_vec()),
            (b"d".to_vec(), b"4".to_vec()),
        ]
    );

    // t2 also writes key "a" concurrently; t1 commits first, t2 must conflict.
    t2.put(b"a", b"t2-val");
    let commit_ts = store.commit_txn(t1).unwrap();
    assert!(commit_ts > snap1.read_ts());
    assert_eq!(
        store.commit_txn(t2),
        Err(TxnError::WriteConflict { key: b"a".to_vec() })
    );

    // Non-conflicting concurrent transactions both succeed.
    let mut t3 = store.begin_txn();
    let mut t4 = store.begin_txn();
    t3.put(b"x", b"10");
    t4.put(b"y", b"20");
    store.commit_txn(t3).unwrap();
    store.commit_txn(t4).unwrap();
    assert_eq!(store.get(b"x").unwrap(), Some(b"10".to_vec()));
    assert_eq!(store.get(b"y").unwrap(), Some(b"20".to_vec()));

    // GC must preserve versions needed by snap1 while snap1 is active.
    let before_gc = store.total_versions();
    let _ = store.gc_versions();
    assert_eq!(store.get_at(&snap1, b"a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(store.get_at(&snap1, b"b").unwrap(), Some(b"2".to_vec()));

    // Releasing snap1 lets GC reclaim superseded versions and tombstones.
    store.release_snapshot(snap1);
    let reclaimed = store.gc_versions();
    assert!(reclaimed > 0);
    assert!(store.total_versions() < before_gc);
    // Live keys remain intact (a, d, x, y).
    assert_eq!(store.len(), 4);
    assert_eq!(store.total_versions(), 4);
}

#[test]
fn test_mvcc_concurrent_txns_with_crashes_and_checkpoints_dst() {
    let seed = std::env::var("AXION_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(2026_0101);
    let prefix = "mvcc_dst";
    let num_accounts = 12usize;
    let initial_balance = 1_000u64;
    let expected_total = (num_accounts as u64) * initial_balance;

    let mut env = SimEnv::new(seed, FaultConfig::default());
    let mut rng = DeterministicRng::new(seed ^ 0x5EED_1234);

    let mut store = RowStore::open(&mut env, prefix).unwrap();
    let mut init_batch = WriteBatch::new();
    for i in 0..num_accounts {
        init_batch.put(acct_key(i), initial_balance.to_le_bytes());
    }
    loop {
        match store.apply_batch(&init_batch).and_then(|()| store.flush()) {
            Ok(()) => break,
            Err(IoError::Interrupted) => {
                env.crash();
                store = RowStore::open(&mut env, prefix).unwrap();
                if store.get(&acct_key(0)).unwrap().is_some() {
                    break;
                }
            }
            Err(e) => panic!("unexpected init error: {e}"),
        }
    }

    let verify_conservation = |s: &RowStore<SimEnv>| {
        let mut total = 0u64;
        for i in 0..num_accounts {
            let raw = s
                .get(&acct_key(i))
                .unwrap()
                .expect("account missing after recovery");
            total += decode_u64(&raw);
        }
        assert_eq!(
            total, expected_total,
            "seed {seed}: MVCC balance conservation violated! expected {expected_total}, got {total}"
        );
    };

    let recover = |env: &mut SimEnv, open_txns: &mut Vec<Txn>| -> RowStore<SimEnv> {
        open_txns.clear();
        loop {
            env.crash();
            match RowStore::open(env, prefix) {
                Ok(reopened) => {
                    verify_conservation(&reopened);
                    return reopened;
                }
                Err(IoError::Interrupted) => continue,
                Err(e) => panic!("seed {seed}: unexpected recovery error: {e}"),
            }
        }
    };

    let mut open_txns: Vec<Txn> = Vec::new();
    let mut commits = 0u64;
    let mut conflicts = 0u64;
    let mut checkpoints = 0u64;
    let mut crashes = 0u64;

    for _ in 0..3_000 {
        let roll = rng.gen_range(100);

        if open_txns.len() < 4 && roll < 32 {
            let mut txn = store.begin_txn();
            let src = rng.gen_range(num_accounts as u64) as usize;
            let mut dst = rng.gen_range((num_accounts - 1) as u64) as usize;
            if dst >= src {
                dst += 1;
            }
            let src_bal = decode_u64(&txn.get(&store, &acct_key(src)).unwrap().unwrap());
            let dst_bal = decode_u64(&txn.get(&store, &acct_key(dst)).unwrap().unwrap());
            if src_bal > 0 {
                let amount = 1 + rng.gen_range(src_bal);
                txn.put(acct_key(src), (src_bal - amount).to_le_bytes());
                txn.put(acct_key(dst), (dst_bal + amount).to_le_bytes());
            }
            open_txns.push(txn);
        } else if !open_txns.is_empty() && roll < 68 {
            let idx = rng.gen_range(open_txns.len() as u64) as usize;
            let txn = open_txns.swap_remove(idx);
            if rng.gen_bool(85, 100) {
                match store.commit_txn(txn) {
                    Ok(_) => commits += 1,
                    Err(TxnError::WriteConflict { .. }) => conflicts += 1,
                    Err(TxnError::Io(IoError::Interrupted)) => {
                        store = recover(&mut env, &mut open_txns);
                        crashes += 1;
                    }
                    Err(TxnError::Io(e)) => panic!("seed {seed}: unexpected txn error: {e}"),
                }
            } else {
                store.abort_txn(txn);
            }
        } else if roll < 78 {
            match store.flush() {
                Ok(()) => {}
                Err(IoError::Interrupted) => {
                    store = recover(&mut env, &mut open_txns);
                    crashes += 1;
                }
                Err(e) => panic!("seed {seed}: unexpected flush error: {e}"),
            }
        } else if roll < 88 {
            match store.checkpoint(&mut env) {
                Ok(_) => checkpoints += 1,
                Err(IoError::Interrupted) => {
                    store = recover(&mut env, &mut open_txns);
                    crashes += 1;
                }
                Err(e) => panic!("seed {seed}: unexpected checkpoint error: {e}"),
            }
        } else if roll < 94 {
            let _ = store.gc_versions();
        } else {
            store = recover(&mut env, &mut open_txns);
            crashes += 1;
        }
    }

    let final_store = recover(&mut env, &mut open_txns);
    verify_conservation(&final_store);
    assert!(commits > 0, "expected successful MVCC commits");
    assert!(conflicts > 0, "expected MVCC write conflicts");
    assert!(checkpoints > 0, "expected checkpoints");
    assert!(crashes > 0, "expected crashes");
}

#[test]
fn test_row_store_cold_snapshot_disk_backed_mvcc() {
    let mut env = SimEnv::new(8801, FaultConfig::lossless());
    let mut store = RowStore::open(&mut env, "cold_mvcc").unwrap();
    for i in 0..20u32 {
        let key = format!("key:{i:02}").into_bytes();
        let val = format!("v1-{i}").into_bytes();
        store.put(&key, &val).unwrap();
    }
    store.flush().unwrap();
    store.checkpoint(&mut env).unwrap();
    assert!(store.is_cold_backed());
    assert_eq!(store.in_memory_version_keys(), 0);
    assert_eq!(store.len(), 20);
    assert_eq!(store.get(b"key:03").unwrap(), Some(b"v1-3".to_vec()));
    assert_eq!(store.scan(b"key:00", b"key:99").unwrap().len(), 20);

    // Snapshot opened against the cold baseline must keep seeing v1 across updates
    // and a checkpoint that cannot spill because the snapshot is still active.
    let snap = store.begin_snapshot();
    for i in 0..5u32 {
        let key = format!("key:{i:02}").into_bytes();
        store.put(&key, &format!("v2-{i}").into_bytes()).unwrap();
    }
    for i in 5..8u32 {
        let key = format!("key:{i:02}").into_bytes();
        store.delete(&key).unwrap();
    }
    for i in 20..25u32 {
        let key = format!("key:{i:02}").into_bytes();
        store.put(&key, &format!("new-{i}").into_bytes()).unwrap();
    }
    store.flush().unwrap();
    assert_eq!(store.get_at(&snap, b"key:03").unwrap(), Some(b"v1-3".to_vec()));
    assert_eq!(store.get_at(&snap, b"key:06").unwrap(), Some(b"v1-6".to_vec()));
    assert_eq!(store.get_at(&snap, b"key:20").unwrap(), None);

    store.checkpoint(&mut env).unwrap();
    assert_eq!(store.get_at(&snap, b"key:03").unwrap(), Some(b"v1-3".to_vec()));
    assert_eq!(store.get_at(&snap, b"key:06").unwrap(), Some(b"v1-6".to_vec()));
    assert_eq!(store.get_at(&snap, b"key:20").unwrap(), None);
    assert_eq!(store.get(b"key:03").unwrap(), Some(b"v2-3".to_vec()));
    assert_eq!(store.get(b"key:06").unwrap(), None);
    assert_eq!(store.get(b"key:20").unwrap(), Some(b"new-20".to_vec()));

    // After releasing the snapshot, the next checkpoint spills back to cold storage.
    store.release_snapshot(snap);
    store.checkpoint(&mut env).unwrap();
    assert!(store.is_cold_backed());
    assert_eq!(store.in_memory_version_keys(), 0);
    assert_eq!(store.get(b"key:03").unwrap(), Some(b"v2-3".to_vec()));
    assert_eq!(store.get(b"key:06").unwrap(), None);
    assert_eq!(store.get(b"key:20").unwrap(), Some(b"new-20".to_vec()));
    assert_eq!(store.scan(b"key:00", b"key:99").unwrap().len(), 22);

    drop(store);
    env.crash();
    let reopened = RowStore::open(&mut env, "cold_mvcc").unwrap();
    assert!(reopened.is_cold_backed());
    assert_eq!(reopened.get(b"key:03").unwrap(), Some(b"v2-3".to_vec()));
    assert_eq!(reopened.get(b"key:06").unwrap(), None);
    assert_eq!(reopened.scan(b"key:00", b"key:99").unwrap().len(), 22);
}

#[test]
fn test_corrupt_manifest_and_snapshot_detected() {
    let prefix = "corrupt_check";

    // Case 1: corrupt manifest byte is rejected by CRC32C check.
    {
        let mut env = SimEnv::new(404, FaultConfig::lossless());
        let mut store = RowStore::open(&mut env, prefix).unwrap();
        store.put(b"k", b"v").unwrap();
        store.checkpoint(&mut env).unwrap();
        drop(store);

        env.corrupt_byte(&format!("{prefix}.manifest"), 10).unwrap();
        let err = RowStore::open(&mut env, prefix).unwrap_err();
        assert!(matches!(err, IoError::InvalidInput(_)), "got {err:?}");
    }

    // Case 2: corrupt snapshot byte is rejected by CRC32C check.
    {
        let mut env = SimEnv::new(405, FaultConfig::lossless());
        let mut store = RowStore::open(&mut env, prefix).unwrap();
        store.put(b"k", b"value-payload").unwrap();
        let stats = store.checkpoint(&mut env).unwrap();
        drop(store);

        let snap_path = format!("{prefix}.snap.{:016x}", stats.checkpoint_lsn);
        env.corrupt_byte(&snap_path, 28).unwrap();
        let err = RowStore::open(&mut env, prefix).unwrap_err();
        assert!(matches!(err, IoError::InvalidInput(_)), "got {err:?}");
    }
}

#[test]
fn test_manifest_and_snapshot_reject_unknown_format_version() {
    // Manifest header: magic(0..4), version(4..8), ...
    {
        let prefix = "bad_manifest_ver";
        let mut env = SimEnv::new(406, FaultConfig::lossless());
        let mut store = RowStore::open(&mut env, prefix).unwrap();
        store.put(b"k", b"v").unwrap();
        store.checkpoint(&mut env).unwrap();
        drop(store);

        let mut raw = env.open_file(&format!("{prefix}.manifest")).unwrap();
        raw.write_all_at(4, &999u32.to_le_bytes()).unwrap();
        raw.sync_all().unwrap();
        let err = RowStore::open(&mut env, prefix).unwrap_err();
        assert!(matches!(err, IoError::InvalidInput(_)), "got {err:?}");
    }

    // Snapshot header starts with magic(0..4), version(4..8), ...
    {
        let prefix = "bad_snapshot_ver";
        let mut env = SimEnv::new(407, FaultConfig::lossless());
        let mut store = RowStore::open(&mut env, prefix).unwrap();
        store.put(b"k", b"v").unwrap();
        let stats = store.checkpoint(&mut env).unwrap();
        drop(store);

        let snap_path = format!("{prefix}.snap.{:016x}", stats.checkpoint_lsn);
        let mut raw = env.open_file(&snap_path).unwrap();
        raw.write_all_at(4, &999u32.to_le_bytes()).unwrap();
        raw.sync_all().unwrap();
        let err = RowStore::open(&mut env, prefix).unwrap_err();
        assert!(matches!(err, IoError::InvalidInput(_)), "got {err:?}");
    }
}

#[test]
fn test_orphan_tmp_cleanup_on_open() {
    let prefix = "orphan_test";
    let mut env = SimEnv::new(505, FaultConfig::lossless());

    {
        let mut f1 = env.open_file(&format!("{prefix}.manifest.tmp")).unwrap();
        f1.write_all_at(0, b"stale-manifest").unwrap();
        f1.sync_all().unwrap();

        let mut f2 = env
            .open_file(&format!("{prefix}.snap.0000000000000009.tmp"))
            .unwrap();
        f2.write_all_at(0, b"stale-snap").unwrap();
        f2.sync_all().unwrap();

        let mut unrelated = env.open_file("other_db.manifest.tmp").unwrap();
        unrelated.write_all_at(0, b"keep-me").unwrap();
        unrelated.sync_all().unwrap();
    }

    let _store = RowStore::open(&mut env, prefix).unwrap();
    assert!(!env.file_exists(&format!("{prefix}.manifest.tmp")));
    assert!(!env.file_exists(&format!("{prefix}.snap.0000000000000009.tmp")));
    assert!(env.file_exists("other_db.manifest.tmp"));
}
