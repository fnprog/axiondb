use std::collections::BTreeSet;

use axion_hal::{FaultConfig, SimEnv};
use axion_storage::{IsolationLevel, LsmStore, StorageEngine, WriteBatch};

fn kv(k: &str, v: &str) -> (Vec<u8>, Vec<u8>) {
    (k.as_bytes().to_vec(), v.as_bytes().to_vec())
}

#[test]
fn test_lsm_memtable_only_and_no_overlap_scans() {
    let mut env = SimEnv::new(4_242, FaultConfig::lossless());
    let mut store = LsmStore::open(&mut env, "lsm_hot_mem").unwrap();

    store.put(b"k:03", b"v3").unwrap();
    store.put(b"k:01", b"v1").unwrap();
    store.put(b"k:05", b"v5").unwrap();
    let mut batch = WriteBatch::new();
    batch.put(b"k:02", b"v2");
    batch.delete(b"k:03");
    batch.put(b"k:04", b"v4");
    batch.delete_range(b"k:04", b"k:05");
    store.apply_batch(&batch).unwrap();

    let expected = vec![kv("k:01", "v1"), kv("k:02", "v2"), kv("k:05", "v5")];
    assert_eq!(store.scan(b"", b"\xff").unwrap(), expected);
    assert_eq!(store.scan(b"k:00", b"k:06").unwrap(), expected);
    assert_eq!(store.scan_committed(b"", b"\xff").unwrap(), expected);
    assert_eq!(store.scan(b"k:01", b"k:05").unwrap(), vec![kv("k:01", "v1"), kv("k:02", "v2")]);
    assert_eq!(store.scan(b"k:02", b"k:03").unwrap(), vec![kv("k:02", "v2")]);
    assert!(store.scan(b"k:03", b"k:03").unwrap().is_empty());
    assert!(store.scan(b"k:06", b"k:00").unwrap().is_empty());
    assert!(store.scan_committed(b"k:03", b"k:03").unwrap().is_empty());
    assert_eq!(store.get(b"k:01").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(store.get(b"k:03").unwrap(), None);
    assert_eq!(store.get(b"k:04").unwrap(), None);

    // Flip to the SST-backed path; non-overlapping scans stay memtable-only.
    store.checkpoint(&mut env).unwrap();
    assert_eq!(store.active_sstable_count(), 1);
    assert_eq!(store.memtable_len(), 0);
    assert_eq!(store.scan(b"k:", b"k;").unwrap(), expected);
    assert_eq!(store.scan_committed(b"k:", b"k;").unwrap(), expected);
    assert!(store
        .scan(b"z:000", b"z:999")
        .unwrap()
        .is_empty());

    store.put(b"z:01", b"zv1").unwrap();
    store.put(b"z:02", b"zv2").unwrap();
    store.delete(b"z:01").unwrap();
    assert_eq!(store.scan(b"z:", b"z;").unwrap(), vec![kv("z:02", "zv2")]);
    assert_eq!(store.scan_committed(b"z:", b"z;").unwrap(), vec![kv("z:02", "zv2")]);

    // Memtable updates/deletes shadow SST entries across the merged path.
    store.delete(b"k:01").unwrap();
    store.put(b"k:02", b"v2-new").unwrap();
    let expected_after = vec![kv("k:02", "v2-new"), kv("k:05", "v5"), kv("z:02", "zv2")];
    assert_eq!(store.scan(b"", b"\xff").unwrap(), expected_after);
    assert_eq!(store.scan_committed(b"", b"\xff").unwrap(), expected_after);
    assert_eq!(
        store.scan(b"k:00", b"k:04").unwrap(),
        vec![kv("k:02", "v2-new")]
    );
}

fn scan_visit_all(
    store: &LsmStore<SimEnv>,
    start: &[u8],
    end: &[u8],
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut out = Vec::new();
    store
        .scan_visit::<axion_hal::IoError, _>(start, end, |key, value| {
            out.push((key.to_vec(), value.to_vec()));
            Ok(())
        })
        .unwrap();
    out
}

#[test]
fn test_scan_visit_matches_scan_across_multiple_ssts_and_overlays() {
    let mut env = SimEnv::new(4_244, FaultConfig::lossless());
    let mut store = LsmStore::open_with_compaction_threshold(&mut env, "lsm_visit_multi", 16).unwrap();
    let payload = "x".repeat(200);
    let value_for = |round: u32, i: u32| format!("r{round}-{i:05}-{payload}").into_bytes();
    let key_for = |i: u32| format!("k:{i:05}").into_bytes();

    let mut batch = WriteBatch::new();
    for i in 0..400u32 {
        batch.put(key_for(i), value_for(0, i));
    }
    store.apply_batch(&batch).unwrap();
    store.checkpoint(&mut env).unwrap();

    // Second SST: update, tombstone, and append keys to overlap SST 1.
    let mut batch = WriteBatch::new();
    for i in (0..400u32).filter(|i| i % 3 == 0) {
        batch.put(key_for(i), value_for(1, i));
    }
    for i in (0..400u32).filter(|i| i % 7 == 0) {
        batch.delete(key_for(i));
    }
    for i in 400..500u32 {
        batch.put(key_for(i), value_for(1, i));
    }
    store.apply_batch(&batch).unwrap();
    store.checkpoint(&mut env).unwrap();

    // Third SST: resurrect some keys, tombstone others, and append again.
    let mut batch = WriteBatch::new();
    for i in (0..500u32).filter(|i| i % 5 == 0) {
        batch.put(key_for(i), value_for(2, i));
    }
    for i in (0..500u32).filter(|i| i % 11 == 0) {
        batch.delete(key_for(i));
    }
    for i in 500..550u32 {
        batch.put(key_for(i), value_for(2, i));
    }
    store.apply_batch(&batch).unwrap();
    store.checkpoint(&mut env).unwrap();
    assert!(store.active_sstable_count() >= 3);

    // Unflushed memtable overlay shadows and tombstones across all SSTs.
    let mut batch = WriteBatch::new();
    for i in 0..550u32 {
        if i % 9 == 0 {
            batch.put(key_for(i), value_for(3, i));
        }
        if i % 13 == 0 {
            batch.delete(key_for(i));
        }
    }
    for i in 550..560u32 {
        batch.put(key_for(i), value_for(3, i));
    }
    store.apply_batch(&batch).unwrap();

    let ranges: [(&[u8], &[u8]); 8] = [
        (b"", b"\xff"),
        (b"k:00000", b"k:00560"),
        (b"k:00050", b"k:00120"),
        (b"k:00390", b"k:00560"),
        (b"k:00000", b"k:00005"),
        (b"k:00555", b"k:00560"),
        (b"k:00560", b"k:00560"),
        (b"k:00560", b"k:00000"),
    ];
    for (start, end) in ranges {
        let expected = store.scan(start, end).unwrap();
        assert_eq!(scan_visit_all(&store, start, end), expected);
        if start < end {
            assert_eq!(store.scan_committed(start, end).unwrap(), expected);
        }
    }
}

#[test]
fn test_lsm_snapshot_history_skip_and_conflict_semantics() {
    let mut env = SimEnv::new(4_343, FaultConfig::lossless());
    let mut store = LsmStore::open(&mut env, "lsm_hot_txn").unwrap();

    // No active transactions: these commits skip history capture and pruning.
    store.put(b"a", b"1").unwrap();
    store.put(b"b", b"2").unwrap();
    store.delete(b"c").unwrap();
    let mut batch = WriteBatch::new();
    batch.put(b"c", b"3");
    batch.delete(b"b");
    store.apply_batch(&batch).unwrap();
    assert_eq!(
        store.scan(b"a", b"z").unwrap(),
        vec![kv("a", "1"), kv("c", "3")]
    );

    // Snapshot transaction at the current commit version.
    store.set_active_session(1);
    store.begin_transaction_for(1, IsolationLevel::RepeatableRead).unwrap();
    store.set_active_session(0);

    // Commits while the snapshot txn is active must capture old values.
    store.put(b"a", b"10").unwrap();
    store.delete(b"c").unwrap();
    let mut batch2 = WriteBatch::new();
    batch2.put(b"d", b"4");
    batch2.put(b"e", b"5");
    store.apply_batch(&batch2).unwrap();

    store.set_active_session(1);
    assert_eq!(store.get(b"a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(store.get(b"c").unwrap(), Some(b"3".to_vec()));
    assert_eq!(store.get(b"d").unwrap(), None);
    assert_eq!(
        store.scan(b"a", b"z").unwrap(),
        vec![kv("a", "1"), kv("c", "3")]
    );

    // Conflict detection observes the history recorded since the snapshot.
    store.put(b"a", b"txn-a").unwrap();
    let keys: BTreeSet<Vec<u8>> = [b"a".to_vec()].into_iter().collect();
    assert_eq!(
        store.transaction_conflict_key_for(1, &keys),
        Some(b"a".to_vec())
    );
    store.rollback_transaction_for(1);
    store.set_active_session(0);
    assert_eq!(
        store.scan(b"a", b"z").unwrap(),
        vec![kv("a", "10"), kv("d", "4"), kv("e", "5")]
    );
    assert_eq!(store.get(b"a").unwrap(), Some(b"10".to_vec()));

    // After the last txn is gone, history is pruned and a fresh snapshot is conflict-free.
    store.begin_transaction_for(2, IsolationLevel::Serializable).unwrap();
    store.set_active_session(2);
    assert_eq!(store.get(b"a").unwrap(), Some(b"10".to_vec()));
    assert_eq!(
        store.transaction_conflict_key_for(2, &keys),
        None
    );
    store.put(b"a", b"20").unwrap();
    store.commit_transaction_for(2).unwrap();
    store.set_active_session(0);
    assert_eq!(store.get(b"a").unwrap(), Some(b"20".to_vec()));

    // Another snapshot sees the commit that happened with no active transactions.
    store.begin_transaction_for(3, IsolationLevel::RepeatableRead).unwrap();
    store.put(b"a", b"30").unwrap();
    store.set_active_session(3);
    assert_eq!(store.get(b"a").unwrap(), Some(b"20".to_vec()));
    assert_eq!(
        store.scan(b"a", b"z").unwrap(),
        vec![
            kv("a", "20"),
            kv("d", "4"),
            kv("e", "5"),
        ]
    );
    store.rollback_transaction_for(3);
    store.set_active_session(0);
    assert_eq!(store.get(b"a").unwrap(), Some(b"30".to_vec()));
}

#[test]
fn deferred_transaction_first_bases_survive_concurrent_commits_and_savepoints() {
    let mut env = SimEnv::new(4_344, FaultConfig::lossless());
    let mut store = LsmStore::open(&mut env, "lsm_deferred_base").unwrap();
    store.put(b"a", b"1").unwrap();
    store.put(b"z", b"0").unwrap();

    store.begin_transaction_for(1, IsolationLevel::ReadCommitted).unwrap();
    store.set_active_session(1);
    store.put(b"a", b"txn-a").unwrap();
    store.put(b"x", b"txn-x").unwrap();
    assert_eq!(store.transaction_first_base_for(1, b"a"), Some(Some(b"1".to_vec())));
    assert_eq!(store.transaction_first_base_for(1, b"x"), Some(None));

    // A concurrent commit resolves deferred bases against the pre-commit state,
    // including an inserted key that the concurrent commit also creates.
    store.set_active_session(0);
    store.put(b"z", b"1").unwrap();
    store.put(b"x", b"committed-x").unwrap();
    assert_eq!(store.transaction_first_base_for(1, b"a"), Some(Some(b"1".to_vec())));
    assert_eq!(store.transaction_first_base_for(1, b"x"), Some(None));

    store.set_active_session(1);
    assert!(store.create_savepoint("s"));
    store.put(b"y", b"txn-y").unwrap();
    assert_eq!(store.transaction_first_base_for(1, b"y"), Some(None));
    store.set_active_session(0);
    store.put(b"z", b"2").unwrap();

    store.set_active_session(1);
    assert_eq!(store.transaction_first_base_for(1, b"y"), Some(None));
    assert!(store.rollback_to_savepoint("s"));
    assert_eq!(store.transaction_first_base_for(1, b"a"), Some(Some(b"1".to_vec())));
    assert_eq!(store.transaction_first_base_for(1, b"y"), None);
    assert_eq!(store.get(b"a").unwrap(), Some(b"txn-a".to_vec()));
    assert!(store.rollback_to_savepoint("s")); // snapshot still has a/x; y stays absent
    store.rollback_transaction_for(1);
    store.set_active_session(0);

    assert_eq!(store.get(b"a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(store.get(b"x").unwrap(), Some(b"committed-x".to_vec()));
    assert_eq!(store.get(b"z").unwrap(), Some(b"2".to_vec()));
}


#[test]
fn long_keys_survive_overlay_savepoints_commit_and_scan_order() {
    let mut env = SimEnv::new(4_345, FaultConfig::lossless());
    let mut store = LsmStore::open(&mut env, "lsm_long_txn").unwrap();
    let long_key = |tag: &str, n: usize| -> Vec<u8> {
        format!("prefix:{}:{}", tag, "z".repeat(n)).into_bytes()
    };
    let k1 = long_key("a", 40);
    let k2 = long_key("b", 60);
    let k3 = long_key("c", 80);
    let k4 = long_key("d", 12);

    store.put(&k1, b"committed").unwrap();
    store.set_active_session(1);
    store.begin_transaction_for(1, IsolationLevel::ReadCommitted).unwrap();
    store.put(&k2, b"in-tx").unwrap();
    assert!(store.create_savepoint("s"));
    store.put(&k3, b"after-savepoint").unwrap();
    store.delete(&k1).unwrap();
    assert!(store.rollback_to_savepoint("s"));
    assert_eq!(store.get(&k1).unwrap(), Some(b"committed".to_vec()));
    assert_eq!(store.get(&k2).unwrap(), Some(b"in-tx".to_vec()));
    assert_eq!(store.get(&k3).unwrap(), None);
    store.put(&k4, b"short-tail").unwrap();
    let mut batch = WriteBatch::new();
    batch.put(k3.clone(), b"long-value".to_vec());
    batch.delete(k2.clone());
    store.apply_batch(&batch).unwrap();
    store.commit_transaction_for(1).unwrap();
    store.set_active_session(0);

    let mut expected = BTreeSet::new();
    expected.insert(k1.clone());
    expected.insert(k3.clone());
    expected.insert(k4.clone());
    let expected: Vec<(Vec<u8>, Vec<u8>)> = expected
        .into_iter()
        .map(|key| {
            let value = if key == k1 {
                b"committed".to_vec()
            } else if key == k3 {
                b"long-value".to_vec()
            } else {
                b"short-tail".to_vec()
            };
            (key, value)
        })
        .collect();
    assert_eq!(store.scan(b"", b"\xff").unwrap(), expected);
    assert_eq!(store.get(&k2).unwrap(), None);
    assert_eq!(store.get(&k3).unwrap(), Some(b"long-value".to_vec()));
}
