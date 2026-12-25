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
