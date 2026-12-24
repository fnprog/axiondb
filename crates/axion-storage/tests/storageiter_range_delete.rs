use std::collections::BTreeMap;

use axion_hal::{FaultConfig, SimEnv};
use axion_storage::{
    verify_lsm_store, verify_row_store, LsmStore, RowStore, StorageEngine, WriteBatch,
};

fn seed_range_store() -> (BTreeMap<Vec<u8>, Vec<u8>>, BTreeMap<Vec<u8>, Vec<u8>>) {
    let mut initial = BTreeMap::new();
    for i in 0..20u32 {
        initial.insert(
            format!("k:{i:02}").into_bytes(),
            format!("old-{i:02}").into_bytes(),
        );
    }
    let mut after_first = initial.clone();
    after_first.retain(|k, _| {
        k.as_slice() < b"k:05".as_slice() || k.as_slice() >= b"k:10".as_slice()
    });
    let mut after_second = after_first.clone();
    after_second.retain(|k, _| {
        k.as_slice() < b"k:07".as_slice() || k.as_slice() >= b"k:12".as_slice()
    });
    after_second.insert(b"k:07".to_vec(), b"revived".to_vec());
    (initial, after_second)
}

#[test]
fn test_row_store_range_delete_order_shadowing_and_snapshots() {
    let mut env = SimEnv::new(32001, FaultConfig::lossless());
    let mut store = RowStore::open(&mut env, "range_basic").unwrap();
    for (k, v) in [
        (&b"a"[..], &b"1"[..]),
        (b"b", b"2"),
        (b"c", b"3"),
        (b"d", b"4"),
        (b"e", b"5"),
    ] {
        store.put(k, v).unwrap();
    }
    let snap = store.begin_snapshot();

    let mut batch = WriteBatch::new();
    batch.delete_range(b"b", b"d");
    store.apply_batch(&batch).unwrap();
    assert_eq!(store.get(b"b").unwrap(), None);
    assert_eq!(store.get(b"c").unwrap(), None);
    assert_eq!(store.get(b"a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(store.get(b"d").unwrap(), Some(b"4".to_vec()));
    assert_eq!(store.get_at(&snap, b"b").unwrap(), Some(b"2".to_vec()));
    assert_eq!(store.get_at(&snap, b"c").unwrap(), Some(b"3".to_vec()));

    store.put(b"b", b"b2").unwrap();
    let mut batch = WriteBatch::new();
    batch.delete_range(b"a", b"c");
    batch.put(b"a", b"a2");
    batch.put(b"c", b"c2");
    batch.put(b"z", b"zed");
    batch.delete_range(b"z", b"{");
    store.apply_batch(&batch).unwrap();
    assert_eq!(store.get(b"a").unwrap(), Some(b"a2".to_vec()));
    assert_eq!(store.get(b"b").unwrap(), None);
    assert_eq!(store.get(b"c").unwrap(), Some(b"c2".to_vec()));
    assert_eq!(store.get(b"d").unwrap(), Some(b"4".to_vec()));
    assert_eq!(store.get(b"e").unwrap(), Some(b"5".to_vec()));
    assert_eq!(store.get(b"z").unwrap(), None);
    assert_eq!(store.get_at(&snap, b"a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(store.get_at(&snap, b"b").unwrap(), Some(b"2".to_vec()));
    assert_eq!(store.get_at(&snap, b"c").unwrap(), Some(b"3".to_vec()));
    assert_eq!(store.get_at(&snap, b"z").unwrap(), None);

    // Empty and reversed ranges are atomic no-ops.
    let before_lsn = store.latest_lsn();
    let mut empty = WriteBatch::new();
    empty.delete_range(b"m", b"m");
    empty.delete_range(b"z", b"a");
    store.apply_batch(&empty).unwrap();
    assert_eq!(store.scan(b"a", b"zz").unwrap().len(), 4);
    assert_eq!(store.latest_lsn(), before_lsn + 1);

    store.flush().unwrap();
    store.release_snapshot(snap);
    let _ = store.gc_versions();
    assert_eq!(store.scan(b"a", b"zz").unwrap().len(), 4);
}

#[test]
fn test_row_store_range_delete_checkpoint_pitr_gc_and_reopen() {
    let (initial, expected) = seed_range_store();
    let mut env = SimEnv::new(32002, FaultConfig::lossless());
    let mut store = RowStore::open(&mut env, "range_cold").unwrap();
    for (k, v) in &initial {
        store.put(k, v).unwrap();
    }
    store.flush().unwrap();
    store.checkpoint(&mut env).unwrap();
    assert!(store.is_cold_backed());
    let snap = store.begin_snapshot();
    assert_eq!(snap.read_ts(), 20);

    let mut first = WriteBatch::new();
    first.delete_range(b"k:05", b"k:10");
    store.apply_batch(&first).unwrap();

    let mut second = WriteBatch::new();
    second.delete_range(b"k:07", b"k:12");
    second.put(b"k:07", b"revived");
    store.apply_batch(&second).unwrap();
    store.flush().unwrap();

    let expected_rows: Vec<_> = expected
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(store.scan(b"k:", b"k;").unwrap(), expected_rows);
    assert_eq!(
        store
            .iter_prefix(b"k:")
            .collect::<Result<Vec<_>, _>>()
            .unwrap(),
        expected_rows
    );
    assert_eq!(store.len(), expected.len());

    // GC keeps versions needed by the old snapshot; releasing it reclaims them.
    let _ = store.gc_versions();
    let old_rows: Vec<_> = initial
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(store.scan_at(&snap, b"k:", b"k;").unwrap(), old_rows);
    assert_eq!(
        store
            .iter_at(&snap, b"k:", b"k;")
            .collect::<Result<Vec<_>, _>>()
            .unwrap(),
        old_rows
    );
    store.release_snapshot(snap);
    assert!(store.gc_versions() > 0);
    assert_eq!(store.scan(b"k:", b"k;").unwrap(), expected_rows);

    // Read-only PITR before, during, and after the range deletes.
    let ro_before = RowStore::read_only_at_lsn(&mut env, "range_cold", 20).unwrap();
    assert_eq!(ro_before, initial.clone());
    let ro_after_first = RowStore::read_only_at_lsn(&mut env, "range_cold", 21).unwrap();
    assert_eq!(ro_after_first.len(), initial.len() - 5);
    assert_eq!(ro_after_first.get(b"k:05".as_slice()), None);
    assert_eq!(
        ro_after_first.get(b"k:10".as_slice()),
        initial.get(b"k:10".as_slice())
    );
    let ro_after_second = RowStore::read_only_at_lsn(&mut env, "range_cold", 22).unwrap();
    assert_eq!(ro_after_second, expected);

    store.checkpoint(&mut env).unwrap();
    assert!(store.is_cold_backed());
    assert_eq!(store.scan(b"k:", b"k;").unwrap(), expected_rows);
    let report = verify_row_store(&mut env, "range_cold").unwrap();
    assert!(report.is_ok(), "verify issues: {:?}", report.issues);

    drop(store);
    env.crash();
    let reopened = RowStore::open(&mut env, "range_cold").unwrap();
    assert_eq!(reopened.scan(b"k:", b"k;").unwrap(), expected_rows);
    assert!(verify_row_store(&mut env, "range_cold").unwrap().is_ok());

    // Destructive open_at_lsn truncates the second range-delete frame.
    let mut env = SimEnv::new(32003, FaultConfig::lossless());
    {
        let mut store = RowStore::open(&mut env, "range_open_at").unwrap();
        for (k, v) in &initial {
            store.put(k, v).unwrap();
        }
        store.flush().unwrap();
        store.checkpoint(&mut env).unwrap();
        let mut first = WriteBatch::new();
        first.delete_range(b"k:05", b"k:10");
        store.apply_batch(&first).unwrap();
        let mut second = WriteBatch::new();
        second.delete_range(b"k:07", b"k:12");
        second.put(b"k:07", b"revived");
        store.apply_batch(&second).unwrap();
        store.flush().unwrap();
    }
    env.crash();
    let mut rolled_back = RowStore::open_at_lsn(&mut env, "range_open_at", 21).unwrap();
    assert_eq!(rolled_back.latest_lsn(), 21);
    assert_eq!(rolled_back.get(b"k:05").unwrap(), None);
    assert_eq!(rolled_back.get(b"k:07").unwrap(), None);
    assert_eq!(rolled_back.get(b"k:12").unwrap(), initial.get(b"k:12".as_slice()).cloned());
    rolled_back.put(b"k:30", b"after-pitr").unwrap();
    rolled_back.flush().unwrap();
    drop(rolled_back);
    let reopened = RowStore::open(&mut env, "range_open_at").unwrap();
    assert_eq!(reopened.get(b"k:30").unwrap(), Some(b"after-pitr".to_vec()));
    assert_eq!(reopened.get(b"k:07").unwrap(), None);
}

#[test]
fn test_lsm_range_delete_shadowing_compaction_transactions_and_reopen() {
    let mut env = SimEnv::new(32004, FaultConfig::lossless());
    let mut store = LsmStore::open_with_compaction_threshold(&mut env, "lsm_range", 2).unwrap();
    let mut oracle = BTreeMap::new();
    for i in 0..30u32 {
        let key = format!("k:{i:02}").into_bytes();
        let value = format!("v1-{i:02}").into_bytes();
        store.put(&key, &value).unwrap();
        oracle.insert(key, value);
    }
    store.checkpoint(&mut env).unwrap();
    assert_eq!(store.active_sstable_count(), 1);

    let mut batch = WriteBatch::new();
    batch.delete_range(b"k:05", b"k:15");
    store.apply_batch(&batch).unwrap();
    oracle.retain(|k, _| {
        k.as_slice() < b"k:05".as_slice() || k.as_slice() >= b"k:15".as_slice()
    });
    store.checkpoint(&mut env).unwrap();
    assert_eq!(store.active_sstable_count(), 2);
    assert_eq!(store.get(b"k:07").unwrap(), None);
    let expected: Vec<_> = oracle
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(store.scan(b"k:", b"k;").unwrap(), expected);

    // New writes and a range delete in one atomic batch, then compaction.
    let mut batch = WriteBatch::new();
    batch.delete_range(b"k:07", b"k:12");
    batch.put(b"k:07", b"revived");
    store.apply_batch(&batch).unwrap();
    oracle.retain(|k, _| {
        k.as_slice() < b"k:07".as_slice() || k.as_slice() >= b"k:12".as_slice()
    });
    oracle.insert(b"k:07".to_vec(), b"revived".to_vec());
    store.checkpoint(&mut env).unwrap();
    // Third SST crosses threshold 2 and compacts old tombstones away.
    assert_eq!(store.active_sstable_count(), 1);
    let expected: Vec<_> = oracle
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(store.scan(b"k:", b"k;").unwrap(), expected);
    assert_eq!(store.get(b"k:07").unwrap(), Some(b"revived".to_vec()));

    // Range delete inside an LSM transaction stages visible tombstones and rolls back/commits.
    store.begin_transaction().unwrap();
    let mut txn_batch = WriteBatch::new();
    txn_batch.delete_range(b"k:00", b"k:03");
    txn_batch.put(b"k:02", b"txn-new");
    store.apply_batch(&txn_batch).unwrap();
    assert_eq!(store.get(b"k:00").unwrap(), None);
    assert_eq!(store.get(b"k:01").unwrap(), None);
    assert_eq!(store.get(b"k:02").unwrap(), Some(b"txn-new".to_vec()));
    store.rollback_transaction();
    assert!(store.get(b"k:00").unwrap().is_some());
    assert_eq!(store.get(b"k:02").unwrap(), Some(b"v1-02".to_vec()));

    store.begin_transaction().unwrap();
    store.apply_batch(&txn_batch).unwrap();
    store.commit_transaction().unwrap();
    oracle.remove(&b"k:00".to_vec());
    oracle.remove(&b"k:01".to_vec());
    oracle.insert(b"k:02".to_vec(), b"txn-new".to_vec());
    assert_eq!(store.get(b"k:00").unwrap(), None);
    assert_eq!(store.get(b"k:02").unwrap(), Some(b"txn-new".to_vec()));
    store.flush().unwrap();

    drop(store);
    env.crash();
    let reopened = LsmStore::open_with_compaction_threshold(&mut env, "lsm_range", 2).unwrap();
    let expected: Vec<_> = oracle
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(reopened.scan(b"k:", b"k;").unwrap(), expected);
    assert!(verify_lsm_store(&mut env, "lsm_range").unwrap().is_ok());
}
