use std::collections::BTreeMap;

use axion_hal::{FaultConfig, SimEnv};
use axion_storage::{LsmStore, StorageEngine, WriteBatch};

fn oracle_apply(oracle: &mut BTreeMap<Vec<u8>, Vec<u8>>, batch: &WriteBatch) {
    for op in batch.ops() {
        match op {
            axion_storage::BatchOp::Put { key, value } => {
                oracle.insert(key.clone(), value.clone());
            }
            axion_storage::BatchOp::Delete { key } => {
                oracle.remove(key);
            }
            axion_storage::BatchOp::DeleteRange { start, end } => {
                oracle.retain(|key, _| key < start || key >= end);
            }
        }
    }
}

fn sample_batch(start: u32, count: u32) -> WriteBatch {
    let mut batch = WriteBatch::with_capacity(count as usize + 3);
    for i in start..start + count {
        batch.put(format!("k:{i:04}").into_bytes(), format!("v:{i:04}").into_bytes());
    }
    batch.delete(format!("k:{start:04}").into_bytes());
    batch.put(b"k:9999".to_vec(), b"edge".to_vec());
    batch
}

#[test]
fn apply_batch_owned_matches_oracle_and_persists_through_wal() {
    let mut env = SimEnv::new(9101, FaultConfig::lossless());
    let mut store = LsmStore::open(&mut env, "owned_batch").unwrap();
    let mut oracle = BTreeMap::new();

    let batch = sample_batch(0, 40);
    oracle_apply(&mut oracle, &batch);
    store.apply_batch_owned(batch).unwrap();

    let batch = sample_batch(20, 30);
    oracle_apply(&mut oracle, &batch);
    store.apply_batch_owned(batch).unwrap();

    let mut range = WriteBatch::new();
    range.delete_range(b"k:0030".to_vec(), b"k:0060".to_vec());
    range.put(b"k:0050".to_vec(), b"resurrected".to_vec());
    oracle_apply(&mut oracle, &range);
    store.apply_batch_owned(range).unwrap();

    let expected: Vec<(Vec<u8>, Vec<u8>)> = oracle
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(store.scan(b"k:0000", b"l").unwrap(), expected);
    for (key, value) in &oracle {
        assert_eq!(store.get(key).unwrap().as_ref(), Some(value));
    }
    assert!(store.get(b"k:0035").unwrap().is_none());

    // Visit decodes directly from the memtable without cloning keys/values out.
    let mut visited = Vec::new();
    store
        .scan_visit::<axion_hal::IoError, _>(b"k:0000", b"l", |key, value| {
            visited.push((key.to_vec(), value.to_vec()));
            Ok(())
        })
        .unwrap();
    assert_eq!(visited, expected);
    let decoded = store
        .get_with::<Vec<u8>, axion_hal::IoError, _>(b"k:0050", |v| Ok(v.to_vec()))
        .unwrap();
    assert_eq!(decoded.as_deref(), Some(&b"resurrected"[..]));

    store.flush().unwrap();
    drop(store);
    env.crash();
    let reopened = LsmStore::open(&mut env, "owned_batch").unwrap();
    assert_eq!(reopened.scan(b"k:0000", b"l").unwrap(), expected);
    for (key, value) in &oracle {
        assert_eq!(reopened.get(key).unwrap().as_ref(), Some(value));
    }

    // A flushed SST plus memtable overlay exercises the merged visit path too.
    let mut env2 = SimEnv::new(9102, FaultConfig::lossless());
    let mut store = LsmStore::open(&mut env2, "owned_sst").unwrap();
    let batch = sample_batch(0, 30);
    store.apply_batch_owned(batch).unwrap();
    store.checkpoint(&mut env2).unwrap();
    let batch = sample_batch(15, 20);
    store.apply_batch_owned(batch).unwrap();
    let mut visited = Vec::new();
    store
        .scan_visit::<axion_hal::IoError, _>(b"k:0000", b"l", |key, value| {
            visited.push((key.to_vec(), value.to_vec()));
            Ok(())
        })
        .unwrap();
    assert_eq!(
        visited,
        store.scan(b"k:0000", b"l").unwrap()
    );
}

#[test]
fn apply_batch_owned_preserves_transaction_staging_and_snapshots() {
    let mut env = SimEnv::new(9103, FaultConfig::lossless());
    let mut store = LsmStore::open(&mut env, "owned_txn").unwrap();
    let mut base = WriteBatch::new();
    base.put(b"a".to_vec(), b"1".to_vec());
    base.put(b"b".to_vec(), b"2".to_vec());
    base.put(b"c".to_vec(), b"3".to_vec());
    store.apply_batch_owned(base).unwrap();

    store.begin_transaction_for(7, axion_storage::IsolationLevel::RepeatableRead).unwrap();
    store.set_active_session(7);
    let mut owned = WriteBatch::new();
    owned.put(b"a".to_vec(), b"10".to_vec());
    owned.delete_range(b"b".to_vec(), b"d".to_vec());
    owned.put(b"d".to_vec(), b"4".to_vec());
    store.apply_batch_owned(owned).unwrap();

    assert_eq!(store.get(b"a").unwrap().as_deref(), Some(&b"10"[..]));
    assert_eq!(store.get(b"b").unwrap(), None);
    assert_eq!(store.get(b"c").unwrap(), None);
    assert_eq!(store.get(b"d").unwrap().as_deref(), Some(&b"4"[..]));
    let mut visited = Vec::new();
    store
        .scan_visit::<axion_hal::IoError, _>(b"a", b"z", |key, value| {
            visited.push((key.to_vec(), value.to_vec()));
            Ok(())
        })
        .unwrap();
    assert_eq!(
        visited,
        vec![
            (b"a".to_vec(), b"10".to_vec()),
            (b"d".to_vec(), b"4".to_vec())
        ]
    );

    store.rollback_transaction_for(7);
    assert_eq!(store.get(b"a").unwrap().as_deref(), Some(&b"1"[..]));
    assert_eq!(store.get(b"b").unwrap().as_deref(), Some(&b"2"[..]));
    assert_eq!(store.get(b"c").unwrap().as_deref(), Some(&b"3"[..]));
    assert_eq!(store.get(b"d").unwrap(), None);

    store.begin_transaction_for(8, axion_storage::IsolationLevel::ReadCommitted).unwrap();
    store.set_active_session(8);
    let mut committed = WriteBatch::new();
    committed.put(b"a".to_vec(), b"11".to_vec());
    committed.delete(b"b".to_vec());
    store.apply_batch_owned(committed).unwrap();
    store.commit_transaction_for(8).unwrap();
    store.set_active_session(0);
    assert_eq!(store.get(b"a").unwrap().as_deref(), Some(&b"11"[..]));
    assert_eq!(store.get(b"b").unwrap(), None);
}
