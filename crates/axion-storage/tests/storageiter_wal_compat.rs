use axion_hal::{FaultConfig, SimEnv};
use axion_storage::{
    verify_row_store, LsmStore, RowStore, StorageEngine, WriteBatch,
};
use axion_wal::Wal;

fn legacy_put(key: &[u8], value: &[u8]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.push(0x01);
    buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
    buf.extend_from_slice(&(value.len() as u32).to_le_bytes());
    buf.extend_from_slice(key);
    buf.extend_from_slice(value);
    buf
}

fn legacy_delete(key: &[u8]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.push(0x02);
    buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
    buf.extend_from_slice(key);
    buf
}

fn legacy_batch(ops: &[Vec<u8>]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.push(0x03);
    buf.extend_from_slice(&(ops.len() as u32).to_le_bytes());
    for op in ops {
        buf.extend_from_slice(op);
    }
    buf
}

#[test]
fn test_row_store_reads_legacy_wal_and_new_range_delete_records() {
    let mut env = SimEnv::new(34001, FaultConfig::lossless());
    let wal_path = "legacy_row.wal.0000000000000001";
    {
        let (mut wal, initial, _) = Wal::open(&mut env, wal_path).unwrap();
        assert!(initial.is_empty());
        assert_eq!(wal.append(&legacy_put(b"a", b"1")).unwrap(), 1);
        assert_eq!(wal.append(&legacy_put(b"b", b"2")).unwrap(), 2);
        let batch = legacy_batch(&[legacy_put(b"a", b"1-new"), legacy_delete(b"b")]);
        assert_eq!(wal.append(&batch).unwrap(), 3);
        wal.sync().unwrap();
    }
    env.crash();

    let mut store = RowStore::open(&mut env, "legacy_row").unwrap();
    assert_eq!(store.latest_lsn(), 3);
    assert_eq!(store.get(b"a").unwrap(), Some(b"1-new".to_vec()));
    assert_eq!(store.get(b"b").unwrap(), None);

    let mut batch = WriteBatch::new();
    batch.delete_range(b"a", b"c");
    store.apply_batch(&batch).unwrap();
    store.put(b"c", b"3").unwrap();
    store.flush().unwrap();
    assert_eq!(store.get(b"a").unwrap(), None);
    assert_eq!(store.get(b"c").unwrap(), Some(b"3".to_vec()));
    assert!(verify_row_store(&mut env, "legacy_row").unwrap().is_ok());

    assert_eq!(
        RowStore::read_only_at_lsn(&mut env, "legacy_row", 3)
            .unwrap()
            .get(b"a".as_slice()),
        Some(&b"1-new".to_vec())
    );
    assert_eq!(
        RowStore::read_only_at_lsn(&mut env, "legacy_row", 4)
            .unwrap()
            .get(b"a".as_slice()),
        None
    );

    drop(store);
    env.crash();
    let reopened = RowStore::open(&mut env, "legacy_row").unwrap();
    assert_eq!(reopened.get(b"a").unwrap(), None);
    assert_eq!(reopened.get(b"b").unwrap(), None);
    assert_eq!(reopened.get(b"c").unwrap(), Some(b"3".to_vec()));
}

#[test]
fn test_lsm_store_reads_legacy_wal_and_new_range_delete_records() {
    let mut env = SimEnv::new(34002, FaultConfig::lossless());
    let prefix = "legacy_lsm";
    let wal_path = format!("{prefix}.wal.{:016x}", 1u64);
    {
        let (mut wal, _initial, _) = Wal::open(&mut env, &wal_path).unwrap();
        wal.append(&legacy_put(b"k", b"v")).unwrap();
        let batch = legacy_batch(&[
            legacy_delete(b"k"),
            legacy_put(b"j", b"w"),
            legacy_put(b"m", b"x"),
        ]);
        wal.append(&batch).unwrap();
        wal.sync().unwrap();
    }
    env.crash();

    let mut store = LsmStore::open(&mut env, prefix).unwrap();
    assert_eq!(store.get(b"k").unwrap(), None);
    assert_eq!(store.get(b"j").unwrap(), Some(b"w".to_vec()));
    assert_eq!(store.get(b"m").unwrap(), Some(b"x".to_vec()));

    let mut batch = WriteBatch::new();
    batch.delete_range(b"j", b"m");
    store.apply_batch(&batch).unwrap();
    store.flush().unwrap();
    assert_eq!(store.get(b"j").unwrap(), None);
    assert_eq!(store.get(b"m").unwrap(), Some(b"x".to_vec()));
    store.checkpoint(&mut env).unwrap();
    drop(store);
    env.crash();
    let reopened = LsmStore::open(&mut env, prefix).unwrap();
    assert_eq!(reopened.get(b"j").unwrap(), None);
    assert_eq!(reopened.get(b"m").unwrap(), Some(b"x".to_vec()));
    assert_eq!(reopened.scan(b"a", b"z").unwrap().len(), 1);
}
