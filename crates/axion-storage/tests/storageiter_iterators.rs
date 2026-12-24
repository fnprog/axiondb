use axion_hal::{FaultConfig, SimEnv};
use axion_storage::{RowStore, StorageEngine, WriteBatch};

fn collect_iter(store: &RowStore<SimEnv>, start: &[u8], end: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
    store
        .iter_range(start, end)
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

#[test]
fn test_row_range_iter_range_prefix_snapshot_and_tombstones() {
    let mut env = SimEnv::new(31001, FaultConfig::lossless());
    let mut store = RowStore::open(&mut env, "iter_basic").unwrap();
    for (k, v) in [
        (&b"a"[..], &b"1"[..]),
        (b"ab", b"2"),
        (b"b", b"3"),
        (b"d", b"4"),
        (b"p:1", b"x"),
        (b"p:2", b"y"),
        (b"\xff", b"ff"),
        (b"\xff\x00", b"ff00"),
    ] {
        store.put(k, v).unwrap();
    }
    store.flush().unwrap();

    assert_eq!(collect_iter(&store, b"", b"\xff\x01"), store.scan(b"", b"\xff\x01").unwrap());
    assert_eq!(collect_iter(&store, b"a", b"p"), store.scan(b"a", b"p").unwrap());
    assert!(collect_iter(&store, b"x", b"x").is_empty());
    assert!(collect_iter(&store, b"z", b"a").is_empty());

    let snap = store.begin_snapshot();
    let snap_lsn = snap.read_ts();
    store.put(b"b", b"new").unwrap();
    store.delete(b"ab").unwrap();
    let mut batch = WriteBatch::new();
    batch.delete_range(b"p:", b"p;");
    store.apply_batch(&batch).unwrap();
    store.put(b"c", b"5").unwrap();
    store.flush().unwrap();

    let around_delete = store
        .iter_range_at(snap_lsn, b"a", b"z")
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        around_delete,
        vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"ab".to_vec(), b"2".to_vec()),
            (b"b".to_vec(), b"3".to_vec()),
            (b"d".to_vec(), b"4".to_vec()),
            (b"p:1".to_vec(), b"x".to_vec()),
            (b"p:2".to_vec(), b"y".to_vec()),
        ]
    );
    let token_rows = store
        .iter_at(&snap, b"p:", b"p;")
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        token_rows,
        vec![
            (b"p:1".to_vec(), b"x".to_vec()),
            (b"p:2".to_vec(), b"y".to_vec()),
        ]
    );

    let latest = store
        .iter_range(b"a", b"p;")
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(latest, store.scan(b"a", b"p;").unwrap());
    assert_eq!(
        latest,
        vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"new".to_vec()),
            (b"c".to_vec(), b"5".to_vec()),
            (b"d".to_vec(), b"4".to_vec()),
        ]
    );

    let prefix_rows = store
        .iter_prefix(b"p")
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert!(prefix_rows.is_empty());
    let all_prefix = store
        .iter_prefix(b"")
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(all_prefix, store.scan(b"", b"\xff\x01").unwrap());
    let ff_prefix = store
        .iter_prefix(b"\xff")
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        ff_prefix,
        vec![
            (b"\xff".to_vec(), b"ff".to_vec()),
            (b"\xff\x00".to_vec(), b"ff00".to_vec()),
        ]
    );

    let before_range_delete = store
        .iter_prefix_at(snap_lsn, b"p")
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(before_range_delete.len(), 2);
    store.release_snapshot(snap);
}

#[test]
fn test_row_range_iter_cold_baseline_paging_and_reopen() {
    let mut env = SimEnv::new(31002, FaultConfig::lossless());
    let mut store = RowStore::open(&mut env, "iter_cold").unwrap();
    let mut oracle = std::collections::BTreeMap::new();
    for i in 0..200u32 {
        let key = format!("k:{i:04}").into_bytes();
        let value = format!("v1-{i:04}").into_bytes();
        store.put(&key, &value).unwrap();
        oracle.insert(key, value);
    }
    store.flush().unwrap();
    store.checkpoint(&mut env).unwrap();
    assert!(store.is_cold_backed());
    let snap = store.begin_snapshot();
    let old_lsn = snap.read_ts();

    for i in (0..200u32).step_by(7) {
        let key = format!("k:{i:04}").into_bytes();
        let value = format!("v2-{i:04}").into_bytes();
        store.put(&key, &value).unwrap();
        oracle.insert(key, value);
    }
    for i in (1..200u32).step_by(11) {
        let key = format!("k:{i:04}").into_bytes();
        store.delete(&key).unwrap();
        oracle.remove(&key);
    }
    let mut batch = WriteBatch::new();
    batch.delete_range(b"k:0040", b"k:0110");
    store.apply_batch(&batch).unwrap();
    oracle.retain(|k, _| k.as_slice() < b"k:0040".as_slice() || k.as_slice() >= b"k:0110".as_slice());
    store.flush().unwrap();

    let expected: Vec<_> = oracle
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let got: Vec<_> = store
        .iter_prefix(b"k:")
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(got, expected);
    assert_eq!(got, store.scan(b"k:", b"k;").unwrap());

    let old_expected = (0..200u32)
        .map(|i| {
            (
                format!("k:{i:04}").into_bytes(),
                format!("v1-{i:04}").into_bytes(),
            )
        })
        .collect::<Vec<_>>();
    let got_old: Vec<_> = store
        .iter_prefix_at(old_lsn, b"k:")
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(got_old, old_expected);

    // Stream in bounded pages and verify one page at a time matches slices.
    let mut iter = store.iter_prefix(b"k:");
    let mut paged = Vec::new();
    loop {
        let page = iter.next_page(13).unwrap();
        if page.is_empty() {
            break;
        }
        assert!(page.len() <= 13);
        paged.extend(page);
    }
    assert_eq!(paged, expected);
    assert_eq!(iter.next_page(5).unwrap(), Vec::<(Vec<u8>, Vec<u8>)>::new());

    drop(iter);
    drop(store);
    env.crash();
    let reopened = RowStore::open(&mut env, "iter_cold").unwrap();
    let post_reopen: Vec<_> = reopened
        .iter_range(b"k:", b"k;")
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(post_reopen, expected);
}
