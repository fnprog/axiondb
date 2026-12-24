use std::collections::BTreeMap;

use axion_hal::{DeterministicRng, Environment, FaultConfig, IoError, SimEnv};
use axion_storage::{BatchOp, LsmStore, StorageEngine, WriteBatch};

#[test]
fn test_lsm_spills_memtable_to_sst_and_reopens() {
    let mut env = SimEnv::new(7001, FaultConfig::lossless());
    let mut store = LsmStore::open(&mut env, "lsm_spill").unwrap();
    let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();

    for i in 0..300u32 {
        let key = format!("k:{i:04}").into_bytes();
        let value = vec![(i % 251) as u8; 64];
        store.put(&key, &value).unwrap();
        oracle.insert(key, value);
    }
    assert_eq!(store.memtable_len(), 300);
    assert_eq!(store.sst_entry_count(), 0);

    store.checkpoint(&mut env).unwrap();
    assert_eq!(store.memtable_len(), 0);
    assert_eq!(store.sst_entry_count(), 300);
    assert!(env.file_exists("lsm_spill.sst.0000000000000001"));

    for (key, value) in &oracle {
        assert_eq!(store.get(key).unwrap().as_ref(), Some(value));
    }

    for i in (0..300u32).step_by(3) {
        let key = format!("k:{i:04}").into_bytes();
        store.delete(&key).unwrap();
        oracle.remove(&key);
    }
    for i in (1..300u32).step_by(3) {
        let key = format!("k:{i:04}").into_bytes();
        let value = vec![0xEE; 48];
        store.put(&key, &value).unwrap();
        oracle.insert(key, value);
    }

    store.checkpoint(&mut env).unwrap();
    assert_eq!(store.memtable_len(), 0);
    assert_eq!(store.active_sstable_count(), 2);
    assert_eq!(store.sst_entry_count(), 500);
    assert_eq!(oracle.len(), 200);

    let actual_scan = store.scan(b"k:0000", b"k:9999").unwrap();
    let expected_scan: Vec<(Vec<u8>, Vec<u8>)> = oracle
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(actual_scan, expected_scan);

    drop(store);
    env.crash();
    let reopened = LsmStore::open(&mut env, "lsm_spill").unwrap();
    assert_eq!(reopened.memtable_len(), 0);
    for (key, value) in &oracle {
        assert_eq!(reopened.get(key).unwrap().as_ref(), Some(value));
    }
    assert_eq!(reopened.scan(b"k:0000", b"k:9999").unwrap(), expected_scan);
}

#[test]
fn test_lsm_multilevel_compaction_and_tombstone_shadowing() {
    let mut env = SimEnv::new(7005, FaultConfig::lossless());
    let mut store = LsmStore::open_with_compaction_threshold(&mut env, "lsm_levels", 3).unwrap();
    let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();

    // Table 1: initial keys.
    for i in 0..10u32 {
        let key = format!("key:{i:02}").into_bytes();
        let value = format!("v1-{i}").into_bytes();
        store.put(&key, &value).unwrap();
        oracle.insert(key, value);
    }
    store.checkpoint(&mut env).unwrap();
    assert_eq!(store.active_sstable_count(), 1);

    // Table 2: tombstones shadow values in table 1.
    for i in 0..5u32 {
        let key = format!("key:{i:02}").into_bytes();
        store.delete(&key).unwrap();
        oracle.remove(&key);
    }
    store.checkpoint(&mut env).unwrap();
    assert_eq!(store.active_sstable_count(), 2);
    for i in 0..10u32 {
        let key = format!("key:{i:02}").into_bytes();
        assert_eq!(store.get(&key).unwrap(), oracle.get(&key).cloned());
    }

    // Table 3: updates shadow values in both older tables; still at threshold (3).
    for i in 5..10u32 {
        let key = format!("key:{i:02}").into_bytes();
        let value = format!("v2-{i}").into_bytes();
        store.put(&key, &value).unwrap();
        oracle.insert(key, value);
    }
    store.checkpoint(&mut env).unwrap();
    assert_eq!(store.active_sstable_count(), 3);
    let actual_scan: Vec<(Vec<u8>, Vec<u8>)> = oracle
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(store.scan(b"key:", b"key;").unwrap(), actual_scan);

    // Table 4 crosses the threshold -> full compaction into one live-only table.
    let key = b"key:zz".to_vec();
    store.put(&key, b"final").unwrap();
    oracle.insert(key, b"final".to_vec());
    store.checkpoint(&mut env).unwrap();
    assert_eq!(store.active_sstable_count(), 1);
    assert_eq!(store.sst_entry_count(), oracle.len() as u64);
    let actual_scan: Vec<(Vec<u8>, Vec<u8>)> = oracle
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(store.scan(b"key:", b"key;").unwrap(), actual_scan);
    for (key, value) in &oracle {
        assert_eq!(store.get(key).unwrap().as_ref(), Some(value));
    }
    // Only the compacted SST file remains alongside manifest/WAL.
    let sst_files: Vec<String> = env
        .list_files()
        .into_iter()
        .filter(|path| path.starts_with("lsm_levels.sst."))
        .collect();
    assert_eq!(sst_files.len(), 1);

    drop(store);
    env.crash();
    let reopened =
        LsmStore::open_with_compaction_threshold(&mut env, "lsm_levels", 3).unwrap();
    assert_eq!(reopened.active_sstable_count(), 1);
    assert_eq!(reopened.scan(b"key:", b"key;").unwrap(), actual_scan);
}

#[test]
fn test_lsm_compaction_of_all_tombstones_drops_table() {
    let mut env = SimEnv::new(7006, FaultConfig::lossless());
    let mut store = LsmStore::open_with_compaction_threshold(&mut env, "lsm_tomb", 2).unwrap();
    for i in 0..5u32 {
        let key = format!("gone:{i}").into_bytes();
        store.put(&key, b"value").unwrap();
    }
    store.checkpoint(&mut env).unwrap();
    assert_eq!(store.active_sstable_count(), 1);

    for i in 0..5u32 {
        let key = format!("gone:{i}").into_bytes();
        store.delete(&key).unwrap();
    }
    store.checkpoint(&mut env).unwrap();
    assert_eq!(store.active_sstable_count(), 2);

    let key = b"trigger".to_vec();
    store.put(&key, b"x").unwrap();
    store.delete(&key).unwrap();
    store.checkpoint(&mut env).unwrap();
    // 3 tables > threshold 2 -> compact; all entries are tombstones -> no table remains.
    assert_eq!(store.active_sstable_count(), 0);
    assert_eq!(store.sst_entry_count(), 0);
    assert!(store.scan(b"", b"\xff").unwrap().is_empty());
    drop(store);
    env.crash();
    let reopened = LsmStore::open_with_compaction_threshold(&mut env, "lsm_tomb", 2).unwrap();
    assert_eq!(reopened.active_sstable_count(), 0);
    assert!(reopened.scan(b"", b"\xff").unwrap().is_empty());
}

#[test]
fn test_lsm_block_checksum_detects_corruption() {
    let mut env = SimEnv::new(7002, FaultConfig::lossless());
    let prefix = "lsm_corrupt";
    {
        let mut store = LsmStore::open(&mut env, prefix).unwrap();
        for i in 0..500u32 {
            let key = format!("key:{i:05}").into_bytes();
            let value = vec![(i % 200) as u8; 128];
            store.put(&key, &value).unwrap();
        }
        store.checkpoint(&mut env).unwrap();
    }

    // First data block begins right after the 8-byte SST header; corrupt an entry byte.
    let sst_path = format!("{prefix}.sst.{:016x}", 1u64);
    env.corrupt_byte(&sst_path, 8 + 6).unwrap();

    let store = LsmStore::open(&mut env, prefix).unwrap();
    let err = store.get(b"key:00000").unwrap_err();
    assert!(matches!(err, IoError::InvalidInput(_)), "got {err:?}");
}

#[cfg(target_os = "linux")]
#[test]
fn test_lsm_roundtrip_on_io_uring_os_env() {
    use axion_hal::{OsEnv, OsIoBackend};

    let dir = std::env::temp_dir().join(format!("axiondb_lsm_uring_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut env = match OsEnv::new_with_io_uring(dir.clone()) {
        Ok(env) => env,
        Err(err) => {
            eprintln!("skipping LSM io_uring runtime test: {err}");
            let _ = std::fs::remove_dir_all(&dir);
            return;
        }
    };
    assert_eq!(env.backend(), OsIoBackend::IoUring);

    {
        let mut store = LsmStore::open(&mut env, "lsm_uring").unwrap();
        for i in 0..100u32 {
            let key = format!("u:{i:04}").into_bytes();
            let value = vec![(i % 251) as u8; 96];
            store.put(&key, &value).unwrap();
        }
        store.checkpoint(&mut env).unwrap();
        assert_eq!(store.memtable_len(), 0);
        assert_eq!(store.sst_entry_count(), 100);
        store.delete(b"u:0000").unwrap();
        store.checkpoint(&mut env).unwrap();
    }
    {
        let store = LsmStore::open(&mut env, "lsm_uring").unwrap();
        assert_eq!(store.get(b"u:0000").unwrap(), None);
        assert_eq!(
            store.get(b"u:0042").unwrap(),
            Some(vec![42u8; 96])
        );
    }
    drop(env);
    let _ = std::fs::remove_dir_all(&dir);
}

#[derive(Clone)]
enum Mutation {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
    Batch(WriteBatch),
}

fn apply_mutation(map: &mut BTreeMap<Vec<u8>, Vec<u8>>, m: &Mutation) {
    match m {
        Mutation::Put(k, v) => {
            map.insert(k.clone(), v.clone());
        }
        Mutation::Delete(k) => {
            map.remove(k);
        }
        Mutation::Batch(b) => {
            for op in b.ops() {
                match op {
                    BatchOp::Put { key, value } => {
                        map.insert(key.clone(), value.clone());
                    }
                    BatchOp::Delete { key } => {
                        map.remove(key);
                    }
                    BatchOp::DeleteRange { start, end } => {
                        map.retain(|key, _| key < start || key >= end);
                    }
                }
            }
        }
    }
}

#[test]
fn test_lsm_crash_recovery_dst() {
    let seed = std::env::var("AXION_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(7003);
    let prefix = "lsm_dst";
    let mut env = SimEnv::new(seed, FaultConfig::default());
    let mut rng = DeterministicRng::new(seed ^ 0x0F5E_ED00);

    let mut store = LsmStore::open(&mut env, prefix).unwrap();
    let mut durable_oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut in_flight: Vec<Mutation> = Vec::new();
    let keys: Vec<Vec<u8>> = (0..32u8).map(|i| vec![b'k', i]).collect();
    let mut checkpoints = 0u64;

    let recover = |env: &mut SimEnv,
                   durable_oracle: &mut BTreeMap<Vec<u8>, Vec<u8>>,
                   in_flight: &mut Vec<Mutation>|
     -> LsmStore<SimEnv> {
        loop {
            env.crash();
            match LsmStore::open(env, prefix) {
                Ok(reopened) => {
                    let actual = reopened.scan(b"\x00", b"\xff").unwrap();
                    let mut matched = None;
                    for prefix_len in 0..=in_flight.len() {
                        let mut candidate = durable_oracle.clone();
                        for m in &in_flight[..prefix_len] {
                            apply_mutation(&mut candidate, m);
                        }
                        let expected: Vec<(Vec<u8>, Vec<u8>)> = candidate
                            .iter()
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect();
                        if actual == expected {
                            *durable_oracle = candidate;
                            matched = Some(prefix_len);
                            break;
                        }
                    }
                    assert!(
                        matched.is_some(),
                        "seed {seed}: recovered LSM state did not match a valid in-flight prefix"
                    );
                    in_flight.clear();
                    return reopened;
                }
                Err(IoError::Interrupted) => continue,
                Err(e) => panic!("seed {seed}: unexpected LSM recovery error: {e}"),
            }
        }
    };

    for _ in 0..1_500 {
        let roll = rng.gen_range(100);
        let key = &keys[rng.gen_range(keys.len() as u64) as usize];
        if roll < 35 {
            let mut val = vec![0u8; 1 + rng.gen_range(32) as usize];
            rng.fill_bytes(&mut val);
            match store.put(key, &val) {
                Ok(()) => in_flight.push(Mutation::Put(key.clone(), val)),
                Err(IoError::Interrupted) => {
                    in_flight.push(Mutation::Put(key.clone(), val));
                    store = recover(&mut env, &mut durable_oracle, &mut in_flight);
                }
                Err(e) => panic!("unexpected put error: {e}"),
            }
        } else if roll < 50 {
            match store.delete(key) {
                Ok(()) => in_flight.push(Mutation::Delete(key.clone())),
                Err(IoError::Interrupted) => {
                    in_flight.push(Mutation::Delete(key.clone()));
                    store = recover(&mut env, &mut durable_oracle, &mut in_flight);
                }
                Err(e) => panic!("unexpected delete error: {e}"),
            }
        } else if roll < 65 {
            let mut batch = WriteBatch::new();
            for _ in 0..(1 + rng.gen_range(4)) {
                let k = &keys[rng.gen_range(keys.len() as u64) as usize];
                if rng.gen_bool(7, 10) {
                    let mut val = vec![0u8; 1 + rng.gen_range(24) as usize];
                    rng.fill_bytes(&mut val);
                    batch.put(k.clone(), val);
                } else {
                    batch.delete(k.clone());
                }
            }
            match store.apply_batch(&batch) {
                Ok(()) => in_flight.push(Mutation::Batch(batch)),
                Err(IoError::Interrupted) => {
                    in_flight.push(Mutation::Batch(batch));
                    store = recover(&mut env, &mut durable_oracle, &mut in_flight);
                }
                Err(e) => panic!("unexpected batch error: {e}"),
            }
        } else if roll < 78 {
            match store.flush() {
                Ok(()) => {
                    for m in in_flight.drain(..) {
                        apply_mutation(&mut durable_oracle, &m);
                    }
                }
                Err(IoError::Interrupted) => {
                    store = recover(&mut env, &mut durable_oracle, &mut in_flight);
                }
                Err(e) => panic!("unexpected flush error: {e}"),
            }
        } else if roll < 92 {
            match store.checkpoint(&mut env) {
                Ok(_) => {
                    checkpoints += 1;
                    for m in in_flight.drain(..) {
                        apply_mutation(&mut durable_oracle, &m);
                    }
                }
                Err(IoError::Interrupted) => {
                    store = recover(&mut env, &mut durable_oracle, &mut in_flight);
                }
                Err(e) => panic!("unexpected checkpoint error: {e}"),
            }
        } else {
            store = recover(&mut env, &mut durable_oracle, &mut in_flight);
        }
    }

    if store.flush().is_ok() {
        for m in in_flight.drain(..) {
            apply_mutation(&mut durable_oracle, &m);
        }
    }
    let final_store = recover(&mut env, &mut durable_oracle, &mut in_flight);
    for key in &keys {
        assert_eq!(
            final_store.get(key).unwrap(),
            durable_oracle.get(key).cloned(),
            "seed {seed}: LSM mismatch for key {key:?}"
        );
    }
    assert!(checkpoints > 0, "seed {seed}: expected successful checkpoints");
}
