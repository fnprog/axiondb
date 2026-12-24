use std::collections::BTreeMap;

use axion_hal::{DeterministicRng, Environment, FaultConfig, IoError, SimEnv, StorageFile};
use axion_storage::{
    repair_row_store, verify_row_store, BatchOp, LsmStore, RepairOptions, RowStore, StorageEngine,
    WriteBatch,
};

#[derive(Clone)]
enum Mutation {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
    Batch(WriteBatch),
}

fn apply_mutation(map: &mut BTreeMap<Vec<u8>, Vec<u8>>, mutation: &Mutation) {
    match mutation {
        Mutation::Put(k, v) => {
            map.insert(k.clone(), v.clone());
        }
        Mutation::Delete(k) => {
            map.remove(k);
        }
        Mutation::Batch(batch) => {
            for op in batch.ops() {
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

fn key_for(i: u8) -> Vec<u8> {
    format!("k:{i:02}").into_bytes()
}

fn random_batch(rng: &mut DeterministicRng, key_count: u8) -> WriteBatch {
    let mut batch = WriteBatch::new();
    let ops = 1 + rng.gen_range(4) as usize;
    for _ in 0..ops {
        let roll = rng.gen_range(100);
        if roll < 45 {
            let mut key = key_for(rng.gen_range(key_count as u64) as u8);
            if rng.gen_bool(1, 3) {
                key.push(b':');
                key.extend_from_slice(&(rng.gen_range(1000) as u16).to_le_bytes());
            }
            let mut value = vec![0u8; 1 + rng.gen_range(24) as usize];
            rng.fill_bytes(&mut value);
            batch.put(key, value);
        } else if roll < 75 {
            batch.delete(key_for(rng.gen_range(key_count as u64) as u8));
        } else {
            let a = rng.gen_range(key_count as u64) as u8;
            let b = rng.gen_range(key_count as u64 + 1) as u8;
            let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
            batch.delete_range(key_for(lo), key_for(hi));
        }
    }
    batch
}

#[test]
fn test_row_store_range_delete_dst_crash_checkpoint_verify() {
    let seed = std::env::var("AXION_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(33_001);
    let prefix = "range_dst";
    let mut env = SimEnv::new(seed, FaultConfig::default());
    let mut rng = DeterministicRng::new(seed ^ 0x51A7_E123);
    let mut store = RowStore::open(&mut env, prefix).unwrap();
    let mut durable: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut in_flight: Vec<Mutation> = Vec::new();

    let recover = |env: &mut SimEnv,
                   durable: &mut BTreeMap<Vec<u8>, Vec<u8>>,
                   in_flight: &mut Vec<Mutation>|
     -> RowStore<SimEnv> {
        loop {
            env.crash();
            match RowStore::open(env, prefix) {
                Ok(reopened) => {
                    let actual = reopened.scan(b"k:", b"\xff").unwrap();
                    let mut matched = false;
                    for prefix_len in 0..=in_flight.len() {
                        let mut candidate = durable.clone();
                        for m in &in_flight[..prefix_len] {
                            apply_mutation(&mut candidate, m);
                        }
                        let expected: Vec<_> = candidate
                            .iter()
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect();
                        if actual == expected {
                            *durable = candidate;
                            matched = true;
                            break;
                        }
                    }
                    assert!(matched, "seed {seed}: recovered range-delete state is not a valid prefix");
                    in_flight.clear();
                    return reopened;
                }
                Err(IoError::Interrupted) => continue,
                Err(err) => panic!("seed {seed}: unexpected recovery error: {err}"),
            }
        }
    };

    for i in 0..24u8 {
        let key = key_for(i);
        let val = format!("seed-v{i:02}").into_bytes();
        match store.put(&key, &val) {
            Ok(()) => in_flight.push(Mutation::Put(key, val)),
            Err(IoError::Interrupted) => {
                in_flight.push(Mutation::Put(key, val));
                store = recover(&mut env, &mut durable, &mut in_flight);
            }
            Err(err) => panic!("unexpected init put error: {err}"),
        }
    }
    match store.flush() {
        Ok(()) => {
            for m in in_flight.drain(..) {
                apply_mutation(&mut durable, &m);
            }
        }
        Err(IoError::Interrupted) => {
            store = recover(&mut env, &mut durable, &mut in_flight);
        }
        Err(err) => panic!("unexpected init flush error: {err}"),
    }

    for _ in 0..1_200 {
        let roll = rng.gen_range(100);
        if roll < 30 {
            let key = key_for(rng.gen_range(24) as u8);
            let mut val = vec![0u8; 1 + rng.gen_range(20) as usize];
            rng.fill_bytes(&mut val);
            match store.put(&key, &val) {
                Ok(()) => in_flight.push(Mutation::Put(key, val)),
                Err(IoError::Interrupted) => {
                    in_flight.push(Mutation::Put(key, val));
                    store = recover(&mut env, &mut durable, &mut in_flight);
                }
                Err(err) => panic!("unexpected put error: {err}"),
            }
        } else if roll < 45 {
            let key = key_for(rng.gen_range(24) as u8);
            match store.delete(&key) {
                Ok(()) => in_flight.push(Mutation::Delete(key)),
                Err(IoError::Interrupted) => {
                    in_flight.push(Mutation::Delete(key));
                    store = recover(&mut env, &mut durable, &mut in_flight);
                }
                Err(err) => panic!("unexpected delete error: {err}"),
            }
        } else if roll < 75 {
            let batch = random_batch(&mut rng, 24);
            match store.apply_batch(&batch) {
                Ok(()) => in_flight.push(Mutation::Batch(batch)),
                Err(IoError::Interrupted) => {
                    in_flight.push(Mutation::Batch(batch));
                    store = recover(&mut env, &mut durable, &mut in_flight);
                }
                Err(err) => panic!("unexpected batch error: {err}"),
            }
        } else if roll < 88 {
            match store.flush() {
                Ok(()) => {
                    for m in in_flight.drain(..) {
                        apply_mutation(&mut durable, &m);
                    }
                }
                Err(IoError::Interrupted) => {
                    store = recover(&mut env, &mut durable, &mut in_flight);
                }
                Err(err) => panic!("unexpected flush error: {err}"),
            }
        } else if roll < 95 {
            match store.checkpoint(&mut env) {
                Ok(_) => {
                    for m in in_flight.drain(..) {
                        apply_mutation(&mut durable, &m);
                    }
                }
                Err(IoError::Interrupted) => {
                    store = recover(&mut env, &mut durable, &mut in_flight);
                }
                Err(err) => panic!("unexpected checkpoint error: {err}"),
            }
        } else {
            store = recover(&mut env, &mut durable, &mut in_flight);
        }
    }

    if store.flush().is_ok() {
        for m in in_flight.drain(..) {
            apply_mutation(&mut durable, &m);
        }
    }
    let final_store = recover(&mut env, &mut durable, &mut in_flight);
    let expected: Vec<_> = durable
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(final_store.scan(b"k:", b"\xff").unwrap(), expected);
    assert_eq!(
        final_store
            .iter_prefix(b"k:")
            .collect::<Result<Vec<_>, _>>()
            .unwrap(),
        expected
    );
}

#[test]
fn test_verify_repair_row_store_range_delete_wal_and_snapshot() {
    let prefix = "range_verify";
    let mut env = SimEnv::new(33_002, FaultConfig::lossless());
    {
        let mut store = RowStore::open(&mut env, prefix).unwrap();
        store.put(b"a", b"1").unwrap();
        store.put(b"b", b"2").unwrap();
        store.put(b"c", b"3").unwrap();
        let mut batch = WriteBatch::new();
        batch.delete_range(b"b", b"d");
        store.apply_batch(&batch).unwrap();
        store.flush().unwrap();
    }
    let report = verify_row_store(&mut env, prefix).unwrap();
    assert!(report.is_ok(), "{:?}", report.issues);

    let wal = format!("{prefix}.wal.{:016x}", 1u64);
    let mut file = env.open_file(&wal).unwrap();
    let len = file.len().unwrap();
    file.write_all_at(len, b"torn-range-tail").unwrap();
    file.sync_all().unwrap();
    drop(file);
    let report = verify_row_store(&mut env, prefix).unwrap();
    assert!(report
        .issues
        .iter()
        .any(|issue| issue.kind == "wal_torn_tail"));
    let repaired = repair_row_store(&mut env, prefix, RepairOptions::default()).unwrap();
    assert_eq!(repaired.truncated_wal_bytes, 15);
    assert!(repaired.remaining_issues.is_empty(), "{:?}", repaired.remaining_issues);
    let mut reopened = RowStore::open(&mut env, prefix).unwrap();
    assert_eq!(reopened.get(b"a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(reopened.get(b"b").unwrap(), None);
    assert_eq!(reopened.get(b"c").unwrap(), None);

    let stats = reopened.checkpoint(&mut env).unwrap();
    assert!(verify_row_store(&mut env, prefix).unwrap().is_ok());
    let snap = format!("{prefix}.snap.{:016x}", stats.checkpoint_lsn);
    drop(reopened);
    env.corrupt_byte(&snap, 30).unwrap();
    let report = verify_row_store(&mut env, prefix).unwrap();
    assert!(report
        .issues
        .iter()
        .any(|issue| issue.kind == "snapshot_corrupt"));
    let err = repair_row_store(&mut env, prefix, RepairOptions::default()).unwrap_err();
    assert!(err.to_string().contains("snapshot"), "got {err:?}");
}

#[test]
fn test_lsm_range_delete_crash_recovery_dst() {
    let seed = 33_003u64;
    let prefix = "lsm_range_dst";
    let mut env = SimEnv::new(seed, FaultConfig::default());
    let mut rng = DeterministicRng::new(seed ^ 0x1A2B_3C4D);
    let mut store = LsmStore::open(&mut env, prefix).unwrap();
    let mut durable: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut in_flight: Vec<Mutation> = Vec::new();

    let recover = |env: &mut SimEnv,
                   durable: &mut BTreeMap<Vec<u8>, Vec<u8>>,
                   in_flight: &mut Vec<Mutation>|
     -> LsmStore<SimEnv> {
        loop {
            env.crash();
            match LsmStore::open(env, prefix) {
                Ok(reopened) => {
                    let actual = reopened.scan(b"k:", b"\xff").unwrap();
                    let mut matched = false;
                    for prefix_len in 0..=in_flight.len() {
                        let mut candidate = durable.clone();
                        for m in &in_flight[..prefix_len] {
                            apply_mutation(&mut candidate, m);
                        }
                        let expected: Vec<_> = candidate
                            .iter()
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect();
                        if actual == expected {
                            *durable = candidate;
                            matched = true;
                            break;
                        }
                    }
                    assert!(matched, "seed {seed}: recovered range-delete LSM state is not a valid prefix");
                    in_flight.clear();
                    return reopened;
                }
                Err(IoError::Interrupted) => continue,
                Err(err) => panic!("seed {seed}: unexpected LSM recovery error: {err}"),
            }
        }
    };

    for i in 0..16u8 {
        let key = key_for(i);
        let val = format!("lsm-v{i:02}").into_bytes();
        match store.put(&key, &val) {
            Ok(()) => in_flight.push(Mutation::Put(key, val)),
            Err(IoError::Interrupted) => {
                in_flight.push(Mutation::Put(key, val));
                store = recover(&mut env, &mut durable, &mut in_flight);
            }
            Err(err) => panic!("unexpected init LSM put error: {err}"),
        }
    }
    match store.checkpoint(&mut env) {
        Ok(_) => {
            for m in in_flight.drain(..) {
                apply_mutation(&mut durable, &m);
            }
        }
        Err(IoError::Interrupted) => {
            store = recover(&mut env, &mut durable, &mut in_flight);
        }
        Err(err) => panic!("unexpected checkpoint error: {err}"),
    }

    for _ in 0..500 {
        let roll = rng.gen_range(100);
        if roll < 30 {
            let batch = random_batch(&mut rng, 16);
            match store.apply_batch(&batch) {
                Ok(()) => in_flight.push(Mutation::Batch(batch)),
                Err(IoError::Interrupted) => {
                    in_flight.push(Mutation::Batch(batch));
                    store = recover(&mut env, &mut durable, &mut in_flight);
                }
                Err(err) => panic!("unexpected LSM batch error: {err}"),
            }
        } else if roll < 45 {
            let key = key_for(rng.gen_range(16) as u8);
            let val = format!("v{}", rng.gen_range(999)).into_bytes();
            match store.put(&key, &val) {
                Ok(()) => in_flight.push(Mutation::Put(key, val)),
                Err(IoError::Interrupted) => {
                    in_flight.push(Mutation::Put(key, val));
                    store = recover(&mut env, &mut durable, &mut in_flight);
                }
                Err(err) => panic!("unexpected LSM put error: {err}"),
            }
        } else if roll < 60 {
            match store.flush() {
                Ok(()) => {
                    for m in in_flight.drain(..) {
                        apply_mutation(&mut durable, &m);
                    }
                }
                Err(IoError::Interrupted) => {
                    store = recover(&mut env, &mut durable, &mut in_flight);
                }
                Err(err) => panic!("unexpected LSM flush error: {err}"),
            }
        } else if roll < 84 {
            match store.checkpoint(&mut env) {
                Ok(_) => {
                    for m in in_flight.drain(..) {
                        apply_mutation(&mut durable, &m);
                    }
                }
                Err(IoError::Interrupted) => {
                    store = recover(&mut env, &mut durable, &mut in_flight);
                }
                Err(err) => panic!("unexpected LSM checkpoint error: {err}"),
            }
        } else {
            store = recover(&mut env, &mut durable, &mut in_flight);
        }
    }

    if store.flush().is_ok() {
        for m in in_flight.drain(..) {
            apply_mutation(&mut durable, &m);
        }
    }
    let final_store = recover(&mut env, &mut durable, &mut in_flight);
    let expected: Vec<_> = durable
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(final_store.scan(b"k:", b"\xff").unwrap(), expected);
}
