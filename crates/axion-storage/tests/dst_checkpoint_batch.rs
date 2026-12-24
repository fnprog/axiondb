use std::collections::BTreeMap;
use std::path::PathBuf;

use axion_hal::{DeterministicRng, Environment, FaultConfig, IoError, OsEnv, SimEnv};
use axion_storage::{BatchOp, RowStore, StorageEngine, WriteBatch};

fn acct_key(id: usize) -> Vec<u8> {
    format!("acct:{id:02}").into_bytes()
}

fn decode_u64(bytes: &[u8]) -> u64 {
    assert_eq!(bytes.len(), 8, "expected 8-byte u64 balance");
    u64::from_le_bytes(bytes.try_into().unwrap())
}

#[test]
fn test_write_batch_conservation_under_crashes() {
    let seed = 77_001u64;
    let prefix = "ledger";
    let num_accounts = 10usize;
    let initial_balance = 1_000u64;
    let expected_total = (num_accounts as u64) * initial_balance;

    let mut env = SimEnv::new(seed, FaultConfig::default());
    let mut rng = DeterministicRng::new(seed ^ 0xA11CE);

    let mut store = RowStore::open(&mut env, prefix).unwrap();
    let mut init_batch = WriteBatch::new();
    for i in 0..num_accounts {
        init_batch.put(acct_key(i), initial_balance.to_le_bytes());
    }
    // Initialize with lossless setup retries in case of injected I/O error.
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
            "balance conservation violated! expected {expected_total}, got {total}"
        );
    };

    let recover = |env: &mut SimEnv| -> RowStore<SimEnv> {
        loop {
            env.crash();
            match RowStore::open(env, prefix) {
                Ok(reopened) => {
                    verify_conservation(&reopened);
                    return reopened;
                }
                Err(IoError::Interrupted) => continue,
                Err(e) => panic!("unexpected recovery error: {e}"),
            }
        }
    };

    let mut transfers = 0u64;
    let mut checkpoints = 0u64;

    for _ in 0..2_500 {
        let roll = rng.gen_range(100);
        if roll < 65 {
            let src = rng.gen_range(num_accounts as u64) as usize;
            let mut dst = rng.gen_range((num_accounts - 1) as u64) as usize;
            if dst >= src {
                dst += 1;
            }
            let src_bal = decode_u64(&store.get(&acct_key(src)).unwrap().unwrap());
            let dst_bal = decode_u64(&store.get(&acct_key(dst)).unwrap().unwrap());
            if src_bal > 0 {
                let amount = 1 + rng.gen_range(src_bal);
                let mut batch = WriteBatch::new();
                batch.put(acct_key(src), (src_bal - amount).to_le_bytes());
                batch.put(acct_key(dst), (dst_bal + amount).to_le_bytes());

                match store.apply_batch(&batch) {
                    Ok(()) => transfers += 1,
                    Err(IoError::Interrupted) => store = recover(&mut env),
                    Err(e) => panic!("unexpected batch error: {e}"),
                }
            }
        } else if roll < 82 {
            match store.flush() {
                Ok(()) => {}
                Err(IoError::Interrupted) => store = recover(&mut env),
                Err(e) => panic!("unexpected flush error: {e}"),
            }
        } else if roll < 92 {
            match store.checkpoint(&mut env) {
                Ok(_) => checkpoints += 1,
                Err(IoError::Interrupted) => store = recover(&mut env),
                Err(e) => panic!("unexpected checkpoint error: {e}"),
            }
        } else {
            store = recover(&mut env);
        }
    }

    let final_store = recover(&mut env);
    verify_conservation(&final_store);
    assert!(transfers > 0);
    assert!(checkpoints > 0);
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
fn test_checkpoint_and_wal_rotation_dst() {
    let seed = std::env::var("AXION_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(2026_1211);
    let prefix = "ckpt_dst";
    let mut env = SimEnv::new(seed, FaultConfig::default());
    let mut rng = DeterministicRng::new(seed ^ 0xCAFE_BABE);

    let mut store = RowStore::open(&mut env, prefix).unwrap();
    let mut durable_oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut in_flight: Vec<Mutation> = Vec::new();

    let keys: Vec<Vec<u8>> = (0..40u8).map(|i| vec![b'k', i]).collect();
    let mut checkpoints = 0u64;
    let mut max_wal_gen = store.wal_generation();

    let recover = |env: &mut SimEnv,
                   durable_oracle: &mut BTreeMap<Vec<u8>, Vec<u8>>,
                   in_flight: &mut Vec<Mutation>|
     -> RowStore<SimEnv> {
        loop {
            env.crash();
            match RowStore::open(env, prefix) {
                Ok(reopened) => {
                    let actual = reopened.scan(b"\x00", b"\xff").unwrap();
                    let mut matched_prefix = None;
                    for prefix_len in 0..=in_flight.len() {
                        let mut candidate = durable_oracle.clone();
                        for m in &in_flight[..prefix_len] {
                            apply_mutation(&mut candidate, m);
                        }
                        let expected: Vec<(Vec<u8>, Vec<u8>)> =
                            candidate.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                        if actual == expected {
                            *durable_oracle = candidate;
                            matched_prefix = Some(prefix_len);
                            break;
                        }
                    }

                    assert!(
                        matched_prefix.is_some(),
                        "seed {seed}: recovered RowStore state mismatched all valid in-flight prefixes"
                    );
                    in_flight.clear();
                    return reopened;
                }
                Err(IoError::Interrupted) => continue,
                Err(e) => panic!("seed {seed}: unexpected recovery error: {e}"),
            }
        }
    };

    for _ in 0..4_000 {
        let roll = rng.gen_range(100);
        let key = &keys[rng.gen_range(keys.len() as u64) as usize];

        if roll < 38 {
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
        } else if roll < 52 {
            match store.delete(key) {
                Ok(()) => in_flight.push(Mutation::Delete(key.clone())),
                Err(IoError::Interrupted) => {
                    in_flight.push(Mutation::Delete(key.clone()));
                    store = recover(&mut env, &mut durable_oracle, &mut in_flight);
                }
                Err(e) => panic!("unexpected delete error: {e}"),
            }
        } else if roll < 68 {
            let mut batch = WriteBatch::new();
            let count = 1 + rng.gen_range(4) as usize;
            for _ in 0..count {
                let k = &keys[rng.gen_range(keys.len() as u64) as usize];
                if rng.gen_bool(7, 10) {
                    let mut val = vec![0u8; 1 + rng.gen_range(20) as usize];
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
        } else if roll < 80 {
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
                Ok(stats) => {
                    for m in in_flight.drain(..) {
                        apply_mutation(&mut durable_oracle, &m);
                    }
                    checkpoints += 1;
                    max_wal_gen = max_wal_gen.max(stats.wal_generation);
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

    let final_store = recover(&mut env, &mut durable_oracle, &mut in_flight);
    for k in &keys {
        assert_eq!(final_store.get(k).unwrap(), durable_oracle.get(k).cloned());
    }
    assert!(checkpoints > 0, "expected at least one checkpoint");
    assert!(max_wal_gen > 1, "expected WAL generation to rotate");
}

#[test]
fn test_os_env_checkpoint_and_batch_roundtrip() {
    let dir: PathBuf = std::env::temp_dir().join(format!(
        "axiondb_storage_os_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);

    {
        let mut env = OsEnv::new(dir.clone()).unwrap();
        let mut store = RowStore::open(&mut env, "db").unwrap();

        let mut b1 = WriteBatch::new();
        b1.put(b"user:1", b"alice");
        b1.put(b"user:2", b"bob");
        b1.put(b"user:3", b"carol");
        store.apply_batch(&b1).unwrap();

        let stats = store.checkpoint(&mut env).unwrap();
        assert_eq!(stats.checkpoint_lsn, 1);
        assert_eq!(stats.wal_generation, 2);
        assert_eq!(stats.entries_written, 3);

        // Old WAL segment should have been cleaned up cleanly even on Windows.
        assert!(!env.file_exists("db.wal.0000000000000001"));
        assert!(env.file_exists("db.wal.0000000000000002"));
        assert!(env.file_exists("db.snap.0000000000000001"));
        assert!(env.file_exists("db.manifest"));

        store.put(b"user:4", b"dave").unwrap();
        store.delete(b"user:2").unwrap();
        store.flush().unwrap();
    }

    {
        let mut env = OsEnv::new(dir.clone()).unwrap();
        let store = RowStore::open(&mut env, "db").unwrap();
        assert_eq!(store.checkpoint_lsn(), 1);
        assert_eq!(store.wal_generation(), 2);
        assert_eq!(store.get(b"user:1").unwrap(), Some(b"alice".to_vec()));
        assert_eq!(store.get(b"user:2").unwrap(), None);
        assert_eq!(store.get(b"user:3").unwrap(), Some(b"carol".to_vec()));
        assert_eq!(store.get(b"user:4").unwrap(), Some(b"dave".to_vec()));
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_pitr_read_only_and_restore() {
    let mut env = SimEnv::new(888, FaultConfig::lossless());
    let prefix = "pitr";
    let mut store = RowStore::open(&mut env, prefix).unwrap();

    store.put(b"a", b"1").unwrap(); // LSN 1
    store.put(b"b", b"2").unwrap(); // LSN 2
    store.checkpoint(&mut env).unwrap(); // checkpoint at LSN 2

    store.put(b"a", b"1-v2").unwrap(); // LSN 3
    store.delete(b"b").unwrap(); // LSN 4
    store.put(b"c", b"3").unwrap(); // LSN 5
    store.flush().unwrap();
    drop(store);

    // Read-only PITR at LSN 3 sees a="1-v2", b="2", no c; without mutating LSN 4..=5 on disk.
    let ro_3 = RowStore::read_only_at_lsn(&mut env, prefix, 3).unwrap();
    assert_eq!(ro_3.get(b"a".as_slice()), Some(&b"1-v2".to_vec()));
    assert_eq!(ro_3.get(b"b".as_slice()), Some(&b"2".to_vec()));
    assert_eq!(ro_3.get(b"c".as_slice()), None);

    // Target before checkpoint_lsn is rejected.
    assert!(RowStore::read_only_at_lsn(&mut env, prefix, 1).is_err());

    // Normal open still sees LSN 5.
    let store_full = RowStore::open(&mut env, prefix).unwrap();
    assert_eq!(store_full.latest_lsn(), 5);
    assert_eq!(store_full.get(b"c").unwrap(), Some(b"3".to_vec()));
    drop(store_full);

    // Destructive PITR restore to LSN 3 truncates LSN 4..=5 cleanly and continues from LSN 4.
    let mut restored = RowStore::open_at_lsn(&mut env, prefix, 3).unwrap();
    assert_eq!(restored.latest_lsn(), 3);
    assert_eq!(restored.get(b"a").unwrap(), Some(b"1-v2".to_vec()));
    assert_eq!(restored.get(b"b").unwrap(), Some(b"2".to_vec()));
    assert_eq!(restored.get(b"c").unwrap(), None);

    restored.put(b"d", b"4").unwrap();
    restored.flush().unwrap();
    assert_eq!(restored.latest_lsn(), 4);
    drop(restored);

    let reopened = RowStore::open(&mut env, prefix).unwrap();
    assert_eq!(reopened.latest_lsn(), 4);
    assert_eq!(reopened.get(b"c").unwrap(), None);
    assert_eq!(reopened.get(b"d").unwrap(), Some(b"4".to_vec()));
}
