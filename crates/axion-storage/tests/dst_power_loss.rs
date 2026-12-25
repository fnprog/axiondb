use std::collections::BTreeMap;

use axion_hal::{DeterministicRng, Environment, FaultConfig, IoError, SimEnv, StorageFile};
use axion_storage::{
    repair_lsm_store, verify_lsm_store, CompactionStrategy, LsmConfig, LsmStore, RepairOptions,
    StorageEngine, SyncPolicy, WriteBatch,
};

fn harsh_power_loss_faults() -> FaultConfig {
    FaultConfig {
        torn_write_prob_pct: 40,
        write_error_prob_pct: 6,
        sync_error_prob_pct: 8,
        corrupt_torn_tail_prob_pct: 35,
        out_of_order_dirty_prob_pct: 50,
        enospc_prob_pct: 4,
        short_write_prob_pct: 4,
        partial_sync_prob_pct: 8,
        rename_error_prob_pct: 4,
    }
}

fn open_retry(env: &mut SimEnv, prefix: &str, config: LsmConfig) -> LsmStore<SimEnv> {
    let mut last = None;
    for _ in 0..200 {
        match LsmStore::open_with_config(env, prefix, config) {
            Ok(store) => return store,
            Err(IoError::Interrupted) | Err(IoError::NoSpace) => {
                last = Some("transient open error");
                continue;
            }
            Err(err) => panic!("unexpected open error: {err}"),
        }
    }
    panic!("open did not recover after retries: {:?}", last);
}

fn scan_all(store: &LsmStore<SimEnv>) -> Vec<(Vec<u8>, Vec<u8>)> {
    store.scan(b"", b"\xff").unwrap()
}

#[derive(Clone, Debug)]
enum Mutation {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
    Batch(Vec<(Vec<u8>, Vec<u8>)>),
}

fn apply_mutation(map: &mut BTreeMap<Vec<u8>, Vec<u8>>, m: &Mutation) {
    match m {
        Mutation::Put(k, v) => { map.insert(k.clone(), v.clone()); }
        Mutation::Delete(k) => { map.remove(k); }
        Mutation::Batch(ops) => {
            for (k, v) in ops { map.insert(k.clone(), v.clone()); }
        }
    }
}

fn expected_vec(map: &BTreeMap<Vec<u8>, Vec<u8>>) -> Vec<(Vec<u8>, Vec<u8>)> {
    map.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}

fn crash_repair_reopen(env: &mut SimEnv, prefix: &str, config: LsmConfig) -> LsmStore<SimEnv> {
    env.crash();
    let _ = verify_lsm_store(env, prefix).unwrap();
    let mut repair = None;
    for _ in 0..100 {
        match repair_lsm_store(env, prefix, RepairOptions { salvage_corrupt_ssts: false, remove_orphans: true }) {
            Ok(r) => { repair = Some(r); break; }
            Err(IoError::Interrupted) | Err(IoError::NoSpace) => continue,
            Err(err) => panic!("unexpected repair error: {err}"),
        }
    }
    let repair = repair.expect("repair did not succeed after transient retries");
    assert!(repair.remaining_issues.is_empty(), "repair left issues: {:?}", repair.remaining_issues);
    assert!(repair.dropped_corrupt_ssts.is_empty(), "repair dropped committed SSTs: {:?}", repair.dropped_corrupt_ssts);
    open_retry(env, prefix, config)
}

fn random_mutation(rng: &mut DeterministicRng, id: u64, value_bytes: usize) -> Mutation {
    let key = format!("k:{:03}", rng.gen_range(32)).into_bytes();
    match rng.gen_range(10) {
        0 => Mutation::Delete(key),
        1 | 2 => {
            let mut ops = Vec::new();
            for j in 0..3u64 {
                let k = format!("k:{:03}", rng.gen_range(32)).into_bytes();
                let mut v = format!("b{id}-{j}-").into_bytes();
                v.resize(value_bytes, b'v');
                ops.push((k, v));
            }
            Mutation::Batch(ops)
        }
        _ => {
            let mut value = format!("v{id}-").into_bytes();
            value.resize(value_bytes, b'x');
            Mutation::Put(key, value)
        }
    }
}

fn apply_to_store(store: &mut LsmStore<SimEnv>, m: &Mutation) -> Result<(), IoError> {
    match m {
        Mutation::Put(k, v) => store.put(k, v),
        Mutation::Delete(k) => store.delete(k),
        Mutation::Batch(ops) => {
            let mut batch = WriteBatch::with_capacity(ops.len());
            for (k, v) in ops { batch.put(k.clone(), v.clone()); }
            store.apply_batch(&batch)
        }
    }
}

fn always_config() -> LsmConfig {
    LsmConfig {
        compaction: CompactionStrategy::SizeTiered { max_tables: 3 },
        sync_policy: SyncPolicy::Always,
        manifest_backup: true,
        ..LsmConfig::default()
    }
}

fn onflush_config() -> LsmConfig {
    LsmConfig {
        compaction: CompactionStrategy::SizeTiered { max_tables: 3 },
        sync_policy: SyncPolicy::OnFlush,
        manifest_backup: true,
        ..LsmConfig::default()
    }
}

fn base_seed() -> u64 {
    std::env::var("AXION_SEED").ok().and_then(|s| s.parse::<u64>().ok()).unwrap_or(9600)
}

#[test]
fn test_lsm_always_multiseed_no_loss_no_uncommitted_leak() {
    let base = base_seed();
    for seed_off in 0..8u64 {
        let seed = base + seed_off;
        let prefix = "always_power";
        let config = always_config();
        let mut env = SimEnv::new(seed, harsh_power_loss_faults());
        let mut rng = DeterministicRng::new(seed ^ 0xA11A_75);
        let mut store = open_retry(&mut env, prefix, config);
        let mut oracle = BTreeMap::new();
        let mut next_id = 0u64;

        for step in 0..140u64 {
            let m = random_mutation(&mut rng, next_id, 24);
            next_id += 1;
            match apply_to_store(&mut store, &m) {
                Ok(()) => apply_mutation(&mut oracle, &m),
                Err(IoError::Interrupted) | Err(IoError::NoSpace) => {}
                Err(err) => panic!("seed {seed}: unexpected mutation error: {err}"),
            }
            if step % 17 == 16 {
                match store.checkpoint(&mut env) {
                    Ok(_) => {}
                    Err(IoError::Interrupted) | Err(IoError::NoSpace) => {}
                    Err(err) => panic!("seed {seed}: unexpected checkpoint error: {err}"),
                }
            }
            if step % 29 == 28 {
                drop(store);
                store = crash_repair_reopen(&mut env, prefix, config);
                assert_eq!(scan_all(&store), expected_vec(&oracle),
                    "seed {seed}: committed data mismatch after crash at step {step}");
            }
        }
        drop(store);
        store = crash_repair_reopen(&mut env, prefix, config);
        assert_eq!(scan_all(&store), expected_vec(&oracle), "seed {seed}: final mismatch");
    }
}

#[test]
fn test_lsm_onflush_multiseed_committed_prefix_and_flushed_durability() {
    let base = base_seed();
    for seed_off in 0..8u64 {
        let seed = base + 100 + seed_off;
        let prefix = "onflush_power";
        let config = onflush_config();
        let mut env = SimEnv::new(seed, harsh_power_loss_faults());
        let mut rng = DeterministicRng::new(seed ^ 0x0F1F_5000);
        let mut store = open_retry(&mut env, prefix, config);
        let mut base_map = BTreeMap::new();
        let mut unsynced: Vec<Mutation> = Vec::new();
        let mut next_id = 0u64;

        for step in 0..120u64 {
            let m = random_mutation(&mut rng, next_id, 24);
            next_id += 1;
            match apply_to_store(&mut store, &m) {
                Ok(()) => unsynced.push(m),
                Err(IoError::Interrupted) | Err(IoError::NoSpace) => {}
                Err(err) => panic!("seed {seed}: unexpected mutation error: {err}"),
            }
            if step % 23 == 22 {
                let mut attempts = 0;
                loop {
                    match store.flush() {
                        Ok(()) => {
                            for m in unsynced.drain(..) { apply_mutation(&mut base_map, &m); }
                            break;
                        }
                        Err(IoError::Interrupted) => {
                            attempts += 1;
                            assert!(attempts < 100);
                            continue;
                        }
                        Err(IoError::NoSpace) => break,
                        Err(err) => panic!("seed {seed}: flush error {err}"),
                    }
                }
            }
            if step % 31 == 30 {
                match store.checkpoint(&mut env) {
                    Ok(_) => {
                        for m in unsynced.drain(..) { apply_mutation(&mut base_map, &m); }
                    }
                    Err(IoError::Interrupted) | Err(IoError::NoSpace) => {}
                    Err(err) => panic!("seed {seed}: checkpoint error {err}"),
                }
            }
            if step % 27 == 26 {
                drop(store);
                store = crash_repair_reopen(&mut env, prefix, config);
                let actual = scan_all(&store);
                let mut matched = None;
                for prefix_len in 0..=unsynced.len() {
                    let mut candidate = base_map.clone();
                    for m in &unsynced[..prefix_len] { apply_mutation(&mut candidate, m); }
                    if actual == expected_vec(&candidate) { matched = Some(prefix_len); break; }
                }
                let prefix_len = matched.unwrap_or_else(|| {
                    panic!("seed {seed} step {step}: recovered state is not a valid prefix of acknowledged mutations")
                });
                for m in unsynced.drain(..prefix_len) { apply_mutation(&mut base_map, &m); }
                unsynced.clear();
            }
        }
        let mut attempts = 0;
        loop {
            match store.flush() {
                Ok(()) => {
                    for m in unsynced.drain(..) { apply_mutation(&mut base_map, &m); }
                    break;
                }
                Err(IoError::Interrupted) => {
                    attempts += 1;
                    assert!(attempts < 200);
                }
                Err(IoError::NoSpace) => {
                    let mut attempts = 0;
                    loop {
                        match store.checkpoint(&mut env) {
                            Ok(_) => {
                                for m in unsynced.drain(..) { apply_mutation(&mut base_map, &m); }
                                break;
                            }
                            Err(IoError::Interrupted) => {
                                attempts += 1;
                                assert!(attempts < 200);
                            }
                            Err(IoError::NoSpace) => break,
                            Err(err) => panic!("seed {seed}: checkpoint error {err}"),
                        }
                    }
                    break;
                }
                Err(err) => panic!("seed {seed}: flush error {err}"),
            }
        }
        drop(store);
        store = crash_repair_reopen(&mut env, prefix, config);
        let actual = scan_all(&store);
        let mut matched = None;
        for prefix_len in 0..=unsynced.len() {
            let mut candidate = base_map.clone();
            for m in &unsynced[..prefix_len] { apply_mutation(&mut candidate, m); }
            if actual == expected_vec(&candidate) { matched = Some(prefix_len); break; }
        }
        assert!(matched.is_some(), "seed {seed}: final OnFlush state mismatch (base+prefix not matched)");
    }
}

#[test]
fn test_lsm_checkpoint_retry_after_stale_tmp_sst_does_not_corrupt() {
    let mut env = SimEnv::new(9701, FaultConfig::lossless());
    let prefix = "stale_tmp";
    let config = LsmConfig {
        compaction: CompactionStrategy::SizeTiered { max_tables: 4 },
        sync_policy: SyncPolicy::Always,
        ..LsmConfig::default()
    };
    let mut store = LsmStore::open_with_config(&mut env, prefix, config).unwrap();
    for i in 0..4u32 {
        store.put(format!("k:{i:02}").as_bytes(), format!("v{i}").as_bytes()).unwrap();
    }
    let tmp = format!("{prefix}.sst.{:016x}.tmp", 1u64);
    {
        let mut f = env.open_file(&tmp).unwrap();
        f.write_all_at(0, &vec![0xAA; 8192]).unwrap();
        f.sync_all().unwrap();
    }
    store.checkpoint(&mut env).unwrap();
    let reopened = LsmStore::open_with_config(&mut env, prefix, config).unwrap();
    assert_eq!(reopened.get(b"k:00").unwrap(), Some(b"v0".to_vec()));
    assert_eq!(reopened.scan(b"", b"\xff").unwrap().len(), 4);
}

#[test]
fn test_lsm_compaction_retry_after_stale_tmp_sst_does_not_corrupt() {
    let mut env = SimEnv::new(9702, FaultConfig::lossless());
    let prefix = "stale_compact_tmp";
    let config = LsmConfig {
        compaction: CompactionStrategy::SizeTiered { max_tables: 2 },
        sync_policy: SyncPolicy::Always,
        ..LsmConfig::default()
    };
    let mut store = LsmStore::open_with_config(&mut env, prefix, config).unwrap();
    for round in 0..3u64 {
        for i in 0..2u64 {
            let id = (round * 2 + i) as u32;
            store.put(format!("k:{id:02}").as_bytes(), format!("value-{id}").as_bytes()).unwrap();
        }
        if round < 2 { store.checkpoint(&mut env).unwrap(); }
    }
    let tmp = format!("{prefix}.sst.{:016x}.tmp", 5u64);
    {
        let mut f = env.open_file(&tmp).unwrap();
        f.write_all_at(0, &vec![0xBB; 16384]).unwrap();
        f.sync_all().unwrap();
    }
    store.checkpoint(&mut env).unwrap();
    let reopened = LsmStore::open_with_config(&mut env, prefix, config).unwrap();
    assert_eq!(reopened.scan(b"", b"\xff").unwrap().len(), 6);
    assert_eq!(reopened.get(b"k:05").unwrap(), Some(b"value-5".to_vec()));
}
