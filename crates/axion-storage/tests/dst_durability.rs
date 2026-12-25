use std::collections::BTreeMap;

use axion_hal::{Environment, FaultConfig, SimEnv, StorageFile};
use axion_storage::{
    repair_lsm_store, repair_row_store, repair_store, verify_lsm_store, verify_row_store,
    verify_store, CompactionStrategy, LsmConfig, LsmStore, RepairOptions, RowStore, StorageEngine,
    SyncPolicy,
};

fn scan_all(store: &impl StorageEngine) -> Vec<(Vec<u8>, Vec<u8>)> {
    store.scan(b"", b"\xff").unwrap()
}

fn run_strategy_case(strategy: CompactionStrategy, prefix: &str) {
    let mut env = SimEnv::new(8100, FaultConfig::lossless());
    let config = LsmConfig {
        compaction: strategy,
        ..LsmConfig::default()
    };
    let mut store = LsmStore::open_with_config(&mut env, prefix, config).unwrap();
    let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut max_active = 0usize;

    for round in 0..12u32 {
        for i in 0..24u32 {
            let key = format!("k:{:03}", (round as usize * 5 + i as usize * 3) % 60).into_bytes();
            if (round + i) % 4 == 0 {
                store.delete(&key).unwrap();
                oracle.remove(&key);
            } else {
                let value = format!("r{round}-i{i}").into_bytes();
                store.put(&key, &value).unwrap();
                oracle.insert(key, value);
            }
        }
        store.checkpoint(&mut env).unwrap();
        max_active = max_active.max(store.active_sstable_count());
        if round % 3 == 0 {
            let expected: Vec<_> = oracle
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            assert_eq!(
                store.scan(b"", b"\xff").unwrap(),
                expected,
                "{prefix} round {round} scan mismatch"
            );
        }
    }

    // Explicit tombstone sweep followed by another checkpoint.
    for i in (0..60u32).step_by(7) {
        let key = format!("k:{i:03}").into_bytes();
        store.delete(&key).unwrap();
        oracle.remove(&key);
    }
    store.checkpoint(&mut env).unwrap();
    let expected: Vec<_> = oracle.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    assert_eq!(store.scan(b"", b"\xff").unwrap(), expected, "{prefix} final");
    for (key, value) in &oracle {
        assert_eq!(store.get(key).unwrap().as_ref(), Some(value), "{prefix}");
    }
    for i in 0..60u32 {
        let key = format!("k:{i:03}").into_bytes();
        if !oracle.contains_key(&key) {
            assert_eq!(store.get(&key).unwrap(), None, "{prefix} deleted key {i}");
        }
    }
    drop(store);
    env.crash();
    let reopened = LsmStore::open_with_config(&mut env, prefix, config).unwrap();
    assert_eq!(
        reopened.scan(b"", b"\xff").unwrap(),
        expected,
        "{prefix} reopened scan"
    );
    for (key, value) in &oracle {
        assert_eq!(reopened.get(key).unwrap().as_ref(), Some(value));
    }
    for i in 0..60u32 {
        let key = format!("k:{i:03}").into_bytes();
        if !oracle.contains_key(&key) {
            assert_eq!(reopened.get(&key).unwrap(), None, "{prefix} reopened deleted key {i}");
        }
    }
    assert!(max_active >= 1, "{prefix} expected active SSTs");
    // Leveled output splitting should keep multiple disjoint base SSTs alive.
    if matches!(strategy, CompactionStrategy::Leveled { .. }) {
        assert!(
            max_active > 2,
            "{prefix} expected split leveled outputs, max_active={max_active}"
        );
    }
}

#[test]
fn test_compaction_strategies_preserve_data_and_tombstones_across_reopen() {
    run_strategy_case(
        CompactionStrategy::SizeTiered { max_tables: 3 },
        "lsm_size_tiered",
    );
    run_strategy_case(
        CompactionStrategy::Leveled {
            l0_max_tables: 1,
            base_max_tables: 1,
            target_sst_bytes: 256,
        },
        "lsm_leveled",
    );
    run_strategy_case(
        CompactionStrategy::Incremental {
            max_tables: 3,
            merge_tables: 2,
        },
        "lsm_incremental",
    );
}

#[test]
fn test_lsm_verify_detects_corrupt_sst_footer_and_salvages() {
    let mut env = SimEnv::new(8201, FaultConfig::lossless());
    let prefix = "lsm_verify_sst";
    let config = LsmConfig {
        compaction: CompactionStrategy::SizeTiered { max_tables: 10 },
        ..LsmConfig::default()
    };
    {
        let mut store = LsmStore::open_with_config(&mut env, prefix, config).unwrap();
        for i in 0..40u32 {
            store
                .put(format!("a:{i:03}").as_bytes(), format!("va{i}").as_bytes())
                .unwrap();
        }
        store.checkpoint(&mut env).unwrap();
        for i in 0..40u32 {
            store
                .put(format!("b:{i:03}").as_bytes(), format!("vb{i}").as_bytes())
                .unwrap();
        }
        store.checkpoint(&mut env).unwrap();
        assert_eq!(store.active_sstable_count(), 2);
    }
    let report = verify_lsm_store(&mut env, prefix).unwrap();
    assert!(report.is_ok(), "clean store reported {:?}", report.issues);

    let sst1 = format!("{prefix}.sst.{:016x}", 1u64);
    env.corrupt_byte(&sst1, 8 + 10).unwrap();
    let report = verify_lsm_store(&mut env, prefix).unwrap();
    assert!(!report.is_ok());
    assert!(report
        .issues
        .iter()
        .any(|issue| issue.kind == "sst_corrupt" && issue.file == sst1));

    let err = repair_lsm_store(&mut env, prefix, RepairOptions::default()).unwrap_err();
    assert!(err.to_string().contains("corrupt"), "got {err:?}");

    let repaired = repair_lsm_store(
        &mut env,
        prefix,
        RepairOptions {
            salvage_corrupt_ssts: true,
            remove_orphans: true,
        },
    )
    .unwrap();
    assert_eq!(repaired.dropped_corrupt_ssts, vec![1]);
    assert!(repaired.remaining_issues.is_empty(), "{:?}", repaired.remaining_issues);
    assert!(env.file_exists(&sst1) == false);

    let reopened = LsmStore::open_with_config(&mut env, prefix, config).unwrap();
    assert_eq!(reopened.get(b"a:000").unwrap(), None);
    assert_eq!(reopened.get(b"b:000").unwrap(), Some(b"vb0".to_vec()));

    // Footer CRC corruption on another single-table store.
    let footer_prefix = "lsm_verify_footer";
    {
        let mut store = LsmStore::open(&mut env, footer_prefix).unwrap();
        store.put(b"k", b"v").unwrap();
        store.checkpoint(&mut env).unwrap();
    }
    let sst_path = format!("{footer_prefix}.sst.{:016x}", 1u64);
    let len = env.open_file(&sst_path).unwrap().len().unwrap() as usize;
    env.corrupt_byte(&sst_path, len - 1).unwrap();
    let report = verify_lsm_store(&mut env, footer_prefix).unwrap();
    assert!(report
        .issues
        .iter()
        .any(|issue| issue.kind == "sst_corrupt"
            && issue.detail.contains("footer CRC32C mismatch")));
}

#[test]
fn test_lsm_verify_detects_corrupt_manifest_and_requires_clear_error() {
    let mut env = SimEnv::new(8202, FaultConfig::lossless());
    let prefix = "lsm_verify_manifest";
    {
        let mut store = LsmStore::open(&mut env, prefix).unwrap();
        store.put(b"k", b"v").unwrap();
        store.checkpoint(&mut env).unwrap();
    }
    let manifest = format!("{prefix}.manifest");
    env.corrupt_byte(&manifest, 10).unwrap();
    let report = verify_lsm_store(&mut env, prefix).unwrap();
    assert!(report
        .issues
        .iter()
        .any(|issue| issue.kind == "manifest_corrupt"));
    let err = repair_lsm_store(&mut env, prefix, RepairOptions::default()).unwrap_err();
    assert!(err.to_string().contains("unrecoverable"), "got {err:?}");
}

#[test]
fn test_lsm_manifest_backup_fallback_repairs_corrupt_manifest() {
    let mut env = SimEnv::new(8203, FaultConfig::lossless());
    let prefix = "lsm_backup";
    let config = LsmConfig {
        compaction: CompactionStrategy::SizeTiered { max_tables: 10 },
        manifest_backup: true,
        ..LsmConfig::default()
    };
    {
        let mut store = LsmStore::open_with_config(&mut env, prefix, config).unwrap();
        for i in 0..20u32 {
            store
                .put(format!("a:{i:02}").as_bytes(), format!("va{i}").as_bytes())
                .unwrap();
        }
        store.checkpoint(&mut env).unwrap();
        for i in 0..20u32 {
            store
                .put(format!("b:{i:02}").as_bytes(), format!("vb{i}").as_bytes())
                .unwrap();
        }
        store.checkpoint(&mut env).unwrap();
    }
    assert!(env.file_exists(&format!("{prefix}.manifest.bak")));
    assert!(verify_lsm_store(&mut env, prefix).unwrap().is_ok());

    let manifest = format!("{prefix}.manifest");
    env.corrupt_byte(&manifest, 12).unwrap();
    let report = verify_lsm_store(&mut env, prefix).unwrap();
    assert!(report
        .issues
        .iter()
        .any(|issue| issue.kind == "manifest_corrupt"));

    let repaired = repair_lsm_store(
        &mut env,
        prefix,
        RepairOptions {
            salvage_corrupt_ssts: false,
            remove_orphans: true,
        },
    )
    .unwrap();
    assert!(repaired.manifest_recovered_from_backup);
    assert!(repaired.remaining_issues.is_empty(), "{:?}", repaired.remaining_issues);

    let reopened = LsmStore::open_with_config(&mut env, prefix, config).unwrap();
    for i in 0..20u32 {
        assert_eq!(
            reopened.get(format!("a:{i:02}").as_bytes()).unwrap(),
            Some(format!("va{i}").into_bytes())
        );
        assert_eq!(
            reopened.get(format!("b:{i:02}").as_bytes()).unwrap(),
            Some(format!("vb{i}").into_bytes())
        );
    }
}

#[test]
fn test_lsm_verify_and_repair_wal_torn_tail() {
    let mut env = SimEnv::new(8204, FaultConfig::lossless());
    let prefix = "lsm_wal_tail";
    {
        let mut store = LsmStore::open(&mut env, prefix).unwrap();
        for i in 0..5u32 {
            store
                .put(format!("k:{i}").as_bytes(), format!("v{i}").as_bytes())
                .unwrap();
        }
        store.flush().unwrap();
    }
    let wal = format!("{prefix}.wal.{:016x}", 1u64);
    let mut file = env.open_file(&wal).unwrap();
    let len = file.len().unwrap();
    file.write_all_at(len, b"\xde\xad\xbe").unwrap();
    file.sync_all().unwrap();
    drop(file);
    let len_before = env.open_file(&wal).unwrap().len().unwrap();

    let report = verify_lsm_store(&mut env, prefix).unwrap();
    assert!(report
        .issues
        .iter()
        .any(|issue| issue.kind == "wal_torn_tail" && issue.file == wal));
    assert_eq!(
        env.open_file(&wal).unwrap().len().unwrap(),
        len_before,
        "verify must not mutate the WAL"
    );

    let repaired = repair_lsm_store(&mut env, prefix, RepairOptions::default()).unwrap();
    assert!(repaired.truncated_wal_bytes >= 3);
    assert!(repaired.remaining_issues.is_empty(), "{:?}", repaired.remaining_issues);
    let reopened = LsmStore::open(&mut env, prefix).unwrap();
    for i in 0..5u32 {
        assert_eq!(
            reopened.get(format!("k:{i}").as_bytes()).unwrap(),
            Some(format!("v{i}").into_bytes())
        );
    }
}

#[test]
fn test_lsm_verify_and_repair_wal_corrupt_crc() {
    let mut env = SimEnv::new(8205, FaultConfig::lossless());
    let prefix = "lsm_wal_crc";
    {
        let mut store = LsmStore::open(&mut env, prefix).unwrap();
        for i in 0..5u32 {
            store
                .put(format!("k:{i}").as_bytes(), format!("v{i}").as_bytes())
                .unwrap();
        }
        store.flush().unwrap();
    }
    let wal = format!("{prefix}.wal.{:016x}", 1u64);
    // Flip a byte in the third frame's payload (frame headers are 20 bytes, file header 8).
    env.corrupt_byte(&wal, 8 + 2 * (20 + 14) + 20 + 2).unwrap();
    let report = verify_lsm_store(&mut env, prefix).unwrap();
    assert!(report
        .issues
        .iter()
        .any(|issue| issue.kind == "wal_corrupt" && issue.file == wal));
    let repaired = repair_lsm_store(&mut env, prefix, RepairOptions::default()).unwrap();
    assert!(repaired.wal_corruption_detected);
    assert!(repaired.truncated_wal_bytes > 0);
    assert!(repaired.remaining_issues.is_empty(), "{:?}", repaired.remaining_issues);
    let reopened = LsmStore::open(&mut env, prefix).unwrap();
    assert_eq!(reopened.get(b"k:0").unwrap(), Some(b"v0".to_vec()));
}

#[test]
fn test_row_store_verify_and_repair_snapshot_manifest_and_wal() {
    let mut env = SimEnv::new(8301, FaultConfig::lossless());
    let prefix = "row_verify";
    {
        let mut store = RowStore::open(&mut env, prefix).unwrap();
        store.put(b"a", b"1").unwrap();
        store.put(b"b", b"2").unwrap();
        store.flush().unwrap();
        store.checkpoint(&mut env).unwrap();
        store.put(b"c", b"3").unwrap();
        store.flush().unwrap();
    }
    let report = verify_row_store(&mut env, prefix).unwrap();
    assert!(report.is_ok(), "clean row store issues {:?}", report.issues);
    assert!(report.checked_snapshots >= 1);

    // Snapshot corruption is detected and cannot be silently salvaged.
    let snap = format!("{prefix}.snap.{:016x}", 2u64);
    env.corrupt_byte(&snap, 30).unwrap();
    let report = verify_row_store(&mut env, prefix).unwrap();
    assert!(report
        .issues
        .iter()
        .any(|issue| issue.kind == "snapshot_corrupt"));
    let err = repair_row_store(&mut env, prefix, RepairOptions::default()).unwrap_err();
    assert!(err.to_string().contains("snapshot"), "got {err:?}");

    // A second store checks WAL torn tail repair; a third checks manifest corruption.
    let prefix2 = "row_verify2";
    {
        let mut store = RowStore::open(&mut env, prefix2).unwrap();
        store.put(b"k", b"v").unwrap();
        store.flush().unwrap();
    }
    let wal = format!("{prefix2}.wal.{:016x}", 1u64);
    let mut file = env.open_file(&wal).unwrap();
    let len = file.len().unwrap();
    file.write_all_at(len, b"partial").unwrap();
    file.sync_all().unwrap();
    drop(file);
    let report = verify_row_store(&mut env, prefix2).unwrap();
    assert!(report
        .issues
        .iter()
        .any(|issue| issue.kind == "wal_torn_tail"));
    let repaired = repair_row_store(&mut env, prefix2, RepairOptions::default()).unwrap();
    assert_eq!(repaired.truncated_wal_bytes, 7);
    assert!(repaired.remaining_issues.is_empty(), "{:?}", repaired.remaining_issues);
    let reopened = RowStore::open(&mut env, prefix2).unwrap();
    assert_eq!(reopened.get(b"k").unwrap(), Some(b"v".to_vec()));

    let prefix3 = "row_verify3";
    {
        let mut store = RowStore::open(&mut env, prefix3).unwrap();
        store.put(b"k", b"v").unwrap();
        store.flush().unwrap();
        store.checkpoint(&mut env).unwrap();
    }
    let manifest = format!("{prefix3}.manifest");
    env.corrupt_byte(&manifest, 8).unwrap();
    let report = verify_row_store(&mut env, prefix3).unwrap();
    assert!(report
        .issues
        .iter()
        .any(|issue| issue.kind == "manifest_corrupt"));
    let err = repair_row_store(&mut env, prefix3, RepairOptions::default()).unwrap_err();
    assert!(err.to_string().contains("manifest"), "got {err:?}");
}

#[test]
fn test_verify_store_autodetects_lsm_and_row_store() {
    let mut env = SimEnv::new(8302, FaultConfig::lossless());
    {
        let mut lsm = LsmStore::open(&mut env, "auto_lsm").unwrap();
        lsm.put(b"k", b"v").unwrap();
        lsm.checkpoint(&mut env).unwrap();
        let mut _row = RowStore::open(&mut env, "auto_row").unwrap();
        _row.put(b"k", b"v").unwrap();
        _row.flush().unwrap();
        _row.checkpoint(&mut env).unwrap();
    }
    assert!(verify_store(&mut env, "auto_lsm").unwrap().is_ok());
    assert!(verify_store(&mut env, "auto_row").unwrap().is_ok());
    let report = repair_store(&mut env, "auto_lsm", RepairOptions::default()).unwrap();
    assert!(report.remaining_issues.is_empty());
}

#[test]
fn test_sync_policies_and_unflushed_loss_preserve_defaults() {
    // Default OnFlush: unflushed records are lost on crash (legacy behavior).
    let mut env = SimEnv::new(8401, FaultConfig::lossless());
    {
        let mut store = LsmStore::open(&mut env, "sync_default").unwrap();
        store.put(b"lost", b"v").unwrap();
        // no flush
    }
    env.crash();
    let reopened = LsmStore::open(&mut env, "sync_default").unwrap();
    assert_eq!(reopened.get(b"lost").unwrap(), None);

    // Always: a successful put is durable without an explicit flush.
    let mut env = SimEnv::new(8402, FaultConfig::lossless());
    let config_always = LsmConfig {
        sync_policy: SyncPolicy::Always,
        ..LsmConfig::default()
    };
    {
        let mut store = LsmStore::open_with_config(&mut env, "sync_always", config_always).unwrap();
        for i in 0..10u32 {
            store
                .put(format!("k:{i}").as_bytes(), format!("v{i}").as_bytes())
                .unwrap();
        }
    }
    env.crash();
    let reopened = LsmStore::open_with_config(&mut env, "sync_always", config_always).unwrap();
    for i in 0..10u32 {
        assert_eq!(
            reopened.get(format!("k:{i}").as_bytes()).unwrap(),
            Some(format!("v{i}").into_bytes())
        );
    }

    // EveryN(3): only frames at the sync boundary survive a crash.
    let mut env = SimEnv::new(8403, FaultConfig::lossless());
    let config_every = LsmConfig {
        sync_policy: SyncPolicy::EveryN { frames: 3 },
        ..LsmConfig::default()
    };
    {
        let mut store =
            LsmStore::open_with_config(&mut env, "sync_every", config_every).unwrap();
        let before = env.sync_all_count();
        store.put(b"f1", b"1").unwrap();
        store.put(b"f2", b"2").unwrap();
        assert_eq!(env.sync_all_count(), before, "no sync before frame 3");
        store.put(b"f3", b"3").unwrap();
        assert_eq!(env.sync_all_count(), before + 1, "sync at frame 3");
        store.put(b"f4", b"4").unwrap();
    }
    env.crash();
    let reopened = LsmStore::open_with_config(&mut env, "sync_every", config_every).unwrap();
    assert_eq!(reopened.get(b"f1").unwrap(), Some(b"1".to_vec()));
    assert_eq!(reopened.get(b"f2").unwrap(), Some(b"2".to_vec()));
    assert_eq!(reopened.get(b"f3").unwrap(), Some(b"3".to_vec()));
    assert_eq!(reopened.get(b"f4").unwrap(), None);
}

#[test]
fn test_lsm_crash_with_torn_tail_recovers_valid_prefix() {
    let seed = std::env::var("AXION_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(8501);
    let prefix = "lsm_torn_tail";
    let faults = FaultConfig {
        torn_write_prob_pct: 100,
        write_error_prob_pct: 0,
        sync_error_prob_pct: 0,
        corrupt_torn_tail_prob_pct: 100,
        ..FaultConfig::lossless()
    };
    let mut env = SimEnv::new(seed, faults);
    let mut store = LsmStore::open(&mut env, prefix).unwrap();
    store.put(b"durable", b"yes").unwrap();
    store.flush().unwrap();
    for i in 0..12u8 {
        store.put(&[b'u', i], &[i; 16]).unwrap();
    }
    drop(store);
    env.crash();

    let reopened = LsmStore::open(&mut env, prefix).unwrap();
    assert_eq!(reopened.get(b"durable").unwrap(), Some(b"yes".to_vec()));
    // Recovered unsynced tail must be a valid prefix of the written puts.
    for i in 0..12u8 {
        let got = reopened.get(&[b'u', i]).unwrap();
        if got.is_none() {
            for j in i + 1..12u8 {
                assert_eq!(reopened.get(&[b'u', j]).unwrap(), None, "seed {seed}");
            }
            break;
        }
        assert_eq!(got, Some(vec![i; 16]));
    }
    // The recovered store must remain writable and readable after torn tail cleanup.
    reopened_put_and_verify(reopened, &mut env, prefix);
}

fn reopened_put_and_verify(mut store: LsmStore<SimEnv>, env: &mut SimEnv, prefix: &str) {
    store.put(b"after", b"ok").unwrap();
    store.flush().unwrap();
    let reopened = LsmStore::open(env, prefix).unwrap();
    assert_eq!(reopened.get(b"after").unwrap(), Some(b"ok".to_vec()));
    let scan = scan_all(&reopened);
    assert!(scan.iter().any(|(k, v)| k == b"durable" && v == b"yes"));
}
