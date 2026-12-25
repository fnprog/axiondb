use axion_hal::{Environment, FaultConfig, SimEnv, StorageFile};
use axion_storage::{
    repair_lsm_store, verify_lsm_store, LsmStore, RepairOptions, StorageEngine,
};

#[test]
fn test_repair_wal_only_store_with_failed_first_checkpoint_orphan_sst() {
    let mut env = SimEnv::new(9703, FaultConfig::lossless());
    let prefix = "implicit_repair";
    {
        let mut store = LsmStore::open(&mut env, prefix).unwrap();
        store.put(b"k1", b"v1").unwrap();
        store.flush().unwrap();
        let orphan = format!("{prefix}.sst.{:016x}", 1u64);
        let mut f = env.open_file(&orphan).unwrap();
        f.write_all_at(0, b"orphan-sst-bytes").unwrap();
        f.sync_all().unwrap();
    }
    let report = verify_lsm_store(&mut env, prefix).unwrap();
    assert!(!report.is_ok());

    let repaired = repair_lsm_store(&mut env, prefix, RepairOptions::default()).unwrap();
    assert_eq!(repaired.truncated_wal_bytes, 0);
    let repaired_orphans = repair_lsm_store(
        &mut env,
        prefix,
        RepairOptions {
            salvage_corrupt_ssts: false,
            remove_orphans: true,
        },
    )
    .unwrap();
    assert!(repaired_orphans.remaining_issues.is_empty(), "{:?}", repaired_orphans.remaining_issues);
    assert!(verify_lsm_store(&mut env, prefix).unwrap().is_ok());

    let reopened = LsmStore::open(&mut env, prefix).unwrap();
    assert_eq!(reopened.get(b"k1").unwrap(), Some(b"v1".to_vec()));
}
