use std::path::PathBuf;

use axion_hal::{Environment, FaultConfig, IoError, OsEnv, SimEnv, StorageFile};
use axion_wal::{
    run_wal_crash_simulation, run_wal_crash_simulation_with_options, Wal, HEADER_SIZE,
    WAL_FILE_MAGIC,
};

#[test]
fn test_dst_100k_crash_recovery() {
    let seed = std::env::var("AXION_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(42);

    let report = run_wal_crash_simulation(seed, 100_000);
    assert!(report.crashes > 0, "expected crashes during 100k DST");
    assert!(
        report.synced_records > 0,
        "expected synced records during 100k DST"
    );
    assert!(
        report.torn_writes_injected > 0,
        "expected torn writes during 100k DST"
    );
}

#[test]
fn test_dst_multi_seed_matrix() {
    let seeds = [
        1, 7, 42, 99, 1337, 2026, 99_991, 424_242, 777_777, 9_876_543,
    ];
    for seed in seeds {
        let report = run_wal_crash_simulation(seed, 5_000);
        assert!(report.crashes > 0, "seed {seed} had no crashes");
        assert!(
            report.synced_records > 0,
            "seed {seed} had no synced records"
        );
    }
}

#[test]
fn test_single_long_wal_recovery() {
    let report = run_wal_crash_simulation_with_options(20261211, 2_000, None);
    assert_eq!(report.epochs, 1);
    assert!(report.crashes > 0);
    assert!(report.synced_records > 0);
}

#[test]
fn test_bit_flip_detection() {
    let mut env = SimEnv::new(101, FaultConfig::lossless());
    let path = "bitflip.wal";
    let (mut wal, initial, _) = Wal::open(&mut env, path).unwrap();
    assert!(initial.is_empty());

    wal.append_and_sync(b"record-one").unwrap();
    let second_offset = wal.offset() as usize;
    wal.append_and_sync(b"record-two-payload").unwrap();
    wal.append_and_sync(b"record-three").unwrap();
    drop(wal);

    // Flip a bit inside the payload of record #2 (20-byte header + 3 bytes into payload).
    env.corrupt_byte(path, second_offset + 23).unwrap();

    let (mut wal, recovered, stats) = Wal::open(&mut env, path).unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].lsn, 1);
    assert_eq!(recovered[0].payload, b"record-one");
    assert!(stats.truncated_bytes > 0);
    assert!(stats.corruption_detected);
    assert_eq!(wal.next_lsn(), 2);

    // Subsequent appends continue cleanly from LSN 2.
    let lsn = wal.append_and_sync(b"new-record-two").unwrap();
    assert_eq!(lsn, 2);
}

#[test]
fn test_torn_partial_header_truncated() {
    let mut env = SimEnv::new(55, FaultConfig::lossless());
    let path = "torn.wal";
    let (mut wal, _, _) = Wal::open(&mut env, path).unwrap();
    wal.append_and_sync(b"alpha").unwrap();
    let end_first = wal.offset();
    drop(wal);

    // Manually write a 7-byte torn partial header directly to the file and sync.
    let mut raw = env.open_file(path).unwrap();
    raw.write_all_at(end_first, b"\x4c\x57\x58\x41\x02\x00\x00")
        .unwrap();
    raw.sync_all().unwrap();
    drop(raw);

    let (_wal, recovered, stats) = Wal::open(&mut env, path).unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].payload, b"alpha");
    assert_eq!(stats.truncated_bytes, 7);
}

#[test]
fn test_wal_rejects_unsupported_format_version_and_bad_magic() {
    let mut env = SimEnv::new(77, FaultConfig::lossless());

    {
        let mut file = env.open_file("bad_version.wal").unwrap();
        file.write_all_at(0, &WAL_FILE_MAGIC.to_le_bytes()).unwrap();
        file.write_all_at(4, &999u32.to_le_bytes()).unwrap();
        file.sync_all().unwrap();
    }
    let err = Wal::open(&mut env, "bad_version.wal").unwrap_err();
    assert!(matches!(err, IoError::InvalidInput(_)), "got {err:?}");

    {
        let mut file = env.open_file("bad_magic.wal").unwrap();
        file.write_all_at(0, &0xDEAD_BEEFu32.to_le_bytes()).unwrap();
        file.write_all_at(4, &1u32.to_le_bytes()).unwrap();
        file.sync_all().unwrap();
    }
    let err = Wal::open(&mut env, "bad_magic.wal").unwrap_err();
    assert!(matches!(err, IoError::InvalidInput(_)), "got {err:?}");
}

#[test]
fn test_wal_torn_file_header_is_reinitialized() {
    let mut env = SimEnv::new(78, FaultConfig::lossless());
    let path = "torn_header.wal";
    {
        let mut file = env.open_file(path).unwrap();
        file.write_all_at(0, b"AXW").unwrap();
        file.sync_all().unwrap();
    }
    let (mut wal, records, stats) = Wal::open(&mut env, path).unwrap();
    assert!(records.is_empty());
    assert_eq!(stats.truncated_bytes, 3);
    wal.append_and_sync(b"after-torn-header").unwrap();
    drop(wal);

    let (_, records, stats) = Wal::open(&mut env, path).unwrap();
    assert_eq!(stats.truncated_bytes, 0);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].lsn, 1);
    assert_eq!(records[0].payload, b"after-torn-header");
}

#[test]
fn test_wal_preserve_corruption_tail_until_repaired() {
    let mut env = SimEnv::new(606, FaultConfig::lossless());
    let path = "preserve.wal";

    let (mut wal, _, _) = Wal::open(&mut env, path).unwrap();
    wal.append_and_sync(b"good-entry").unwrap();
    let second_frame_start = wal.offset() as usize;
    wal.append_and_sync(b"corrupt-me").unwrap();
    drop(wal);

    env.corrupt_byte(path, second_frame_start + HEADER_SIZE + 3)
        .unwrap();
    let original_len = env.open_file(path).unwrap().len().unwrap();

    let (mut wal, records, stats) =
        Wal::open_from_preserve_corruption(&mut env, path, 1).unwrap();
    assert_eq!(records.len(), 1);
    assert!(stats.corruption_detected);
    assert!(wal.has_deferred_tail());
    // Opening must leave the corrupted tail in place until repair/discard.
    assert_eq!(env.open_file(path).unwrap().len().unwrap(), original_len);

    // Appending repaired records truncates the corrupt tail before writing.
    wal.append_and_sync(b"repaired-entry").unwrap();
    assert!(!wal.has_deferred_tail());
    drop(wal);

    let (_, recovered, stats) = Wal::open(&mut env, path).unwrap();
    assert_eq!(recovered.len(), 2);
    assert_eq!(recovered[0].payload, b"good-entry");
    assert_eq!(recovered[1].lsn, 2);
    assert_eq!(recovered[1].payload, b"repaired-entry");
    assert!(!stats.corruption_detected);
    assert_eq!(stats.truncated_bytes, 0);

    // Explicit discard also drops a preserved corrupt tail when no entries are appended.
    let (mut wal, _, _) = Wal::open(&mut env, "discard.wal").unwrap();
    wal.append_and_sync(b"only-good").unwrap();
    let second_start = wal.offset() as usize;
    wal.append_and_sync(b"bad-bytes").unwrap();
    drop(wal);
    env.corrupt_byte("discard.wal", second_start + HEADER_SIZE + 1)
        .unwrap();
    let (mut wal, records, stats) =
        Wal::open_from_preserve_corruption(&mut env, "discard.wal", 1).unwrap();
    assert_eq!(records.len(), 1);
    assert!(stats.corruption_detected);
    assert!(wal.has_deferred_tail());
    wal.discard_deferred_tail().unwrap();
    drop(wal);
    let (_, recovered, stats) = Wal::open(&mut env, "discard.wal").unwrap();
    assert_eq!(recovered.len(), 1);
    assert!(!stats.corruption_detected);
    assert_eq!(stats.truncated_bytes, 0);
}

#[test]
fn test_os_env_wal_roundtrip() {
    let dir: PathBuf =
        std::env::temp_dir().join(format!("axiondb_wal_os_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);

    {
        let mut env = OsEnv::new(dir.clone()).unwrap();
        let (mut wal, initial, _) = Wal::open(&mut env, "data.wal").unwrap();
        assert!(initial.is_empty());
        wal.append_and_sync(b"hello-disk").unwrap();
        wal.append_and_sync(b"second-entry").unwrap();
    }

    {
        let mut env = OsEnv::new(dir.clone()).unwrap();
        let (wal, recovered, stats) = Wal::open(&mut env, "data.wal").unwrap();
        assert_eq!(stats.truncated_bytes, 0);
        assert_eq!(recovered.len(), 2);
        assert_eq!(recovered[0].lsn, 1);
        assert_eq!(recovered[0].payload, b"hello-disk");
        assert_eq!(recovered[1].lsn, 2);
        assert_eq!(recovered[1].payload, b"second-entry");
        assert_eq!(wal.next_lsn(), 3);
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_truncate_after_persists_and_reuses_lsn() {
    let mut env = SimEnv::new(303, FaultConfig::lossless());
    let path = "trunc.wal";

    let (mut wal, _, _) = Wal::open(&mut env, path).unwrap();
    assert_eq!(wal.append_and_sync(b"e1").unwrap(), 1);
    assert_eq!(wal.append_and_sync(b"e2").unwrap(), 2);
    assert_eq!(wal.append_and_sync(b"e3").unwrap(), 3);
    assert_eq!(wal.append_and_sync(b"e4").unwrap(), 4);

    wal.truncate_after(2).unwrap();
    assert_eq!(wal.last_lsn(), 2);
    assert_eq!(wal.next_lsn(), 3);

    // Reopen and verify only LSNs 1..=2 remain, then append LSN 3 cleanly.
    drop(wal);
    let (mut wal, recovered, stats) = Wal::open(&mut env, path).unwrap();
    assert_eq!(stats.truncated_bytes, 0);
    assert_eq!(recovered.len(), 2);
    assert_eq!(recovered[0].payload, b"e1");
    assert_eq!(recovered[1].payload, b"e2");

    assert_eq!(wal.append_and_sync(b"e3-new").unwrap(), 3);
    drop(wal);

    let (_, recovered2, _) = Wal::open(&mut env, path).unwrap();
    assert_eq!(recovered2.len(), 3);
    assert_eq!(recovered2[2].lsn, 3);
    assert_eq!(recovered2[2].payload, b"e3-new");
}
