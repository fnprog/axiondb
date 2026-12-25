use axion_hal::{Environment, FaultConfig, SimEnv, StorageFile};
use axion_wal::{
    inspect_wal, run_wal_crash_simulation_with_options, Wal, FILE_HEADER_SIZE, HEADER_SIZE,
};

fn raw_bytes(env: &mut SimEnv, path: &str) -> Vec<u8> {
    let file = env.open_file(path).unwrap();
    let len = file.len().unwrap() as usize;
    let mut bytes = vec![0u8; len];
    if len > 0 {
        file.read_exact_at(0, &mut bytes).unwrap();
    }
    bytes
}

fn write_raw(env: &mut SimEnv, path: &str, bytes: &[u8]) {
    let mut file = env.open_file(path).unwrap();
    file.set_len(0).unwrap();
    if !bytes.is_empty() {
        file.write_all_at(0, bytes).unwrap();
    }
    file.sync_all().unwrap();
}

#[test]
fn wal_torn_headers_huge_lengths_and_crc_corruption_recover_prefix() {
    let mut env = SimEnv::new(1001, FaultConfig::lossless());
    let path = "corrupt.wal";
    {
        let (mut wal, _, _) = Wal::open(&mut env, path).unwrap();
        wal.append_and_sync(b"first").unwrap();
        wal.append_and_sync(b"second").unwrap();
        wal.append_and_sync(b"third").unwrap();
    }
    let good = raw_bytes(&mut env, path);
    let frame2 = FILE_HEADER_SIZE + HEADER_SIZE + 5;
    let frame3 = frame2 + HEADER_SIZE + 6;
    assert_eq!(good.len(), frame3 + HEADER_SIZE + 5);

    // Bit flips in the second frame (LSN, length, CRC, payload) recover the valid prefix.
    for offset in [
        frame2 + 4,               // second frame LSN
        frame2 + 12,              // second frame length
        frame2 + 16,              // second frame CRC
        frame2 + HEADER_SIZE + 1, // second frame payload
    ] {
        let mut bad = good.clone();
        bad[offset] ^= 0x04;
        write_raw(&mut env, path, &bad);
        let (wal, records, stats) = Wal::open(&mut env, path).unwrap_or_else(|err| {
            panic!("open failed for offset {offset}: {err}");
        });
        assert_eq!(records.len(), 1, "offset {offset}");
        assert_eq!(records[0].payload, b"first");
        assert_eq!(wal.next_lsn(), 2);
        assert!(stats.truncated_bytes > 0);
        assert!(stats.corruption_detected, "offset {offset}");
        let inspection = inspect_wal(&mut env, path, 1).unwrap();
        assert_eq!(inspection.records, 1);
        assert_eq!(inspection.last_lsn, Some(1));
        assert!(!inspection.corruption_detected);
    }

    // Torn headers at every partial length and a frame header whose length claims
    // 4 GiB recover the prefix, truncate the torn tail, and continue cleanly.
    for torn_len in [1usize, 3, 7, 11, 19] {
        let mut bad = good.clone();
        bad.truncate(frame2 + torn_len);
        write_raw(&mut env, path, &bad);
        let (wal, records, stats) = Wal::open(&mut env, path).unwrap();
        assert_eq!(records.len(), 1, "torn_len {torn_len}");
        assert_eq!(wal.next_lsn(), 2);
        assert!(stats.truncated_bytes > 0, "torn_len {torn_len}");
    }
    {
        let mut bad = good[..frame2 + HEADER_SIZE + 2].to_vec();
        bad[frame2 + 12..frame2 + 16].copy_from_slice(&u32::MAX.to_le_bytes());
        write_raw(&mut env, path, &bad);
        let (wal, records, stats) = Wal::open(&mut env, path).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(wal.next_lsn(), 2);
        assert!(stats.truncated_bytes > 0);
    }

    // After recovery appends continue from the next LSN.
    write_raw(&mut env, path, &good);
    let mut bad = good.clone();
    bad[frame2 + HEADER_SIZE + 3] ^= 1;
    write_raw(&mut env, path, &bad);
    let (mut wal, records, _) = Wal::open(&mut env, path).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(wal.append_and_sync(b"replacement").unwrap(), 2);
    drop(wal);
    let (_, records, stats) = Wal::open(&mut env, path).unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[1].lsn, 2);
    assert_eq!(records[1].payload, b"replacement");
    assert!(!stats.corruption_detected);
}

#[test]
fn wal_lsn_space_exhaustion_fails_cleanly() {
    let mut env = SimEnv::new(2002, FaultConfig::lossless());
    let err = Wal::open_from(&mut env, "max.wal", u64::MAX).unwrap_err();
    assert!(matches!(err, axion_hal::IoError::InvalidInput(_)), "{err:?}");

    let path = "nearmax.wal";
    let (mut wal, records, _) = Wal::open_from(&mut env, path, u64::MAX - 1).unwrap();
    assert!(records.is_empty());
    assert_eq!(wal.append_and_sync(b"last").unwrap(), u64::MAX - 1);
    let err = wal.append_and_sync(b"overflow").unwrap_err();
    assert!(matches!(err, axion_hal::IoError::InvalidInput(_)), "{err:?}");
    // Failed append left the existing record intact and readable.
    assert_eq!(wal.next_lsn(), u64::MAX);
    drop(wal);
    let (_, records, stats) = Wal::open_from(&mut env, path, u64::MAX - 1).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].lsn, u64::MAX - 1);
    assert_eq!(records[0].payload, b"last");
    assert!(!stats.corruption_detected);
}

#[test]
fn wal_crash_recovery_multi_seed_sweep() {
    for seed in 1..=24u64 {
        let report = run_wal_crash_simulation_with_options(seed.wrapping_mul(0x9E37_79B9), 400, Some(80));
        assert!(report.crashes > 0, "seed {seed}");
        assert!(report.appended_records > 0, "seed {seed}");
        assert_eq!(report.epochs >= 1, true);
    }
}
