use axion_hal::{Environment, FaultConfig, IoError, SimEnv, StorageFile};

#[test]
fn test_out_of_order_dirty_writes_can_persist_older_over_newer() {
    let mut saw_older = false;
    let mut saw_newer = false;
    for seed in 1..64u64 {
        let faults = FaultConfig {
            torn_write_prob_pct: 0,
            out_of_order_dirty_prob_pct: 100,
            ..FaultConfig::lossless()
        };
        let mut env = SimEnv::new(seed, faults);
        let mut f = env.open_file("data").unwrap();
        f.write_all_at(0, b"AAAA").unwrap();
        f.write_all_at(0, b"BBBB").unwrap();
        drop(f);
        env.crash();
        let f = env.open_file("data").unwrap();
        let mut buf = [0u8; 4];
        f.read_exact_at(0, &mut buf).unwrap();
        assert_eq!(buf.len(), 4);
        assert!(env.out_of_order_ops_persisted() > 0);
        match &buf {
            b"AAAA" => saw_older = true,
            b"BBBB" => saw_newer = true,
            other => panic!("unexpected bytes {other:?}"),
        }
    }
    assert!(saw_older && saw_newer, "out-of-order replay should be nondeterministic across seeds");
}

#[test]
fn test_out_of_order_dirty_writes_persist_subset_with_holes() {
    let faults = FaultConfig {
        torn_write_prob_pct: 0,
        out_of_order_dirty_prob_pct: 50,
        ..FaultConfig::lossless()
    };
    let mut env = SimEnv::new(7, faults);
    let mut f = env.open_file("log").unwrap();
    for i in 0..24u8 {
        f.write_all_at(i as u64 * 8, &[i + 1; 8]).unwrap();
    }
    drop(f);
    env.crash();
    let f = env.open_file("log").unwrap();
    let len = f.len().unwrap() as usize;
    let mut buf = vec![0u8; len];
    f.read_exact_at(0, &mut buf).unwrap();
    let mut present = 0usize;
    let mut holes = 0usize;
    for i in 0..24usize {
        let start = i * 8;
        if start + 8 > buf.len() {
            holes += 1;
        } else if buf[start..start + 8] == [i as u8 + 1; 8] {
            present += 1;
        } else if buf[start..start + 8] == [0u8; 8] {
            holes += 1;
        } else {
            panic!("unexpected region {i}: {:?}", &buf[start..start + 8]);
        }
    }
    assert!(present > 0 && present < 24, "expected subset, present={present}");
    assert!(holes > 0, "expected holes from out-of-order durability");
    assert_eq!(env.out_of_order_ops_persisted() as usize, present);
}

#[test]
fn test_enospc_and_short_writes_inject_partial_progress() {
    let faults = FaultConfig {
        torn_write_prob_pct: 0,
        enospc_prob_pct: 100,
        ..FaultConfig::lossless()
    };
    let mut env = SimEnv::new(11, faults);
    let mut f = env.open_file("full").unwrap();
    let data = vec![0xAB; 64];
    let err = f.write_all_at(0, &data).unwrap_err();
    assert_eq!(err, IoError::NoSpace);
    assert!(env.enospc_errors_injected() > 0);
    let len = f.len().unwrap() as usize;
    assert!(len < data.len(), "ENOSPC should persist at most a partial prefix, got {len}");
    let mut buf = vec![0u8; len];
    f.read_exact_at(0, &mut buf).unwrap();
    assert!(buf.iter().all(|&b| b == 0xAB));

    let faults = FaultConfig {
        torn_write_prob_pct: 0,
        short_write_prob_pct: 100,
        ..FaultConfig::lossless()
    };
    let mut env = SimEnv::new(12, faults);
    let mut f = env.open_file("short").unwrap();
    let data = vec![0xCD; 64];
    f.write_all_at(0, &data).unwrap();
    assert!(env.short_writes_injected() > 0);
    let mut buf = vec![0u8; data.len()];
    f.read_exact_at(0, &mut buf).unwrap();
    assert_eq!(buf, data);
}

#[test]
fn test_partial_fsync_persists_subset_and_reports_interrupted() {
    let faults = FaultConfig {
        torn_write_prob_pct: 0,
        partial_sync_prob_pct: 100,
        ..FaultConfig::lossless()
    };
    let mut env = SimEnv::new(13, faults);
    let mut f = env.open_file("sync").unwrap();
    f.write_all_at(0, b"base").unwrap();
    loop {
        match f.sync_all() {
            Ok(()) => break,
            Err(IoError::Interrupted) => continue,
            Err(e) => panic!("unexpected sync error {e:?}"),
        }
    }
    assert!(env.partial_syncs_injected() > 0);
    f.write_all_at(4, b"more-data").unwrap();
    let err = f.sync_all().unwrap_err();
    assert_eq!(err, IoError::Interrupted);
    let durable_len = env.durable_len("sync").unwrap();
    assert!((4..=13).contains(&durable_len), "partial durable len {durable_len}");
    drop(f);
    env.crash();
    let f = env.open_file("sync").unwrap();
    assert_eq!(f.len().unwrap() as usize, durable_len);
    let mut buf = vec![0u8; durable_len];
    f.read_exact_at(0, &mut buf).unwrap();
    assert_eq!(&buf[..4], b"base");
}

#[test]
fn test_rename_failure_is_injected_without_mutating() {
    let faults = FaultConfig {
        torn_write_prob_pct: 0,
        rename_error_prob_pct: 100,
        ..FaultConfig::lossless()
    };
    let mut env = SimEnv::new(14, faults);
    let mut f = env.open_file("src").unwrap();
    f.write_all_at(0, b"x").unwrap();
    f.sync_all().unwrap();
    drop(f);
    assert_eq!(env.rename_file("src", "dst"), Err(IoError::Interrupted));
    assert!(env.file_exists("src"));
    assert!(!env.file_exists("dst"));
    assert!(env.rename_errors_injected() > 0);
}
