use axion_hal::{DeterministicRng, Environment, FaultConfig, IoError, SimEnv, StorageFile};
use axion_wal::{Wal, WAL_FILE_MAGIC, WAL_FILE_VERSION, WAL_MAGIC};

#[test]
fn test_wal_decoder_fuzz_never_panics() {
    let mut env = SimEnv::new(9100, FaultConfig::lossless());
    let mut rng = DeterministicRng::new(0xF00D_0421);
    let path = "fuzz.wal";

    for case in 0..1_500u64 {
        env.reset_disk();
        let len = rng.gen_range(400) as usize;
        let mut bytes = vec![0u8; len];
        rng.fill_bytes(&mut bytes);

        if bytes.len() >= 8 {
            match case % 4 {
                0 => {}
                1 => {
                    bytes[0..4].copy_from_slice(&WAL_FILE_MAGIC.to_le_bytes());
                    bytes[4..8].copy_from_slice(&WAL_FILE_VERSION.to_le_bytes());
                }
                2 => {
                    bytes[0..4].copy_from_slice(&WAL_FILE_MAGIC.to_le_bytes());
                    bytes[4..8].copy_from_slice(&999u32.to_le_bytes());
                }
                _ => {
                    bytes[0..4].copy_from_slice(&WAL_FILE_MAGIC.to_le_bytes());
                    bytes[4..8].copy_from_slice(&WAL_FILE_VERSION.to_le_bytes());
                    if bytes.len() >= 28 {
                        bytes[8..12].copy_from_slice(&WAL_MAGIC.to_le_bytes());
                        bytes[12..20].copy_from_slice(&1u64.to_le_bytes());
                        let payload_len = (bytes.len() - 28).min(64) as u32;
                        bytes[20..24].copy_from_slice(&payload_len.to_le_bytes());
                    }
                }
            }
        }

        let mut file = env.open_file(path).unwrap();
        file.set_len(0).unwrap();
        if !bytes.is_empty() {
            file.write_all_at(0, &bytes).unwrap();
        }
        file.sync_all().unwrap();
        drop(file);

        let opened = if case % 2 == 0 {
            Wal::open(&mut env, path)
        } else {
            Wal::open_from_preserve_corruption(&mut env, path, 1)
        };
        match opened {
            Ok((wal, records, stats)) => {
                assert_eq!(records.len(), stats.recovered_records);
                for (idx, record) in records.iter().enumerate() {
                    assert_eq!(record.lsn, 1 + idx as u64);
                }
                assert!(wal.next_lsn() >= 1);
                assert_eq!(wal.next_lsn(), 1 + records.len() as u64);
            }
            Err(err) => {
                assert!(
                    matches!(err, IoError::InvalidInput(_)),
                    "unexpected fuzz error: {err:?}"
                );
            }
        }
    }
}
