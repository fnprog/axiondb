use axion_hal::{crc32c, Environment, FaultConfig, IoError, SimEnv, StorageFile};
use axion_wal::{
    inspect_wal, Wal, FILE_HEADER_SIZE, WAL_FILE_MAGIC, WAL_FILE_VERSION, WAL_MAGIC,
};

fn legacy_file() -> Vec<u8> {
    // Explicit WAL file header and framing for format version 1.
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&WAL_FILE_MAGIC.to_le_bytes());
    bytes.extend_from_slice(&WAL_FILE_VERSION.to_le_bytes());
    let payloads: [&[u8]; 2] = [
        &[0x01, 1, 0, 0, 0, 1, 0, 0, 0, b'k', b'v'],
        &[0x02, 1, 0, 0, 0, b'k'],
    ];
    for (idx, payload) in payloads.iter().enumerate() {
        let lsn = idx as u64 + 1;
        let mut frame = Vec::new();
        frame.extend_from_slice(&WAL_MAGIC.to_le_bytes());
        frame.extend_from_slice(&lsn.to_le_bytes());
        frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        let crc = crc32c(&{
            let mut crc_input = frame.clone();
            crc_input.extend_from_slice(payload);
            crc_input
        });
        frame.extend_from_slice(&crc.to_le_bytes());
        frame.extend_from_slice(payload);
        bytes.extend_from_slice(&frame);
    }
    bytes
}

#[test]
fn test_wal_format_version_one_legacy_frames_and_new_payload_tag_recover() {
    assert_eq!(WAL_FILE_VERSION, 1);
    let mut env = SimEnv::new(35001, FaultConfig::lossless());
    let path = "compat.wal";
    let legacy = legacy_file();
    let mut file = env.open_file(path).unwrap();
    file.write_all_at(0, &legacy).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let (mut wal, records, stats) = Wal::open(&mut env, path).unwrap();
    assert_eq!(stats.recovered_records, 2);
    assert!(!stats.corruption_detected);
    assert_eq!(stats.truncated_bytes, 0);
    assert_eq!(records[0].lsn, 1);
    assert_eq!(records[0].payload[0], 0x01);
    assert_eq!(records[1].lsn, 2);
    assert_eq!(records[1].payload[0], 0x02);

    let new_range_payload = {
        let start = b"a";
        let end = b"b";
        let mut payload = vec![0x04];
        payload.extend_from_slice(&(start.len() as u32).to_le_bytes());
        payload.extend_from_slice(&(end.len() as u32).to_le_bytes());
        payload.extend_from_slice(start);
        payload.extend_from_slice(end);
        payload
    };
    let lsn = wal.append(&new_range_payload).unwrap();
    assert_eq!(lsn, 3);
    wal.sync().unwrap();
    let expected_valid = legacy.len() as u64 + 20 + new_range_payload.len() as u64;
    drop(wal);

    let inspection = inspect_wal(&mut env, path, 1).unwrap();
    assert!(inspection.header_valid);
    assert_eq!(inspection.records, 3);
    assert!(!inspection.corruption_detected);
    assert_eq!(inspection.valid_bytes, expected_valid);
    assert!(inspection.valid_bytes >= FILE_HEADER_SIZE as u64);

    // Torn tail after mixed legacy/new frames is still truncated on recovery.
    let mut file = env.open_file(path).unwrap();
    file.write_all_at(expected_valid, b"torn-tail").unwrap();
    file.sync_all().unwrap();
    drop(file);
    let (mut wal, records, stats) = Wal::open(&mut env, path).unwrap();
    assert_eq!(records.len(), 3);
    assert!(stats.corruption_detected || stats.truncated_bytes == 9);
    assert_eq!(stats.truncated_bytes, 9);
    assert_eq!(records[2].payload, new_range_payload);
    assert_eq!(wal.append(b"after").unwrap(), 4);
}


#[test]
fn test_wal_append_with_matches_append_and_preserves_state_on_error() {
    let mut env_a = SimEnv::new(35002, FaultConfig::lossless());
    let mut env_b = SimEnv::new(35002, FaultConfig::lossless());
    let (mut wal_a, _, _) = Wal::open(&mut env_a, "direct.wal").unwrap();
    let (mut wal_b, _, _) = Wal::open(&mut env_b, "encoded.wal").unwrap();

    let payload = b"payload-bytes";
    assert_eq!(wal_a.append(payload).unwrap(), 1);
    assert_eq!(
        wal_b
            .append_with(payload.len(), |frame| {
                frame.extend_from_slice(payload);
                Ok(())
            })
            .unwrap(),
        1
    );
    wal_a.sync().unwrap();
    wal_b.sync().unwrap();

    let read_all = |env: &mut SimEnv, path: &str| -> Vec<u8> {
        let file = env.open_file(path).unwrap();
        let len = file.len().unwrap() as usize;
        let mut buf = vec![0u8; len];
        file.read_exact_at(0, &mut buf).unwrap();
        buf
    };
    assert_eq!(
        read_all(&mut env_a, "direct.wal"),
        read_all(&mut env_b, "encoded.wal")
    );

    // An encode error must not advance WAL state.
    let err = wal_b.append_with(4, |frame| {
        frame.extend_from_slice(b"torn");
        Err(IoError::InvalidInput("encode failed".to_string()))
    });
    assert!(err.is_err());
    assert_eq!(wal_b.last_lsn(), 1);
    assert_eq!(wal_b.next_lsn(), 2);
    assert_eq!(wal_b.append(b"next").unwrap(), 2);
}
