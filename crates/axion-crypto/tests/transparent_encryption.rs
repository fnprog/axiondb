use axion_crypto::{EncryptedEnv, BLOCK_PLAINTEXT_SIZE};
use axion_hal::{Environment, FaultConfig, IoError, SimEnv, StorageFile};
use axion_storage::{LsmStore, RowStore, StorageEngine};

const KEY: [u8; 32] = [0x5A; 32];

#[test]
fn test_encrypted_env_random_access_blocks_holes_and_truncate() {
    let inner = SimEnv::new(7001, FaultConfig::lossless());
    let mut env = EncryptedEnv::new(inner, KEY);
    {
        let mut file = env.open_file("blocks.bin").unwrap();
        assert_eq!(file.len().unwrap(), 0);

        // Write crossing several blocks and a partial tail.
        let payload: Vec<u8> = (0..(BLOCK_PLAINTEXT_SIZE as u32 * 2 + 777))
            .map(|i| (i % 251) as u8)
            .collect();
        file.write_all_at(0, &payload).unwrap();
        assert_eq!(file.len().unwrap(), payload.len() as u64);
        let mut readback = vec![0u8; payload.len()];
        file.read_exact_at(0, &mut readback).unwrap();
        assert_eq!(readback, payload);

        // Partial read/write across a block boundary.
        let patch = b"block-boundary-patch";
        let patch_offset = (BLOCK_PLAINTEXT_SIZE - 5) as u64;
        file.write_all_at(patch_offset, patch).unwrap();
        let mut got = vec![0u8; patch.len()];
        file.read_exact_at(patch_offset, &mut got).unwrap();
        assert_eq!(&got, patch);

        // Sparse hole write beyond EOF zero-fills.
        let hole_offset = (BLOCK_PLAINTEXT_SIZE as u64 * 4) + 123;
        file.write_all_at(hole_offset, b"tail").unwrap();
        assert_eq!(file.len().unwrap(), hole_offset + 4);
        let hole = vec![0u8; 64];
        let mut got_hole = vec![0u8; 64];
        file.read_exact_at(BLOCK_PLAINTEXT_SIZE as u64 * 3, &mut got_hole).unwrap();
        assert_eq!(got_hole, hole);
        let mut tail = [0u8; 4];
        file.read_exact_at(hole_offset, &mut tail).unwrap();
        assert_eq!(&tail, b"tail");

        // Grow then shrink across block boundaries.
        file.set_len((BLOCK_PLAINTEXT_SIZE * 6 + 9) as u64).unwrap();
        assert_eq!(file.len().unwrap(), (BLOCK_PLAINTEXT_SIZE * 6 + 9) as u64);
        let shrink_to = (BLOCK_PLAINTEXT_SIZE + 300) as u64;
        file.set_len(shrink_to).unwrap();
        assert_eq!(file.len().unwrap(), shrink_to);
        let mut shrunk = vec![0u8; shrink_to as usize];
        file.read_exact_at(0, &mut shrunk).unwrap();
        assert_eq!(
            &shrunk[BLOCK_PLAINTEXT_SIZE - 5..BLOCK_PLAINTEXT_SIZE - 5 + patch.len()],
            patch
        );

        file.set_len(0).unwrap();
        assert_eq!(file.len().unwrap(), 0);
        file.sync_all().unwrap();
    }
    // Reopen through a fresh wrapper and verify empty file still valid.
    let inner = env.into_inner();
    let mut env2 = EncryptedEnv::new(inner, KEY);
    let mut file = env2.open_file("blocks.bin").unwrap();
    assert_eq!(file.len().unwrap(), 0);
    file.write_all_at(0, b"after-reopen").unwrap();
    file.sync_all().unwrap();
    drop(file);

    // Raw inner storage must not contain plaintext.
    let raw = env2.inner_mut().open_file("blocks.bin").unwrap();
    let raw_len = raw.len().unwrap() as usize;
    let mut raw_bytes = vec![0u8; raw_len];
    raw.read_exact_at(0, &mut raw_bytes).unwrap();
    assert!(!raw_bytes
        .windows(b"after-reopen".len())
        .any(|w| w == b"after-reopen"));
    assert_eq!(
        u32::from_le_bytes(raw_bytes[0..4].try_into().unwrap()),
        axion_crypto::ENCRYPTED_FILE_MAGIC
    );
}

#[test]
fn test_encrypted_env_row_store_roundtrip_and_tamper_detection() {
    let inner = SimEnv::new(7002, FaultConfig::lossless());
    let mut env = EncryptedEnv::new(inner, KEY);
    {
        let mut store = RowStore::open(&mut env, "enc_store").unwrap();
        store.put(b"user:1", b"alice").unwrap();
        store.put(b"user:2", b"secret-value").unwrap();
        store.flush().unwrap();
        store.checkpoint(&mut env).unwrap();
        store.put(b"user:3", b"carol").unwrap();
        store.flush().unwrap();
    }
    {
        let store = RowStore::open(&mut env, "enc_store").unwrap();
        assert_eq!(store.get(b"user:1").unwrap(), Some(b"alice".to_vec()));
        assert_eq!(store.get(b"user:2").unwrap(), Some(b"secret-value".to_vec()));
        assert_eq!(store.get(b"user:3").unwrap(), Some(b"carol".to_vec()));
    }

    // Raw durable file should not expose known plaintext.
    let raw = env.inner_mut().open_file("enc_store.wal.0000000000000002").unwrap();
    let mut raw_bytes = vec![0u8; raw.len().unwrap() as usize];
    raw.read_exact_at(0, &mut raw_bytes).unwrap();
    assert!(!raw_bytes
        .windows(b"secret-value".len())
        .any(|w| w == b"secret-value"));

    // Flipping a ciphertext byte makes open fail with authentication error.
    let mut raw = env.inner_mut().open_file("enc_store.wal.0000000000000002").unwrap();
    raw_bytes[40] ^= 1;
    raw.set_len(0).unwrap();
    raw.write_all_at(0, &raw_bytes).unwrap();
    raw.sync_all().unwrap();
    drop(raw);
    let err = RowStore::open(&mut env, "enc_store").unwrap_err();
    assert!(matches!(err, IoError::InvalidInput(_)), "got {err:?}");
}

#[test]
fn test_encrypted_env_lsm_store_checkpoint_roundtrip() {
    let inner = SimEnv::new(7004, FaultConfig::lossless());
    let mut env = EncryptedEnv::new(inner, KEY);
    {
        let mut store = LsmStore::open(&mut env, "enc_lsm").unwrap();
        for i in 0..80u32 {
            let key = format!("k:{i:03}").into_bytes();
            let value = vec![(i % 251) as u8; 64];
            store.put(&key, &value).unwrap();
        }
        store.checkpoint(&mut env).unwrap();
        assert_eq!(store.memtable_len(), 0);
        assert_eq!(store.sst_entry_count(), 80);
    }
    {
        let store = LsmStore::open(&mut env, "enc_lsm").unwrap();
        assert_eq!(store.get(b"k:042").unwrap(), Some(vec![42u8; 64]));
        assert_eq!(store.scan(b"k:000", b"k:900").unwrap().len(), 80);
    }
    let raw = env
        .inner_mut()
        .open_file("enc_lsm.sst.0000000000000001")
        .unwrap();
    let raw_len = raw.len().unwrap() as usize;
    let mut raw_bytes = vec![0u8; raw_len];
    raw.read_exact_at(0, &mut raw_bytes).unwrap();
    assert_eq!(
        u32::from_le_bytes(raw_bytes[0..4].try_into().unwrap()),
        axion_crypto::ENCRYPTED_FILE_MAGIC
    );
}

#[test]
fn test_encrypted_env_rejects_wrong_key_and_corrupt_header() {
    let inner = SimEnv::new(7003, FaultConfig::lossless());
    let mut env = EncryptedEnv::new(inner, KEY);
    {
        let mut file = env.open_file("k.bin").unwrap();
        file.write_all_at(0, b"hello world").unwrap();
        file.sync_all().unwrap();
    }
    let inner = env.into_inner();
    let mut wrong = EncryptedEnv::new(inner, [0x99; 32]);
    let err = wrong.open_file("k.bin").unwrap_err();
    assert!(matches!(err, IoError::InvalidInput(_)), "got {err:?}");

    // Header bit flip is rejected.
    let mut inner2 = wrong.into_inner();
    let mut raw = inner2.open_file("k.bin").unwrap();
    let len = raw.len().unwrap() as usize;
    let mut bytes = vec![0u8; len];
    raw.read_exact_at(0, &mut bytes).unwrap();
    bytes[20] ^= 1;
    raw.set_len(0).unwrap();
    raw.write_all_at(0, &bytes).unwrap();
    raw.sync_all().unwrap();
    drop(raw);
    let mut env3 = EncryptedEnv::new(inner2, KEY);
    assert!(env3.open_file("k.bin").is_err());
}
