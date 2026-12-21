use axion_crypto::{
    decrypt_file, decrypt_snapshot_at_rest, encrypt_file, encrypt_snapshot_at_rest, generate_nonce,
    open_bytes, seal_bytes,
};
use axion_hal::{DeterministicRng, Environment, FaultConfig, IoError, SimEnv, StorageFile};
use axion_storage::{RowStore, StorageEngine};

const KEY: [u8; 32] = [0x42; 32];

#[test]
fn test_xchacha20_deterministic_nonce_and_roundtrip() {
    let mut env_a = SimEnv::new(1234, FaultConfig::lossless());
    let mut env_b = SimEnv::new(1234, FaultConfig::lossless());
    let nonce_a = generate_nonce(&mut env_a);
    let nonce_b = generate_nonce(&mut env_b);
    assert_eq!(nonce_a, nonce_b, "same seed must yield deterministic nonce");

    let plaintext = b"axion encrypted payload";
    let sealed = seal_bytes(&KEY, &nonce_a, b"aad", plaintext).unwrap();
    let opened = open_bytes(&KEY, &nonce_a, b"aad", &sealed).unwrap();
    assert_eq!(opened, plaintext);
    assert!(open_bytes(&KEY, &nonce_a, b"other-aad", &sealed).is_err());
    let mut wrong_key = KEY;
    wrong_key[0] ^= 1;
    assert!(open_bytes(&wrong_key, &nonce_a, b"aad", &sealed).is_err());
    let mut tampered = sealed.clone();
    tampered[0] ^= 1;
    assert!(open_bytes(&KEY, &nonce_a, b"aad", &tampered).is_err());
}

#[test]
fn test_encrypted_file_and_snapshot_at_rest() {
    let mut env = SimEnv::new(4321, FaultConfig::lossless());
    let plaintext = vec![0xABu8; 512];
    let nonce = encrypt_file(&mut env, "archive.bin", &KEY, &plaintext).unwrap();
    assert_eq!(decrypt_file(&mut env, "archive.bin", &KEY).unwrap(), plaintext);

    // Raw file bytes are ciphertext: plaintext must not leak and header must be present.
    let raw_file = env.open_file("archive.bin").unwrap();
    let len = raw_file.len().unwrap() as usize;
    let mut raw = vec![0u8; len];
    raw_file.read_exact_at(0, &mut raw).unwrap();
    assert!(raw.len() >= 32 + plaintext.len() + 16);
    assert!(!raw.windows(16).any(|w| w == &plaintext[..16]));
    assert_eq!(
        u32::from_le_bytes(raw[0..4].try_into().unwrap()),
        axion_crypto::ENVELOPE_MAGIC
    );
    assert_eq!(&raw[8..32], &nonce);

    // Tampering any byte is detected.
    let mut tampered = raw.clone();
    tampered[40] ^= 1;
    let mut f = env.open_file("archive.bin").unwrap();
    f.set_len(0).unwrap();
    f.write_all_at(0, &tampered).unwrap();
    f.sync_all().unwrap();
    let err = decrypt_file(&mut env, "archive.bin", &KEY).unwrap_err();
    assert!(matches!(err, IoError::InvalidInput(_)), "got {err:?}");
    assert!(decrypt_file(&mut env, "archive.bin", &wrong_key()).is_err());

    // Snapshot export encryption at rest roundtrip.
    let mut store = RowStore::open(&mut env, "enc_snap").unwrap();
    store.put(b"user:1", b"alice").unwrap();
    store.put(b"user:2", b"bob").unwrap();
    store.flush().unwrap();
    let (lsn, _nonce) = encrypt_snapshot_at_rest(&mut env, "snap.enc", &KEY, &store).unwrap();
    let (decoded_lsn, data) = decrypt_snapshot_at_rest(&mut env, "snap.enc", &KEY).unwrap();
    assert_eq!(decoded_lsn, lsn);
    assert_eq!(data.get(b"user:1".as_slice()), Some(&b"alice".to_vec()));
    assert_eq!(data.get(b"user:2".as_slice()), Some(&b"bob".to_vec()));
}

fn wrong_key() -> [u8; 32] {
    [0x24; 32]
}

#[test]
fn test_encrypted_decoder_fuzz_never_panics() {
    let mut env = SimEnv::new(5555, FaultConfig::lossless());
    let mut rng = DeterministicRng::new(0xC0FF_EE01);
    let path = "fuzz.enc";
    for case in 0..500u64 {
        let len = rng.gen_range(256) as usize;
        let mut bytes = vec![0u8; len];
        rng.fill_bytes(&mut bytes);
        if case % 3 == 0 && bytes.len() >= 8 {
            bytes[0..4].copy_from_slice(&axion_crypto::ENVELOPE_MAGIC.to_le_bytes());
            bytes[4..8].copy_from_slice(&axion_crypto::ENVELOPE_VERSION.to_le_bytes());
        }
        let mut file = env.open_file(path).unwrap();
        file.set_len(0).unwrap();
        if !bytes.is_empty() {
            file.write_all_at(0, &bytes).unwrap();
        }
        file.sync_all().unwrap();
        drop(file);
        let _ = decrypt_file(&mut env, path, &KEY);
    }
}
