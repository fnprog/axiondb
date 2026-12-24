use std::collections::BTreeMap;

use axion_crypto::{
    decrypt_file_envelope, encrypt_file_envelope, envelope_key_id, envelope_open, envelope_seal,
    rewrap_envelope, CryptoAlgorithm, EncryptedEnv, EnvKeyProvider, FileKeyProvider, FipsPolicy,
    InMemoryKeyProvider, KeyProvider, ENVELOPE_KEY_MAGIC,
};
use axion_hal::{Environment, FaultConfig, SimEnv};

#[test]
fn envelope_encryption_rotation_file_and_rewrap_roundtrip() {
    let provider = InMemoryKeyProvider::new("k1", [0x11; 32]);
    let mut env_a = SimEnv::new(42, FaultConfig::lossless());
    let mut env_b = SimEnv::new(42, FaultConfig::lossless());
    let (id_a, sealed_a) = envelope_seal(&mut env_a, &provider, b"aad", b"payload").unwrap();
    let (id_b, sealed_b) = envelope_seal(&mut env_b, &provider, b"aad", b"payload").unwrap();
    assert_eq!(id_a, "k1");
    assert_eq!(id_b, "k1");
    assert_eq!(
        sealed_a, sealed_b,
        "envelope generation is deterministic for same seed"
    );
    assert_eq!(
        u32::from_le_bytes(sealed_a[0..4].try_into().unwrap()),
        ENVELOPE_KEY_MAGIC
    );
    assert_eq!(envelope_key_id(&sealed_a).unwrap(), "k1");
    assert!(!sealed_a.windows(7).any(|window| window == b"payload"));

    // Wrong AAD or tampering fails authentication.
    assert!(envelope_open(&mut env_a, &provider, b"other-aad", &sealed_a).is_err());
    let mut tampered = sealed_a.clone();
    let last = tampered.len() - 1;
    tampered[last] ^= 0x01;
    assert!(envelope_open(&mut env_a, &provider, b"aad", &tampered).is_err());

    // Rotate to k2; old envelope still opens, rewrap switches embedded key id.
    provider.rotate("k2", [0x22; 32]).unwrap();
    assert_eq!(provider.active_key_id().unwrap(), "k2");
    assert_eq!(provider.key_ids(), vec!["k1".to_string(), "k2".to_string()]);
    assert_eq!(
        envelope_open(&mut env_a, &provider, b"aad", &sealed_a).unwrap(),
        b"payload"
    );
    let (rewrap_id, rewrapped) = rewrap_envelope(&mut env_a, &provider, b"aad", &sealed_a).unwrap();
    assert_eq!(rewrap_id, "k2");
    assert_eq!(envelope_key_id(&rewrapped).unwrap(), "k2");
    assert_eq!(
        envelope_open(&mut env_a, &provider, b"aad", &rewrapped).unwrap(),
        b"payload"
    );

    // Encrypt/decrypt file envelope.
    let file_key_id = encrypt_file_envelope(
        &mut env_a,
        "backup.enc",
        &provider,
        b"file-aad",
        b"file-payload",
    )
    .unwrap();
    assert_eq!(file_key_id, "k2");
    assert_eq!(
        decrypt_file_envelope(&mut env_a, "backup.enc", &provider, b"file-aad").unwrap(),
        b"file-payload"
    );
    assert!(decrypt_file_envelope(&mut env_a, "backup.enc", &provider, b"bad-aad").is_err());

    // Removing a retired key makes old envelopes fail closed while rewrapped ones still open.
    assert!(provider.remove_key("k1").unwrap());
    assert_eq!(
        envelope_open(&mut env_a, &provider, b"aad", &sealed_a)
            .unwrap_err()
            .to_string(),
        "invalid input: unknown key id \"k1\""
    );
    assert_eq!(
        envelope_open(&mut env_a, &provider, b"aad", &rewrapped).unwrap(),
        b"payload"
    );
    assert!(provider.remove_key("k2").is_err());
}

#[test]
fn file_and_env_key_providers_reload_rotation_ring() {
    let hex1 = "11".repeat(32);
    let hex2 = "22".repeat(32);
    let mut env = SimEnv::new(7, FaultConfig::lossless());

    let dir = std::env::temp_dir().join(format!("axion_kms_env_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("ring.keys");
    std::fs::write(&path, format!("active=k1\nk1={hex1}\n")).unwrap();
    let file_provider = FileKeyProvider::from_path(path.to_string_lossy()).unwrap();
    let (id, sealed) = envelope_seal(&mut env, &file_provider, b"aad", b"secret").unwrap();
    assert_eq!(id, "k1");
    std::fs::write(&path, format!("active=k2\nk1={hex1}\nk2={hex2}\n")).unwrap();
    file_provider.reload().unwrap();
    assert_eq!(file_provider.active_key_id().unwrap(), "k2");
    assert_eq!(
        envelope_open(&mut env, &file_provider, b"aad", &sealed).unwrap(),
        b"secret"
    );
    assert!(file_provider.resolve("k1").is_ok());
    assert!(file_provider.resolve("missing").is_err());
    let _ = std::fs::remove_dir_all(&dir);

    let var = format!("AXION_TEST_KMS_RING_{}", std::process::id());
    std::env::set_var(&var, format!("active=k1;k1={hex1}"));
    let env_provider = EnvKeyProvider::from_env(&var).unwrap();
    let (_, env_sealed) = envelope_seal(&mut env, &env_provider, b"", b"env").unwrap();
    std::env::set_var(&var, format!("active=k2;k1={hex1};k2={hex2}"));
    env_provider.reload().unwrap();
    assert_eq!(env_provider.active_key_id().unwrap(), "k2");
    assert_eq!(
        envelope_open(&mut env, &env_provider, b"", &env_sealed).unwrap(),
        b"env"
    );
    std::env::remove_var(&var);
    assert!(EnvKeyProvider::from_env(&var).is_err());
}

#[test]
fn fips_policy_hooks_fail_closed_for_unapproved_cipher() {
    let mut env = SimEnv::new(9, FaultConfig::lossless());
    let strict = FipsPolicy::fips_strict();
    assert!(!strict.is_allowed(CryptoAlgorithm::XChaCha20Poly1305));
    let err = strict
        .ensure_allowed(CryptoAlgorithm::XChaCha20Poly1305)
        .unwrap_err();
    assert!(err.to_string().contains("FIPS mode"));

    let provider = InMemoryKeyProvider::new("k1", [0x33; 32]).with_policy(strict);
    let err = envelope_seal(&mut env, &provider, b"", b"x").unwrap_err();
    assert!(err.to_string().contains("FIPS mode"));
    assert!(EncryptedEnv::new_with_policy(
        SimEnv::new(1, FaultConfig::lossless()),
        [0x44; 32],
        strict
    )
    .is_err());
    assert!(EncryptedEnv::new_with_policy(
        SimEnv::new(1, FaultConfig::lossless()),
        [0x44; 32],
        FipsPolicy::standard()
    )
    .is_ok());
    assert_eq!(FipsPolicy::default(), FipsPolicy::standard());
    let _ = BTreeMap::<String, String>::new();
    let _ = env.open_file("unused").unwrap();
}
