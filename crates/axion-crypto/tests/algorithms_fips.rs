use std::fmt;

use axion_crypto::{
    decrypt_envelope_bytes, decrypt_file, encrypt_file, encrypt_file_with_algorithm,
    envelope_key_algorithm, envelope_open, envelope_seal, envelope_seal_with_algorithm,
    is_key_envelope, is_raw_envelope, open_bytes_with_algorithm, raw_envelope_algorithm,
    rewrap_envelope_with_algorithm, seal_bytes, seal_bytes_with_algorithm,
    validate_encrypted_file_header, CryptoAlgorithm, CryptoKey, EncryptedEnv, FipsAttestation,
    FipsPolicy, InMemoryKeyProvider, KeyProvider, ENCRYPTED_FILE_MAGIC,
    ENCRYPTED_FILE_VERSION_AES256_GCM, ENVELOPE_KEY_MAGIC, ENVELOPE_KEY_VERSION,
    ENVELOPE_KEY_VERSION_AES256_GCM, ENVELOPE_MAGIC, ENVELOPE_VERSION_AES256_GCM,
};
use axion_hal::{Environment, FaultConfig, IoError, SimEnv, StorageFile};

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn hex_decode(hex: &str) -> Vec<u8> {
    assert!(hex.len() % 2 == 0);
    (0..hex.len() / 2)
        .map(|i| u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).unwrap())
        .collect()
}

fn written_bytes<E: Environment>(env: &mut E, path: &str) -> Vec<u8> {
    let file = env.open_file(path).unwrap();
    let len = file.len().unwrap() as usize;
    let mut buf = vec![0u8; len];
    file.read_exact_at(0, &mut buf).unwrap();
    buf
}

fn rewrite_raw<E: Environment>(env: &mut E, path: &str, bytes: &[u8]) {
    let mut file = env.open_file(path).unwrap();
    file.set_len(0).unwrap();
    file.write_all_at(0, bytes).unwrap();
    file.sync_all().unwrap();
}

#[test]
fn legacy_v1_xchacha_fixtures_remain_byte_compatible_and_readable() {
    let key: CryptoKey = [0x11; 32];
    let mut env = SimEnv::new(42, FaultConfig::lossless());
    let nonce = axion_crypto::generate_nonce(&mut env);
    assert_eq!(
        hex_encode(&nonce),
        "9f6876444f4d76d091376f5774419e518ced240cfb7ce0fb"
    );
    let raw = seal_bytes(&key, &nonce, b"aad", b"legacy-payload").unwrap();
    assert_eq!(
        hex_encode(&raw),
        "378eee08e358cafd22589558ca2cd3adda03ed34f6b48a01ab4c1cb7a2d8"
    );
    assert_eq!(
        open_bytes_with_algorithm(
            &key,
            CryptoAlgorithm::XChaCha20Poly1305,
            &nonce,
            b"aad",
            &raw
        )
        .unwrap(),
        b"legacy-payload"
    );

    let legacy_file = hex_decode(
        "4543584101000000b835d80c609f7db3736a8474381c23cb7dde504e009f8d96b3333d9f582dc4b3f8b2103533c8ee76093263eb58d3d7163a19d3",
    );
    rewrite_raw(&mut env, "legacy.bin", &legacy_file);
    assert_eq!(
        decrypt_file(&mut env, "legacy.bin", &key).unwrap(),
        b"legacy-file"
    );
    assert!(is_raw_envelope(&legacy_file));
    assert_eq!(
        raw_envelope_algorithm(&legacy_file).unwrap(),
        CryptoAlgorithm::XChaCha20Poly1305
    );
    assert_eq!(
        u32::from_le_bytes(legacy_file[4..8].try_into().unwrap()),
        axion_crypto::ENVELOPE_VERSION
    );

    let legacy_key_envelope = hex_decode(
        "454b58410100000002006b3142790e0298fa3d8f0d362f79008e9bd9989b355470e714aeed568a1b7fc47ed3633caa9a64ff13dda89816342b8c873e71b8f7f9bd0e142d3eea2b7adb7b190648249004dc02407ebd0d5936bbbfcc11bde0d0efd4cf2f67681150d058e8c68b12856aa15a9c0acc38c51fd3cb7a808ac8391a729ea6da74339f15ebcd5afc",
    );
    let provider = InMemoryKeyProvider::new("k1", [0x22; 32]);
    assert_eq!(
        envelope_open(&mut env, &provider, b"aad", &legacy_key_envelope).unwrap(),
        b"legacy-envelope"
    );
    assert_eq!(
        axion_crypto::envelope_key_id(&legacy_key_envelope).unwrap(),
        "k1"
    );
    assert_eq!(
        envelope_key_algorithm(&legacy_key_envelope).unwrap(),
        CryptoAlgorithm::XChaCha20Poly1305
    );

    let legacy_encrypted_file = hex_decode(
        "46455841010000003d91ae2a001a2c0e149e4efaddc80f2c7258d4b0b311b3b71100000000000000b6916afdc5e5f6f06f0f99a755bed232d2f428347cc395bdd108522148f0c9bbfe118c88ee8f46c8f78f6d6d455b203def",
    );
    let mut enc = EncryptedEnv::new(SimEnv::new(7, FaultConfig::lossless()), [0x33; 32]);
    rewrite_raw(enc.inner_mut(), "legacy.axef", &legacy_encrypted_file);
    let file = enc.open_file("legacy.axef").unwrap();
    let mut readback = vec![0u8; b"legacy-block-data".len()];
    file.read_exact_at(0, &mut readback).unwrap();
    assert_eq!(readback, b"legacy-block-data");
    assert_eq!(
        axion_crypto::validate_encrypted_file_header(enc.inner_mut(), "legacy.axef", &[0x33; 32])
            .unwrap(),
        b"legacy-block-data".len() as u64
    );
}

#[test]
fn aes_256_gcm_nist_vector_and_roundtrip() {
    let key = [0u8; 32];
    let nonce = [0u8; 12];
    let plaintext = [0u8; 16];
    let sealed = seal_bytes_with_algorithm(
        &key,
        CryptoAlgorithm::Aes256Gcm,
        &nonce,
        b"",
        &plaintext,
    )
    .unwrap();
    assert_eq!(
        hex_encode(&sealed),
        "cea7403d4d606b6e074ec5d3baf39d18d0d1c8a799996bf0265b98b5d48ab919"
    );
    assert_eq!(
        open_bytes_with_algorithm(&key, CryptoAlgorithm::Aes256Gcm, &nonce, b"", &sealed).unwrap(),
        plaintext
    );

    let empty = seal_bytes_with_algorithm(&key, CryptoAlgorithm::Aes256Gcm, &nonce, b"", b"").unwrap();
    assert_eq!(hex_encode(&empty), "530f8afbc74536b9a963b4f1c4cb738b");

    assert!(open_bytes_with_algorithm(
        &key,
        CryptoAlgorithm::Aes256Gcm,
        &nonce,
        b"other-aad",
        &sealed
    )
    .is_err());
    let mut wrong_key = key;
    wrong_key[0] = 1;
    assert!(open_bytes_with_algorithm(
        &wrong_key,
        CryptoAlgorithm::Aes256Gcm,
        &nonce,
        b"",
        &sealed
    )
    .is_err());
    assert!(seal_bytes_with_algorithm(
        &key,
        CryptoAlgorithm::Aes256Gcm,
        &[0u8; 24],
        b"",
        b"x"
    )
    .is_err());
    let mut tampered = sealed.clone();
    tampered[0] ^= 1;
    assert!(open_bytes_with_algorithm(
        &key,
        CryptoAlgorithm::Aes256Gcm,
        &nonce,
        b"",
        &tampered
    )
    .is_err());
}

#[test]
fn aes_raw_envelopes_are_versioned_self_describing_and_tamper_evident() {
    let key = [0x41u8; 32];
    let mut env_a = SimEnv::new(501, FaultConfig::lossless());
    let mut env_b = SimEnv::new(501, FaultConfig::lossless());
    let nonce_a = encrypt_file_with_algorithm(
        &mut env_a,
        "aes.bin",
        &key,
        CryptoAlgorithm::Aes256Gcm,
        b"aes-payload",
    )
    .unwrap();
    assert_eq!(nonce_a.len(), 12);
    let bytes_a = written_bytes(&mut env_a, "aes.bin");
    assert_eq!(
        u32::from_le_bytes(bytes_a[0..4].try_into().unwrap()),
        ENVELOPE_MAGIC
    );
    assert_eq!(
        u32::from_le_bytes(bytes_a[4..8].try_into().unwrap()),
        ENVELOPE_VERSION_AES256_GCM
    );
    assert_eq!(&bytes_a[8..20], &nonce_a);
    assert!(!bytes_a
        .windows(b"aes-payload".len())
        .any(|w| w == b"aes-payload"));
    assert_eq!(
        raw_envelope_algorithm(&bytes_a).unwrap(),
        CryptoAlgorithm::Aes256Gcm
    );
    assert_eq!(
        decrypt_file(&mut env_a, "aes.bin", &key).unwrap(),
        b"aes-payload"
    );

    let nonce_b = encrypt_file_with_algorithm(
        &mut env_b,
        "aes.bin",
        &key,
        CryptoAlgorithm::Aes256Gcm,
        b"aes-payload",
    )
    .unwrap();
    assert_eq!(nonce_a, nonce_b);
    assert_eq!(written_bytes(&mut env_b, "aes.bin"), bytes_a);

    let legacy_nonce = encrypt_file(&mut env_a, "legacy.bin", &key, b"x").unwrap();
    assert_eq!(legacy_nonce.len(), 24);
    let legacy_bytes = written_bytes(&mut env_a, "legacy.bin");
    assert_eq!(
        u32::from_le_bytes(legacy_bytes[4..8].try_into().unwrap()),
        axion_crypto::ENVELOPE_VERSION
    );
    assert_eq!(decrypt_file(&mut env_a, "legacy.bin", &key).unwrap(), b"x");

    let mut tampered = bytes_a.clone();
    let last = tampered.len() - 1;
    tampered[last] ^= 1;
    rewrite_raw(&mut env_a, "aes.bin", &tampered);
    assert!(matches!(
        decrypt_file(&mut env_a, "aes.bin", &key),
        Err(IoError::InvalidInput(_))
    ));

    let mut version_flipped = bytes_a.clone();
    version_flipped[4..8].copy_from_slice(&axion_crypto::ENVELOPE_VERSION.to_le_bytes());
    rewrite_raw(&mut env_a, "aes.bin", &version_flipped);
    assert!(decrypt_file(&mut env_a, "aes.bin", &key).is_err());

    let mut header_flipped = bytes_a.clone();
    header_flipped[9] ^= 1;
    rewrite_raw(&mut env_a, "aes.bin", &header_flipped);
    assert!(decrypt_file(&mut env_a, "aes.bin", &key).is_err());

    rewrite_raw(&mut env_a, "aes.bin", &bytes_a);
    assert!(decrypt_file(&mut env_a, "aes.bin", &[0x42; 32]).is_err());

    let _ = encrypt_file_with_algorithm(
        &mut env_a,
        "x.bin",
        &key,
        CryptoAlgorithm::XChaCha20Poly1305,
        b"x-payload",
    )
    .unwrap();
    assert_eq!(
        decrypt_envelope_bytes(&key, &written_bytes(&mut env_a, "x.bin")).unwrap(),
        b"x-payload"
    );
}

#[test]
fn aes_encrypted_env_blocks_cross_version_decode_and_tamper() {
    let key = [0x51u8; 32];
    let inner = SimEnv::new(700, FaultConfig::lossless());
    let mut aes_env = EncryptedEnv::new_with_algorithm(inner, key, CryptoAlgorithm::Aes256Gcm);
    assert_eq!(aes_env.algorithm(), CryptoAlgorithm::Aes256Gcm);
    let payload: Vec<u8> = (0..(axion_crypto::BLOCK_PLAINTEXT_SIZE as u32 * 2 + 333))
        .map(|i| (i % 251) as u8)
        .collect();
    {
        let mut file = aes_env.open_file("aes.blocks").unwrap();
        assert_eq!(file.algorithm(), CryptoAlgorithm::Aes256Gcm);
        file.write_all_at(0, &payload).unwrap();
        file.write_all_at(axion_crypto::BLOCK_PLAINTEXT_SIZE as u64 - 5, b"patch")
            .unwrap();
        file.sync_all().unwrap();
    }
    let raw = written_bytes(aes_env.inner_mut(), "aes.blocks");
    assert_eq!(
        u32::from_le_bytes(raw[0..4].try_into().unwrap()),
        ENCRYPTED_FILE_MAGIC
    );
    assert_eq!(
        u32::from_le_bytes(raw[4..8].try_into().unwrap()),
        ENCRYPTED_FILE_VERSION_AES256_GCM
    );
    assert_eq!(
        validate_encrypted_file_header(aes_env.inner_mut(), "aes.blocks", &key).unwrap(),
        payload.len() as u64
    );

    let mut legacy_env = EncryptedEnv::new(aes_env.into_inner(), key);
    assert_eq!(
        legacy_env.algorithm(),
        CryptoAlgorithm::XChaCha20Poly1305
    );
    {
        let file = legacy_env.open_file("aes.blocks").unwrap();
        assert_eq!(file.algorithm(), CryptoAlgorithm::Aes256Gcm);
        let mut got = vec![0u8; payload.len()];
        file.read_exact_at(0, &mut got).unwrap();
        let mut expected = payload;
        let off = axion_crypto::BLOCK_PLAINTEXT_SIZE - 5;
        expected[off..off + 5].copy_from_slice(b"patch");
        assert_eq!(got, expected);
    }
    {
        let mut file = legacy_env.open_file("legacy.blocks").unwrap();
        file.write_all_at(0, b"legacy").unwrap();
    }
    let legacy_raw = written_bytes(legacy_env.inner_mut(), "legacy.blocks");
    assert_eq!(
        u32::from_le_bytes(legacy_raw[4..8].try_into().unwrap()),
        axion_crypto::ENCRYPTED_FILE_VERSION
    );

    let mut mixed_env =
        EncryptedEnv::new_with_algorithm(legacy_env.into_inner(), key, CryptoAlgorithm::Aes256Gcm);
    {
        let file = mixed_env.open_file("legacy.blocks").unwrap();
        assert_eq!(file.algorithm(), CryptoAlgorithm::XChaCha20Poly1305);
        let mut got = [0u8; 6];
        file.read_exact_at(0, &mut got).unwrap();
        assert_eq!(&got, b"legacy");
    }

    let original_aes = written_bytes(mixed_env.inner_mut(), "aes.blocks");
    let mut tampered = original_aes.clone();
    tampered[60] ^= 1;
    rewrite_raw(mixed_env.inner_mut(), "aes.blocks", &tampered);
    let file = mixed_env.open_file("aes.blocks").unwrap();
    let mut buf = [0u8; 32];
    assert!(file.read_exact_at(0, &mut buf).is_err());

    let mut header_tampered = original_aes.clone();
    header_tampered[20] ^= 1;
    rewrite_raw(mixed_env.inner_mut(), "aes.blocks", &header_tampered);
    assert!(mixed_env.open_file("aes.blocks").is_err());

    let mut version_flipped = written_bytes(mixed_env.inner_mut(), "legacy.blocks");
    version_flipped[4..8].copy_from_slice(&ENCRYPTED_FILE_VERSION_AES256_GCM.to_le_bytes());
    rewrite_raw(mixed_env.inner_mut(), "legacy.blocks", &version_flipped);
    assert!(mixed_env.open_file("legacy.blocks").is_err());

    rewrite_raw(mixed_env.inner_mut(), "legacy.blocks", &[0x46, 0x45, 0x58, 0x41, 1]);
    assert!(mixed_env.open_file("legacy.blocks").is_err());
}

struct AttestedProvider {
    inner: InMemoryKeyProvider,
    algorithm: CryptoAlgorithm,
    policy: FipsPolicy,
}

impl fmt::Debug for AttestedProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AttestedProvider")
            .field("algorithm", &self.algorithm)
            .field("policy", &self.policy)
            .finish()
    }
}

impl KeyProvider for AttestedProvider {
    fn active_key_id(&self) -> axion_hal::IoResult<String> {
        self.inner.active_key_id()
    }
    fn resolve(&self, key_id: &str) -> axion_hal::IoResult<CryptoKey> {
        self.inner.resolve(key_id)
    }
    fn key_ids(&self) -> Vec<String> {
        self.inner.key_ids()
    }
    fn policy(&self) -> FipsPolicy {
        self.policy
    }
    fn algorithm(&self) -> CryptoAlgorithm {
        self.algorithm
    }
    fn fips_attestation(&self) -> Option<FipsAttestation> {
        Some(FipsAttestation::new(
            "test-hsm-provider",
            "Test FIPS 140-3 Module (not a real certification)",
            "TEST-CERT-#1",
        ))
    }
}

#[test]
fn aes_key_envelopes_rewrap_cross_version_and_fips_attestation() {
    let mut env_a = SimEnv::new(801, FaultConfig::lossless());
    let mut env_b = SimEnv::new(801, FaultConfig::lossless());
    let aes_provider =
        InMemoryKeyProvider::new("k1", [0x61; 32]).with_algorithm(CryptoAlgorithm::Aes256Gcm);
    let (id_a, sealed_a) = envelope_seal(&mut env_a, &aes_provider, b"aad", b"secret").unwrap();
    let (_, sealed_b) = envelope_seal(&mut env_b, &aes_provider, b"aad", b"secret").unwrap();
    assert_eq!(id_a, "k1");
    assert_eq!(sealed_a, sealed_b);
    assert_eq!(
        u32::from_le_bytes(sealed_a[0..4].try_into().unwrap()),
        ENVELOPE_KEY_MAGIC
    );
    assert_eq!(
        u32::from_le_bytes(sealed_a[4..8].try_into().unwrap()),
        ENVELOPE_KEY_VERSION_AES256_GCM
    );
    assert_eq!(
        envelope_key_algorithm(&sealed_a).unwrap(),
        CryptoAlgorithm::Aes256Gcm
    );
    assert!(is_key_envelope(&sealed_a));
    assert_eq!(
        envelope_open(&mut env_a, &aes_provider, b"aad", &sealed_a).unwrap(),
        b"secret"
    );
    assert!(envelope_open(&mut env_a, &aes_provider, b"wrong", &sealed_a).is_err());
    let mut tampered = sealed_a.clone();
    let last = tampered.len() - 1;
    tampered[last] ^= 1;
    assert!(envelope_open(&mut env_a, &aes_provider, b"aad", &tampered).is_err());
    let mut version_flipped = sealed_a.clone();
    version_flipped[4..8].copy_from_slice(&ENVELOPE_KEY_VERSION.to_le_bytes());
    assert!(envelope_open(&mut env_a, &aes_provider, b"aad", &version_flipped).is_err());

    let standard = InMemoryKeyProvider::new("k1", [0x61; 32]);
    let (_, xsealed) = envelope_seal(&mut env_a, &standard, b"aad", b"secret").unwrap();
    assert_eq!(
        u32::from_le_bytes(xsealed[4..8].try_into().unwrap()),
        ENVELOPE_KEY_VERSION
    );
    let aes_provider2 =
        InMemoryKeyProvider::new("k1", [0x61; 32]).with_algorithm(CryptoAlgorithm::Aes256Gcm);
    let (_, migrated) = rewrap_envelope_with_algorithm(
        &mut env_a,
        &aes_provider2,
        CryptoAlgorithm::Aes256Gcm,
        b"aad",
        &xsealed,
    )
    .unwrap();
    assert_eq!(
        u32::from_le_bytes(migrated[4..8].try_into().unwrap()),
        ENVELOPE_KEY_VERSION_AES256_GCM
    );
    assert_eq!(
        envelope_open(&mut env_a, &standard, b"aad", &migrated).unwrap(),
        b"secret"
    );

    assert!(standard.fips_attestation().is_none());
    assert!(aes_provider.fips_attestation().is_none());
    let strict_soft = InMemoryKeyProvider::new("k1", [0x62; 32])
        .with_algorithm(CryptoAlgorithm::Aes256Gcm)
        .with_policy(FipsPolicy::fips_strict());
    let err = envelope_seal(&mut env_a, &strict_soft, b"", b"x").unwrap_err();
    assert!(err.to_string().contains("attested"), "got {err}");
    assert!(!FipsPolicy::fips_strict().is_allowed(CryptoAlgorithm::Aes256Gcm));
    assert!(!FipsPolicy::fips_strict().is_allowed(CryptoAlgorithm::XChaCha20Poly1305));

    let attested_aes = AttestedProvider {
        inner: InMemoryKeyProvider::new("k1", [0x63; 32]),
        algorithm: CryptoAlgorithm::Aes256Gcm,
        policy: FipsPolicy::fips_strict(),
    };
    let (_, fips_sealed) = envelope_seal(&mut env_a, &attested_aes, b"aad", b"fips").unwrap();
    assert_eq!(
        u32::from_le_bytes(fips_sealed[4..8].try_into().unwrap()),
        ENVELOPE_KEY_VERSION_AES256_GCM
    );
    assert_eq!(
        envelope_open(&mut env_a, &attested_aes, b"aad", &fips_sealed).unwrap(),
        b"fips"
    );

    let strict_xchacha = AttestedProvider {
        inner: InMemoryKeyProvider::new("k1", [0x63; 32]),
        algorithm: CryptoAlgorithm::XChaCha20Poly1305,
        policy: FipsPolicy::fips_strict(),
    };
    let err = envelope_seal(&mut env_a, &strict_xchacha, b"", b"x").unwrap_err();
    assert!(err.to_string().contains("AES-256-GCM"), "got {err}");
    let err = envelope_seal_with_algorithm(
        &mut env_a,
        &attested_aes,
        CryptoAlgorithm::XChaCha20Poly1305,
        b"",
        b"x",
    )
    .unwrap_err();
    assert!(err.to_string().contains("AES-256-GCM"), "got {err}");
    let err = envelope_open(&mut env_a, &attested_aes, b"aad", &xsealed).unwrap_err();
    assert!(err.to_string().contains("AES-256-GCM"), "got {err}");

    let incomplete = FipsAttestation::new("provider", " ", "cert");
    assert!(!incomplete.is_complete());
    assert!(FipsPolicy::fips_strict()
        .ensure_allowed_with_attestation(CryptoAlgorithm::Aes256Gcm, Some(&incomplete))
        .is_err());
    assert!(FipsPolicy::standard().is_allowed(CryptoAlgorithm::XChaCha20Poly1305));
    assert!(FipsPolicy::standard().is_allowed(CryptoAlgorithm::Aes256Gcm));

    assert!(EncryptedEnv::new_with_algorithm_and_policy(
        SimEnv::new(1, FaultConfig::lossless()),
        [0x44; 32],
        CryptoAlgorithm::Aes256Gcm,
        FipsPolicy::fips_strict(),
    )
    .is_err());
    assert!(EncryptedEnv::new_with_algorithm(
        SimEnv::new(1, FaultConfig::lossless()),
        [0x44; 32],
        CryptoAlgorithm::Aes256Gcm,
    )
    .algorithm()
        == CryptoAlgorithm::Aes256Gcm);
}
