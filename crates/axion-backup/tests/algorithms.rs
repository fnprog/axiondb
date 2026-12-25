use std::fmt;
use std::sync::Arc;

use axion_backup::{
    backup_table_engine, restore_backup, rewrap_repository, rewrap_repository_with_options,
    verify_backup, verify_backup_with_provider, BackupOptions, RestoreOptions, RewrapOptions,
};
use axion_crypto::{
    decrypt_file, raw_envelope_algorithm, CryptoAlgorithm, CryptoKey, FipsAttestation, FipsPolicy,
    InMemoryKeyProvider, KeyProvider, ENVELOPE_KEY_VERSION, ENVELOPE_KEY_VERSION_AES256_GCM,
    ENVELOPE_VERSION, ENVELOPE_VERSION_AES256_GCM,
};
use axion_hal::{Environment, FaultConfig, SimEnv, StorageFile};
use axion_schema::{QueryResult, TableEngine, Value};

fn table_engine<E: Environment>(env: &mut E, prefix: &str) -> TableEngine<E> {
    let mut engine = TableEngine::open(env, prefix).unwrap();
    engine
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL);")
        .unwrap();
    engine
}

fn insert_item<E: Environment>(engine: &mut TableEngine<E>, id: i64, name: &str) {
    engine
        .execute_sql(&format!(
            "INSERT INTO items (id, name) VALUES ({id}, '{name}');"
        ))
        .unwrap();
}

fn item_ids<E: Environment>(engine: &mut TableEngine<E>) -> Vec<i64> {
    let mut results = engine
        .execute_sql("SELECT id FROM items ORDER BY id;")
        .unwrap();
    match results.remove(0) {
        QueryResult::Rows { rows, .. } => rows
            .into_iter()
            .map(|mut row| match row.remove(0) {
                Value::Int(v) => v,
                other => panic!("unexpected id {other:?}"),
            })
            .collect(),
        _ => panic!("expected rows"),
    }
}

fn read_bytes<E: Environment>(env: &mut E, path: &str) -> Vec<u8> {
    let file = env.open_file(path).unwrap();
    let len = file.len().unwrap() as usize;
    let mut buf = vec![0u8; len];
    file.read_exact_at(0, &mut buf).unwrap();
    buf
}

fn opts(provider: &Arc<dyn KeyProvider>, incremental: bool) -> BackupOptions {
    BackupOptions {
        incremental,
        key: None,
        key_provider: Some(Arc::clone(provider)),
        algorithm: None,
    }
}

struct AttestedAesProvider {
    inner: InMemoryKeyProvider,
}

impl fmt::Debug for AttestedAesProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AttestedAesProvider").finish()
    }
}

impl KeyProvider for AttestedAesProvider {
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
        FipsPolicy::fips_strict()
    }
    fn algorithm(&self) -> CryptoAlgorithm {
        CryptoAlgorithm::Aes256Gcm
    }
    fn fips_attestation(&self) -> Option<FipsAttestation> {
        Some(FipsAttestation::new(
            "test-hsm",
            "Test FIPS module (not certified)",
            "TEST-0001",
        ))
    }
}

#[test]
fn provider_rewrap_migrates_algorithms_and_key_ids() {
    let old_provider = InMemoryKeyProvider::new("k1", [0x31; 32]);
    let new_provider =
        InMemoryKeyProvider::new("k1", [0x31; 32]).with_algorithm(CryptoAlgorithm::Aes256Gcm);
    let old_arc: Arc<dyn KeyProvider> = Arc::new(old_provider);
    let new_arc: Arc<dyn KeyProvider> = Arc::new(new_provider);

    let mut source = SimEnv::new(8101, FaultConfig::lossless());
    let mut engine = table_engine(&mut source, "data");
    insert_item(&mut engine, 1, "alpha");
    insert_item(&mut engine, 2, "beta");
    let mut repo = SimEnv::new(8102, FaultConfig::lossless());
    backup_table_engine(&mut source, &mut engine, &mut repo, "repo", &opts(&old_arc, false))
        .unwrap();

    let manifest = "repo/manifests/0000000000000001.manifest";
    let raw = read_bytes(&mut repo, manifest);
    assert_eq!(
        u32::from_le_bytes(raw[4..8].try_into().unwrap()),
        ENVELOPE_KEY_VERSION
    );
    assert_eq!(
        axion_crypto::envelope_key_algorithm(&raw).unwrap(),
        CryptoAlgorithm::XChaCha20Poly1305
    );

    let report = rewrap_repository(&mut repo, "repo", old_arc.as_ref(), new_arc.as_ref()).unwrap();
    assert_eq!(report.rotated_manifests, 1);
    assert!(report.rotated_blobs >= 1);
    let migrated = read_bytes(&mut repo, manifest);
    assert_eq!(
        u32::from_le_bytes(migrated[4..8].try_into().unwrap()),
        ENVELOPE_KEY_VERSION_AES256_GCM
    );
    assert_eq!(
        axion_crypto::envelope_key_algorithm(&migrated).unwrap(),
        CryptoAlgorithm::Aes256Gcm
    );
    verify_backup_with_provider(&mut repo, "repo", Some(1), old_arc.as_ref()).unwrap();
    verify_backup_with_provider(&mut repo, "repo", Some(1), new_arc.as_ref()).unwrap();

    let mut target = SimEnv::new(8103, FaultConfig::lossless());
    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "restored_aes",
        &RestoreOptions {
            backup_id: Some(1),
            target_lsn: None,
            key: None,
            key_provider: Some(Arc::clone(&new_arc)),
        },
    )
    .unwrap();
    let mut restored = TableEngine::open(&mut target, "restored_aes").unwrap();
    assert_eq!(item_ids(&mut restored), vec![1, 2]);

    let back = rewrap_repository(&mut repo, "repo", new_arc.as_ref(), old_arc.as_ref()).unwrap();
    assert_eq!(back.rotated_manifests, 1);
    let back_raw = read_bytes(&mut repo, manifest);
    assert_eq!(
        u32::from_le_bytes(back_raw[4..8].try_into().unwrap()),
        ENVELOPE_KEY_VERSION
    );
    verify_backup_with_provider(&mut repo, "repo", Some(1), old_arc.as_ref()).unwrap();

    let old = InMemoryKeyProvider::new("k1", [0x31; 32]).with_algorithm(CryptoAlgorithm::Aes256Gcm);
    let new = InMemoryKeyProvider::new("k2", [0x42; 32]).with_algorithm(CryptoAlgorithm::Aes256Gcm);
    rewrap_repository(&mut repo, "repo", &old, &new).unwrap();
    let raw_k2 = read_bytes(&mut repo, manifest);
    assert_eq!(axion_crypto::envelope_key_id(&raw_k2).unwrap(), "k2");
    assert_eq!(
        u32::from_le_bytes(raw_k2[4..8].try_into().unwrap()),
        ENVELOPE_KEY_VERSION_AES256_GCM
    );
    verify_backup_with_provider(&mut repo, "repo", Some(1), &new).unwrap();
    assert!(verify_backup_with_provider(&mut repo, "repo", Some(1), &old).is_err());
}

#[test]
fn raw_key_backup_aes_roundtrip_and_rewrap_migrates_algorithms() {
    let key: CryptoKey = [0x55; 32];
    let mut source = SimEnv::new(8201, FaultConfig::lossless());
    let mut engine = table_engine(&mut source, "data");
    insert_item(&mut engine, 7, "seven");
    let mut repo = SimEnv::new(8202, FaultConfig::lossless());
    let options = BackupOptions {
        incremental: false,
        key: Some(key),
        key_provider: None,
        algorithm: Some(CryptoAlgorithm::Aes256Gcm),
    };
    backup_table_engine(&mut source, &mut engine, &mut repo, "repo", &options).unwrap();
    let manifest = "repo/manifests/0000000000000001.manifest";
    let raw = read_bytes(&mut repo, manifest);
    assert_eq!(
        u32::from_le_bytes(raw[4..8].try_into().unwrap()),
        ENVELOPE_VERSION_AES256_GCM
    );
    assert_eq!(
        raw_envelope_algorithm(&raw).unwrap(),
        CryptoAlgorithm::Aes256Gcm
    );
    verify_backup(&mut repo, "repo", Some(1), Some(&key)).unwrap();

    let mut target = SimEnv::new(8203, FaultConfig::lossless());
    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "restored",
        &RestoreOptions {
            backup_id: Some(1),
            target_lsn: None,
            key: Some(key),
            key_provider: None,
        },
    )
    .unwrap();
    let mut restored = TableEngine::open(&mut target, "restored").unwrap();
    assert_eq!(item_ids(&mut restored), vec![7]);

    let mut xrepo = SimEnv::new(8204, FaultConfig::lossless());
    let legacy_options = BackupOptions {
        incremental: false,
        key: Some(key),
        key_provider: None,
        algorithm: None,
    };
    backup_table_engine(&mut source, &mut engine, &mut xrepo, "repo", &legacy_options).unwrap();
    let xmanifest = "repo/manifests/0000000000000001.manifest";
    let raw = read_bytes(&mut xrepo, xmanifest);
    assert_eq!(
        u32::from_le_bytes(raw[4..8].try_into().unwrap()),
        ENVELOPE_VERSION
    );
    let mut migrate = RewrapOptions::with_keys(key, key);
    migrate.new_algorithm = Some(CryptoAlgorithm::Aes256Gcm);
    let report = rewrap_repository_with_options(&mut xrepo, "repo", &migrate).unwrap();
    assert_eq!(report.rotated_manifests, 1);
    assert!(report.rotated_blobs >= 1);
    let migrated = read_bytes(&mut xrepo, xmanifest);
    assert_eq!(
        u32::from_le_bytes(migrated[4..8].try_into().unwrap()),
        ENVELOPE_VERSION_AES256_GCM
    );
    verify_backup(&mut xrepo, "repo", Some(1), Some(&key)).unwrap();

    let noop = RewrapOptions::with_keys(key, key);
    let report = rewrap_repository_with_options(&mut xrepo, "repo", &noop).unwrap();
    assert_eq!(report.rotated(), 0);
    verify_backup(&mut xrepo, "repo", Some(1), Some(&key)).unwrap();

    let _ = decrypt_file(&mut xrepo, xmanifest, &key).unwrap();
    let mut tampered = migrated.clone();
    tampered[4..8].copy_from_slice(&ENVELOPE_VERSION.to_le_bytes());
    let mut f = xrepo.open_file(xmanifest).unwrap();
    f.set_len(0).unwrap();
    f.write_all_at(0, &tampered).unwrap();
    f.sync_all().unwrap();
    drop(f);
    assert!(decrypt_file(&mut xrepo, xmanifest, &key).is_err());
}

#[test]
fn strict_fips_attested_provider_backs_up_and_restores_aes() {
    let provider = Arc::new(AttestedAesProvider {
        inner: InMemoryKeyProvider::new("fk", [0x66; 32]),
    });
    let dyn_provider: Arc<dyn KeyProvider> = provider.clone();
    let mut source = SimEnv::new(8301, FaultConfig::lossless());
    let mut engine = table_engine(&mut source, "data");
    insert_item(&mut engine, 9, "nine");
    let mut repo = SimEnv::new(8302, FaultConfig::lossless());
    backup_table_engine(&mut source, &mut engine, &mut repo, "repo", &opts(&dyn_provider, false))
        .unwrap();
    let raw = read_bytes(&mut repo, "repo/manifests/0000000000000001.manifest");
    assert_eq!(
        u32::from_le_bytes(raw[4..8].try_into().unwrap()),
        ENVELOPE_KEY_VERSION_AES256_GCM
    );
    verify_backup_with_provider(&mut repo, "repo", Some(1), provider.as_ref()).unwrap();
    let mut target = SimEnv::new(8303, FaultConfig::lossless());
    restore_backup(
        &mut repo,
        "repo",
        &mut target,
        "restored",
        &RestoreOptions {
            backup_id: Some(1),
            target_lsn: None,
            key: None,
            key_provider: Some(Arc::clone(&dyn_provider)),
        },
    )
    .unwrap();
    let mut restored = TableEngine::open(&mut target, "restored").unwrap();
    assert_eq!(item_ids(&mut restored), vec![9]);

    let strict_soft: Arc<dyn KeyProvider> = Arc::new(
        InMemoryKeyProvider::new("fk", [0x66; 32])
            .with_algorithm(CryptoAlgorithm::Aes256Gcm)
            .with_policy(FipsPolicy::fips_strict()),
    );
    let err = backup_table_engine(
        &mut source,
        &mut engine,
        &mut SimEnv::new(8304, FaultConfig::lossless()),
        "repo",
        &opts(&strict_soft, false),
    )
    .unwrap_err();
    assert!(err.to_string().contains("FIPS mode"), "got {err}");

    let legacy = InMemoryKeyProvider::new("fk", [0x66; 32]);
    let mut env = SimEnv::new(8305, FaultConfig::lossless());
    let (_, old) = axion_crypto::envelope_seal(&mut env, &legacy, b"aad", b"secret").unwrap();
    let plain = axion_crypto::envelope_open(&mut env, &legacy, b"aad", &old).unwrap();
    let (_, migrated) =
        axion_crypto::envelope_seal(&mut env, provider.as_ref(), b"aad", &plain).unwrap();
    assert_eq!(
        u32::from_le_bytes(migrated[4..8].try_into().unwrap()),
        ENVELOPE_KEY_VERSION_AES256_GCM
    );
}
