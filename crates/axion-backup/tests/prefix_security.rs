use axion_backup::{
    list_backups, prune_backups, restore_backup, restore_backup_local, rewrap_repository,
    verify_backup, BackupError, RestoreOptions,
};
use axion_crypto::InMemoryKeyProvider;
use axion_hal::{FaultConfig, SimEnv};
use axion_schema::TableEngine;

#[test]
fn malicious_backup_prefixes_and_restore_targets_are_rejected() {
    let bad_prefixes = ["../escape", "a/b", "a\\b", ".", "..", "bad\0prefix", "bad\nprefix"];
    for bad in bad_prefixes {
        let mut repo = SimEnv::new(77, FaultConfig::lossless());
        let mut target = SimEnv::new(78, FaultConfig::lossless());
        let mut source_env = SimEnv::new(79, FaultConfig::lossless());
        let options = RestoreOptions::default();

        let err = list_backups(&mut repo, bad, None).unwrap_err();
        assert!(
            matches!(err, BackupError::InvalidArgument(_)),
            "list_backups accepted prefix {bad:?}: {err:?}"
        );
        let err = prune_backups(&mut repo, bad, 1, None).unwrap_err();
        assert!(matches!(err, BackupError::InvalidArgument(_)));
        let err = verify_backup(&mut repo, bad, None, None).unwrap_err();
        assert!(matches!(err, BackupError::InvalidArgument(_)));
        let err = restore_backup(&mut repo, bad, &mut target, "axion", &options).unwrap_err();
        assert!(matches!(err, BackupError::InvalidArgument(_)));
        let err = restore_backup_local(&mut repo, bad, "axion", &options).unwrap_err();
        assert!(matches!(err, BackupError::InvalidArgument(_)));
        let err = restore_backup(&mut repo, "repo", &mut target, bad, &options).unwrap_err();
        assert!(
            matches!(err, BackupError::InvalidArgument(_)),
            "target {bad:?}: {err:?}"
        );
        let old_provider = InMemoryKeyProvider::new("old", [1u8; 32]);
        let new_provider = InMemoryKeyProvider::new("new", [2u8; 32]);
        let err = rewrap_repository(
            &mut repo,
            bad,
            &old_provider as &dyn axion_crypto::KeyProvider,
            &new_provider as &dyn axion_crypto::KeyProvider,
        )
        .unwrap_err();
        assert!(
            matches!(err, BackupError::InvalidArgument(_)),
            "rewrap {bad:?}: {err:?}"
        );
        // A malicious storage prefix is also rejected before engine open.
        assert!(TableEngine::open(&mut source_env, bad).is_err());
    }
}
