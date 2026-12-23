# Backup, Restore & DR (`axion-backup`)

`axion-backup` adds std-only offline/online backup, incremental chains, point-in-time
restore, integrity verification, retention pruning, and optional envelope encryption on
top of `axion-hal`, `axion-storage`, `axion-schema`, `axion-wal`, and `axion-crypto`.
Kernel crates remain dependency-free; the only non-std dependency is the workspace edge
crate `axion-crypto` (XChaCha20-Poly1305 envelopes).

## Repository Layout

```text
<repo>/
  manifests/<backup_id:016>.manifest   # atomic commit marker (CRC32C + optional AXCE envelope)
  blobs/<mode>-<size>-<crc32c>-<fnv64> # content-addressed physical files (plaintext or encrypted)
```

Each manifest is self-contained and records:

- backup id, parent id, chain id, full vs incremental kind, monotonic creation tick;
- `checkpoint_lsn`, `backup_lsn`, and `wal_generation` (the restore/PITR basis);
- catalog format version, schema version, schema fingerprint, and encoded `TableSchema` snapshots;
- physical file references with suffix (`.manifest`, `.sst.<id>`, `.wal.<gen>`, `.snap.<lsn>`),
  file kind, size, CRC32C, FNV-64, blob key, and encryption flag.

Backups are committed only when the manifest is atomically renamed into `manifests/` after
all blobs are synced. Interrupted/crashed backups leave at most `.tmp` files or unreferenced
blobs, which are ignored by listing/restore and cleaned by pruning.

## Library API

- `backup_table_engine(source_env, &mut engine, repo_env, repo_prefix, &BackupOptions)` —
  online-consistent snapshot of a `TableEngine`: flushes/syncs the active WAL, then copies
  the active LSM manifest/SSTs/WAL plus catalog schemas. The engine remains open and writable.
- `backup_row_store(source_env, &mut store, repo_env, repo_prefix, &BackupOptions)` —
  copies the active `RowStore` manifest, snapshot (`.snap.<lsn>`), and WAL segment.
- `BackupOptions { incremental, key }` — `incremental` reuses blobs from existing backups
  when content matches and records the latest backup as parent; `key` enables XChaCha20-Poly1305
  envelopes for blobs and manifest.
- `restore_backup(repo_env, repo_prefix, target_env, target_prefix, &RestoreOptions)` —
  verifies every schema/blob (size, CRC32C, FNV-64, encrypted envelope authentication) before
  writing staged `.tmp` files, renames manifest last, cleans stale files owned by
  `target_prefix`, and returns a `RestoreReport`.
- `RestoreOptions { backup_id, target_lsn, key }` — restore a specific backup, the latest, or
  the latest backup whose `[checkpoint_lsn, backup_lsn]` covers `target_lsn`. PITR truncates
  the restored WAL to `target_lsn`; if the target predates a backup's checkpoint, older
  backups in the chain are selected automatically.
- `list_backups`, `verify_backup`, `backup_chain`, `prune_backups`,
  `RetentionPolicy { keep_last }`, `BackupSchedule`, and `scheduled_table_backup` — inventory,
  integrity checking, parent chain, retention pruning (manifests + unreferenced blobs + temp
  files), and deterministic tick-based scheduling over `Environment::now`.

Errors are returned as `BackupError` (`Io`, `MalformedManifest`, `UnsupportedVersion`,
`CorruptBackup`, `NotFound`, `Encryption`, `Schema`, `InvalidArgument`). Manifest decoding is
bounds-checked and rejects bad magic/version/CRC, inconsistent kind/parent, duplicate or
unsafe suffixes, invalid blob names, and trailing bytes.

## CLI

```sh
# full or incremental backup of a data directory (prefix defaults to "axion")
cargo run -p axion-cli -- backup create --data-dir ./axion_data --repo ./axion_backup --prefix axion
cargo run -p axion-cli -- backup create --data-dir ./axion_data --repo ./axion_backup --incremental

# inventory / verify / retention
cargo run -p axion-cli -- backup list --repo ./axion_backup
cargo run -p axion-cli -- backup verify --repo ./axion_backup [--backup-id 2]
cargo run -p axion-cli -- backup prune --repo ./axion_backup --keep 3

# restore latest, a specific backup, or a point-in-time LSN
cargo run -p axion-cli -- restore --repo ./axion_backup --data-dir ./restored
cargo run -p axion-cli -- restore --repo ./axion_backup --data-dir ./restored --backup-id 2 --target-lsn 42

# 32-byte key as 64 hex characters for encrypted backup/restore
cargo run -p axion-cli -- backup create --data-dir ./axion_data --repo ./axion_backup --key <hex64>
cargo run -p axion-cli -- restore --repo ./axion_backup --data-dir ./restored --key <hex64>
```

The CLI operates on local directories through `OsEnv`; online server usage should call the
library while holding the same `TableEngine` lock as the PGWire committer (or snapshot a
paused/stopped data directory). `axion restore` reopens the restored `TableEngine` to validate
the catalog/WAL before reporting success.

## Determinism & Testing

All repository I/O goes through `Environment` and `StorageFile`; retries handle
`IoError::Interrupted`, hashing is deterministic (CRC32C + FNV-64), and encrypted backup
nonces come from `Environment::random_u64()`. Integration tests cover full/incremental
chains, blob reuse, PITR/LSN restore and chain selection, corruption/missing blobs,
malformed manifests, wrong/missing keys, injected write/sync interrupts, crash durability,
stale temp cleanup, `RowStore` snapshot backups, `SimEnv` and `OsEnv` roundtrips, retention
scheduling, and byte-identical deterministic backups.

## Limitations

- Restoring over an existing target prefix replaces files via staged renames and then removes
  stale prefix-owned files; the multi-file rename/cleanup phase is not a single atomic
  filesystem transaction. A crash in that narrow window can leave a mixed set, so retry the
  restore (completed manifests remain self-contained and verified).
- Restore stages all verified file contents in memory; very large databases may need a
  streaming variant.
- PITR can only roll back within WAL segments covered by retained backups; a target earlier
  than every retained `checkpoint_lsn` returns an error.
- Manifest `schemas` reflect catalog state at backup time, not earlier PITR schema versions;
  restored physical files hold the authoritative catalog for the selected LSN.
- Incremental manifests are self-contained file lists (blob dedupe by content hash); there is
  no block-level delta encoding or remote object-store transfer layer.
