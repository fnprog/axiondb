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

# encrypted data directory: pass the data-at-rest key (same semantics as axion serve)
# separately from the backup repository key (--key / --key-file / --key-env)
cargo run -p axion-cli -- backup create --data-dir ./encrypted_data --repo ./axion_backup \
  --data-key-env AXION_DATA_KEY --key <separate-backup-hex64>
cargo run -p axion-cli -- restore --repo ./axion_backup --data-dir ./restored \
  --data-key-file ./data.key --key <separate-backup-hex64>

# verify / repair an encrypted data directory offline (must pass the data key)
cargo run -p axion-cli -- verify --data-dir ./encrypted_data --prefix axion \
  --data-key-env AXION_DATA_KEY
cargo run -p axion-cli -- verify --data-dir ./encrypted_data --prefix axion --repair \
  --data-key-env AXION_DATA_KEY
```

`--data-key-file <path>` and `--data-key-env <var>` accept the same single 64-hex
XChaCha20-Poly1305 key as `axion serve` (`data_key_file` / `data_key_env`); they are mutually
exclusive and short/non-hex/empty keys are rejected. When a data key is supplied, the data
`OsEnv` is wrapped in `axion_crypto::EncryptedEnv<OsEnv>` and the generic `TableEngine`,
backup, restore, verify, and repair paths run unchanged. Backups of an encrypted data
directory can be stored plaintext or under a separate backup `--key`/`--key-file`/`--key-env`;
restoring into an encrypted target writes encrypted files readable only with the same data
key. When no data key is supplied, plaintext behavior is unchanged.

The CLI operates on local directories through `OsEnv`; online server usage should call the
library while holding the same `TableEngine` lock as the PGWire committer (or snapshot a
paused/stopped data directory). `axion restore` reopens the restored `TableEngine` to validate
the catalog/WAL before reporting success.

### Data-directory lock guard

`axion serve` and the offline CLI commands (`backup create`, `restore`, and `verify`/repair)
acquire a non-blocking exclusive advisory `flock` on `<data_dir>/.axion.lock` and hold it for
the process lifetime (Unix). A server + offline command, two servers, or two offline commands
targeting the same data directory fail fast with a clear "locked by another AxionDB process"
error instead of interleaving writes. `restore` locks its target data directory, and the lock
file is ignored by verification and restore emptiness/cleanup checks. `axion serve` releases
the lock on graceful shutdown or process exit. On non-Unix platforms the lock is a no-op
fallback, so operators must enforce single-writer access there.

### Restore target safety

`axion restore` refuses to write into a non-empty target data directory (any file other than
`.axion.lock`) unless `--force` is explicitly passed. This prevents accidental overwrites of
an existing data directory. With `--force`, the existing restore cleanup rules still apply:
files owned by the target `--prefix` are overwritten or removed as stale, while unrelated files
in the target directory are left untouched. Restore still stages all verified contents and
renames files; use a fresh directory for normal restores.

## Determinism & Testing

All repository I/O goes through `Environment` and `StorageFile`; retries handle
`IoError::Interrupted`, hashing is deterministic (CRC32C + FNV-64), and encrypted backup
nonces come from `Environment::random_u64()`. Integration tests cover full/incremental
chains, blob reuse, PITR/LSN restore and chain selection, corruption/missing blobs,
malformed manifests, wrong/missing keys, injected write/sync interrupts, crash durability,
stale temp cleanup, `RowStore` snapshot backups, `SimEnv` and `OsEnv` roundtrips, retention
scheduling, and byte-identical deterministic backups.

## Limitations

- Restore refuses non-empty target directories unless `--force`; with `--force`, restoring
  over an existing target prefix replaces files via staged renames and then removes stale
  prefix-owned (never unrelated) files. The multi-file rename/cleanup phase is not a single
  atomic filesystem transaction. A crash in that narrow window can leave a mixed set, so retry
  the restore (completed manifests remain self-contained and verified).
- The process guard is an advisory `flock` on `<data_dir>/.axion.lock` for `axion serve` and
  offline CLI commands; it cannot stop non-cooperating processes or filesystems that do not
  support `flock`, and is a no-op on non-Unix platforms.
- Restore stages all verified file contents in memory; very large databases may need a
  streaming variant.
- PITR can only roll back within WAL segments covered by retained backups; a target earlier
  than every retained `checkpoint_lsn` returns an error.
- Manifest `schemas` reflect catalog state at backup time, not earlier PITR schema versions;
  restored physical files hold the authoritative catalog for the selected LSN.
- Incremental manifests are self-contained file lists (blob dedupe by content hash); there is
  no block-level delta encoding or remote object-store transfer layer.
