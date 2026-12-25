# Backup, Restore & DR (`axion-backup`)

`axion-backup` adds std-only offline/online backup, incremental chains, point-in-time
restore, integrity verification, retention pruning, and optional envelope encryption on
top of `axion-hal`, `axion-storage`, `axion-schema`, `axion-wal`, and `axion-crypto`.
Kernel crates remain dependency-free; the only non-std dependency is the workspace edge
crate `axion-crypto` (XChaCha20-Poly1305 default or explicit AES-256-GCM self-describing envelopes; see `docs/fips-kms.md`).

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
- graph sidecars `graph.snap` and `graph.wal` are captured when present under the source
  data directory as `BackupFileKind::Sidecar` entries (tag 5, suffix `graph.*`, CRC/blob
  verified and optionally repository-encrypted like other files). Restore writes sidecars
  at the data-directory root (not under the engine prefix) and removes stale previous
  `graph.snap`/`graph.wal`; restored graph files are validated lazily by graph open (`axion
  restore` still validates the SQL engine). Graph sidecars are not coupled to `--target-lsn`
  SQL PITR (the backup-time graph state is restored). `axion rekey` and encrypted data-dir
  workflows re-encrypt and verify graph sidecars/WAL with the new data key;
- physical file references with suffix (`.manifest`, `.sst.<id>`, `.wal.<gen>`, `.snap.<lsn>`),
  file kind, size, CRC32C, FNV-64, blob key, and encryption flag.

Backups are committed only when the manifest is atomically renamed into `manifests/` after
all blobs are synced. Interrupted/crashed backups leave at most `.tmp` files or unreferenced
blobs, which are ignored by listing/restore and cleaned by pruning.

## Library API

- `backup_table_engine(source_env, &mut engine, repo_env, repo_prefix, &BackupOptions)` —
  online-consistent snapshot of a `TableEngine`: flushes/syncs the active WAL, then copies
  the active LSM manifest/SSTs/WAL plus catalog schemas. The engine remains open and writable.
  `source_env` may be a separate read environment rooted at the same data dir (plaintext or
  `EncryptedEnv`); it is only used for physical file reads.
- `prepare_table_engine_backup(&mut engine, source_root, data_key, progress)` /
  `commit_prepared_backup(prepared, repo_env, repo_prefix, &BackupOptions, progress)` —
  two-phase split for minimal lock hold. `prepare` runs under the caller's engine exclusive
  lock: it rejects active transactions, flushes/syncs the WAL, captures snapshot metadata
  (`BackupMetadata`: LSNs, WAL generation, catalog versions/fingerprint, encoded schemas),
  creates a per-job staging directory, hardlinks immutable active SSTs (copy fallback when
  hardlinks are unsupported/cross-device), and copies the mutable `.manifest` and active WAL
  bytes. For encrypted data directories (`data_key = Some`), raw `EncryptedEnv` bytes are
  preserved unchanged and read back through an `EncryptedEnv` using the same key; the source
  directory is never modified. `commit_prepared_backup` runs outside the engine lock:
  reads the staged snapshot (plaintext or same-key `EncryptedEnv`), writes/encrypts blobs and
  the manifest, reports `copying`/`committing`/`complete`, and removes the staging directory
  on success, failure, or cancellation. Dropping a `PreparedBackup` also removes its staging
  directory; a cancelled prepare cleans up before returning. Restores/verification are
  unchanged because the committed repository format is identical.
- `backup_table_engine_owned(&mut engine, repo_env, repo_prefix, &BackupOptions)` — same
  online backup for an engine opened with `open_owned*`; temporarily borrows the engine's own
  (possibly encrypted) environment and always restores it before returning.
- `backup_table_engine_with_progress` / `backup_table_engine_owned_with_progress` (and
  `backup_row_store_with_progress`) — same signatures plus a progress callback receiving
  `BackupProgress { phase, files, bytes, blobs_written, blobs_reused }` with phases
  `preparing`, `staging` (prepared-snapshot staging), `copying`, `committing`, `complete`.
  Returning `false` cooperatively cancels
  between files/blobs with `BackupError::Cancelled`; a cancelled or failed backup never writes
  a new manifest (content-addressed blobs may remain for pruning). Existing
  `backup_table_engine*` signatures stay unchanged and always complete.
- `backup_row_store(source_env, &mut store, repo_env, repo_prefix, &BackupOptions)` —
  copies the active `RowStore` manifest, snapshot (`.snap.<lsn>`), and WAL segment.
- `BackupOptions { incremental, key, key_provider }` — `incremental` reuses blobs from
  existing backups when content matches and records the latest backup as parent; `key` enables
  XChaCha20-Poly1305 or AES-256-GCM envelopes for blobs/manifests (`algorithm` selects
  writes; restore/list/verify auto-detect versions); `key_provider` enables envelope encryption
  and rotation through a `KeyProvider` (takes precedence over `key`). `list_backups_with_options`
  lists manifests using the same selection.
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
`CorruptBackup`, `NotFound`, `Encryption`, `Schema`, `InvalidArgument`, `Cancelled`). Manifest decoding is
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

The CLI operates on local directories through `OsEnv`; online server usage calls the library
under the same `TableEngine` mutex as SQL execution only for snapshot staging, then commits
outside that lock (see `POST /backups` below).
`axion restore` reopens the restored `TableEngine` to validate the catalog/WAL before
reporting success.

## Online Server Backups (`axion serve`)

`PgServerConfig` accepts `online_backup` (`OnlineBackupConfig`) with methods
`with_online_backup(...)` / `with_online_backup_repo(...)`. Configuration covers:

- `repo_dir`: backup repository directory (same layout as offline `--repo`);
- `prefix`: storage prefix metadata (default `axion`; the engine's active storage prefix
  files are captured by `backup_table_engine`);
- `incremental`: default kind for backups when the request does not specify one;
- `async_default`: default for `POST /backups` when the request omits `async` (default
  `false`, preserving synchronous behavior);
- `max_job_history`: maximum job records retained for `/backups/jobs` (default 100;
  oldest finished jobs are pruned first, never active jobs);
- `jobs_file` (builder `with_jobs_file`; CLI `online_backup_jobs_file` /
  `--online-backup-jobs-file`; `PgServerConfig::with_online_backup_jobs_file`): optional
  durable JSON job history file. It is loaded at bind (missing file is initialized empty;
  corrupt/invalid content fails bind closed and is left untouched for recovery). Writes are
  atomic temp+fsync+rename with mode `0600` on Unix, bounded by `max_job_history`, and
  include queued/running progress snapshots. Terminal records are restored as-is; persisted
  `queued`/`running` records are restored as terminal `failed` with error
  `"backup job interrupted by server restart"` and a finish timestamp. `next_job_id` remains
  monotonic across restarts;
- `key` (raw 32-byte key) or `key_provider` (`Arc<dyn KeyProvider>`) for encrypted backups;
- optional `source_data_dir` / `source_data_key` for a separate read source environment when
  the engine was not opened with `open_owned*` (for example plaintext `OsEnv` or
  `EncryptedEnv<OsEnv>`). When the engine owns its environment (as `axion serve` does), its
  own environment is used, so plaintext and encrypted data dirs both work without reopening.

`PgServer` retains an `Arc<Mutex<TableEngine<E>>>` (the same mutex the PGWire group committer
uses), exposes `run_exclusive` for safe engine-locked work, and `create_online_backup`.
The admin HTTP endpoints require the admin bearer token like other non-health routes:

- `POST /backups` — creates a backup. Optional JSON body
  `{"incremental":true|false,"async":true|false}` overrides the configured defaults.
  * Synchronous (default, `async:false` or omitted): acquires the engine mutex for the
    prepare/staging window (active-transaction check, WAL flush/sync, metadata/catalog
    capture, hardlink of immutable SSTs, copy of mutable manifest/WAL) and releases it
    before repository blob copy/encryption/manifest commit. SQL queries and writes pause
    only during that staging window; the longer copy/commit phase runs concurrently with
    SQL. If a `source_data_dir` is not configured or staging setup is unavailable, the
    legacy fallback holds the engine mutex for the entire copy/commit (SQL pauses for the
    whole backup). Returns `201 Created` with
    `{backup_id, kind, checkpoint_lsn, backup_lsn, files, blobs_written, blobs_reused}`.
    Any active session transaction is rejected with `409 Conflict`.
  * Asynchronous (`async:true`, or omitted when `async_default` is enabled): returns
    `202 Accepted` immediately without locking the engine or blocking HTTP, with a job record
    `{job_id, state, incremental, location, progress:{phase,files,bytes,blobs_written,blobs_reused},
    created_at_ms, started_at_ms, finished_at_ms, result, error}` (`location` is the backup
    repository directory). A background worker thread acquires the same engine mutex for the
    prepare/staging window, then releases it before repository copy/encrypt/commit, so SQL
    resumes during the long commit phase; a queued job waits for the lock. Active
    transactions are rejected when the worker starts (the job transitions to `failed` with
    a safe error instead of taking an inconsistent snapshot). Job states are `queued`,
    `running`, `succeeded`, `failed`, `cancelled` with monotonic numeric `job_id`s and
    wall-clock millisecond timestamps. Progress phases are
    `preparing`/`staging`/`copying`/`committing`/`complete`.
    Returns `400 Bad Request` when online backup is not configured or the body is invalid.
  * Success/failure/cancellation increments `pgwire_online_backups_total` (success),
    `pgwire_online_backup_failures_total` (failed jobs / synchronous failures),
    `pgwire_online_backup_jobs_created_total`,
    `pgwire_online_backup_jobs_completed_total{state="succeeded|failed|cancelled"}`,
    `pgwire_online_backup_jobs_cancel_requests_total`,
    `pgwire_online_backup_jobs_restored_total`,
    `pgwire_online_backup_jobs_interrupted_total`,
    `pgwire_online_backup_jobs_persisted`, and appends secret-free audit entries.
    Errors never include keys or tokens. `GET /config` reports
    `online_backup_configured`, `online_backup_jobs_file_configured`, and
    `online_backup_jobs` (retained record count).
- `GET /backups` — lists repository manifests (`{"backups":[...]}` sorted by backup id) using
  the configured key/provider; `404` when online backup is not configured, `500` on repository
  key/I/O errors.
- `GET /backups/jobs` — lists retained background jobs in ascending `job_id` order
  (`{"jobs":[...]}`); `404` when online backup is not configured.
- `GET /backups/jobs/{id}` — returns one job record with its latest progress snapshot and
  result/error; `404` for an unknown or pruned job id, `400` for a non-numeric id.
- `POST /backups/jobs/{id}/cancel` — requests cooperative cancellation of a `queued` or
  `running` job (returns `200` with the job record; cancellation takes effect between
  files/blobs and never commits a new manifest, though unreferenced content-addressed blobs
  may remain for `backup prune`). Terminal jobs return `409 Conflict`; unknown ids return
  `404 Not Found`. The job finishes in state `cancelled`. The progress callback observes
  cancellation cooperatively, so a single in-flight file/blob completes before stopping.

CLI configuration (`axion serve --config serve.json` or flags):
`online_backup_repo`, `online_backup_prefix`, `online_backup_incremental`,
`online_backup_async` (`--online-backup-async`, default `false`), `online_backup_max_jobs`
(`--online-backup-max-jobs`, default `100`, must be `> 0`), `online_backup_jobs_file`
(`--online-backup-jobs-file <path>`, optional durable job history JSON; validated as a
regular-file path and unique among state files), `online_backup_key_file` /
`online_backup_key_env` (backup key ring; mutually exclusive).
The source environment reuses the server's `data_key_file` / `data_key_env` key. The
repository directory is validated before bind (must not be a file), and key rings are loaded
and validated at startup.

Examples:

```sh
# synchronous backup (SQL pauses only during the staging window)
curl -fsS -X POST http://127.0.0.1:9090/backups \
  -H "Authorization: Bearer $AXION_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"incremental":true}'
curl -fsS http://127.0.0.1:9090/backups \
  -H "Authorization: Bearer $AXION_ADMIN_TOKEN"

# asynchronous background job (returns 202 immediately; SQL pauses only during staging)
curl -fsS -X POST http://127.0.0.1:9090/backups \
  -H "Authorization: Bearer $AXION_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"incremental":true,"async":true}'
# -> 202 {"job_id":1,"state":"queued","location":"/var/backups/axion",...}
curl -fsS http://127.0.0.1:9090/backups/jobs \
  -H "Authorization: Bearer $AXION_ADMIN_TOKEN"
curl -fsS http://127.0.0.1:9090/backups/jobs/1 \
  -H "Authorization: Bearer $AXION_ADMIN_TOKEN"
# -> 200 {"job_id":1,"state":"running","progress":{"phase":"copying","files":...},...}
curl -fsS -X POST http://127.0.0.1:9090/backups/jobs/1/cancel \
  -H "Authorization: Bearer $AXION_ADMIN_TOKEN"
# -> 200 {...}; job later reports state cancelled and no manifest is committed
```

All non-health admin routes, including the backup job endpoints, require the admin bearer
token when `admin_token` or scoped `admin_tokens` are configured (`401 Unauthorized` missing/wrong, `403 Forbidden` without `read` for GET `/backups*` or `backup` for POST `/backups*`).

`axion serve` still holds the exclusive `.axion.lock` for its lifetime; online backups run
inside the server process, acquire the engine lock only for snapshot staging, and do not try
to reacquire `.axion.lock`, so they do not conflict with it. Offline CLI commands still fail fast while the server is
running, as intended. The scheduled systemd script (`deploy/systemd/axion-backup.sh`) that
briefly stops/restarts `axion.service` and runs offline backup/verify/prune remains a valid
option; online backups can be triggered separately via `POST /backups` (for example from a
timer/curl) and produce the same repository format readable by offline `backup list|verify|
restore`/`prune`.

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

## Network DR Agent (`axion-dr-agent`)

`axion-dr-agent` is an edge crate/binary providing backup-repository replication over TCP
without adding dependencies to `axion-backup` or any kernel crate (it uses the workspace
`rustls`/`rustls-pemfile`/`ring` crates only for optional TLS/mTLS; no async runtime). The
primary host runs the read-only repository server next to its backup writer (for example
`axion serve` with `online_backup_repo`); the standby host polls it and keeps a local
repository plus resume state. Both processes can run on separate hosts.

```sh
# Primary (read-only server for a repository; atomic manifest writes are safe while backups run)
# Prefer --token-file (0600) or --token-env; --token is compatible but visible in argv.
cargo run -p axion-dr-agent -- primary --repo ./axion_backup \
  --listen 10.0.0.10:7654 --token-file /etc/axion/dr.token \
  [--max-clients 16] [--io-timeout-secs 30] [--max-manifest-bytes 67108864] \
  [--tls-cert server-chain.pem --tls-key server-key.pem [--tls-ca client-ca.pem]] \
  [--fence-file /shared/axion.fence] [--lease-file /shared/axion.lease]

# Standby (poll loop; key flags are required to verify/decrypt encrypted repositories)
cargo run -p axion-dr-agent -- standby --primary primary-host:7654 \
  --token-file /etc/axion/dr.token --repo ./axion_backup_standby --state ./standby.state \
  [--interval-secs 30] [--once] \
  [--key <hex64> | --key-file <path> | --key-env <var>] \
  [--tls-ca ca.pem [--tls-server-name primary.example.com] \
   [--tls-client-cert client.pem --tls-client-key client-key.pem] | --tls-insecure] \
  [--fence-file <path>] [--lease-file <path>] \
  [--auto-promote [--auto-promote-failures <n>]]

# Promotion (offline on the standby host; target directory must be empty)
cargo run -p axion-dr-agent -- promote --repo ./axion_backup_standby \
  --data-dir ./axion_promoted --prefix axion [--backup-id <id>] \
  [--key <hex64> | --key-file <path> | --key-env <var>] \
  [--data-key-file <path> | --data-key-env <var>]
```

### Protocol (version 2)

The protocol is authenticated, framed, and read-only from the client side. Every frame is
`u32` big-endian payload length (`1..=1 MiB`), one message-type byte, then the payload;
integers are big-endian and strings are `u32` length + UTF-8 bytes. Rejected/oversized
frames, malformed payloads, and trailing bytes close or error the request.

1. Client `HELLO` (`0x01`): magic `AXDR`, protocol version `2`, token (`u32` length +
   bytes), client epoch (`u64`). The server checks the token in constant time first; an
   unauthenticated client can never fence the primary. After auth it refuses with
   `ERROR`/`ERR_FENCED` if the local fence file marks it promoted/fenced, or if the
   authenticated client epoch is higher (persisting a durable promoted fence marker at that
   epoch first). Otherwise it replies `HELLO_OK` (`0x81`) with protocol version, max chunk
   (`64 KiB`), max manifest bytes, and current epoch (`u64`).
2. `HEALTH` (`0x02`) -> `HEALTH_OK` (`0x82`): protocol version, read-only flag, agent
   version, uptime seconds, and current epoch (`u64`).
3. `LIST_MANIFESTS` (`0x03`) -> `LIST_OK` (`0x83`): count then sorted `(backup_id, raw
   manifest length, CRC32C)` entries. Only `manifests/<16-hex>.manifest` files are listed;
   `.tmp` files and unreferenced blobs are ignored.
4. `GET_MANIFEST` (`0x04`, `u64` id) -> `MANIFEST_START` (`0x84`: size, CRC32C), `CHUNK`
   (`0x06`, up to 64 KiB), `END` (`0x07`), or `ERROR`.
5. `GET_BLOB` (`0x05`, blob name) -> `BLOB_START` (`0x85`: raw stored size, CRC32C),
   `CHUNK`, `END`, or `ERROR`. Blob names are validated against path traversal; blobs are
   streamed from the opened file handle (atomic renames/pruning do not corrupt reads).

`ERROR` (`0x7f`) is `u16` code + string: bad magic/version/unauthorized/bad request/not
found/too large/busy/internal/fenced (`9`). A fenced primary rejects all requests (including
existing connections on their next frame) and refuses to restart on a promoted fence file.
Server limits: one authenticated request loop per connection, `--max-clients` cap (busy
error when full), socket read/write timeouts, 1 MiB maximum frame, 512-byte token, 64 MiB
default max manifest size, and a 50,000 manifest list cap. Only the frame types above are
accepted; there are no write/delete requests.

### TLS / mTLS and token handling

- **Primary TLS**: `--tls-cert` + `--tls-key` are required together and switch the listener
  to blocking rustls TLS (no plaintext fallback). Adding `--tls-ca <client-ca-pem>` requires
  and verifies client certificates (mTLS). Bad/unreadable/mismatched PEM files fail startup.
- **Standby TLS**: `--tls-ca <ca-pem>` enables certificate + hostname verification using
  `--tls-server-name` (default: host part of `--primary`; IP SANs work for IP hosts).
  `--tls-client-cert`/`--tls-client-key` present a client identity for mTLS. Missing CA,
  bad CA, wrong hostname, untrusted/missing client cert, and handshake failures fail closed
  with no manifests fetched. `--tls-insecure` is an explicit test-only hook that disables
  verification (prints a warning); it is never implied.
- **Tokens**: `--token-file <path>` (Unix: regular file, mode `& 0o077 == 0`, i.e. `0600`
  or stricter; trailing CR/LF stripped), `--token-env <var>`, and legacy `--token <secret>`
  (still supported for compatibility but visible in process args and warns on stderr) are
  mutually exclusive. Comparison is constant-time. Token values are not logged and are
  redacted from `Debug` output and error messages.

### Fencing, leases, auto-promotion, and promotion

- **Fence metadata**: `<repo>/.axion-fence` (or `--fence-file`) stores `epoch: u64` +
  `promoted: bool` with magic/version/CRC and atomic synced writes. A fresh primary starts
  at epoch `1` and persists it (the primary needs write access to the fence path; use
  `--fence-file` outside a read-only repository mount). The primary re-reads the fence file on each handshake/request;
  a promoted marker or higher epoch fences it and persists a promoted marker. Standby state
  (version 2; version-1 state decodes with epoch 0) also records epoch/promoted, and the
  standby mirrors the authoritative primary epoch into its repository fence file.
- **Lease and auto-promote**: `primary --lease-file <path>` holds a nonblocking exclusive
  advisory `flock` while serving; a second primary using the same lease fails to start.
  `standby --auto-promote` requires `--lease-file <path>` and (in loop mode) after
  `--auto-promote-failures <n>` consecutive unreachable/I/O failed polls (default 3;
  auth/config/protocol/conflict errors never auto-promote) attempts the same exclusive
  lease. If the lease is held (for example by a still-live primary on shared
  storage) it does not promote. If acquired, it increments the epoch beyond the known
  epoch/default primary epoch, atomically writes `promoted=true` to its fence file/state,
  keeps holding the lease, stops syncing, and refuses old-primary replication. `--once`
  remains a single poll and does not run the auto-promotion loop.
- **Split-brain checks**: a promoted standby sends its higher epoch in `HELLO`, so a
  reachable old primary (same token) learns the higher epoch, persists `promoted=true` and
  returns `ERR_FENCED`; subsequent clients/health/restarts are refused. The standby refuses
  a primary with a lower epoch, and refuses replication from an equal-epoch primary while
  its own repo is marked promoted (before listing/fetching any manifests). A primary with a
  strictly higher epoch is treated as the newer authority and the standby demotes/updates
  its epoch.
- **Promotion**: `promote` is offline: it acquires the exclusive advisory
  `<data-dir>/.axion.lock`, refuses a non-empty target (ignoring `.axion.lock`), verifies
  the selected/latest manifest and backup chain plus all target blobs, restores with
  `axion-backup::restore_backup` into the new prefix, reopens `TableEngine` to validate
  tables, then atomically increments the repository epoch and writes the durable promoted
  fence marker (`promote` report includes the new epoch). Backup keys/key file/env and
  optional `--data-key-file`/`--data-key-env` apply as before.

**Fencing limits (honest):** this is an active-passive coordinator, not consensus/quorum.
Advisory `flock` leases only coordinate processes that share the same lease file (local or
shared filesystem); they do not fence a partitioned/remote `axion serve` or backup writer.
Protocol epoch propagation only fences an old primary when a higher-epoch authenticated
standby contacts it, and an old primary can keep serving clients until that contact or until
it re-reads a shared fenced fence file. Two standbys with independent lease files or
partitions can still promote different epochs; use a single shared backup/lease/fence
storage domain, explicit operator/external fencing (power/network/stop the old primary),
and manual promotion for critical failover. There is no token rotation in the agent.

### Limits / security

- Replication is **asynchronous backup-based DR**, not synchronous SQL/WAL streaming or a
  write cluster. RPO is at least the backup schedule interval plus poll interval and
  transfer time; writes after the last completed backup are not on the standby.
- The primary does not lock the repository; it only reads committed files (plus its fence
  metadata file at startup/transitions). Online backups use atomic renames so readers see
  complete manifests/blobs, but pruning on the primary can remove old objects before a slow
  standby fetches them (retry/re-seed if needed).
- The standby does not prune its local repository; retention must be managed separately.
  Encrypted repositories require the decryption key/key ring on the standby for
  verification/promotion; without a key the standby refuses encrypted manifests.
- Single standby writer per repository/state file; no multi-primary or backup-push mode.
  Promotion restores a full backup (latest or `--backup-id`), not PITR/`--target-lsn`, and
  multi-file restore is verified/atomic per staged file as documented above.
- Manifest/list CRC alone is not relied on for conflict decisions: manifest bytes are
  fetched and compared, manifest internal CRC, schema decoding, blob-name/checksum metadata,
  and blob content checks all fail closed. Partial/truncated transfers delete their temp
  files and never create a manifest commit marker.
- Binary state in `--state` records `last_backup_id`, `pending_backup_id`,
  `next_file_index`, `epoch`, and `promoted` with a CRC; each completed blob and commit
  updates it atomically so a crash/restart resumes without re-downloading completed blobs.
  After each poll the standby runs local `list_backups`/`backup_chain`/`verify_backup` checks
  (with keys/providers when configured) and requires the latest backup to pass. In loop mode
  (without `--once`), failed connections/transfers are retried with exponential backoff
  (`1s..60s`) and successful polls wait `--interval-secs`.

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
  no block-level delta or synchronous WAL/SQL streaming. Network DR is the separate
  `axion-dr-agent` backup-repository polling service above (asynchronous, backup-based RPO).
- Online backups acquire the engine mutex only for the prepare/staging window (active-tx
  check, WAL flush/sync, metadata/catalog capture, SST hardlink or copy fallback, mutable
  manifest/WAL copy) and reject any active session transaction; the repository copy,
  encryption, and manifest commit run outside the lock while SQL executes. If staging is
  unavailable (for example no `source_data_dir` is configured or staging setup fails), the
  legacy fallback holds the engine lock for the entire copy/commit, so SQL pauses for the
  whole backup. During staging, hardlinking SSTs is fast but copying mutable files and
  cross-device copy fallback are still proportional to those files; a per-job hidden staging
  directory is created beside the source data directory (or in the system temp dir) and
  removed on completion/failure/cancellation, though a hard crash can leave a stale hidden
  staging directory to clean manually. Restore still requires a separate target and offline
  verification/restore. Synchronous `POST /backups` returns `201` with a summary; async jobs
  return `202` immediately and expose progress/cancellation via `/backups/jobs*`. Job
  records are bounded by `online_backup_max_jobs` (default 100) and can be persisted across
  restarts with `online_backup_jobs_file` (atomic JSON, mode `0600` Unix, corrupt state fails
  bind closed; in-progress jobs restore as terminal failed with an interruption note); without
  that file history is in-memory and lost on restart. There is no durable job queue/scheduler
  or resumable cancel, and cancellation takes effect cooperatively between files/blobs (and
  at staging boundaries), never committing a manifest. Very large databases should still be
  backed up with size/headroom awareness.
