# Synchronous HA Replication & Failover (`axion-ha`)

`axion-ha` adds **synchronous, RPO-0 acknowledged replication**, optional fail-closed
TLS/mTLS, bounded log compaction with durable snapshots and online snapshot bootstrap,
and epoch-fenced failover for AxionDB SQL (`TableEngine`/`LsmStore`/PostgreSQL Wire). It
replaces the old backup-only asynchronous DR as the production HA path; `axion-dr-agent`
remains useful for cross-site backup-repository DR.

## Architecture

```
postgres client -> axion serve (primary, PgServer committer)
                     |
                     | execute SQL group -> flush local WAL, capture exact WAL frames
                     | append durable .axion-ha-log (CRC32C framed, fsync)
                     v
                 HA listener (.axion-ha-* over framed TCP, optional TLS/mTLS)
                  /                         \
          standby B (read-only PgServer)   standby C (read-only PgServer)
          apply raw WAL payload to LSM      apply raw WAL payload to LSM
          flush/sync LSM WAL                flush/sync LSM WAL
          persist state pending/final       persist state pending/final
          ACK cumulative last_index         ACK cumulative last_index
                     |                         |
                     +-------- quorum ack -----+
                     v
          only now is the SQL result returned to the client
```

- **Write path / RPO 0**: `axion-pgwire`'s group committer captures every exact WAL frame
  produced by a mutating SQL batch (including multi-statement group commits and
  transaction `COMMIT` frames). After the local WAL is synced, the primary appends the
  frames to its own durable HA log (`.axion-ha-log`, index + epoch + primary LSN + exact
  payload) and broadcasts them to connected standbys. A SQL batch is acknowledged only
  after `sync_replicas` standbys (default `floor(N/2)`: majority minus the primary's own
  copy) have applied every frame, fsynced their LSM WAL, persisted applied state, and
  ACKed the cumulative index. Read-only statements and rolled-back transactions produce
  no WAL frames and need no quorum.
- **Standby state**: the standby applies the exact raw WAL payload (no SQL re-execution,
  so triggers/functions/defaults/timestamps cannot diverge) through
  `LsmStore::apply_replicated_wal_frame` under the engine mutex. Logical state and
  `LsmStore::committed_state_checksum()` converge byte-for-byte with the primary.
  Standbys persist a pending intent before applying and finalize after the LSM flush;
  after a crash, the pending `(index, lsn)` is reconciled against the local WAL LSN
  before reconnect, so a frame is never applied twice or lost in the crash window.
- **Resume / reconnect**: each join carries `(epoch, last_index, local_lsn, last_log_epoch)`.
  The primary validates the standby's position against its HA log, streams missing
  entries, and if the standby is behind the compacted base (or diverged) streams its
  durable snapshot instead. Duplicate entries are idempotent ACK no-ops; gaps/reorders
  break the session and reconnect resumes from the persisted index. The HA log is
  independent of LSM WAL rotation, so standbys can catch up after primary
  checkpoints/compactions.
- **Log compaction / retention**: automatic compaction triggers when the retained HA log
  reaches `ha_compact_after_entries` (default 1024) or `ha_compact_after_bytes`
  (default 64MiB; `0` disables a trigger), or explicitly via
  `HaPrimary::compact_log(&engine)`. The primary checkpoints the committed LSM state
  (stored in memory / owned environment under the engine lock) into a CRC32C-framed
  durable `.axion-ha-snapshot` file containing snapshot metadata (index, LSN, log epoch,
  payload length/CRC, committed-state checksum), then atomically advances
  `.axion-ha-state` `base_index`/`base_lsn`/`base_log_epoch` + snapshot metadata, then
  rewrites `.axion-ha-log` atomically with only entries after the snapshot base (normally
  none until new writes). Commits are safely ordered so a crash before/during compaction
  recovers on restart: startup filters any old log entries covered by the base snapshot
  and validates the snapshot file against state. Active standby sessions behind the new
  base are disconnected so they reconnect and request a snapshot.
- **Online snapshot bootstrap**: a standby whose `(last_index, local_lsn)` is behind the
  primary's base (including a brand-new empty standby directory) receives a
  `MSG_SNAPSHOT_START` frame with epoch/base metadata, a stream of
  `MSG_SNAPSHOT_CHUNK` frames (64KiB chunks, sequential offset + per-chunk CRC32C), and
  an end marker with total length/CRC32C. The standby verifies every chunk, total
  length/CRC, inner snapshot CRC/LSN, and committed-state checksum; writes the snapshot
  file atomically; installs it into its `LsmStore` via a manifest-atomic snapshot install
  (new SST + fresh WAL generation at `snapshot_lsn + 1`); persists HA state/base
  metadata; then reconnects and resumes the HA log tail from the new base. A crash after
  engine snapshot install but before HA state save is reconciled on standby startup from
  the durable snapshot file + engine LSN/checksum. Retries are idempotent; corrupt
  snapshot frames/files fail closed without applying partial state.
- **Backup bootstrap (offline alternative)**: create an online/offline backup of the
  primary with `axion backup create` (or the admin `POST /backups` online backup), restore
  it into an empty standby data directory with `axion restore`, then start `axion serve
  --ha-role standby`. With no `.axion-ha-state` file the standby initializes from the
  restored LSM LSN; the primary maps that LSN to its HA log index, sends a baseline reply,
  and streams all later frames from the HA log. A standby whose LSN/index is older than
  the primary's log base or diverged is resynced from the primary snapshot when one is
  available (after at least one compaction), otherwise it requires a fresh backup.
- **TLS / mTLS**: setting any HA TLS field enables blocking `rustls` TLS for both the HA
  listener and outbound HA RPCs; there is no plaintext fallback. `ha_tls_cert` and
  `ha_tls_key` identify this node, `ha_tls_ca` verifies peer certificates, and
  `ha_tls_require=true` additionally requires mutual client certificates (inbound
  clients must present a CA-signed certificate and outbound RPCs must present
  `ha_tls_client_cert`/`ha_tls_client_key`). `ha_tls_server_name` overrides outbound SNI/
  hostname verification (default: peer address host). Missing/unpaired cert/key/CA,
  malformed PEM, wrong CA, wrong hostname, missing client identity, or plaintext clients
  fail closed before/at handshake. On Unix, private key files must be regular files with
  no group/other permission bits (`0600`). HA tokens remain a separate shared-secret RPC
  auth layer and are constant-time compared and redacted from debug output/config dumps.
- **Epochs, voting, fencing**:
  - Each node persists `.axion-ha-state` atomically (CRC32C): role, epoch/term,
    `voted_for`, `fenced_primary`, `force_single`, HA log base index/LSN/epoch, snapshot
    metadata, compaction count, applied index/log-epoch/local-LSN, and pending apply
    intent.
  - Every SQL execution and replication RPC carries the configured shared token
    (constant-time compare); optional on loopback, mandatory for non-loopback
    `ha_listen` in `axion serve`.
  - Primary promotion (`axion serve --ha-role primary --ha-promote` on a standby data
    dir) bumps the epoch and solicits votes from the static voter set. A voter grants
    only if it has not voted for another candidate in that epoch and the candidate's
    `(last_index, last_log_epoch)` is at least as up-to-date; the grant is persisted
    before replying, and a live old primary immediately fences itself and closes all
    standby sessions. A majority of voters is required (`--ha-force-promote` is an
    explicit operator-asserted takeover: it skips votes and commits with a single-node
    quorum override recorded in state; use only when the old primary is dead or
    externally fenced). Promotion resets the HA log at the applied index/LSN and clears
    any prior snapshot metadata/snapshot file.
  - A primary whose commit cannot reach quorum within `ha_quorum_timeout` marks itself
    fenced in durable state, closes standby sessions, returns an error to the waiting
    SQL clients (never acknowledging the write), and rejects all subsequent SQL until
    an operator re-bootstraps/rejoins. A restarted old primary probes peers and refuses
    startup if any reachable peer reports a higher epoch or a competing unfenced primary;
    its background probe also fences it when a newer primary appears.
- **Read-only standbys**: `axion serve --ha-role standby` runs `PgServer` with
  `read_only=true`. `SELECT`/`WITH`/`SHOW`/`EXPLAIN`, transaction control, and
  `SET TRANSACTION` are allowed; DML/DDL/COPY/search-index writes are rejected with
  SQLSTATE `42501`. Standby reads are linearized with replicated apply because both take
  the engine mutex, and a write acknowledged by a standby's quorum ACK is already visible
  on that standby; other (non-acknowledged) standbys may lag.
- **Auto-discovery**: after a standby is promoted, remaining standbys that lose the old
  primary query peers' status RPCs and connect to the highest-epoch unfenced primary;
  `--ha-primary-addr` is only a preferred hint.

## CLI

Packaged Helm/Kubernetes/Compose/systemd artifacts remain single-node; deploy HA by
generating per-node `axion serve --ha-*` configuration (or strict JSON `ha_*` keys) with
each node's own data directory/listener/peers and shared token file/env. `axion serve
--ha-*` requires explicit operator promotion (no automatic election); see Limitations.

Cluster of 3 voters (`a`, `b`, `c`); use a shared token (file/env recommended) and
optional TLS/mTLS (shown with one shared cert/key/CA/identity set; use node-specific
certs in production with SANs matching peer addresses):

```bash
# primary (fresh or restarting primary data dir)
axion serve --addr 0.0.0.0:5432 --data-dir /data/a --user app:admin:secret \
  --ha-role primary --ha-node-id a --ha-listen 10.0.0.1:7000 \
  --ha-peer a=10.0.0.1:7000 --ha-peer b=10.0.0.2:7000 --ha-peer c=10.0.0.3:7000 \
  --ha-token-file /etc/axion/ha.token \
  --ha-tls-cert /etc/axion/ha.crt --ha-tls-key /etc/axion/ha.key \
  --ha-tls-ca /etc/axion/ha-ca.crt --ha-tls-require \
  --ha-tls-client-cert /etc/axion/ha-client.crt \
  --ha-tls-client-key /etc/axion/ha-client.key \
  --ha-compact-after-entries 1024 --ha-compact-after-bytes 67108864

# standbys (read-only SQL + synchronous replication)
axion serve --addr 0.0.0.0:5432 --data-dir /data/b --user app:read_only:secret \
  --ha-role standby --ha-node-id b --ha-listen 10.0.0.2:7000 \
  --ha-primary-addr 10.0.0.1:7000 \
  --ha-peer a=10.0.0.1:7000 --ha-peer b=10.0.0.2:7000 --ha-peer c=10.0.0.3:7000 \
  --ha-token-file /etc/axion/ha.token \
  --ha-tls-cert /etc/axion/ha.crt --ha-tls-key /etc/axion/ha.key \
  --ha-tls-ca /etc/axion/ha-ca.crt --ha-tls-require \
  --ha-tls-client-cert /etc/axion/ha-client.crt \
  --ha-tls-client-key /etc/axion/ha-client.key
```

Other flags: `--ha-sync-replicas <n>` (standby ACK count; must keep total >= majority),
`--ha-quorum-timeout-ms`, `--ha-io-timeout-ms`, `--ha-token`/`--ha-token-file`/
`--ha-token-env`, `--ha-promote`, `--ha-force-promote`,
`--ha-tls-cert`/`--ha-tls-key`/`--ha-tls-ca`/`--ha-tls-require`,
`--ha-tls-client-cert`/`--ha-tls-client-key`/`--ha-tls-server-name`,
`--ha-compact-after-entries`/`--ha-compact-after-bytes`. All are also accepted as strict
JSON config keys (`ha_role`, `ha_node_id`, `ha_listen`, `ha_peers` array of `"id=addr"`,
`ha_primary_addr`, `ha_sync_replicas`, `ha_promote`, `ha_force_promote`,
`ha_quorum_timeout_ms`, `ha_io_timeout_ms`, `ha_token`, `ha_token_file`, `ha_token_env`,
`ha_tls_cert`, `ha_tls_key`, `ha_tls_ca`, `ha_tls_require`, `ha_tls_client_cert`,
`ha_tls_client_key`, `ha_tls_server_name`, `ha_compact_after_entries`,
`ha_compact_after_bytes`). All HA keys are immutable across SIGHUP.

Inspection:

```bash
axion-ha status --addr 10.0.0.1:7000 --token-file /etc/axion/ha.token \
  --tls-ca /etc/axion/ha-ca.crt --tls-client-cert /etc/axion/ha-client.crt \
  --tls-client-key /etc/axion/ha-client.key --tls-server-name ha-a.internal
axion-ha state --data-dir /data/a
```

`status` reports `base_index`, `base_lsn`, `last_index`, `local_lsn`,
`log_entries`, `log_bytes`, `compactions`, `snapshot_index`, `snapshot_lsn`, epoch,
fencing, and last error. `state` decodes the durable state file including snapshot
metadata and compaction count. `axion-ha status` also accepts `--tls-cert`/`--tls-key`/
`--tls-ca`/`--tls-require`/`--tls-client-cert`/`--tls-client-key`/`--tls-server-name`
with the same fail-closed verification.

## Runbook

### Bootstrap a new standby online (snapshot streaming)

1. Start the new standby data directory with `--ha-role standby`, `--ha-primary-addr`
   pointing at the primary, and the same token/TLS settings.
2. The primary either resumes it from the HA log or streams its latest compaction
   snapshot (64KiB CRC32C-checked chunks) when the standby is behind the log base; the
   standby verifies/installs it atomically, persists state, reconnects, and follows the
   log tail. Progress is visible via `axion-ha status` (`snapshot_index`, `base_index`,
   `last_index`, `last_error`).

### Bootstrap a new standby from backup (offline, always supported)

1. Create a backup of the primary: `axion backup create --data-dir /data/a --repo /backups/a`
   (or use an online backup through the admin API while the primary is serving).
2. Restore into an empty standby directory:
   `axion restore --repo /backups/a --data-dir /data/b`.
3. Start the standby with `--ha-role standby` and `--ha-primary-addr`. It baselines at
   the restored LSN and catches up from the primary's HA log, including frames written
   after the backup even if the primary rotated its WAL.

### Planned promotion (majority election)

1. Ensure the chosen standby is at least as up-to-date as the rest of the reachable
   cluster (its `last_index` in `axion-ha status` should be >= peers).
2. Stop the standby process (same data directory/port).
3. Start it as primary with `--ha-role primary --ha-promote` (same `--ha-peers`,
   `--ha-node-id`, `--ha-listen`). It requests votes at `epoch+1` from a majority of the
   static voters (including itself). If the old primary is reachable and grants the
   vote, it fences itself immediately; if the old primary is down, the remaining
   majority elects the new primary. It then serves writable SQL and remaining standbys
   auto-discover it.
4. Verify with `axion-ha status` on the new primary and standby.

### Emergency takeover of a 2-node pair / old primary dead or externally fenced

With only 2 voters, a majority is 2, so normal promotion requires the old primary's
vote. If the old primary is confirmed dead/fenced externally, start the standby with
`--ha-role primary --ha-promote --ha-force-promote`. This bumps the epoch and records
single-node commit quorum (`force_single=true`). The old primary, if it comes back as a
writable primary, can no longer obtain quorum for its old epoch and will fence itself
on writes/probe; a fenced or stale data dir also refuses writable startup. Rejoin it
only by restoring a fresh backup from the new primary as a standby.

### Primary failure detection

- A primary that loses quorum fails closed on the first unacknowledged write: it
  fences, returns errors, and refuses SQL afterwards. When connectivity returns, an old
  primary that was demoted by a vote/probe stays fenced until re-bootstrapped.
- Promotion is operator-initiated (or orchestrated by your process supervisor). There is
  no background auto-election timer in this version; standbys continuously reconnect and
  discover a newly promoted primary automatically.

## Limitations (honest)

- **No automatic leader election/lease**: a standby does not become primary on its own;
  an operator/process manager must restart it with `--ha-promote` (or `--ha-force-promote`
  for an externally fenced 2-node takeover). Fixed static voter set; no membership
  changes/reconfiguration without re-bootstrap.
- **Promoted primary log base**: a promoted primary starts a new HA log at its applied
  index/LSN and clears snapshot metadata. Standbys at exactly that position resume;
  lagging standbys (behind the candidate's `last_index`) require backup restore or
  snapshot re-bootstrap after the new primary compacts.
- **Snapshot transfer limits**: snapshot streaming is chunked on the wire but assembled
  in memory on the primary/standby (inner snapshot decode + engine install) with a
  512MiB advertised length cap; it is only available after a compaction has produced
  `.axion-ha-snapshot` (or after snapshot bootstrap has persisted one). Snapshot
  compaction holds the primary's engine/HA locks while exporting the live state to disk,
  so commits pause during that window. Full physical-backup streaming is not implemented.
- **Compacted log base**: compaction advances `base_index`/`base_lsn` and drops covered
  log entries. A standby behind that base gets the snapshot when available; if no
  snapshot exists (e.g. immediately after promotion), it still needs an offline backup
  restore. Snapshot files/state are validated fail-closed on startup; corrupt snapshots
  refuse startup/install.
- **Encrypted data directories rejected with HA**: `axion serve` rejects
  `data_key_file`/`data_key_env` together with `--ha-*`. Exact blockers: HA state, log,
  and snapshot files are written directly with `std::fs` in the data directory and
  bypass `EncryptedEnv`, so `.axion-ha-log`/`.axion-ha-snapshot` would hold plaintext raw
  WAL payloads and state snapshots at rest; additionally primary raw-WAL-tail recovery
  scans `.wal.*` files directly and cannot read `AXEF`-encrypted WAL files. A separate
  HA state directory would not fix payload confidentiality. Enabling requires encrypting
  HA log/snapshot payloads with the data key and routing recovery through the
  environment abstraction.
- **TLS trust model**: TLS/mTLS is fail-closed with a single CA PEM per node and no
  system-root fallback, CRL/OCSP revocation, or separate server/client CA fields. In
  `ha_tls_require=false` mode the server still verifies any presented client certificate
  against `ha_tls_ca` but allows clients without a certificate (server-auth TLS);
  `ha_tls_require=true` mandates CA-signed client certificates on every connection and a
  client identity on outbound RPCs. Tokens are separate shared secrets; use long random
  tokens and restrictive file permissions.
- **Read-only standby semantics** are implemented at the SQL frontend for configured
  PgServer modes; direct library callers must not open a standby engine for writes. A
  stale isolated old primary can still serve stale reads until it is fenced by a write
  failure, a vote, or peer probe; writes are never acknowledged without quorum.
- Commit latency includes local WAL fsync + network round trip + standby apply/fsync;
  the engine mutex is held while waiting for quorum so reads on the primary block
  during that window. Standby replication sessions poll for ACKs with a short read
  timeout (2ms) for uniform plaintext/TLS framing. No pipelined parallel commit group
  beyond the existing SQL group committer.
- `COPY FROM STDIN` on a standby is rejected by the read-only SQL classifier; use a
  writable primary for bulk load.
