# Synchronous HA Replication & Failover (`axion-ha`)

`axion-ha` adds **synchronous, RPO-0 acknowledged replication** and epoch-fenced failover
for AxionDB SQL (`TableEngine`/`LsmStore`/PostgreSQL Wire). It replaces the old
backup-only asynchronous DR as the production HA path; `axion-dr-agent` remains useful
for cross-site backup-repository DR.

## Architecture

```
postgres client -> axion serve (primary, PgServer committer)
                     |
                     | execute SQL group -> flush local WAL, capture exact WAL frames
                     | append durable .axion-ha-log (CRC32C framed, fsync)
                     v
                 HA listener (.axion-ha-* over framed TCP)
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
  entries, and rejects divergence with `ERR_RESNAPSHOT` (operator restores a fresh
  backup). Duplicate entries are idempotent ACK no-ops; gaps/reorders break the session
  and reconnect resumes from the persisted index. The HA log is independent of LSM WAL
  rotation, so standbys can catch up after primary checkpoints/compactions.
- **Backup bootstrap**: create an online/offline backup of the primary with
  `axion backup create` (or the admin `POST /backups` online backup), restore it into an
  empty standby data directory with `axion restore`, then start `axion serve --ha-role
  standby`. With no `.axion-ha-state` file the standby initializes from the restored LSM
  LSN; the primary maps that LSN to its HA log index, sends a baseline reply, and streams
  all later frames from the HA log. A standby whose LSN/index is older than the primary's
  log base or diverged must be re-bootstrapped from a fresh backup.
- **Epochs, voting, fencing**:
  - Each node persists `.axion-ha-state` atomically (CRC32C): role, epoch/term,
    `voted_for`, `fenced_primary`, `force_single`, HA log base index/LSN, applied
    index/log-epoch/local-LSN, and pending apply intent.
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
    externally fenced).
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

Cluster of 3 voters (`a`, `b`, `c`); use a shared token (file/env recommended):

```bash
# primary (fresh or restarting primary data dir)
axion serve --addr 0.0.0.0:5432 --data-dir /data/a --user app:admin:secret \
  --ha-role primary --ha-node-id a --ha-listen 10.0.0.1:7000 \
  --ha-peer a=10.0.0.1:7000 --ha-peer b=10.0.0.2:7000 --ha-peer c=10.0.0.3:7000 \
  --ha-token-file /etc/axion/ha.token

# standbys (read-only SQL + synchronous replication)
axion serve --addr 0.0.0.0:5432 --data-dir /data/b --user app:read_only:secret \
  --ha-role standby --ha-node-id b --ha-listen 10.0.0.2:7000 \
  --ha-primary-addr 10.0.0.1:7000 \
  --ha-peer a=10.0.0.1:7000 --ha-peer b=10.0.0.2:7000 --ha-peer c=10.0.0.3:7000 \
  --ha-token-file /etc/axion/ha.token
```

Other flags: `--ha-sync-replicas <n>` (standby ACK count; must keep total >= majority),
`--ha-quorum-timeout-ms`, `--ha-io-timeout-ms`, `--ha-token`/`--ha-token-file`/
`--ha-token-env`, `--ha-promote`, `--ha-force-promote`. All are also accepted as strict
JSON config keys (`ha_role`, `ha_node_id`, `ha_listen`, `ha_peers` array of `"id=addr"`,
`ha_primary_addr`, `ha_sync_replicas`, `ha_promote`, `ha_force_promote`,
`ha_quorum_timeout_ms`, `ha_io_timeout_ms`, `ha_token`, `ha_token_file`, `ha_token_env`).

Inspection:

```bash
axion-ha status --addr 10.0.0.1:7000 --token-file /etc/axion/ha.token
axion-ha state --data-dir /data/a
```

## Runbook

### Bootstrap a new standby from backup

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
  index/LSN. Standbys at exactly that position resume; lagging standbys (behind the
  candidate's `last_index`) require backup restore/re-bootstrap. The old primary's
  divergent tail is never reused.
- **HA log is not compacted/truncated** yet; it keeps full raw WAL payloads and grows
  with write volume. Plan disk capacity and periodically re-bootstrap standbys if needed.
- **No encryption/TLS on the HA listener**: token authentication + trusted/private
  network or an external tunnel is required. Encrypted data directories
  (`data_key_file`/`data_key_env`) are rejected with HA because WAL-tail recovery scans
  raw WAL files.
- **No snapshot streaming**: bootstrap/resnapshot is via `axion backup create` +
  `axion restore` into an empty standby directory, not pushed over the HA socket.
- **Read-only standby semantics** are implemented at the SQL frontend for configured
  PgServer modes; direct library callers must not open a standby engine for writes. A
  stale isolated old primary can still serve stale reads until it is fenced by a write
  failure, a vote, or peer probe; writes are never acknowledged without quorum.
- Commit latency includes local WAL fsync + network round trip + standby apply/fsync;
  the engine mutex is held while waiting for quorum so reads on the primary block
  during that window. No pipelined parallel commit group beyond the existing SQL group
  committer.
- `COPY FROM STDIN` on a standby is rejected by the read-only SQL classifier; use a
  writable primary for bulk load.
