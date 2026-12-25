# Synchronous HA Replication & Failover (`axion-ha`)

`axion-ha` adds **synchronous, RPO-0 acknowledged replication**, optional fail-closed
TLS/mTLS, bounded log compaction with durable snapshots and online snapshot bootstrap,
epoch-fenced failover, **opt-in automatic leader election/failover with majority leader
leases**, durable **joint-consensus membership changes**, and follower read-consistency
diagnostics for AxionDB SQL (`TableEngine`/`LsmStore`/PostgreSQL Wire). It replaces the old
backup-only asynchronous DR as the production HA path; `axion-dr-agent` remains useful for
cross-site backup-repository DR.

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
  checkpoints/compactions. Heartbeats carry committed membership `(version, members)` and
  any active joint configuration `(version, old_members, new_members)`; a standby persists
  monotonic membership updates, refuses heartbeats from an older committed or joint version,
  and refuses a same-version heartbeat that drops an active joint configuration it already
  persisted. If a standby cannot resume from the primary's base or diverged, the primary
  automatically streams a snapshot (creating one at the current committed base on demand
  when none exists yet).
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
- **Encrypted data directories / at-rest HA encryption**: `axion serve` accepts
  `data_key_file`/`data_key_env` together with `--ha-*` and runs the SQL engine under
  `EncryptedEnv<OsEnv>`. HA metadata/log/snapshot files are separately authenticated and
  encrypted at rest with an `AXHE` versioned container: magic+version+cipher id, fresh
  per-file/per-record random nonce from the OS RNG (`ring::rand::SystemRandom`), and
  AEAD AAD binding the header plus a domain-separated tag (`state`, `log-header`,
  `log-record` with record offset/length, `snapshot`). The configured `data_cipher`
  selects XChaCha20-Poly1305 (default) or AES-256-GCM for new HA files; existing
  encrypted files self-describe their cipher. State and snapshot writes use temp file +
  fsync + atomic rename + best-effort directory fsync; log records are individually
  encrypted and fsynced on append, and compaction/reset rewrites the encrypted log header
  atomically. Primary raw-WAL-tail recovery reads `.wal.*` through the engine
  `Environment`, so `AXEF`-encrypted WAL files are decrypted and scanned without direct
  plaintext I/O.
  - **Key sources**: by default HA files reuse the data key (`data_key_file`/
    `data_key_env`). Optional `ha_key_file`/`ha_key_env` override the HA metadata/log/
    snapshot key independently of the engine data key (mutually exclusive with each
    other; 64 hex characters; regular file; Unix mode `0600`; redacted from debug/status
    output). Each node encrypts its own local HA files with its own configured key/cipher;
    replication streams plaintext WAL/snapshot payloads over the HA protocol (protect
    transit with `--ha-tls-*`/mTLS plus token auth — at-rest encryption is not wire
    encryption), and a standby re-encrypts received snapshots with its own HA key.
  - **Fail closed**: wrong key, tampered/truncated state/log/snapshot, or swapping a file
    between domains fails startup/install with an authentication/corruption error; an
    encrypted file without a configured key is refused, and plaintext HA files are
    refused when HA encryption is configured (downgrade prevented). There is no mixed
    plaintext/encrypted mode or automatic migration. Legacy plaintext HA data directories
    remain fully supported when no data/HA key is configured (v1/v2/v3 state and v1
    log/snapshot formats decode unchanged). An incomplete trailing encrypted log record
    fails closed rather than auto-truncating; recover by rejoining as a standby or
    restoring a backup/snapshot.
  - **Key rotation**: no online rekey. Stop the node, keep an offline copy/backup, and use
    `axion rekey --data-dir <src> --out <new> --old-data-key-* --new-data-key-*` with
    `--old-ha-key-file`/`--old-ha-key-env` and `--new-ha-key-file`/`--new-ha-key-env`
    when the HA key differs from the data key (they default to the corresponding data
    keys). `rekey` decrypts/validates and re-encrypts `.axion-ha-state`, `.axion-ha-log`,
    and `.axion-ha-snapshot` under the new HA key/cipher alongside engine files, then
    update `ha_key_*`/`data_key_*` configuration and restart. HA key files cannot be
    changed by SIGHUP; key content changes require restart/rekey. Offline inspection:
    `axion-ha state --data-dir <dir> --data-key-file ...` or `--ha-key-file ...` (same
    env variants) decrypts the state file; without the matching key it fails closed.
- **Epochs, voting, fencing, leases**:
  - Each node persists `.axion-ha-state` atomically (CRC32C): role, epoch/term,
    `voted_for`, `fenced_primary`, `force_single`, HA log base index/LSN/epoch, snapshot
    metadata, compaction count, applied index/log-epoch/local-LSN, pending apply intent,
    lease metadata (`lease_epoch`, `lease_expires_at_ms`), and dynamic membership
    (`membership_version`, committed `members`, optional inactive `pending_membership`,
    and state-v5 durable `joint_membership` with old/new voters; v1/v2/v3/v4 state files
    still decode with zero lease/membership/joint fields and fall back to static
    `ha_peers`). Terms/votes are fsynced before replies;
    promotion commits durable primary state before serving writes. Lease acquisition/fence
    state is persisted; renewals update memory every heartbeat and are persisted at least
    every half lease. Restart never trusts a persisted lease: it re-probes peers and
    reacquires a majority lease before a write can be acknowledged. Group members are
    `{id, addr, voter}`: voter members count toward election/lease/write quorum and
    leader log-up-to-date checks; non-voter standby members replicate/read but never vote
    or count toward quorum.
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
    its background probe also fences it when a newer primary appears. A fenced primary
    refuses further votes without advancing its epoch.
- **Automatic election / failover (`auto_election`, opt-in, >=3 voters)**:
  - Standbys with `ha_auto_election=true` (or `ha_role=auto`) receive periodic
    `MSG_HEARTBEAT` frames from the primary carrying `(epoch, last_index, local_lsn,
    membership_version, members)`. Losing contact for a jittered `election_timeout_ms`
    (base + deterministic per-node jitter up to 50%) makes a standby probe peers for an
    unfenced primary, run a non-mutating pre-vote round (so an isolated minority cannot
    accumulate higher epochs and fence a healthy majority when links heal), then campaign:
    it increments and fsyncs `epoch`/`voted_for=self`, sends the existing `VOTE` RPC with
    its `(last_index, last_log_epoch)`, and becomes primary only after a majority of active
    voter members grants (including its own vote). Voters persist `epoch`/`voted_for`
    before replying and reject stale epochs, double votes in a term, non-voter/unknown
    candidates, and candidates whose log is behind.
    Same-epoch split-vote losers can follow the winner; election campaigns that see a
    higher epoch abort and adopt that epoch. A primary's periodic status probes use a
    backward-compatible `MSG_STATUS_HINT` carrying its id/epoch (older peers reject it
    and the prober falls back to `MSG_STATUS`): standbys adopt the epoch/leader and reset
    their election timer, and wake any replication reconnect backoff, so a newly elected
    leader establishes sessions and renews its lease before a short lease can expire. A
    fenced primary stops sending status probes/hints and cannot suppress a surviving
    majority election. On winning, the node durably writes
    `role=PRIMARY`, `base_index/last_index`, `base_lsn/local_lsn`, resets its HA log,
    records `lease_epoch=epoch`/`lease_expires_at_ms`, checkpoints an initial snapshot at
    the new base so lagging standbys can bootstrap online, then swaps its standby listener
    for a writable primary and PGWire hook (read-only->writable) without changing the node
    id or data directory.
  - An auto primary renews its majority lease from reachable peer status responses at
    `heartbeat_interval_ms`, sends heartbeats to replication sessions, and fences itself
    when it cannot reach a majority within `leader_lease_ms`. Auto writes are rejected
    unless the lease is active at entry, during quorum wait, and before acknowledgement;
    the write still requires durable quorum replication ACKs. Nodes that were auto
    standbys and got elected step down after fencing to read-only standby and can rejoin
    a newer primary. A manually started primary (`--ha-role primary --ha-auto-election`)
    fences on lease/quorum loss; restarting it with `--ha-role standby --ha-auto-election`
    (or the CLI auto fallback from a stale/fenced primary startup) demotes it to a
    fenced/read-only standby, never a second writable primary.
  - Validation rejects `auto_election` with fewer than 3 voters (`auto_election requires
    at least 3 voters ... 2-node cluster needs an external arbiter or operator-forced
    promotion`), rejects zero timeouts, requires
    `heartbeat_interval_ms < leader_lease_ms` and
    `election_timeout_ms >= leader_lease_ms + heartbeat_interval_ms` so an old leader's
    lease expires before a new election can begin. A 2-node pair still uses explicit
    `--ha-promote` (requires both votes) or `--ha-force-promote` with external fencing.
  - Tested topologies: 3-node and 5-node automatic crash/failover, minority isolation
    (no promotion), old-primary fence + read-only rejoin, concurrent transactions across
    failover, lease/quorum-loss self-fencing, and 2-node rejection. Packet-level network
    partitions are exercised by a std-only TCP link proxy/partition harness in the HA
    tests (block/isolate links, plus delay/drop/duplicate/reorder faults) for 3-node and
    5-node majority/minority splits, healed-partition catch-up, fenced old primary,
    draining leader handoff, and membership add/remove.
- **Dynamic membership and drain/transfer (durable joint consensus)**:
  - Membership changes are issued against the active primary via library
    `HaPrimary::add_member(id, addr, voter)`, `remove_member(id)`, `drain()`,
    `promote_other(target_id)` (or delegating `HaStandby` methods when the current
    auto-elected primary is behind an auto facade) and remotely via
    `axion-ha add-member|remove-member|drain|promote-other` using the same token/TLS
    transport. They require an unfenced primary with a valid leader lease in auto mode,
    reject concurrent changes (`try_lock`/joint-phase check, never queued), and persist
    to `.axion-ha-state` v5 at every step. Membership transition log records are stored
    in the normal HA log payload with a dedicated `AXHM` magic (keeping the v1 framed log
    and encrypted-container formats readable) so they stay ordered/atomic with WAL frames
    and survive crash/restart.
  - **Joint-consensus sequence (single change in flight)**: the primary computes old/new
    member lists, validates both configurations (>=2 voters; >=3 when `auto_election`;
    explicit `sync_replicas` cannot fall below majority), and run a preflight `PREPARE`
    to all old+new members (recipients durably persist an inactive pending marker; a
    brand-new/upgraded voter must already be a live, unfenced, caught-up standby). A
    preflight timeout/missing old+new majority aborts before activation and clears the
    local pending marker, leaving the old committed config writable (existing behavior).
    On preflight success the primary durably persists state-v5 `joint_membership
    {version, old_members, new_members}`, appends a durable log record with phase
    `Joint` (at the current primary LSN, without consuming a WAL LSN), and waits for
    explicit durable ACKs satisfying both a majority of old voters and a majority of new
    voters. It then appends phase `Final` (again requiring both old and new quorum ACKs
    during the joint phase), atomically persists committed `membership_version`/`members`
    and clears the joint config, closes removed sessions, and propagates final membership
    through best-effort `COMMIT` RPCs and heartbeats. Standbys apply `Joint` by
    durably entering the joint phase and apply `Final` as an inactive pending commit;
    they activate the new committed config only after the primary's committed state /
    `COMMIT` / heartbeat with the newer version, so two configs cannot be active
    unsafely. Writes are rejected while an API membership transition is executing; if a
    primary is left in joint phase (crash/timeout) subsequent writes require both old and
    new quorums, elections require candidate membership in both and both majorities, and
    lease renewal requires reachability of both majorities.
  - **Automatic safe abort / timeout / compaction**: if the `Joint` or `Final` quorum wait
    stalls/times out (or a primary restarts/new leader recovers with durable joint state)
    while the primary is still unfenced, it checks reachability and, only if both old and
    new voter majorities are available, appends a durable `Abort` membership log record
    (AXHM phase 3; state v5 format unchanged and v1-v4 decode compatibility preserved),
    waits for explicit old+new quorum ACKs at the abort index, then persists the old
    committed membership with joint cleared and records a `safely aborted/rolled back`
    diagnostic in `last_error`. If either quorum is unavailable it remains safely in joint
    (both quorums still required), records `rollback deferred`/`automatic joint rollback
    ... remains active` diagnostics, and retrying the same change after heal resumes
    `Final`; a new/different change is still rejected. Standbys apply `Abort` by clearing
    the matching joint/pending marker; heartbeats with the same committed version and a
    last index at/after the local durable record also converge an aborted joint state
    after a racing heartbeat, while lower-index stale-primary heartbeats are still
    rejected. Compaction during an active joint phase snapshots joint state in v5 state;
    recovery reconstructs the `Joint` log record if compaction/crash removed it and
    discards uncommitted trailing `Final`/`Abort` records.
  - **Crash/restart recovery**: startup reconciles the durable log against state: a
    committed joint phase without its log record reconstructs the `Joint` record; a
    trailing `Final`/`Abort` record for an uncommitted transition (state still joint) is
    discarded and pending cleared so recovery never activates final/abort without proof;
    a committed final state keeps both `Joint`/`Final` records and a committed abort state
    keeps `Joint`/`Abort` history. After listeners start, an unfenced primary with
    recovered joint state automatically attempts the safe both-quorum rollback (deferring
    without mutating the log/state if majorities are unreachable). Retrying the same
    membership change resumes its final phase instead of starting a conflicting change;
    any different change during joint phase is rejected. Stale/older membership versions,
    non-next versions, uncoordinated commits without a matching durable joint config, and
    stale primary heartbeats are rejected (tested).
  - **Add flow**: `add_member(id, addr, false)` adds a non-voting standby (it may be
    offline; it joins/learns the new membership/heartbeat on start). Once it is running,
    caught up, and has persisted committed membership, call `add_member(id, addr, true)`
    (same id/addr) to promote that standby to a voter; switching `voter` back to false
    demotes it (still one change at a time). Adding a brand-new voter that is not already
    running/caught up is rejected before any state change. `remove_member(id)` rejects
    removing the current primary, unknown ids, or configs violating quorum/auto-election
    minimums; removing a dead voter works when a majority of both old and new voters (the
    live remainder) acknowledge the joint/final transitions.
  - **Drain / targeted handoff**: `drain()` persists fencing ("primary drained by
    operator"), stops new writes, and closes replication sessions so auto standbys elect a
    successor; an auto-managed old primary demotes to read-only standby and rejoins.
    `promote_other(target_id)` blocks new writes with a transfer flag, waits for the target
    auto standby to be caught up at the current index/LSN (target must be a voter in both
    joint configs when joint), sends `TRANSFER`, and the target campaigns immediately
    (bypassing pre-vote/live-primary probe because the old primary is intentionally handing
    off). The old primary fences when it sees the target's higher epoch/vote or the target
    becomes primary; any transfer timeout/error after `TRANSFER` fails closed by persisting
    old-primary fencing, while a pre-transfer catch-up failure clears the transfer flag and
    leaves the old primary writable. Static (non-auto) targets reject transfer; drain still
    self-fences and requires operator promotion/new process.
  - **Remaining membership limits**: changes are still single-in-flight and not
    pipelined/queued. Automatic abort only clears joint state when both old and new voter
    majorities can acknowledge the `Abort` record; if a new-config majority is lost, the
    joint configuration remains active (writes/elections require both quorums) until the
    same change is retried after heal or an operator recovers; startup rollback also
    requires both quorums. A removed node that is partitioned during commit is not
    remotely wiped: it may keep stale local membership and attempt elections/joins, but
    current voters reject it as a non-voter/non-member and a stale primary heartbeat
    version is rejected; stop it and only re-add after cleaning its data directory.
    Membership addresses are immutable per id (remove + re-add to move a node), config
    `ha_peers` remains the bootstrap/legacy fallback while committed state v5 overrides
    it on restart. Compaction during an active joint phase keeps joint state in the
    snapshot and reconstructs the `Joint` record on recovery, but does not compact/remove
    historical membership transition records beyond normal base advancing.
- **Read-only standbys and follower read consistency**: `axion serve --ha-role standby`
  runs `PgServer` with a read-only role (`SELECT`/`WITH`/`SHOW`/`EXPLAIN`, transaction
  control, and `SET TRANSACTION` allowed; DML/DDL/COPY/search-index writes rejected with
  SQLSTATE `42501`). Auto standbys enforce the same classifier dynamically before winning
  an election. Default standby reads are **local asynchronous reads**: they read the
  standby's applied LSM state under the engine mutex (serialized with frame apply), so
  a write acknowledged by that standby's quorum ACK is visible, but a non-acknowledged
  lagging standby can be behind the primary and a partitioned/fenced old primary can hold
  stale data. This is monotonic per standby, **not linearizable/strong consistency**.
  - Diagnostics/APIs: `NodeStatus` and `axion-ha status` expose `applied_index`/
    `applied_lsn` (same as `last_index`/`local_lsn`), `read_only`, `auto_election`,
    `primary_last_index`/`primary_last_lsn` (last primary heartbeat advertisement),
    `primary_contact_age_ms`, `lag_entries` (`primary_last_index - applied_index`),
    `lease_valid`/`lease_epoch`/`lease_expires_in_ms`, `elections_started`, and
    `failovers`. Library callers can use `HaStandby::applied_index`, `applied_lsn`,
    `wait_for_index(target, timeout)`, `wait_for_lsn(target, timeout)`, and the primary
    equivalents. A client can read a published index/LSN token and wait on another
    standby for that index/LSN; timeout returns `HaError::Timeout`.
  - Optional `ha_read_max_staleness_ms` / `HaConfig::read_max_staleness` applies a
    fail-closed SQL read guard on standbys (and auto standbys): before execution it waits
    up to the bound for fresh primary contact (`primary_contact_age_ms <= max`) and zero
    known lag (`lag_entries == 0`), then fails closed if still stale. This bounds known
    heartbeat/lag staleness; it is still an asynchronous follower check (a primary write
    can race between the check and the local read), so do not claim linearizability for
    SQL follower reads. Writes go to the active leader only.
- **Auto-discovery**: after a standby is promoted, remaining standbys that lose the old
  primary query peers' status RPCs and connect to the highest-epoch unfenced primary;
  `--ha-primary-addr` is only a preferred hint.

## CLI

Packaged Helm/Kubernetes/Compose/systemd artifacts remain single-node; deploy HA by
generating per-node `axion serve --ha-*` configuration (or strict JSON `ha_*` keys) with
each node's own data directory/listener/peers and shared token file/env. Without
`ha_auto_election`, `axion serve --ha-*` uses explicit operator promotion; with
`ha_auto_election` (or `ha_role=auto`) standbys automatically elect a leader on primary
loss (>=3 voters). See Limitations.

Profile-driven HA: `--profile server,ha` or `--profile cluster` (the resolved profile
contains the `ha`/`cluster` capability) **requires complete HA configuration** —
at minimum `ha_role`, `ha_node_id`, `ha_listen`, and `ha_peers` (plus the same token/TLS,
quorum, and validation rules as `--ha-*`) — and starts the same HA primary/standby path
as explicit flags; omitted or partial HA config fails closed before binding with no
implicit single-node fallback. The legacy default `server` profile with explicit
`--ha-*` flags remains supported unchanged. `--profile cluster` with sharded cluster
options (`cluster_http_addr`, `cluster_shard_count`/`cluster_shard_dirs`,
`cluster_data_dir`, `cluster_coordinator_dirs`) is the separate sharded SQL HTTP mode
documented in `docs/facade.md`: it requires the compiled `cluster` capability, does not
require or start HA/PGWire, and fails closed if HA options are also present. Without
sharded options, `cluster` remains the complete-HA-config gate.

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

# standbys (read-only SQL + synchronous replication; add --ha-auto-election for automatic failover)
axion serve --addr 0.0.0.0:5432 --data-dir /data/b --user app:read_only:secret \
  --ha-role standby --ha-node-id b --ha-listen 10.0.0.2:7000 \
  --ha-primary-addr 10.0.0.1:7000 \
  --ha-peer a=10.0.0.1:7000 --ha-peer b=10.0.0.2:7000 --ha-peer c=10.0.0.3:7000 \
  --ha-token-file /etc/axion/ha.token \
  --ha-tls-cert /etc/axion/ha.crt --ha-tls-key /etc/axion/ha.key \
  --ha-tls-ca /etc/axion/ha-ca.crt --ha-tls-require \
  --ha-tls-client-cert /etc/axion/ha-client.crt \
  --ha-tls-client-key /etc/axion/ha-client.key \
  --ha-auto-election --ha-election-timeout-ms 1500 \
  --ha-heartbeat-interval-ms 100 --ha-leader-lease-ms 800

# optional bounded-staleness guard on standby SQL reads
axion serve ... --ha-role standby --ha-auto-election --ha-read-max-staleness-ms 1000
```

Encrypted data directory + separate HA key (per-node key files; HA files encrypted at
rest while replication payloads are plaintext on the wire unless TLS is enabled):

```bash
axion serve --addr 0.0.0.0:5432 --data-dir /data/a --user app:admin:secret \
  --data-key-file /etc/axion/data.key --data-cipher aes-256-gcm \
  --ha-role primary --ha-node-id a --ha-listen 10.0.0.1:7000 \
  --ha-peer a=10.0.0.1:7000 --ha-peer b=10.0.0.2:7000 --ha-peer c=10.0.0.3:7000 \
  --ha-token-file /etc/axion/ha.token --ha-key-file /etc/axion/ha-atrest.key \
  --ha-tls-cert /etc/axion/ha.crt --ha-tls-key /etc/axion/ha-tls.key \
  --ha-tls-ca /etc/axion/ha-ca.crt --ha-tls-require
```

Other flags: `--ha-sync-replicas <n>` (standby ACK count; must keep total >= majority),
`--ha-quorum-timeout-ms`, `--ha-io-timeout-ms`, `--ha-token`/`--ha-token-file`/
`--ha-token-env`, `--ha-key-file`/`--ha-key-env`, `--ha-promote`, `--ha-force-promote`,
`--ha-auto-election`, `--ha-election-timeout-ms` (default 1500),
`--ha-heartbeat-interval-ms` (default 100), `--ha-leader-lease-ms` (default 800),
`--ha-read-max-staleness-ms` (optional standby read guard),
`--ha-tls-cert`/`--ha-tls-key`/`--ha-tls-ca`/`--ha-tls-require`,
`--ha-tls-client-cert`/`--ha-tls-client-key`/`--ha-tls-server-name`,
`--ha-compact-after-entries`/`--ha-compact-after-bytes`, and `--allow-insecure`.
`--ha-role auto` is accepted as an alias for standby with auto election enabled. All are
also accepted as strict JSON config keys (`ha_role`, `ha_node_id`, `ha_listen`, `ha_peers`
array of `"id=addr"`, `ha_primary_addr`, `ha_sync_replicas`, `ha_promote`,
`ha_force_promote`, `ha_quorum_timeout_ms`, `ha_io_timeout_ms`, `ha_token`,
`ha_token_file`, `ha_token_env`, `ha_key_file`, `ha_key_env`, `ha_tls_cert`,
`ha_tls_key`, `ha_tls_ca`,
`ha_tls_require`, `ha_tls_client_cert`, `ha_tls_client_key`, `ha_tls_server_name`,
`ha_compact_after_entries`, `ha_compact_after_bytes`, `ha_auto_election`,
`ha_election_timeout_ms`, `ha_heartbeat_interval_ms`, `ha_leader_lease_ms`,
`ha_read_max_staleness_ms`). All HA keys are immutable across SIGHUP.

Inspection:

```bash
axion-ha status --addr 10.0.0.1:7000 --token-file /etc/axion/ha.token \
  --tls-ca /etc/axion/ha-ca.crt --tls-client-cert /etc/axion/ha-client.crt \
  --tls-client-key /etc/axion/ha-client.key --tls-server-name ha-a.internal
axion-ha state --data-dir /data/a
# encrypted HA state (uses --ha-key-file/--ha-key-env if set, else data key):
axion-ha state --data-dir /data/a --ha-key-file /etc/axion/ha-atrest.key
# or --data-key-file /etc/axion/data.key
# dynamic membership / leadership operations against the active primary:
axion-ha add-member --addr 10.0.0.1:7000 --token-file /etc/axion/ha.token \
  --id d --member-addr 10.0.0.4:7000 --standby
axion-ha add-member --addr 10.0.0.1:7000 --token-file /etc/axion/ha.token \
  --id d --member-addr 10.0.0.4:7000 --voter
axion-ha remove-member --addr 10.0.0.1:7000 --token-file /etc/axion/ha.token --id b
axion-ha drain --addr 10.0.0.1:7000 --token-file /etc/axion/ha.token
axion-ha promote-other --addr 10.0.0.1:7000 --token-file /etc/axion/ha.token --id b
# add --tls-ca/--tls-client-cert/--tls-client-key/--tls-server-name for TLS/mTLS primary RPCs.
```

`status` reports `base_index`, `base_lsn`, `last_index`, `local_lsn`,
`applied_index`, `applied_lsn`, `log_entries`, `log_bytes`, `compactions`,
`snapshot_index`, `snapshot_lsn`, epoch, fencing, `read_only`, `auto_election`,
`lease_valid`, `lease_epoch`, `lease_expires_in_ms`, `primary_last_index`,
`primary_last_lsn`, `primary_contact_age_ms`, `lag_entries`, `elections_started`,
`failovers`, `membership_version`, `members` (`id=addr:voter/standby`),
`joint` (active joint configuration `vN(old -> new)` or `none`), and last error.
`state` decodes the durable state file including snapshot metadata, compaction count,
lease metadata (`lease_epoch`, `lease_expires_at_ms`), committed membership, pending
membership, and active `joint_membership`. `axion-ha status` also accepts `--tls-cert`/`--tls-key`/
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
   active voter members (including itself). If the old primary is reachable and grants the
   vote, it fences itself immediately; if the old primary is down, the remaining
   majority elects the new primary. It then serves writable SQL and remaining standbys
   auto-discover it.
4. Verify with `axion-ha status` on the new primary and standby.

### Emergency takeover of a 2-node pair / old primary dead or externally fenced

With only 2 voters, a majority is 2, so normal promotion requires the old primary's
vote. Automatic election is rejected for 2-node clusters (it needs an external arbiter
or operator fence); use explicit promotion. If the old primary is confirmed dead/fenced
externally, start the standby with `--ha-role primary --ha-promote --ha-force-promote`.
This bumps the epoch and records single-node commit quorum (`force_single=true`). The old
primary, if it comes back as a writable primary, can no longer obtain quorum for its old
epoch and will fence itself on writes/probe; a fenced or stale data dir also refuses
writable startup. Rejoin it only as a read-only standby (or restore a fresh backup from
the new primary).

### Automatic failover (3/5-node clusters, `ha_auto_election`)

1. Enable `ha_auto_election` (or `ha_role=auto`) on every 3+ voter node with identical
   token/TLS/peer settings. One node may start as `ha_role=primary`; the rest start as
   standbys. `heartbeat_interval_ms < leader_lease_ms` and
   `election_timeout_ms >= leader_lease_ms + heartbeat_interval_ms` are required.
2. On primary crash or isolation, standbys lose heartbeats, wait their jittered election
   timeout, probe for a live primary, then run a majority election using persisted
   `epoch`/`voted_for` and log up-to-date checks. The winner commits `role=primary` and a
   lease, resets the HA log at its applied index/LSN, becomes writable, and remaining
   standbys auto-discover and replicate from it. Writes are acknowledged only after
   durable quorum ACKs and an active leader lease.
3. A primary that loses majority contact/lease fences itself (and auto-elected standbys
   step down to read-only standby); clients receive errors for unacknowledged writes.
   Rejoin an old primary as a standby with `--ha-role standby --ha-auto-election` (or
   restart it with `--ha-role primary --ha-auto-election`, which the CLI automatically
   falls back to read-only standby if the startup probe sees it is stale/fenced). If its
   local HA log diverged/contains uncommitted frames or is behind the new leader's base,
   the new leader automatically creates/streams its snapshot and resumes the log tail;
   no offline backup restore is required while the leader still has its snapshot/log.
4. Inspect `epoch`, `role`, `lease_valid`, `lag_entries`, and `last_error` with
   `axion-ha status`; `elections_started`/`failovers` show automatic transitions.

### Dynamic membership: add standby, promote to voter, remove

Membership changes require an active unfenced primary (valid lease in auto mode) and
durable joint consensus with majorities of both old and new voter configs; `ha_peers` in
each node's config is the bootstrap/legacy fallback, while committed membership and any
active joint phase persist in `.axion-ha-state` v5 and ordered membership log records.

1. Add the new node as a non-voting standby:
   `axion-ha add-member --addr <primary> --id <new> --member-addr <new-ha-addr> --standby`.
2. Start the new node with `--ha-role standby` (or `--ha-auto-election`) and
   `--ha-primary-addr <primary>`; wait for status on it and the primary to show the same
   `membership_version`, `members`, and caught-up `last_index`/`local_lsn`.
3. Promote it to voter with the same id/addr and `--voter` (or `add_member(..., true)`).
   The primary rejects this until the standby is running, unfenced, and caught up; the
   changed member must acknowledge prepare plus old/new voter majorities.
4. Remove a member with `axion-ha remove-member --addr <primary> --id <old>`; the current
   primary cannot remove itself (transfer/drain first). Stop the removed process; if it was
   partitioned during commit, current voters reject its votes/joins, but wipe/re-add it
   from a clean data dir before reuse. Preflight timeouts/missing quorum abort before the
   joint log entry is written and clear pending config; a failure during the joint/final
   phase leaves the durable joint config active (writes/elections require both quorums)
   and retrying the same change resumes its final commit. Primary restart discards an
   uncommitted trailing final log record and keeps/recovers the joint phase.

### Drain or targeted leadership transfer

- Graceful drain (auto-election cluster):
  `axion-ha drain --addr <leader-ha> --token-file ...` (or `HaPrimary::drain()` /
  `HaStandby::drain()`). The primary persists fencing, rejects writes, and closes
  sessions; auto standbys elect a successor; an auto-managed old primary steps down to
  read-only standby and rejoins automatically.
- Targeted handoff to a specific caught-up auto standby:
  `axion-ha promote-other --addr <leader-ha> --id <target>` (or
  `HaPrimary::promote_other(target)`). The old primary quiesces writes, waits for the
  target to reach its index/LSN, asks it to campaign immediately, and fences itself once
  the target becomes primary at a higher epoch. Transfer failures after the request fail
  closed (old primary fenced); pre-transfer catch-up timeouts abort without fencing.
  Static (non-auto) standbys cannot be in-process transfer targets.

### Primary failure detection

- A primary that loses quorum fails closed on the first unacknowledged write: it
  fences, returns errors, and refuses SQL afterwards. In auto mode it also fences when
  its majority lease expires even if no write arrives. When connectivity returns, an old
  primary that was demoted by a vote/probe stays fenced until re-bootstrapped/rejoined
  read-only.
- Without auto election, promotion is operator-initiated (or orchestrated by your
  process supervisor); without it there is no background auto-election timer, and
  standbys continuously reconnect and discover a newly promoted primary automatically.

## Graph replication (`server,ha,graph`)

When the active profile includes `graph` alongside HA, `axion serve` registers the graph
service as an `axion_ha::HaAuxState` and a `GraphReplicationHook` on the primary or
standby. Graph SQL commits on the primary (`axion-graph` WAL batch, bounded <=16 MiB /
4096 frames) are stored as ordered opaque HA log entries (payload magic `AXHX` + canonical
`GraphWalBatch` with epoch/sequence/CRC) with the current engine LSN duplicated, streamed
with the normal HA log, and acknowledged only after the configured quorum has durably
applied them. Standby apply validates the wrapper/CRC, applies idempotently by graph
sequence to the shared graph backend, checkpoints its local `graph.snap`/`graph.wal`
(encrypted when the data dir is encrypted), and persists HA last_index. Standby graph
writes are rejected as read-only (PGWire/RBAC and the graph hook both fail closed, and
SQL HTTP graph writes are rejected before mutation). Snapshot bootstrap streams a chunked
CRC32C auxiliary graph snapshot (`MSG_AUX_START/CHUNK/END`, canonical v2 snapshot) before
the engine snapshot when the primary has graph aux history at a compacted base; the
standby installs it and resets its local graph WAL base, then resumes aux log replay.
Failover/promotion keeps the standby's replicated graph files, so a promoted node serves
the last applied graph state; lagging/empty standbys request a fresh snapshot.

Guarantees and limits: graph and SQL transactions are separate (no distributed atomic
commit between graph mutations and SQL rows; graph commits replicate synchronously under
the same HA quorum/fencing and engine ordering is preserved only by serialized hook calls,
not a shared transaction). Graph reads on standbys are asynchronous and bounded by HA
replication lag; graph snapshot payloads are capped at 256 MiB and batches at 16 MiB.
Graph replication is wired for `axion serve --ha-*` and the in-process serve frontends
(PGWire/SQL HTTP); `axion-dr-agent` backup DR and `axion-sync` do not replicate graph WAL.
Manual/auto failover resnapshot behavior follows the engine HA rules above; no online
graph rekey/sync tooling is added beyond encrypted file rekey support.

## Limitations (honest)

- **Automatic election is opt-in; dynamic membership is single-in-flight durable joint
  consensus**: without `ha_auto_election`, a standby does not become primary on its own;
  an operator/process manager restarts it with `--ha-promote` (or `--ha-force-promote`
  for an externally fenced 2-node takeover). Auto election requires >=3 voter members and
  rejects 2-node clusters (use an external arbiter/operator fence). Online membership
  changes persist a joint `{old,new}` configuration and ordered `Joint`/`Final`/`Abort`
  log records, require old+new majorities during the joint phase, reject concurrent/stale
  changes and uncoordinated commits, keep immutable member addresses, and expect
  must-stopped/cleaned removed isolated nodes; final commit propagation is repaired by
  heartbeats/retry, crash recovery discards uncommitted final/abort records, and automatic
  safe rollback requires both old and new voter majorities (otherwise joint remains active
  until retry/heal). There is no pipelining/queueing of concurrent membership changes.
  Leader leases rely on bounded heartbeat/election timing between nodes (wall-clock fields
  in durable state are diagnostics/restart metadata, never trusted across restart).
  Pre-vote prevents an isolated minority from accumulating disruptive epochs; unfenced
  leader status probes propagate term/leader and wake replication reconnects, while
  fenced primaries stop probing. Validation runs an in-process packet proxy harness
  (delay/drop/duplicate/reorder/block), a real unprivileged multi-process loopback test
  (`crates/axion-cli/tests/ha_process.rs`: primary kill/failover, SIGSTOP/SIGCONT
  quorum loss/fencing, restart/heal, a process-level TCP proxy with an asymmetric
  one-way partition and duplicate/drop/reorder/first-frame-header corruption fault/recover),
  optional kernel `tc qdisc netem` via `scripts/ha_netem_test.sh` (root/netem on
  single-host loopback only), and a root-gated multi-host netns/veth script
  `scripts/ha_netns_test.sh` (3 network namespaces + bridge/veths + per-node netem
  delay/loss/reorder/duplicate/corruption, running the ignored process netns test;
  `--self-check` works unprivileged without claiming netns coverage and prints the exact
  skip when root/netns is unavailable). In the current unprivileged environment only the
  self-check/skip path and unprivileged process proxy test ran; real multi-host netns/veth
  execution remains unverified here. No production multi-host network soak, asymmetric
  kernel-netem matrix, or WAN latency/jitter validation is claimed.
- **Old primary rejoin is read-only/fenced**: a fenced primary rejects SQL; restarting
  it as an auto standby (or CLI auto fallback) demotes its data dir to read-only standby,
  and it resumes when its applied index/LSN matches the new leader's base/log or receives
  the new leader's snapshot. Unacknowledged local frames are discarded/replaced by that
  snapshot without manual backup restore while the new leader has its snapshot/log (if
  no snapshot exists it is created on demand from committed leader state). A manually
  started `--ha-role primary` process does not demote in place; it stays fenced until
  restarted/rejoined.
- **Follower reads are asynchronous**: local standby reads are not linearizable; the
  optional `ha_read_max_staleness_ms` guard bounds known heartbeat contact age and
  advertised lag but a primary write can still race with the local read. Use
  `wait_for_index`/`wait_for_lsn` with a known token and accept the bounded-staleness
  caveat; writes always go to the active leader.
- **In-doubt writes on failover**: a write batch is acknowledged only after quorum ACKs
  and an active lease, but if quorum/lease is lost mid-flight the client receives an error
  while a standby may already have applied those frames; a later elected leader can include
  such an in-doubt committed row. Client retries should be idempotent (primary-key conflicts
  or application dedupe). The concurrent-failover test checks all acknowledged IDs survive
  exactly once and does not assume errored attempts are absent.
- **Promoted primary log base**: a promoted primary starts a new HA log at its applied
  index/LSN and (both automatic and manual `--ha-promote`/`--ha-force-promote`)
  automatically checkpoints a durable snapshot at that base before advertising
  writability. Standbys at exactly that position resume from the base; lagging standbys
  snapshot-bootstrap online. If a snapshot is absent later, the primary creates one on
  demand when a standby needs bootstrap from a state with no snapshot.
- **Snapshot transfer limits**: snapshot streaming is chunked on the wire but assembled
  in memory on the primary/standby (inner snapshot decode + engine install) with a
  512MiB advertised length cap. Snapshots come from compaction, automatic promotion
  checkpointing, or lazy on-demand creation when state has no snapshot; a missing/corrupt
  snapshot file or totally lost primary log+snapshot fails closed (offline backup restore
  then required). Snapshot compaction/export holds the primary's engine/HA locks while
  exporting the live state to disk, so commits pause during that window. Full
  physical-backup streaming is not implemented.
- **Compacted log base**: compaction advances `base_index`/`base_lsn` and drops covered
  log entries. A standby behind that base gets the snapshot (or the primary creates one
  if state has none); corrupt/missing snapshot files fail closed rather than streaming
  partial state. Snapshot files/state are validated fail-closed on startup.
- **Encrypted HA scope and key limits**: HA at-rest encryption protects local
  `.axion-ha-state`/`.axion-ha-log`/`.axion-ha-snapshot` files (and `EncryptedEnv` protects
  engine WAL/SST/snapshot files). HA RPC/snapshot payloads remain plaintext on the wire
  unless HA TLS/mTLS is enabled; at-rest encryption does not replace transport security
  or token auth. HA keys are raw 32-byte keys from files/env (no HA-specific KMS/HSM
  integration), nonces rely on host OS RNG, there is no online rekey (use offline
  `axion rekey`), and plaintext/encrypted HA directories do not mix or auto-migrate
  (recording a key on a legacy plaintext HA directory fails closed until rekeyed). An
  incomplete trailing encrypted log record fails closed instead of truncating a torn
  tail; restore from standby/snapshot/backup. Wrong keys/tamper/truncation fail closed
  as tested, but host key compromise exposes local HA files and an attacker with the key
  can read all local HA data.
- **Dynamic membership / drain tooling limits**: see the dynamic membership section and
  above bullet; `ha_peers`/`ha_*` config keys remain immutable on SIGHUP, while committed
  state v5 membership overrides them at restart. Adding a voter requires an already
  running/caught-up standby (add standby then promote); removing the current primary is
  rejected (drain/transfer first); `promote_other` requires an auto-election target
  (static standby still needs stop/restart operator promotion); failed preflight changes
  abort without activation, failures after entering the joint phase trigger automatic
  both-quorum `Abort` rollback when both majorities are reachable, and otherwise leave
  both quorums required with a status diagnostic until the same change is retried after
  heal (or operator recovery); a change can still remain single-in-flight/stuck in joint
  phase if the new-config majority is gone and the same change is never retried. Unknown
  future/foreign phases fail closed as corrupt log records. Multi-process `axion serve`
  restart is still how static/manual role transitions happen; the packet proxy harness,
  multi-process loopback test, and root-gated netem/netns scripts are validation tools,
  not production network emulators.
- **TLS trust model**: TLS/mTLS is fail-closed with a single CA PEM per node and no
  system-root fallback, CRL/OCSP revocation, or separate server/client CA fields. In
  `ha_tls_require=false` mode the server still verifies any presented client certificate
  against `ha_tls_ca` but allows clients without a certificate (server-auth TLS);
  `ha_tls_require=true` mandates CA-signed client certificates on every connection and a
  client identity on outbound RPCs. Tokens are separate shared secrets; use long random
  tokens and restrictive file permissions.
- **Read-only standby semantics** are implemented at the SQL frontend/RBAC classifier
  and dynamic HA hook; direct library callers must not open a standby engine for writes.
  A stale isolated old primary can still serve stale reads only while it is not fenced;
  auto primaries fence on lease expiry even without a write, and writes are never
  acknowledged without quorum + an active leader lease.
- Commit latency includes local WAL fsync + network round trip + standby apply/fsync;
  the engine mutex is held while waiting for quorum so reads on the primary block
  during that window. Standby replication sessions poll for ACKs with a short read
  timeout (2ms) for uniform plaintext/TLS framing. No pipelined parallel commit group
  beyond the existing SQL group committer.
- `COPY FROM STDIN` on a standby is rejected by the read-only SQL classifier; use a
  writable primary for bulk load.
- Profile-driven HA (`server,ha`/`cluster`) enforces presence of complete HA config for
  HA mode; `--profile cluster` with `cluster_*` sharded options instead starts the
  dedicated sharded SQL HTTP and/or PGWire frontend (see `docs/facade.md`), optionally
  with the separate `axion-sharding::control` networked Raft metadata/2PC control plane
  and bounded synchronous shard WAL replication (`cluster_shard_replicas`, manual
  promotion). Those are distinct from `axion-ha` SQL primary/standby synchronous WAL
  replication and automatic quorum election; without `axion-ha` HA config the sharded
  control plane is metadata/journal quorum replication only, not full SQL data-plane HA.
  `cluster` without sharded options starts a single HA primary/standby node as
  configured.
