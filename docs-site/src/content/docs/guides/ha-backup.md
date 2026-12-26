---
title: HA, backup & DR
description: Synchronous HA replication and failover, online/offline backups, PITR, key rewrap, DR agent and sharded clusters.
---

Availability features are edge adapters over the deterministic storage/WAL kernel. They are
packaged as separate crates and CLI surfaces; the default single-node deployment does not run
them unless configured.

## Synchronous HA (`axion-ha`)

`axion serve --ha-*` (or `ha` config keys) runs a synchronous primary/standby replication
cluster:

- **RPO-0 quorum commit:** exact WAL frames are captured at the group committer and replicated
  over a durable framed-TCP HA log; writes modify the engine only after quorum acknowledgment
  (or the configured sync-replica set).
- **TLS/mTLS** on HA RPCs is optional and fail-closed when configured; payloads are plaintext
  on the wire if TLS is not enabled.
- **At-rest encryption:** encrypted data directories are supported; HA state/log/snapshot files
  use authenticated `AXHE` containers with the engine data key or separate `ha_key_file` /
  `ha_key_env`. Wrong key, tamper/truncation and plaintext↔encrypted downgrade fail closed.
- **Read-only standbys** maintain an identical LSM state with crash-safe pending-apply/snapshot
  resume, duplicate/gap handling and catch-up.
- **Epoch fencing & promotion:** majority voting with persisted epochs/terms, non-mutating
  pre-vote, open primaries fenced to read-only on next contact. Promotion creates/uses a
  durable base snapshot and bootstraps lagging standbys via chunked CRC32C-checked snapshots
  (in-memory transfer, 512 MiB cap on primary/standby). Missing/corrupt snapshots or lost
  primary state fail closed to backup restore.
- **Automatic election/leases:** opt-in `ha_auto_election` adds heartbeat-driven majority
  election with persisted terms/votes and majority leader leases/heartbeats (3+ voters; 2-node
  auto-election is rejected — use explicit `--ha-promote`/`--ha-force-promote` with external
  fencing).
- **Dynamic membership:** `axion-ha add-member|remove-member|drain|promote-other` performs
  quorum-approved single-in-flight membership changes (old + new voter majorities must ack),
  targeted leadership transfer and drain; members must be running/caught up and addresses are
  immutable. Isolated removed nodes must be stopped/cleaned. Rollback when a quorum is
  unavailable follows the documented safe-abort/deferred-rollback semantics.
- **Follower reads:** read-only standby SQL is asynchronous; `axion-ha status` exposes applied
  index/LSN, primary contact age and lag diagnostics; an optional bounded-staleness guard can
  wait for fresh contact + zero known lag, but this is **not linearizable** reads.

Operational runbook and exact flags/config:

- [`docs/ha.md`](https://github.com/fnprog/axiondb/blob/main/docs/ha.md)
- `axion-ha status|state|add-member|remove-member|drain|promote-other`

**Honest limits:** hosted CI does not execute multi-host `netem` partitions (in-process TCP
proxy, process-level asymmetric-fault proxy and root-gated loopback netns scripts exist; real
multi-host path was not executed in the unprivileged environment). Snapshot transfer is
in-memory/bounded. Critical failover on a 2-node pair or lost quorum needs external fencing and
operator action.

## Backup, restore, PITR & rekey

`axion-backup` provides content-addressed full and incremental backups of `TableEngine` /
`RowStore` physical files (SST/WAL/manifests/snapshots) with schemas, checksums, LSN/checkpoint
basis, PITR targets, retention pruning, optional encrypted envelopes and repository-wide key
rewrap.

```sh
# offline CLI flow (stop the server before backup/restore for this path)
cargo run -p axion-cli -- backup create --data-dir ./axion_data --repo ./axion_backup
cargo run -p axion-cli -- backup verify --repo ./axion_backup
cargo run -p axion-cli -- restore --repo ./axion_backup --data-dir ./axion_restored
cargo run -p axion-cli -- backup prune --repo ./axion_backup --keep 3
```

Encrypted data directories use separate keys for data and backups:

```sh
export AXION_DATA_KEY='<64-hex-data-key>'
export AXION_BACKUP_KEY='active=b1;b1=<64-hex-backup-key>'
axion backup create --data-dir ./axion_data --repo ./axion_backup \
  --incremental --data-key-env AXION_DATA_KEY --key-env AXION_BACKUP_KEY
axion backup verify --repo ./axion_backup --key-env AXION_BACKUP_KEY
axion restore --repo ./axion_backup --data-dir ./axion_restored \
  --data-key-env AXION_DATA_KEY --key-env AXION_BACKUP_KEY
```

- **Online backups** via admin `POST /backups` (and async jobs) hold the engine mutex only for
  snapshot staging, copy/commit blobs outside the lock, and reject active transactions. Job
  progress/cancellation and bounded job history are available; history persists only when
  `online_backup_jobs_file` is configured. There is **no durable/resumable job queue or
  built-in scheduler** beyond external timers/systemd units.
- **Key rotation:** offline `axion rekey` migrates an encrypted data directory to a new key
  (including optional HA subtree keys) with verify-before-success; `axion backup rewrap`
  rotates a backup repository's key ring. Keep the old key until old backups/copies expire.
- **Verify/repair:** `axion verify --data-dir ...` checks integrity and supports repair/salvage
  modes; `axion backup verify` verifies repository manifests/blobs.
- **Crypto:** XChaCha20-Poly1305 (default) and AES-256-GCM v2 envelopes; optional HTTP KMS
  provider with operator-declared attestation fields; `fips_mode` is fail-closed operator
  policy only (**not** FIPS 140 certification; no HSM client). See
  [`docs/fips-kms.md`](https://github.com/fnprog/axiondb/blob/main/docs/fips-kms.md).

## Remote DR agent (`axion-dr-agent`)

For a second host/repository copy, `axion-dr-agent` runs a read-only authenticated framed-TCP
primary server serving backup repository data to a polling standby replicator:

- optional fail-closed TLS/mTLS, token from file/env;
- persisted epoch/fencing metadata, atomic blob/manifest commits, CRC/size verification,
  reconnect/resume state;
- optional advisory `flock` lease-gated auto-promotion after consecutive failures;
- offline `promote` restore into a new empty data directory with durable epoch increment.

This is **asynchronous backup-based DR** (RPO bounded by backup cadence + poll/transfer time),
not synchronous quorum fencing. Critical failover still requires external fencing and an
operator decision. See [`docs/deployment.md`](https://github.com/fnprog/axiondb/blob/main/docs/deployment.md).

## Sharding & cluster paths

- `axion-sharding` (library) provides a deterministic CRC32C router, multi-Raft shard-group
  simulator, fault injection, cross-shard 2PC, versioned token routing with split/move/merge
  resharding, and bounded-staleness follower reads. `SqlShardCluster` adds sharded SQL routing,
  physical online SQL row resharding (shadow snapshot + dual writes + cutover/cleanup) and a
  quorum-replicated coordinator journal with failover/recovery.
- `axion serve --profile cluster` starts a dedicated sharded SQL HTTP frontend over local disk
  shards with coordinator journal dirs and reshard APIs. It supports a deliberately limited SQL
  subset (no joins/CTEs/subqueries/set ops/HAVING/params), has no PGWire/TLS/admin/sync/online
  backup/encrypted shards, and its coordinator replication is in-process mirrored journals,
  **not** a turnkey networked Raft cluster.
- `axion-db`/`axion-consensus` provide the deterministic Raft/replicated-KV building blocks
  used by simulations and tests.

**Honest limits:** production multi-node orchestration, rolling upgrades, live multi-host
fault drills and fully automatic multi-shard SQL routing remain roadmap work. See
[`docs/adaptive-plan.md`](https://github.com/fnprog/axiondb/blob/main/docs/adaptive-plan.md)
and [Status & limitations](../../reference/status/).
