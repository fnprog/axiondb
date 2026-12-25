# Deterministic Simulation Testing (DST) Guide

## How `SimEnv` Models Real Storage Faults

Real filesystems buffer writes in the OS page cache until `fsync` (`sync_all`) completes. A power loss or process crash before `sync_all` can:
1. Drop uncommitted writes entirely.
2. Persist a **torn write** (only a prefix of a buffered write reaches disk).
3. Leave garbage/corrupted bytes at the tail of an interrupted write.
4. Return transient I/O errors (`IoError::Interrupted`) mid-operation.

`axion_hal::SimEnv` models this explicitly per file using two buffers:
- `staged`: What the process has written (`write_at` / `set_len`) and can read back immediately (`read_at`).
- `durable`: What has survived `sync_all()`.

### Fault Injection Modes (`FaultConfig`)
- `write_error_prob_pct`: `write_at` may write a random partial prefix to `staged` and return `IoError::Interrupted`.
- `sync_error_prob_pct`: `sync_all` may fail with `IoError::Interrupted` without advancing `durable`.
- `torn_write_prob_pct`: On `SimEnv::crash()`, dirty files can either drop all uncommitted bytes (`staged = durable`) or persist a random torn prefix between `durable.len()` and `staged.len()`.
- `corrupt_torn_tail_prob_pct`: When a torn write occurs, the last 1..=8 bytes of the torn tail may be mutated to simulate sector/tail corruption.
- `out_of_order_dirty_prob_pct`: when > 0, each dirty write/truncate op queued since the last successful sync is persisted independently (in shuffled order) on `crash()`, modeling out-of-order power-loss persistence and holes.
- `enospc_prob_pct`: `write_at` persists a partial prefix and returns `IoError::NoSpace`.
- `short_write_prob_pct`: `write_at` returns `Ok(n < len)` for a short write without error.
- `partial_sync_prob_pct`: `sync_all` persists a random subset of pending ops and returns `IoError::Interrupted`.
- `rename_error_prob_pct`: `rename_file` fails with `IoError::Interrupted` without mutating the directory.
- `IoError::NoSpace`: modeled by ENOSPC/short-write faults and mapped from OS errno 28 in `OsEnv`.
- `SimEnv::corrupt_byte(path, offset)`: Explicitly flips a bit in both `durable` and `staged` to test mid-log CRC32C detection.
- **Async buffer ownership**: `AsyncStorageFile` submissions track in-flight `BufferId`s across all files in a `SimEnv`. Reusing a buffer id before its completion is reaped returns `IoError::BufferInUse`, mirroring the io_uring rule that a buffer must not be touched while the kernel still owns it.

## Running & Reproducing DST Runs

Run the full workspace test suite (including the 100,000-op WAL crash-recovery simulation):

```powershell
cargo test --workspace
```

Run the CLI simulator with custom seed and cycle counts:

```powershell
cargo run -p axion-cli -- sim --cycles 100000 --seed 42
```

If any DST test fails, re-run with the exact seed via `AXION_SEED`:

```powershell
$env:AXION_SEED = "123456789"
cargo test -p axion-wal --test dst_crash_recovery test_dst_100k_crash_recovery -- --nocapture
```

Run the multi-node Raft cluster simulator:

```powershell
cargo run --release -p axion-cli -- cluster-sim --nodes 5 --ticks 5000 --seed 42
```

## Adversarial DST Roadmap

### Single-Node Storage Hardening (Phase 1.5)
- **Out-of-order dirty writes on crash**: Implemented in `SimEnv` (`out_of_order_dirty_prob_pct`) and covered by `fault_model.rs`, `power_loss_wal.rs`, and `dst_power_loss.rs`.
- **Disk-full (`ENOSPC`) spikes**: Implemented as partial-prefix `IoError::NoSpace` plus short-write/partial-fsync/rename faults; covered by multi-seed `dst_power_loss.rs` and focused regressions (see docs/durability-physical.md).
- **Mutation-testing sanity checks**: Periodically verify test suite sensitivity by disabling CRC32C checks or torn-tail truncation locally and confirming the DST harness panics immediately.
- **Multi-seed CI sweeps**: Run multi-hundred-seed sweeps in `--release` mode to surface rare crash-during-recovery interleavings.

### Multi-Node Network Torture (Phase 2)
`axion_hal::SimNetwork` injects deterministic adversarial network behavior (`NetworkFaultConfig`):
- **Packet drops, duplicates, and variable delays/reordering** via a `(deliver_at, seq)` priority queue.
- **Asymmetric network partitions** (`partition_link(from, to)`), e.g., `A -> B` dropped while `B -> A` succeeds.
- **Gray / slow zombie nodes** (`set_node_delay(node, extra_ticks)`), starving heartbeats and stalling replication without cleanly crashing the process.
- **Safety & linearizability invariants**: Every tick of `run_cluster_simulation` verifies Election Safety (at most one leader per term), Log Matching, State Machine Safety (committed prefix agreement across live nodes), and permanent Committed Durability.
- **Corrupted WAL repair**: Deterministic tests corrupt a follower's or active leader's durable Raft WAL mid-log, restart the replica, and verify it refuses leadership/voting until the surviving majority resends the lost entries from the leader (or installs a snapshot) and converges to the same log and committed prefix.
- **Liveness mode**: `run_cluster_liveness_simulation` permanently removes/isolates every node outside the minimal core quorum and requires the surviving core to keep committing proposals.
- **Byte-for-byte storage check**: after replicated-KV chaos and heal, caught-up replicas' deterministic `storage_image_bytes()` snapshots are compared byte-for-byte.
- **Time acceleration**: cluster reports expose simulated ticks, wall-clock microseconds, and measured time-acceleration ratio (`simulated ticks / wall ms`).
- **Decoder fuzzing**: deterministic PRNG-generated and mutated byte streams are fed to WAL recovery, row/schema codecs, snapshot decode, LSM manifest/SST parsing, `.axcol` parsing, and Raft message decoding to catch panics/OOMs.
- **Kani proofs**: bounded Kani harnesses verify CRC32C streaming/chunking equals one-shot, key/row codec ordering/roundtrip/length invariants, and HLC packing/monotonicity/overflow guards; see [Formal Verification (Kani)](#formal-verification-kani) for exact harnesses, commands, and limits.
- **Multi-Raft sharding**: `axion-sharding` tests deterministic CRC32C routing and batch partitioning, simulated replica faults across independent shard groups with convergence/byte-identical replica images, and cross-shard 2PC commit, explicit abort, and prepare-timeout abort paths with staged writes remaining invisible until commit.
- **Cold-backed RowStore**: `dst_mvcc` verifies checkpointed values move to the cold snapshot index (`in_memory_version_keys() == 0`), reads/scans come from disk, active MVCC snapshots survive checkpoints that hydrate the old baseline, and reopen/recovery preserves MVCC state.
- **At-rest encryption**: `axion-crypto` tests deterministic nonce derivation from `Environment::random_u64`, XChaCha20-Poly1305 file/snapshot roundtrips, tamper/wrong-key/truncation rejection, ciphertext non-disclosure, decoder fuzzing on random envelopes, and transparent `EncryptedEnv` random-access blocks, sparse holes, truncate/grow, RowStore/LsmStore checkpoints, and raw-file plaintext non-disclosure.

## Production Config, Security & Connector Tests

Additional integration suites exercise the production/edge surfaces:

- `axion-cli` `tests/serve_cli.rs` + `serve.rs` unit tests: strict JSON schema/validation
  (including LDAP/admin token/online-backup flags), admin HTTPS listener, SIGHUP reload of
  user/TLS/admin TLS/JWT/LDAP/admin-token files, immutable-field rejection, periodic
  dirty-state flush wiring, and synchronous/async/staged online backup jobs (including
  durable `online_backup_jobs_file` reload).
- `axion-pgwire` `tests/reload_and_admin_tls_e2e.rs`, `tests/admin_scopes_e2e.rs`,
  `tests/online_backup_http_e2e.rs`, `tests/oidc_advanced_e2e.rs`, and
  `tests/ldap_advanced_e2e.rs`: atomic config reload, admin TLS, scoped admin token
  401/403/audit/metrics behavior, online backup staging/progress/cancel/persisted jobs,
  OIDC redirects/proxies/system roots/background refresh, and LDAP paging/compound
  filters/referral opt-in.
- `axion-cdc-connectors` `tests/cdc_security.rs`, `tests/pg_kafka.rs`, and
  `tests/kafka_limits.rs`: PG TLS/SCRAM/MD5 auth and atomic pgoutput transactions; Kafka
  TLS/SASL PLAIN/SCRAM-SHA-256 framing, gzip/snappy compression, consumer groups,
  transactional producer subset and limit/error paths; HTTP NDJSON retry/webhook retry.
- `axion-lakehouse` `tests/remote.rs`: SigV4 signing, redirect re-signing, retry/backoff,
  multipart uploads, and `http-transport`/`http-tls` transport tests (feature-gated).
- `axion-dr-agent` `tests/drnet.rs`: authenticated read-only protocol, TLS/mTLS server and
  client verification failures/wrong CA/wrong hostname, token file permissions/env/CLI
  conflicts and redaction, standby resume and crash/restart, verification failures,
  framing/path-safety, offline promotion epoch/marker, lease-gated auto-promotion, and
  old-primary fencing/split-brain refusal.
- `axion-backup` `tests/prepared_backup.rs` + `tests/progress_cancel.rs`: staged prepare/
  commit snapshots (lock-split, hardlink/copy, encrypted data-dir staging, cleanup) and
  progress callbacks/cooperative cancel with no committed manifest on cancellation.
- Release packaging checks: `scripts/package_release.sh --dry-run`, deterministic SBOM
  self-check (`scripts/generate_sbom.py`), optional GPG/OpenSSL sign+verify smoke in CI,
  and `scripts/docker_smoke.sh --dry-run` static checks.

### HA Joint Consensus, Multi-Process, and Kernel-Netem Validation

- **`axion-ha` joint membership tests** (`crates/axion-ha/tests/joint_membership.rs`):
  v1-v4 legacy state decode + v5 joint roundtrip, ordered membership log records
  (`AXHM` `Joint`/`Final`/`Abort` payloads at the current WAL LSN) and corrupt LSN
  rejection, joint-phase quorum requiring both old and new majorities under node
  loss/fencing (including healing with the new voter), crash before final commit (joint
  preserved, uncommitted final/abort log record discarded) vs after final commit,
  automatic safe rollback on startup when both old+new quorums are reachable, a
  final-timeout scenario where new-config majority is lost (stays safely in joint with a
  `rollback` diagnostic, then heals and retries the same change to commit Final), and
  compaction during active joint state preserving v5 joint config + reconstructing the
  `Joint` record on crash recovery, concurrent membership-change rejection, stale
  membership-version/non-next/uncoordinated-commit frame rejection, stale-primary
  heartbeat version rejection without membership regression, and quorum-intersection
  safety checks. `membership_drain.rs` covers add standby/promote/remove and
  drain/transfer behavior.
- **Real multi-process tests without root** (`crates/axion-cli/tests/ha_process.rs`,
  Unix): launches real `axion serve --ha-*` processes with separate temp data dirs on
  loopback. First test verifies base quorum replication, primary process kill + majority
  auto-failover + follower convergence, SIGSTOP of a follower causing quorum loss and
  write rejection/fencing, then SIGCONT + restart of the old primary data dir as
  standby, re-election, and convergence. Second test inserts a real process-level TCP
  proxy between the processes and validates an asymmetric one-way partition (`b->a`
  blocked while `a->b` works: a+c majority continues, b lags/stays standby, heal
  catches up) plus a faulted link (first-frame-header corruption, duplicate, drop,
  reorder) where a+b keeps committing, the faulty standby reconnects/retries, and after
  clearing faults all nodes converge to the same LSN. Both tests require no
  root/Docker, use deterministic state/LSN waits/timeouts instead of fixed sleeps, and
  exercised real OS processes/TCP sockets.
- **Optional kernel netem scripts**:
  - `scripts/ha_netem_test.sh`: root-gated single-host loopback netem (`delay/loss/
    reorder` on `lo`) around the `ha_process` tests; skips clearly (exit 0) without
    root/netem and restores the loopback qdisc on exit.
  - `scripts/ha_netns_test.sh`: multi-host network-namespace validation that builds
    first, creates 3 Linux network namespaces + veth pairs + bridge, applies per-node
    `tc qdisc netem delay 8ms 3ms loss 1% reorder 5% duplicate 1% corrupt 0.5%`, runs the
    `netns_veth_netem_multihost_failover_and_heal` process test (3 isolated `axion serve`
    processes, primary kill/failover, write/convergence, old-primary read-only rejoin),
    and tears down namespaces/veths/bridge/temp dirs on exit. It uses process network
    namespaces (`unshare -n`/`nsenter`) rather than `/var/run/netns`, so it runs either as
    root or unprivileged via `unshare -Urn` (the script re-execs itself when possible).
    Validated on 2026-12-25 as uid 1000 inside a user+net namespace: all 3 qdiscs active
    and the real test passed in 3.67s (`PASS (multi-host netns/veth + kernel netem
    delay/loss/reorder/duplicate/corrupt)`). `--self-check` checks syntax/static
    setup/cleanup without claiming netns coverage; if unavailable it prints a clear SKIP
    and exits 0 (or exit 2 with `--require`). This is isolated kernel namespaces/veths on
    one host, not physical multi-machine validation, and does not cover WAN latency/jitter
    or long-duration soak.
- **Timing/flake root cause and fix**: HA tests use real wall-clock timeouts and
  ephemeral loopback ports. The pre-existing auto-election flake
  (`five_node_auto_failover_keeps_majority_quorum` transient SQL error,
  `common/mod.rs:427`) and a related minority-partition timing race were traced to new
  leaders having only a short `leader_lease` window: standbys only adopted a promoted
  leader's new epoch after joining a replication session (or receiving a heartbeat), while
  the leader's probe loop only counted peers whose status epoch was >= its own, so under
  load the leader could expire its own lease/fence before majority sessions established,
  or a standby in reconnect backoff could miss the write quorum timeout. Fix:
  backward-compatible `MSG_STATUS_HINT` status probes (old peers reject and prober falls
  back to `MSG_STATUS`) let unfenced leaders propagate epoch/leader, reset standby
  election timers, and wake replication reconnect backoff within 5ms; fenced primaries
  stop sending probes/hints so they cannot suppress a surviving majority election;
  election winners also reset election deadlines on vote grants and probe immediately on
  startup. `protocol_robustness.rs` adds a direct hint-propagation regression test.
  Repeated local runs after the fix: full `auto_election` suite 10/10 with 4 test threads,
  `five_node_auto_failover_keeps_majority_quorum` 20/20 isolated, full `axion-ha` clean
  runs 3/3 (one intermediate run failed only with host `/tmp` ENOSPC, not a test
  assertion), the two-test `ha_process` suite 5/5 (plus a final run after adding spawn
  stderr diagnostics/retry on transient bind/startup races), `cargo check --workspace`
  passed, `cargo run -p axion-cli -- sim --cycles 100000 --seed 42` passed, and a final
  `cargo test --workspace --no-fail-fast` passed (exit 0). Run `cargo test -p axion-ha`
  repeatedly and investigate any timeout instead of assuming it is benign; the earlier
  `encrypted_ha` wait-predicate fix (wait for durable `snapshot_index`) remains.

These are deterministic/integration checks; they do not replace multi-host production
soak, TLS/CA interoperability testing, or backup/restore drills. A full Docker build/run
smoke requires a Docker daemon plus `openssl`/`psql`; Helm chart template validation
requires the `helm` CLI, so where `helm` is absent only static YAML/shell checks apply.

## Differential SQL Correctness Against SQLite

`scripts/sql_diff_sqlite.py` is a deterministic, stdlib-only differential SQL harness. It starts `axion serve` on an ephemeral loopback address with a temporary data directory, speaks to it with the minimal PGWire v3 client pattern from `scripts/bench_compare.py`, and runs the same SQL matrix against SQLite (`sqlite3`) on identical schema/data generated from `--seed` and `--rows`.

```sh
# Build an axion binary (or pass an existing path via --axion-bin)
cargo build -p axion-cli

python3 scripts/sql_diff_sqlite.py --axion-bin target/debug/axion \
    --rows 32 --seed 42 --json-out sql-diff.json

python3 scripts/sql_diff_sqlite.py --axion-bin target/debug/axion --json
python3 scripts/sql_diff_sqlite.py --self-check
```

Coverage (122 cases / 253 executed statement checks at the default matrix; **non-exhaustive**):
- NULL/three-valued-logic predicates, `IN`/`NOT IN` (including NULL), `BETWEEN`/`NOT BETWEEN`, boolean columns/predicates
- `LIKE`/`NOT LIKE` (SQLite `PRAGMA case_sensitive_like=ON` aligns ASCII case sensitivity), `LOWER(name) LIKE` portable case-insensitive equivalent
- inner/left joins, aggregates/`GROUP BY`/`HAVING`, global aggregates over empty input, `DISTINCT`, `ORDER BY`/`LIMIT`/`OFFSET`
- `UNION`/`UNION ALL`/`INTERSECT`/`EXCEPT`, `CASE`, `CAST`, checked NULL-propagating arithmetic, scalar functions
- correlated/uncorrelated subqueries and non-recursive/chained CTEs
- views, materialized views (`CREATE MATERIALIZED VIEW`/`REFRESH MATERIALIZED VIEW` on Axion; plain SQLite `VIEW` queried after each refresh)
- transactions (`BEGIN`/`COMMIT`/`ROLLBACK`), savepoint rollback, constraints (`PRIMARY KEY`, `UNIQUE`, `NOT NULL`, `CHECK`, `FOREIGN KEY`) and `ON CONFLICT` upsert/do-nothing/DO UPDATE SET expressions with `excluded.*`
- `COUNT(DISTINCT expr)`/grouped/HAVING/expression cases, `DATE`/`TIMESTAMP` basic comparisons/ordering via ISO string literals, window functions (`ROW_NUMBER`, `RANK`, `COUNT`/`SUM`/`MIN`/`MAX`/`AVG` over partitions/running frames), ASCII bytewise and `COLLATE NOCASE` expression collation for comparisons/ordering/grouping/distinct, plus column/index DDL `COLLATE NOCASE`/`BINARY`

Normalization/type handling: column names compare case-insensitively; Axion PGWire boolean `t`/`f` normalizes to SQLite `1`/`0`; numeric cells canonicalize through `Decimal` (`20 == 20.0`, no epsilon tolerance); text/date/timestamp values compare as exact strings; results without `ORDER BY` are sorted canonically before comparison while `ORDER BY` cases compare order exactly. Per-dept salary averages are constructed to be exact integers to avoid float formatting differences.

Known dialect differences are explicitly skipped and reported: `ILIKE` (SQLite lacks it), raw boolean literal output (`t`/`f` vs `1`/`0`), typed `DATE '...'`/`TIMESTAMP '...'` literals, and `INTERSECT ALL`/`EXCEPT ALL`. Scalar subqueries in the `SELECT` projection, aggregate expressions, expression `UPDATE ... SET`, `COUNT(DISTINCT ...)`, `ON CONFLICT ... DO UPDATE SET` expressions/`excluded.*`, ASCII `COLLATE NOCASE` expression semantics, and self-referential foreign-key actions are covered in the matrix. Column/index DDL `COLLATE NOCASE`/`BINARY` (PK/UNIQUE/index storage, lookups, ordering/grouping/distinct/min-max, CHECK, joins, DML, ALTER ADD COLUMN) is covered; non-ASCII/Unicode `UNICODE_NOCASE` (Axion-only), locale collation (fail-closed), and multi-argument `COUNT(DISTINCT a, b)` (Axion extension) are not asserted. `axion serve` is run unauthenticated with default settings; SQLite uses in-memory DB with `PRAGMA foreign_keys=ON`.

Verified locally at rows=12/32/64 across multiple seeds (e.g. `--rows 12 --seed 42`: **118 cases passed, 0 failed, 4 skipped; 253/253 checks passed**; `--fuzz 200` seeds 42/2026: **338 passed, 0 failed, 4 skipped; 888/842 checks passed**). `--json-out` writes full per-failure details, first differing query/result, and skipped-case reasons; exit code is non-zero on any mismatch. This matrix is a confidence aid, not a complete SQL conformance suite; non-ASCII/locale collation, recursive CTEs, `RIGHT`/`FULL` joins, `NULLS FIRST/LAST`, and broad type/dialect edge cases are not asserted.

### CI/Soak Automation for Differential SQL and QA Tools

`.github/workflows/ci.yml` runs a `qa-tools` job on push/PR:

```sh
cargo build -p axion-cli -p axion-loadtest
python3 scripts/bench_compare.py --self-check
python3 scripts/sql_diff_sqlite.py --self-check
python3 scripts/sql_diff_sqlite.py --rows 12 --seed 42 \
  --axion-bin target/debug/axion --json-out sql-diff-ci.json
./target/debug/axion-loadtest --clients 2 --ops-per-client 100 \
  --workload mixed --seed 42 --report-json loadtest-ci.json
```

It uploads `sql-diff-ci.json` and `loadtest-ci.json` as artifacts. `.github/workflows/soak.yml` adds a `qa-soak` job (nightly/manual) that builds release binaries, repeats the 64-row SQL differential run (`--rows 64 --seed 42 --axion-bin target/release/axion --json-out sql-diff-soak.json`), runs `scripts/soak.sh --runs 1 --profile release -- --clients 8 --ops-per-client 2000 --workload mixed --read-pct 70 --rows-prewarm 1000 --seed 42 --fail-fast` (report in `soak-reports/soak-run-1.json`), and runs a small `scripts/bench_compare.py --axion-bin target/release/axion --rows 200 --repeat 50 --seed 42 --json-out bench-soak.json --markdown-out bench-soak.md` (PostgreSQL is skipped unless `--postgres-url` is supplied; there is no separate `--skip-postgres` flag). All JSON/Markdown reports are uploaded as `soak-qa-reports`.

Locally observed with a debug build: both self-checks print `self-check: OK`; SQL differential at rows=12 and rows=64 with seed=42 gives **118 cases passed, 0 failed, 4 skipped; 253/253 checks passed**; embedded mixed loadtest at clients=2/ops=100 gives **200/200 ops, 0 errors, invariants `all_ok=true`**; and a debug `scripts/soak.sh --runs 1 -- --clients 2 --ops-per-client 20 --workload mixed --fail-fast` gives 40/40 ops and `all_ok=true`.

Limitations: these are bounded CI/simulation checks, not a long-duration production soak or hardware benchmark. The loadtest/benchmark workflows assert exit status, invariant checks, and no unexpected SQLSTATE errors only — never wall-clock latency thresholds — because timings are host- and load-dependent. The SQL differential job is a non-exhaustive portable-subset matrix with four documented skipped dialect cases, and the benchmark harness runs SQLite in-process versus AxionDB over TCP without result cross-validation.

## Formal Verification (Kani)

Kani harnesses are compiled only under `#[cfg(kani)]`, so normal workspace builds and tests do not depend on Kani. Run them with Kani 0.68.0 (CBMC 6.11.0):

```sh
cargo kani -p axion-hal
cargo kani -p axion-schema
cargo kani -p axion-sync
```

### Exact Harnesses & Coverage

- **axion-hal (`crates/axion-hal/src/crc.rs`)**
  - `proof_crc32c_empty_is_zero`: empty input has CRC32C `0`.
  - `proof_crc32c_streaming_matches_oneshot_two_bytes`: one-byte + one-byte streaming matches `crc32c`.
  - `proof_crc32c_bounded_slice_matches_oneshot`: for arbitrary symbolic bytes with length `0..=3`, streaming `Crc32c::update` matches one-shot `crc32c`.
  - `proof_crc32c_bounded_chunked_matches_oneshot`: for arbitrary symbolic bytes with length `0..=3` and any split point in `0..=len`, two chunked updates match one-shot `crc32c`.
- **axion-schema (`crates/axion-schema/src/lib.rs`)**
  - `proof_int_key_encoding_preserves_order` / `proof_bool_key_encoding_preserves_order` / `proof_date_key_encoding_preserves_order` / `proof_timestamp_key_encoding_preserves_order`: key encoding is lexicographically order-preserving for each supported scalar type.
  - `proof_encoded_value_len_matches_key_encoding`: `encoded_value_len` matches the encoded length for arbitrary `Int` keys.
  - `proof_scalar_key_lengths_match_encoding`: `Bool` (2 bytes), `Date` (5 bytes), and `Timestamp` (9 bytes) key lengths match `encoded_value_len`.
  - `proof_blob_key_length_matches_encoding`: for an arbitrary symbolic byte in a Blob key (including `0x00` escaping to `0x00 0xFF`), `encode_key_value` produces the canonical bytes and `encoded_value_len` returns the exact encoded length.
  - `proof_scalar_row_roundtrip`: `encode_row`/`decode_row` round-trips arbitrary `Int`, `Bool`, `Date`, and `Timestamp` scalar rows.
- **axion-sync (`crates/axion-sync/src/lib.rs`)**
  - `proof_tx_time_next_after_is_monotonic`: packed `TxTime::next_after` is strictly monotonic for in-range HLC values and `pack`/`physical`/`logical` agree.
  - `proof_tx_time_pack_unpack_roundtrip`: arbitrary `u64` unpack/repack is identity, and valid physical/logical fields round-trip through `pack`.
  - `proof_tx_time_next_after_overflow_guard`: for arbitrary `last`/`physical_now_ms`, `next_after` strictly advances unless `last == u64::MAX`, where it saturates at `u64::MAX` without wrapping.

### Limitations

- Bounds are intentionally small to keep CBMC tractable: CRC32C proofs are bounded to 3 symbolic bytes (the 3-byte chunked proof is the slowest, taking on the order of a minute or two locally); Blob key-length coverage uses a single symbolic byte. Scalar numeric/bool/date/timestamp invariants are unbounded.
- Schema proofs cover scalar keys/rows only. Arbitrary UTF-8 `Text` and NaN-sensitive `Float` row/key encodings are covered by deterministic unit/fuzz tests instead of Kani to avoid state-space blowups.
- There is no standalone pure WAL frame or manifest encode/decode helper: frame encoding/decoding is inline in `Wal::append`/`Wal::open_from_impl` behind `Environment` I/O, and manifest encode/decode is inline in `write_manifest_atomic`/`read_manifest`. Extracting helpers would touch kernel I/O paths, and a symbolic CRC32C proof over a 20-byte frame header or 24-byte manifest header is not tractable with table-driven CRC32C in CBMC (the bounded byte CRC proofs already show sharp state growth). WAL/manifest corruption behavior remains covered by the deterministic DST crash-recovery and decoder-fuzzing suites.
- Kani verifies only these pure/isolated properties; it does not model `SimEnv` crash interleavings, SQL execution, or full protocol behavior, which remain covered by DST and integration tests.

## Client-Local-First Sync DST (Phase 5)

`crates/axion-sync/tests/dst_sync.rs` exercises the local-first foundation deterministically:
- Offline concurrent edits on two replicas, same-column LWW resolution, and different-column preservation after heal.
- Delete/restore with a stale cell edit proving the separate deletion register keeps the row deleted.
- Idempotent `TxId` dedupe, conflicting-payload rejection, malformed rejection, and rejection overlay cleanup.
- Stale row images/older settlement never regress replica state; commit replies never advance the read cursor.
- Authority and replica crash/reopen recovery preserving `seq`, history, dedupe, pending commits, node identity, HLC high-water, rows, and cursors.
- Multi-seed `SimNetwork` runs with packet drops, duplicates, and variable delay converging all replicas to the authority state, plus versioned wire roundtrip/error/mutation fuzzing.

### Query-Driven Sync & Merge Strategy DST
- `axion-sync` `dst_sync` query tests cover content-addressed shape/binding IDs (schema-version sensitive), reset vs incremental deltas, stale reset ignoring, `AccessLost` eviction, unsubscribe cleanup, local query results over pending offline inserts, and crash recovery of desired/got sets, cursors, and memberships.
- Multi-seed lossy-network query sync verifies convergence and eviction under packet drops, duplicates, and reordering (server cursor mismatch falls back to whole-result reset).
- Coverage/eviction tests verify desired/got/missing coverage on replica and authority, seq-lag TTL eviction with cached-row cleanup, deterministic max-query eviction, and eviction reports.
- Relay tests verify request/body forwarding and upstream error propagation, plus Node client smoke through `axion-sync-server` behind `axion-sync-relay`.
- Sharded multi-authority tests verify deterministic table routing, independent shard seqs, cross-shard two-phase commit acceptance/idempotency/resume after a partial-commit crash, routed subscriptions, fan-in `Read` replies, metadata/policy/strategy fan-out, cross-shard include rejection, group GC fan-out, and crash persistence, plus client-side encrypted range/order/Sum/Avg/Min evaluation over shipped metadata-filtered rows.
- E2EE/Paillier tests verify keygen, ciphertext-only authority storage, server-side encrypted Sum without secret key, negative-value modular arithmetic, client-side decryption, blind-index equality queries, local range/order/aggregate evaluation, and tamper/AAD failures.
- E2EE tests verify client-side sealing, metadata-only query filters, ciphertext-only authority storage, keyed blind-index equality queries without server decryption (including wrong-key token mismatch), local decryption, wrong-key/tamper/AAD row-column binding failures, and crash persistence, plus client-side encrypted range/order/Sum/Avg/Min evaluation over shipped metadata-filtered rows.
- Maintained-view tests verify atomic create/update/delete membership changes, include-table fallback recomputation, subscribe delivery from maintained membership, aggregate projection updates (add/leave/change), snapshot reads, crash persistence, and drop cleanup.
- Branch-view/time-travel tests verify historical row versions, tombstones, pre-creation absence, read-only branch snapshots, and large-value chunked poke reassembly.
- Client-group GC tests verify active group discovery, inactive-group collection with accurate query/member deletion counts, explicit group GC, replica cache stats, and unreferenced cache pruning.
- Multi-client group tests verify durable group assignment, shared authority desired/cursor state across two replicas, outbound/inbound group id enforcement, shared incremental delivery, and crash persistence, plus client-side encrypted range/order/Sum/Avg/Min evaluation over shipped metadata-filtered rows.
- Sync DST expansion covers a differential local-vs-authority query oracle across multi-seed lossy networks (including pending local commits and local aggregates), resync-equals-fresh after crash/reopen, pinned binary wire fixtures under `crates/axion-sync/tests/fixtures/`, and a mutation/crash matrix around local commit, authority accept, and ack/apply points.
- Query expansion tests verify include shape IDs, wire roundtrip, authority shipping of primary+included rows and incremental inclusion updates, local joined-row evaluation, and local aggregate evaluation (count/sum/avg/min).
- Sync RLS tests verify default deny, claim-bound read/write filtering, authority-only verdicts, `PolicyDenied` without seq consumption, atomic policy version shipping over wire, stale-version ignore, and crash persistence on authority and replica.
- Schema catalogue tests verify content-addressed versions, strategy declarations loaded from schemas, read-time migration lens paths, unknown-schema commit parking/replay, and crash persistence of schemas/lenses/strategies.
- Serializable commit tests verify stale/matching row proofs, predicate proof conflicts across row transitions, base_seq staleness, atomic rejection without seq consumption, dependent cascade into rejected storage, and crash-persisted retry/discard.
- Counter-strategy tests verify concurrent offline deltas sum correctly, local optimistic overlays show base + delta, direct sets/undeclared deltas/overflow reject atomically without consuming `seq`, and strategy declarations survive crash recovery. Text-merge/set-union tests verify deterministic ordered/sorted line merging, idempotent re-merge, non-text rejection, and crash persistence of strategy tags.

### Web Example / TypeScript Client Integration

- `axion-sync-ffi` unit tests cover C ABI buffer sizing, wire decode/encode, and authority message handling; the crate builds for `wasm32-unknown-unknown` and with `--features napi` loads as a Node addon exposing wire codec functions.
- `crates/axion-sync-server` unit tests cover framed batch roundtrip/errors, static path decoding, streaming chunked `/sync/chunked` requests (202 partial → 200 reassembled), WebSocket handshake + framed sync message roundtrip (`/ws`), and SSE event streaming (`/sync/sse`). Rust `dst_sync` covers chunked poke framing with out-of-order/duplicate/corrupt/reset cases.
- `packages/axion-sync-client/test/smoke.mjs` starts from the built TS package and exercises the real v5 wire protocol against a running `axion-sync-server`: two independent MemoryStorage replicas, query subscription reset/delta, pending local overlays, concurrent counter deltas summed by the authority, archive leaving the query with `AccessLost` eviction, and switching to the archived query.
- `examples/sync-notes/` exercises the same flow in a browser with per-tab node identity, offline simulation, and query filter switching.

### Real-World Example Scenarios

- `expense-ledger`: SQL joins/CTE/window/correlated-subquery reporting, indexed date-range planner selection, and crash/reopen persistence.
- `helpdesk-pgwire`: SCRAM-authenticated multi-tenant helpdesk with RLS ownership isolation, RBAC denial, extended-query inserts, and audit trail contents.
- `field-service-sync`: offline concurrent device edits with counter summing, base-aware three-way text notes, RLS ownership rejection, maintained `SUM(hours)` view, encrypted customer notes, and crash persistence.
- `warehouse-inventory`: sharded multi-Raft stock transfers over cross-shard 2PC with insufficient-stock rejection and leader crash/heal consistency.
