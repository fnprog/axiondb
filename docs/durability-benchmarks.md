# Durability, Crash-Recovery & Multi-Client Soak Benchmarks

> Real-filesystem measurements, SIGKILL/torn-WAL recovery, adversarial SimEnv faults, and a bounded QEMU power-cut test are documented in [durability-physical.md](durability-physical.md).

This document records a reproducible std-only durability benchmark crate, SQLite/PostgreSQL
durability-mode comparisons, an `axion serve` SIGKILL recovery loop, and a bounded multi-client
soak matrix. All generated JSON/Markdown reports stay outside the repository under `/tmp`.

## 1. AxionDB LSM durability matrix (`axion-durability-bench`)

`crates/axion-durability-bench` is a std-only edge crate (path dependencies only: `axion-hal`,
`axion-storage`, `axion-schema`, `axion-crypto`, `axion-backup`; no new external crates). It runs
direct `LsmStore<OsEnv>` / `TableEngine<OsEnv>` workloads, optionally wrapped in
`axion_crypto::EncryptedEnv` with a fixed 32-byte test key. Payload sizes are value bytes only;
latencies are nearest-rank microseconds from wall-clock `Instant` samples; in-memory samples are
bounded by the selected row/checkpoint counts.

### Configurations and workloads

| Mode | Sync policy | Notes |
| --- | --- | --- |
| `on_flush` | `SyncPolicy::OnFlush` | default: WAL append only until `flush()`/`checkpoint()` |
| `always` | `SyncPolicy::Always` | sync every mutation frame |
| `every_n_8` | `SyncPolicy::EveryN { frames: 8 }` | sync once every 8 mutation frames |
| `auto_checkpoint_25` | `OnFlush` | caller-driven `checkpoint()` every 25 puts/batches/transactions; checkpoint cost is included in op latency |

Each mode runs with encryption off and on (`EncryptedEnv<OsEnv>` for data and a separate backup
key for the encrypted online-backup repository). A small 100-put warmup in a discarded directory
precedes each timed case to reduce frequency/cache bias. Workloads per case:

- `single`: `rows=2000` single-key `put`s.
- `batch`: atomic `WriteBatch` of `batch_size=50` rows (`batches=40`, 2000 rows).
- `txn`: explicit `begin_transaction` + 20 buffered `put`s + commit as one WAL batch frame
  (`txns=100`, 2000 rows).
- `checkpoint`: 40 explicit `checkpoint()` calls, each after 25 rows (1000 rows); latency is the
  checkpoint call only.
- Cold reopen: fresh environment + store open, then full scan row-count and FNV-1a checksum check
  against the expected 2000 rows.
- Verify/repair: `verify_lsm_store` clean check, inject a stale `{prefix}.injected.tmp`, verify it
  is detected, run `repair_lsm_store(RepairOptions::default())` (must remove 1 tmp file, leave 0
  issues), verify again, and scan rows for a matching checksum.
- Online backup/restore (`TableEngine`): 500 SQL rows, checkpoint, full backup, insert one extra row
  while the engine remains open, incremental backup, `verify_backup`, restore latest, query
  `COUNT(*), SUM(id)` (501/501) and run `verify_lsm_store` on the restored files.

### Results

Command (Linux x86_64, 12 logical CPUs, release build, tmpfs `/tmp`, shared host with concurrent
build/test activity):

```sh
CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_TARGET_DIR=/dev/shm/axion-t-durabench \
  cargo build --release -p axion-durability-bench
/dev/shm/axion-t-durabench/release/axion-durability-bench \
  --tmp-root /tmp/axion-durability-bench-data \
  --json-out /tmp/opencode/durability-rust.json \
  --markdown-out /tmp/opencode/durability-rust.md
```

Config: `rows=2000`, `batch_size=50`, `txn_rows=20`, `value_bytes=64`,
`checkpoint_rounds=40`, `checkpoint_rows=25`, `every_n=8`, `autocheckpoint_every=25`,
`backup_rows=500`, `seed=42`.

| Config | Sync policy | Encrypted | Workload | Ops/s | Rows/s | Bytes/s | p50 us | p95 us | p99 us | Elapsed ms | Inv |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| on_flush_plaintext | OnFlush | no | single | 882,911.8 | 882,911.8 | 56,506,353 | 0.6 | 1.4 | 2.4 | 2.27 | ok |
| on_flush_plaintext | OnFlush | no | batch | 27,824.8 | 1,391,239.5 | 89,039,328 | 13.7 | 16.5 | 29.3 | 1.44 | ok |
| on_flush_plaintext | OnFlush | no | txn | 64,385.1 | 1,287,702.3 | 82,412,948 | 13.7 | 20.1 | 27.2 | 1.55 | ok |
| on_flush_plaintext | OnFlush | no | checkpoint | 8,246.8 | 206,170.9 | 13,194,935 | 59.1 | 418.7 | 566.8 | 4.85 | ok |
| always_plaintext | Always | no | single | 693,957.5 | 693,957.5 | 44,413,278 | 1.0 | 1.4 | 2.2 | 2.88 | ok |
| always_plaintext | Always | no | batch | 28,604.8 | 1,430,241.7 | 91,535,472 | 14.5 | 16.3 | 20.2 | 1.40 | ok |
| always_plaintext | Always | no | txn | 72,438.0 | 1,448,760.9 | 92,720,701 | 12.9 | 19.3 | 21.2 | 1.38 | ok |
| always_plaintext | Always | no | checkpoint | 6,980.0 | 174,501.2 | 11,168,078 | 76.3 | 547.0 | 612.1 | 5.73 | ok |
| every_n_8_plaintext | EveryN{frames:8} | no | single | 941,930.5 | 941,930.5 | 60,283,549 | 0.7 | 1.0 | 1.6 | 2.12 | ok |
| every_n_8_plaintext | EveryN{frames:8} | no | batch | 39,382.9 | 1,969,145.5 | 126,025,309 | 10.3 | 11.2 | 13.4 | 1.02 | ok |
| every_n_8_plaintext | EveryN{frames:8} | no | txn | 53,082.2 | 1,061,644.9 | 67,945,276 | 20.5 | 23.3 | 25.6 | 1.88 | ok |
| every_n_8_plaintext | EveryN{frames:8} | no | checkpoint | 5,409.8 | 135,245.6 | 8,655,721 | 85.7 | 642.5 | 731.8 | 7.39 | ok |
| auto_checkpoint_25_plaintext | OnFlush | no | single | 98,437.8 | 98,437.8 | 6,300,021 | 0.9 | 1.9 | 180.5 | 20.32 | ok |
| auto_checkpoint_25_plaintext | OnFlush | no | batch | 29,990.9 | 1,499,546.0 | 95,970,945 | 10.3 | 14.8 | 269.8 | 1.33 | ok |
| auto_checkpoint_25_plaintext | OnFlush | no | txn | 50,679.2 | 1,013,583.5 | 64,869,347 | 12.7 | 22.1 | 166.3 | 1.97 | ok |
| auto_checkpoint_25_plaintext | OnFlush | no | checkpoint | 3,577.9 | 89,446.7 | 5,724,590 | 170.1 | 796.4 | 941.4 | 11.18 | ok |
| on_flush_encrypted | OnFlush | yes | single | 46,610.8 | 46,610.8 | 2,983,091 | 20.3 | 30.9 | 33.6 | 42.91 | ok |
| on_flush_encrypted | OnFlush | yes | batch | 1,475.6 | 73,782.0 | 4,722,049 | 58.3 | 86.3 | 783.3 | 27.11 | ok |
| on_flush_encrypted | OnFlush | yes | txn | 17,969.9 | 359,398.1 | 23,001,481 | 54.4 | 68.7 | 106.4 | 5.56 | ok |
| on_flush_encrypted | OnFlush | yes | checkpoint | 1,802.5 | 45,062.0 | 2,883,966 | 290.6 | 1,816.3 | 2,185.2 | 22.19 | ok |
| always_encrypted | Always | yes | single | 28,878.5 | 28,878.5 | 1,848,224 | 25.1 | 39.4 | 47.7 | 69.26 | ok |
| always_encrypted | Always | yes | batch | 2,886.0 | 144,298.3 | 9,235,092 | 65.7 | 1,754.0 | 2,737.1 | 13.86 | ok |
| always_encrypted | Always | yes | txn | 5,348.8 | 106,977.0 | 6,846,526 | 62.6 | 101.2 | 3,841.5 | 18.70 | ok |
| always_encrypted | Always | yes | checkpoint | 1,171.9 | 29,297.5 | 1,875,038 | 314.2 | 3,018.5 | 5,364.7 | 34.13 | ok |
| every_n_8_encrypted | EveryN{frames:8} | yes | single | 25,454.0 | 25,454.0 | 1,629,055 | 25.1 | 39.9 | 54.6 | 78.57 | ok |
| every_n_8_encrypted | EveryN{frames:8} | yes | batch | 10,011.3 | 500,562.5 | 32,036,000 | 63.1 | 79.4 | 163.6 | 4.00 | ok |
| every_n_8_encrypted | EveryN{frames:8} | yes | txn | 4,906.0 | 98,119.1 | 6,279,623 | 62.4 | 89.2 | 3,480.2 | 20.38 | ok |
| every_n_8_encrypted | EveryN{frames:8} | yes | checkpoint | 1,033.7 | 25,841.6 | 1,653,865 | 331.2 | 2,986.6 | 4,428.2 | 38.70 | ok |
| auto_checkpoint_25_encrypted | OnFlush | yes | single | 9,057.6 | 9,057.6 | 579,688 | 20.2 | 101.8 | 2,260.8 | 220.81 | ok |
| auto_checkpoint_25_encrypted | OnFlush | yes | batch | 7,877.4 | 393,869.5 | 25,207,648 | 62.8 | 86.5 | 1,320.6 | 5.08 | ok |
| auto_checkpoint_25_encrypted | OnFlush | yes | txn | 11,588.1 | 231,762.9 | 14,832,824 | 54.4 | 80.2 | 765.8 | 8.63 | ok |
| auto_checkpoint_25_encrypted | OnFlush | yes | checkpoint | 1,455.2 | 36,381.1 | 2,328,391 | 355.0 | 2,256.2 | 3,918.2 | 27.49 | ok |

| Config | Reopen open ms | Reopen scan ms | Rows | Reopen ok | Clean verify ok | Verify ms | Repair ms | Tmp removed | Issues left | Rows intact | OK |
| --- | ---: | ---: | ---: | --- | --- | ---: | ---: | ---: | ---: | --- | --- |
| on_flush_plaintext | 2.09 | 1.06 | 2000/2000 | ok | ok | 1.42 | 5.10 | 1 | 0 | yes | ok |
| always_plaintext | 2.88 | 1.74 | 2000/2000 | ok | ok | 2.07 | 6.52 | 1 | 0 | yes | ok |
| every_n_8_plaintext | 2.30 | 1.14 | 2000/2000 | ok | ok | 1.52 | 4.90 | 1 | 0 | yes | ok |
| auto_checkpoint_25_plaintext | 0.10 | 1.60 | 2000/2000 | ok | ok | 0.37 | 0.53 | 1 | 0 | yes | ok |
| on_flush_encrypted | 51.29 | 1.95 | 2000/2000 | ok | ok | 52.56 | 258.70 | 1 | 0 | yes | ok |
| always_encrypted | 66.14 | 2.66 | 2000/2000 | ok | ok | 70.95 | 190.99 | 1 | 0 | yes | ok |
| every_n_8_encrypted | 72.93 | 2.23 | 2000/2000 | ok | ok | 195.40 | 193.15 | 1 | 0 | yes | ok |
| auto_checkpoint_25_encrypted | 2.25 | 6.90 | 2000/2000 | ok | ok | 3.73 | 4.12 | 1 | 0 | yes | ok |

| Config | Rows | Full backup ms | Full MB/s | Incremental ms | Reused blobs | Verify ok | Restore ms | Restore MB/s | Restored rows | OK |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | --- |
| table_engine_backup_plaintext | 501 | 3.35 | 70.84 | 6.96 | 2 | ok | 1.62 | 146.72 | 501 | ok |
| table_engine_backup_encrypted | 501 | 3.87 | 61.24 | 4.76 | 2 | ok | 3.53 | 67.36 | 501 | ok |

**All cases passed invariants and online backup/restore verification.** Observations:

- **tmpfs masks `fsync` cost.** On tmpfs `/tmp`, `SyncPolicy::Always` is not consistently slower
  than `OnFlush` (single plaintext: 694k vs 883k ops/s; `EveryN{8}` 942k) and checkpoint latency
  is dominated by SST creation/compaction rather than disk sync. These are relative engine
  overhead numbers on tmpfs, not real-disk durability latency.
- **Periodic checkpoint penalty is visible in tail latency.** `auto_checkpoint_25` plaintext
  single-insert p50 is 0.9 us but p99 is 180.5 us (the checkpointed ops); encrypted single-insert
  p99 is 2,260.8 us vs 20.2 us p50. Explicit checkpoint p99 is ~0.57–0.73 ms plaintext.
- **Encryption (`EncryptedEnv`) is the largest cost** in this matrix: OnFlush single-row plaintext
  ~883k ops/s vs encrypted ~46.6k ops/s; checkpoint p99 ~0.57 ms vs ~2.2 ms; cold reopen
  ~2.1 ms vs ~51 ms (decrypting WAL records). Auto-checkpoint/SST cases reopen faster because
  less WAL replay is needed; encrypted reopen/dir scans still pay block AEAD cost.
- **Recovery and integrity checks all passed:** every config reopened with 2000/2000 rows and
  matching checksum; clean verify succeeded; injected stale tmp was detected; repair removed it,
  left zero issues, and rows remained intact; backup/incremental/restore round-tripped 501/501
  rows and `verify_backup` succeeded (incremental reused 2 SST/blob entries).
- **Host noise:** the shared host had concurrent Rust compilation/tests (load average fluctuating
  ~6–14 on 12 logical CPUs during these runs). Some rows (e.g. `always_encrypted` batch/txn
  tails) are visibly noisy; treat single-sample p99 values as indicative and rerun on a quiet
  physical-disk host for authoritative comparisons.

## 2. SQLite and PostgreSQL durability modes + AxionDB crash/kill loop (`scripts/bench_durability.py`)

`scripts/bench_durability.py` is a stdlib-only Python harness (imports the minimal PGWire client
from `scripts/bench_compare.py`). It runs:

- **SQLite** via Python `sqlite3` (SQLite 3.54.1): `journal_mode=wal|delete` ×
  `synchronous=OFF|NORMAL|FULL`, each with a fresh database file. Workloads: single-row autocommit
  INSERT, one multi-row INSERT of 50 rows per op, explicit transaction of 20 INSERTs, WAL
  `PRAGMA wal_checkpoint(FULL)` (skipped for `delete`, which has no WAL), cold reopen (close,
  reconnect, reapply PRAGMAs, first `COUNT(*), SUM(id)`), verify/repair (`PRAGMA integrity_check`
  then `VACUUM` database rebuild as a repair analogue), and online backup via
  `sqlite3.Connection.backup` with backup-file integrity/checksum verification.
- **PostgreSQL 17** in a local `postgres:17-alpine` Docker container with data directory on
  tmpfs (`/var/lib/postgresql/data:rw,size=512m`), `fsync=on`, `full_page_writes=on`, and session
  `synchronous_commit=off|local|on`. Workloads: single-row autocommit INSERT, multi-row INSERT of
  50 rows, explicit transaction sent as one simple-query string (`BEGIN; ...; COMMIT;`),
  `CHECKPOINT`, full-scan checksum + `VACUUM ANALYZE`. Cold reopen and backup are intentionally
  skipped (container tmpfs is not restarted per mode; no `pg_dump` timing).
- **AxionDB crash/kill loop:** starts release `axion serve` on a tmpfs data directory (default
  `OnFlush`, `--maintenance-interval-ms 1000`, `--state-flush-interval-ms 0`,
  `--shutdown-grace-ms 500`), commits rows over PGWire, `SIGKILL`s the process, runs offline
  `axion verify --data-dir ... --prefix axion`, restarts `axion serve`, and verifies committed
  row count, sum of ids, and the last committed row. Three rounds of 25 rows each.

### Results

Command (same shared host, load average ~6.9 at start; SQLite rows=1000, batch=50, txn_rows=20,
value_bytes=64, checkpoint_rounds=12, checkpoint_rows=20, pg_checkpoint_rounds=5, seed=42):

```sh
python3 scripts/bench_durability.py \
  --axion-bin /dev/shm/axion-t-durabench/release/axion \
  --json-out /tmp/opencode/durability-py.json \
  --markdown-out /tmp/opencode/durability-py.md
```

#### SQLite

| journal_mode | synchronous | Workload | Ops/s | p50 ms | p95 ms | p99 ms | Bytes/s | Inv |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| wal | OFF | single | 95,068.6 | 0.0085 | 0.0125 | 0.0248 | 6,084,392 | ok |
| wal | OFF | batch | 24,043.8 | 0.0142 | 0.0221 | 0.0603 | 76,940,093 | ok |
| wal | OFF | txn | 35,580.6 | 0.0174 | 0.0256 | 0.0437 | 45,543,141 | ok |
| wal | OFF | checkpoint | 67,636.9 | 0.0064 | 0.0998 | 0.0998 | 86,575,207 | ok |
| wal | NORMAL | single | 198,571.0 | 0.0041 | 0.0069 | 0.0096 | 12,708,544 | ok |
| wal | NORMAL | batch | 22,069.0 | 0.0154 | 0.0214 | 0.0501 | 70,620,768 | ok |
| wal | NORMAL | txn | 32,732.3 | 0.0193 | 0.0312 | 0.0454 | 41,897,402 | ok |
| wal | NORMAL | checkpoint | 59,423.3 | 0.0063 | 0.1177 | 0.1177 | 76,061,820 | ok |
| wal | FULL | single | 156,797.0 | 0.0052 | 0.0078 | 0.0113 | 10,035,005 | ok |
| wal | FULL | batch | 19,701.8 | 0.0181 | 0.0232 | 0.0652 | 63,045,678 | ok |
| wal | FULL | txn | 11,295.4 | 0.0644 | 0.0742 | 0.1300 | 14,458,095 | ok |
| wal | FULL | checkpoint | 30,988.0 | 0.0179 | 0.1585 | 0.1585 | 39,664,607 | ok |
| delete | OFF | single | 27,343.6 | 0.0348 | 0.0450 | 0.0596 | 1,749,988 | ok |
| delete | OFF | batch | 17,261.8 | 0.0237 | 0.0429 | 0.1537 | 55,237,747 | ok |
| delete | OFF | txn | 25,836.1 | 0.0278 | 0.0322 | 0.0849 | 33,070,253 | ok |
| delete | NORMAL | single | 60,758.9 | 0.0145 | 0.0207 | 0.0304 | 3,888,572 | ok |
| delete | NORMAL | batch | 14,536.8 | 0.0307 | 0.0419 | 0.1609 | 46,517,916 | ok |
| delete | NORMAL | txn | 24,512.0 | 0.0284 | 0.0435 | 0.0869 | 31,375,348 | ok |
| delete | FULL | single | 67,442.0 | 0.0136 | 0.0161 | 0.0215 | 4,316,286 | ok |
| delete | FULL | batch | 18,726.7 | 0.0256 | 0.0275 | 0.0564 | 59,925,318 | ok |
| delete | FULL | txn | 24,139.5 | 0.0303 | 0.0366 | 0.0502 | 30,898,574 | ok |

| journal_mode | synchronous | Reopen ms | Verify ms | VACUUM ms | Backup ms | Backup MB/s | OK |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| wal | OFF | 0.27 | 0.204 | 0.46 | 0.18 | 1,295.12 | ok |
| wal | NORMAL | 0.29 | 0.223 | 0.50 | 0.21 | 1,095.53 | ok |
| wal | FULL | 0.49 | 0.199 | 0.42 | 0.15 | 1,539.87 | ok |
| delete | OFF | 0.39 | 0.179 | 0.47 | 0.14 | 1,522.89 | ok |
| delete | NORMAL | 0.23 | 0.182 | 0.45 | 0.09 | 2,327.60 | ok |
| delete | FULL | 0.17 | 0.147 | 0.39 | 0.09 | 2,304.67 | ok |

#### PostgreSQL 17 (`postgres:17-alpine`, tmpfs data dir, `fsync=on`)

| synchronous_commit | Shown | Workload | Ops/s | p50 ms | p95 ms | p99 ms | Bytes/s | Inv |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| off | off | single | 21,356.0 | 0.033 | 0.097 | 0.158 | 1,366,783 | ok |
| off | off | batch | 4,649.6 | 0.178 | 0.226 | 0.235 | 14,878,769 | ok |
| off | off | txn | 4,675.4 | 0.195 | 0.228 | 0.272 | 5,984,504 | ok |
| off | off | checkpoint | 1,697.6 | 0.432 | 1.056 | 1.056 | 2,172,946 | ok |
| local | local | single | 14,827.5 | 0.055 | 0.136 | 0.231 | 948,958 | ok |
| local | local | batch | 3,545.9 | 0.221 | 0.281 | 0.285 | 11,347,001 | ok |
| local | local | txn | 3,208.5 | 0.225 | 0.559 | 0.583 | 4,106,856 | ok |
| local | local | checkpoint | 2,080.0 | 0.435 | 0.733 | 0.733 | 2,662,416 | ok |
| on | on | single | 17,232.6 | 0.059 | 0.084 | 0.168 | 1,102,888 | ok |
| on | on | batch | 2,831.7 | 0.317 | 0.426 | 0.450 | 9,061,375 | ok |
| on | on | txn | 4,326.8 | 0.209 | 0.266 | 0.350 | 5,538,324 | ok |
| on | on | checkpoint | 2,868.4 | 0.282 | 0.668 | 0.668 | 3,671,499 | ok |

Full-scan verify: off 13.49 ms, local 8.07 ms, on 9.03 ms; `VACUUM ANALYZE`: 2.06 / 2.04 / 1.70 ms.

#### AxionDB `axion serve` SIGKILL crash/restart loop

| Round | Inserted | Committed rows | Survived rows | Last row ok | Verify CLI | Verify ms | Restart ms | Ops/s | OK |
| ---: | ---: | ---: | ---: | --- | --- | ---: | ---: | ---: | --- |
| 1 | 25 | 25 | 25 | ok | ok | 1.4 | 103.9 | 12,368.3 | ok |
| 2 | 25 | 50 | 50 | ok | ok | 1.0 | 103.5 | 17,243.0 | ok |
| 3 | 25 | 75 | 75 | ok | ok | 1.3 | 103.9 | 20,144.5 | ok |

Final: **75/75 committed rows survived** across 3 SIGKILL/restart cycles; offline `axion verify`
succeeded after every crash; last committed row matched every time.

Observations:

- On tmpfs, SQLite `synchronous=OFF/NORMAL/FULL` differences are small and noisy (for example
  WAL single-row ops/s 95k / 199k / 157k) and not monotonic; tmpfs `fsync` is not a real disk
  flush. On physical storage expect `OFF`/`NORMAL`/`FULL` and PostgreSQL
  `synchronous_commit` to diverge much more.
- WAL mode clearly helped SQLite single-row autocommit inserts vs delete-journal mode in this run
  (95k–199k vs 27k–67k ops/s), consistent with one append/commit vs journal file churn; batch/txn
  throughputs were closer (~18k–24k vs ~14k–26k).
- PostgreSQL numbers include a Python PGWire client round-trip over loopback and tiny datasets;
  `synchronous_commit=off/local/on` results are noisy and not monotonically ordered on tmpfs
  (e.g. single 21.4k / 14.8k / 17.2k ops/s), so do not read them as real-disk durability costs.
- `axion serve` uses the default `OnFlush` policy (there is currently no CLI flag to select
  `Always`/`EveryN`). A SIGKILL leaves unsynced WAL bytes in OS page cache, so survival proves
  process-crash WAL replay/verify behavior, not power-loss durability of `OnFlush`.

## 3. Multi-client soak matrix (`scripts/soak_matrix.py`)

`scripts/soak_matrix.py` runs release `axion-loadtest` sequentially over client counts
`1,4,8,16` and workloads `mixed, read-only, aggregate, transaction-contention, insert-only`
(each run is a fresh embedded `TableEngine<OsEnv>` + `PgServer`), writes per-run raw JSON/logs and
a consolidated JSON/Markdown summary, and fails if any run is not `ok`, fails invariants, or has
unexpected errors. Default invocation with `--ops-per-client 2000` used 2000 ops per client
(20 runs; 290k total measured ops across the matrix).

Command:

```sh
python3 scripts/soak_matrix.py \
  --bin /dev/shm/axion-t-durabench/release/axion-loadtest \
  --clients 1,4,8,16 \
  --workloads mixed,read-only,aggregate,transaction-contention,insert-only \
  --ops-per-client 2000 --rows-prewarm 1000 --read-pct 70 --seed 42 \
  --out-dir /tmp/opencode/soak-matrix-2k \
  --json-out /tmp/opencode/soak-matrix-2k.json \
  --markdown-out /tmp/opencode/soak-matrix-2k.md
```

Host: shared Linux x86_64, 12 logical CPUs, load average **8.77 6.04 3.47** at matrix start,
with another session running Rust compilation/tests concurrently; timings are wall-clock and
should not be compared across timestamps. `Worst-op p50/p95/p99/p99.9` is the maximum across the
per-op summaries in that run (per-op details are in the JSON report); each run asserted
`invariants_ok=true`, `failed_ops=0`, `transport_errors=0`.

| Workload | Clients | Ops/s | Worst-op p50 ms | p95 ms | p99 ms | p99.9 ms | RSS MiB | Peak RSS MiB | Errors | Inv |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| mixed | 1 | 34,482.7 | 0.053 | 0.115 | 0.149 | 0.251 | 6.9 | 6.9 | none | ok |
| mixed | 4 | 33,349.2 | 0.451 | 0.852 | 1.032 | 1.092 | 10.7 | 10.7 | none | ok |
| mixed | 8 | 20,763.4 | 1.409 | 2.753 | 3.408 | 3.719 | 15.4 | 15.4 | none | ok |
| mixed | 16 | 15,878.2 | 3.604 | 7.471 | 9.175 | 11.010 | 24.3 | 24.3 | none | ok |
| read-only | 1 | 25,255.0 | 0.054 | 0.070 | 0.160 | 0.326 | 6.4 | 6.4 | none | ok |
| read-only | 4 | 47,787.9 | 0.088 | 0.156 | 0.213 | 0.262 | 8.3 | 8.3 | none | ok |
| read-only | 8 | 31,479.5 | 0.303 | 0.434 | 1.606 | 2.556 | 10.7 | 10.7 | none | ok |
| read-only | 16 | 45,912.1 | 0.344 | 0.672 | 0.836 | 0.999 | 15.3 | 15.3 | none | ok |
| aggregate | 1 | 23,404.6 | 0.036 | 0.076 | 0.094 | 0.197 | 6.3 | 6.3 | none | ok |
| aggregate | 4 | 36,302.5 | 0.109 | 0.123 | 0.205 | 0.303 | 7.7 | 7.7 | none | ok |
| aggregate | 8 | 32,325.1 | 0.238 | 0.393 | 0.459 | 0.590 | 9.6 | 9.6 | none | ok |
| aggregate | 16 | 26,106.7 | 0.541 | 0.934 | 1.016 | 1.212 | 13.1 | 13.1 | none | ok |
| transaction-contention | 1 | 10,594.4 | 0.098 | 0.125 | 0.172 | 0.385 | 8.5 | 8.5 | none | ok |
| transaction-contention | 4 | 13,228.9 | 0.172 | 0.950 | 1.737 | 2.621 | 21.4 | 21.4 | retried 40001 x4339 | ok |
| transaction-contention | 8 | 11,427.6 | 0.344 | 2.359 | 3.932 | 6.423 | 46.1 | 46.1 | retried 40001 x15538 | ok |
| transaction-contention | 16 | 10,323.1 | 0.655 | 5.374 | 9.175 | 14.942 | 87.3 | 87.3 | retried 40001 x42798 | ok |
| insert-only | 1 | 33,198.4 | 0.028 | 0.040 | 0.057 | 0.152 | 7.5 | 7.5 | none | ok |
| insert-only | 4 | 83,852.8 | 0.045 | 0.068 | 0.092 | 0.475 | 13.1 | 13.1 | none | ok |
| insert-only | 8 | 104,588.1 | 0.063 | 0.092 | 0.129 | 0.451 | 21.5 | 21.5 | none | ok |
| insert-only | 16 | 103,300.5 | 0.131 | 0.180 | 0.295 | 2.621 | 28.6 | 28.6 | none | ok |

Observations:

- **Insert-only scales 1→8 clients then saturates:** 33.2k → 83.9k → 104.6k → 103.3k ops/s;
  RSS grows ~7.5 → 28.6 MiB; no errors and invariants pass. The flat 8→16 result suggests the
  single committer/engine mutex becomes the bottleneck.
- **Mixed throughput peaks at 1–4 clients and degrades at 8/16:** 34.5k / 33.3k / 20.8k / 15.9k
  ops/s while worst-op p50 rises 0.053 → 3.604 ms and p99.9 0.251 → 11.010 ms; RSS rises
  6.9 → 24.3 MiB. No failed ops/errors, but more clients add queueing latency rather than
  throughput under this host load.
- **Read-only/aggregate are noisy on this shared host** (read-only 25.3k/47.8k/31.5k/45.9k;
  aggregate 23.4k/36.3k/32.3k/26.1k ops/s) with max p99.9 under ~2.6 ms; no errors/invariant
  failures.
- **Transaction contention shows the expected 40001 retry storm and memory growth:** retried
  `40001` conflicts 0 / 4,339 / 15,538 / 42,798 for 2k/8k/16k/32k successful ops (all txns
  eventually succeed, `failed_ops=0`, invariants ok), throughput 10.6k / 13.2k / 11.4k / 10.3k
  ops/s, worst-op p99.9 0.385 / 2.621 / 6.423 / 14.942 ms, and RSS 8.5 → 87.3 MiB. The large
  retry count and RSS at 16 clients are a scaling/memory-pressure concern to watch; no
  correctness bug was observed in this bounded run.

Existing `scripts/soak.sh` was also run with two short mixed runs:

```sh
CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_TARGET_DIR=/dev/shm/axion-t-durabench \
  SOAK_REPORT_DIR=/tmp/opencode/soak-reports-durabench \
  scripts/soak.sh --runs 2 -- --clients 4 --ops-per-client 200 --workload mixed \
  --read-pct 70 --rows-prewarm 1000 --seed 42 --fail-fast
```

Both runs were `result: OK`: 800/800 ops each, 0 failed, 0 transport errors, invariants
`rows=1147/1147 sum_id=382000503297/382000503297 sum_val=569796/569796 all_ok=true`; throughput
5,640.0 and 6,769.2 ops/s under the same shared-host load (repeat runs at different load varied
by ~5x; compare only same-session baselines).

## 4. Long-duration multi-client soak harness (`scripts/long_soak.py`)

`scripts/long_soak.py` is a stdlib-only soak orchestrator for release `axion serve` +
`axion-loadtest` (and an `--mode embedded` variant that invokes fresh embedded loadtest runs).
It repeats timed phases rotating through `mixed`, `read-only`, `aggregate`, `insert-only`, and
`transaction-contention` workloads with fresh per-phase tables, while sampling server RSS/FD/
threads/disk/SST/WAL/manifest/backup-repo state and admin `/metrics` into a full JSON timeline.
At phase boundaries it can run online backup (`POST /backups`) + `axion backup verify` + restore
sample + `axion verify` on the restored sample + optional `axion backup prune`, and graceful
stop -> offline `axion verify` -> restart/reopen with deterministic `COUNT(*)/SUM(id)/SUM(val)`
checks on the latest tables. It writes JSON and Markdown reports, computes per-generation RSS
slopes (restarts reset process memory), FD/thread growth, data/repo disk slopes and bytes per
affected row, per-workload first-vs-last throughput/p99 ratios, and exits non-zero on failed
phases/invariants/backups/restarts or configured thresholds. `--duration-secs` defaults to
`300` (bounded smoke); temporary data lives in a temp work dir and is removed at exit unless
`--keep-work-dir` is passed. Optional `--table-retention N` drops older phase tables (its
`DROP TABLE` deletes rows individually, so it is disabled by default and expensive for large
tables). Checkpoint/compaction stats are file-level SST/WAL/manifest counts/bytes plus offline
`axion verify` `active_ssts`/`checked_ssts`/`wal_records`; admin metrics do not expose engine
compaction counters internally.

Default fail thresholds: worst-generation RSS slope <= 256 MiB/h, FD growth <= 32, thread growth
<= 32, disk bytes per affected row <= 8,192, min ops/s >= 1, p99 degradation ratio <= 5x,
throughput last/first-window ratio >= 0.1x. `--max-disk-mb-per-hour` defaults to `0` (disabled;
slope is still reported) because insert-only/write workloads legitimately grow the data dir;
the per-row bound is active. All thresholds are CLI flags.

Bounded release smoke command (actual run below; shared Linux host, 12 logical CPUs, tmpfs
`/tmp`, load average ~11 with concurrent build/test load):

```sh
CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_RELEASE_DEBUG=0 \
CARGO_TARGET_DIR=/dev/shm/axion-t-longsoak \
  cargo build --release -p axion-cli -p axion-loadtest
python3 scripts/long_soak.py \
  --axion-bin /dev/shm/axion-t-longsoak/release/axion \
  --loadtest-bin /dev/shm/axion-t-longsoak/release/axion-loadtest \
  --duration-secs 180 --phase-secs 15 --clients 4 --rows-prewarm 1000 \
  --sample-secs 5 --backup-every-secs 30 --restart-every-secs 60 --backup-keep 4 \
  --out-dir /tmp/opencode/long-soak-180
```

Result: **12 phases, 180.565 s actual elapsed, 2,144,964 total ops / 2,144,964 successful / 0
failed / 0 transport errors**, all phase invariants ok, 1,050,825 rows affected (insert-only/mixed
writes), 5/5 online backup+verify+restore cycles ok, 2/2 stop+offline-verify+restart cycles ok
with all checked table row counts/sums matching, **overall FAIL only on the RSS slope threshold**
(28,045.6 MiB/h worst generation; findings below). 129,943 `40001` retries occurred only in the two
`transaction-contention` phases and all transactions eventually succeeded.

| Phase | Workload | Ops/s | Total ops | Failed | Retried 40001 | p50 ms | p95 ms | p99 ms | p99.9 ms | Rows affected | Inv |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 1 | mixed | 3,291.6 | 49,388 | 0 | 0 | 2.556 | 19.399 | 36.700 | 51.380 | 16,683 | ok |
| 2 | read-only | 6,966.7 | 104,505 | 0 | 0 | 0.467 | 2.097 | 3.277 | 5.374 | 0 | ok |
| 3 | aggregate | 4,717.2 | 70,773 | 0 | 0 | 0.492 | 2.884 | 4.588 | 7.078 | 0 | ok |
| 4 | insert-only | 12,225.8 | 183,465 | 0 | 0 | 0.121 | 1.343 | 2.621 | 4.850 | 183,465 | ok |
| 5 | transaction-contention | 5,627.5 | 84,416 | 0 | 50,680 | 0.303 | 2.032 | 4.850 | 20.972 | 84,416 | ok |
| 6 | mixed | 3,246.2 | 49,428 | 0 | 0 | 3.867 | 13.631 | 17.826 | 335.544 | 16,704 | ok |
| 7 | read-only | 32,446.9 | 486,709 | 0 | 0 | 0.135 | 0.279 | 0.369 | 0.541 | 0 | ok |
| 8 | aggregate | 22,957.8 | 344,371 | 0 | 0 | 0.168 | 0.262 | 0.319 | 0.483 | 0 | ok |
| 9 | insert-only | 41,037.3 | 615,866 | 0 | 0 | 0.039 | 0.063 | 0.092 | 0.197 | 615,866 | ok |
| 10 | transaction-contention | 8,505.6 | 127,623 | 0 | 79,263 | 0.188 | 1.180 | 2.163 | 4.325 | 127,623 | ok |
| 11 | mixed | 1,196.0 | 17,956 | 0 | 0 | 5.898 | 26.214 | 48.234 | 3,949.291 | 6,068 | ok |
| 12 | read-only | 5,231.2 | 10,464 | 0 | 0 | 0.606 | 2.425 | 3.473 | 5.767 | 0 | ok |

Resource/slope summary: worst-generation RSS slope **28,045.6 MiB/h** (per generation 4,214 /
17,584 / 28,046 MiB/h; generation baselines 4.8 / 14.3 / 10.6 MiB), FD growth +5, thread growth
+4, data-dir disk slope 7,329.2 MiB/h with 316,558,131 bytes growth (301.2 bytes per affected
row), backup-repo slope 8,068.0 MiB/h (0 -> ~447 MiB with incremental backups + keep-4 pruning),
peak sampled RSS 731 MiB. Timeline checkpoints (downsampled from the JSON timeline):

| t (s) | Phase | Gen | RSS MiB | FD | Threads | Data MiB | SSTs | WAL MiB | WAL gen | Repo MiB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.0 | 0 | 1 | 4.7 | 7 | 5 | 0.0 | 0 | 0.00 | 1 | 0.0 |
| 10.0 | 1 | 1 | 23.9 | 12 | 9 | 4.4 | 1 | 0.36 | 10 | 0.0 |
| 30.3 | 2 | 1 | 45.4 | 15 | 9 | 5.0 | 4 | 0.00 | 17 | 0.0 |
| 60.9 | 4 | 1 | 98.0 | 12 | 9 | 58.8 | 1 | 1.52 | 34 | 5.0 |
| 63.1 | 4 | 2 | 13.9 | 10 | 6 | 58.3 | 2 | 0.00 | 35 | 63.9 |
| 94.2 | 6 | 2 | 156.8 | 8 | 5 | 86.6 | 1 | 0.00 | 62 | 150.5 |
| 125.6 | 8 | 3 | 10.4 | 10 | 5 | 87.3 | 3 | 0.00 | 64 | 151.2 |
| 150.8 | 10 | 3 | 353.7 | 13 | 9 | 290.3 | 2 | 5.00 | 119 | 151.2 |
| 162.9 | 10 | 3 | 422.9 | 10 | 5 | 299.9 | 3 | 0.00 | 124 | 447.0 |
| 178.2 | 11 | 3 | 421.9 | 10 | 5 | 301.9 | 3 | 0.08 | 132 | 447.0 |

Online backup cycles all verified and restored (incremental after the first; keep-4 pruned
backup 1 at cycle 5):

| Cycle | Backup id | Kind | Files | Blobs written | Reused | Backup ms | Verify ms | Restore ms | Restored verify ms | Prune | Total ms | OK |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | --- |
| 1 | 1 | full | 6 | 6 | 0 | 73.6 | 47.9 | 55.4 | 34.2 | none | 220.2 | ok |
| 2 | 2 | incremental | 3 | 3 | 0 | 425.6 | 281.4 | 343.0 | 189.5 | none | 1,258.0 | ok |
| 3 | 3 | incremental | 3 | 3 | 0 | 179.9 | 148.7 | 167.2 | 79.2 | none | 581.8 | ok |
| 4 | 4 | incremental | 5 | 3 | 2 | 212.9 | 148.4 | 203.8 | 69.9 | none | 640.7 | ok |
| 5 | 5 | incremental | 4 | 4 | 0 | 1,840.0 | 1,680.9 | 2,562.9 | 873.7 | removed 5 blobs (backup 1) | 7,053.5 | ok |

Restart/offline-verify cycles: cycle 1 stop 65.6 ms, `axion verify` 325.9 ms (`active_ssts=2`,
`checked_ssts=2`, `wal_records=0`), restart 105.7 ms, 4 tables' count/SUM(id)/SUM(val) matched;
cycle 2 stop 31.6 ms, verify 68.6 ms (`active_ssts=3`, `wal_records=0`), restart 101.3 ms, 4
tables matched.

### Anomaly found: unbounded in-process audit-log memory

The RSS threshold failure is a real long-running server memory growth, not a harness artifact.
`PgServer` records every SQL statement in `AuditLog.entries` (`crates/axion-pgwire/src/audit.rs`,
an unbounded `Vec<StoredAuditRecord>`; no retention cap or disable switch) via
`audit.record_ok`/`record` on every protocol path, even when no `--audit-file` is configured.
A focused release check (2 s remote read-only, 1 client, 41,371 successful ops) returned
**41,375 audit entries (~5.98 MB JSON)** from admin `GET /audit`; over time this grows with
cumulative statements (and makes `/audit` responses unbounded too). RSS therefore rises with
ops during each server generation and resets on restart; this was not fixed in this soak-harness
change (out of scope; would need bounded retention/config control plus pgwire tests). The harness
exits non-zero by default on this build; rerun with `--max-rss-slope-mb-per-hour 0` to observe
all other thresholds/functional checks. **Follow-up status:** the integrated `feat/scaling`
change makes `axion serve`/`axion-loadtest` default to a bounded 10,000-entry in-memory audit
ring (`audit_max_entries`; durable `audit_file` append preserved), which addresses this RSS
leak; a targeted integration check (12,013 remote read-only queries) showed admin `/config`
`audit_max_entries=10000`, `audit_entries=10000`, `audit_entries_evicted=2013` (bounded ring
working), but this 180 s soak was not re-run after that change, so no post-fix RSS-slope
measurement is claimed here. Such a 45.9 s release run (4 phases, 10 s each, clients
4, backups every 15 s, restarts every 20 s, keep-2 pruning) exited **OK**: 465,642/465,642 ops,
0 failed, 2/2 backup+verify+restore cycles, 2/2 verify+restart cycles, 0 failures (RSS slope still
reported as 16,481.8 MiB/h).

Other observations: a transient peak RSS (731 MiB vs ~362 MiB previous sample) appears around
backup cycle 5 on the growing table/audit state and needs targeted isolation (backup staging vs
audit growth; the harness samples server RSS during phases, not inside the backup call).
Same-workload throughput/latency varied widely on the shared host (e.g. read-only 6.97k vs 32.45k
ops/s; mixed p99 17.8-48.2 ms, phase 11 p99.9 3.95 s at loadavg ~11), and no latency-degradation
or throughput-collapse threshold failed (mixed throughput last/first 0.36x > 0.1x; p99 mixed
1.31x < 5x). Transaction contention retried 50,680 / 79,263 `40001` conflicts for 84,416 / 127,623
successful ops (all committed), consistent with the earlier contention watch item.

Multi-seed shorter matrix (`scripts/soak_matrix.py`, release, clients `1,4`, all five workloads,
300 ops/client, rows-prewarm 200, seeds `1,42,1337`) passed all **30/30 runs** with 0 failed/
transport errors and ~5.4-8.3 MiB RSS (7,500 ops per seed / 22,500 total; 4-client contention
retried 464 / 664 / 724 `40001` conflicts for 1,200 successful ops each). Throughput differed
across seeds on the loaded host (e.g. insert-only 4-client 9.4k/20.0k/44.1k ops/s), so compare
same-session baselines only; seed affects keys/values, not correctness checks.

24h invocation (not run in this session; deliverable is the ready script + 180 s bounded evidence):

```sh
python3 scripts/long_soak.py \
  --axion-bin target/release/axion --loadtest-bin target/release/axion-loadtest \
  --duration-secs 86400 --phase-secs 60 --clients 8 --rows-prewarm 1000 \
  --sample-secs 30 --backup-every-secs 900 --restart-every-secs 3600 \
  --workloads mixed,read-only,aggregate,transaction-contention \
  --out-dir /tmp/opencode/long-soak-24h
```

For 24h on a host with limited disk, omit/reduce `insert-only` phases, size the work dir for
table + backup-repo growth, or use `--table-retention` deliberately (watch drop cost). The manual
`.github/workflows/soak.yml` `long-soak` job takes `workflow_dispatch` input `long_soak_secs`
(default `0` skips; validated <= 18,000 s because GitHub-hosted runners have a ~6 h job limit;
24h runs need local/self-hosted hardware). Bounded results are not a 24h stability claim.

## 5. Verification, tests, and latent failures

- Added crate self-check/unit tests in `crates/axion-durability-bench`:
  `cargo test -p axion-durability-bench` (2 tests: deterministic helper checks and a tiny
  plaintext+encrypted matrix + backup/restore invariant test; all passed).
- `scripts/bench_durability.py` was validated with `--skip-sqlite --skip-postgres` for the crash
  loop and then run in full (SQLite + PostgreSQL container + Axion crash loop) with
  `Overall: OK`.
- Existing sync-policy/torn-tail/verify/repair tests remain in
  `crates/axion-storage/tests/dst_durability.rs`; no new latent correctness failure was found
  in this benchmark work (all row counts, checksums, invariants, verify/repair, backup/restore,
  and SIGKILL restart checks passed). No kernel bug fixes were required.
- `cargo test --workspace` passed (247 test binaries/suites reported `test result: ok`, 0 failed)
  and `cargo run -p axion-cli -- sim --cycles 100000 --seed 42` printed `AxionDB WAL DST PASSED`
  (seed 42, 100000 ops, 400 epochs, 13102 crashes).

## 6. Limitations

- **tmpfs storage:** `/tmp` and `/dev/shm` on this host are tmpfs; `fsync`/`sync_all` is not a
  physical disk flush. Absolute write latency/ops/s numbers (especially SQLite/PostgreSQL sync
  modes and Axion `SyncPolicy::Always`) are not power-loss durability measurements. Storage
  engine differences (WAL segment format, SST checkpoints, encryption block layout) also differ.
- **Different engines / clients:** SQLite is embedded in the Python process; PostgreSQL and
  AxionDB are over loopback TCP PGWire with a Python client, so client/framing overhead is
  included only for servers. SQLite/Postgres use SQL values; the LSM matrix uses raw key/value
  operations. Workload shapes are analogous, not byte-identical.
- **Bounded samples:** datasets are small (hundreds–thousands of rows), so percentiles are noisy
  and the shared host had concurrent compiler/test load. The PostgreSQL container's tmpfs data
  is not restarted per `synchronous_commit` mode; PG cold reopen/backup are skipped, SQLite has
  no WAL checkpoint in `delete` mode, and SQLite `VACUUM` is not corruption repair.
- **Crash semantics:** the `axion serve` SIGKILL loop uses default `OnFlush`; OS page cache holds
  unsynced WAL bytes across a process kill, so surviving rows prove process-crash recovery and
  offline verify behavior, not power-loss durability. Power-loss/new-kernel crash guarantees are
  covered by the deterministic `SimEnv` fault-injection tests, not by this OS kill loop.
- **Soak matrix / long soak:** embedded single-node sequential runs are not a distributed/
  multi-host load test; `transaction-contention` intentionally reports retried `40001` errors;
  `insert-only` grows the table unboundedly within each fresh run. Long soak results are
  bounded smoke evidence (180 s), not a 24 h completion; backup/restart/verify cycles run at
  phase boundaries while the server is up but idle, online backup cycle 5 peak RSS needs
  isolation; the unbounded in-process audit-log memory growth observed here is addressed by the
  integrated bounded audit ring (`audit_max_entries`, default 10,000 in `axion serve`), not by a
  re-run of this soak. Generated reports are intentionally not committed for reproducible local runs.
