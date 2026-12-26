# Physical-Disk, Power-Cut & Adversarial Fault Durability

This document records real-filesystem durability benchmarks, SIGKILL/torn-WAL recovery tests,
deterministic power-loss fault-injection (SimEnv) tests, and a bounded QEMU VM power-cut test.
All temporary data is bounded and removed on exit. No downloaded VM images are used.

Host used for the measurements below: Linux x86_64 (`7.3.7-2-cachyos`), 12 logical CPUs,
NVMe btrfs root filesystem (`/home`, ~851 MiB free at run time) vs tmpfs (`/dev/shm`).
Temporary disk data lived under `/home/eva/.axion-physicaldur-data` and was removed after the
run; the QEMU raw image was 32 MiB under `/home/eva/.axion-qemu-powercut` and removed after each
round.

## 1. Reproducing the physical-disk validation

```sh
# Build release host binaries (bounded target dir on /dev/shm)
CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_PROFILE_DEBUG=0 \
CARGO_PROFILE_DEV_DEBUG=0 CARGO_TARGET_DIR=/dev/shm/axion-t-physicaldur \
  cargo build --release -p axion-cli -p axion-durability-bench

# Real-disk vs tmpfs fsync, WAL sync policies/checkpoints/encryption/backup/verify-repair,
# and axion serve SIGKILL + torn/corrupt WAL-tail recovery. Requires >=24 MiB free on disk root.
python3 scripts/bench_physical_durability.py \
  --axion-bin /dev/shm/axion-t-physicaldur/release/axion \
  --bench-bin /dev/shm/axion-t-physicaldur/release/axion-durability-bench \
  --disk-root /home/eva/.axion-physicaldur-data \
  --tmpfs-root /dev/shm/axion-physicaldur-data \
  --json-out /tmp/opencode/physical-dur.json \
  --markdown-out /tmp/opencode/physical-dur.md

# Deterministic adversarial power-loss DST (multi-seed; AXION_SEED overrides the base seed)
cargo test -p axion-hal --test fault_model
cargo test -p axion-wal --test power_loss_wal
cargo test -p axion-storage --test repair_implicit_manifest --test checkpoint_wal_order \
  --test dst_power_loss

# Bounded QEMU power-cut test (tiny initramfs + raw ext4 disk + static musl probe)
CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_TARGET_DIR=/dev/shm/axion-t-musl \
  cargo build --target x86_64-unknown-linux-musl -p axion-durability-bench --bin powercut_probe
python3 scripts/qemu_powercut.py \
  --probe /dev/shm/axion-t-musl/x86_64-unknown-linux-musl/debug/powercut_probe \
  --disk-root /home/eva/.axion-qemu-powercut --rounds 3 --min-ack 55 \
  --json-out /tmp/opencode/qemu-powercut.json
```

The script validates that `--disk-root` is not tmpfs unless `--allow-tmpfs-disk` is given,
requires at least 24 MiB free, and cleans its run directory (including on failure). The bounded
matrix used `rows=120`, `batch_size=20`, `txn_rows=10`, `checkpoint_rounds=6`,
`checkpoint_rows=10`, `backup_rows=80`, `seed=42`, `crash_rows=8`.

## 2. Measured real-disk results

### 2.1 Raw fsync latency and throughput

Each sample is a 4 KiB or 1 MiB `pwrite` at offset 0 followed by `fsync` on one file.
Throughput is block size / mean fsync latency (not a multi-stream disk benchmark).

| Block bytes | Iterations | Disk p50 ms | Disk p95 ms | Disk mean MB/s | tmpfs p50 ms | tmpfs p95 ms | tmpfs mean MB/s | Disk/tmpfs p50 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4,096 | 40 | 0.6266 | 0.9890 | 5.80 | 0.0009 | 0.0011 | 4,448.02 | 692.4x |
| 1,048,576 | 8 | 1.1977 | 1.9209 | 783.81 | 0.0762 | 0.1204 | 11,241.88 | 15.7x |

On tmpfs, fsync is effectively free, so tmpfs throughput/latency masks WAL sync cost by
~700x at 4 KiB. Real-disk numbers include host load and btrfs/NVMe behavior; absolute values vary
with hardware and concurrent host activity.

### 2.2 AxionDB durability matrix (`axion-durability-bench`)

Same bounded matrix run on real disk and tmpfs. `always_*` uses `SyncPolicy::Always`,
`on_flush_*` syncs on explicit flush/checkpoint, `every_n_8_*` syncs every 8 frames,
`auto_checkpoint_25_*` is `OnFlush` plus caller-driven checkpoints every 25 ops.

**Real disk (btrfs/NVMe):**

| Config | Sync policy | Enc | Single ops/s | Single p50 us | Single p99 us | Checkpoint ops/s | Checkpoint p50 us | Checkpoint p99 us | Reopen ms | Verify ms | Repair ms | OK |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| on_flush_plaintext | OnFlush | no | 325,137.2 | 1.8 | 11.9 | 283.8 | 2,552.7 | 6,879.2 | 0.30 | 0.23 | 0.65 | ok |
| always_plaintext | Always | no | 1,663.5 | 566.6 | 1,133.7 | 435.1 | 2,115.4 | 2,719.3 | 0.27 | 0.21 | 0.63 | ok |
| every_n_8_plaintext | EveryN{frames:8} | no | 11,663.7 | 2.8 | 782.7 | 358.1 | 2,414.0 | 3,583.7 | 0.13 | 0.07 | 0.32 | ok |
| auto_checkpoint_25_plaintext | OnFlush | no | 10,742.3 | 2.0 | 2,626.7 | 355.6 | 2,706.4 | 3,431.2 | 0.14 | 0.23 | 0.15 | ok |
| on_flush_encrypted | OnFlush | yes | 63,847.2 | 13.8 | 29.4 | 328.4 | 2,678.7 | 3,986.2 | 2.08 | 2.00 | 6.79 | ok |
| always_encrypted | Always | yes | 1,547.4 | 583.6 | 1,409.4 | 351.5 | 2,167.1 | 4,473.6 | 2.33 | 1.95 | 3.94 | ok |
| every_n_8_encrypted | EveryN{frames:8} | yes | 8,517.9 | 22.5 | 1,128.4 | 322.4 | 3,056.6 | 3,994.3 | 2.30 | 2.13 | 7.73 | ok |
| auto_checkpoint_25_encrypted | OnFlush | yes | 8,864.0 | 14.9 | 3,235.2 | 366.3 | 2,250.4 | 3,720.1 | 0.40 | 0.46 | 1.03 | ok |

**tmpfs:**

| Config | Sync policy | Enc | Single ops/s | Single p50 us | Single p99 us | Checkpoint ops/s | Checkpoint p50 us | Checkpoint p99 us | Reopen ms | Verify ms | Repair ms | OK |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| on_flush_plaintext | OnFlush | no | 657,534.2 | 1.0 | 4.7 | 8,418.4 | 106.6 | 189.2 | 0.28 | 0.22 | 0.52 | ok |
| always_plaintext | Always | no | 534,057.3 | 1.3 | 2.9 | 5,816.7 | 150.4 | 268.2 | 0.25 | 0.27 | 1.01 | ok |
| every_n_8_plaintext | EveryN{frames:8} | no | 727,435.8 | 0.9 | 2.1 | 16,672.5 | 48.4 | 97.5 | 0.23 | 0.20 | 0.54 | ok |
| auto_checkpoint_25_plaintext | OnFlush | no | 532,668.1 | 0.4 | 37.2 | 15,630.9 | 53.7 | 108.8 | 0.07 | 0.08 | 0.16 | ok |
| on_flush_encrypted | OnFlush | yes | 88,353.7 | 10.9 | 18.0 | 8,854.2 | 90.9 | 193.6 | 1.53 | 1.65 | 5.07 | ok |
| always_encrypted | Always | yes | 94,617.4 | 10.2 | 16.0 | 10,019.5 | 76.5 | 198.3 | 1.55 | 1.44 | 4.21 | ok |
| every_n_8_encrypted | EveryN{frames:8} | yes | 96,850.0 | 9.9 | 17.6 | 11,643.7 | 72.0 | 155.5 | 2.07 | 1.92 | 4.08 | ok |
| auto_checkpoint_25_encrypted | OnFlush | yes | 80,601.1 | 8.6 | 92.6 | 7,451.9 | 108.9 | 268.3 | 0.31 | 0.36 | 1.35 | ok |

Observations:
- On real disk, `Always` single-row throughput collapses from ~325k ops/s (`OnFlush`) to ~1.66k
  ops/s because each frame pays a real fsync (~0.6 ms p50 in the probe); tmpfs shows no such
  penalty (`Always` ~534k vs `OnFlush` ~658k; noise/overhead dominate).
- `EveryN{8}` amortizes sync cost (~11.7k ops/s plaintext, ~8.5k encrypted); p99 still includes
  the periodic sync boundary (~0.78 ms plaintext).
- Checkpoint latency on real disk is ~2.1-3.1 ms p50 (SST creation/compaction + fsync/rename),
  ~20-30x slower than tmpfs checkpoints (~50-150 us p50).
- Encryption (`EncryptedEnv`) adds per-block AEAD work; on real disk it is overlapped with
  fsync for `Always` (~1.5k vs ~1.66k ops/s) but reduces `OnFlush` single-row throughput ~5x
  and increases reopen/verify/repair times (WAL/data block decryption).
- Every case passed reopen (120/120 rows), verify (clean, injected `.tmp` detected), repair
  (removed tmp, zero remaining issues, rows intact), and count/checksum invariants.

**Online backup / restore (`TableEngine`, 81 rows):**

| Root | Backup config | Encrypted | Full ms | Full MB/s | Incremental ms | Restore ms | Restore MB/s | Verify | OK |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| real disk | table_engine_backup_plaintext | no | 3.20 | 11.96 | 1.44 | 2.19 | 17.80 | ok | ok |
| real disk | table_engine_backup_encrypted | yes | 3.93 | 9.73 | 2.03 | 3.21 | 12.12 | ok | ok |
| tmpfs | table_engine_backup_plaintext | no | 0.21 | 179.44 | 0.18 | 0.14 | 268.30 | ok | ok |
| tmpfs | table_engine_backup_encrypted | yes | 0.22 | 171.10 | 0.22 | 0.23 | 168.88 | ok | ok |

### 2.3 `axion serve` SIGKILL + torn/corrupt WAL-tail recovery

`axion serve --maintenance-interval-ms 0 --state-flush-interval-ms 0` ran on the real disk with
default OnFlush storage; `TableEngine` flushes/syncs the WAL when each SQL statement completes.
Each round kills the server with SIGKILL, mutates the active WAL tail offline, runs
`axion verify` (must fail), `axion verify --repair` (must succeed), restart, and verifies all
committed rows/values plus post-repair writes. Encrypted mode uses `--data-key-file` and runs
SIGKILL/restart with clean verify (see limits for raw WAL mutation under `EncryptedEnv`).

Plaintext data directory:

| Round | Fault | Committed rows | Survived rows | Verify faulty rc | Repair rc | Post-repair write ok | Restart ms | OK |
| ---: | --- | ---: | ---: | ---: | ---: | --- | ---: | --- |
| 1 | append_torn_wal_tail | 8 | 8 | 1 | 0 | - | 52.8 | ok |
| 2 | corrupt_wal_tail | 16 | 16 | 1 | 0 | - | 53.0 | ok |
| 3 | truncate_last_wal_frame | 17 | 16 | 1 | 0 | True | 52.8 | ok |

Round 3 tears the last single-row WAL frame mid-frame: recovery/repair discards the torn frame
(16 earlier committed rows survive, the torn row is not guaranteed), and a subsequent write
(id=27) survives another SIGKILL/restart and clean verify.

Encrypted data directory:

| Round | Fault | Committed rows | Survived rows | Verify rc | Repair rc | Restart ms | OK |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | --- |
| 1 | sigkill_restart_clean_verify | 8 | 8 | 0 | 0 | 53.0 | ok |
| 2 | sigkill_restart_clean_verify | 16 | 16 | 0 | 0 | 53.3 | ok |
| 3 | sigkill_restart_clean_verify | 24 | 24 | 0 | 0 | 53.6 | ok |

SIGKILL is process-crash validation; it does not flush/drop the OS page cache. Power-loss
atomicity across flushes is covered by SimEnv and the QEMU test below.

## 3. Adversarial SimEnv power-loss model & multi-seed DST

`axion_hal::FaultConfig` now models:

- **Out-of-order dirty writes** (`out_of_order_dirty_prob_pct`): un-synced write/truncate ops are
  tracked per file; on `crash()` a random subset (and shuffled order) persists. Exposes missing
  `sync_all` barriers and partial prefixes.
- **ENOSPC / short writes** (`enospc_prob_pct`, `short_write_prob_pct`): `write_at` may persist a
  partial prefix then return `IoError::NoSpace`, or return a short `Ok(n < len)`. `IoError::NoSpace`
  is mapped from OS `ENOSPC` (errno 28) too.
- **Partial fsync** (`partial_sync_prob_pct`): `sync_all` persists a random subset of pending
  writes and returns `IoError::Interrupted`.
- **Rename failures** (`rename_error_prob_pct`): `rename_file` fails with `Interrupted` without
  mutating (tests manifest/SST/backup commit failure paths).

Tests (deterministic, `AXION_SEED` base support):
- `crates/axion-hal/tests/fault_model.rs`: out-of-order overwrite ordering, subset persistence
  with holes, ENOSPC partial prefix, short writes, partial fsync, rename failure.
- `crates/axion-wal/tests/power_loss_wal.rs`: 16-seed WAL fault sweep (out-of-order, torn/
  corrupt tails, ENOSPC/short writes) recovers only a valid acknowledged prefix.
- `crates/axion-storage/tests/dst_power_loss.rs`: 8-seed `Always` LSM run (140 ops, checkpoints,
  crashes, verify/repair/reopen every 29 ops) asserting exact committed state and no uncommitted
  leaks; 8-seed `OnFlush` run asserting flushed data survives and recovered state is always
  `flushed_state + prefix(unsynced_ops)`; stale `.tmp` retry tests.
- `crates/axion-storage/tests/repair_implicit_manifest.rs`,
  `crates/axion-storage/tests/checkpoint_wal_order.rs`, and
  `crates/axion-storage/tests/wal_sync_retry.rs`: focused regressions for bugs below.

### Bugs found and fixed by these tests

1. **Interrupted WAL fsync in LSM write paths leaked uncommitted mutations.**
   On `Always`, an append could complete in the file buffer and then `sync_all` return
   `Interrupted`. The caller saw an error, but the frame remained in the WAL; a later successful
   sync persisted the failed mutation. Fixed in `axion-storage` (`LsmStore::sync_wal_retry`)
   around the WAL sync calls in `append_wal_with`, `checkpoint`, and `flush`; `Wal::sync` itself
   keeps propagating `Interrupted` so other callers (Raft/consensus/backup) retain their existing
   retry/error contracts. Regression: `wal_sync_retry.rs` plus multi-seed `dst_power_loss.rs`.
2. **Checkpoint committed the new manifest before creating/syncing the next WAL generation.**
   An ENOSPC/error while creating the new WAL header after the manifest rename returned an error
   while disk pointed at the new generation and the live store still wrote the old one; a crash
   lost subsequent acknowledged writes. Fixed by opening/syncing the new WAL generation before
   the atomic manifest write; a failed manifest write leaves the old manifest + old WAL active.
   Regression: `checkpoint_wal_order.rs`.
3. **`repair_lsm_store` refused a WAL-only store left by a failed first checkpoint.**
   No manifest exists yet (implicit generation 1, checkpoint LSN 0), and a failed first checkpoint
   can leave an orphan SST; verify reported `manifest_missing`/`orphan_sst`, but repair returned
   "manifest missing with orphan SST files; cannot safely recover" even though WAL generation 1
   contained all committed data. Fixed to treat generation-1 WAL as source of truth when no
   manifest/backup exists, letting orphan cleanup/removal recover cleanly. Regression:
   `repair_implicit_manifest.rs`.

## 4. Bounded QEMU VM power-cut test

Feasibility on this host: `qemu-system-x86_64` 11.2.0, `/dev/kvm` accessible, no `qemu-img`
needed (raw image truncated with `truncate`), host kernel `/boot/vmlinuz-linux-cachyos` has
built-in `VIRTIO_BLK`, `VIRTIO_PCI`, `EXT4_FS`, and `x86_64-unknown-linux-musl` Rust target is
installed. No image download is used; the disk image is 32 MiB on the real filesystem and deleted
after each round.

Method:
- Build `powercut_probe` static musl (crate `axion-durability-bench`, using `LsmStore` with
  `SyncPolicy::Always`, `manifest_backup=true`, checkpoint every 25 puts). `write` prints
  `ACK <id>` after each synced put; `verify` runs `verify_lsm_store`, `repair_lsm_store` (orphans
  removed), reopens, scans all rows, checks every `0..acked` key/value and prints `VERIFY_OK`.
- Build a ~2 MiB uncompressed newc initramfs (`scripts/qemu_powercut.py` Python cpio writer,
  no root/mknod required) containing static `scripts/qemu_powercut_init.c` (mounts devtmpfs/proc/
  sys, ext4 `/dev/vda` on `/mnt`, execs probe with kernel cmdline args) and the probe binary.
- Boot `-kernel /boot/vmlinuz-linux-cachyos -initrd ... -cpu host -accel kvm -drive
  file=disk.img,format=raw,if=virtio,cache=writeback -nographic -no-reboot` with
  `console=ttyS0 panic=-1 rdinit=/init pcmode=write pcdir=/mnt/pc pcarg=5000`.
- After seeing >=55 `ACK` lines, wait 0/8/20 ms and send SIGKILL to QEMU (guest power cut).
  Reboot the same ext4 image with `pcmode=verify pcarg=<acked>` and require `VERIFY_OK`.

Measured result (3 rounds, dev musl probe):

| Round | Kill delay | Acked keys | Verify/repair result | Rows recovered | OK |
| ---: | ---: | ---: | --- | ---: | --- |
| 1 | 0 ms | 55 | pre-verify clean, repair clean, missing=0 bad=0 | 55 | ok |
| 2 | 8 ms | 55 | pre-verify clean, repair clean, missing=0 bad=0 | 59 | ok |
| 3 | 20 ms | 55 | pre-verify clean, repair clean, missing=0 bad=0 | 63 | ok |

All three VM kills preserved every acknowledged row; extra rows are unacknowledged writes that
were already synced before the host observed the ACK pipe (allowed). Full output is in
`/tmp/opencode/qemu-powercut.json` during the run.

## 5. Guarantees, semantics and limits

### Sync policies
- `SyncPolicy::OnFlush` (default LSM): mutations append to the WAL without syncing; `flush()`
  and `checkpoint()` sync and checkpoint rotates. A crash may lose any un-synced suffix and
  recover only a valid prefix (torn/corrupt tail is truncated). `TableEngine` calls `flush()`
  after each successful SQL write statement, so `axion serve` statement acknowledgements are
  synced in practice; direct `LsmStore` users must call `flush()`/`checkpoint()` for durability.
- `SyncPolicy::Always`: every successful mutation frame (`put`, `delete`, `apply_batch`,
  transaction commit) is followed by a synced WAL frame; LSM sync paths retry `Interrupted`.
  A returned error from a partial/short write is not acknowledged and must not leak; a failure
  after a complete frame write but during fsync is retried for `Interrupted` (other I/O errors
  are returned; callers must treat them as fatal/unknown).
- `SyncPolicy::EveryN { frames }`: syncs after every N mutation frames and on flush/checkpoint;
  a crash guarantees frames up to the last completed sync and can lose up to the un-synced tail.
- Batches/transactions are one WAL frame: either fully recovered or absent/torn.

### fsync, partial writes and disk-full
- `OsEnv` uses `File::sync_all()` for `sync_all`; `os error 28` (ENOSPC) maps to
  `IoError::NoSpace`. Short writes are handled by `StorageFile::write_all_at` loops.
- SimEnv models ENOSPC as partial-prefix + `NoSpace`, short `Ok(n < len)`, partial fsync
  (some dirty extents durable even though fsync returns `Interrupted`), torn/corrupted tails,
  out-of-order dirty persistence, and rename failures.
- Under ENOSPC: WAL append leaves at most an invalid/partial tail that recovery truncates;
  checkpoint writes SST/tmp + new WAL header before the atomic manifest commit, and orphan SSTs
  are ignored/cleaned on open or repair. There is no free-space reservation or online GC; an
  ENOSPC on manifest/data paths fails the operation and must be retried after freeing space.
- On a failed fsync (`EIO`/uncertain cache), some bytes may have reached storage even though the
  call returned an error. Axion retries `EINTR`; other fsync errors are not rolled back and must
  be treated as ambiguous/fatal by callers. Real hardware write caches and FUA/barriers are not
  modeled beyond `fsync` and SimEnv's partial-sync model.

### Directory fsync and rename atomicity
- `OsEnv::rename_file` and `OsEnv::remove_file` now fsync every affected parent directory after
  the OS rename/unlink succeeds (both source and destination parents for a cross-directory
  rename, retrying `Interrupted`). File contents are synced and same-directory `rename` is atomic
  on the OS; directory entries for manifest/SST/backup replacements and deletions are now durable
  before success is returned. Creating new nested directories via `open_file`/target-parent
  `create_dir_all` still does not fsync every ancestor directory; those entries rely on the
  filesystem journal until a later rename/unlink or explicit sync.
- `Backup` helpers retry `Interrupted` renames; LSM `write_manifest_atomic`/`write_flush_sst`
  currently surface `Interrupted`/rename errors to the caller (checkpoint may fail transiently
  and be retried). SimEnv's rename fault injection validates failure without partial mutation.

### Encryption
- `EncryptedEnv` stores authenticated blocks + a logical-length header. Raw trailing bytes beyond
  logical length are ignored by reads, so raw plaintext-style WAL tail mutation is not meaningful
  for encrypted files; corrupting an authenticated block fails AEAD verification and cannot be
  salvaged by metadata repair. Encrypted data dirs were validated through the durability matrix
  (plaintext vs encrypted) and SIGKILL/restart/verify; backup/restore with plaintext and encrypted
  repos also passed.

### Test scope limits
- Measurements are single-host, bounded, noisy shared-host samples; use a quiet dedicated NVMe
  host for authoritative comparisons. The physical script cleans temp data and refuses tmpfs as
  `--disk-root` by default.
- QEMU test uses `/dev/kvm`, host kernel + host modules built-in config, 32 MiB raw ext4, and
  `cache=writeback`; it does not test host power failure, dm-flakey, device-cache loss, or
  multi-disk RAID. If KVM/kernel/static-musl target is unavailable, use the SimEnv DST and
  physical SIGKILL tests; the QEMU script exits with a clear prerequisite error.
