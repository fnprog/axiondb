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
- `SimEnv::corrupt_byte(path, offset)`: Explicitly flips a bit in both `durable` and `staged` to test mid-log CRC32C detection.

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
- **Out-of-order dirty writes on crash**: Buffer pending `write_at` regions in `SimEnv` and persist a random out-of-order subset on `crash()` to expose any missing `sync_all()` barriers.
- **Disk-full (`ENOSPC`) spikes**: Inject transient out-of-space errors mid-WAL append or mid-checkpoint, then clear the fault and verify clean recovery with no leaked temporary state.
- **Mutation-testing sanity checks**: Periodically verify test suite sensitivity by disabling CRC32C checks or torn-tail truncation locally and confirming the DST harness panics immediately.
- **Multi-seed CI sweeps**: Run multi-hundred-seed sweeps in `--release` mode to surface rare crash-during-recovery interleavings.

### Multi-Node Network Torture (Phase 2)
`axion_hal::SimNetwork` injects deterministic adversarial network behavior (`NetworkFaultConfig`):
- **Packet drops, duplicates, and variable delays/reordering** via a `(deliver_at, seq)` priority queue.
- **Asymmetric network partitions** (`partition_link(from, to)`), e.g., `A -> B` dropped while `B -> A` succeeds.
- **Gray / slow zombie nodes** (`set_node_delay(node, extra_ticks)`), starving heartbeats and stalling replication without cleanly crashing the process.
- **Safety & linearizability invariants**: Every tick of `run_cluster_simulation` verifies Election Safety (at most one leader per term), Log Matching, State Machine Safety (committed prefix agreement across live nodes), and permanent Committed Durability.
