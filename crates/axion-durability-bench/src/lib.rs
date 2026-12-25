//! Std-only durability, recovery, backup, and verify/repair benchmark for AxionDB.
//!
//! Edge benchmark crate: it uses wall-clock timers and temporary on-disk files for
//! measurement, while the deterministic kernel crates remain untouched. Workloads run
//! directly against `LsmStore<OsEnv>` / `TableEngine<OsEnv>` (and `EncryptedEnv` wrappers).

use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use axion_backup::{
    backup_table_engine_owned, restore_backup, verify_backup, BackupKind, BackupOptions,
    RestoreOptions,
};
use axion_crypto::{CryptoKey, EncryptedEnv};
use axion_hal::{Environment, IoResult, OsEnv, StorageFile};
use axion_schema::{QueryResult, TableEngine, Value};
use axion_storage::{
    repair_lsm_store, verify_lsm_store, LsmConfig, LsmStore, RepairOptions, StorageEngine,
    SyncPolicy, WriteBatch,
};

pub const DATA_KEY: CryptoKey = [0x11; 32];
pub const BACKUP_KEY: CryptoKey = [0x22; 32];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    OnFlush,
    Always,
    EveryN,
    AutoCheckpoint,
}

impl Mode {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            "on_flush" => Ok(Mode::OnFlush),
            "always" => Ok(Mode::Always),
            "every_n" => Ok(Mode::EveryN),
            "auto_checkpoint" => Ok(Mode::AutoCheckpoint),
            other => Err(format!(
                "unknown mode '{other}' (expected on_flush, always, every_n, auto_checkpoint)"
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Mode::OnFlush => "on_flush",
            Mode::Always => "always",
            Mode::EveryN => "every_n",
            Mode::AutoCheckpoint => "auto_checkpoint",
        }
    }

    pub fn label(self, cfg: &BenchConfig) -> String {
        match self {
            Mode::OnFlush => "on_flush".to_string(),
            Mode::Always => "always".to_string(),
            Mode::EveryN => format!("every_n_{}", cfg.every_n),
            Mode::AutoCheckpoint => format!("auto_checkpoint_{}", cfg.autocheckpoint_every),
        }
    }

    pub fn sync_policy(self, cfg: &BenchConfig) -> SyncPolicy {
        match self {
            Mode::OnFlush | Mode::AutoCheckpoint => SyncPolicy::OnFlush,
            Mode::Always => SyncPolicy::Always,
            Mode::EveryN => SyncPolicy::EveryN {
                frames: cfg.every_n.max(1),
            },
        }
    }

    pub fn sync_policy_label(self, cfg: &BenchConfig) -> String {
        match self.sync_policy(cfg) {
            SyncPolicy::OnFlush => "OnFlush".to_string(),
            SyncPolicy::Always => "Always".to_string(),
            SyncPolicy::EveryN { frames } => format!("EveryN{{frames:{frames}}}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EncryptMode {
    Off,
    On,
    Both,
}

impl EncryptMode {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            "off" => Ok(EncryptMode::Off),
            "on" => Ok(EncryptMode::On),
            "both" => Ok(EncryptMode::Both),
            other => Err(format!(
                "unknown encryption mode '{other}' (expected off, on, both)"
            )),
        }
    }

    pub fn runs(self) -> Vec<bool> {
        match self {
            EncryptMode::Off => vec![false],
            EncryptMode::On => vec![true],
            EncryptMode::Both => vec![false, true],
        }
    }
}

#[derive(Debug, Clone)]
pub struct BenchConfig {
    pub rows: u64,
    pub batch_size: u64,
    pub txn_rows: u64,
    pub value_bytes: usize,
    pub checkpoint_rounds: u64,
    pub checkpoint_rows: u64,
    pub every_n: u64,
    pub autocheckpoint_every: u64,
    pub modes: Vec<Mode>,
    pub encryption: EncryptMode,
    pub backup_rows: u64,
    pub include_backup: bool,
    pub tmp_root: PathBuf,
    pub seed: u64,
}

impl Default for BenchConfig {
    fn default() -> Self {
        Self {
            rows: 2000,
            batch_size: 50,
            txn_rows: 20,
            value_bytes: 64,
            checkpoint_rounds: 40,
            checkpoint_rows: 25,
            every_n: 8,
            autocheckpoint_every: 25,
            modes: vec![
                Mode::OnFlush,
                Mode::Always,
                Mode::EveryN,
                Mode::AutoCheckpoint,
            ],
            encryption: EncryptMode::Both,
            backup_rows: 500,
            include_backup: true,
            tmp_root: std::env::temp_dir().join("axion-durability-bench"),
            seed: 42,
        }
    }
}

impl BenchConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.rows == 0 {
            return Err("--rows must be >= 1".to_string());
        }
        if self.batch_size == 0 {
            return Err("--batch-size must be >= 1".to_string());
        }
        if self.txn_rows == 0 {
            return Err("--txn-rows must be >= 1".to_string());
        }
        if self.value_bytes < 16 {
            return Err("--value-bytes must be >= 16".to_string());
        }
        if self.checkpoint_rounds == 0 || self.checkpoint_rows == 0 {
            return Err("--checkpoint-rounds and --checkpoint-rows must be >= 1".to_string());
        }
        if self.every_n == 0 || self.autocheckpoint_every == 0 {
            return Err("--every-n and --autocheckpoint-every must be >= 1".to_string());
        }
        if self.modes.is_empty() {
            return Err("at least one --modes entry is required".to_string());
        }
        if self.backup_rows == 0 {
            return Err("--backup-rows must be >= 1".to_string());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default)]
pub struct LatencyReport {
    pub count: u64,
    pub min_us: f64,
    pub mean_us: f64,
    pub p50_us: f64,
    pub p95_us: f64,
    pub p99_us: f64,
    pub max_us: f64,
}

impl LatencyReport {
    pub fn from_samples_ns(mut samples: Vec<u64>) -> Self {
        if samples.is_empty() {
            return Self::default();
        }
        samples.sort_unstable();
        let count = samples.len() as u64;
        let sum: u128 = samples.iter().map(|&v| v as u128).sum();
        let pct = |p: u64| -> f64 {
            let rank = ((count as u128 * p as u128 + 99) / 100).max(1) as usize;
            let idx = rank.min(samples.len()); // rank is 1-based; index is rank - 1
            samples[idx - 1] as f64 / 1000.0
        };
        Self {
            count,
            min_us: samples[0] as f64 / 1000.0,
            mean_us: sum as f64 / count as f64 / 1000.0,
            p50_us: pct(50),
            p95_us: pct(95),
            p99_us: pct(99),
            max_us: *samples.last().unwrap() as f64 / 1000.0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct WorkloadReport {
    pub name: String,
    pub ops: u64,
    pub rows: u64,
    pub payload_bytes: u64,
    pub elapsed_ms: f64,
    pub ops_per_sec: f64,
    pub rows_per_sec: f64,
    pub bytes_per_sec: f64,
    pub latency: LatencyReport,
    pub count_ok: bool,
    pub checksum_ok: bool,
    pub invariant_ok: bool,
    pub note: String,
}

#[derive(Debug, Clone)]
pub struct ReopenReport {
    pub open_ms: f64,
    pub verify_scan_ms: f64,
    pub expected_rows: u64,
    pub actual_rows: u64,
    pub count_ok: bool,
    pub checksum_ok: bool,
    pub ok: bool,
}

#[derive(Debug, Clone)]
pub struct VerifyReport {
    pub clean_verify_ms: f64,
    pub clean_verify_ok: bool,
    pub checked_ssts: usize,
    pub checked_wal_records: usize,
    pub injected_tmp_detected: bool,
    pub repair_ms: f64,
    pub removed_tmp_files: usize,
    pub remaining_issues: usize,
    pub verify_after_repair_ok: bool,
    pub rows_intact: bool,
    pub ok: bool,
}

#[derive(Debug, Clone)]
pub struct CaseReport {
    pub id: String,
    pub mode: String,
    pub sync_policy: String,
    pub encrypted: bool,
    pub disk_bytes: u64,
    pub single: WorkloadReport,
    pub batch: WorkloadReport,
    pub txn: WorkloadReport,
    pub checkpoint: WorkloadReport,
    pub reopen: ReopenReport,
    pub verify_repair: VerifyReport,
    pub ok: bool,
}

#[derive(Debug, Clone)]
pub struct BackupReport {
    pub id: String,
    pub encrypted: bool,
    pub encrypted_backup_repo: bool,
    pub rows: u64,
    pub full_backup_ms: f64,
    pub full_backup_bytes: u64,
    pub full_backup_bytes_per_sec: f64,
    pub full_blobs_written: usize,
    pub incremental_backup_ms: f64,
    pub incremental_backup_bytes_per_sec: f64,
    pub incremental_blobs_reused: usize,
    pub online_extra_insert_ok: bool,
    pub verify_backup_ok: bool,
    pub restore_ms: f64,
    pub restore_bytes: u64,
    pub restore_bytes_per_sec: f64,
    pub restored_rows: u64,
    pub expected_rows: u64,
    pub count_ok: bool,
    pub sum_id_ok: bool,
    pub restored_store_verify_ok: bool,
    pub ok: bool,
}

#[derive(Debug, Clone)]
pub struct BenchReport {
    pub config: BenchConfig,
    pub cases: Vec<CaseReport>,
    pub backups: Vec<BackupReport>,
    pub ok: bool,
}

struct CleanupDir(PathBuf);
impl Drop for CleanupDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn ns(d: Duration) -> u64 {
    d.as_nanos().min(u64::MAX as u128) as u64
}

fn ms_f(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

fn mb_per_sec(bytes: u64, d: Duration) -> f64 {
    let secs = d.as_secs_f64();
    if secs <= 0.0 {
        return 0.0;
    }
    bytes as f64 / secs / (1024.0 * 1024.0)
}

pub fn make_key(id: u64) -> Vec<u8> {
    format!("k:{id:010}").into_bytes()
}

pub fn make_value(seed: u64, id: u64, value_bytes: usize) -> Vec<u8> {
    let mut out = format!("v-{seed}-{id:010}-").into_bytes();
    let fill = b'x';
    if out.len() < value_bytes {
        out.resize(value_bytes, fill);
    } else {
        out.truncate(value_bytes);
    }
    out
}

fn fnv_bytes(mut h: u64, bytes: &[u8]) -> u64 {
    for b in bytes {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

fn expected_checksum(seed: u64, start_id: u64, count: u64, value_bytes: usize) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for id in start_id..start_id + count {
        h = fnv_bytes(h, &make_key(id));
        h = fnv_bytes(h, &make_value(seed, id, value_bytes));
    }
    h
}

struct ScanCheck {
    expected_count: u64,
    actual_count: u64,
    count_ok: bool,
    checksum_ok: bool,
}

impl ScanCheck {
    fn ok(&self) -> bool {
        self.count_ok && self.checksum_ok
    }
}

fn scan_check<E: Environment>(
    store: &LsmStore<E>,
    cfg: &BenchConfig,
    start_id: u64,
    count: u64,
) -> Result<ScanCheck, String> {
    let rows = store
        .scan(b"", b"\xff")
        .map_err(|e| format!("scan failed: {e}"))?;
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for (k, v) in &rows {
        h = fnv_bytes(h, k);
        h = fnv_bytes(h, v);
    }
    let expected = expected_checksum(cfg.seed, start_id, count, cfg.value_bytes);
    let actual_count = rows.len() as u64;
    Ok(ScanCheck {
        expected_count: count,
        actual_count,
        count_ok: actual_count == count,
        checksum_ok: h == expected,
    })
}

fn open_store<E: Environment>(
    env: &mut E,
    prefix: &str,
    mode: Mode,
    cfg: &BenchConfig,
) -> Result<LsmStore<E>, String> {
    let config = LsmConfig {
        sync_policy: mode.sync_policy(cfg),
        ..LsmConfig::default()
    };
    LsmStore::open_with_config(env, prefix, config).map_err(|e| format!("open LSM failed: {e}"))
}

fn workload_report(
    name: &str,
    ops: u64,
    rows: u64,
    payload_bytes: u64,
    elapsed: Duration,
    samples: Vec<u64>,
    check: &ScanCheck,
    note: String,
) -> WorkloadReport {
    let secs = elapsed.as_secs_f64();
    let ops_per_sec = if secs > 0.0 { ops as f64 / secs } else { 0.0 };
    WorkloadReport {
        name: name.to_string(),
        ops,
        rows,
        payload_bytes,
        elapsed_ms: elapsed.as_secs_f64() * 1000.0,
        ops_per_sec,
        rows_per_sec: if secs > 0.0 { rows as f64 / secs } else { 0.0 },
        bytes_per_sec: if secs > 0.0 {
            payload_bytes as f64 / secs
        } else {
            0.0
        },
        latency: LatencyReport::from_samples_ns(samples),
        count_ok: check.count_ok,
        checksum_ok: check.checksum_ok,
        invariant_ok: check.ok(),
        note,
    }
}

fn run_single_workload<E, F>(
    make: &F,
    dir: &Path,
    prefix: &str,
    mode: Mode,
    cfg: &BenchConfig,
) -> Result<(WorkloadReport, ReopenReport), String>
where
    E: Environment,
    F: Fn(&Path) -> IoResult<E>,
{
    let mut env = make(dir).map_err(|e| format!("env: {e}"))?;
    let mut store = open_store(&mut env, prefix, mode, cfg)?;
    let rows = cfg.rows;
    let mut samples = Vec::with_capacity(rows as usize);
    let start = Instant::now();
    for i in 0..rows {
        let key = make_key(i);
        let value = make_value(cfg.seed, i, cfg.value_bytes);
        let t = Instant::now();
        store
            .put(&key, &value)
            .map_err(|e| format!("put failed: {e}"))?;
        if mode == Mode::AutoCheckpoint && (i + 1) % cfg.autocheckpoint_every == 0 {
            store
                .checkpoint(&mut env)
                .map_err(|e| format!("checkpoint failed: {e}"))?;
        }
        samples.push(ns(t.elapsed()));
    }
    let elapsed = start.elapsed();
    drop(store);

    let reopen_t = Instant::now();
    let mut env2 = make(dir).map_err(|e| format!("reopen env: {e}"))?;
    let reopened = open_store(&mut env2, prefix, mode, cfg)?;
    let open_d = reopen_t.elapsed();
    let scan_t = Instant::now();
    let check = scan_check(&reopened, cfg, 0, rows)?;
    let scan_d = scan_t.elapsed();
    drop(reopened);

    let note = if mode == Mode::AutoCheckpoint {
        format!(
            "OnFlush + caller-driven checkpoint every {} puts (latency includes checkpoint)",
            cfg.autocheckpoint_every
        )
    } else {
        "one WAL mutation frame per put".to_string()
    };
    let report = workload_report(
        "single_row_insert",
        rows,
        rows,
        rows * cfg.value_bytes as u64,
        elapsed,
        samples,
        &check,
        note,
    );
    let reopen = ReopenReport {
        open_ms: ms_f(open_d),
        verify_scan_ms: ms_f(scan_d),
        expected_rows: check.expected_count,
        actual_rows: check.actual_count,
        count_ok: check.count_ok,
        checksum_ok: check.checksum_ok,
        ok: check.ok(),
    };
    Ok((report, reopen))
}

fn run_batch_workload<E, F>(
    make: &F,
    dir: &Path,
    prefix: &str,
    mode: Mode,
    cfg: &BenchConfig,
) -> Result<WorkloadReport, String>
where
    E: Environment,
    F: Fn(&Path) -> IoResult<E>,
{
    let mut env = make(dir).map_err(|e| format!("env: {e}"))?;
    let mut store = open_store(&mut env, prefix, mode, cfg)?;
    let batches = (cfg.rows / cfg.batch_size).max(1);
    let total_rows = batches * cfg.batch_size;
    let mut samples = Vec::with_capacity(batches as usize);
    let start = Instant::now();
    for b in 0..batches {
        let mut batch = WriteBatch::with_capacity(cfg.batch_size as usize);
        for j in 0..cfg.batch_size {
            let id = b * cfg.batch_size + j;
            batch.put(make_key(id), make_value(cfg.seed, id, cfg.value_bytes));
        }
        let t = Instant::now();
        store
            .apply_batch(&batch)
            .map_err(|e| format!("apply_batch failed: {e}"))?;
        if mode == Mode::AutoCheckpoint && (b + 1) % cfg.autocheckpoint_every == 0 {
            store
                .checkpoint(&mut env)
                .map_err(|e| format!("checkpoint failed: {e}"))?;
        }
        samples.push(ns(t.elapsed()));
    }
    let elapsed = start.elapsed();
    let check = scan_check(&store, cfg, 0, total_rows)?;
    drop(store);
    let note = format!(
        "atomic WriteBatch of {} rows per op, autocommit",
        cfg.batch_size
    );
    Ok(workload_report(
        "batched_insert",
        batches,
        total_rows,
        total_rows * cfg.value_bytes as u64,
        elapsed,
        samples,
        &check,
        note,
    ))
}

fn run_txn_workload<E, F>(
    make: &F,
    dir: &Path,
    prefix: &str,
    mode: Mode,
    cfg: &BenchConfig,
) -> Result<WorkloadReport, String>
where
    E: Environment,
    F: Fn(&Path) -> IoResult<E>,
{
    let mut env = make(dir).map_err(|e| format!("env: {e}"))?;
    let mut store = open_store(&mut env, prefix, mode, cfg)?;
    let txns = (cfg.rows / cfg.txn_rows).max(1);
    let total_rows = txns * cfg.txn_rows;
    let mut samples = Vec::with_capacity(txns as usize);
    let start = Instant::now();
    for tix in 0..txns {
        let t = Instant::now();
        store
            .begin_transaction()
            .map_err(|e| format!("begin txn failed: {e}"))?;
        for j in 0..cfg.txn_rows {
            let id = tix * cfg.txn_rows + j;
            store
                .put(&make_key(id), &make_value(cfg.seed, id, cfg.value_bytes))
                .map_err(|e| format!("txn put failed: {e}"))?;
        }
        store
            .commit_transaction()
            .map_err(|e| format!("commit txn failed: {e}"))?;
        if mode == Mode::AutoCheckpoint && (tix + 1) % cfg.autocheckpoint_every == 0 {
            store
                .checkpoint(&mut env)
                .map_err(|e| format!("checkpoint failed: {e}"))?;
        }
        samples.push(ns(t.elapsed()));
    }
    let elapsed = start.elapsed();
    let check = scan_check(&store, cfg, 0, total_rows)?;
    drop(store);
    let note = format!(
        "{} buffered puts committed as one WAL batch frame per txn",
        cfg.txn_rows
    );
    Ok(workload_report(
        "transaction",
        txns,
        total_rows,
        total_rows * cfg.value_bytes as u64,
        elapsed,
        samples,
        &check,
        note,
    ))
}

fn run_checkpoint_workload<E, F>(
    make: &F,
    dir: &Path,
    prefix: &str,
    mode: Mode,
    cfg: &BenchConfig,
) -> Result<WorkloadReport, String>
where
    E: Environment,
    F: Fn(&Path) -> IoResult<E>,
{
    let mut env = make(dir).map_err(|e| format!("env: {e}"))?;
    let mut store = open_store(&mut env, prefix, mode, cfg)?;
    let mut samples = Vec::with_capacity(cfg.checkpoint_rounds as usize);
    let mut elapsed = Duration::ZERO;
    let mut id = 0u64;
    for _ in 0..cfg.checkpoint_rounds {
        for _ in 0..cfg.checkpoint_rows {
            store
                .put(&make_key(id), &make_value(cfg.seed, id, cfg.value_bytes))
                .map_err(|e| format!("put failed: {e}"))?;
            id += 1;
        }
        let t = Instant::now();
        store
            .checkpoint(&mut env)
            .map_err(|e| format!("checkpoint failed: {e}"))?;
        let d = t.elapsed();
        elapsed += d;
        samples.push(ns(d));
    }
    drop(store);
    let mut env2 = make(dir).map_err(|e| format!("reopen env: {e}"))?;
    let reopened = open_store(&mut env2, prefix, mode, cfg)?;
    let check = scan_check(&reopened, cfg, 0, id)?;
    drop(reopened);
    let note = format!(
        "explicit checkpoint after {} rows; latency is checkpoint call only",
        cfg.checkpoint_rows
    );
    Ok(workload_report(
        "checkpoint",
        cfg.checkpoint_rounds,
        id,
        id * cfg.value_bytes as u64,
        elapsed,
        samples,
        &check,
        note,
    ))
}

fn run_verify_repair<E, F>(
    make: &F,
    dir: &Path,
    prefix: &str,
    mode: Mode,
    cfg: &BenchConfig,
    start_id: u64,
    count: u64,
) -> Result<VerifyReport, String>
where
    E: Environment,
    F: Fn(&Path) -> IoResult<E>,
{
    let mut env = make(dir).map_err(|e| format!("env: {e}"))?;
    let t = Instant::now();
    let clean = verify_lsm_store(&mut env, prefix).map_err(|e| format!("verify failed: {e}"))?;
    let clean_ms = ms_f(t.elapsed());
    let clean_ok = clean.is_ok();
    let checked_ssts = clean.checked_ssts;
    let checked_wal_records = clean.checked_wal_records;

    let tmp_path = format!("{prefix}.injected.tmp");
    {
        let mut file = env
            .open_file(&tmp_path)
            .map_err(|e| format!("create tmp: {e}"))?;
        file.write_all_at(0, b"injected-tmp")
            .map_err(|e| format!("write tmp: {e}"))?;
    }
    let detected =
        verify_lsm_store(&mut env, prefix).map_err(|e| format!("verify injected failed: {e}"))?;
    let injected_tmp_detected = !detected.is_ok();

    let repair_t = Instant::now();
    let repaired = repair_lsm_store(&mut env, prefix, RepairOptions::default())
        .map_err(|e| format!("repair failed: {e}"))?;
    let repair_ms = ms_f(repair_t.elapsed());
    let after =
        verify_lsm_store(&mut env, prefix).map_err(|e| format!("verify after repair: {e}"))?;
    let reopened = open_store(&mut env, prefix, mode, cfg)?;
    let check = scan_check(&reopened, cfg, start_id, count)?;
    drop(reopened);
    let rows_intact = check.ok();
    let ok = clean_ok
        && injected_tmp_detected
        && repaired.removed_tmp_files >= 1
        && repaired.remaining_issues.is_empty()
        && after.is_ok()
        && rows_intact;
    Ok(VerifyReport {
        clean_verify_ms: clean_ms,
        clean_verify_ok: clean_ok,
        checked_ssts,
        checked_wal_records,
        injected_tmp_detected,
        repair_ms,
        removed_tmp_files: repaired.removed_tmp_files,
        remaining_issues: repaired.remaining_issues.len(),
        verify_after_repair_ok: after.is_ok(),
        rows_intact,
        ok,
    })
}

fn dir_bytes(path: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    let mut total = 0u64;
    for entry in entries.flatten() {
        let p = entry.path();
        if let Ok(meta) = entry.metadata() {
            if meta.is_dir() {
                total += dir_bytes(&p);
            } else {
                total += meta.len();
            }
        }
    }
    total
}

fn run_case_env<E, F>(
    cfg: &BenchConfig,
    mode: Mode,
    encrypted: bool,
    base: &Path,
    make: F,
) -> Result<CaseReport, String>
where
    E: Environment,
    F: Fn(&Path) -> IoResult<E>,
{
    fs::create_dir_all(base).map_err(|e| format!("create case dir: {e}"))?;
    let _cleanup = CleanupDir(base.to_path_buf());

    // Small per-config warmup in a discarded directory reduces frequency/cache bias between cases.
    let warm_dir = base.join(".warmup");
    fs::create_dir_all(&warm_dir).map_err(|e| format!("create warmup dir: {e}"))?;
    {
        let mut warm_env = make(&warm_dir).map_err(|e| format!("warmup env: {e}"))?;
        let mut warm_store = open_store(&mut warm_env, "warmup", mode, cfg)?;
        for i in 0..100u64 {
            warm_store
                .put(&make_key(i), &make_value(cfg.seed, i, cfg.value_bytes))
                .map_err(|e| format!("warmup put: {e}"))?;
        }
        warm_store
            .checkpoint(&mut warm_env)
            .map_err(|e| format!("warmup checkpoint: {e}"))?;
    }
    let _ = fs::remove_dir_all(&warm_dir);

    let (single, reopen) = run_single_workload(&make, base, "single", mode, cfg)?;
    let single_rows = cfg.rows;
    let verify_repair = run_verify_repair(&make, base, "single", mode, cfg, 0, single_rows)?;
    let batch = run_batch_workload(&make, base, "batch", mode, cfg)?;
    let txn = run_txn_workload(&make, base, "txn", mode, cfg)?;
    let checkpoint = run_checkpoint_workload(&make, base, "checkpoint", mode, cfg)?;
    let disk_bytes = dir_bytes(base);
    let ok = single.invariant_ok
        && batch.invariant_ok
        && txn.invariant_ok
        && checkpoint.invariant_ok
        && reopen.ok
        && verify_repair.ok;
    let mode_label = mode.label(cfg);
    Ok(CaseReport {
        id: format!(
            "{mode_label}_{}",
            if encrypted { "encrypted" } else { "plaintext" }
        ),
        mode: mode.as_str().to_string(),
        sync_policy: mode.sync_policy_label(cfg),
        encrypted,
        disk_bytes,
        single,
        batch,
        txn,
        checkpoint,
        reopen,
        verify_repair,
        ok,
    })
}

fn run_case(cfg: &BenchConfig, mode: Mode, encrypted: bool) -> Result<CaseReport, String> {
    let label = mode.label(cfg);
    let base = cfg.tmp_root.join(format!(
        "case_{}_{}_{}",
        std::process::id(),
        label,
        if encrypted { "enc" } else { "plain" }
    ));
    if encrypted {
        let make = |p: &Path| -> IoResult<EncryptedEnv<OsEnv>> {
            Ok(EncryptedEnv::new(OsEnv::new(p.to_path_buf())?, DATA_KEY))
        };
        run_case_env(cfg, mode, true, &base, make)
    } else {
        let make = |p: &Path| -> IoResult<OsEnv> { OsEnv::new(p.to_path_buf()) };
        run_case_env(cfg, mode, false, &base, make)
    }
}

fn sql_query_int_pair<E: Environment>(
    engine: &mut TableEngine<E>,
    sql: &str,
) -> Result<(i64, i64), String> {
    let mut results = engine
        .execute_sql(sql)
        .map_err(|e| format!("SQL failed: {e}"))?;
    let Some(QueryResult::Rows { rows, .. }) = results.pop() else {
        return Err("expected row result".to_string());
    };
    let row = rows.first().ok_or_else(|| "empty result".to_string())?;
    if row.len() < 2 {
        return Err("expected two columns".to_string());
    }
    let a = match &row[0] {
        Value::Int(v) => *v,
        other => return Err(format!("unexpected first value: {other:?}")),
    };
    let b = match &row[1] {
        Value::Int(v) => *v,
        other => return Err(format!("unexpected second value: {other:?}")),
    };
    Ok((a, b))
}

fn run_backup_case<E, F>(
    cfg: &BenchConfig,
    encrypted: bool,
    base: &Path,
    make: F,
) -> Result<BackupReport, String>
where
    E: Environment,
    F: Fn(&Path) -> IoResult<E>,
{
    let data_dir = base.join("data");
    let repo_dir = base.join("repo");
    let restore_dir = base.join("restore");
    fs::create_dir_all(base).map_err(|e| format!("create backup dir: {e}"))?;
    let _cleanup = CleanupDir(base.to_path_buf());

    let mut engine = TableEngine::open_owned_with_lsm_config(
        make(&data_dir).map_err(|e| format!("env data: {e}"))?,
        "axion",
        LsmConfig::default(),
    )
    .map_err(|e| format!("open engine: {e}"))?;
    engine
        .execute_sql("CREATE TABLE bench_items (id INT PRIMARY KEY, val TEXT NOT NULL);")
        .map_err(|e| format!("create table: {e}"))?;
    let rows = cfg.backup_rows;
    for id in 0..rows {
        let val = String::from_utf8(make_value(cfg.seed, id, cfg.value_bytes))
            .map_err(|e| format!("utf8: {e}"))?;
        let sql = format!("INSERT INTO bench_items (id, val) VALUES ({id}, '{val}');");
        engine
            .execute_sql(&sql)
            .map_err(|e| format!("insert row {id}: {e}"))?;
    }

    engine
        .checkpoint_owned()
        .map_err(|e| format!("pre-backup checkpoint: {e}"))?;

    let backup_key = if encrypted { Some(BACKUP_KEY) } else { None };
    let full_opts = BackupOptions {
        incremental: false,
        key: backup_key,
        key_provider: None,
        algorithm: None,
    };
    let mut repo_env = OsEnv::new(repo_dir.clone()).map_err(|e| format!("env repo: {e}"))?;
    let t = Instant::now();
    let full = backup_table_engine_owned(&mut engine, &mut repo_env, "bench", &full_opts)
        .map_err(|e| format!("full backup failed: {e}"))?;
    let full_d = t.elapsed();
    let full_bytes: u64 = full.manifest.files.iter().map(|f| f.size).sum();
    let full_kind_ok = full.manifest.kind == BackupKind::Full;

    let extra_id = rows;
    let extra_val = String::from_utf8(make_value(cfg.seed, extra_id, cfg.value_bytes))
        .map_err(|e| format!("utf8: {e}"))?;
    engine
        .execute_sql(&format!(
            "INSERT INTO bench_items (id, val) VALUES ({extra_id}, '{extra_val}');"
        ))
        .map_err(|e| format!("online extra insert: {e}"))?;
    let (count_after_extra, _) =
        sql_query_int_pair(&mut engine, "SELECT COUNT(*), SUM(id) FROM bench_items;")?;
    let online_extra_insert_ok = count_after_extra == (rows + 1) as i64;

    let incr_opts = BackupOptions {
        incremental: true,
        key: backup_key,
        key_provider: None,
        algorithm: None,
    };
    let t = Instant::now();
    let incr = backup_table_engine_owned(&mut engine, &mut repo_env, "bench", &incr_opts)
        .map_err(|e| format!("incremental backup failed: {e}"))?;
    let incr_d = t.elapsed();
    let incr_kind_ok = incr.manifest.kind == BackupKind::Incremental;
    let incr_bytes: u64 = incr.manifest.files.iter().map(|f| f.size).sum();

    let verified = verify_backup(&mut repo_env, "bench", None, backup_key.as_ref())
        .map_err(|e| format!("verify backup failed: {e}"))?;
    let verify_backup_ok = verified.files == incr.manifest.files.len()
        && verified.bytes == incr_bytes
        && verified.encrypted == encrypted;
    drop(engine);

    let mut restore_env = make(&restore_dir).map_err(|e| format!("env restore: {e}"))?;
    let t = Instant::now();
    let restored = restore_backup(
        &mut repo_env,
        "bench",
        &mut restore_env,
        "axion",
        &RestoreOptions {
            backup_id: None,
            target_lsn: None,
            key: backup_key,
            key_provider: None,
        },
    )
    .map_err(|e| format!("restore failed: {e}"))?;
    let restore_d = t.elapsed();

    let expected_rows = rows + 1;
    let expected_sum = (expected_rows as i64) * (rows as i64) / 2;
    let mut restored_engine = TableEngine::open(&mut restore_env, "axion")
        .map_err(|e| format!("open restored engine: {e}"))?;
    let (restored_rows_i, restored_sum_i) = sql_query_int_pair(
        &mut restored_engine,
        "SELECT COUNT(*), SUM(id) FROM bench_items;",
    )?;
    let count_ok = restored_rows_i == expected_rows as i64;
    let sum_id_ok = restored_sum_i == expected_sum;
    drop(restored_engine);
    let restored_store_verify_ok = verify_lsm_store(&mut restore_env, "axion")
        .map(|r| r.is_ok())
        .unwrap_or(false);

    let ok = full_kind_ok
        && incr_kind_ok
        && online_extra_insert_ok
        && verify_backup_ok
        && count_ok
        && sum_id_ok
        && restored_store_verify_ok;
    Ok(BackupReport {
        id: format!(
            "table_engine_backup_{}",
            if encrypted { "encrypted" } else { "plaintext" }
        ),
        encrypted,
        encrypted_backup_repo: encrypted,
        rows: expected_rows,
        full_backup_ms: ms_f(full_d),
        full_backup_bytes: full_bytes,
        full_backup_bytes_per_sec: mb_per_sec(full_bytes, full_d),
        full_blobs_written: full.blobs_written,
        incremental_backup_ms: ms_f(incr_d),
        incremental_backup_bytes_per_sec: mb_per_sec(incr_bytes, incr_d),
        incremental_blobs_reused: incr.blobs_reused,
        online_extra_insert_ok,
        verify_backup_ok,
        restore_ms: ms_f(restore_d),
        restore_bytes: restored.bytes_written,
        restore_bytes_per_sec: mb_per_sec(restored.bytes_written, restore_d),
        restored_rows: restored_rows_i.max(0) as u64,
        expected_rows,
        count_ok,
        sum_id_ok,
        restored_store_verify_ok,
        ok,
    })
}

fn run_backup(cfg: &BenchConfig, encrypted: bool) -> Result<BackupReport, String> {
    let base = cfg.tmp_root.join(format!(
        "backup_{}_{}",
        std::process::id(),
        if encrypted { "enc" } else { "plain" }
    ));
    if encrypted {
        let make = |p: &Path| -> IoResult<EncryptedEnv<OsEnv>> {
            Ok(EncryptedEnv::new(OsEnv::new(p.to_path_buf())?, DATA_KEY))
        };
        run_backup_case(cfg, true, &base, make)
    } else {
        let make = |p: &Path| -> IoResult<OsEnv> { OsEnv::new(p.to_path_buf()) };
        run_backup_case(cfg, false, &base, make)
    }
}

pub fn run_benchmark(cfg: &BenchConfig) -> Result<BenchReport, String> {
    cfg.validate()?;
    fs::create_dir_all(&cfg.tmp_root).map_err(|e| format!("create tmp root: {e}"))?;
    let mut cases = Vec::new();
    for &encrypted in &cfg.encryption.runs() {
        for &mode in &cfg.modes {
            cases.push(run_case(cfg, mode, encrypted)?);
        }
    }
    let mut backups = Vec::new();
    if cfg.include_backup {
        for &encrypted in &cfg.encryption.runs() {
            backups.push(run_backup(cfg, encrypted)?);
        }
    }
    let ok = cases.iter().all(|c| c.ok) && backups.iter().all(|b| b.ok);
    let _ = fs::remove_dir(&cfg.tmp_root);
    Ok(BenchReport {
        config: cfg.clone(),
        cases,
        backups,
        ok,
    })
}

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out
}

fn write_latency_json(out: &mut String, prefix: &str, lat: &LatencyReport, comma: bool) {
    let _ = writeln!(out, "      \"{prefix}\": {{");
    let _ = writeln!(out, "        \"count\": {},", lat.count);
    let _ = writeln!(out, "        \"min_us\": {:.3},", lat.min_us);
    let _ = writeln!(out, "        \"mean_us\": {:.3},", lat.mean_us);
    let _ = writeln!(out, "        \"p50_us\": {:.3},", lat.p50_us);
    let _ = writeln!(out, "        \"p95_us\": {:.3},", lat.p95_us);
    let _ = writeln!(out, "        \"p99_us\": {:.3},", lat.p99_us);
    let _ = writeln!(out, "        \"max_us\": {:.3}", lat.max_us);
    let _ = writeln!(out, "      }}{}", if comma { "," } else { "" });
}

fn write_workload_json(out: &mut String, name: &str, w: &WorkloadReport, trailing: bool) {
    let _ = writeln!(out, "    \"{name}\": {{");
    let _ = writeln!(out, "      \"name\": \"{}\",", json_escape(&w.name));
    let _ = writeln!(out, "      \"ops\": {},", w.ops);
    let _ = writeln!(out, "      \"rows\": {},", w.rows);
    let _ = writeln!(out, "      \"payload_bytes\": {},", w.payload_bytes);
    let _ = writeln!(out, "      \"elapsed_ms\": {:.3},", w.elapsed_ms);
    let _ = writeln!(out, "      \"ops_per_sec\": {:.3},", w.ops_per_sec);
    let _ = writeln!(out, "      \"rows_per_sec\": {:.3},", w.rows_per_sec);
    let _ = writeln!(out, "      \"bytes_per_sec\": {:.3},", w.bytes_per_sec);
    write_latency_json(out, "latency", &w.latency, true);
    let _ = writeln!(out, "      \"count_ok\": {},", w.count_ok);
    let _ = writeln!(out, "      \"checksum_ok\": {},", w.checksum_ok);
    let _ = writeln!(out, "      \"invariant_ok\": {},", w.invariant_ok);
    let _ = writeln!(out, "      \"note\": \"{}\"", json_escape(&w.note));
    let _ = writeln!(out, "    }}{}", if trailing { "," } else { "" });
}

pub fn render_json(report: &BenchReport) -> String {
    let mut out = String::new();
    out.push_str("{\n  \"schema_version\": 1,\n");
    let c = &report.config;
    let _ = writeln!(out, "  \"config\": {{");
    let _ = writeln!(out, "    \"rows\": {},", c.rows);
    let _ = writeln!(out, "    \"batch_size\": {},", c.batch_size);
    let _ = writeln!(out, "    \"txn_rows\": {},", c.txn_rows);
    let _ = writeln!(out, "    \"value_bytes\": {},", c.value_bytes);
    let _ = writeln!(out, "    \"checkpoint_rounds\": {},", c.checkpoint_rounds);
    let _ = writeln!(out, "    \"checkpoint_rows\": {},", c.checkpoint_rows);
    let _ = writeln!(out, "    \"every_n\": {},", c.every_n);
    let _ = writeln!(
        out,
        "    \"autocheckpoint_every\": {},",
        c.autocheckpoint_every
    );
    let modes: Vec<String> = c.modes.iter().map(|m| m.label(c)).collect();
    let _ = writeln!(
        out,
        "    \"modes\": [{}],",
        modes
            .iter()
            .map(|m| format!("\"{}\"", json_escape(m)))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let _ = writeln!(out, "    \"backup_rows\": {},", c.backup_rows);
    let _ = writeln!(out, "    \"seed\": {}", c.seed);
    let _ = writeln!(out, "  }},");
    let _ = writeln!(
        out,
        "  \"tmpfs_note\": \"Data is stored under the configured tmp-root (often tmpfs); fsync timings reflect this filesystem, not a durable power-loss device.\","
    );
    let _ = writeln!(out, "  \"cases\": [");
    for (ci, case) in report.cases.iter().enumerate() {
        let _ = writeln!(out, "    {{");
        let _ = writeln!(out, "      \"id\": \"{}\",", json_escape(&case.id));
        let _ = writeln!(out, "      \"mode\": \"{}\",", json_escape(&case.mode));
        let _ = writeln!(
            out,
            "      \"sync_policy\": \"{}\",",
            json_escape(&case.sync_policy)
        );
        let _ = writeln!(out, "      \"encrypted\": {},", case.encrypted);
        let _ = writeln!(out, "      \"disk_bytes\": {},", case.disk_bytes);
        write_workload_json(&mut out, "single_row_insert", &case.single, true);
        write_workload_json(&mut out, "batched_insert", &case.batch, true);
        write_workload_json(&mut out, "transaction", &case.txn, true);
        write_workload_json(&mut out, "checkpoint", &case.checkpoint, true);
        let _ = writeln!(out, "      \"reopen\": {{");
        let _ = writeln!(out, "        \"open_ms\": {:.3},", case.reopen.open_ms);
        let _ = writeln!(
            out,
            "        \"verify_scan_ms\": {:.3},",
            case.reopen.verify_scan_ms
        );
        let _ = writeln!(
            out,
            "        \"expected_rows\": {},",
            case.reopen.expected_rows
        );
        let _ = writeln!(out, "        \"actual_rows\": {},", case.reopen.actual_rows);
        let _ = writeln!(out, "        \"count_ok\": {},", case.reopen.count_ok);
        let _ = writeln!(out, "        \"checksum_ok\": {},", case.reopen.checksum_ok);
        let _ = writeln!(out, "        \"ok\": {}", case.reopen.ok);
        let _ = writeln!(out, "      }},");
        let v = &case.verify_repair;
        let _ = writeln!(out, "      \"verify_repair\": {{");
        let _ = writeln!(
            out,
            "        \"clean_verify_ms\": {:.3},",
            v.clean_verify_ms
        );
        let _ = writeln!(out, "        \"clean_verify_ok\": {},", v.clean_verify_ok);
        let _ = writeln!(out, "        \"checked_ssts\": {},", v.checked_ssts);
        let _ = writeln!(
            out,
            "        \"checked_wal_records\": {},",
            v.checked_wal_records
        );
        let _ = writeln!(
            out,
            "        \"injected_tmp_detected\": {},",
            v.injected_tmp_detected
        );
        let _ = writeln!(out, "        \"repair_ms\": {:.3},", v.repair_ms);
        let _ = writeln!(
            out,
            "        \"removed_tmp_files\": {},",
            v.removed_tmp_files
        );
        let _ = writeln!(out, "        \"remaining_issues\": {},", v.remaining_issues);
        let _ = writeln!(
            out,
            "        \"verify_after_repair_ok\": {},",
            v.verify_after_repair_ok
        );
        let _ = writeln!(out, "        \"rows_intact\": {},", v.rows_intact);
        let _ = writeln!(out, "        \"ok\": {}", v.ok);
        let _ = writeln!(out, "      }},");
        let _ = writeln!(out, "      \"ok\": {}", case.ok);
        let _ = writeln!(
            out,
            "    }}{}",
            if ci + 1 == report.cases.len() {
                ""
            } else {
                ","
            }
        );
    }
    let _ = writeln!(out, "  ],");
    let _ = writeln!(out, "  \"backups\": [");
    for (bi, b) in report.backups.iter().enumerate() {
        let _ = writeln!(out, "    {{");
        let _ = writeln!(out, "      \"id\": \"{}\",", json_escape(&b.id));
        let _ = writeln!(out, "      \"encrypted_data_env\": {},", b.encrypted);
        let _ = writeln!(
            out,
            "      \"encrypted_backup_repo\": {},",
            b.encrypted_backup_repo
        );
        let _ = writeln!(out, "      \"rows\": {},", b.rows);
        let _ = writeln!(out, "      \"full_backup_ms\": {:.3},", b.full_backup_ms);
        let _ = writeln!(out, "      \"full_backup_bytes\": {},", b.full_backup_bytes);
        let _ = writeln!(
            out,
            "      \"full_backup_mb_per_sec\": {:.3},",
            b.full_backup_bytes_per_sec
        );
        let _ = writeln!(
            out,
            "      \"full_blobs_written\": {},",
            b.full_blobs_written
        );
        let _ = writeln!(
            out,
            "      \"incremental_backup_ms\": {:.3},",
            b.incremental_backup_ms
        );
        let _ = writeln!(
            out,
            "      \"incremental_mb_per_sec\": {:.3},",
            b.incremental_backup_bytes_per_sec
        );
        let _ = writeln!(
            out,
            "      \"incremental_blobs_reused\": {},",
            b.incremental_blobs_reused
        );
        let _ = writeln!(
            out,
            "      \"online_extra_insert_ok\": {},",
            b.online_extra_insert_ok
        );
        let _ = writeln!(out, "      \"verify_backup_ok\": {},", b.verify_backup_ok);
        let _ = writeln!(out, "      \"restore_ms\": {:.3},", b.restore_ms);
        let _ = writeln!(out, "      \"restore_bytes\": {},", b.restore_bytes);
        let _ = writeln!(
            out,
            "      \"restore_mb_per_sec\": {:.3},",
            b.restore_bytes_per_sec
        );
        let _ = writeln!(out, "      \"restored_rows\": {},", b.restored_rows);
        let _ = writeln!(out, "      \"expected_rows\": {},", b.expected_rows);
        let _ = writeln!(out, "      \"count_ok\": {},", b.count_ok);
        let _ = writeln!(out, "      \"sum_id_ok\": {},", b.sum_id_ok);
        let _ = writeln!(
            out,
            "      \"restored_store_verify_ok\": {},",
            b.restored_store_verify_ok
        );
        let _ = writeln!(out, "      \"ok\": {}", b.ok);
        let _ = writeln!(
            out,
            "    }}{}",
            if bi + 1 == report.backups.len() {
                ""
            } else {
                ","
            }
        );
    }
    let _ = writeln!(out, "  ],");
    let _ = writeln!(out, "  \"ok\": {}", report.ok);
    out.push_str("}\n");
    out
}

fn fmt_num(v: f64, decimals: usize) -> String {
    let mut s = format!("{v:.width$}", width = decimals);
    if s.contains('.') {
        while s.ends_with('0') {
            s.pop();
        }
        if s.ends_with('.') {
            s.pop();
        }
    }
    s
}

pub fn render_markdown(report: &BenchReport) -> String {
    let mut out = String::new();
    let c = &report.config;
    let _ = writeln!(out, "# AxionDB durability benchmark");
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "**Methodology note:** payload sizes are value bytes only; latencies are nearest-rank microseconds. Data is written under the configured tmp root (often tmpfs), so `fsync` timings do not represent a durable power-loss device. `auto_checkpoint_*` is `OnFlush` plus caller-driven `checkpoint()` every N puts/batches with checkpoint cost included in op latency."
    );
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "Config: rows={}, batch_size={}, txn_rows={}, value_bytes={}, checkpoint_rounds={}, checkpoint_rows={}, every_n={}, autocheckpoint_every={}, backup_rows={}, seed={}.",
        c.rows,
        c.batch_size,
        c.txn_rows,
        c.value_bytes,
        c.checkpoint_rounds,
        c.checkpoint_rows,
        c.every_n,
        c.autocheckpoint_every,
        c.backup_rows,
        c.seed
    );
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "| Config | Sync policy | Encrypted | Workload | Ops/s | Rows/s | Bytes/s | p50 us | p95 us | p99 us | Elapsed ms | Inv |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |"
    );
    for case in &report.cases {
        for (key, w) in [
            ("single", &case.single),
            ("batch", &case.batch),
            ("txn", &case.txn),
            ("checkpoint", &case.checkpoint),
        ] {
            let _ = writeln!(
                out,
                "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
                case.id,
                case.sync_policy,
                if case.encrypted { "yes" } else { "no" },
                key,
                fmt_num(w.ops_per_sec, 1),
                fmt_num(w.rows_per_sec, 1),
                fmt_num(w.bytes_per_sec, 0),
                fmt_num(w.latency.p50_us, 1),
                fmt_num(w.latency.p95_us, 1),
                fmt_num(w.latency.p99_us, 1),
                fmt_num(w.elapsed_ms, 2),
                if w.invariant_ok { "ok" } else { "FAIL" }
            );
        }
    }
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "## Cold reopen, verify, and repair\n\n| Config | Reopen open ms | Reopen scan ms | Rows | Reopen ok | Clean verify ok | Verify ms | Repair ms | Tmp removed | Issues left | Rows intact | OK |\n| --- | ---: | ---: | ---: | --- | --- | ---: | ---: | ---: | ---: | --- | --- |"
    );
    for case in &report.cases {
        let r = &case.reopen;
        let v = &case.verify_repair;
        let _ = writeln!(
            out,
            "| {} | {} | {} | {}/{} | {} | {} | {} | {} | {} | {} | {} | {} |",
            case.id,
            fmt_num(r.open_ms, 2),
            fmt_num(r.verify_scan_ms, 2),
            r.actual_rows,
            r.expected_rows,
            if r.ok { "ok" } else { "FAIL" },
            if v.clean_verify_ok { "ok" } else { "FAIL" },
            fmt_num(v.clean_verify_ms, 2),
            fmt_num(v.repair_ms, 2),
            v.removed_tmp_files,
            v.remaining_issues,
            if v.rows_intact { "yes" } else { "no" },
            if v.ok { "ok" } else { "FAIL" }
        );
    }
    if !report.backups.is_empty() {
        let _ = writeln!(
            out,
            "\n## Online backup / restore (`TableEngine`)\n\n| Config | Rows | Full backup ms | Full MB/s | Incremental ms | Reused blobs | Verify ok | Restore ms | Restore MB/s | Restored rows | OK |\n| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | --- |"
        );
        for b in &report.backups {
            let _ = writeln!(
                out,
                "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
                b.id,
                b.rows,
                fmt_num(b.full_backup_ms, 2),
                fmt_num(b.full_backup_bytes_per_sec, 2),
                fmt_num(b.incremental_backup_ms, 2),
                b.incremental_blobs_reused,
                if b.verify_backup_ok { "ok" } else { "FAIL" },
                fmt_num(b.restore_ms, 2),
                fmt_num(b.restore_bytes_per_sec, 2),
                b.restored_rows,
                if b.ok { "ok" } else { "FAIL" }
            );
        }
    }
    let _ = writeln!(
        out,
        "\n**Overall: {}**",
        if report.ok { "OK" } else { "FAIL" }
    );
    out
}

/// Small deterministic self-check for percentiles, value/checksum helpers, and config validation.
pub fn self_check() -> Result<(), String> {
    let lat = LatencyReport::from_samples_ns((1..=100).map(|v| v * 1000).collect());
    if lat.p50_us != 50.0 || lat.p95_us != 95.0 || lat.p99_us != 99.0 || lat.min_us != 1.0 {
        return Err(format!("latency percentile mismatch: {lat:?}"));
    }
    let v1 = make_value(42, 7, 64);
    if v1.len() != 64 || v1 != make_value(42, 7, 64) || v1 == make_value(43, 7, 64) {
        return Err("make_value determinism check failed".to_string());
    }
    if expected_checksum(42, 0, 10, 64) != expected_checksum(42, 0, 10, 64) {
        return Err("checksum determinism check failed".to_string());
    }
    let mut bad = BenchConfig::default();
    bad.batch_size = 0;
    if bad.validate().is_ok() {
        return Err("validation accepted batch_size=0".to_string());
    }
    let mut mode = BenchConfig::default();
    mode.every_n = 3;
    if Mode::EveryN.sync_policy(&mode) != (SyncPolicy::EveryN { frames: 3 }) {
        return Err("EveryN sync policy mapping mismatch".to_string());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_base(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "axion-durbench-test-{}-{}-{}",
            tag,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn self_check_passes() {
        self_check().unwrap();
    }

    #[test]
    fn tiny_matrix_and_backups_pass_invariants() {
        let base = temp_base("matrix");
        let cfg = BenchConfig {
            rows: 20,
            batch_size: 5,
            txn_rows: 5,
            value_bytes: 32,
            checkpoint_rounds: 2,
            checkpoint_rows: 5,
            every_n: 3,
            autocheckpoint_every: 5,
            modes: vec![
                Mode::OnFlush,
                Mode::Always,
                Mode::EveryN,
                Mode::AutoCheckpoint,
            ],
            encryption: EncryptMode::Both,
            backup_rows: 8,
            include_backup: true,
            tmp_root: base.join("work"),
            seed: 7,
        };
        let report = run_benchmark(&cfg).unwrap();
        assert_eq!(report.cases.len(), 8);
        assert_eq!(report.backups.len(), 2);
        for case in &report.cases {
            assert!(case.ok, "case failed: {} {:?}", case.id, case);
            assert!(case.reopen.ok);
            assert!(case.verify_repair.ok);
        }
        for b in &report.backups {
            assert!(b.ok, "backup failed: {b:?}");
        }
        assert!(report.ok);
        let json = render_json(&report);
        assert!(json.contains("\"ok\": true"));
        assert!(render_markdown(&report).contains("Overall: OK"));
        let _ = fs::remove_dir_all(&base);
    }
}
