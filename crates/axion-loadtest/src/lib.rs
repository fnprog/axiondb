//! Std-only load, soak, and benchmark harness for AxionDB over its PGWire frontend.
//!
//! Edge crate: it may use wall-clock timers, `std::net`, `std::fs`, and threads for
//! measurement, but the deterministic kernel crates stay untouched. All SQL goes through
//! `axion_pgwire::PgClient`, in either an in-process embedded `PgServer<OsEnv>` or a remote
//! server addressed by `--addr`.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io;
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use axion_hal::OsEnv;
use axion_pgwire::{PgAuthConfig, PgClient, PgQueryOutput, PgRole, PgServer, PgServerConfig};
use axion_schema::TableEngine;

pub const CLIENT_KEY_SPACE: i64 = 1_000_000_000;
const HOT_ROW_LIMIT: u64 = 16;
const CONTENTION_MAX_RETRIES: u32 = 256;
const HIST_BUCKETS: usize = 64 * 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Workload {
    Mixed,
    InsertOnly,
    ReadOnly,
    Aggregate,
    TransactionContention,
}

impl Workload {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            "mixed" => Ok(Workload::Mixed),
            "insert-only" => Ok(Workload::InsertOnly),
            "read-only" => Ok(Workload::ReadOnly),
            "aggregate" => Ok(Workload::Aggregate),
            "transaction-contention" => Ok(Workload::TransactionContention),
            other => Err(format!(
                "unknown workload '{other}' (expected mixed, insert-only, read-only, aggregate, transaction-contention)"
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Workload::Mixed => "mixed",
            Workload::InsertOnly => "insert-only",
            Workload::ReadOnly => "read-only",
            Workload::Aggregate => "aggregate",
            Workload::TransactionContention => "transaction-contention",
        }
    }
}

#[derive(Debug, Clone)]
pub struct LoadConfig {
    /// `None` runs embedded; `Some(addr)` runs against a remote PGWire server.
    pub addr: Option<String>,
    pub user: String,
    pub password: Option<String>,
    pub api_key: Option<String>,
    pub workload: Workload,
    pub clients: usize,
    pub ops_per_client: Option<u64>,
    pub duration_secs: Option<u64>,
    pub warmup_ops: u64,
    pub seed: u64,
    pub read_pct: u8,
    pub table: String,
    pub rows_prewarm: u64,
    pub fail_fast: bool,
}

impl Default for LoadConfig {
    fn default() -> Self {
        Self {
            addr: None,
            user: "postgres".to_string(),
            password: None,
            api_key: None,
            workload: Workload::Mixed,
            clients: 4,
            ops_per_client: Some(100),
            duration_secs: None,
            warmup_ops: 0,
            seed: 42,
            read_pct: 70,
            table: "loadtest_items".to_string(),
            rows_prewarm: 1_000,
            fail_fast: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LatencySummary {
    pub count: u64,
    pub min_ns: u64,
    pub mean_ns: u64,
    pub p50_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub p99_9_ns: u64,
    pub max_ns: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OpSummary {
    pub op: String,
    pub attempts: u64,
    pub successes: u64,
    pub failures: u64,
    pub rows_returned: u64,
    pub rows_affected: u64,
    pub ops_per_sec: f64,
    pub latency: LatencySummary,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Invariants {
    pub expected_rows: i128,
    pub actual_rows: i128,
    pub expected_sum_id: i128,
    pub actual_sum_id: i128,
    pub expected_sum_val: i128,
    pub actual_sum_val: i128,
    pub row_count_ok: bool,
    pub sum_id_ok: bool,
    pub sum_val_ok: bool,
    pub invariants_ok: bool,
}

#[derive(Debug, Clone)]
pub struct LoadReport {
    pub mode: String,
    pub addr: Option<String>,
    pub workload: String,
    pub table: String,
    pub seed: u64,
    pub clients: usize,
    pub read_pct: u8,
    pub ops_per_client: Option<u64>,
    pub duration_secs: Option<u64>,
    pub warmup_ops: u64,
    pub rows_prewarm: u64,
    pub fail_fast: bool,
    pub setup_ms: f64,
    pub connect_ms: f64,
    pub warmup_ms: f64,
    pub run_ms: f64,
    pub verify_ms: f64,
    pub total_ops: u64,
    pub successful_ops: u64,
    pub failed_ops: u64,
    pub warmup_attempts: u64,
    pub warmup_errors: u64,
    pub ops_per_sec: f64,
    pub rows_returned: u64,
    pub rows_affected: u64,
    pub transport_errors: u64,
    pub errors_total: u64,
    pub errors_by_sqlstate: BTreeMap<String, u64>,
    pub retried_conflicts_by_sqlstate: BTreeMap<String, u64>,
    pub failed_ops_by_sqlstate: BTreeMap<String, u64>,
    pub rss_kb: Option<u64>,
    pub peak_rss_kb: Option<u64>,
    pub ops: Vec<OpSummary>,
    pub invariants: Invariants,
    pub ok: bool,
}

#[derive(Clone)]
struct Histogram {
    counts: Vec<u64>,
    count: u64,
    min: u64,
    max: u64,
    sum: u128,
}

impl Histogram {
    fn new() -> Self {
        Self {
            counts: vec![0; HIST_BUCKETS],
            count: 0,
            min: u64::MAX,
            max: 0,
            sum: 0,
        }
    }

    fn record(&mut self, value: u64) {
        self.counts[bucket_index(value)] += 1;
        self.count += 1;
        self.min = self.min.min(value);
        self.max = self.max.max(value);
        self.sum += value as u128;
    }

    fn merge(&mut self, other: &Histogram) {
        if self.counts.len() != other.counts.len() {
            self.counts.resize(HIST_BUCKETS, 0);
        }
        for (a, b) in self.counts.iter_mut().zip(&other.counts) {
            *a += *b;
        }
        self.count += other.count;
        if other.count > 0 {
            self.min = self.min.min(other.min);
            self.max = self.max.max(other.max);
        }
        self.sum += other.sum;
    }

    fn percentile_milli(&self, milli: u64) -> u64 {
        if self.count == 0 {
            return 0;
        }
        let rank = ((self.count as u128 * milli as u128 + 999) / 1000).max(1) as u64;
        let mut cumulative = 0u64;
        for (i, &c) in self.counts.iter().enumerate() {
            cumulative += c;
            if cumulative >= rank {
                return bucket_upper_bound(i).min(self.max);
            }
        }
        self.max
    }

    fn summary(&self) -> LatencySummary {
        LatencySummary {
            count: self.count,
            min_ns: if self.count == 0 { 0 } else { self.min },
            mean_ns: if self.count == 0 {
                0
            } else {
                (self.sum / self.count as u128) as u64
            },
            p50_ns: self.percentile_milli(500),
            p95_ns: self.percentile_milli(950),
            p99_ns: self.percentile_milli(990),
            p99_9_ns: self.percentile_milli(999),
            max_ns: self.max,
        }
    }
}

fn bucket_index(value: u64) -> usize {
    if value == 0 {
        return 0;
    }
    let msb = 63 - value.leading_zeros() as usize;
    let base = 1u64 << msb;
    let sub = if msb == 0 {
        0
    } else {
        ((((value - base) as u128) * 32) >> msb).min(31) as usize
    };
    msb * 32 + sub
}

fn bucket_upper_bound(index: usize) -> u64 {
    let msb = index / 32;
    let sub = index % 32;
    let base = 1u128 << msb;
    let extra = (((sub as u128 + 1) * base + 31) >> 5).max(1);
    (base + extra - 1).min(u64::MAX as u128) as u64
}

#[derive(Clone)]
struct OpStats {
    attempts: u64,
    successes: u64,
    failures: u64,
    rows_returned: u64,
    rows_affected: u64,
    hist: Histogram,
}

impl OpStats {
    fn new() -> Self {
        Self {
            attempts: 0,
            successes: 0,
            failures: 0,
            rows_returned: 0,
            rows_affected: 0,
            hist: Histogram::new(),
        }
    }

    fn merge(&mut self, other: &OpStats) {
        self.attempts += other.attempts;
        self.successes += other.successes;
        self.failures += other.failures;
        self.rows_returned += other.rows_returned;
        self.rows_affected += other.rows_affected;
        self.hist.merge(&other.hist);
    }
}

#[derive(Clone, Copy, Default)]
struct ModelDelta {
    rows: i128,
    sum_id: i128,
    sum_val: i128,
}

impl ModelDelta {
    fn add(&mut self, other: ModelDelta) {
        self.rows += other.rows;
        self.sum_id += other.sum_id;
        self.sum_val += other.sum_val;
    }
}

struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        mix64(self.state)
    }
}

fn mix64(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn prewarm_val(seed: u64, id: u64) -> i64 {
    (mix64(seed ^ id.wrapping_mul(0x9E37_79B9_7F4A_7C15)) % 1000) as i64
}

fn client_base(client_id: usize) -> i64 {
    (client_id as i64 + 1) * CLIENT_KEY_SPACE
}

fn validate_table_name(name: &str) -> Result<(), String> {
    let mut chars = name.chars();
    let first = chars
        .next()
        .ok_or_else(|| "table name must not be empty".to_string())?;
    if !(first.is_ascii_alphabetic() || first == '_') {
        return Err(format!(
            "invalid table name '{name}': must start with an ASCII letter or '_'"
        ));
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(format!(
            "invalid table name '{name}': only ASCII letters, digits, and '_' are allowed"
        ));
    }
    Ok(())
}

pub fn validate_config(config: &LoadConfig) -> Result<(), String> {
    if config.clients == 0 {
        return Err("--clients must be >= 1".to_string());
    }
    match (config.ops_per_client, config.duration_secs) {
        (Some(0), _) => return Err("--ops-per-client must be >= 1".to_string()),
        (_, Some(0)) => return Err("--duration-secs must be >= 1".to_string()),
        (None, None) => {
            return Err("specify --ops-per-client or --duration-secs".to_string());
        }
        (Some(_), Some(_)) => {
            return Err("--ops-per-client and --duration-secs are mutually exclusive".to_string());
        }
        _ => {}
    }
    if config.read_pct > 100 {
        return Err("--read-pct must be between 0 and 100".to_string());
    }
    validate_table_name(&config.table)?;
    if config.rows_prewarm >= CLIENT_KEY_SPACE as u64 {
        return Err(format!(
            "--rows-prewarm must be < {CLIENT_KEY_SPACE} to keep prewarm and per-client key ranges disjoint"
        ));
    }
    if config.workload == Workload::TransactionContention && config.rows_prewarm == 0 {
        return Err(
            "transaction-contention requires --rows-prewarm >= 1 for the shared hot rows"
                .to_string(),
        );
    }
    if config.addr.is_none() && config.api_key.is_some() {
        return Err("--api-key is only supported in remote mode with --addr".to_string());
    }
    if config.addr.is_some() && config.api_key.is_some() && config.password.is_some() {
        return Err("remote mode accepts --api-key or --password, not both".to_string());
    }
    Ok(())
}

pub fn run_loadtest(config: &LoadConfig) -> Result<LoadReport, String> {
    validate_config(config)?;
    if let Some(addr_text) = &config.addr {
        let addr = resolve_addr(addr_text)?;
        let setup_start = Instant::now();
        let report = run_against_addr(config, addr, setup_start)?;
        return Ok(report);
    }

    let setup_start = Instant::now();
    let embedded = EmbeddedServer::start(config)?;
    let addr = embedded.addr;
    let result = run_against_addr(config, addr, setup_start);
    embedded.shutdown();
    result
}

fn resolve_addr(text: &str) -> Result<SocketAddr, String> {
    text.to_socket_addrs()
        .map_err(|e| format!("invalid --addr '{text}': {e}"))?
        .next()
        .ok_or_else(|| format!("--addr '{text}' did not resolve to a socket address"))
}

fn connect_one(config: &LoadConfig, addr: SocketAddr) -> io::Result<PgClient<TcpStream>> {
    let stream = TcpStream::connect(addr)?;
    let _ = stream.set_nodelay(true);
    if let Some(api_key) = &config.api_key {
        PgClient::connect_with_api_key(stream, &config.user, "axiondb", api_key, false)
    } else if let Some(password) = &config.password {
        PgClient::connect_with_password(stream, &config.user, "axiondb", Some(password), false)
    } else {
        PgClient::connect(stream, &config.user, "axiondb", false)
    }
}

struct EmbeddedServer {
    addr: SocketAddr,
    server: Arc<PgServer<OsEnv>>,
    handles: Vec<thread::JoinHandle<io::Result<()>>>,
    pending: Arc<AtomicUsize>,
    data_dir: std::path::PathBuf,
}

impl EmbeddedServer {
    fn start(config: &LoadConfig) -> Result<Self, String> {
        static NEXT_DIR: AtomicU64 = AtomicU64::new(0);
        let unique = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let data_dir = std::env::temp_dir().join(format!(
            "axion-loadtest-{}-{}-{unique}",
            std::process::id(),
            config.seed
        ));
        let _ = std::fs::remove_dir_all(&data_dir);
        let env = OsEnv::new(data_dir.clone())
            .map_err(|e| format!("failed to create temp OsEnv at {}: {e}", data_dir.display()))?;
        let engine = TableEngine::open_owned(env, "loadtest")
            .map_err(|e| format!("failed to open embedded TableEngine: {e}"))?;
        let engine = Arc::new(Mutex::new(engine));
        let mut server_config = PgServerConfig::default();
        if let Some(password) = &config.password {
            server_config.auth =
                Some(PgAuthConfig::new().with_user_role(&config.user, password, PgRole::Admin));
        }
        let server = Arc::new(
            PgServer::bind_with_config("127.0.0.1:0", engine, server_config)
                .map_err(|e| format!("failed to bind embedded PgServer: {e}"))?,
        );
        let addr = server
            .local_addr()
            .map_err(|e| format!("failed to read embedded PgServer addr: {e}"))?;
        let total_accepts = config.clients + 2; // setup + clients + verification
        let pending = Arc::new(AtomicUsize::new(total_accepts));
        let mut handles = Vec::with_capacity(total_accepts);
        for _ in 0..total_accepts {
            let srv = Arc::clone(&server);
            let pending = Arc::clone(&pending);
            handles.push(thread::spawn(move || {
                let result = srv.accept_one();
                pending.fetch_sub(1, Ordering::SeqCst);
                result
            }));
        }
        Ok(Self {
            addr,
            server,
            handles,
            pending,
            data_dir,
        })
    }

    fn shutdown(mut self) {
        // Give accept threads a moment to return after their connections closed, then
        // unblock any still waiting with dummy connects so shutdown cannot hang.
        let wait_start = Instant::now();
        while self.pending.load(Ordering::SeqCst) > 0
            && wait_start.elapsed() < Duration::from_millis(50)
        {
            thread::sleep(Duration::from_millis(1));
        }
        let remaining = self.pending.load(Ordering::SeqCst);
        for _ in 0..remaining {
            let _ = TcpStream::connect(self.addr);
        }
        for handle in self.handles.drain(..) {
            let _ = handle.join();
        }
        drop(self.server);
        let _ = std::fs::remove_dir_all(&self.data_dir);
    }
}

fn run_against_addr(
    config: &LoadConfig,
    addr: SocketAddr,
    setup_start: Instant,
) -> Result<LoadReport, String> {
    let setup_result: Result<ModelDelta, String> = (|| {
        let mut setup =
            connect_one(config, addr).map_err(|e| format!("setup connection failed: {e}"))?;
        let table = &config.table;
        let create = format!(
            "CREATE TABLE IF NOT EXISTS {table} (id INT PRIMARY KEY, val INT NOT NULL, tag TEXT NOT NULL);"
        );
        let out = setup
            .query(&create)
            .map_err(|e| format!("setup CREATE TABLE I/O failed: {e}"))?;
        if let Some((code, msg)) = out.error {
            return Err(format!("setup CREATE TABLE failed: {code} {msg}"));
        }
        let count_out = setup
            .query(&format!("SELECT COUNT(*) FROM {table};"))
            .map_err(|e| format!("setup COUNT I/O failed: {e}"))?;
        if let Some((code, msg)) = count_out.error {
            return Err(format!("setup COUNT failed: {code} {msg}"));
        }
        let existing = parse_i64_cell(&count_out, 0, 0)
            .map_err(|e| format!("setup COUNT parse failed: {e}"))?;
        if existing != 0 {
            return Err(format!(
                "table '{table}' is not empty ({existing} rows); use a fresh table (embedded mode always starts fresh)"
            ));
        }
        let mut model = ModelDelta::default();
        let mut start_id = 1u64;
        while start_id <= config.rows_prewarm {
            let end_id = (start_id + 99).min(config.rows_prewarm);
            let mut values = String::new();
            for id in start_id..=end_id {
                let val = prewarm_val(config.seed, id);
                model.rows += 1;
                model.sum_id += id as i128;
                model.sum_val += val as i128;
                if !values.is_empty() {
                    values.push_str(", ");
                }
                let _ = write!(values, "({id}, {val}, 'prewarm')");
            }
            let sql = format!("INSERT INTO {table} (id, val, tag) VALUES {values};");
            let out = setup
                .query(&sql)
                .map_err(|e| format!("prewarm INSERT I/O failed: {e}"))?;
            if let Some((code, msg)) = out.error {
                return Err(format!("prewarm INSERT failed: {code} {msg}"));
            }
            start_id = end_id + 1;
        }
        let _ = setup.close();
        Ok(model)
    })();
    let mut model = setup_result?;
    let setup_ms = elapsed_ms(setup_start.elapsed());

    let client_count = config.clients;
    let barrier = Arc::new(Barrier::new(client_count + 1));
    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::with_capacity(client_count);
    for client_id in 0..client_count {
        let cfg = config.clone();
        let barrier = Arc::clone(&barrier);
        let stop = Arc::clone(&stop);
        handles.push(thread::spawn(move || {
            run_client(cfg, addr, client_id, barrier, stop)
        }));
    }
    barrier.wait();
    let mut results = Vec::with_capacity(client_count);
    for handle in handles {
        match handle.join() {
            Ok(res) => results.push(res),
            Err(_) => return Err("client worker thread panicked".to_string()),
        }
    }

    let verify_start = Instant::now();
    let verify_outcome = verify_table(config, addr, config.table.as_str());
    let verify_ms = elapsed_ms(verify_start.elapsed());
    let verify_ok = verify_outcome.is_ok();

    let mut stats: BTreeMap<String, OpStats> = BTreeMap::new();
    let mut errors_by_sqlstate: BTreeMap<String, u64> = BTreeMap::new();
    let mut retried_conflicts: BTreeMap<String, u64> = BTreeMap::new();
    let mut failed_by_sqlstate: BTreeMap<String, u64> = BTreeMap::new();
    let mut transport_errors = 0u64;
    let mut warmup_attempts = 0u64;
    let mut warmup_errors = 0u64;
    let mut connect_ms_sum = 0.0f64;
    let mut warmup_ms_max = 0.0f64;
    let mut run_start: Option<Instant> = None;
    let mut run_end: Option<Instant> = None;

    for res in results {
        model.rows += res.model.rows;
        model.sum_id += res.model.sum_id;
        model.sum_val += res.model.sum_val;
        transport_errors += res.transport_errors;
        warmup_attempts += res.warmup_attempts;
        warmup_errors += res.warmup_errors;
        connect_ms_sum += res.connect_ms;
        warmup_ms_max = warmup_ms_max.max(res.warmup_ms);
        if res.ran {
            run_start = Some(match run_start {
                Some(prev) => prev.min(res.started_at),
                None => res.started_at,
            });
            run_end = Some(match run_end {
                Some(prev) => prev.max(res.finished_at),
                None => res.finished_at,
            });
        }
        merge_map(&mut errors_by_sqlstate, res.errors_by_sqlstate);
        merge_map(&mut retried_conflicts, res.retried_conflicts_by_sqlstate);
        merge_map(&mut failed_by_sqlstate, res.failed_ops_by_sqlstate);
        for (op, client_stats) in res.stats {
            stats
                .entry(op)
                .or_insert_with(OpStats::new)
                .merge(&client_stats);
        }
    }

    let (actual_rows, actual_sum_id, actual_sum_val) = match verify_outcome {
        Ok(tuple) => tuple,
        Err(VerifyError::Sql(code)) => {
            *errors_by_sqlstate.entry(code.clone()).or_insert(0) += 1;
            *failed_by_sqlstate.entry(code).or_insert(0) += 1;
            (0, 0, 0)
        }
        Err(VerifyError::Io) => {
            transport_errors += 1;
            (0, 0, 0)
        }
    };

    let run_ms = match (run_start, run_end) {
        (Some(start), Some(end)) if end >= start => elapsed_ms(end.duration_since(start)),
        _ => 0.0,
    };
    let run_secs = run_ms / 1000.0;
    let mut total_ops = 0u64;
    let mut successful_ops = 0u64;
    let mut failed_ops = 0u64;
    let mut rows_returned = 0u64;
    let mut rows_affected = 0u64;
    let mut ops = Vec::with_capacity(stats.len());
    for (op, st) in stats {
        total_ops += st.attempts;
        successful_ops += st.successes;
        failed_ops += st.failures;
        rows_returned += st.rows_returned;
        rows_affected += st.rows_affected;
        ops.push(OpSummary {
            op,
            attempts: st.attempts,
            successes: st.successes,
            failures: st.failures,
            rows_returned: st.rows_returned,
            rows_affected: st.rows_affected,
            ops_per_sec: rate(st.attempts, run_secs),
            latency: st.hist.summary(),
        });
    }
    ops.sort_by(|a, b| a.op.cmp(&b.op));
    let errors_total = errors_by_sqlstate.values().sum::<u64>();
    let mut ok = verify_ok
        && failed_ops == 0
        && transport_errors == 0
        && warmup_errors == 0
        && total_ops == successful_ops + failed_ops;
    let row_count_ok = verify_ok && model.rows == actual_rows as i128;
    let sum_id_ok = verify_ok && model.sum_id == actual_sum_id as i128;
    let sum_val_ok = verify_ok && model.sum_val == actual_sum_val as i128;
    let invariants_ok = row_count_ok && sum_id_ok && sum_val_ok;
    ok = ok && invariants_ok;
    let (rss_kb, peak_rss_kb) = read_rss_kb();
    let report = LoadReport {
        mode: if config.addr.is_some() {
            "remote"
        } else {
            "embedded"
        }
        .to_string(),
        addr: Some(addr.to_string()),
        workload: config.workload.as_str().to_string(),
        table: config.table.clone(),
        seed: config.seed,
        clients: config.clients,
        read_pct: config.read_pct,
        ops_per_client: config.ops_per_client,
        duration_secs: config.duration_secs,
        warmup_ops: config.warmup_ops,
        rows_prewarm: config.rows_prewarm,
        fail_fast: config.fail_fast,
        setup_ms,
        connect_ms: connect_ms_sum,
        warmup_ms: warmup_ms_max,
        run_ms,
        verify_ms,
        total_ops,
        successful_ops,
        failed_ops,
        warmup_attempts,
        warmup_errors,
        ops_per_sec: rate(total_ops, run_secs),
        rows_returned,
        rows_affected,
        transport_errors,
        errors_total,
        errors_by_sqlstate,
        retried_conflicts_by_sqlstate: retried_conflicts,
        failed_ops_by_sqlstate: failed_by_sqlstate,
        rss_kb,
        peak_rss_kb,
        ops,
        invariants: Invariants {
            expected_rows: model.rows,
            actual_rows: actual_rows as i128,
            expected_sum_id: model.sum_id,
            actual_sum_id: actual_sum_id as i128,
            expected_sum_val: model.sum_val,
            actual_sum_val: actual_sum_val as i128,
            row_count_ok,
            sum_id_ok,
            sum_val_ok,
            invariants_ok,
        },
        ok,
    };
    Ok(report)
}

enum VerifyError {
    Sql(String),
    Io,
}

fn verify_table(
    config: &LoadConfig,
    addr: SocketAddr,
    table: &str,
) -> Result<(i64, i64, i64), VerifyError> {
    let mut client = connect_one(config, addr).map_err(|_| VerifyError::Io)?;
    let sql = format!("SELECT COUNT(*), SUM(id), SUM(val) FROM {table};");
    let out = client.query(&sql).map_err(|_| VerifyError::Io)?;
    if let Some((code, _msg)) = out.error {
        return Err(VerifyError::Sql(code));
    }
    let rows = parse_i64_cell(&out, 0, 0).map_err(|_| VerifyError::Sql("XX000".to_string()))?;
    let sum_id =
        parse_optional_i64_cell(&out, 0, 1).map_err(|_| VerifyError::Sql("XX000".to_string()))?;
    let sum_val =
        parse_optional_i64_cell(&out, 0, 2).map_err(|_| VerifyError::Sql("XX000".to_string()))?;
    let _ = client.close();
    Ok((rows, sum_id, sum_val))
}

fn parse_i64_cell(out: &PgQueryOutput, row: usize, col: usize) -> Result<i64, String> {
    let raw = out
        .rows
        .get(row)
        .and_then(|r| r.get(col))
        .ok_or_else(|| format!("missing result cell [{row}][{col}]"))?;
    match raw {
        Some(text) => text
            .parse::<i64>()
            .map_err(|_| format!("invalid integer '{text}' at [{row}][{col}]")),
        None => Err(format!("NULL at [{row}][{col}]")),
    }
}

fn parse_optional_i64_cell(out: &PgQueryOutput, row: usize, col: usize) -> Result<i64, String> {
    let raw = out
        .rows
        .get(row)
        .and_then(|r| r.get(col))
        .ok_or_else(|| format!("missing result cell [{row}][{col}]"))?;
    match raw {
        Some(text) => text
            .parse::<i64>()
            .map_err(|_| format!("invalid integer '{text}' at [{row}][{col}]")),
        None => Ok(0),
    }
}

fn merge_map(dst: &mut BTreeMap<String, u64>, src: BTreeMap<String, u64>) {
    for (k, v) in src {
        *dst.entry(k).or_insert(0) += v;
    }
}

fn rate(ops: u64, secs: f64) -> f64 {
    if secs > 0.0 {
        ops as f64 / secs
    } else {
        0.0
    }
}

fn elapsed_ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

#[derive(Clone)]
struct ClientResult {
    ran: bool,
    started_at: Instant,
    finished_at: Instant,
    connect_ms: f64,
    warmup_ms: f64,
    warmup_attempts: u64,
    warmup_errors: u64,
    transport_errors: u64,
    errors_by_sqlstate: BTreeMap<String, u64>,
    retried_conflicts_by_sqlstate: BTreeMap<String, u64>,
    failed_ops_by_sqlstate: BTreeMap<String, u64>,
    stats: BTreeMap<String, OpStats>,
    model: ModelDelta,
}

enum CallErr {
    Sql(String),
    Io,
}

impl CallErr {
    fn code(&self) -> Option<&str> {
        match self {
            CallErr::Sql(code) => Some(code),
            CallErr::Io => None,
        }
    }
}

struct OpOutcome {
    rows_returned: u64,
    rows_affected: u64,
    model: ModelDelta,
}

struct ClientRunner<'a> {
    client: PgClient<TcpStream>,
    config: &'a LoadConfig,
    client_id: usize,
    rng: SplitMix64,
    next_write_seq: u64,
    own_values: BTreeMap<i64, i64>,
    own_keys: Vec<i64>,
    read_counter: u64,
    write_counter: u64,
    stop: Arc<AtomicBool>,
    broken: bool,
    stats: BTreeMap<String, OpStats>,
    errors_by_sqlstate: BTreeMap<String, u64>,
    retried_conflicts_by_sqlstate: BTreeMap<String, u64>,
    failed_ops_by_sqlstate: BTreeMap<String, u64>,
    transport_errors: u64,
    warmup_attempts: u64,
    warmup_errors: u64,
    model: ModelDelta,
}

impl<'a> ClientRunner<'a> {
    fn new(
        client: PgClient<TcpStream>,
        config: &'a LoadConfig,
        client_id: usize,
        stop: Arc<AtomicBool>,
    ) -> Self {
        let seed = mix64(config.seed ^ (client_id as u64).wrapping_mul(0xD1B5_4A32_D192_ED03));
        Self {
            client,
            config,
            client_id,
            rng: SplitMix64::new(seed),
            next_write_seq: 1,
            own_values: BTreeMap::new(),
            own_keys: Vec::new(),
            read_counter: 0,
            write_counter: 0,
            stop,
            broken: false,
            stats: BTreeMap::new(),
            errors_by_sqlstate: BTreeMap::new(),
            retried_conflicts_by_sqlstate: BTreeMap::new(),
            failed_ops_by_sqlstate: BTreeMap::new(),
            transport_errors: 0,
            warmup_attempts: 0,
            warmup_errors: 0,
            model: ModelDelta::default(),
        }
    }

    fn sql_error(&mut self, code: &str) -> CallErr {
        *self.errors_by_sqlstate.entry(code.to_string()).or_insert(0) += 1;
        CallErr::Sql(code.to_string())
    }

    fn sql(&mut self, sql: &str) -> Result<PgQueryOutput, CallErr> {
        if self.broken {
            return Err(CallErr::Io);
        }
        match self.client.query(sql) {
            Ok(out) => {
                if let Some((code, _message)) = out.error.clone() {
                    *self.errors_by_sqlstate.entry(code.clone()).or_insert(0) += 1;
                    Err(CallErr::Sql(code))
                } else {
                    Ok(out)
                }
            }
            Err(_err) => {
                self.broken = true;
                self.transport_errors += 1;
                Err(CallErr::Io)
            }
        }
    }

    fn ignore_rollback(&mut self) {
        if !self.broken {
            let _ = self.client.query("ROLLBACK;");
        }
    }

    fn random_val(&mut self) -> i64 {
        (self.rng.next() % 1000) as i64
    }

    fn alloc_key(&mut self) -> Result<i64, String> {
        if self.next_write_seq >= CLIENT_KEY_SPACE as u64 {
            return Err(format!(
                "client {} exhausted its per-client key range of {} keys",
                self.client_id, CLIENT_KEY_SPACE
            ));
        }
        let key = client_base(self.client_id) + self.next_write_seq as i64;
        self.next_write_seq += 1;
        Ok(key)
    }

    fn command_affected(out: &PgQueryOutput) -> u64 {
        let mut total = 0u64;
        for command in &out.commands {
            let mut parts = command.split_whitespace();
            let tag = parts.next().unwrap_or("");
            if matches!(tag, "INSERT" | "UPDATE" | "DELETE") {
                if let Some(last) = parts.last() {
                    if let Ok(n) = last.parse::<u64>() {
                        total += n;
                    }
                }
            }
        }
        total
    }

    fn exec_insert(&mut self) -> Result<OpOutcome, CallErr> {
        let key = match self.alloc_key() {
            Ok(key) => key,
            Err(_msg) => return Err(self.sql_error("XX000")),
        };
        let val = self.random_val();
        let tag = format!("c{}", self.client_id);
        let sql = format!(
            "INSERT INTO {} (id, val, tag) VALUES ({key}, {val}, '{tag}');",
            self.config.table
        );
        let out = self.sql(&sql)?;
        let affected = Self::command_affected(&out);
        if affected != 1 {
            return Err(self.sql_error("XX000"));
        }
        self.own_values.insert(key, val);
        self.own_keys.push(key);
        Ok(OpOutcome {
            rows_returned: 0,
            rows_affected: affected,
            model: ModelDelta {
                rows: 1,
                sum_id: key as i128,
                sum_val: val as i128,
            },
        })
    }

    fn exec_update(&mut self) -> Result<OpOutcome, CallErr> {
        if self.own_keys.is_empty() {
            return self.exec_insert();
        }
        let idx = (self.rng.next() as usize) % self.own_keys.len();
        let key = self.own_keys[idx];
        let old_val = *self.own_values.get(&key).unwrap_or(&0);
        let new_val = self.random_val();
        let tag = format!("c{}", self.client_id);
        let sql = format!(
            "UPDATE {} SET val = {new_val}, tag = '{tag}' WHERE id = {key};",
            self.config.table
        );
        let out = self.sql(&sql)?;
        let affected = Self::command_affected(&out);
        if affected != 1 {
            return Err(self.sql_error("XX000"));
        }
        self.own_values.insert(key, new_val);
        Ok(OpOutcome {
            rows_returned: 0,
            rows_affected: affected,
            model: ModelDelta {
                rows: 0,
                sum_id: 0,
                sum_val: (new_val - old_val) as i128,
            },
        })
    }

    fn exec_mixed_txn(&mut self) -> Result<OpOutcome, CallErr> {
        let key = match self.alloc_key() {
            Ok(key) => key,
            Err(_msg) => return Err(self.sql_error("XX000")),
        };
        let val1 = self.random_val();
        let val2 = self.random_val();
        let tag = format!("c{}", self.client_id);
        let result: Result<u64, CallErr> = (|| {
            self.sql("BEGIN;")?;
            let insert = format!(
                "INSERT INTO {} (id, val, tag) VALUES ({key}, {val1}, '{tag}');",
                self.config.table
            );
            let out = self.sql(&insert)?;
            let affected_insert = Self::command_affected(&out);
            if affected_insert != 1 {
                return Err(self.sql_error("XX000"));
            }
            let update = format!(
                "UPDATE {} SET val = {val2} WHERE id = {key};",
                self.config.table
            );
            let out = self.sql(&update)?;
            let affected_update = Self::command_affected(&out);
            if affected_update != 1 {
                return Err(self.sql_error("XX000"));
            }
            self.sql("COMMIT;")?;
            Ok(affected_insert + affected_update)
        })();
        match result {
            Ok(affected) => {
                self.own_values.insert(key, val2);
                self.own_keys.push(key);
                Ok(OpOutcome {
                    rows_returned: 0,
                    rows_affected: affected,
                    model: ModelDelta {
                        rows: 1,
                        sum_id: key as i128,
                        sum_val: val2 as i128,
                    },
                })
            }
            Err(err) => {
                self.ignore_rollback();
                Err(err)
            }
        }
    }

    fn exec_point_select(&mut self) -> Result<OpOutcome, CallErr> {
        let key = if self.config.rows_prewarm > 0 {
            1 + (self.rng.next() % self.config.rows_prewarm) as i64
        } else if !self.own_keys.is_empty() {
            let idx = (self.rng.next() as usize) % self.own_keys.len();
            self.own_keys[idx]
        } else {
            client_base(self.client_id) + 1
        };
        let sql = format!(
            "SELECT id, val FROM {} WHERE id = {key};",
            self.config.table
        );
        let out = self.sql(&sql)?;
        Ok(OpOutcome {
            rows_returned: out.rows.len() as u64,
            rows_affected: 0,
            model: ModelDelta::default(),
        })
    }

    fn exec_range_select(&mut self) -> Result<OpOutcome, CallErr> {
        let (lo, hi) = if self.config.rows_prewarm > 0 {
            let width = 4 + self.rng.next() % 29;
            let lo = 1 + (self.rng.next() % self.config.rows_prewarm) as i64;
            (lo, lo + width as i64 - 1)
        } else {
            let lo = client_base(self.client_id) + 1;
            (lo, lo + 31)
        };
        let sql = format!(
            "SELECT id, val FROM {} WHERE id BETWEEN {lo} AND {hi} ORDER BY id LIMIT 128;",
            self.config.table
        );
        let out = self.sql(&sql)?;
        Ok(OpOutcome {
            rows_returned: out.rows.len() as u64,
            rows_affected: 0,
            model: ModelDelta::default(),
        })
    }

    fn exec_aggregate(&mut self) -> Result<OpOutcome, CallErr> {
        let sql = format!("SELECT COUNT(*), SUM(val) FROM {};", self.config.table);
        let out = self.sql(&sql)?;
        Ok(OpOutcome {
            rows_returned: out.rows.len() as u64,
            rows_affected: 0,
            model: ModelDelta::default(),
        })
    }

    fn exec_contention_txn(&mut self) -> Result<OpOutcome, CallErr> {
        let hot_count = self.config.rows_prewarm.min(HOT_ROW_LIMIT).max(1);
        let hot_id = 1 + (self.rng.next() % hot_count) as i64;
        let table = &self.config.table;
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            let attempt_result: Result<u64, CallErr> = (|| {
                self.sql("START TRANSACTION ISOLATION LEVEL REPEATABLE READ;")?;
                let select = format!("SELECT val FROM {table} WHERE id = {hot_id};");
                let out = self.sql(&select)?;
                let current = match parse_i64_cell(&out, 0, 0) {
                    Ok(v) => v,
                    Err(_msg) => return Err(self.sql_error("XX000")),
                };
                let update = format!(
                    "UPDATE {table} SET val = {} WHERE id = {hot_id};",
                    current + 1
                );
                let out = self.sql(&update)?;
                let affected = Self::command_affected(&out);
                if affected != 1 {
                    return Err(self.sql_error("XX000"));
                }
                self.sql("COMMIT;")?;
                Ok(affected)
            })();
            match attempt_result {
                Ok(affected) => {
                    return Ok(OpOutcome {
                        rows_returned: 1,
                        rows_affected: affected,
                        model: ModelDelta {
                            rows: 0,
                            sum_id: 0,
                            sum_val: 1,
                        },
                    });
                }
                Err(err) => {
                    self.ignore_rollback();
                    let retryable = matches!(&err, CallErr::Sql(code) if code == "40001");
                    if retryable && attempt < CONTENTION_MAX_RETRIES {
                        *self
                            .retried_conflicts_by_sqlstate
                            .entry("40001".to_string())
                            .or_insert(0) += 1;
                        thread::yield_now();
                        continue;
                    }
                    return Err(err);
                }
            }
        }
    }

    fn run_one(&mut self, kind: &mut &'static str) -> Result<OpOutcome, CallErr> {
        let outcome = match self.config.workload {
            Workload::InsertOnly => {
                *kind = "insert";
                self.exec_insert()
            }
            Workload::ReadOnly => {
                let choice = self.read_counter % 3;
                self.read_counter += 1;
                match choice {
                    0 => {
                        *kind = "point_select";
                        self.exec_point_select()
                    }
                    1 => {
                        *kind = "range_select";
                        self.exec_range_select()
                    }
                    _ => {
                        *kind = "aggregate";
                        self.exec_aggregate()
                    }
                }
            }
            Workload::Aggregate => {
                *kind = "aggregate";
                self.exec_aggregate()
            }
            Workload::TransactionContention => {
                *kind = "contention_txn";
                self.exec_contention_txn()
            }
            Workload::Mixed => {
                let draw = self.rng.next() % 100;
                if draw < self.config.read_pct as u64 {
                    let choice = self.read_counter % 3;
                    self.read_counter += 1;
                    match choice {
                        0 => {
                            *kind = "point_select";
                            self.exec_point_select()
                        }
                        1 => {
                            *kind = "range_select";
                            self.exec_range_select()
                        }
                        _ => {
                            *kind = "aggregate";
                            self.exec_aggregate()
                        }
                    }
                } else {
                    self.write_counter += 1;
                    if self.write_counter % 8 == 0 {
                        *kind = "transaction";
                        self.exec_mixed_txn()
                    } else if self.write_counter % 2 == 0 {
                        if self.own_keys.is_empty() {
                            *kind = "insert";
                            self.exec_insert()
                        } else {
                            *kind = "update";
                            self.exec_update()
                        }
                    } else {
                        *kind = "insert";
                        self.exec_insert()
                    }
                }
            }
        };
        outcome
    }

    fn record_stats(
        &mut self,
        kind: &'static str,
        elapsed_ns: u64,
        result: &Result<OpOutcome, CallErr>,
        terminal_failure: bool,
    ) {
        let st = self
            .stats
            .entry(kind.to_string())
            .or_insert_with(OpStats::new);
        st.attempts += 1;
        st.hist.record(elapsed_ns);
        match result {
            Ok(outcome) => {
                st.successes += 1;
                st.rows_returned += outcome.rows_returned;
                st.rows_affected += outcome.rows_affected;
            }
            Err(_) => {
                st.failures += 1;
                if terminal_failure {
                    if let Some(code) = result.as_ref().err().and_then(CallErr::code) {
                        *self
                            .failed_ops_by_sqlstate
                            .entry(code.to_string())
                            .or_insert(0) += 1;
                    }
                }
            }
        }
    }

    fn warmup(&mut self, warmup_ops: u64) {
        for _ in 0..warmup_ops {
            if self.broken || self.stop.load(Ordering::Relaxed) {
                break;
            }
            self.warmup_attempts += 1;
            let mut kind: &'static str = "";
            let result = self.run_one(&mut kind);
            match result {
                Ok(outcome) => {
                    self.model.add(outcome.model);
                }
                Err(err) => {
                    self.warmup_errors += 1;
                    if let Some(code) = err.code() {
                        *self
                            .failed_ops_by_sqlstate
                            .entry(code.to_string())
                            .or_insert(0) += 1;
                    }
                    if self.config.fail_fast {
                        self.stop.store(true, Ordering::SeqCst);
                    }
                    break;
                }
            }
        }
    }

    fn measured_loop(&mut self, started_at: Instant) {
        let mut attempts = 0u64;
        let deadline = self
            .config
            .duration_secs
            .map(|secs| started_at + Duration::from_secs(secs));
        let max_ops = self.config.ops_per_client;
        loop {
            if self.broken || self.stop.load(Ordering::Relaxed) {
                break;
            }
            if let Some(max) = max_ops {
                if attempts >= max {
                    break;
                }
            }
            if let Some(deadline) = deadline {
                if Instant::now() >= deadline {
                    break;
                }
            }
            let mut kind: &'static str = "";
            let op_start = Instant::now();
            let result = self.run_one(&mut kind);
            let elapsed_ns = op_start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
            attempts += 1;
            match &result {
                Ok(outcome) => self.model.add(outcome.model),
                Err(_) => {
                    if self.config.fail_fast {
                        self.stop.store(true, Ordering::SeqCst);
                    }
                }
            }
            self.record_stats(kind, elapsed_ns, &result, result.is_err());
        }
    }
}

fn run_client(
    config: LoadConfig,
    addr: SocketAddr,
    client_id: usize,
    barrier: Arc<Barrier>,
    stop: Arc<AtomicBool>,
) -> ClientResult {
    let connect_start = Instant::now();
    let connect_result = connect_one(&config, addr);
    let connect_ms = elapsed_ms(connect_start.elapsed());
    match connect_result {
        Err(_) => {
            barrier.wait();
            let now = Instant::now();
            // Connection failures are transport errors, not SQLSTATE errors.
            ClientResult {
                ran: false,
                started_at: now,
                finished_at: now,
                connect_ms,
                warmup_ms: 0.0,
                warmup_attempts: 0,
                warmup_errors: 1,
                transport_errors: 1,
                errors_by_sqlstate: BTreeMap::new(),
                retried_conflicts_by_sqlstate: BTreeMap::new(),
                failed_ops_by_sqlstate: BTreeMap::new(),
                stats: BTreeMap::new(),
                model: ModelDelta::default(),
            }
        }
        Ok(client) => {
            let mut runner = ClientRunner::new(client, &config, client_id, stop);
            let warmup_start = Instant::now();
            runner.warmup(config.warmup_ops);
            let warmup_ms = elapsed_ms(warmup_start.elapsed());
            let warmup_attempts = runner.warmup_attempts;
            let warmup_errors = runner.warmup_errors;
            barrier.wait();
            let started_at = Instant::now();
            runner.measured_loop(started_at);
            let finished_at = Instant::now();
            let model = runner.model;
            let stats = runner.stats;
            let errors_by_sqlstate = runner.errors_by_sqlstate;
            let retried_conflicts_by_sqlstate = runner.retried_conflicts_by_sqlstate;
            let failed_ops_by_sqlstate = runner.failed_ops_by_sqlstate;
            let transport_errors = runner.transport_errors;
            let _ = runner.client.close();
            ClientResult {
                ran: true,
                started_at,
                finished_at,
                connect_ms,
                warmup_ms,
                warmup_attempts,
                warmup_errors,
                transport_errors,
                errors_by_sqlstate,
                retried_conflicts_by_sqlstate,
                failed_ops_by_sqlstate,
                stats,
                model,
            }
        }
    }
}

fn read_rss_kb() -> (Option<u64>, Option<u64>) {
    let text = match std::fs::read_to_string("/proc/self/status") {
        Ok(t) => t,
        Err(_) => return (None, None),
    };
    let mut rss = None;
    let mut peak = None;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            rss = rest
                .split_whitespace()
                .next()
                .and_then(|v| v.parse::<u64>().ok());
        } else if let Some(rest) = line.strip_prefix("VmHWM:") {
            peak = rest
                .split_whitespace()
                .next()
                .and_then(|v| v.parse::<u64>().ok());
        }
    }
    (rss, peak)
}

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out
}

fn json_opt_u64(v: Option<u64>) -> String {
    match v {
        Some(n) => n.to_string(),
        None => "null".to_string(),
    }
}

fn json_map(map: &BTreeMap<String, u64>) -> String {
    if map.is_empty() {
        return "{}".to_string();
    }
    let entries: Vec<String> = map
        .iter()
        .map(|(k, v)| format!("\"{}\": {}", json_escape(k), v))
        .collect();
    format!("{{{}}}", entries.join(", "))
}

pub fn format_report_json(report: &LoadReport) -> String {
    let mut out = String::new();
    out.push_str("{\n");
    let _ = writeln!(out, "  \"schema_version\": 1,");
    let _ = writeln!(out, "  \"mode\": \"{}\",", json_escape(&report.mode));
    let _ = writeln!(
        out,
        "  \"addr\": {},",
        match &report.addr {
            Some(a) => format!("\"{}\"", json_escape(a)),
            None => "null".to_string(),
        }
    );
    let _ = writeln!(
        out,
        "  \"workload\": \"{}\",",
        json_escape(&report.workload)
    );
    let _ = writeln!(out, "  \"table\": \"{}\",", json_escape(&report.table));
    let _ = writeln!(out, "  \"seed\": {},", report.seed);
    let _ = writeln!(out, "  \"clients\": {},", report.clients);
    let _ = writeln!(out, "  \"read_pct\": {},", report.read_pct);
    let _ = writeln!(
        out,
        "  \"ops_per_client\": {},",
        json_opt_u64(report.ops_per_client)
    );
    let _ = writeln!(
        out,
        "  \"duration_secs\": {},",
        json_opt_u64(report.duration_secs)
    );
    let _ = writeln!(out, "  \"warmup_ops\": {},", report.warmup_ops);
    let _ = writeln!(out, "  \"rows_prewarm\": {},", report.rows_prewarm);
    let _ = writeln!(out, "  \"fail_fast\": {},", report.fail_fast);
    let _ = writeln!(out, "  \"setup_ms\": {:.3},", report.setup_ms);
    let _ = writeln!(out, "  \"connect_ms\": {:.3},", report.connect_ms);
    let _ = writeln!(out, "  \"warmup_ms\": {:.3},", report.warmup_ms);
    let _ = writeln!(out, "  \"run_ms\": {:.3},", report.run_ms);
    let _ = writeln!(out, "  \"verify_ms\": {:.3},", report.verify_ms);
    let _ = writeln!(out, "  \"total_ops\": {},", report.total_ops);
    let _ = writeln!(out, "  \"successful_ops\": {},", report.successful_ops);
    let _ = writeln!(out, "  \"failed_ops\": {},", report.failed_ops);
    let _ = writeln!(out, "  \"warmup_attempts\": {},", report.warmup_attempts);
    let _ = writeln!(out, "  \"warmup_errors\": {},", report.warmup_errors);
    let _ = writeln!(out, "  \"ops_per_sec\": {:.3},", report.ops_per_sec);
    let _ = writeln!(out, "  \"rows_returned\": {},", report.rows_returned);
    let _ = writeln!(out, "  \"rows_affected\": {},", report.rows_affected);
    let _ = writeln!(out, "  \"transport_errors\": {},", report.transport_errors);
    let _ = writeln!(out, "  \"errors_total\": {},", report.errors_total);
    let _ = writeln!(
        out,
        "  \"errors_by_sqlstate\": {},",
        json_map(&report.errors_by_sqlstate)
    );
    let _ = writeln!(
        out,
        "  \"retried_conflicts_by_sqlstate\": {},",
        json_map(&report.retried_conflicts_by_sqlstate)
    );
    let _ = writeln!(
        out,
        "  \"failed_ops_by_sqlstate\": {},",
        json_map(&report.failed_ops_by_sqlstate)
    );
    let _ = writeln!(out, "  \"rss_kb\": {},", json_opt_u64(report.rss_kb));
    let _ = writeln!(
        out,
        "  \"peak_rss_kb\": {},",
        json_opt_u64(report.peak_rss_kb)
    );
    let _ = writeln!(out, "  \"ops\": [");
    for (idx, op) in report.ops.iter().enumerate() {
        let comma = if idx + 1 == report.ops.len() { "" } else { "," };
        let _ = writeln!(out, "    {{");
        let _ = writeln!(out, "      \"op\": \"{}\",", json_escape(&op.op));
        let _ = writeln!(out, "      \"attempts\": {},", op.attempts);
        let _ = writeln!(out, "      \"successes\": {},", op.successes);
        let _ = writeln!(out, "      \"failures\": {},", op.failures);
        let _ = writeln!(out, "      \"rows_returned\": {},", op.rows_returned);
        let _ = writeln!(out, "      \"rows_affected\": {},", op.rows_affected);
        let _ = writeln!(out, "      \"ops_per_sec\": {:.3},", op.ops_per_sec);
        let _ = writeln!(out, "      \"latency_ns\": {{");
        let _ = writeln!(out, "        \"count\": {},", op.latency.count);
        let _ = writeln!(out, "        \"min\": {},", op.latency.min_ns);
        let _ = writeln!(out, "        \"mean\": {},", op.latency.mean_ns);
        let _ = writeln!(out, "        \"p50\": {},", op.latency.p50_ns);
        let _ = writeln!(out, "        \"p95\": {},", op.latency.p95_ns);
        let _ = writeln!(out, "        \"p99\": {},", op.latency.p99_ns);
        let _ = writeln!(out, "        \"p99_9\": {},", op.latency.p99_9_ns);
        let _ = writeln!(out, "        \"max\": {}", op.latency.max_ns);
        let _ = writeln!(out, "      }}");
        let _ = writeln!(out, "    }}{}", comma);
    }
    let _ = writeln!(out, "  ],");
    let _ = writeln!(out, "  \"invariants\": {{");
    let _ = writeln!(
        out,
        "    \"expected_rows\": {},",
        report.invariants.expected_rows
    );
    let _ = writeln!(
        out,
        "    \"actual_rows\": {},",
        report.invariants.actual_rows
    );
    let _ = writeln!(
        out,
        "    \"expected_sum_id\": {},",
        report.invariants.expected_sum_id
    );
    let _ = writeln!(
        out,
        "    \"actual_sum_id\": {},",
        report.invariants.actual_sum_id
    );
    let _ = writeln!(
        out,
        "    \"expected_sum_val\": {},",
        report.invariants.expected_sum_val
    );
    let _ = writeln!(
        out,
        "    \"actual_sum_val\": {},",
        report.invariants.actual_sum_val
    );
    let _ = writeln!(
        out,
        "    \"row_count_ok\": {},",
        report.invariants.row_count_ok
    );
    let _ = writeln!(out, "    \"sum_id_ok\": {},", report.invariants.sum_id_ok);
    let _ = writeln!(out, "    \"sum_val_ok\": {},", report.invariants.sum_val_ok);
    let _ = writeln!(
        out,
        "    \"invariants_ok\": {}",
        report.invariants.invariants_ok
    );
    let _ = writeln!(out, "  }},");
    let _ = writeln!(out, "  \"ok\": {}", report.ok);
    out.push_str("}\n");
    out
}

pub fn write_report_json(report: &LoadReport, path: &Path) -> io::Result<()> {
    std::fs::write(path, format_report_json(report))
}

fn fmt_latency(ns: u64) -> String {
    if ns < 1_000 {
        format!("{ns}ns")
    } else if ns < 1_000_000 {
        format!("{:.1}us", ns as f64 / 1_000.0)
    } else {
        format!("{:.2}ms", ns as f64 / 1_000_000.0)
    }
}

pub fn format_human_summary(report: &LoadReport) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "AxionDB loadtest mode={} addr={} workload={} table={} clients={} seed={}",
        report.mode,
        report.addr.as_deref().unwrap_or("-"),
        report.workload,
        report.table,
        report.clients,
        report.seed
    );
    let _ = writeln!(
        out,
        "setup={:.3}ms connect(sum)={:.3}ms warmup(max)={:.3}ms run={:.3}ms verify={:.3}ms",
        report.setup_ms, report.connect_ms, report.warmup_ms, report.run_ms, report.verify_ms
    );
    let _ = writeln!(
        out,
        "ops={} ok={} failed={} throughput={:.1} ops/s rows_returned={} rows_affected={} warmup_attempts={} warmup_errors={}",
        report.total_ops,
        report.successful_ops,
        report.failed_ops,
        report.ops_per_sec,
        report.rows_returned,
        report.rows_affected,
        report.warmup_attempts,
        report.warmup_errors
    );
    let _ = writeln!(
        out,
        "rss={} peak_rss={} transport_errors={} errors_total={}",
        report
            .rss_kb
            .map(|v| format!("{v}kB"))
            .unwrap_or_else(|| "n/a".to_string()),
        report
            .peak_rss_kb
            .map(|v| format!("{v}kB"))
            .unwrap_or_else(|| "n/a".to_string()),
        report.transport_errors,
        report.errors_total
    );
    if !report.errors_by_sqlstate.is_empty() {
        let parts: Vec<String> = report
            .errors_by_sqlstate
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();
        let _ = writeln!(out, "errors_by_sqlstate: {}", parts.join(", "));
    }
    if !report.retried_conflicts_by_sqlstate.is_empty() {
        let parts: Vec<String> = report
            .retried_conflicts_by_sqlstate
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();
        let _ = writeln!(out, "retried_conflicts_by_sqlstate: {}", parts.join(", "));
    }
    let _ = writeln!(
        out,
        "{:<16} {:>7} {:>7} {:>7} {:>8} {:>10} {:>8} {:>8} {:>8} {:>8} {:>8}",
        "op", "att", "ok", "fail", "rows", "ops/s", "p50", "p95", "p99", "p99.9", "max"
    );
    for op in &report.ops {
        let _ = writeln!(
            out,
            "{:<16} {:>7} {:>7} {:>7} {:>8} {:>10.1} {:>8} {:>8} {:>8} {:>8} {:>8}",
            op.op,
            op.attempts,
            op.successes,
            op.failures,
            op.rows_returned + op.rows_affected,
            op.ops_per_sec,
            fmt_latency(op.latency.p50_ns),
            fmt_latency(op.latency.p95_ns),
            fmt_latency(op.latency.p99_ns),
            fmt_latency(op.latency.p99_9_ns),
            fmt_latency(op.latency.max_ns)
        );
    }
    let inv = &report.invariants;
    let _ = writeln!(
        out,
        "invariants: rows={}/{} sum_id={}/{} sum_val={}/{} all_ok={}",
        inv.actual_rows,
        inv.expected_rows,
        inv.actual_sum_id,
        inv.expected_sum_id,
        inv.actual_sum_val,
        inv.expected_sum_val,
        inv.invariants_ok
    );
    let _ = writeln!(out, "result: {}", if report.ok { "OK" } else { "FAILED" });
    out
}
