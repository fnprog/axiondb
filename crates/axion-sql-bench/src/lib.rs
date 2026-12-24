//! Fair in-process relational SQL benchmark: AxionDB `TableEngine::execute_sql` against
//! the system SQLite C API (`libsqlite3`) via raw FFI.
//!
//! Edge crate: benchmark-only wall-clock timers, temp files, and the system SQLite link
//! live here; kernel crates remain std-only and deterministic. No Rust SQLite crate is used.

use std::collections::BTreeMap;
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::fs;
use std::path::{Path, PathBuf};
use std::slice;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use axion_hal::OsEnv;
use axion_schema::{QueryResult, TableEngine, Value};

pub const TABLE: &str = "bench_items";
pub const INDEX: &str = "idx_bench_items_grp";
pub const GROUP_CARDINALITY: i64 = 64;
pub const DEFAULT_BATCH_SIZE: usize = 100;
pub const PRAGMA_JOURNAL_MODE: &str = "delete";
pub const SQLITE_SYNCHRONOUS_FULL: i64 = 2;
pub const AXION_SYNC_POLICY: &str =
    "LsmConfig default SyncPolicy::OnFlush; TableEngine autocommit write calls LsmStore::flush() => WAL sync_all per write statement; auto-flush threshold 4 MiB";
pub const SQLITE_DURABILITY_NOTE: &str =
    "SQLite library defaults (journal_mode=delete, synchronous=FULL); autocommit one transaction/statement";

const POINT_SQL_PREPARED: &str = "SELECT id, grp, val, name FROM bench_items WHERE id = ?1";
const RANGE_SQL_PREPARED: &str =
    "SELECT id, grp, val, name FROM bench_items WHERE grp >= ?1 AND grp <= ?2 ORDER BY id";
const PK_RANGE_SQL_PREPARED: &str =
    "SELECT id, grp, val, name FROM bench_items WHERE id >= ?1 AND id < ?2 ORDER BY id";
const COUNT_SQL: &str = "SELECT COUNT(*) FROM bench_items";
const AGGREGATE_SQL: &str =
    "SELECT grp, COUNT(*), SUM(val), MIN(val), MAX(val) FROM bench_items GROUP BY grp ORDER BY grp";
const INSERT_ONE_SQL_PREPARED: &str = "INSERT INTO bench_items VALUES (?1, ?2, ?3, ?4)";
const VERIFY_SQL: &str = "SELECT COUNT(*), SUM(id), SUM(val) FROM bench_items";

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(1);

// ---------------------------------------------------------------------------
// Raw SQLite FFI (system libsqlite3, no Rust crate dependency)
// ---------------------------------------------------------------------------

mod sqlite {
    use super::*;

    #[repr(C)]
    pub struct sqlite3 {
        _private: [u8; 0],
    }

    #[repr(C)]
    pub struct sqlite3_stmt {
        _private: [u8; 0],
    }

    pub type Destructor = Option<unsafe extern "C" fn(*mut c_void)>;

    pub const SQLITE_OK: c_int = 0;
    pub const SQLITE_ROW: c_int = 100;
    pub const SQLITE_DONE: c_int = 101;
    pub const SQLITE_INTEGER: c_int = 1;
    pub const SQLITE_NULL: c_int = 5;

    #[link(name = "sqlite3")]
    extern "C" {
        pub fn sqlite3_open(filename: *const c_char, pp_db: *mut *mut sqlite3) -> c_int;
        pub fn sqlite3_close(db: *mut sqlite3) -> c_int;
        pub fn sqlite3_exec(
            db: *mut sqlite3,
            sql: *const c_char,
            callback: Option<
                unsafe extern "C" fn(
                    *mut c_void,
                    c_int,
                    *mut *mut c_char,
                    *mut *mut c_char,
                ) -> c_int,
            >,
            arg: *mut c_void,
            errmsg: *mut *mut c_char,
        ) -> c_int;
        pub fn sqlite3_free(ptr: *mut c_void);
        pub fn sqlite3_prepare_v2(
            db: *mut sqlite3,
            sql: *const c_char,
            n_byte: c_int,
            pp_stmt: *mut *mut sqlite3_stmt,
            pz_tail: *mut *const c_char,
        ) -> c_int;
        pub fn sqlite3_bind_int64(stmt: *mut sqlite3_stmt, idx: c_int, value: i64) -> c_int;
        pub fn sqlite3_bind_text(
            stmt: *mut sqlite3_stmt,
            idx: c_int,
            value: *const c_char,
            n: c_int,
            destructor: Destructor,
        ) -> c_int;
        pub fn sqlite3_step(stmt: *mut sqlite3_stmt) -> c_int;
        pub fn sqlite3_reset(stmt: *mut sqlite3_stmt) -> c_int;
        pub fn sqlite3_clear_bindings(stmt: *mut sqlite3_stmt) -> c_int;
        pub fn sqlite3_column_count(stmt: *mut sqlite3_stmt) -> c_int;
        pub fn sqlite3_column_int64(stmt: *mut sqlite3_stmt, col: c_int) -> i64;
        pub fn sqlite3_column_text(stmt: *mut sqlite3_stmt, col: c_int) -> *const u8;
        pub fn sqlite3_column_bytes(stmt: *mut sqlite3_stmt, col: c_int) -> c_int;
        pub fn sqlite3_column_type(stmt: *mut sqlite3_stmt, col: c_int) -> c_int;
        pub fn sqlite3_finalize(stmt: *mut sqlite3_stmt) -> c_int;
        pub fn sqlite3_errmsg(db: *mut sqlite3) -> *const c_char;
        pub fn sqlite3_libversion() -> *const c_char;
    }

    /// SQLITE_TRANSIENT is `(sqlite3_destructor_type)-1`.
    pub fn transient() -> Destructor {
        unsafe { std::mem::transmute::<isize, Destructor>(-1) }
    }
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EngineSelection {
    Axion,
    Sqlite,
    Both,
}

impl EngineSelection {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            "axion" => Ok(Self::Axion),
            "sqlite" => Ok(Self::Sqlite),
            "both" => Ok(Self::Both),
            other => Err(format!(
                "unknown --engine '{other}' (expected axion, sqlite, both)"
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Axion => "axion",
            Self::Sqlite => "sqlite",
            Self::Both => "both",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqliteMode {
    Prepared,
    Unprepared,
    Both,
}

impl SqliteMode {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            "prepared" => Ok(Self::Prepared),
            "unprepared" => Ok(Self::Unprepared),
            "both" => Ok(Self::Both),
            other => Err(format!(
                "unknown --sqlite-mode '{other}' (expected prepared, unprepared, both)"
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Prepared => "prepared",
            Self::Unprepared => "unprepared",
            Self::Both => "both",
        }
    }
}

#[derive(Debug, Clone)]
pub struct BenchConfig {
    pub rows: usize,
    pub repeat: usize,
    pub seed: u64,
    pub batch_size: usize,
    pub engine: EngineSelection,
    pub sqlite_mode: SqliteMode,
}

impl Default for BenchConfig {
    fn default() -> Self {
        Self {
            rows: 1_000,
            repeat: 500,
            seed: 42,
            batch_size: DEFAULT_BATCH_SIZE,
            engine: EngineSelection::Both,
            sqlite_mode: SqliteMode::Both,
        }
    }
}

impl BenchConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.rows == 0 {
            return Err("--rows must be >= 1".to_string());
        }
        if self.repeat == 0 {
            return Err("--repeat must be >= 1".to_string());
        }
        if self.batch_size == 0 {
            return Err("--batch-size must be >= 1".to_string());
        }
        if self.batch_size > 240 {
            return Err(
                "--batch-size must be <= 240 for the SQLite prepared baseline (4*N bind variables)"
                    .to_string(),
            );
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Deterministic dataset and SQL workload plan
// ---------------------------------------------------------------------------

fn splitmix64(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    pub id: i64,
    pub grp: i64,
    pub val: i64,
    pub name: String,
}

pub fn dataset_row(seed: u64, id: i64) -> Row {
    let h1 = splitmix64(seed ^ (id as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    let h2 = splitmix64(h1 ^ 0xA5A5_5A5A_C3C3_3C3C);
    Row {
        id,
        grp: (h1 % GROUP_CARDINALITY as u64) as i64,
        val: (h2 % 1_000_000) as i64,
        name: format!("name-{id}-{:04}", h1 % 10_000),
    }
}

fn row_cells(row: &Row) -> [String; 4] {
    [
        row.id.to_string(),
        row.grp.to_string(),
        row.val.to_string(),
        row.name.clone(),
    ]
}

fn insert_row_sql(row: &Row) -> String {
    format!(
        "INSERT INTO bench_items VALUES ({}, {}, {}, '{}')",
        row.id, row.grp, row.val, row.name
    )
}

fn insert_batch_sql(rows: &[Row]) -> String {
    let mut sql = String::from("INSERT INTO bench_items VALUES ");
    for (i, row) in rows.iter().enumerate() {
        if i > 0 {
            sql.push(',');
        }
        sql.push_str(&format!(
            "({}, {}, {}, '{}')",
            row.id, row.grp, row.val, row.name
        ));
    }
    sql
}

fn insert_batch_template(n: usize) -> String {
    let mut sql = String::from("INSERT INTO bench_items VALUES ");
    for i in 0..n {
        if i > 0 {
            sql.push(',');
        }
        let b = i * 4 + 1;
        sql.push_str(&format!("(?{}, ?{}, ?{}, ?{})", b, b + 1, b + 2, b + 3));
    }
    sql
}

#[derive(Debug, Clone)]
pub enum Op {
    Point { id: i64 },
    Range { low: i64, high: i64 },
    PkRange { lo: i64, hi: i64 },
    Aggregate,
    Count,
    Insert(Row),
    InsertBatch(Vec<Row>),
}

impl Op {
    fn axion_sql(&self) -> String {
        match self {
            Op::Point { id } => {
                format!("SELECT id, grp, val, name FROM bench_items WHERE id = {id}")
            }
            Op::Range { low, high } => format!(
                "SELECT id, grp, val, name FROM bench_items WHERE grp >= {low} AND grp <= {high} ORDER BY id"
            ),
            Op::PkRange { lo, hi } => format!(
                "SELECT id, grp, val, name FROM bench_items WHERE id >= {lo} AND id < {hi} ORDER BY id"
            ),
            Op::Aggregate => AGGREGATE_SQL.to_string(),
            Op::Count => COUNT_SQL.to_string(),
            Op::Insert(row) => insert_row_sql(row),
            Op::InsertBatch(rows) => insert_batch_sql(rows),
        }
    }

    fn prepared_template(&self) -> String {
        match self {
            Op::Point { .. } => POINT_SQL_PREPARED.to_string(),
            Op::Range { .. } => RANGE_SQL_PREPARED.to_string(),
            Op::PkRange { .. } => PK_RANGE_SQL_PREPARED.to_string(),
            Op::Aggregate => AGGREGATE_SQL.to_string(),
            Op::Count => COUNT_SQL.to_string(),
            Op::Insert(_) => INSERT_ONE_SQL_PREPARED.to_string(),
            Op::InsertBatch(rows) => insert_batch_template(rows.len()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Workload {
    PointSelect,
    IndexedRange,
    AggregateGroupBy,
    CountStar,
    IndividualInsert,
    BulkInsert,
    MixedReadWrite,
    PkRange,
}

impl Workload {
    pub const ALL: [Workload; 8] = [
        Workload::PointSelect,
        Workload::IndexedRange,
        Workload::AggregateGroupBy,
        Workload::CountStar,
        Workload::IndividualInsert,
        Workload::BulkInsert,
        Workload::MixedReadWrite,
        Workload::PkRange,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Workload::PointSelect => "point_select",
            Workload::IndexedRange => "indexed_range",
            Workload::AggregateGroupBy => "aggregate_group_by",
            Workload::CountStar => "count_star",
            Workload::IndividualInsert => "individual_insert",
            Workload::BulkInsert => "bulk_insert",
            Workload::MixedReadWrite => "mixed_read_write",
            Workload::PkRange => "pk_range",
        }
    }

    pub fn unit(self) -> &'static str {
        match self {
            Workload::BulkInsert => "batch statement (rows per --batch-size)",
            Workload::IndividualInsert | Workload::MixedReadWrite => "statement",
            _ => "query",
        }
    }
}

#[derive(Debug, Clone)]
struct GroupAgg {
    count: i64,
    sum: i64,
    min: i64,
    max: i64,
}

struct PlannedWorkload {
    workload: Workload,
    preload_rows: usize,
    ops: Vec<Op>,
    expected_rows_returned: u64,
    expected_rows_inserted: u64,
    expected_result_checksum: String,
    expected_verify_count: u64,
    expected_verify_checksum: String,
}

fn build_plan(cfg: &BenchConfig, workload: Workload) -> Result<PlannedWorkload, String> {
    let rows = cfg.rows;
    let repeat = cfg.repeat;
    let mut rng = cfg.seed ^ (workload.as_str().len() as u64).wrapping_mul(0xD1B5_4A32_D192_ED03);
    let mut next = || {
        rng = splitmix64(rng);
        rng
    };

    let mut ops = Vec::new();
    let mut preload_rows = 0usize;
    let select_one = |id: i64| Op::Point { id };

    match workload {
        Workload::PointSelect => {
            preload_rows = rows;
            for _ in 0..repeat {
                let id = (next() % rows as u64) as i64 + 1;
                ops.push(select_one(id));
            }
        }
        Workload::IndexedRange | Workload::PkRange => {
            preload_rows = rows;
            if workload == Workload::PkRange && rows < 2 {
                return Err("pk_range requires --rows >= 2".to_string());
            }
            for _ in 0..repeat {
                if workload == Workload::IndexedRange {
                    let low = (next() % GROUP_CARDINALITY as u64) as i64;
                    let span = 3i64;
                    let high = (low + span).min(GROUP_CARDINALITY - 1);
                    ops.push(Op::Range { low, high });
                } else {
                    let width = 50i64.min(rows as i64 - 1);
                    let lo = (next() % (rows as u64 - width as u64 + 1)) as i64 + 1;
                    ops.push(Op::PkRange { lo, hi: lo + width });
                }
            }
        }
        Workload::AggregateGroupBy => {
            preload_rows = rows;
            for _ in 0..repeat {
                ops.push(Op::Aggregate);
            }
        }
        Workload::CountStar => {
            preload_rows = rows;
            for _ in 0..repeat {
                ops.push(Op::Count);
            }
        }
        Workload::IndividualInsert => {
            for i in 0..repeat {
                let id = i as i64 + 1;
                ops.push(Op::Insert(dataset_row(cfg.seed, id)));
            }
        }
        Workload::BulkInsert => {
            let mut id = 1i64;
            for _ in 0..repeat {
                let mut batch = Vec::with_capacity(cfg.batch_size);
                for _ in 0..cfg.batch_size {
                    batch.push(dataset_row(cfg.seed, id));
                    id += 1;
                }
                ops.push(Op::InsertBatch(batch));
            }
        }
        Workload::MixedReadWrite => {
            preload_rows = rows;
            for i in 0..repeat {
                if i % 2 == 0 {
                    let id = (next() % rows as u64) as i64 + 1;
                    ops.push(select_one(id));
                } else {
                    let id = rows as i64 + (i as i64 / 2) + 1;
                    ops.push(Op::Insert(dataset_row(cfg.seed, id)));
                }
            }
        }
    }

    // Expected final table is always the dataset prefix 1..=final_count because every
    // insert uses dataset_row(seed, id) with contiguous ids.
    let expected_final_count = match workload {
        Workload::IndividualInsert => repeat as u64,
        Workload::BulkInsert => (repeat * cfg.batch_size) as u64,
        Workload::MixedReadWrite => rows as u64 + (repeat / 2) as u64,
        _ => rows as u64,
    };

    // Verify table counts/checksum against independent dataset recomputation.
    let mut sum_id = 0i64;
    let mut sum_val = 0i64;
    for id in 1..=expected_final_count as i64 {
        let row = dataset_row(cfg.seed, id);
        sum_id += row.id;
        sum_val += row.val;
    }
    let expected_verify_checksum = digest_rows(&[[
        expected_final_count.to_string(),
        sum_id.to_string(),
        sum_val.to_string(),
    ]]);

    // Precompute read dataset for expected result checks/checksum.
    let read_rows: Vec<Row> = (1..=rows as i64)
        .map(|id| dataset_row(cfg.seed, id))
        .collect();
    let mut groups: BTreeMap<i64, GroupAgg> = BTreeMap::new();
    for row in &read_rows {
        let entry = groups.entry(row.grp).or_insert(GroupAgg {
            count: 0,
            sum: 0,
            min: i64::MAX,
            max: i64::MIN,
        });
        entry.count += 1;
        entry.sum += row.val;
        entry.min = entry.min.min(row.val);
        entry.max = entry.max.max(row.val);
    }

    let mut expected_hasher = RowHasher::new();
    let mut expected_rows_returned = 0u64;
    let mut expected_rows_inserted = 0u64;

    for op in &ops {
        match op {
            Op::Point { id } => {
                let row = &read_rows[*id as usize - 1];
                let cells = row_cells(row);
                expected_hasher.push(&cells);
                expected_rows_returned += 1;
            }
            Op::Range { low, high } => {
                for row in &read_rows {
                    if row.grp >= *low && row.grp <= *high {
                        let cells = row_cells(row);
                        expected_hasher.push(&cells);
                        expected_rows_returned += 1;
                    }
                }
            }
            Op::PkRange { lo, hi } => {
                for id in *lo..*hi {
                    let row = &read_rows[id as usize - 1];
                    let cells = row_cells(row);
                    expected_hasher.push(&cells);
                    expected_rows_returned += 1;
                }
            }
            Op::Aggregate => {
                for (grp, agg) in &groups {
                    let cells = [
                        grp.to_string(),
                        agg.count.to_string(),
                        agg.sum.to_string(),
                        agg.min.to_string(),
                        agg.max.to_string(),
                    ];
                    expected_hasher.push(&cells);
                    expected_rows_returned += 1;
                }
            }
            Op::Count => {
                expected_hasher.push(&[rows.to_string()]);
                expected_rows_returned += 1;
            }
            Op::Insert(_) => expected_rows_inserted += 1,
            Op::InsertBatch(batch) => expected_rows_inserted += batch.len() as u64,
        }
    }

    Ok(PlannedWorkload {
        workload,
        preload_rows,
        ops,
        expected_rows_returned,
        expected_rows_inserted,
        expected_result_checksum: expected_hasher.finish_hex(),
        expected_verify_count: expected_final_count,
        expected_verify_checksum,
    })
}

// ---------------------------------------------------------------------------
// Hashing and latency statistics
// ---------------------------------------------------------------------------

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

struct RowHasher {
    hash: u64,
}

impl RowHasher {
    fn new() -> Self {
        Self { hash: FNV_OFFSET }
    }

    fn push(&mut self, row: &[String]) {
        self.mix(&[0x01]);
        let cols = row.len() as u64;
        self.mix(&cols.to_le_bytes());
        for cell in row {
            let len = cell.len() as u64;
            self.mix(&len.to_le_bytes());
            self.mix(cell.as_bytes());
        }
        self.mix(&[0x02]);
    }

    fn mix(&mut self, bytes: &[u8]) {
        for b in bytes {
            self.hash ^= *b as u64;
            self.hash = self.hash.wrapping_mul(FNV_PRIME);
        }
    }

    fn finish_hex(&self) -> String {
        format!("{:016x}", self.hash)
    }
}

fn digest_rows(rows: &[[String; 3]]) -> String {
    let mut h = RowHasher::new();
    for row in rows {
        h.push(row);
    }
    h.finish_hex()
}

fn digest_generic(rows: &[Vec<String>]) -> String {
    let mut h = RowHasher::new();
    for row in rows {
        h.push(row);
    }
    h.finish_hex()
}

#[derive(Debug, Clone, PartialEq)]
pub struct LatencyStats {
    pub min_us: f64,
    pub mean_us: f64,
    pub p50_us: f64,
    pub p95_us: f64,
    pub p99_us: f64,
    pub max_us: f64,
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    let idx = rank.saturating_sub(1).min(sorted.len() - 1);
    sorted[idx]
}

fn latency_stats(samples_us: &[f64]) -> LatencyStats {
    if samples_us.is_empty() {
        return LatencyStats {
            min_us: 0.0,
            mean_us: 0.0,
            p50_us: 0.0,
            p95_us: 0.0,
            p99_us: 0.0,
            max_us: 0.0,
        };
    }
    let mut sorted = samples_us.to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let sum: f64 = sorted.iter().sum();
    LatencyStats {
        min_us: sorted[0],
        mean_us: sum / sorted.len() as f64,
        p50_us: percentile(&sorted, 50.0),
        p95_us: percentile(&sorted, 95.0),
        p99_us: percentile(&sorted, 99.0),
        max_us: sorted[sorted.len() - 1],
    }
}

// ---------------------------------------------------------------------------
// Temporary directory guard
// ---------------------------------------------------------------------------

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Result<Self, String> {
        let n = TEMP_COUNTER.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "axion-sql-bench-{}-{}-{}",
            std::process::id(),
            n,
            label
        ));
        if path.exists() {
            let _ = fs::remove_dir_all(&path);
        }
        fs::create_dir_all(&path)
            .map_err(|e| format!("create temp dir {}: {e}", path.display()))?;
        Ok(Self { path })
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

// ---------------------------------------------------------------------------
// Engine execution helpers
// ---------------------------------------------------------------------------

fn execute_axion_query(
    engine: &mut TableEngine<OsEnv>,
    sql: &str,
) -> Result<Vec<Vec<String>>, String> {
    let results = engine
        .execute_sql(sql)
        .map_err(|e| format!("axion SQL failed: {e}; sql={sql}"))?;
    let mut rows = Vec::new();
    for result in results {
        if let QueryResult::Rows {
            rows: value_rows, ..
        } = result
        {
            for value_row in value_rows {
                let mut cells = Vec::with_capacity(value_row.len());
                for value in value_row {
                    cells.push(value_to_canonical(&value));
                }
                rows.push(cells);
            }
        }
    }
    Ok(rows)
}

fn value_to_canonical(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Int(i) => i.to_string(),
        Value::Float(f) => {
            if f.fract() == 0.0 {
                format!("{f:.1}")
            } else {
                f.to_string()
            }
        }
        Value::Bool(b) => if *b { "1" } else { "0" }.to_string(),
        Value::Text(s) => s.clone(),
        Value::Blob(b) => String::from_utf8_lossy(b).into_owned(),
        Value::Date(d) => d.to_string(),
        Value::Timestamp(t) => t.to_string(),
    }
}

struct SqliteDb {
    db: *mut sqlite::sqlite3,
}

impl SqliteDb {
    fn open(path: &Path) -> Result<Self, String> {
        let c_path = CString::new(path.to_string_lossy().as_bytes())
            .map_err(|_| "sqlite path contains NUL".to_string())?;
        let mut db: *mut sqlite::sqlite3 = std::ptr::null_mut();
        let rc = unsafe { sqlite::sqlite3_open(c_path.as_ptr(), &mut db) };
        if rc != sqlite::SQLITE_OK {
            let msg = if db.is_null() {
                format!("sqlite3_open failed rc={rc}")
            } else {
                let m = unsafe { sqlite_errmsg_raw(db) };
                unsafe { sqlite::sqlite3_close(db) };
                format!("sqlite3_open failed rc={rc}: {m}")
            };
            return Err(msg);
        }
        if db.is_null() {
            return Err("sqlite3_open returned NULL db".to_string());
        }
        Ok(Self { db })
    }

    fn errmsg(&self) -> String {
        unsafe { sqlite_errmsg_raw(self.db) }
    }

    fn exec(&self, sql: &str) -> Result<(), String> {
        let c_sql = CString::new(sql).map_err(|_| "SQL contains NUL".to_string())?;
        let mut errmsg: *mut c_char = std::ptr::null_mut();
        let rc = unsafe {
            sqlite::sqlite3_exec(
                self.db,
                c_sql.as_ptr(),
                None,
                std::ptr::null_mut(),
                &mut errmsg,
            )
        };
        if rc != sqlite::SQLITE_OK {
            let msg = if !errmsg.is_null() {
                let s = unsafe { CStr::from_ptr(errmsg).to_string_lossy().into_owned() };
                unsafe { sqlite::sqlite3_free(errmsg as *mut c_void) };
                s
            } else {
                self.errmsg()
            };
            return Err(format!("sqlite3_exec failed rc={rc}: {msg}; sql={sql}"));
        }
        Ok(())
    }

    fn exec_query(&self, sql: &str) -> Result<Vec<Vec<String>>, String> {
        let c_sql = CString::new(sql).map_err(|_| "SQL contains NUL".to_string())?;
        let mut rows: Vec<Vec<String>> = Vec::new();
        let mut errmsg: *mut c_char = std::ptr::null_mut();
        let rc = unsafe {
            sqlite::sqlite3_exec(
                self.db,
                c_sql.as_ptr(),
                Some(collect_callback),
                &mut rows as *mut Vec<Vec<String>> as *mut c_void,
                &mut errmsg,
            )
        };
        if rc != sqlite::SQLITE_OK {
            let msg = if !errmsg.is_null() {
                let s = unsafe { CStr::from_ptr(errmsg).to_string_lossy().into_owned() };
                unsafe { sqlite::sqlite3_free(errmsg as *mut c_void) };
                s
            } else {
                self.errmsg()
            };
            return Err(format!(
                "sqlite3_exec query failed rc={rc}: {msg}; sql={sql}"
            ));
        }
        Ok(rows)
    }

    fn prepare(&self, sql: &str) -> Result<PreparedStmt, String> {
        let c_sql = CString::new(sql).map_err(|_| "SQL contains NUL".to_string())?;
        let mut stmt: *mut sqlite::sqlite3_stmt = std::ptr::null_mut();
        let rc = unsafe {
            sqlite::sqlite3_prepare_v2(self.db, c_sql.as_ptr(), -1, &mut stmt, std::ptr::null_mut())
        };
        if rc != sqlite::SQLITE_OK {
            return Err(format!(
                "sqlite3_prepare_v2 failed rc={rc}: {}; sql={sql}",
                self.errmsg()
            ));
        }
        if stmt.is_null() {
            return Err(format!(
                "sqlite3_prepare_v2 returned NULL statement; sql={sql}"
            ));
        }
        Ok(PreparedStmt { stmt, db: self.db })
    }
}

impl Drop for SqliteDb {
    fn drop(&mut self) {
        if !self.db.is_null() {
            unsafe {
                sqlite::sqlite3_close(self.db);
            }
            self.db = std::ptr::null_mut();
        }
    }
}

unsafe fn sqlite_errmsg_raw(db: *mut sqlite::sqlite3) -> String {
    let ptr = sqlite::sqlite3_errmsg(db);
    if ptr.is_null() {
        "unknown sqlite error".to_string()
    } else {
        CStr::from_ptr(ptr).to_string_lossy().into_owned()
    }
}

struct PreparedStmt {
    stmt: *mut sqlite::sqlite3_stmt,
    db: *mut sqlite::sqlite3,
}

impl PreparedStmt {
    fn errmsg(&self) -> String {
        unsafe { sqlite_errmsg_raw(self.db) }
    }

    fn bind_int(&self, idx: c_int, value: i64) -> Result<(), String> {
        let rc = unsafe { sqlite::sqlite3_bind_int64(self.stmt, idx, value) };
        if rc != sqlite::SQLITE_OK {
            return Err(format!(
                "sqlite3_bind_int64 failed rc={rc}: {}",
                self.errmsg()
            ));
        }
        Ok(())
    }

    fn bind_text(&self, idx: c_int, value: &str) -> Result<(), String> {
        let c = CString::new(value).map_err(|_| "text contains NUL".to_string())?;
        let rc = unsafe {
            sqlite::sqlite3_bind_text(
                self.stmt,
                idx,
                c.as_ptr(),
                c.as_bytes().len() as c_int,
                sqlite::transient(),
            )
        };
        if rc != sqlite::SQLITE_OK {
            return Err(format!(
                "sqlite3_bind_text failed rc={rc}: {}",
                self.errmsg()
            ));
        }
        Ok(())
    }

    fn bind_row(&self, base: c_int, row: &Row) -> Result<(), String> {
        self.bind_int(base, row.id)?;
        self.bind_int(base + 1, row.grp)?;
        self.bind_int(base + 2, row.val)?;
        self.bind_text(base + 3, &row.name)
    }

    fn bind_op(&self, op: &Op) -> Result<(), String> {
        match op {
            Op::Point { id } => self.bind_int(1, *id)?,
            Op::Range { low, high } => {
                self.bind_int(1, *low)?;
                self.bind_int(2, *high)?;
            }
            Op::PkRange { lo, hi } => {
                self.bind_int(1, *lo)?;
                self.bind_int(2, *hi)?;
            }
            Op::Aggregate | Op::Count => {}
            Op::Insert(row) => self.bind_row(1, row)?,
            Op::InsertBatch(rows) => {
                for (i, row) in rows.iter().enumerate() {
                    self.bind_row((i * 4 + 1) as c_int, row)?;
                }
            }
        }
        Ok(())
    }

    fn step_rows(&self) -> Result<Vec<Vec<String>>, String> {
        let col_count = unsafe { sqlite::sqlite3_column_count(self.stmt) }.max(0) as usize;
        let mut rows = Vec::new();
        loop {
            let rc = unsafe { sqlite::sqlite3_step(self.stmt) };
            match rc {
                sqlite::SQLITE_ROW => {
                    let mut row = Vec::with_capacity(col_count);
                    for col in 0..col_count as c_int {
                        let ty = unsafe { sqlite::sqlite3_column_type(self.stmt, col) };
                        if ty == sqlite::SQLITE_NULL {
                            row.push("NULL".to_string());
                        } else if ty == sqlite::SQLITE_INTEGER {
                            let v = unsafe { sqlite::sqlite3_column_int64(self.stmt, col) };
                            row.push(v.to_string());
                        } else {
                            let ptr = unsafe { sqlite::sqlite3_column_text(self.stmt, col) };
                            let len = unsafe { sqlite::sqlite3_column_bytes(self.stmt, col) };
                            if ptr.is_null() || len <= 0 {
                                row.push(String::new());
                            } else {
                                let bytes = unsafe { slice::from_raw_parts(ptr, len as usize) };
                                row.push(String::from_utf8_lossy(bytes).into_owned());
                            }
                        }
                    }
                    rows.push(row);
                }
                sqlite::SQLITE_DONE => break,
                _ => {
                    return Err(format!("sqlite3_step failed rc={rc}: {}", self.errmsg()));
                }
            }
        }
        Ok(rows)
    }
}

impl Drop for PreparedStmt {
    fn drop(&mut self) {
        if !self.stmt.is_null() {
            unsafe {
                sqlite::sqlite3_finalize(self.stmt);
            }
            self.stmt = std::ptr::null_mut();
        }
    }
}

unsafe extern "C" fn collect_callback(
    userdata: *mut c_void,
    argc: c_int,
    argv: *mut *mut c_char,
    _col_names: *mut *mut c_char,
) -> c_int {
    let out = &mut *(userdata as *mut Vec<Vec<String>>);
    let mut row = Vec::with_capacity(argc.max(0) as usize);
    for i in 0..argc.max(0) as usize {
        let ptr = *argv.add(i);
        if ptr.is_null() {
            row.push("NULL".to_string());
        } else {
            row.push(CStr::from_ptr(ptr).to_string_lossy().into_owned());
        }
    }
    out.push(row);
    0
}

fn sqlite_libversion() -> String {
    unsafe {
        let ptr = sqlite::sqlite3_libversion();
        if ptr.is_null() {
            "unknown".to_string()
        } else {
            CStr::from_ptr(ptr).to_string_lossy().into_owned()
        }
    }
}

fn sqlite_runtime_info() -> Result<BTreeMap<String, String>, String> {
    let dir = TempDir::new("pragma-probe")?;
    let db = SqliteDb::open(&dir.path.join("probe.sqlite3"))?;
    let mut info = BTreeMap::new();
    for pragma in [
        "PRAGMA journal_mode",
        "PRAGMA synchronous",
        "PRAGMA temp_store",
        "PRAGMA page_size",
    ] {
        let rows = db.exec_query(pragma)?;
        let value = rows
            .first()
            .and_then(|r| r.first())
            .cloned()
            .unwrap_or_else(|| "unknown".to_string());
        info.insert(pragma.trim_start_matches("PRAGMA ").to_string(), value);
    }
    Ok(info)
}

// ---------------------------------------------------------------------------
// Workload runners
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct WorkloadResult {
    pub engine: String,
    pub workload: String,
    pub unit: String,
    pub ops: u64,
    pub rows_returned: u64,
    pub rows_inserted: u64,
    pub elapsed_ms: f64,
    pub ops_per_sec: f64,
    pub stats: LatencyStats,
    pub samples_us: Vec<f64>,
    pub result_checksum: String,
    pub expected_result_checksum: String,
    pub expected_rows_returned: u64,
    pub expected_rows_inserted: u64,
    pub verify_row_count: u64,
    pub verify_checksum: String,
    pub expected_verify_count: u64,
    pub expected_verify_checksum: String,
    pub row_count_ok: bool,
    pub checksum_ok: bool,
    pub ok: bool,
}

fn build_result(
    engine: &str,
    plan: &PlannedWorkload,
    ops: u64,
    rows_returned: u64,
    rows_inserted: u64,
    elapsed_ms: f64,
    samples_us: Vec<f64>,
    result_hasher: &RowHasher,
    verify_rows: Vec<Vec<String>>,
) -> WorkloadResult {
    let stats = latency_stats(&samples_us);
    let ops_per_sec = if elapsed_ms > 0.0 {
        ops as f64 / (elapsed_ms / 1000.0)
    } else {
        0.0
    };
    let verify_row_count = verify_rows
        .first()
        .and_then(|r| r.first())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    let verify_checksum = if verify_rows.len() == 1 && verify_rows[0].len() == 3 {
        let arr: [String; 3] = verify_rows[0].clone().try_into().unwrap();
        digest_rows(&[arr])
    } else {
        digest_generic(&verify_rows)
    };
    let row_count_ok = rows_returned == plan.expected_rows_returned
        && rows_inserted == plan.expected_rows_inserted
        && verify_row_count == plan.expected_verify_count
        && verify_rows.len() == 1;
    let result_checksum = result_hasher.finish_hex();
    let checksum_ok = result_checksum == plan.expected_result_checksum
        && verify_checksum == plan.expected_verify_checksum;
    WorkloadResult {
        engine: engine.to_string(),
        workload: plan.workload.as_str().to_string(),
        unit: plan.workload.unit().to_string(),
        ops,
        rows_returned,
        rows_inserted,
        elapsed_ms,
        ops_per_sec,
        stats,
        samples_us,
        result_checksum,
        expected_result_checksum: plan.expected_result_checksum.clone(),
        expected_rows_returned: plan.expected_rows_returned,
        expected_rows_inserted: plan.expected_rows_inserted,
        verify_row_count,
        verify_checksum,
        expected_verify_count: plan.expected_verify_count,
        expected_verify_checksum: plan.expected_verify_checksum.clone(),
        row_count_ok,
        checksum_ok,
        ok: row_count_ok && checksum_ok,
    }
}

fn run_axion(cfg: &BenchConfig, plan: &PlannedWorkload) -> Result<WorkloadResult, String> {
    let dir = TempDir::new("axion")?;
    let env = OsEnv::new(dir.path.clone()).map_err(|e| format!("OsEnv::new failed: {e}"))?;
    let mut engine = TableEngine::open_owned(env, "bench")
        .map_err(|e| format!("TableEngine open failed: {e}"))?;
    engine
        .execute_sql(&format!(
            "CREATE TABLE bench_items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, name TEXT NOT NULL); CREATE INDEX idx_bench_items_grp ON bench_items (grp);"
        ))
        .map_err(|e| format!("axion schema setup failed: {e}"))?;

    if plan.preload_rows > 0 {
        let mut id = 1i64;
        let total = plan.preload_rows as i64;
        while id <= total {
            let end = (id + 99).min(total);
            let rows: Vec<Row> = (id..=end).map(|i| dataset_row(cfg.seed, i)).collect();
            execute_axion_query(&mut engine, &insert_batch_sql(&rows))?;
            id = end + 1;
        }
    }

    let mut samples_us = Vec::with_capacity(plan.ops.len());
    let mut hasher = RowHasher::new();
    let mut rows_returned = 0u64;
    let mut rows_inserted = 0u64;
    let start = Instant::now();
    for op in &plan.ops {
        let sql = op.axion_sql();
        let t0 = Instant::now();
        let outcome = engine.execute_sql(&sql);
        let elapsed = t0.elapsed();
        samples_us.push(elapsed.as_nanos() as f64 / 1000.0);
        let result = outcome.map_err(|e| format!("axion SQL failed: {e}; sql={sql}"))?;
        for res in result {
            if let QueryResult::Rows { rows, .. } = res {
                for value_row in rows {
                    let cells: Vec<String> = value_row.iter().map(value_to_canonical).collect();
                    rows_returned += 1;
                    hasher.push(&cells);
                }
            }
        }
        match op {
            Op::Insert(_) => rows_inserted += 1,
            Op::InsertBatch(batch) => rows_inserted += batch.len() as u64,
            _ => {}
        }
    }
    let elapsed_total = start.elapsed();
    let verify_rows = execute_axion_query(&mut engine, VERIFY_SQL)?;
    drop(engine); // close files before temp dir cleanup
    Ok(build_result(
        "axion",
        plan,
        plan.ops.len() as u64,
        rows_returned,
        rows_inserted,
        elapsed_total.as_nanos() as f64 / 1_000_000.0,
        samples_us,
        &hasher,
        verify_rows,
    ))
}

fn run_sqlite(
    cfg: &BenchConfig,
    plan: &PlannedWorkload,
    prepared: bool,
) -> Result<WorkloadResult, String> {
    let engine_name = if prepared {
        "sqlite-prepared"
    } else {
        "sqlite-unprepared"
    };
    let dir = TempDir::new(engine_name)?;
    let db = SqliteDb::open(&dir.path.join("bench.sqlite3"))?;
    db.exec(&format!(
        "CREATE TABLE bench_items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, name TEXT NOT NULL); CREATE INDEX idx_bench_items_grp ON bench_items (grp);"
    ))?;
    if plan.preload_rows > 0 {
        let mut id = 1i64;
        let total = plan.preload_rows as i64;
        while id <= total {
            let end = (id + 99).min(total);
            let rows: Vec<Row> = (id..=end).map(|i| dataset_row(cfg.seed, i)).collect();
            db.exec(&insert_batch_sql(&rows))?;
            id = end + 1;
        }
    }

    let mut samples_us = Vec::with_capacity(plan.ops.len());
    let mut hasher = RowHasher::new();
    let mut rows_returned = 0u64;
    let mut rows_inserted = 0u64;

    if prepared {
        let templates: Vec<String> = plan.ops.iter().map(|op| op.prepared_template()).collect();
        let mut stmts: BTreeMap<String, PreparedStmt> = BTreeMap::new();
        for template in &templates {
            if !stmts.contains_key(template) {
                let stmt = db.prepare(template)?;
                stmts.insert(template.clone(), stmt);
            }
        }
        // Statement compilation/prepare is outside the timed loop.
        let start = Instant::now();
        for (op, template) in plan.ops.iter().zip(templates.iter()) {
            let stmt = stmts
                .get(template)
                .ok_or_else(|| format!("missing prepared statement for {template}"))?;
            let t0 = Instant::now();
            let rc = unsafe { sqlite::sqlite3_reset(stmt.stmt) };
            if rc != sqlite::SQLITE_OK {
                return Err(format!("sqlite3_reset failed rc={rc}: {}", stmt.errmsg()));
            }
            unsafe {
                sqlite::sqlite3_clear_bindings(stmt.stmt);
            }
            let outcome = stmt.bind_op(op).and_then(|_| stmt.step_rows());
            let elapsed = t0.elapsed();
            samples_us.push(elapsed.as_nanos() as f64 / 1000.0);
            let rows = outcome?;
            for row in rows {
                rows_returned += 1;
                hasher.push(&row);
            }
            match op {
                Op::Insert(_) => rows_inserted += 1,
                Op::InsertBatch(batch) => rows_inserted += batch.len() as u64,
                _ => {}
            }
        }
        let elapsed_total = start.elapsed();
        let verify_rows = db.exec_query(VERIFY_SQL)?;
        drop(stmts);
        drop(db);
        Ok(build_result(
            engine_name,
            plan,
            plan.ops.len() as u64,
            rows_returned,
            rows_inserted,
            elapsed_total.as_nanos() as f64 / 1_000_000.0,
            samples_us,
            &hasher,
            verify_rows,
        ))
    } else {
        let start = Instant::now();
        for op in &plan.ops {
            let sql = op.axion_sql();
            let c_sql = CString::new(sql.as_str()).map_err(|_| "SQL contains NUL".to_string())?;
            let mut rows: Vec<Vec<String>> = Vec::new();
            let t0 = Instant::now();
            let mut errmsg: *mut c_char = std::ptr::null_mut();
            let rc = unsafe {
                sqlite::sqlite3_exec(
                    db.db,
                    c_sql.as_ptr(),
                    Some(collect_callback),
                    &mut rows as *mut Vec<Vec<String>> as *mut c_void,
                    &mut errmsg,
                )
            };
            let elapsed = t0.elapsed();
            if rc != sqlite::SQLITE_OK {
                let msg = if !errmsg.is_null() {
                    let s = unsafe { CStr::from_ptr(errmsg).to_string_lossy().into_owned() };
                    unsafe { sqlite::sqlite3_free(errmsg as *mut c_void) };
                    s
                } else {
                    db.errmsg()
                };
                return Err(format!("sqlite3_exec op failed rc={rc}: {msg}; sql={sql}"));
            }
            samples_us.push(elapsed.as_nanos() as f64 / 1000.0);
            for row in rows {
                rows_returned += 1;
                hasher.push(&row);
            }
            match op {
                Op::Insert(_) => rows_inserted += 1,
                Op::InsertBatch(batch) => rows_inserted += batch.len() as u64,
                _ => {}
            }
        }
        let elapsed_total = start.elapsed();
        let verify_rows = db.exec_query(VERIFY_SQL)?;
        drop(db);
        Ok(build_result(
            engine_name,
            plan,
            plan.ops.len() as u64,
            rows_returned,
            rows_inserted,
            elapsed_total.as_nanos() as f64 / 1_000_000.0,
            samples_us,
            &hasher,
            verify_rows,
        ))
    }
}

// ---------------------------------------------------------------------------
// Report, JSON, Markdown
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct EnvironmentInfo {
    pub os: String,
    pub arch: String,
    pub sqlite_version: String,
    pub sqlite_pragmas: BTreeMap<String, String>,
    pub axion_durability: String,
    pub sqlite_durability: String,
}

#[derive(Debug, Clone)]
pub struct VerificationSummary {
    pub ok: bool,
    pub total_results: usize,
    pub failures: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct BenchReport {
    pub config: BenchConfig,
    pub environment: EnvironmentInfo,
    pub results: Vec<WorkloadResult>,
    pub verification: VerificationSummary,
}

pub fn run_benchmark(cfg: &BenchConfig) -> Result<BenchReport, String> {
    cfg.validate()?;
    let sqlite_pragmas = sqlite_runtime_info()?;
    let environment = EnvironmentInfo {
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
        sqlite_version: sqlite_libversion(),
        sqlite_pragmas,
        axion_durability: AXION_SYNC_POLICY.to_string(),
        sqlite_durability: SQLITE_DURABILITY_NOTE.to_string(),
    };

    let mut results = Vec::new();
    let mut failures = Vec::new();
    for workload in Workload::ALL {
        let plan = build_plan(cfg, workload)?;
        let mut workload_results: Vec<WorkloadResult> = Vec::new();
        if matches!(cfg.engine, EngineSelection::Axion | EngineSelection::Both) {
            let res = run_axion(cfg, &plan)?;
            workload_results.push(res);
        }
        if matches!(cfg.engine, EngineSelection::Sqlite | EngineSelection::Both) {
            if matches!(cfg.sqlite_mode, SqliteMode::Prepared | SqliteMode::Both) {
                workload_results.push(run_sqlite(cfg, &plan, true)?);
            }
            if matches!(cfg.sqlite_mode, SqliteMode::Unprepared | SqliteMode::Both) {
                workload_results.push(run_sqlite(cfg, &plan, false)?);
            }
        }
        // Cross-engine equality on the same workload.
        if let Some(first) = workload_results.first() {
            for other in workload_results.iter().skip(1) {
                if other.result_checksum != first.result_checksum {
                    failures.push(format!(
                        "{}: result checksum mismatch {} ({}) vs {} ({})",
                        workload.as_str(),
                        first.engine,
                        first.result_checksum,
                        other.engine,
                        other.result_checksum
                    ));
                }
                if other.verify_checksum != first.verify_checksum {
                    failures.push(format!(
                        "{}: verify checksum mismatch {} ({}) vs {} ({})",
                        workload.as_str(),
                        first.engine,
                        first.verify_checksum,
                        other.engine,
                        other.verify_checksum
                    ));
                }
                if other.verify_row_count != first.verify_row_count {
                    failures.push(format!(
                        "{}: verify row count mismatch {} ({}) vs {} ({})",
                        workload.as_str(),
                        first.engine,
                        first.verify_row_count,
                        other.engine,
                        other.verify_row_count
                    ));
                }
            }
        }
        results.extend(workload_results);
    }

    for res in &results {
        if !res.row_count_ok {
            failures.push(format!(
                "{} {}: row count mismatch returned={} (expected {}), inserted={} (expected {}), verify_count={} (expected {})",
                res.engine,
                res.workload,
                res.rows_returned,
                res.expected_rows_returned,
                res.rows_inserted,
                res.expected_rows_inserted,
                res.verify_row_count,
                res.expected_verify_count
            ));
        }
        if !res.checksum_ok {
            failures.push(format!(
                "{} {}: checksum mismatch result={} expected={} verify={} expected_verify={}",
                res.engine,
                res.workload,
                res.result_checksum,
                res.expected_result_checksum,
                res.verify_checksum,
                res.expected_verify_checksum
            ));
        }
    }

    let verification = VerificationSummary {
        ok: failures.is_empty(),
        total_results: results.len(),
        failures,
    };
    Ok(BenchReport {
        config: cfg.clone(),
        environment,
        results,
        verification,
    })
}

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn fmt_json_f64(v: f64) -> String {
    if v.is_finite() {
        format!("{v:.6}")
    } else {
        "0.0".to_string()
    }
}

pub fn render_json(report: &BenchReport) -> String {
    let mut out = String::new();
    out.push_str("{\n");
    out.push_str("  \"parameters\": {\n");
    out.push_str(&format!("    \"rows\": {},\n", report.config.rows));
    out.push_str(&format!("    \"repeat\": {},\n", report.config.repeat));
    out.push_str(&format!("    \"seed\": {},\n", report.config.seed));
    out.push_str(&format!(
        "    \"batch_size\": {},\n",
        report.config.batch_size
    ));
    out.push_str(&format!(
        "    \"engine\": {},\n",
        json_escape(report.config.engine.as_str())
    ));
    out.push_str(&format!(
        "    \"sqlite_mode\": {}\n",
        json_escape(report.config.sqlite_mode.as_str())
    ));
    out.push_str("  },\n");
    out.push_str("  \"environment\": {\n");
    out.push_str(&format!(
        "    \"os\": {},\n",
        json_escape(&report.environment.os)
    ));
    out.push_str(&format!(
        "    \"arch\": {},\n",
        json_escape(&report.environment.arch)
    ));
    out.push_str(&format!(
        "    \"sqlite_version\": {},\n",
        json_escape(&report.environment.sqlite_version)
    ));
    out.push_str("    \"sqlite_pragmas\": {");
    let mut first = true;
    for (k, v) in &report.environment.sqlite_pragmas {
        if !first {
            out.push_str(", ");
        }
        first = false;
        out.push_str(&format!("{}: {}", json_escape(k), json_escape(v)));
    }
    out.push_str("},\n");
    out.push_str(&format!(
        "    \"axion_durability\": {},\n",
        json_escape(&report.environment.axion_durability)
    ));
    out.push_str(&format!(
        "    \"sqlite_durability\": {}\n",
        json_escape(&report.environment.sqlite_durability)
    ));
    out.push_str("  },\n");
    out.push_str("  \"results\": [\n");
    for (idx, r) in report.results.iter().enumerate() {
        out.push_str("    {\n");
        out.push_str(&format!("      \"engine\": {},\n", json_escape(&r.engine)));
        out.push_str(&format!(
            "      \"workload\": {},\n",
            json_escape(&r.workload)
        ));
        out.push_str(&format!("      \"unit\": {},\n", json_escape(&r.unit)));
        out.push_str(&format!("      \"ops\": {},\n", r.ops));
        out.push_str(&format!("      \"rows_returned\": {},\n", r.rows_returned));
        out.push_str(&format!("      \"rows_inserted\": {},\n", r.rows_inserted));
        out.push_str(&format!(
            "      \"elapsed_ms\": {},\n",
            fmt_json_f64(r.elapsed_ms)
        ));
        out.push_str(&format!(
            "      \"ops_per_sec\": {},\n",
            fmt_json_f64(r.ops_per_sec)
        ));
        out.push_str("      \"latency_us\": {\n");
        out.push_str(&format!(
            "        \"min\": {},\n",
            fmt_json_f64(r.stats.min_us)
        ));
        out.push_str(&format!(
            "        \"mean\": {},\n",
            fmt_json_f64(r.stats.mean_us)
        ));
        out.push_str(&format!(
            "        \"p50\": {},\n",
            fmt_json_f64(r.stats.p50_us)
        ));
        out.push_str(&format!(
            "        \"p95\": {},\n",
            fmt_json_f64(r.stats.p95_us)
        ));
        out.push_str(&format!(
            "        \"p99\": {},\n",
            fmt_json_f64(r.stats.p99_us)
        ));
        out.push_str(&format!(
            "        \"max\": {}\n",
            fmt_json_f64(r.stats.max_us)
        ));
        out.push_str("      },\n");
        out.push_str("      \"samples_us\": [");
        for (i, s) in r.samples_us.iter().enumerate() {
            if i > 0 {
                out.push_str(", ");
            }
            out.push_str(&fmt_json_f64(*s));
        }
        out.push_str("],\n");
        out.push_str(&format!(
            "      \"result_checksum\": {},\n",
            json_escape(&r.result_checksum)
        ));
        out.push_str(&format!(
            "      \"expected_result_checksum\": {},\n",
            json_escape(&r.expected_result_checksum)
        ));
        out.push_str(&format!(
            "      \"expected_rows_returned\": {},\n",
            r.expected_rows_returned
        ));
        out.push_str(&format!(
            "      \"expected_rows_inserted\": {},\n",
            r.expected_rows_inserted
        ));
        out.push_str(&format!(
            "      \"verify_row_count\": {},\n",
            r.verify_row_count
        ));
        out.push_str(&format!(
            "      \"verify_checksum\": {},\n",
            json_escape(&r.verify_checksum)
        ));
        out.push_str(&format!(
            "      \"expected_verify_count\": {},\n",
            r.expected_verify_count
        ));
        out.push_str(&format!(
            "      \"expected_verify_checksum\": {},\n",
            json_escape(&r.expected_verify_checksum)
        ));
        out.push_str(&format!("      \"row_count_ok\": {},\n", r.row_count_ok));
        out.push_str(&format!("      \"checksum_ok\": {},\n", r.checksum_ok));
        out.push_str(&format!("      \"ok\": {}\n", r.ok));
        out.push_str("    }");
        if idx + 1 < report.results.len() {
            out.push(',');
        }
        out.push('\n');
    }
    out.push_str("  ],\n");
    out.push_str("  \"verification\": {\n");
    out.push_str(&format!("    \"ok\": {},\n", report.verification.ok));
    out.push_str(&format!(
        "    \"total_results\": {},\n",
        report.verification.total_results
    ));
    out.push_str("    \"failures\": [");
    for (i, f) in report.verification.failures.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        out.push_str(&json_escape(f));
    }
    out.push_str("]\n");
    out.push_str("  }\n");
    out.push_str("}\n");
    out
}

pub fn render_markdown(report: &BenchReport) -> String {
    let mut out = String::new();
    out.push_str("# AxionDB vs SQLite In-Process SQL Benchmark\n\n");
    out.push_str(&format!(
        "Parameters: `rows={}`, `repeat={}`, `seed={}`, `batch_size={}`, `engine={}`, `sqlite_mode={}`.\n\n",
        report.config.rows,
        report.config.repeat,
        report.config.seed,
        report.config.batch_size,
        report.config.engine.as_str(),
        report.config.sqlite_mode.as_str()
    ));
    out.push_str(&format!(
        "Environment: `{}/{}`, SQLite `{}`, SQLite pragmas `{}`.\n\n",
        report.environment.os,
        report.environment.arch,
        report.environment.sqlite_version,
        report
            .environment
            .sqlite_pragmas
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(", ")
    ));
    out.push_str(&format!(
        "Durability: AxionDB `{}`; SQLite `{}`.\n\n",
        report.environment.axion_durability, report.environment.sqlite_durability
    ));
    out.push_str("| Engine | Workload | Ops | Ops/s | p50 (us) | p95 (us) | p99 (us) | Rows ret/ins | Checksum | Verify | Ok |\n");
    out.push_str("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | --- |\n");
    for r in &report.results {
        out.push_str(&format!(
            "| {} | {} | {} | {:.2} | {:.3} | {:.3} | {:.3} | {}/{} | {} | {} | {} |\n",
            r.engine,
            r.workload,
            r.ops,
            r.ops_per_sec,
            r.stats.p50_us,
            r.stats.p95_us,
            r.stats.p99_us,
            r.rows_returned,
            r.rows_inserted,
            r.result_checksum,
            r.verify_row_count,
            if r.ok { "yes" } else { "NO" }
        ));
    }
    out.push('\n');
    out.push_str(&format!(
        "Verification: **{}** ({} results; row counts and FNV-1a checksums checked against deterministic dataset and across engines).\n",
        if report.verification.ok { "OK" } else { "FAILED" },
        report.verification.total_results
    ));
    if !report.verification.failures.is_empty() {
        out.push_str("\nFailures:\n");
        for f in &report.verification.failures {
            out.push_str(&format!("- {f}\n"));
        }
    }
    out.push_str("\nNotes: SQLite `sqlite-prepared` prepares each statement template once outside the timed loop and binds parameters; `sqlite-unprepared` calls `sqlite3_exec` on the same literal SQL text each op. AxionDB parses/plans literal SQL on every `execute_sql` call (no prepared-statement API). Both engines use fresh temporary on-disk files/dirs, autocommit per statement, and default durability settings.\n");
    out
}

// ---------------------------------------------------------------------------
// Self-check
// ---------------------------------------------------------------------------

pub fn self_check() -> Result<(), String> {
    // Deterministic dataset checks.
    let a = dataset_row(42, 7);
    let b = dataset_row(42, 7);
    let c = dataset_row(43, 7);
    if a != b {
        return Err("dataset_row is not deterministic".to_string());
    }
    if a == c {
        return Err("dataset_row ignores seed".to_string());
    }
    if !(0..GROUP_CARDINALITY).contains(&a.grp) || a.val < 0 || a.val >= 1_000_000 {
        return Err("dataset_row values out of range".to_string());
    }

    // Exact nearest-rank percentile checks.
    let samples: Vec<f64> = (1..=100).map(|v| v as f64).collect();
    let stats = latency_stats(&samples);
    if stats.p50_us != 50.0 || stats.p95_us != 95.0 || stats.p99_us != 99.0 {
        return Err(format!("percentile mismatch: {stats:?}"));
    }

    // Canonical row checksum stability and sensitivity.
    let h1 = digest_generic(&[vec!["1".to_string(), "a".to_string()]]);
    let h2 = digest_generic(&[vec!["1".to_string(), "a".to_string()]]);
    let h3 = digest_generic(&[vec!["1".to_string(), "b".to_string()]]);
    if h1 != h2 || h1 == h3 {
        return Err("row checksum stability check failed".to_string());
    }

    // Plan construction sanity for both small and placeholder-heavy bulk inserts.
    let cfg = BenchConfig {
        rows: 16,
        repeat: 3,
        seed: 42,
        batch_size: 5,
        engine: EngineSelection::Both,
        sqlite_mode: SqliteMode::Both,
    };
    cfg.validate()?;
    for workload in Workload::ALL {
        let plan = build_plan(&cfg, workload)?;
        if plan.ops.is_empty() || plan.expected_result_checksum.len() != 16 {
            return Err(format!("plan sanity failed for {}", workload.as_str()));
        }
    }

    // SQLite link/load check via raw FFI.
    let version = sqlite_libversion();
    if version.is_empty() || version == "unknown" {
        return Err("libsqlite3 version probe failed".to_string());
    }
    let pragmas = sqlite_runtime_info()?;
    if pragmas.get("journal_mode").map(String::as_str) != Some(PRAGMA_JOURNAL_MODE) {
        return Err(format!(
            "unexpected SQLite default journal_mode: {:?}",
            pragmas.get("journal_mode")
        ));
    }
    if pragmas
        .get("synchronous")
        .and_then(|s| s.parse::<i64>().ok())
        != Some(SQLITE_SYNCHRONOUS_FULL)
    {
        return Err(format!(
            "unexpected SQLite default synchronous: {:?}",
            pragmas.get("synchronous")
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dataset_and_plans_are_deterministic() {
        let cfg = BenchConfig {
            rows: 40,
            repeat: 8,
            seed: 99,
            batch_size: 4,
            engine: EngineSelection::Both,
            sqlite_mode: SqliteMode::Both,
        };
        for workload in Workload::ALL {
            let p1 = build_plan(&cfg, workload).unwrap();
            let p2 = build_plan(&cfg, workload).unwrap();
            assert_eq!(p1.ops.len(), p2.ops.len());
            assert_eq!(p1.expected_result_checksum, p2.expected_result_checksum);
            assert_eq!(p1.expected_verify_checksum, p2.expected_verify_checksum);
            assert_eq!(p1.expected_verify_count, p2.expected_verify_count);
        }
    }

    #[test]
    fn percentile_is_nearest_rank() {
        let s = [10.0, 20.0, 30.0, 40.0, 50.0];
        assert_eq!(percentile(&s, 50.0), 30.0);
        assert_eq!(percentile(&s, 95.0), 50.0);
        assert_eq!(percentile(&s, 99.0), 50.0);
    }

    #[test]
    fn row_hasher_distinguishes_boundaries() {
        let h1 = digest_generic(&[vec!["ab".into(), "c".into()]]);
        let h2 = digest_generic(&[vec!["a".into(), "bc".into()]]);
        assert_ne!(h1, h2);
    }

    #[test]
    fn config_validation() {
        assert!(BenchConfig::default().validate().is_ok());
        let mut cfg = BenchConfig::default();
        cfg.batch_size = 0;
        assert!(cfg.validate().is_err());
        cfg.batch_size = 241;
        assert!(cfg.validate().is_err());
    }
}
