#![cfg(feature = "hybrid")]

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use axion::hybrid_worker::{
    HybridMaterializer, HybridWorkerConfig, MaterializeOutcome, MaterializeTarget,
};
use axion_hal::OsEnv;
use axion_hybrid::{HybridTable, ReadConsistency, RefreshPolicy};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("axion-worker-{label}-{}-{id}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self { path }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

struct FlakyTarget {
    calls: Arc<AtomicUsize>,
    fail_first: usize,
}

impl MaterializeTarget for FlakyTarget {
    fn tick(&mut self) -> Result<MaterializeOutcome, String> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if n <= self.fail_first {
            return Err(format!("injected failure {n}"));
        }
        Ok(MaterializeOutcome {
            stale: true,
            refreshed: true,
        })
    }
}

fn wait_until(mut pred: impl FnMut() -> bool, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred() {
            return true;
        }
        thread::sleep(Duration::from_millis(2));
    }
    pred()
}

#[test]
fn materializer_start_stop_drain_restart_and_error_recovery() {
    let calls = Arc::new(AtomicUsize::new(0));
    let target = FlakyTarget {
        calls: Arc::clone(&calls),
        fail_first: 2,
    };
    let config = HybridWorkerConfig::new(Duration::from_millis(2), Duration::from_millis(10));
    let mut materializer = HybridMaterializer::new(target, config);
    assert!(!materializer.is_running());
    assert!(materializer.drain(Duration::from_secs(1)));
    assert_eq!(materializer.start().unwrap(), true);
    assert_eq!(materializer.start().unwrap(), false);
    assert!(materializer.is_running());

    // Two errors back off then succeed; worker stays alive and resets error streak.
    assert!(wait_until(
        || {
            let m = materializer.metrics();
            m.ticks >= 6 && m.refreshes >= 2 && m.consecutive_errors == 0
        },
        Duration::from_secs(2)
    ));
    let metrics = materializer.metrics();
    assert!(metrics.errors >= 2, "{metrics:?}");
    assert!(metrics.stale_detections >= 2, "{metrics:?}");
    assert!(metrics.last_error.is_some());
    assert!(metrics.running);
    assert!(materializer.drain(Duration::from_secs(1)));

    materializer.stop().unwrap();
    assert!(!materializer.is_running());
    let stopped = materializer.metrics();
    assert!(!stopped.running);
    let ticks_at_stop = stopped.ticks;
    thread::sleep(Duration::from_millis(15));
    assert_eq!(materializer.metrics().ticks, ticks_at_stop);
    // Idempotent stop and restartable target.
    materializer.stop().unwrap();
    assert_eq!(materializer.start().unwrap(), true);
    assert!(wait_until(
        || materializer.metrics().ticks > ticks_at_stop,
        Duration::from_secs(2)
    ));
    materializer.stop().unwrap();
    assert!(!materializer.is_running());
}

#[test]
fn materializer_concurrent_reads_writes_and_worker_stop() {
    let dir = TempDir::new("concurrent");
    let env = OsEnv::new(dir.path.clone()).unwrap();
    let mut hybrid = HybridTable::open(env, "db", "t").unwrap();
    hybrid
        .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v INT);")
        .unwrap();
    hybrid
        .execute_sql("INSERT INTO t VALUES (1, 10), (2, 20);")
        .unwrap();
    let mut policy = RefreshPolicy::manual();
    policy.auto_refresh = true;
    policy.after_changes = Some(1);
    policy.interval_ticks = Some(1);
    hybrid.set_policy(policy);
    hybrid.refresh().unwrap();
    let shared = Arc::new(Mutex::new(hybrid));

    let mut materializer = HybridMaterializer::for_table(
        Arc::clone(&shared),
        HybridWorkerConfig::new(Duration::from_millis(2), Duration::from_millis(20)),
    );
    materializer.start().unwrap();

    let writer_shared = Arc::clone(&shared);
    let writer = thread::spawn(move || {
        for id in 3..=30i64 {
            let mut table = writer_shared.lock().unwrap();
            table
                .execute_sql(&format!("INSERT INTO t VALUES ({id}, {});", id * 10))
                .unwrap();
        }
    });
    let reader_shared = Arc::clone(&shared);
    let reader = thread::spawn(move || {
        for _ in 0..40 {
            let mut table = reader_shared.lock().unwrap();
            let sql = "SELECT id, v FROM t ORDER BY id;";
            let routed = table.query_sql(sql).unwrap();
            let results = table.execute_sql(sql).unwrap();
            match &results[0] {
                axion::schema::QueryResult::Rows { rows, .. } => {
                    assert_eq!(routed.rows, *rows);
                }
                _ => panic!("expected rows"),
            }
            let _ = table.projection_status().unwrap();
            let _ = table.stats().unwrap();
        }
    });
    writer.join().unwrap();
    reader.join().unwrap();

    // Wait for at least one worker tick/refresh attempt while concurrent access ran.
    assert!(wait_until(
        || materializer.metrics().ticks > 0,
        Duration::from_secs(2)
    ));
    materializer.stop().unwrap();
    assert!(!materializer.is_running());

    let mut table = shared.lock().unwrap();
    assert_eq!(table.scan_rows().unwrap().len(), 30);
    // Synchronous refresh APIs/policies still work after the worker stops.
    table.refresh().unwrap();
    let columnar = table
        .query_sql_with_consistency("SELECT COUNT(*) FROM t;", ReadConsistency::Columnar)
        .unwrap();
    assert_eq!(columnar.rows, vec![vec![axion::Value::Int(30)]]);
    assert!(table.verify_projection().unwrap().matches);
}
