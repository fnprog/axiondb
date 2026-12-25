use axion_sql_bench::{
    render_json, render_markdown, run_benchmark, self_check, BenchConfig, EngineSelection,
    SqliteMode,
};

#[test]
fn self_check_ok() {
    self_check().unwrap();
}

#[test]
fn tiny_both_engine_comparison_verifies_checksums() {
    let cfg = BenchConfig {
        rows: 24,
        repeat: 6,
        seed: 7,
        batch_size: 4,
        engine: EngineSelection::Both,
        sqlite_mode: SqliteMode::Both,
    };
    let report = run_benchmark(&cfg).unwrap();
    assert!(
        report.verification.ok,
        "failures: {:?}",
        report.verification.failures
    );
    assert_eq!(report.results.len(), 15 * 3);
    for r in &report.results {
        assert!(r.ok, "{} {} failed", r.engine, r.workload);
        assert_eq!(r.samples_us.len() as u64, r.ops);
    }
    let json = render_json(&report);
    assert!(json.contains("\"verification\""));
    assert!(json.contains("\"samples_us\""));
    assert!(json.contains("\"rows_per_sec\""));
    let md = render_markdown(&report);
    assert!(md.contains("Verification: **OK**"));
    let names: Vec<&str> = report.results.iter().map(|r| r.workload.as_str()).collect();
    for workload in [
        "update_point",
        "delete_insert",
        "join_lookup",
        "transaction_insert",
        "wide_range",
        "wide_text_range",
        "wide_group_by",
    ] {
        assert!(names.contains(&workload), "missing {workload}");
    }
}

#[test]
fn sqlite_only_modes_run() {
    let cfg = BenchConfig {
        rows: 16,
        repeat: 4,
        seed: 11,
        batch_size: 3,
        engine: EngineSelection::Sqlite,
        sqlite_mode: SqliteMode::Prepared,
    };
    let report = run_benchmark(&cfg).unwrap();
    assert!(report.verification.ok, "{:?}", report.verification.failures);
    assert_eq!(report.results.len(), 15);
    assert!(report.results.iter().all(|r| r.engine == "sqlite-prepared"));
}

#[test]
fn axion_only_runs() {
    let cfg = BenchConfig {
        rows: 16,
        repeat: 4,
        seed: 11,
        batch_size: 3,
        engine: EngineSelection::Axion,
        sqlite_mode: SqliteMode::Prepared,
    };
    let report = run_benchmark(&cfg).unwrap();
    assert!(report.verification.ok, "{:?}", report.verification.failures);
    assert_eq!(report.results.len(), 15);
    assert!(report.results.iter().all(|r| r.engine == "axion"));
}
