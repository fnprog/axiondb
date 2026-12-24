use axion_loadtest::{run_loadtest, LoadConfig, Workload};

fn embedded_config(workload: Workload, clients: usize, ops: u64) -> LoadConfig {
    LoadConfig {
        workload,
        clients,
        ops_per_client: Some(ops),
        rows_prewarm: 40,
        seed: 42,
        ..LoadConfig::default()
    }
}

#[test]
fn embedded_mixed_with_transactions_two_clients_zero_errors() {
    let cfg = LoadConfig {
        clients: 2,
        ops_per_client: Some(50),
        warmup_ops: 5,
        rows_prewarm: 60,
        read_pct: 50,
        seed: 42,
        password: Some("loadtest-password".to_string()),
        user: "loadtester".to_string(),
        ..LoadConfig::default()
    };
    let report = run_loadtest(&cfg).expect("embedded mixed run should start and finish");
    assert!(
        report.ok,
        "report not ok: {}",
        axion_loadtest::format_human_summary(&report)
    );
    assert_eq!(report.total_ops, 100);
    assert_eq!(report.successful_ops, 100);
    assert_eq!(report.failed_ops, 0);
    assert_eq!(report.warmup_attempts, 10);
    assert_eq!(report.warmup_errors, 0);
    assert_eq!(report.transport_errors, 0);
    assert_eq!(report.errors_total, 0);
    assert!(report.errors_by_sqlstate.is_empty());
    assert!(report.failed_ops_by_sqlstate.is_empty());
    assert!(report.invariants.invariants_ok);
    assert!(report.invariants.row_count_ok);
    assert!(report.invariants.sum_id_ok);
    assert!(report.invariants.sum_val_ok);
    assert_eq!(
        report.invariants.expected_rows,
        report.invariants.actual_rows
    );
    assert_eq!(
        report.invariants.expected_sum_id,
        report.invariants.actual_sum_id
    );
    assert_eq!(
        report.invariants.expected_sum_val,
        report.invariants.actual_sum_val
    );

    let txn = report
        .ops
        .iter()
        .find(|op| op.op == "transaction")
        .expect("mixed workload must exercise transactions");
    assert!(txn.successes > 0);
    assert_eq!(txn.failures, 0);
    for op in &report.ops {
        assert_eq!(op.latency.count, op.attempts);
        assert_eq!(op.successes + op.failures, op.attempts);
        assert!(op.latency.p50_ns <= op.latency.p95_ns);
        assert!(op.latency.p95_ns <= op.latency.p99_ns);
        assert!(op.latency.p99_ns <= op.latency.p99_9_ns);
        assert!(op.latency.p99_9_ns <= op.latency.max_ns);
    }
    // Stable report order: ops sorted by name, JSON parseable shape with ok true.
    let names: Vec<&str> = report.ops.iter().map(|o| o.op.as_str()).collect();
    let mut sorted = names.clone();
    sorted.sort_unstable();
    assert_eq!(names, sorted);
    let json = axion_loadtest::format_report_json(&report);
    assert!(json.contains("\"ok\": true"));
    assert!(json.contains("\"invariants_ok\": true"));
}

#[test]
fn embedded_transaction_contention_preserves_invariants() {
    let mut cfg = embedded_config(Workload::TransactionContention, 2, 10);
    cfg.rows_prewarm = 4;
    cfg.seed = 7;
    let report = run_loadtest(&cfg).expect("contention run should start and finish");
    assert!(
        report.ok,
        "report not ok: {}",
        axion_loadtest::format_human_summary(&report)
    );
    assert_eq!(report.total_ops, 20);
    assert_eq!(report.successful_ops, 20);
    assert_eq!(report.failed_ops, 0);
    assert_eq!(report.transport_errors, 0);
    assert!(report.failed_ops_by_sqlstate.is_empty());
    assert!(report.invariants.invariants_ok);
    assert_eq!(report.invariants.expected_rows, 4);
    assert_eq!(report.invariants.actual_rows, 4);
    assert_eq!(report.invariants.expected_sum_id, 10);
    assert_eq!(report.invariants.actual_sum_id, 10);
    let retried = report
        .retried_conflicts_by_sqlstate
        .get("40001")
        .copied()
        .unwrap_or(0);
    for code in report.errors_by_sqlstate.keys() {
        assert_eq!(code, "40001", "unexpected SQLSTATE {code}");
    }
    assert_eq!(report.errors_total, retried);
    assert_eq!(report.ops.len(), 1);
    assert_eq!(report.ops[0].op, "contention_txn");
    assert_eq!(report.ops[0].successes, 20);
}

#[test]
fn embedded_single_client_smoke_all_other_workloads() {
    for (workload, expected_ops) in [
        (Workload::InsertOnly, vec!["insert"]),
        (
            Workload::ReadOnly,
            vec!["aggregate", "point_select", "range_select"],
        ),
        (Workload::Aggregate, vec!["aggregate"]),
    ] {
        let cfg = embedded_config(workload, 1, 6);
        let report = run_loadtest(&cfg).expect("embedded smoke workload should run");
        assert!(
            report.ok,
            "workload {} failed: {}",
            workload.as_str(),
            axion_loadtest::format_human_summary(&report)
        );
        assert_eq!(report.total_ops, 6);
        assert_eq!(report.successful_ops, 6);
        assert_eq!(report.failed_ops, 0);
        assert_eq!(report.errors_total, 0);
        assert!(report.invariants.invariants_ok);
        let names: Vec<&str> = report.ops.iter().map(|o| o.op.as_str()).collect();
        assert_eq!(names, expected_ops, "workload {}", workload.as_str());
    }
}
