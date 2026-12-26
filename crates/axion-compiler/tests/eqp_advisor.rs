use axion_compiler::{WorkloadStats, WorkloadTracker};
use axion_schema::OptimizationReport;
use std::collections::BTreeMap;

#[test]
fn advisor_consumes_structured_eqp_json() {
    let report = OptimizationReport {
        applied_rules: vec!["predicate_pushdown".to_string()],
        simplified_predicates: 2,
        pushed_predicates: 1,
        residual_predicates: 1,
        always_false: false,
        join_order: None,
        required_columns: BTreeMap::from([(
            "orders".to_string(),
            vec!["user_id".to_string(), "amount".to_string()],
        )]),
    };
    let json = axion_schema::eqp_json(
        "select",
        "IndexScan(orders_user_idx)",
        Some("orders"),
        None,
        None,
        Some(&report),
    );
    let mut stats = WorkloadStats::default();
    stats.record_eqp_json(&json).unwrap();
    assert_eq!(stats.table_scans.get("orders"), Some(&1));
    let cols = stats.column_reads.get("orders").unwrap();
    assert_eq!(cols.get("user_id"), Some(&1));
    assert_eq!(cols.get("amount"), Some(&1));

    let mut tracker = WorkloadTracker::default();
    tracker.record_eqp_json(&json).unwrap();
    assert_eq!(tracker.stats.table_scans.get("orders"), Some(&1));
    assert!(tracker.record_eqp_json("{\"bad\":true}").is_err());
}
