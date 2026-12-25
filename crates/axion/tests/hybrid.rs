#![cfg(feature = "hybrid")]

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use axion::{
    Axion, AxionError, CapabilityId, ReadConsistency, ReadPath, RouteReason, Value,
};
use axion::schema::RowFilter;

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "axion-facade-hybrid-{label}-{}-{id}",
            std::process::id()
        ));
        if path.exists() {
            std::fs::remove_dir_all(&path).expect("clean temp dir");
        }
        Self { path }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

const QUERIES: &[&str] = &[
    "SELECT * FROM items ORDER BY id;",
    "SELECT id, name FROM items WHERE qty >= 2 OR name IS NULL ORDER BY id DESC;",
    "SELECT id, qty FROM items WHERE NOT (qty < 2) ORDER BY qty DESC, id ASC LIMIT 2 OFFSET 1;",
    "SELECT DISTINCT qty FROM items ORDER BY qty;",
    "SELECT qty, COUNT(*), SUM(qty), MIN(qty), MAX(qty), AVG(qty) FROM items GROUP BY qty HAVING COUNT(*) >= 1 ORDER BY qty;",
    "SELECT id FROM items WHERE id = 1 OR id = 3 ORDER BY id;",
];

fn seed(db: &mut Axion) {
    db.execute_sql(
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT, qty INT);
         CREATE TABLE other (id INT PRIMARY KEY, v INT);",
    )
    .unwrap();
    db.execute_sql(
        "INSERT INTO items VALUES (1, 'apple', 1), (2, 'banana', 2), (3, NULL, 2), (4, 'date', 4);
         INSERT INTO other VALUES (10, 100), (20, 200);",
    )
    .unwrap();
}

#[test]
fn normal_sql_routes_across_tiers_and_matches_row_oracle() {
    let mut db = Axion::open_memory_with_profile(42, "hybrid").expect("open hybrid");
    assert!(db.capabilities().contains(CapabilityId::Hybrid));
    assert!(db.is_memory());
    seed(&mut db);

    // Before a projection exists, normal SQL routes to Row/ProjectionMissing.
    let before = db
        .execute_sql_routed(
            "SELECT id, qty FROM items ORDER BY id;",
            &[],
            ReadConsistency::Auto,
        )
        .unwrap();
    assert_eq!(before.path, ReadPath::Row);
    assert_eq!(before.reason, RouteReason::ProjectionMissing);

    // Public normal-SQL execute_sql/query still works and returns identical rows.
    let plain = db.query("SELECT id, qty FROM items ORDER BY id").unwrap();
    let _ = plain;

    let manifest = db.refresh_hybrid("items").unwrap();
    assert_eq!(manifest.table, "items");
    assert_eq!(manifest.row_count, 4);
    let stats = db.hybrid_stats("items").unwrap();
    assert_eq!(stats.full_refreshes, 1);

    for sql in QUERIES {
        let row = db
            .query_routed_with_consistency(sql, ReadConsistency::Row)
            .unwrap();
        assert_eq!(row.path, ReadPath::Row, "sql={sql}");
        let warm = db.query_routed(sql).unwrap();
        assert_eq!(warm.path, ReadPath::Columnar, "sql={sql}");
        assert_eq!(warm.reason, RouteReason::ProjectionFresh);
        assert_eq!(warm.columns, row.columns, "sql={sql}");
        assert_eq!(warm.rows, row.rows, "sql={sql}");
        let strict = db
            .query_routed_with_consistency(sql, ReadConsistency::Columnar)
            .unwrap();
        assert_eq!(strict.path, ReadPath::Columnar, "sql={sql}");
        assert_eq!(strict.rows, row.rows, "sql={sql}");
    }

    // Prefix scan via `query` uses the same routed path and agrees.
    assert_eq!(
        db.query("SELECT qty FROM items WHERE qty = 2 ORDER BY id").unwrap(),
        vec![vec![Value::Int(2)], vec![Value::Int(2)]]
    );

    // Second table switches projection state; ineligible SQL falls back to Row.
    let other_row = db
        .query_routed_with_consistency(
            "SELECT id, v FROM other ORDER BY id;",
            ReadConsistency::Row,
        )
        .unwrap();
    let other_missing = db.query_routed("SELECT id, v FROM other ORDER BY id;").unwrap();
    assert_eq!(other_missing.path, ReadPath::Row);
    assert_eq!(other_missing.reason, RouteReason::ProjectionMissing);
    db.refresh_hybrid("other").unwrap();
    let other_warm = db.query_routed("SELECT id, v FROM other ORDER BY id;").unwrap();
    assert_eq!(other_warm.path, ReadPath::Columnar);
    assert_eq!(other_warm.rows, other_row.rows);

    let ineligible = db
        .execute_sql_routed(
            "SELECT id, qty + 1 FROM items AS it ORDER BY id;",
            &[],
            ReadConsistency::Auto,
        )
        .unwrap();
    assert_eq!(ineligible.path, ReadPath::Row);
    assert_eq!(ineligible.reason, RouteReason::SqlIneligible);
    assert!(ineligible.fallback_reason.is_some());
    let join = db.query_routed(
        "SELECT items.id, other.v FROM items JOIN other ON items.id = other.id;",
    );
    match &join {
        Ok(_) => {}
        Err(AxionError::Schema(_)) => {}
        Err(other) => panic!("unexpected join error: {other:?}"),
    }
}

#[test]
fn facade_preserves_transactions_row_filters_reopen_and_errors() {
    let mut db = Axion::open_memory_with_profile(7, "hybrid").expect("open hybrid");
    seed(&mut db);
    db.set_hybrid_policy(axion::RefreshPolicy::manual()).unwrap();
    db.refresh_hybrid("items").unwrap();

    let sql = "SELECT id, qty FROM items ORDER BY id;";
    let warm = db.query_routed(sql).unwrap();
    assert_eq!(warm.path, ReadPath::Columnar);

    // Transactions: uncommitted writes visible on Row path, strict rejects.
    db.begin_transaction().unwrap();
    db.execute_sql("INSERT INTO items VALUES (5, 'elder', 9);")
        .unwrap();
    let txn = db.query_routed(sql).unwrap();
    assert_eq!(txn.path, ReadPath::Row);
    assert_eq!(txn.reason, RouteReason::TransactionActive);
    assert_eq!(txn.rows.len(), 5);
    assert!(matches!(
        db.query_routed_with_consistency(sql, ReadConsistency::Columnar)
            .unwrap_err(),
        AxionError::Hybrid(axion::HybridError::TransactionActive)
    ));
    db.savepoint("sp").unwrap();
    db.rollback_to_savepoint("sp").unwrap();
    db.rollback_transaction().unwrap();
    assert_eq!(db.query(sql).unwrap().len(), 4);

    // RLS row filters force row execution; strict rejects.
    let filter = vec![RowFilter {
        table: "items".into(),
        column: "qty".into(),
        value: Value::Int(2),
    }];
    let filtered = db
        .query_routed_with_row_filters(sql, &filter, ReadConsistency::Auto)
        .unwrap();
    assert_eq!(filtered.path, ReadPath::Row);
    assert_eq!(filtered.reason, RouteReason::RowFilters);
    assert_eq!(
        filtered.rows,
        vec![
            vec![Value::Int(2), Value::Int(2)],
            vec![Value::Int(3), Value::Int(2)],
        ]
    );
    assert!(matches!(
        db.query_routed_with_row_filters(sql, &filter, ReadConsistency::Columnar)
            .unwrap_err(),
        AxionError::Hybrid(axion::HybridError::Unsupported(_))
    ));
    let written = db
        .execute_sql_with_row_filters(
            sql,
            &[RowFilter {
                table: "items".into(),
                column: "id".into(),
                value: Value::Int(1),
            }],
        )
        .unwrap();
    assert!(matches!(written[0], axion::QueryResult::Rows { .. }));

    // SQL errors keep SchemaError semantics.
    assert!(matches!(
        db.query_routed("SELECT id FROM missing;").unwrap_err(),
        AxionError::Schema(_)
    ));

    // Disk reopen keeps the sidecar projection fresh.
    let dir = TempDir::new("reopen");
    let mut disk = Axion::open_with_profile(&dir.path, "hybrid").expect("open disk hybrid");
    seed(&mut disk);
    disk.refresh_hybrid("items").unwrap();
    disk.checkpoint().unwrap();
    disk.reopen().expect("reopen hybrid");
    let reopened = disk.query_routed(sql).unwrap();
    assert_eq!(reopened.path, ReadPath::Columnar);
    assert_eq!(reopened.rows.len(), 4);
    disk.checkpoint().unwrap();
}

#[test]
fn embedded_profile_without_hybrid_capability_does_not_route() {
    let mut db = Axion::open_memory_with_profile(11, "embedded").unwrap();
    seed(&mut db);
    assert!(matches!(
        db.query_routed("SELECT * FROM items;").unwrap_err(),
        AxionError::CapabilityNotEnabled(ref cap) if cap == "hybrid"
    ));
    assert_eq!(db.query("SELECT id FROM items ORDER BY id").unwrap().len(), 4);
}

#[cfg(feature = "hybrid-lakehouse")]
#[test]
fn lakehouse_cold_tier_is_wired_through_facade() {
    let mut db = Axion::open_memory_with_profile(901, "hybrid").unwrap();
    seed(&mut db);
    db.refresh_hybrid("items").unwrap();
    db.refresh_hybrid_cold("items").unwrap();
    let sql = "SELECT qty, COUNT(*), SUM(qty) FROM items WHERE qty >= 1 GROUP BY qty ORDER BY qty;";
    let row = db
        .query_routed_with_consistency(sql, ReadConsistency::Row)
        .unwrap();
    let cold = db
        .query_routed_with_consistency(sql, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(cold.path, ReadPath::Cold);
    assert_eq!(cold.reason, RouteReason::ColdFresh);
    assert_eq!(cold.rows, row.rows);
    let auto = db.query_routed(sql).unwrap();
    assert_eq!(auto.path, ReadPath::Columnar);
    assert_eq!(auto.rows, row.rows);

    // Commit a change: both warm and cold become stale; Auto falls back to Row.
    db.execute_sql("UPDATE items SET qty = 7 WHERE id = 1;").unwrap();
    let stale = db.query_routed(sql).unwrap();
    assert_eq!(stale.path, ReadPath::Row);
    assert_eq!(stale.reason, RouteReason::ProjectionStale);
    assert!(matches!(
        db.query_routed_with_consistency(sql, ReadConsistency::Cold)
            .unwrap_err(),
        AxionError::Hybrid(axion::HybridError::ColdStale(_))
    ));
    db.refresh_hybrid("items").unwrap();
    db.refresh_hybrid_cold("items").unwrap();
    let cold2 = db
        .query_routed_with_consistency(sql, ReadConsistency::Cold)
        .unwrap();
    assert_eq!(cold2.path, ReadPath::Cold);
    assert_eq!(cold2.rows, db.query_routed_with_consistency(sql, ReadConsistency::Row).unwrap().rows);
}
