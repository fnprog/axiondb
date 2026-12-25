#![cfg(feature = "compiler")]

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use axion::compiler::{compile_schema, compile_sql_ddl};
use axion::manifest::AxionManifest;
use axion::{Axion, AxionError, Value};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "axion-facade-compiler-{label}-{}-{id}",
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

const WIDGET_SCHEMA: &str = r#"
@capability(embedded)
model Widget {
    id: int @pk
    name: text @index
    qty: int @default(0)
    code: text @unique
}
"#;

#[test]
fn open_with_manifest_creates_tables_indexes_and_roundtrips() {
    let report = compile_schema(WIDGET_SCHEMA).expect("compile");
    let bytes = report.encode().expect("encode");
    let manifest = AxionManifest::decode(&bytes).expect("decode");
    assert_eq!(manifest, report.manifest);

    let dir = TempDir::new("apply");
    let mut db = Axion::open_with_manifest(&dir.path, &manifest).expect("open with manifest");
    assert_eq!(db.list_tables().unwrap(), vec!["widget".to_string()]);
    let schema = db.schema("widget").unwrap();
    assert!(schema
        .indexes
        .iter()
        .any(|idx| idx.name == "idx_widget_name" && !idx.unique));
    assert!(schema
        .indexes
        .iter()
        .any(|idx| idx.name == "__uniq_widget_code" && idx.unique));

    db.execute_sql("INSERT INTO widget (id, name, qty, code) VALUES (1, 'alpha', 5, 'A')")
        .expect("insert");
    assert_eq!(
        db.query("SELECT id, name, qty FROM widget WHERE name = 'alpha'")
            .unwrap(),
        vec![vec![
            Value::Int(1),
            Value::Text("alpha".into()),
            Value::Int(5)
        ]]
    );

    // Applying the same manifest again is idempotent.
    db.apply_manifest(&manifest).expect("idempotent apply");
    db.checkpoint().expect("checkpoint");
    db.reopen().expect("reopen");
    assert_eq!(
        db.query("SELECT code FROM widget WHERE id = 1").unwrap(),
        vec![vec![Value::Text("A".into())]]
    );
    assert_eq!(db.list_tables().unwrap(), vec!["widget".to_string()]);
}

#[test]
fn sql_ddl_manifest_roundtrips_through_facade() {
    let report = compile_sql_ddl(
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL, qty INT DEFAULT 7);\n\
         CREATE INDEX idx_items_name ON items (name);",
    )
    .expect("compile ddl");
    let manifest = AxionManifest::decode(&report.encode().unwrap()).unwrap();
    let mut db = Axion::open_memory_with_manifest(42, &manifest).expect("open memory");
    db.execute_sql("INSERT INTO items (id, name) VALUES (1, 'bolt')")
        .unwrap();
    assert_eq!(
        db.query("SELECT id, name, qty FROM items ORDER BY id")
            .unwrap(),
        vec![vec![
            Value::Int(1),
            Value::Text("bolt".into()),
            Value::Int(7)
        ]]
    );
}

#[test]
fn manifest_capability_and_profile_mismatches_fail_closed() {
    let mut manifest = compile_schema(WIDGET_SCHEMA).unwrap().manifest;
    manifest.capabilities.insert("search".to_string());
    let dir = TempDir::new("cap");
    let err = match Axion::open_with_manifest(&dir.path, &manifest) {
        Ok(_) => panic!("capability mismatch must fail closed"),
        Err(err) => err,
    };
    match err {
        AxionError::UnsupportedCapability {
            ref capability,
            feature_gate: Some("search"),
        } => assert_eq!(capability, "search"),
        AxionError::CapabilityNotEnabled(ref capability) => assert_eq!(capability, "search"),
        other => panic!("expected capability mismatch, got {other:?}"),
    }

    // Applying a manifest requiring an unknown/uncompiled capability must not
    // mutate an existing handle.
    let dir = TempDir::new("cap-apply");
    let mut db = Axion::open(&dir.path).unwrap();
    let mut unknown = compile_schema(WIDGET_SCHEMA).unwrap().manifest;
    unknown.capabilities.insert("future-capability".to_string());
    assert!(matches!(
        db.apply_manifest(&unknown),
        Err(AxionError::UnknownCapability(ref cap)) if cap == "future-capability"
    ));
    assert!(db.list_tables().unwrap().is_empty());
    assert!(matches!(
        db.validate_manifest(&unknown),
        Err(AxionError::UnknownCapability(_))
    ));
}

#[test]
fn malformed_and_incompatible_manifests_fail_closed() {
    assert!(AxionManifest::decode(b"not a manifest").is_err());
    let mut valid = compile_schema(WIDGET_SCHEMA).unwrap().manifest;
    valid.tables.get_mut("widget").unwrap().schema.name = "other".to_string();
    assert!(valid.validate().is_err());

    let dir = TempDir::new("mismatch");
    let first = compile_schema(WIDGET_SCHEMA).unwrap().manifest;
    let mut db = Axion::open_with_manifest(&dir.path, &first).unwrap();
    db.execute_sql("INSERT INTO widget (id, name, qty, code) VALUES (1, 'keep', 1, 'K')")
        .unwrap();
    let other = compile_schema("model Widget {\n id: int @pk\n other: text\n}")
        .unwrap()
        .manifest;
    assert!(matches!(
        db.apply_manifest(&other),
        Err(AxionError::Compiler(_))
    ));
    // Existing compatible data remains queryable after the rejected apply.
    assert_eq!(
        db.query("SELECT name FROM widget WHERE id = 1").unwrap(),
        vec![vec![Value::Text("keep".into())]]
    );
}

#[cfg(feature = "search")]
#[test]
fn profile_enables_manifest_capabilities() {
    let mut manifest = compile_schema(WIDGET_SCHEMA).unwrap().manifest;
    manifest.capabilities.insert("search".to_string());
    let dir = TempDir::new("search-profile");
    let mut db = axion::Axion::open_with_profile(&dir.path, "search").unwrap();
    db.apply_manifest(&manifest)
        .expect("search profile enables search");
    assert_eq!(db.list_tables().unwrap(), vec!["widget".to_string()]);
}

#[cfg(feature = "graph")]
#[test]
fn graph_annotation_builds_manifest_descriptor_and_facade_profile() {
    let report = compile_schema(
        "@capability(embedded)\n\
         @graph(name = \"social\", snapshot = \"graph.snap\", nodes = [Person, Company], edges = [KNOWS, WORKS_AT])\n\
         model Person {\n    id: int @pk\n    name: text\n}\n",
    )
    .expect("compile graph schema");
    assert!(report.manifest.capabilities.contains("graph"));
    let descriptors = report.manifest.graph_descriptors().unwrap();
    assert_eq!(descriptors.len(), 1);
    assert_eq!(descriptors[0].name, "social");
    assert_eq!(descriptors[0].snapshot_path, "graph.snap");
    assert_eq!(
        descriptors[0].node_labels,
        vec!["Company".to_string(), "Person".to_string()]
    );
    assert_eq!(
        descriptors[0].edge_labels,
        vec!["KNOWS".to_string(), "WORKS_AT".to_string()]
    );

    let bytes = report.encode().unwrap();
    let manifest = AxionManifest::decode(&bytes).unwrap();
    assert_eq!(manifest.graph_descriptors().unwrap(), descriptors);
    assert_eq!(manifest, report.manifest);

    // Default embedded open_with_manifest rejects graph capability; a graph
    // profile handle applies the manifest successfully.
    let dir = TempDir::new("graph-manifest");
    assert!(matches!(
        Axion::open_with_manifest(&dir.path, &manifest),
        Err(AxionError::CapabilityNotEnabled(ref cap)) if cap == "graph"
    ));
    let dir2 = TempDir::new("graph-manifest-ok");
    let mut db = Axion::open_with_profile(&dir2.path, "graph").unwrap();
    db.apply_manifest(&manifest).expect("apply graph manifest");
    assert_eq!(db.list_tables().unwrap(), vec!["person".to_string()]);
}

#[cfg(all(feature = "hybrid", feature = "compiler"))]
#[test]
fn hybrid_manifest_layout_hint_materializes_projection() {
    let report = compile_schema(
        "@capability(embedded)\n\
         @capability(hybrid)\n\
         model Item {\n\
            @layout(hybrid)\n\
            id: int @pk\n\
            qty: int @default(0)\n\
         }\n",
    )
    .expect("compile hybrid schema");
    assert_eq!(
        report.manifest.tables["item"].layout,
        axion::manifest::TableLayout::Hybrid
    );
    let manifest = report.manifest;
    let dir = TempDir::new("hybrid-layout");
    let mut db = Axion::open_with_manifest(&dir.path, &manifest).expect("open hybrid manifest");
    assert_eq!(db.profile().source(), "hybrid");
    let stats = db.hybrid_stats("item").expect("hybrid stats");
    assert!(matches!(
        stats.projection,
        axion::hybrid::ProjectionStatus::Fresh { row_count: 0, .. }
    ));
    db.execute_sql("INSERT INTO item (id, qty) VALUES (1, 10), (2, 20)")
        .unwrap();
    // Projection is now stale; normal SQL falls back to Row until refreshed.
    let stale = db.query_routed("SELECT id, qty FROM item ORDER BY id").unwrap();
    assert_eq!(stale.path, axion::ReadPath::Row);
    assert_eq!(stale.reason, axion::RouteReason::ProjectionStale);
    db.refresh_hybrid("item").unwrap();
    let warm = db.query_routed("SELECT id, qty FROM item ORDER BY id").unwrap();
    assert_eq!(warm.path, axion::ReadPath::Columnar);
    assert_eq!(
        warm.rows,
        vec![
            vec![Value::Int(1), Value::Int(10)],
            vec![Value::Int(2), Value::Int(20)],
        ]
    );
}

#[cfg(feature = "compiler")]
#[test]
fn facade_sql_collects_workload_stats_and_plan() {
    use axion::compiler::{ManifestChange, Recommendation};

    let manifest = compile_schema(
        "@capability(embedded)\nmodel Events {\n id: int @pk\n name: text\n value: int\n}\n",
    )
    .unwrap()
    .manifest;
    let mut db = Axion::open_memory_with_manifest(42, &manifest).unwrap();
    db.execute_sql("INSERT INTO events (id, name, value) VALUES (1, 'a', 5), (2, 'b', 6)")
        .unwrap();
    db.execute_sql("SELECT id, name FROM events WHERE name = 'a'")
        .unwrap();
    let stats = db.advisor_stats();
    assert_eq!(stats.writes["events"], 1);
    assert_eq!(stats.table_scans["events"], 1);
    assert_eq!(stats.filters["events"]["name"], 1);
    assert_eq!(stats.column_reads["events"]["id"], 1);
    assert_eq!(stats.column_reads["events"]["name"], 1);
    assert_eq!(db.advisor_history().len(), 2);
    assert!(db.advisor_history()[0].sql.contains("INSERT INTO events"));
    assert_eq!(db.advisor_history_capacity(), 256);

    // Failed SQL is not added to workload history/stats.
    assert!(db.execute_sql("SELECT * FROM missing_table").is_err());
    assert_eq!(db.advisor_history().len(), 2);

    let mut extra = axion::compiler::WorkloadStats::default();
    extra
        .filters
        .entry("events".into())
        .or_default()
        .insert("name".into(), 500);
    db.advisor_record_stats(&extra).unwrap();
    let plan = db.advisor_plan().unwrap();
    assert_eq!(plan.len(), 1);
    assert!(matches!(plan[0].change, ManifestChange::AddIndex(_)));
    assert_eq!(db.advisor_status().stats.filters["events"]["name"], 501);

    // Explicit SQL analysis is persisted without executing the statement.
    db.advisor_record_sql("DELETE FROM events WHERE id = 99")
        .unwrap();
    assert_eq!(db.advisor_stats().deletes["events"], 1);
    assert_eq!(db.advisor_history().len(), 3);

    // Manual recommendation validation fails closed.
    let bad = Recommendation {
        table: "missing".into(),
        change: ManifestChange::SetLayout(axion::manifest::TableLayout::Columnar),
        reason: "test".into(),
    };
    assert!(db.advisor_create_job(bad, 1).is_err());

    // Facade query history is a bounded deterministic ring.
    for _ in 0..300 {
        db.advisor_record_sql("SELECT 1").unwrap();
    }
    assert_eq!(db.advisor_history().len(), 256);
    assert_eq!(db.advisor_history_capacity(), 256);
}

#[cfg(feature = "compiler")]
#[test]
fn advisor_job_lifecycle_persists_and_resumes_after_restart() {
    use axion::compiler::{AdvisorJobState, ManifestChange};

    let manifest = compile_schema(
        "@capability(embedded)\nmodel Events {\n id: int @pk\n name: text\n value: int\n}\n",
    )
    .unwrap()
    .manifest;
    let dir = TempDir::new("advisor-lifecycle");
    let mut db = Axion::open_with_manifest(&dir.path, &manifest).unwrap();
    db.execute_sql(
        "INSERT INTO events (id, name, value) VALUES \
         (1, 'a', 1), (2, 'b', 2), (3, 'c', 3), (4, 'd', 4), (5, 'e', 5)",
    )
    .unwrap();
    let mut stats = axion::compiler::WorkloadStats::default();
    stats
        .filters
        .entry("events".into())
        .or_default()
        .insert("name".into(), 500);
    db.advisor_record_stats(&stats).unwrap();
    let jobs = db.advisor_apply(2).unwrap();
    assert_eq!(jobs.len(), 1);
    let job = &jobs[0];
    assert_eq!(job.state, AdvisorJobState::Pending);
    assert_eq!(job.total_units, 5);
    assert_eq!(job.chunk_units, 2);

    let started = db.advisor_step(job.id).unwrap();
    assert_eq!(started.state, AdvisorJobState::Building);
    let progress = db.advisor_step(job.id).unwrap();
    assert_eq!(progress.completed_units, 2);
    assert_eq!(progress.state, AdvisorJobState::Building);
    db.checkpoint().unwrap();
    drop(db);

    // Reopen: persisted query stats, active manifest, and in-progress job survive.
    let mut db = Axion::open(&dir.path).unwrap();
    let status = db.advisor_status();
    assert_eq!(status.stats.filters["events"]["name"], 500);
    assert_eq!(status.jobs.len(), 1);
    let resumed = db.advisor_job(job.id).unwrap();
    assert_eq!(resumed.state, AdvisorJobState::Building);
    assert_eq!(resumed.completed_units, 2);
    assert_eq!(db.advisor_manifest().unwrap(), manifest);

    // Finish validation and activation, then simulate a crash while activating.
    let activating = db.advisor_run(job.id, 3).unwrap();
    assert_eq!(activating.state, AdvisorJobState::Activating);
    drop(db);
    let mut db = Axion::open(&dir.path).unwrap();
    let active = db.advisor_run(job.id, 10).unwrap();
    assert_eq!(active.state, AdvisorJobState::Active);
    assert!(active.applied_fingerprint.is_some());
    assert!(db
        .schema("events")
        .unwrap()
        .indexes
        .iter()
        .any(|idx| idx.name == "adv_idx_events_name"));
    let active_manifest = db.advisor_manifest().unwrap();
    let entry = active_manifest.tables.get("events").unwrap();
    assert!(matches!(
        entry.indexes.as_slice(),
        [idx] if idx.name == "adv_idx_events_name"
    ));
    assert!(entry
        .schema
        .indexes
        .iter()
        .any(|idx| idx.name == "adv_idx_events_name"));
    // Stepping a finished job is idempotent; duplicate active recommendations fail.
    assert_eq!(db.advisor_step(job.id).unwrap().state, AdvisorJobState::Active);
    let duplicate = axion::compiler::Recommendation {
        table: "events".into(),
        change: ManifestChange::AddIndex(axion::manifest::IndexDescriptor {
            name: "adv_idx_events_name".into(),
            kind: axion::manifest::IndexKind::Btree,
            columns: vec!["name".into()],
            unique: false,
            parameters: Default::default(),
        }),
        reason: "duplicate".into(),
    };
    assert!(db.advisor_create_job(duplicate, 2).is_err());
    assert!(db
        .advisor_audit()
        .iter()
        .any(|event| event.event == "activated"));
}

#[cfg(feature = "compiler")]
#[test]
fn advisor_cancel_cleans_up_and_rolls_back_active_changes() {
    use axion::compiler::{AdvisorJobState, ManifestChange, Recommendation};
    use axion::manifest::{IndexDescriptor, IndexKind, TableLayout};

    let manifest = compile_schema(
        "@capability(embedded)\nmodel Events {\n id: int @pk\n name: text\n value: int\n}\n",
    )
    .unwrap()
    .manifest;
    let mut db = Axion::open_memory_with_manifest(7, &manifest).unwrap();
    db.execute_sql("INSERT INTO events (id, name, value) VALUES (1, 'keep', 9)")
        .unwrap();

    // Pre-activation cancel.
    let layout_job = db
        .advisor_create_job(
            Recommendation {
                table: "events".into(),
                change: ManifestChange::SetLayout(TableLayout::Columnar),
                reason: "test layout".into(),
            },
            2,
        )
        .unwrap();
    let building = db.advisor_step(layout_job.id).unwrap();
    assert_eq!(building.state, AdvisorJobState::Building);
    let cancelled = db.advisor_cancel(layout_job.id).unwrap();
    assert_eq!(cancelled.state, AdvisorJobState::Cancelled);
    assert!(cancelled
        .audit
        .iter()
        .any(|event| event.event == "cleanup"));
    assert_eq!(db.advisor_manifest().unwrap(), manifest);
    assert!(db.advisor_cancel(layout_job.id).is_err());

    // Active index activation then rollback.
    let index_job = db
        .advisor_create_job(
            Recommendation {
                table: "events".into(),
                change: ManifestChange::AddIndex(IndexDescriptor {
                    name: "idx_events_name".into(),
                    kind: IndexKind::Btree,
                    columns: vec!["name".into()],
                    unique: false,
                    parameters: Default::default(),
                }),
                reason: "test index".into(),
            },
            2,
        )
        .unwrap();
    let active = db.advisor_run(index_job.id, 100).unwrap();
    assert_eq!(active.state, AdvisorJobState::Active);
    assert!(db
        .schema("events")
        .unwrap()
        .indexes
        .iter()
        .any(|idx| idx.name == "idx_events_name"));
    let rolled_back = db.advisor_cancel(index_job.id).unwrap();
    assert_eq!(rolled_back.state, AdvisorJobState::RolledBack);
    assert!(!db
        .schema("events")
        .unwrap()
        .indexes
        .iter()
        .any(|idx| idx.name == "idx_events_name"));
    assert!(db
        .advisor_manifest()
        .unwrap()
        .tables
        .get("events")
        .unwrap()
        .indexes
        .is_empty());
    assert_eq!(
        db.query("SELECT name FROM events WHERE id = 1").unwrap(),
        vec![vec![Value::Text("keep".into())]]
    );
    assert!(db.advisor_cancel(index_job.id).is_err());

    // Validation failure happens before activation and cleans up.
    let failing = db
        .advisor_create_job(
            Recommendation {
                table: "events".into(),
                change: ManifestChange::AddProjection(
                    axion::manifest::ProjectionDescriptor {
                        name: "adv_proj_events".into(),
                        columns: vec!["id".into(), "name".into()],
                        layout: TableLayout::Columnar,
                        materialized: true,
                        filter: None,
                    },
                ),
                reason: "test projection".into(),
            },
            1,
        )
        .unwrap();
    db.execute_sql("ALTER TABLE events DROP COLUMN name").unwrap();
    let failed = db.advisor_run(failing.id, 100).unwrap();
    assert_eq!(failed.state, AdvisorJobState::Failed);
    assert!(failed.error.is_some());
    assert!(failed
        .audit
        .iter()
        .any(|event| event.event == "cleanup"));
    // Rolled-back/failed manifest is unchanged by the failed activation.
    assert_eq!(db.advisor_manifest().unwrap(), manifest);
}

#[cfg(all(feature = "hybrid", feature = "compiler"))]
#[test]
fn advisor_layout_job_materializes_and_cancel_clears_hybrid_projection() {
    use axion::compiler::{AdvisorJobState, ManifestChange, Recommendation};
    use axion::hybrid::ProjectionStatus;

    let manifest = compile_schema(
        "@capability(embedded)\n@capability(hybrid)\n\
         model Events {\n id: int @pk\n name: text\n value: int\n}\n",
    )
    .unwrap()
    .manifest;
    let dir = TempDir::new("advisor-hybrid-layout");
    let mut db = Axion::open_with_profile(&dir.path, "hybrid").unwrap();
    db.apply_manifest(&manifest).unwrap();
    db.execute_sql("INSERT INTO events (id, name, value) VALUES (1, 'a', 1), (2, 'b', 2)")
        .unwrap();
    let job = db
        .advisor_create_job(
            Recommendation {
                table: "events".into(),
                change: ManifestChange::SetLayout(axion::manifest::TableLayout::Hybrid),
                reason: "read-heavy test".into(),
            },
            1,
        )
        .unwrap();
    let active = db.advisor_run(job.id, 100).unwrap();
    assert_eq!(active.state, AdvisorJobState::Active);
    assert!(matches!(
        db.hybrid_stats("events").unwrap().projection,
        ProjectionStatus::Fresh { row_count: 2, .. }
    ));
    let rolled_back = db.advisor_cancel(job.id).unwrap();
    assert_eq!(rolled_back.state, AdvisorJobState::RolledBack);
    assert!(matches!(
        db.hybrid_stats("events").unwrap().projection,
        ProjectionStatus::Missing
    ));
    assert_eq!(
        db.advisor_manifest()
            .unwrap()
            .tables
            .get("events")
            .unwrap()
            .layout,
        axion::manifest::TableLayout::Row
    );
}
