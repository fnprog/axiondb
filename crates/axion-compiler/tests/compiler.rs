use std::collections::{BTreeMap, BTreeSet};

use axion_compiler::{
    apply_manifest, apply_recommendations, compile_manifest, compile_schema, compile_sql_ddl,
    suggest, CompileError, ManifestChange, WorkloadStats,
};
use axion_hal::{FaultConfig, SimEnv};
use axion_manifest::{
    AxionManifest, IndexKind, PolicyKind, ReadConsistency, ReplicationMode, TableLayout, TierKind,
};
use axion_schema::{ColumnType, TableEngine, TextCollation, Value};

const ANNOTATED_SCHEMA: &str = r#"
// Compiler exercise schema.
@schema_version(7)
@capability(embedded)
@capability(search)
@extension("generator", "axion-compiler-test")

model Widget {
    @layout(hybrid)
    @index(name = "widget_title_fts", kind = fulltext, columns = [title], tokenizer = unicode)
    @projection(name = "widget_analytics", columns = [id, title, price], layout = columnar, materialized = true, filter = "id > 0")
    @policy(name = "tenant_rls", kind = rls, expression = "tenant_id = current_tenant()")
    @policy(name = "merge_lww", kind = conflict, expression = "lww")
    @replication(mode = sync, factor = 3, read_consistency = follower_read)
    @tiering(hot = hot, warm = warm, cold = cold)
    @retention(max_rows = 1000, max_age_secs = 86400, erase_on_delete = true)
    @extension("owner", "analytics")
    id: int @pk
    tenant_id: int @default(0)
    title: text
    summary: text @fulltext
    price: float @default(1.5) @index
    active: bool @default(true)
    code: text @unique
    data: blob @default(x'0102')
    birth: date @default('2026-01-02')
    seen: timestamp? @default('2026-01-02 03:04:05.000006')
    owner_id: int @index(kind = btree, name = "idx_widget_owner")
    embedding: float @vector(dim = 3, metric = cosine)
    body: text @zonemap
}
"#;

#[test]
fn compiles_all_types_defaults_and_descriptors() {
    let report = compile_schema(ANNOTATED_SCHEMA).expect("compile annotated schema");
    assert_eq!(report.tables, vec!["widget".to_string()]);
    assert_eq!(
        report.capabilities,
        BTreeSet::from(["embedded".to_string(), "search".to_string()])
    );
    assert_eq!(report.manifest.schema_version, 7);
    assert_eq!(
        report.manifest.extensions.get("generator").map(String::as_str),
        Some("axion-compiler-test")
    );
    assert_eq!(report.warnings.len(), 1);
    assert!(report.warnings[0].contains("hybrid"));
    assert!(report.generated_rust.contains("pub struct Widget"));
    assert!(report
        .generated_rust
        .contains("default: Some(Value::Int(0))"));
    assert!(report
        .generated_rust
        .contains("default: Some(Value::Bool(true))"));
    assert!(report
        .generated_rust
        .contains("default: Some(Value::Blob(vec![1, 2]))"));

    let entry = report.manifest.tables.get("widget").unwrap();
    assert_eq!(entry.layout, TableLayout::Hybrid);
    assert_eq!(entry.schema.id, 1);
    assert_eq!(entry.schema.name, "widget");
    assert_eq!(entry.schema.pk_idx, 0);
    assert_eq!(entry.schema.columns.len(), 13);

    let expected_types = [
        ColumnType::Int,
        ColumnType::Int,
        ColumnType::Text,
        ColumnType::Text,
        ColumnType::Float,
        ColumnType::Bool,
        ColumnType::Text,
        ColumnType::Blob,
        ColumnType::Date,
        ColumnType::Timestamp,
        ColumnType::Int,
        ColumnType::Float,
        ColumnType::Text,
    ];
    for (column, expected) in entry.schema.columns.iter().zip(expected_types) {
        assert_eq!(column.col_type, expected, "column {}", column.name);
    }
    let col = |name: &str| {
        entry
            .schema
            .columns
            .iter()
            .find(|column| column.name == name)
            .unwrap()
    };
    assert!(!col("id").nullable && col("id").primary_key && col("id").unique);
    assert_eq!(col("tenant_id").default, Some(Value::Int(0)));
    assert_eq!(col("price").default, Some(Value::Float(1.5)));
    assert_eq!(col("active").default, Some(Value::Bool(true)));
    assert_eq!(col("data").default, Some(Value::Blob(vec![1, 2])));
    assert_eq!(
        col("birth").default,
        Some(Value::Date(axion_schema::types::parse_date("2026-01-02").unwrap()))
    );
    assert_eq!(
        col("seen").default,
        Some(Value::Timestamp(
            axion_schema::types::parse_timestamp("2026-01-02 03:04:05.000006").unwrap()
        ))
    );
    assert!(col("seen").nullable);
    assert!(col("code").unique && !col("code").primary_key);

    // TableSchema indexes mirror TableEngine + generated Rust naming.
    let schema_index_names: Vec<&str> = entry
        .schema
        .indexes
        .iter()
        .map(|index| index.name.as_str())
        .collect();
    assert_eq!(
        schema_index_names,
        vec!["__uniq_widget_code", "idx_widget_owner", "idx_widget_price"]
    );
    for (offset, index) in entry.schema.indexes.iter().enumerate() {
        assert_eq!(index.id as usize, offset + 1);
    }
    assert_eq!(entry.schema.next_index_id, 4);
    assert!(entry
        .schema
        .indexes
        .iter()
        .find(|index| index.name == "__uniq_widget_code")
        .unwrap()
        .unique);

    // Manifest descriptors cover physical indexes plus metadata-only indexes.
    let descriptors: BTreeMap<&str, &axion_manifest::IndexDescriptor> = entry
        .indexes
        .iter()
        .map(|index| (index.name.as_str(), index))
        .collect();
    assert_eq!(
        descriptors.keys().copied().collect::<Vec<_>>(),
        vec![
            "__uniq_widget_code",
            "idx_widget_body_zm",
            "idx_widget_embedding_vec",
            "idx_widget_owner",
            "idx_widget_price",
            "idx_widget_summary_fts",
            "widget_title_fts",
        ]
    );
    assert_eq!(descriptors["__uniq_widget_code"].unique, true);
    assert_eq!(descriptors["idx_widget_price"].kind, IndexKind::Btree);
    assert_eq!(descriptors["idx_widget_summary_fts"].kind, IndexKind::FullText);
    assert_eq!(descriptors["idx_widget_body_zm"].kind, IndexKind::ZoneMap);
    assert_eq!(
        descriptors["idx_widget_embedding_vec"]
            .parameters
            .get("dim")
            .map(String::as_str),
        Some("3")
    );
    assert_eq!(
        descriptors["idx_widget_embedding_vec"]
            .parameters
            .get("metric")
            .map(String::as_str),
        Some("cosine")
    );
    assert_eq!(
        descriptors["widget_title_fts"]
            .parameters
            .get("tokenizer")
            .map(String::as_str),
        Some("unicode")
    );

    assert_eq!(entry.projections.len(), 1);
    let projection = &entry.projections[0];
    assert_eq!(projection.name, "widget_analytics");
    assert_eq!(projection.columns, vec!["id", "title", "price"]);
    assert_eq!(projection.layout, TableLayout::Columnar);
    assert!(projection.materialized);
    assert_eq!(projection.filter.as_deref(), Some("id > 0"));

    assert_eq!(entry.policies.len(), 2);
    assert_eq!(entry.policies[0].name, "merge_lww");
    assert_eq!(entry.policies[0].kind, PolicyKind::Conflict);
    assert_eq!(entry.policies[1].name, "tenant_rls");
    assert_eq!(entry.policies[1].kind, PolicyKind::Rls);

    let replication = entry.replication.as_ref().unwrap();
    assert_eq!(replication.mode, ReplicationMode::Sync);
    assert_eq!(replication.factor, 3);
    assert_eq!(replication.read_consistency, ReadConsistency::FollowerRead);

    let tiering = entry.tiering.as_ref().unwrap();
    assert_eq!(tiering.hot, TierKind::Hot);
    assert_eq!(tiering.warm, Some(TierKind::Warm));
    assert_eq!(tiering.cold, Some(TierKind::Cold));

    let retention = entry.retention.as_ref().unwrap();
    assert_eq!(retention.max_rows, Some(1000));
    assert_eq!(retention.max_age_secs, Some(86_400));
    assert!(retention.erase_on_delete);
    assert_eq!(
        entry.extensions.get("owner").map(String::as_str),
        Some("analytics")
    );

    // Canonical manifest encoding round-trips and fingerprints deterministically.
    let bytes = report.encode().unwrap();
    let decoded = AxionManifest::decode(&bytes).unwrap();
    assert_eq!(decoded, report.manifest);
    assert_eq!(decoded.fingerprint().unwrap(), report.fingerprint().unwrap());
}

#[test]
fn compiler_is_deterministic_and_canonical() {
    let first = compile_schema(ANNOTATED_SCHEMA).unwrap();
    let second = compile_schema(ANNOTATED_SCHEMA).unwrap();
    assert_eq!(first, second);
    assert_eq!(first.encode().unwrap(), second.encode().unwrap());
    assert_eq!(first.fingerprint().unwrap(), second.fingerprint().unwrap());

    let schema_a = r#"
        model Alpha {
            id: int @pk
            name: text
        }
        model Beta {
            id: int @pk
        }
    "#;
    let schema_b = r#"
        model Beta {
            id: int @pk
        }
        model Alpha {
            id: int @pk
            name: text
        }
    "#;
    let a = compile_manifest(schema_a).unwrap();
    let b = compile_manifest(schema_b).unwrap();
    assert_eq!(a, b);
    assert_eq!(a.encode().unwrap(), b.encode().unwrap());
    assert_eq!(a.fingerprint().unwrap(), b.fingerprint().unwrap());

    let decl_a = r#"
        model T {
            @policy(name = "b", kind = rls, expression = "x = 1")
            @policy(name = "a", kind = rls, expression = "y = 2")
            @index(name = "z_idx", kind = btree, columns = [v])
            @index(name = "a_idx", kind = btree, columns = [n])
            id: int @pk
            n: int
            v: int
        }
    "#;
    let decl_b = r#"
        model T {
            @index(name = "a_idx", kind = btree, columns = [n])
            @index(name = "z_idx", kind = btree, columns = [v])
            @policy(name = "a", kind = rls, expression = "y = 2")
            @policy(name = "b", kind = rls, expression = "x = 1")
            id: int @pk
            n: int
            v: int
        }
    "#;
    assert_eq!(
        compile_manifest(decl_a).unwrap().encode().unwrap(),
        compile_manifest(decl_b).unwrap().encode().unwrap()
    );
}

#[test]
fn ledger_schema_matches_existing_codegen_fixture() {
    let source = include_str!("../../../examples/ledger.axion");
    let report = compile_schema(source).unwrap();
    assert_eq!(report.tables, vec!["account", "user"]);
    assert_eq!(report.warnings, Vec::<String>::new());
    let expected_fixture =
        include_str!("../../axion-codegen/tests/generated_ledger.rs").replace("\r\n", "\n");
    assert_eq!(report.generated_rust.replace("\r\n", "\n"), expected_fixture);

    let user = report.manifest.tables.get("user").unwrap();
    assert_eq!(user.schema.id, 2);
    assert_eq!(user.schema.columns[0].col_type, ColumnType::Int);
    assert_eq!(user.schema.columns[1].col_type, ColumnType::Text);
    assert!(user.schema.columns[1].unique);
    assert!(user.schema.columns[3].nullable);
    assert_eq!(user.schema.indexes.len(), 1);
    assert_eq!(user.schema.indexes[0].name, "__uniq_user_email");
    assert_eq!(user.indexes.len(), 1);
    assert_eq!(user.indexes[0].name, "__uniq_user_email");

    let account = report.manifest.tables.get("account").unwrap();
    assert_eq!(account.schema.id, 1);
    assert_eq!(
        account
            .schema
            .indexes
            .iter()
            .map(|idx| idx.name.as_str())
            .collect::<Vec<_>>(),
        vec!["__uniq_account_code", "idx_account_owner_id"]
    );
    assert_eq!(account.schema.next_index_id, 3);
}

#[test]
fn capability_checks_fail_closed() {
    let report = compile_schema(ANNOTATED_SCHEMA).unwrap();
    assert_eq!(
        report.missing_capabilities(["embedded"]),
        vec!["search".to_string()]
    );
    assert!(report.missing_capabilities(["embedded", "search"]).is_empty());
    assert!(matches!(
        report.validate_capabilities(["embedded"]),
        Err(CompileError::Unsupported(_))
    ));
    report.validate_capabilities(["embedded", "search"]).unwrap();

    let default = compile_schema("model T {\n id: int @pk\n}").unwrap();
    assert_eq!(
        default.capabilities,
        BTreeSet::from(["embedded".to_string()])
    );
}

#[test]
fn rejects_invalid_schemas_clearly() {
    let cases: &[(&str, &str)] = &[
        ("model Bad {\n id: int\n}", "exactly one @pk"),
        ("model Bad {\n id: int? @pk\n}", "cannot be nullable"),
        ("model Bad {\n id: int @pk\n id: int\n}", "duplicate field"),
        (
            "model A {\n id: int @pk\n}\nmodel A {\n id: int @pk\n}",
            "duplicate model",
        ),
        (
            "model User {\n id: int @pk\n}\nmodel user {\n id: int @pk\n}",
            "same table name",
        ),
        ("model Bad {\n id: int @pk\n x: int @bogus\n}", "unknown attribute"),
        (
            "model Bad {\n id: int @pk\n x: int @default(abc)\n}",
            "invalid int default",
        ),
        (
            "model Bad {\n id: int @pk\n x: int @default(1) @default(2)\n}",
            "duplicate @default",
        ),
        (
            "model Bad {\n id: int @pk @default(null)\n}",
            "not supported",
        ),
        (
            "model Bad {\n id: int @pk\n x: float @default(nan)\n}",
            "finite",
        ),
        (
            "model Bad {\n id: int @pk\n x: date @default('2026-13-01')\n}",
            "invalid date",
        ),
        (
            "model Bad {\n @layout(sideways)\n id: int @pk\n}",
            "unknown table layout",
        ),
        (
            "model Bad {\n @layout(row)\n @layout(hybrid)\n id: int @pk\n}",
            "duplicate @layout",
        ),
        (
            "model Bad {\n @index(kind = nope, columns = [id])\n id: int @pk\n}",
            "unknown index kind",
        ),
        (
            "model Bad {\n @index(columns = [])\n id: int @pk\n}",
            "at least one column",
        ),
        (
            "model Bad {\n @index(columns = [missing])\n id: int @pk\n}",
            "missing column",
        ),
        (
            "model Bad {\n @index(name = x, columns = [id])\n @index(name = x, columns = [id])\n id: int @pk\n}",
            "duplicate index",
        ),
        (
            "model Bad {\n @policy(name = p, kind = rls, expression = '')\n id: int @pk\n}",
            "empty expression",
        ),
        (
            "model Bad {\n @policy(name = p, kind = weird, expression = 'x')\n id: int @pk\n}",
            "unknown policy",
        ),
        (
            "model Bad {\n @projection(name = p, columns = [])\n id: int @pk\n}",
            "at least one column",
        ),
        (
            "model Bad {\n @projection(name = p, columns = [id], filter = '')\n id: int @pk\n}",
            "empty filter",
        ),
        (
            "model Bad {\n @replication(mode = sync, factor = 0)\n id: int @pk\n}",
            "at least 1",
        ),
        (
            "model Bad {\n @replication(mode = nope)\n id: int @pk\n}",
            "unknown replication mode",
        ),
        (
            "model Bad {\n @replication(mode = sync, read_consistency = nope)\n id: int @pk\n}",
            "read consistency",
        ),
        (
            "model Bad {\n @tiering(warm = warm)\n id: int @pk\n}",
            "requires `hot`",
        ),
        (
            "model Bad {\n @tiering(hot = hot, warm = hot)\n id: int @pk\n}",
            "tier twice",
        ),
        (
            "model Bad {\n @retention(max_rows = 0)\n id: int @pk\n}",
            "must be positive",
        ),
        (
            "model Bad {\n @retention()\n id: int @pk\n}",
            "at least one option",
        ),
        (
            "model Bad {\n @retention(max_age_secs = nope)\n id: int @pk\n}",
            "invalid max_age_secs",
        ),
        (
            "@schema_version(1)\n@schema_version(2)\nmodel T {\n id: int @pk\n}",
            "duplicate @schema_version",
        ),
        (
            "@capability(search)\n@capability(search)\nmodel T {\n id: int @pk\n}",
            "duplicate capability",
        ),
        (
            "@nope(1)\nmodel T {\n id: int @pk\n}",
            "unknown schema directive",
        ),
        ("model Bad {\n @nope\n id: int @pk\n}", "unknown model directive"),
        ("model Bad {\n id: int @pk\n x: int @unique(x)\n}", "does not take arguments"),
        (
            "model Bad {\n @projection(name = p, columns = [id], filter = 'x', extra = 1)\n id: int @pk\n}",
            "unknown option",
        ),
        (
            "model Bad {\n id: int @pk\n x: float @vector(dim = 0)\n}",
            "positive integer",
        ),
        (
            "model Bad {\n @extension('a', '1')\n @extension('a', '2')\n id: int @pk\n}",
            "duplicate extension",
        ),
    ];
    for (source, needle) in cases {
        let err = compile_schema(source).expect_err(source);
        let text = err.to_string();
        assert!(
            text.contains(needle),
            "schema `{source}` error `{text}` should contain `{needle}`"
        );
    }
    assert!(compile_schema("").is_err());
    assert!(compile_schema("   // only comment\n").is_err());
    assert!(compile_schema("model Bad {").is_err());
}

#[test]
fn sql_ddl_subset_compiles_manifest() {
    let sql = r#"
        CREATE TABLE users (
            id INT PRIMARY KEY,
            email TEXT NOT NULL UNIQUE,
            name TEXT NOT NULL DEFAULT 'anon',
            age INT DEFAULT 30,
            score FLOAT DEFAULT 1.5,
            created DATE DEFAULT '2026-01-02'
        );
        CREATE INDEX idx_users_age ON users (age);
        CREATE UNIQUE INDEX idx_users_name ON users (name);
    "#;
    let report = compile_sql_ddl(sql).unwrap();
    assert_eq!(report.tables, vec!["users".to_string()]);
    assert_eq!(
        report.capabilities,
        BTreeSet::from(["embedded".to_string()])
    );
    assert!(report.generated_rust.is_empty());
    let entry = report.manifest.tables.get("users").unwrap();
    assert_eq!(entry.layout, TableLayout::Row);
    assert_eq!(entry.schema.columns.len(), 6);
    assert!(!entry.schema.columns[0].nullable);
    assert!(entry.schema.columns[0].primary_key);
    assert_eq!(entry.schema.columns[2].default, Some(Value::Text("anon".into())));
    assert_eq!(entry.schema.columns[3].default, Some(Value::Int(30)));
    assert_eq!(entry.schema.columns[4].default, Some(Value::Float(1.5)));
    let names: Vec<&str> = entry
        .schema
        .indexes
        .iter()
        .map(|idx| idx.name.as_str())
        .collect();
    assert!(names.contains(&"__uniq_users_email"));
    assert!(names.contains(&"idx_users_age"));
    assert!(names.contains(&"idx_users_name"));
    assert_eq!(entry.indexes.len(), entry.schema.indexes.len());
    let decoded = AxionManifest::decode(&report.encode().unwrap()).unwrap();
    assert_eq!(decoded, report.manifest);

    assert!(matches!(
        compile_sql_ddl("CREATE TABLE broken ("),
        Err(CompileError::Schema(_))
    ));
    assert!(matches!(
        compile_sql_ddl("   "),
        Err(CompileError::Validation(_))
    ));
    assert!(matches!(
        compile_sql_ddl("SELECT 1"),
        Err(CompileError::Validation(_))
    ));
}

#[test]
fn applies_manifest_to_table_engine() {
    let source = include_str!("../../../examples/ledger.axion");
    let manifest = compile_manifest(source).unwrap();
    let mut engine = TableEngine::open_owned(
        SimEnv::new(42, FaultConfig::lossless()),
        "compiler_apply",
    )
    .unwrap();
    apply_manifest(&mut engine, &manifest).unwrap();
    // Idempotent when the existing schemas match.
    apply_manifest(&mut engine, &manifest).unwrap();

    let user_schema = engine.get_table("user").unwrap();
    assert_eq!(user_schema.columns.len(), 4);
    assert_eq!(user_schema.pk_idx, 0);
    let email_idx = user_schema.index_for_column(1).unwrap();
    assert_eq!(email_idx.name, "__uniq_user_email");

    engine
        .insert_row(
            "user",
            vec![
                Value::Int(1),
                Value::Text("alice@axion.dev".into()),
                Value::Text("Alice".into()),
                Value::Int(31),
            ],
        )
        .unwrap();
    assert_eq!(
        engine.lookup_by_index("user", email_idx.id, &Value::Text("alice@axion.dev".into())).unwrap().len(),
        1
    );
    let account_schema = engine.get_table("account").unwrap();
    let owner_idx = account_schema.index_for_column(1).unwrap();
    assert_eq!(owner_idx.name, "idx_account_owner_id");
    assert!(!owner_idx.unique);
}

#[test]
fn apply_rejects_mismatched_tables_and_composite_indexes() {
    let manifest = compile_manifest("model T {\n id: int @pk\n v: int\n}").unwrap();
    let mut engine =
        TableEngine::open_owned(SimEnv::new(7, FaultConfig::lossless()), "compiler_conflict")
            .unwrap();
    let existing = compile_manifest("model T {\n id: int @pk\n other: text\n}").unwrap();
    apply_manifest(&mut engine, &existing).unwrap();
    let err = apply_manifest(&mut engine, &manifest).unwrap_err();
    assert!(matches!(err, CompileError::Validation(_)));

    let composite = compile_manifest(
        "model C {\n id: int @pk\n a: int\n b: int @index(name = idx_c_ab, columns = [a, b])\n}",
    )
    .unwrap();
    let mut engine =
        TableEngine::open_owned(SimEnv::new(8, FaultConfig::lossless()), "compiler_composite")
            .unwrap();
    assert!(matches!(
        apply_manifest(&mut engine, &composite),
        Err(CompileError::Unsupported(_))
    ));
}

#[test]
fn advisor_suggests_and_applies_validated_changes() {
    let manifest = compile_manifest(
        "model Events {\n id: int @pk\n name: text\n value: int\n ts: timestamp\n}",
    )
    .unwrap();
    let mut stats = WorkloadStats::default();
    stats.table_scans.insert("events".into(), 20_000);
    stats.writes.insert("events".into(), 0);
    stats.filters.insert(
        "events".into(),
        BTreeMap::from([("name".into(), 500), ("value".into(), 10)]),
    );
    stats.column_reads.insert(
        "events".into(),
        BTreeMap::from([
            ("id".into(), 20_000),
            ("name".into(), 8_000),
            ("value".into(), 9_000),
            ("ts".into(), 500),
        ]),
    );

    let first = suggest(&manifest, &stats);
    let second = suggest(&manifest, &stats);
    assert_eq!(first, second);
    assert_eq!(first.len(), 3);

    assert_eq!(
        first[0].change,
        ManifestChange::SetLayout(TableLayout::Columnar)
    );
    match &first[1].change {
        ManifestChange::AddIndex(index) => {
            assert_eq!(index.name, "adv_idx_events_name");
            assert_eq!(index.columns, vec!["name".to_string()]);
            assert_eq!(index.kind, IndexKind::Btree);
        }
        other => panic!("expected index recommendation, got {other:?}"),
    }
    match &first[2].change {
        ManifestChange::AddProjection(projection) => {
            assert_eq!(projection.name, "adv_proj_events");
            assert_eq!(projection.columns, vec!["id", "name", "value", "ts"]);
            assert_eq!(projection.layout, TableLayout::Columnar);
            assert!(projection.materialized);
        }
        other => panic!("expected projection recommendation, got {other:?}"),
    }

    let upgraded = apply_recommendations(&manifest, &first).unwrap();
    upgraded.validate().unwrap();
    let bytes = upgraded.encode().unwrap();
    let decoded = AxionManifest::decode(&bytes).unwrap();
    assert_eq!(decoded, upgraded);
    let entry = decoded.tables.get("events").unwrap();
    assert_eq!(entry.layout, TableLayout::Columnar);
    assert_eq!(entry.indexes.len(), 1);
    assert_eq!(entry.projections.len(), 1);

    // Recommendations are not repeated once applied.
    assert!(suggest(&decoded, &stats).is_empty());

    // Write-heavy or small workloads stay on the row layout with no extras.
    let mut quiet = WorkloadStats::default();
    quiet.table_scans.insert("events".into(), 500);
    quiet.writes.insert("events".into(), 1000);
    quiet.filters.insert(
        "events".into(),
        BTreeMap::from([("name".into(), 50)]),
    );
    assert!(suggest(&manifest, &quiet).is_empty());

    // Small read-heavy workload suggests hybrid rather than columnar.
    let mut hybrid = WorkloadStats::default();
    hybrid.table_scans.insert("events".into(), 5_000);
    hybrid.writes.insert("events".into(), 100);
    let recs = suggest(&manifest, &hybrid);
    assert_eq!(recs.len(), 1);
    assert_eq!(
        recs[0].change,
        ManifestChange::SetLayout(TableLayout::Hybrid)
    );

    // Invalid manual recommendation fails validation.
    let bad = axion_compiler::Recommendation {
        table: "missing".into(),
        change: ManifestChange::SetLayout(TableLayout::Row),
        reason: "test".into(),
    };
    assert!(apply_recommendations(&manifest, &[bad]).is_err());
}

#[test]
fn graph_directive_emits_descriptor_and_capability() {
    let report = compile_schema(
        "@capability(embedded)\n\
         @graph(name = \"social\", nodes = [Person, Company], edges = [KNOWS])\n\
         model Person {\n    id: int @pk\n}\n",
    )
    .expect("compile graph schema");
    assert!(report.manifest.capabilities.contains("graph"));
    let graphs = report.manifest.graph_descriptors().unwrap();
    assert_eq!(graphs.len(), 1);
    assert_eq!(graphs[0].name, "social");
    assert_eq!(graphs[0].snapshot_path, "graph.snap");
    assert_eq!(graphs[0].node_labels, vec!["Company", "Person"]);
    assert_eq!(graphs[0].edge_labels, vec!["KNOWS"]);

    assert!(matches!(
        compile_schema("@graph(name = \"social\")\n@graph(name = \"social\")\nmodel T {\n id: int @pk\n}"),
        Err(CompileError::Validation(_))
    ));
    assert!(matches!(
        compile_schema("@graph(nodes = [Person])\nmodel T {\n id: int @pk\n}"),
        Err(CompileError::Validation(_))
    ));
}

#[test]
fn query_history_is_bounded_and_stats_feed_advisor() {
    use axion_compiler::{
        analyze_sql, AdvisorJobState, AdvisorState, QueryHistory, WorkloadTracker,
    };

    let mut history = QueryHistory::new(3).unwrap();
    for sql in [
        "SELECT id FROM events WHERE name = 'a'",
        "SELECT id FROM events WHERE name = 'b'",
        "SELECT id FROM events WHERE name = 'c'",
        "SELECT id FROM events WHERE name = 'd'",
        "SELECT id FROM events WHERE name = 'e'",
    ] {
        assert!(history.record(sql));
    }
    assert!(!history.record("   "));
    assert_eq!(history.len(), 3);
    assert_eq!(history.capacity(), 3);
    let seqs: Vec<u64> = history.records().iter().map(|r| r.seq).collect();
    assert_eq!(seqs, vec![3, 4, 5]);
    assert!(history.records()[0].sql.ends_with("'c'"));
    assert!(QueryHistory::new(0).is_err());

    let stats = analyze_sql(
        "SELECT id, name FROM events WHERE name = 'x' AND value > 3 ORDER BY id",
    );
    assert_eq!(stats.table_scans["events"], 1);
    assert_eq!(stats.column_reads["events"]["id"], 1);
    assert_eq!(stats.column_reads["events"]["name"], 1);
    assert_eq!(stats.column_reads["events"]["value"], 1);
    assert_eq!(stats.filters["events"]["name"], 1);
    assert_eq!(stats.filters["events"]["value"], 1);

    let insert = analyze_sql("INSERT INTO events (id, name) VALUES (1, 'a')");
    assert_eq!(insert.writes["events"], 1);
    let update = analyze_sql("UPDATE events SET value = 1 WHERE id = 2");
    assert_eq!(update.writes["events"], 1);
    let delete = analyze_sql("DELETE FROM events WHERE id = 2");
    assert_eq!(delete.writes["events"], 1);
    assert_eq!(delete.deletes["events"], 1);

    let manifest = compile_manifest("model Events {\n id: int @pk\n name: text\n value: int\n}")
        .unwrap();
    let mut tracker = WorkloadTracker::with_history_capacity(4).unwrap();
    for _ in 0..105 {
        assert!(tracker.record_sql("SELECT id FROM events WHERE name = 'needle'"));
    }
    assert_eq!(tracker.history.len(), 4);
    assert_eq!(tracker.stats.table_scans["events"], 105);
    let recs = suggest(&manifest, &tracker.stats);
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].change_kind(), "index");
    match &recs[0].change {
        ManifestChange::AddIndex(index) => assert_eq!(index.name, "adv_idx_events_name"),
        other => panic!("expected index recommendation, got {other:?}"),
    }

    // Pure job state round-trips canonically and rejects tampering/versions.
    let mut state = AdvisorState::new_with_history_capacity(4).unwrap();
    state.active_manifest = Some(manifest.clone());
    assert!(state.record_query("SELECT id FROM events WHERE name = 'x'"));
    state.merge_stats(&tracker.stats);
    let reference = axion_compiler::Recommendation {
        table: "events".into(),
        change: ManifestChange::AddIndex(axion_manifest::IndexDescriptor {
            name: "adv_idx_events_name".into(),
            kind: IndexKind::Btree,
            columns: vec!["name".into()],
            unique: false,
            parameters: BTreeMap::new(),
        }),
        reason: "test".into(),
    };
    let target = apply_recommendations(&manifest, std::slice::from_ref(&reference)).unwrap();
    let job = state
        .create_job(&manifest, reference.clone(), 5, 2)
        .unwrap();
    assert_eq!(job.state, AdvisorJobState::Pending);
    assert!(state.create_job(&manifest, reference, 5, 2).is_err());
    state.start_building(job.id).unwrap();
    state.record_progress(job.id, 2).unwrap();
    state.record_progress(job.id, 2).unwrap();
    let validating = state.record_progress(job.id, 2).unwrap();
    assert_eq!(validating.state, AdvisorJobState::Validating);
    assert_eq!(validating.completed_units, 5);
    state.mark_activating(job.id, manifest.clone()).unwrap();
    let fp = target.fingerprint().unwrap();
    let active = state.mark_active(job.id, &target, fp).unwrap();
    assert_eq!(active.state, AdvisorJobState::Active);
    assert_eq!(active.applied_fingerprint, Some(fp));

    let bytes = state.encode().unwrap();
    let decoded = AdvisorState::decode(&bytes).unwrap();
    assert_eq!(decoded, state);
    assert_eq!(decoded.encode().unwrap(), bytes);

    let mut tampered = bytes.clone();
    let idx = tampered.len() / 2;
    tampered[idx] ^= 0x80;
    assert!(AdvisorState::decode(&tampered).is_err());
    let mut bad_version = bytes.clone();
    bad_version[4..6].copy_from_slice(&2u16.to_le_bytes());
    assert!(AdvisorState::decode(&bad_version).is_err());
    assert!(AdvisorState::decode(&bytes[..bytes.len() - 1]).is_err());
}

#[test]
fn advisor_recommends_tiering_and_compaction_and_materializes_indexes() {
    let manifest = compile_manifest(
        "model Events {\n id: int @pk\n name: text\n value: int\n ts: timestamp\n}",
    )
    .unwrap();
    let mut stats = WorkloadStats::default();
    stats
        .cold_reads
        .insert("events".into(), 2_000);
    stats.deletes.insert("events".into(), 1_500);
    let recs = suggest(&manifest, &stats);
    assert_eq!(recs.len(), 2);
    assert_eq!(recs[0].change_kind(), "tiering");
    assert_eq!(recs[1].change_kind(), "compaction");
    let upgraded = apply_recommendations(&manifest, &recs).unwrap();
    let entry = upgraded.tables.get("events").unwrap();
    assert_eq!(entry.tiering.as_ref().unwrap().cold, Some(TierKind::Cold));
    assert!(suggest(&upgraded, &stats)
        .iter()
        .all(|rec| rec.change_kind() != "tiering"));

    // AddIndex becomes a physical schema index and applies additively.
    let mut index_stats = WorkloadStats::default();
    index_stats.insert_filters("events", "name", 500);
    let recs = suggest(&manifest, &index_stats);
    assert_eq!(recs.len(), 1);
    let index_manifest = apply_recommendations(&manifest, &recs).unwrap();
    let index_entry = index_manifest.tables.get("events").unwrap();
    assert!(index_entry
        .schema
        .indexes
        .iter()
        .any(|index| index.name == "adv_idx_events_name"));
    assert!(index_entry
        .indexes
        .iter()
        .any(|index| index.name == "adv_idx_events_name"));

    let mut engine = TableEngine::open_owned(
        SimEnv::new(11, FaultConfig::lossless()),
        "compiler_advisor_index",
    )
    .unwrap();
    apply_manifest(&mut engine, &manifest).unwrap();
    let plan = axion_compiler::preflight_manifest_application(&engine, &index_manifest).unwrap();
    assert_eq!(
        plan.indexes_to_create,
        vec![("events".to_string(), "adv_idx_events_name".to_string())]
    );
    apply_manifest(&mut engine, &index_manifest).unwrap();
    apply_manifest(&mut engine, &index_manifest).unwrap();
    assert!(engine
        .get_table("events")
        .unwrap()
        .indexes
        .iter()
        .any(|index| index.name == "adv_idx_events_name"));
    // Reapplying a manifest that drops an existing engine index fails closed.
    assert!(apply_manifest(&mut engine, &manifest).is_err());
}

trait StatsInsertExt {
    fn insert_filters(&mut self, table: &str, column: &str, count: u64);
}

impl StatsInsertExt for WorkloadStats {
    fn insert_filters(&mut self, table: &str, column: &str, count: u64) {
        self.filters
            .entry(table.to_string())
            .or_default()
            .insert(column.to_string(), count);
    }
}

#[test]
fn sql_ddl_compilation_preserves_column_and_index_collations() {
    let sql = "CREATE TABLE users (
            id TEXT PRIMARY KEY COLLATE NOCASE,
            email TEXT COLLATE NOCASE UNIQUE
        );
        CREATE UNIQUE INDEX ux_users_email_binary ON users (email COLLATE BINARY);
        CREATE INDEX idx_users_email_nocase ON users (email COLLATE NOCASE);";
    let report = compile_sql_ddl(sql).unwrap();
    let entry = report.manifest.tables.get("users").unwrap();
    assert_eq!(entry.schema.columns[0].collation, TextCollation::NoCase);
    assert_eq!(entry.schema.columns[1].collation, TextCollation::NoCase);
    let by_name = |name: &str| {
        entry
            .schema
            .indexes
            .iter()
            .find(|idx| idx.name == name)
            .unwrap()
    };
    assert_eq!(
        by_name("ux_users_email_binary").collation,
        Some(TextCollation::Binary)
    );
    assert_eq!(
        by_name("idx_users_email_nocase").collation,
        Some(TextCollation::NoCase)
    );

    let encoded = report.manifest.encode().unwrap();
    let decoded = AxionManifest::decode(&encoded).unwrap();
    assert_eq!(
        decoded.tables["users"].schema.columns[0].collation,
        TextCollation::NoCase
    );
    assert_eq!(
        decoded.tables["users"]
            .schema
            .indexes
            .iter()
            .find(|idx| idx.name == "idx_users_email_nocase")
            .unwrap()
            .collation,
        Some(TextCollation::NoCase)
    );

    let env = SimEnv::new(71, FaultConfig::lossless());
    let mut engine = TableEngine::open_owned(env, "collate_compiler").unwrap();
    apply_manifest(&mut engine, &decoded).unwrap();
    engine
        .execute_sql("INSERT INTO users VALUES ('Alice', 'Alice@Example');")
        .unwrap();
    assert!(matches!(
        engine.execute_sql("INSERT INTO users VALUES ('alice', 'other@example');"),
        Err(axion_schema::SchemaError::PrimaryKeyViolation { .. })
    ));
    assert!(matches!(
        engine.execute_sql("INSERT INTO users VALUES ('Bob', 'alice@example');"),
        Err(axion_schema::SchemaError::UniqueViolation { .. })
    ));
    let mut results = engine
        .execute_sql("SELECT id, email FROM users WHERE id = 'ALICE';")
        .unwrap();
    let axion_schema::QueryResult::Rows { rows, .. } = results.remove(0) else {
        panic!("expected rows");
    };
    assert_eq!(
        rows,
        vec![vec![
            Value::Text("Alice".into()),
            Value::Text("Alice@Example".into())
        ]]
    );
}
