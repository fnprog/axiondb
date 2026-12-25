#![cfg(feature = "graph")]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use axion::graph::{Direction, GraphId, WeightSpec};
use axion::manifest::{AxionManifest, GraphDescriptor};
use axion::{
    Axion, AxionError, CapabilityId, CapabilityStatus, GraphQuery, GraphQueryResult,
    GraphSqlRoute, GRAPH_SNAPSHOT_FILE,
};
use axion_schema::Value;

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "axion-facade-graph-{label}-{}-{id}",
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

fn build_sample_graph(db: &mut Axion) {
    let graph = db.graph_mut().expect("graph mutable");
    graph.add_node(1i64, "Person", BTreeMap::new()).unwrap();
    graph.add_node(2i64, "Person", BTreeMap::new()).unwrap();
    graph
        .add_node(3i64, "Person", BTreeMap::from([("age".into(), Value::Int(30))]))
        .unwrap();
    graph
        .add_edge("e1", "KNOWS", 1i64, 2i64, BTreeMap::from([("w".into(), Value::Float(2.0))]))
        .unwrap();
    graph
        .add_edge("e2", "KNOWS", 2i64, 3i64, BTreeMap::new())
        .unwrap();
    graph
        .add_edge("e3", "KNOWS", 1i64, 3i64, BTreeMap::from([("w".into(), Value::Float(5.0))]))
        .unwrap();
}

#[test]
fn graph_memory_queries_and_capability_gate() {
    let mut db = Axion::open_memory_with_profile(42, "graph").expect("open graph memory");
    assert!(db.capabilities().contains(CapabilityId::Graph));
    assert_eq!(
        CapabilityId::Graph.descriptor().status,
        CapabilityStatus::Experimental
    );
    build_sample_graph(&mut db);

    assert_eq!(
        db.execute_graph_query(&GraphQuery::neighbors(GraphId::Int(1), Direction::Out))
            .unwrap(),
        GraphQueryResult::Nodes(vec![GraphId::Int(2), GraphId::Int(3)])
    );
    let tagged = GraphQuery::Neighbors {
        node: GraphId::Int(1),
        direction: Direction::Out,
        edge_label: Some("KNOWS".to_string()),
        node_filter: None,
        limit: Some(1),
    };
    assert_eq!(
        db.execute_graph_query(&tagged).unwrap(),
        GraphQueryResult::Nodes(vec![GraphId::Int(2)])
    );
    let path = db
        .execute_graph_query(&GraphQuery::shortest_path(
            GraphId::Int(1),
            GraphId::Int(3),
        ))
        .unwrap();
    match path {
        GraphQueryResult::Path(Some(path)) => {
            assert_eq!(path.nodes, vec![GraphId::Int(1), GraphId::Int(3)]);
            assert_eq!(path.cost, 1.0);
        }
        other => panic!("expected path, got {other:?}"),
    }
    let weighted = GraphQuery::ShortestPath {
        from: GraphId::Int(1),
        to: GraphId::Int(3),
        edge_label: Some("KNOWS".to_string()),
        node_filter: None,
        weighted: Some(WeightSpec::property("w")),
    };
    match db.execute_graph_query(&weighted).unwrap() {
        GraphQueryResult::Path(Some(path)) => {
            assert_eq!(
                path.nodes,
                vec![GraphId::Int(1), GraphId::Int(2), GraphId::Int(3)]
            );
            assert_eq!(path.cost, 3.0);
        }
        other => panic!("expected weighted path, got {other:?}"),
    }
    match db.execute_graph_query(&GraphQuery::page_rank()).unwrap() {
        GraphQueryResult::PageRank(ranked) => {
            assert_eq!(ranked.len(), 3);
            assert_eq!(ranked[0].0, GraphId::Int(3));
        }
        other => panic!("expected pagerank, got {other:?}"),
    }
    assert_eq!(
        db.execute_graph_query(&GraphQuery::triangles()).unwrap(),
        GraphQueryResult::TriangleCount(1)
    );

    // Memory handles cannot persist a sidecar or reopen.
    assert!(matches!(
        db.save_graph(),
        Err(AxionError::MemoryBackendNotPersistent)
    ));
    assert_eq!(db.graph_snapshot_path(), None);
    assert!(matches!(
        db.reopen(),
        Err(AxionError::MemoryBackendNotReopenable)
    ));

    // Compiled feature does not bypass profile capability gating.
    let mut embedded = Axion::open_memory(7).expect("open embedded");
    assert!(matches!(
        embedded.graph(),
        Err(AxionError::CapabilityNotEnabled(ref cap)) if cap == "graph"
    ));
    assert!(matches!(
        embedded.graph_mut(),
        Err(AxionError::CapabilityNotEnabled(ref cap)) if cap == "graph"
    ));
    assert!(matches!(
        embedded.execute_graph_query(&GraphQuery::triangles()),
        Err(AxionError::CapabilityNotEnabled(ref cap)) if cap == "graph"
    ));
    assert!(matches!(
        embedded.save_graph(),
        Err(AxionError::CapabilityNotEnabled(ref cap)) if cap == "graph"
    ));
    assert!(matches!(
        embedded.execute_graph_sql("MATCH (a) RETURN a"),
        Err(AxionError::CapabilityNotEnabled(ref cap)) if cap == "graph"
    ));
    assert!(matches!(
        embedded.plan_graph_sql("SELECT 1"),
        Err(AxionError::CapabilityNotEnabled(ref cap)) if cap == "graph"
    ));
}

#[test]
fn graph_sql_queries_planning_and_read_only_errors() {
    let mut db = Axion::open_memory_with_profile(42, "graph").expect("open graph memory");
    build_sample_graph(&mut db);

    let result = db
        .execute_graph_sql(
            "MATCH (a:Person)-[:KNOWS]->(b:Person {age: 30}) RETURN a, b ORDER BY a, b",
        )
        .unwrap();
    assert_eq!(result.columns, vec!["a", "b"]);
    assert_eq!(
        result.rows,
        vec![
            vec![Value::Int(1), Value::Int(3)],
            vec![Value::Int(2), Value::Int(3)],
        ]
    );

    let projected = db
        .execute_graph_sql(
            "MATCH (a:Person)-[e:KNOWS]->(b:Person {age: 30}) RETURN b.name AS name, a, id(e) ORDER BY a",
        )
        .unwrap();
    assert_eq!(
        projected.rows,
        vec![
            vec![Value::Null, Value::Int(1), Value::Text("e3".into())],
            vec![Value::Null, Value::Int(2), Value::Text("e2".into())],
        ]
    );

    let call = db.execute_graph_sql("CALL GRAPH.TRIANGLES()").unwrap();
    assert_eq!(call.rows, vec![vec![Value::Int(1)]]);
    let path = db
        .execute_graph_sql("CALL GRAPH.SHORTEST_PATH(1, 3)")
        .unwrap();
    assert_eq!(
        path.rows,
        vec![vec![
            Value::Array(vec![Value::Int(1), Value::Int(3)]),
            Value::Array(vec![Value::Text("e3".into())]),
            Value::Float(1.0),
        ]]
    );

    let converted = projected.to_query_result();
    match converted {
        axion::QueryResult::Rows { columns, .. } => {
            assert_eq!(columns[0].1, axion::schema::ColumnType::Text);
            assert_eq!(columns[1].1, axion::schema::ColumnType::Int);
        }
        other => panic!("expected rows, got {other:?}"),
    }

    let graph_plan = db
        .plan_graph_sql("MATCH (a:Person)-[:KNOWS]->(b) RETURN a, b")
        .unwrap();
    assert_eq!(graph_plan.route, GraphSqlRoute::Graph);
    assert_eq!(graph_plan.backend, "Graph");
    assert_eq!(graph_plan.algorithm, "pgq-pattern-match");
    assert!(graph_plan.hint.is_some());
    let row_plan = db.plan_graph_sql("SELECT 1").unwrap();
    assert_eq!(row_plan.route, GraphSqlRoute::RowFallback);
    assert!(!row_plan.diagnostics.is_empty());

    // Graph SQL is read-only and fails closed on mutations or malformed input.
    for sql in [
        "INSERT INTO people VALUES (1)",
        "CREATE NODE 9",
        "MATCH (a) DELETE a",
        "MATCH (a) RETURN",
        "CALL GRAPH.NOPE()",
    ] {
        assert!(
            matches!(db.execute_graph_sql(sql), Err(AxionError::Graph(_))),
            "expected graph SQL error for {sql:?}"
        );
    }
    assert_eq!(db.graph().unwrap().node_count(), 3);
    assert_eq!(db.graph().unwrap().edge_count(), 3);
}

#[test]
fn graph_sidecar_persists_across_save_checkpoint_reopen_and_fresh_open() {
    let dir = TempDir::new("persist");
    let mut db = Axion::open_with_profile(&dir.path, "graph").expect("open disk graph");
    assert_eq!(
        db.graph_snapshot_path(),
        Some(dir.path.join(GRAPH_SNAPSHOT_FILE))
    );
    build_sample_graph(&mut db);
    db.save_graph().expect("save graph sidecar");
    assert!(dir.path.join(GRAPH_SNAPSHOT_FILE).exists());

    // Unsaved graph mutations are dropped when reopening from the sidecar.
    db.graph_mut().unwrap().delete_edge(&GraphId::from("e3")).unwrap();
    db.checkpoint().expect("checkpoint SQL engine");
    db.reopen().expect("reopen");
    assert_eq!(db.graph().unwrap().node_count(), 3);
    assert_eq!(db.graph().unwrap().edge_count(), 3);
    assert_eq!(
        db.execute_graph_query(&GraphQuery::neighbors(GraphId::Int(1), Direction::Out))
            .unwrap(),
        GraphQueryResult::Nodes(vec![GraphId::Int(2), GraphId::Int(3)])
    );
    assert_eq!(
        db.execute_graph_sql("MATCH (a:Person {age: 30}) RETURN a")
            .unwrap()
            .rows,
        vec![vec![Value::Int(3)]]
    );

    // A fresh handle with the graph profile loads the same sidecar.
    drop(db);
    let mut reopened = Axion::open_with_profile(&dir.path, "graph").expect("fresh graph open");
    assert_eq!(reopened.graph().unwrap().edge_count(), 3);
    assert_eq!(
        reopened
            .execute_graph_query(&GraphQuery::triangles())
            .unwrap(),
        GraphQueryResult::TriangleCount(1)
    );
    assert_eq!(
        reopened
            .execute_graph_sql("MATCH (a)-[:KNOWS]->(b {age: 30}) RETURN a, b ORDER BY a")
            .unwrap()
            .rows,
        vec![
            vec![Value::Int(1), Value::Int(3)],
            vec![Value::Int(2), Value::Int(3)],
        ]
    );

    // Embedded profile ignores and never loads the graph sidecar.
    let embedded = Axion::open(&dir.path).expect("embedded open");
    assert!(matches!(
        embedded.graph(),
        Err(AxionError::CapabilityNotEnabled(_))
    ));
}

#[test]
fn corrupt_graph_sidecar_fails_open_closed() {
    let dir = TempDir::new("corrupt");
    std::fs::create_dir_all(&dir.path).unwrap();
    std::fs::write(dir.path.join(GRAPH_SNAPSHOT_FILE), b"corrupt").unwrap();
    let err = match Axion::open_with_profile(&dir.path, "graph") {
        Ok(_) => panic!("corrupt sidecar must fail open"),
        Err(err) => err,
    };
    assert!(matches!(err, AxionError::Graph(_)), "got {err:?}");
}

#[test]
fn graph_manifest_capability_and_descriptor_validate() {
    let mut manifest = AxionManifest::new();
    let descriptor = GraphDescriptor {
        name: "social".to_string(),
        snapshot_path: GRAPH_SNAPSHOT_FILE.to_string(),
        node_labels: vec!["Person".to_string()],
        edge_labels: vec!["KNOWS".to_string()],
    };
    manifest.set_graph_descriptor(&descriptor).unwrap();
    manifest.capabilities.insert("embedded".to_string());
    let bytes = manifest.encode().unwrap();
    let decoded = AxionManifest::decode(&bytes).unwrap();
    assert_eq!(decoded.graph_descriptors().unwrap(), vec![descriptor]);
    assert_eq!(decoded.capabilities, manifest.capabilities);

    let db = Axion::open_memory_with_profile(1, "graph").unwrap();
    db.validate_manifest(&decoded).unwrap();
    let embedded = Axion::open_memory_with_profile(2, "embedded").unwrap();
    assert!(matches!(
        embedded.validate_manifest(&decoded),
        Err(AxionError::CapabilityNotEnabled(ref cap)) if cap == "graph"
    ));
}

#[test]
fn graph_sql_mutations_transactions_persistence_and_prepared_plans() {
    let dir = TempDir::new("sqlmut");
    let mut db = Axion::open_with_profile(&dir.path, "graph").expect("open disk graph");
    let script = db
        .execute_graph_sql_script(
            "CREATE NODE 1 :Person {name: 'Alice', age: 30}; CREATE NODE 2 :Person {name: 'Bob', age: 25}; CREATE EDGE 10 :KNOWS FROM 1 TO 2 {since: 2020};",
        )
        .unwrap();
    assert_eq!(script.len(), 3);
    assert_eq!(db.graph().unwrap().node_count(), 2);
    assert!(dir.path.join(GRAPH_SNAPSHOT_FILE).exists());
    // Mutations auto-persist; a fresh handle sees them.
    let fresh = Axion::open_with_profile(&dir.path, "graph").unwrap();
    assert_eq!(fresh.graph().unwrap().node_count(), 2);

    // Explicit transactions span calls and only commit persists.
    db.execute_graph_sql("BEGIN GRAPH").unwrap();
    db.execute_graph_sql("CREATE NODE 3 :Person {name: 'Cara'}")
        .unwrap();
    db.execute_graph_sql("ROLLBACK").unwrap();
    assert!(!db.graph().unwrap().contains_node(&GraphId::Int(3)));
    db.execute_graph_sql("BEGIN GRAPH").unwrap();
    db.execute_graph_sql("CREATE NODE 4 :Person {name: 'Dana'}")
        .unwrap();
    assert_eq!(db.graph().unwrap().node_count(), 3);
    db.execute_graph_sql("SAVEPOINT sp").unwrap();
    db.execute_graph_sql("CREATE NODE 5 :Person").unwrap();
    db.execute_graph_sql("ROLLBACK TO SAVEPOINT sp").unwrap();
    db.execute_graph_sql("COMMIT").unwrap();
    let reopened = Axion::open_with_profile(&dir.path, "graph").unwrap();
    assert!(reopened.graph().unwrap().contains_node(&GraphId::Int(4)));
    assert!(!reopened.graph().unwrap().contains_node(&GraphId::Int(5)));

    // Failed transaction leaves disk sidecar at the last committed state.
    assert!(db
        .execute_graph_sql("BEGIN GRAPH; CREATE NODE 6 :Person; CREATE NODE 6 :Person")
        .is_err());
    assert!(!db.graph().unwrap().in_transaction());
    assert!(!db.graph().unwrap().contains_node(&GraphId::Int(6)));
    let reopened = Axion::open_with_profile(&dir.path, "graph").unwrap();
    assert!(!reopened.graph().unwrap().contains_node(&GraphId::Int(6)));

    // Prepared/normalized SQL can be planned and executed repeatedly.
    let prepared = db
        .prepare_graph_sql("-- q\nMATCH (p:Person) WHERE p.age >= 30 RETURN p.name AS n ORDER BY n")
        .unwrap();
    assert!(prepared.normalized_sql().starts_with("MATCH"));
    let plan = db.plan_prepared_graph_sql(&prepared).unwrap();
    assert_eq!(plan.route, GraphSqlRoute::Graph);
    assert_eq!(plan.hint.unwrap().algorithm, "pgq-pattern-match");
    let first = db.execute_prepared_graph_sql(&prepared).unwrap();
    assert_eq!(first.rows, vec![vec![Value::Text("Alice".into())]]);
    let second = db.execute_prepared_graph_sql(&prepared).unwrap();
    assert_eq!(first, second);

    // Aggregate/UNION/OPTIONAL/expression queries work through the facade too.
    let agg = db
        .execute_graph_sql(
            "MATCH (p:Person) OPTIONAL MATCH (p)-[:KNOWS]->(f) RETURN count(*) AS n, count(f) AS friends",
        )
        .unwrap();
    assert_eq!(agg.rows, vec![vec![Value::Int(3), Value::Int(1)]]);
    let union = db
        .execute_graph_sql("MATCH (p:Person) RETURN p.name AS n UNION MATCH (q:Person) RETURN q.name AS n ORDER BY n LIMIT 2")
        .unwrap();
    assert_eq!(union.rows.len(), 2);

    // Invalid mutations fail closed without mutating graph or sidecar.
    let before = Axion::open_with_profile(&dir.path, "graph").unwrap();
    let before_bytes = before.graph().unwrap().encode_snapshot();
    assert!(matches!(
        db.execute_graph_sql("CREATE NODE 1 :Person"),
        Err(AxionError::Graph(_))
    ));
    assert!(matches!(
        db.execute_graph_sql("CREATE NODE 9"),
        Err(AxionError::Graph(_))
    ));
    assert_eq!(db.graph().unwrap().encode_snapshot(), before_bytes);
}

#[test]
fn graph_sql_service_read_only_sidecar_and_tamper() {
    use axion::{GraphSqlService, OsGraphSidecar};

    let dir = TempDir::new("service");
    std::fs::create_dir_all(&dir.path).unwrap();
    let sidecar = std::sync::Arc::new(OsGraphSidecar::new(&dir.path));
    let service = GraphSqlService::from_sidecar(sidecar.clone()).unwrap();
    let created = service
        .execute(
            "CREATE NODE 1 :Person {name: 'A'}; CREATE NODE 2 :Person {name: 'B'}; CREATE EDGE 10 :KNOWS FROM 1 TO 2",
            false,
        )
        .unwrap();
    assert!(created.mutated);
    assert_eq!(service.graph_clone().unwrap().node_count(), 2);

    let denied = service
        .execute("CREATE NODE 3 :Person", true)
        .unwrap_err();
    assert!(matches!(denied, axion::schema::SchemaError::PermissionDenied(_)));
    let read = service
        .execute("MATCH (p:Person) RETURN count(*) AS c", true)
        .unwrap();
    assert_eq!(read.results[0].rows, vec![vec![Value::Int(2)]]);

    // Transaction staged across service calls: uncommitted state is not saved.
    service.execute("BEGIN GRAPH", false).unwrap();
    service.execute("CREATE NODE 3 :Person", false).unwrap();
    service.execute("COMMIT", false).unwrap();
    let reloaded = GraphSqlService::from_sidecar(sidecar.clone()).unwrap();
    assert_eq!(reloaded.graph_clone().unwrap().node_count(), 3);

    // Tampered sidecar fails closed on load.
    let path = dir.path.join(GRAPH_SNAPSHOT_FILE);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[20] ^= 0xff;
    std::fs::write(&path, &bytes).unwrap();
    assert!(GraphSqlService::from_sidecar(sidecar).is_err());
}

#[test]
fn graph_memory_sql_mutations_do_not_need_sidecar() {
    let mut db = Axion::open_memory_with_profile(11, "graph").unwrap();
    db.execute_graph_sql("CREATE NODE 1 :A; CREATE NODE 2 :A; CREATE EDGE 3 :E FROM 1 TO 2")
        .unwrap();
    assert_eq!(db.graph().unwrap().node_count(), 2);
    assert!(matches!(
        db.save_graph(),
        Err(AxionError::MemoryBackendNotPersistent)
    ));
    let plan = db.plan_graph_sql("CREATE NODE 1 :A").unwrap();
    assert_eq!(plan.route, GraphSqlRoute::Graph);
    assert!(plan.mutating);
    assert_eq!(plan.hint.unwrap().algorithm, "btreemap-store-csr-invalidation");
}

#[test]
fn graph_sql_service_save_failure_rolls_back_in_memory_graph() {
    use axion::{AxionError, GraphSidecar, GraphSqlService};
    use std::sync::Arc;

    struct FailingSidecar;
    impl GraphSidecar for FailingSidecar {
        fn load_graph(&self) -> Result<Option<axion::graph::Graph>, AxionError> {
            Ok(None)
        }
        fn save_graph(&self, _graph: &axion::graph::Graph) -> Result<(), AxionError> {
            Err(AxionError::Server("simulated disk full".into()))
        }
    }

    let service = GraphSqlService::new(
        axion::graph::Graph::new(),
        Some(Arc::new(FailingSidecar)),
    );
    let err = service
        .execute("CREATE NODE 1 :Person", false)
        .unwrap_err();
    assert!(matches!(err, axion::schema::SchemaError::Io(_)), "{err:?}");
    assert_eq!(service.graph_clone().unwrap().node_count(), 0);
}
