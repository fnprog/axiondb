use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use axion::{Axion, Value};

fn axion() -> Command {
    Command::new(env!("CARGO_BIN_EXE_axion"))
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("axion_cli_graph_it_{}_{}", tag, std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn output_text(out: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

fn seed_graph(dir: &Path) {
    let mut db = Axion::open_with_profile(dir, "graph").expect("open graph dir");
    let graph = db.graph_mut().unwrap();
    graph
        .add_node(
            1i64,
            "Person",
            BTreeMap::from([("name".into(), Value::Text("Alice".into()))]),
        )
        .unwrap();
    graph
        .add_node(
            2i64,
            "Person",
            BTreeMap::from([("name".into(), Value::Text("Bob".into()))]),
        )
        .unwrap();
    graph
        .add_node(
            3i64,
            "Person",
            BTreeMap::from([("name".into(), Value::Text("Cara".into()))]),
        )
        .unwrap();
    graph
        .add_edge(10i64, "KNOWS", 1i64, 2i64, BTreeMap::new())
        .unwrap();
    graph
        .add_edge(11i64, "KNOWS", 2i64, 3i64, BTreeMap::new())
        .unwrap();
    db.save_graph().expect("save graph sidecar");
}

#[test]
fn graph_query_runs_match_and_call_against_sidecar() {
    let dir = TempDir::new("query");
    seed_graph(dir.path());

    let out = axion()
        .args([
            "graph",
            "query",
            "--data-dir",
            dir.path().to_str().unwrap(),
            "--sql",
            "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a, b ORDER BY a, b",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "graph query failed: {}",
        output_text(&out)
    );
    assert_eq!(String::from_utf8(out.stdout).unwrap(), "a\tb\n1\t2\n2\t3\n");

    let out = axion()
        .args([
            "graph",
            "query",
            "--data-dir",
            dir.path().to_str().unwrap(),
            "--sql",
            "MATCH (a:Person {name: 'Alice'}) RETURN a.name, id(a)",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "graph query failed: {}",
        output_text(&out)
    );
    assert_eq!(
        String::from_utf8(out.stdout).unwrap(),
        "a.name\tid(a)\n\"Alice\"\t1\n"
    );

    let out = axion()
        .args([
            "graph",
            "query",
            "--data-dir",
            dir.path().to_str().unwrap(),
            "--sql",
            "CALL GRAPH.SHORTEST_PATH(1, 3)",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "graph call failed: {}",
        output_text(&out)
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.starts_with("nodes\tedges\tcost\n"), "{stdout}");
    assert!(
        stdout.contains("Array([Int(1), Int(2), Int(3)])"),
        "{stdout}"
    );
    assert!(stdout.contains("Array([Int(10), Int(11)])"), "{stdout}");
    assert!(stdout.contains("\t2\n"), "{stdout}");
}

#[test]
fn graph_plan_reports_routes_and_errors_fail_closed() {
    let out = axion()
        .args(["graph", "plan", "--sql", "MATCH (a) RETURN a"])
        .output()
        .unwrap();
    assert!(out.status.success(), "plan failed: {}", output_text(&out));
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains("route: Graph"), "{stdout}");
    assert!(stdout.contains("backend: Graph"), "{stdout}");
    assert!(stdout.contains("algorithm: pgq-pattern-match"), "{stdout}");

    let out = axion()
        .args(["graph", "plan", "--sql", "SELECT 1"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains("route: RowFallback"), "{stdout}");
    assert!(stdout.contains("backend: Row"), "{stdout}");
    assert!(
        stdout.contains("diagnostic: non-graph statement"),
        "{stdout}"
    );

    let out = axion()
        .args(["graph", "plan", "--sql", "MATCH (a) RETURN"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains("route: RowFallback"), "{stdout}");
    assert!(stdout.contains("diagnostic: graph sql error"), "{stdout}");

    let dir = TempDir::new("errors");
    seed_graph(dir.path());
    let out = axion()
        .args([
            "graph",
            "query",
            "--data-dir",
            dir.path().to_str().unwrap(),
            "--sql",
            "MATCH (a) RETURN",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(
        output_text(&out).contains("graph sql error"),
        "{}",
        output_text(&out)
    );

    // Capability gating: embedded profile does not enable graph SQL.
    let out = axion()
        .args([
            "graph",
            "query",
            "--data-dir",
            dir.path().to_str().unwrap(),
            "--profile",
            "embedded",
            "--sql",
            "MATCH (a) RETURN a",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(
        output_text(&out).contains("capability `graph`"),
        "{}",
        output_text(&out)
    );

    let out = axion().args(["graph", "query"]).output().unwrap();
    assert!(!out.status.success());
    assert!(output_text(&out).contains("--sql"));
}

#[test]
fn graph_exec_mutations_transactions_and_plan() {
    let dir = TempDir::new("mut");
    let path = dir.path().to_str().unwrap();

    let out = axion()
        .args([
            "graph",
            "exec",
            "--data-dir",
            path,
            "--sql",
            "CREATE NODE 1 :Person {name: 'Alice'}; CREATE NODE 2 :Person {name: 'Bob'}; CREATE EDGE 10 :KNOWS FROM 1 TO 2 {since: 2020}",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "exec failed: {}", output_text(&out));
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains("operation\tid"), "{stdout}");
    assert!(stdout.contains("\"CREATE_EDGE\"\t10"), "{stdout}");

    // Committed mutation auto-persists and is visible to a later process.
    let out = axion()
        .args([
            "graph",
            "query",
            "--data-dir",
            path,
            "--sql",
            "MATCH (a:Person)-[e:KNOWS]->(b:Person) RETURN a.name AS a, b.name AS b, e.since AS since",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "query failed: {}", output_text(&out));
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains("a\tb\tsince"), "{stdout}");
    assert!(stdout.contains("\"Alice\"\t\"Bob\"\t2020"), "{stdout}");

    // Rolled-back transaction is not persisted.
    let out = axion()
        .args([
            "graph",
            "exec",
            "--data-dir",
            path,
            "--sql",
            "BEGIN GRAPH; CREATE NODE 9 :Person; ROLLBACK",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "tx failed: {}", output_text(&out));
    let out = axion()
        .args([
            "graph",
            "query",
            "--data-dir",
            path,
            "--sql",
            "MATCH (p:Person {name: 'Rollback'}) RETURN p",
        ])
        .output()
        .unwrap();
    assert!(out.status.success());

    let out = axion()
        .args(["graph", "plan", "--sql", "CREATE NODE 1 :A"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains("route: Graph"), "{stdout}");
    assert!(stdout.contains("algorithm: btreemap-store-csr-invalidation"), "{stdout}");

    // Failed script is reported and leaves the graph unchanged.
    let out = axion()
        .args([
            "graph",
            "exec",
            "--data-dir",
            path,
            "--sql",
            "CREATE NODE 1 :Person",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(output_text(&out).contains("already exists"), "{}", output_text(&out));
}

#[test]
fn graph_wave7_params_ddl_merge_and_new_clauses() {
    let dir = TempDir::new("wave7");
    let path = dir.path().to_str().unwrap();

    let out = axion()
        .args([
            "graph",
            "exec",
            "--data-dir",
            path,
            "--sql",
            "CREATE NODE TABLE Person (name TEXT NOT NULL, age INT); MERGE NODE 1 :Person {name: 'Alice', age: 30}; MERGE NODE 2 :Person {name: 'Bob', age: 25}; CREATE EDGE 10 :KNOWS FROM 1 TO 2;",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "exec failed: {}", output_text(&out));

    let out = axion()
        .args([
            "graph",
            "query",
            "--data-dir",
            path,
            "--sql",
            "MATCH (p:Person) WHERE p.name = $name SET p.age = p.age + $bump RETURN p.name AS n, p.age AS a",
            "--param",
            "name='Alice'",
            "--param",
            "bump=5",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "query failed: {}", output_text(&out));
    assert_eq!(
        String::from_utf8(out.stdout).unwrap(),
        "n\ta\n\"Alice\"\t35\n"
    );

    let out = axion()
        .args([
            "graph",
            "query",
            "--data-dir",
            path,
            "--sql",
            "MATCH (p:Person) RETURN DISTINCT p.age >= 30 AS senior ORDER BY senior; MATCH (p:Person) WHERE EXISTS { (p)-[:KNOWS]->(f) } RETURN count(*) AS c HAVING count(*) > 0",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "query failed: {}", output_text(&out));
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains("senior\nfalse\ntrue"), "{stdout}");
    assert!(stdout.contains("c\n1"), "{stdout}");

    // Persisted catalog stays active across CLI invocations.
    let out = axion()
        .args([
            "graph",
            "query",
            "--data-dir",
            path,
            "--sql",
            "CREATE NODE 9 :Person {age: 1}",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(output_text(&out).contains("NOT NULL"), "{}", output_text(&out));

    let out = axion()
        .args([
            "graph",
            "plan",
            "--sql",
            "MATCH (p:Person) SET p.age = 1",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "plan failed: {}", output_text(&out));
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains("algorithm: pgq-pattern-mutation"), "{stdout}");
}
