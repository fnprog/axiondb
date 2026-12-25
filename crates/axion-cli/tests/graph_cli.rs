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
