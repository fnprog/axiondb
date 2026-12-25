use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use axion::manifest::AxionManifest;
use axion::{Axion, Value};

fn axion() -> Command {
    Command::new(env!("CARGO_BIN_EXE_axion"))
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "axion_cli_compiler_it_{}_{}",
            tag,
            std::process::id()
        ));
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

const SCHEMA: &str = r#"
@capability(embedded)
model Widget {
    id: int @pk
    name: text @index
    qty: int @default(0)
}
"#;

fn output_text(out: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

#[test]
fn compile_emits_manifest_and_validates_profiles() {
    let dir = TempDir::new("compile");
    let schema = dir.path().join("widget.axion");
    fs::write(&schema, SCHEMA).unwrap();
    let manifest_out = dir.path().join("widget.mf");
    let rust_out = dir.path().join("widget.rs");

    let out = axion()
        .args([
            "compile",
            schema.to_str().unwrap(),
            "--out",
            rust_out.to_str().unwrap(),
            "--manifest-out",
            manifest_out.to_str().unwrap(),
            "--profile",
            "embedded",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "compile failed: {}",
        output_text(&out)
    );
    let rust = fs::read_to_string(&rust_out).unwrap();
    assert!(rust.contains("pub struct Widget"));
    let bytes = fs::read(&manifest_out).unwrap();
    let manifest = AxionManifest::decode(&bytes).unwrap();
    assert_eq!(manifest.tables.len(), 1);

    let stdout = axion()
        .args(["compile", schema.to_str().unwrap(), "--manifest-stdout"])
        .output()
        .unwrap();
    assert!(
        stdout.status.success(),
        "manifest-stdout failed: {}",
        output_text(&stdout)
    );
    assert_eq!(stdout.stdout, bytes);

    // Capability requirement compiled into axion-cli (search) but disabled by
    // the embedded profile fails closed at compile time.
    let search_schema = dir.path().join("search.axion");
    fs::write(
        &search_schema,
        "@capability(embedded)\n@capability(search)\nmodel Doc {\n id: int @pk\n body: text\n}\n",
    )
    .unwrap();
    let rejected = axion()
        .args([
            "compile",
            search_schema.to_str().unwrap(),
            "--out",
            dir.path().join("doc.rs").to_str().unwrap(),
            "--manifest-out",
            dir.path().join("doc.mf").to_str().unwrap(),
            "--profile",
            "embedded",
        ])
        .output()
        .unwrap();
    assert!(!rejected.status.success());
    assert!(output_text(&rejected).contains("search"));
    assert!(!dir.path().join("doc.mf").exists());

    let accepted = axion()
        .args([
            "compile",
            search_schema.to_str().unwrap(),
            "--out",
            dir.path().join("doc.rs").to_str().unwrap(),
            "--manifest-out",
            dir.path().join("doc.mf").to_str().unwrap(),
            "--profile",
            "search",
        ])
        .output()
        .unwrap();
    assert!(
        accepted.status.success(),
        "search profile compile failed: {}",
        output_text(&accepted)
    );
}

#[test]
fn manifest_validate_and_schema_apply_roundtrip() {
    let dir = TempDir::new("apply");
    let schema = dir.path().join("widget.axion");
    fs::write(&schema, SCHEMA).unwrap();
    let manifest_path = dir.path().join("widget.mf");
    let out = axion()
        .args([
            "compile",
            schema.to_str().unwrap(),
            "--manifest-out",
            manifest_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "compile failed: {}",
        output_text(&out)
    );

    let validate = axion()
        .args([
            "manifest",
            "validate",
            manifest_path.to_str().unwrap(),
            "--profile",
            "embedded",
        ])
        .output()
        .unwrap();
    assert!(
        validate.status.success(),
        "validate failed: {}",
        output_text(&validate)
    );
    assert!(String::from_utf8_lossy(&validate.stdout).contains("Manifest OK"));

    let data_dir = dir.path().join("db");
    let apply = axion()
        .args([
            "schema",
            "apply",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--manifest",
            manifest_path.to_str().unwrap(),
            "--profile",
            "embedded",
        ])
        .output()
        .unwrap();
    assert!(
        apply.status.success(),
        "apply failed: {}",
        output_text(&apply)
    );

    // Reapply is idempotent.
    let reapply = axion()
        .args([
            "schema",
            "apply",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--manifest",
            manifest_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        reapply.status.success(),
        "reapply failed: {}",
        output_text(&reapply)
    );

    let mut db = Axion::open(&data_dir).unwrap();
    let schema = db.schema("widget").unwrap();
    assert!(schema
        .indexes
        .iter()
        .any(|idx| idx.name == "idx_widget_name"));
    db.execute_sql("INSERT INTO widget (id, name, qty) VALUES (1, 'gear', 3)")
        .unwrap();
    db.checkpoint().unwrap();
    drop(db);
    let mut db = Axion::open(&data_dir).unwrap();
    assert_eq!(
        db.query("SELECT name, qty FROM widget WHERE id = 1")
            .unwrap(),
        vec![vec![Value::Text("gear".into()), Value::Int(3)]]
    );
}

#[test]
fn manifest_validate_and_apply_fail_closed_on_bad_input() {
    let dir = TempDir::new("errors");
    let schema = dir.path().join("widget.axion");
    fs::write(&schema, SCHEMA).unwrap();
    let good = dir.path().join("good.mf");
    assert!(axion()
        .args([
            "compile",
            schema.to_str().unwrap(),
            "--manifest-out",
            good.to_str().unwrap(),
        ])
        .output()
        .unwrap()
        .status
        .success());

    let bad = dir.path().join("bad.mf");
    fs::write(&bad, b"garbage").unwrap();
    let out = axion()
        .args(["manifest", "validate", bad.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(output_text(&out).contains("manifest error"));

    let out = axion()
        .args([
            "schema",
            "apply",
            "--data-dir",
            dir.path().join("db").to_str().unwrap(),
            "--manifest",
            bad.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(output_text(&out).contains("manifest error"));

    // Upgrade the schema in the same dir to an incompatible shape and ensure
    // CLI apply fails closed.
    let data_dir = dir.path().join("db2");
    assert!(axion()
        .args([
            "schema",
            "apply",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--manifest",
            good.to_str().unwrap(),
        ])
        .output()
        .unwrap()
        .status
        .success());
    let other_schema = dir.path().join("other.axion");
    fs::write(
        &other_schema,
        "model Widget {\n id: int @pk\n different: text\n}\n",
    )
    .unwrap();
    let other_manifest = dir.path().join("other.mf");
    assert!(axion()
        .args([
            "compile",
            other_schema.to_str().unwrap(),
            "--manifest-out",
            other_manifest.to_str().unwrap(),
        ])
        .output()
        .unwrap()
        .status
        .success());
    let mismatch = axion()
        .args([
            "schema",
            "apply",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--manifest",
            other_manifest.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!mismatch.status.success());
}

#[test]
fn help_documents_manifest_and_schema_commands() {
    let output = axion().arg("--help").output().unwrap();
    let text = output_text(&output);
    for needle in [
        "--manifest-out",
        "--manifest-stdout",
        "manifest validate",
        "schema apply",
    ] {
        assert!(text.contains(needle), "help missing `{needle}`");
    }
}

#[test]
fn compile_graph_annotation_validates_graph_profile() {
    let dir = TempDir::new("graph");
    let schema = dir.path().join("social.axion");
    fs::write(
        &schema,
        "@capability(embedded)\n@graph(name = \"social\", snapshot = \"graph.snap\", nodes = [Person], edges = [KNOWS])\nmodel Person {\n id: int @pk\n}\n",
    )
    .unwrap();
    let manifest_out = dir.path().join("social.mf");
    let out = axion()
        .args([
            "compile",
            schema.to_str().unwrap(),
            "--manifest-out",
            manifest_out.to_str().unwrap(),
            "--profile",
            "graph",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", output_text(&out));
    let manifest = AxionManifest::decode(&fs::read(&manifest_out).unwrap()).unwrap();
    assert!(manifest.capabilities.contains("graph"));
    assert_eq!(manifest.graph_descriptors().unwrap()[0].name, "social");

    // Default compiled capability validation also knows graph.
    let out = axion()
        .args([
            "compile",
            schema.to_str().unwrap(),
            "--manifest-stdout",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", output_text(&out));

    let validate = axion()
        .args([
            "manifest",
            "validate",
            manifest_out.to_str().unwrap(),
            "--profile",
            "graph",
        ])
        .output()
        .unwrap();
    assert!(validate.status.success(), "{}", output_text(&validate));
}

#[test]
fn advisor_cli_lifecycle_json_and_manifest_migrate() {
    let dir = TempDir::new("advisor");
    let schema = dir.path().join("events.axion");
    fs::write(
        &schema,
        "@capability(embedded)\nmodel Events {\n id: int @pk\n name: text\n value: int\n}\n",
    )
    .unwrap();
    let manifest_path = dir.path().join("events.mf");
    let out = axion()
        .args([
            "compile",
            schema.to_str().unwrap(),
            "--manifest-out",
            manifest_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", output_text(&out));
    let data_dir = dir.path().join("db");
    let apply = axion()
        .args([
            "schema",
            "apply",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--manifest",
            manifest_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(apply.status.success(), "{}", output_text(&apply));

    {
        let mut db = Axion::open(&data_dir).unwrap();
        db.execute_sql(
            "INSERT INTO events (id, name, value) VALUES \
             (1, 'a', 1), (2, 'b', 2), (3, 'c', 3), (4, 'd', 4), (5, 'e', 5)",
        )
        .unwrap();
        db.checkpoint().unwrap();
    }

    let stats_path = dir.path().join("stats.json");
    fs::write(&stats_path, r#"{"filters":{"events":{"name":500}}}"#).unwrap();
    let plan = axion()
        .args([
            "advisor",
            "plan",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--stats",
            stats_path.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    assert!(plan.status.success(), "{}", output_text(&plan));
    let plan_text = String::from_utf8_lossy(&plan.stdout);
    assert!(plan_text.contains("\"kind\":\"index\""), "{plan_text}");
    assert!(plan_text.contains("adv_idx_events_name"), "{plan_text}");

    // Strict stats schema: unknown keys fail closed.
    let bad_stats = dir.path().join("bad_stats.json");
    fs::write(&bad_stats, r#"{"filters":{"events":{"name":5}},"bogus":1}"#).unwrap();
    let rejected = axion()
        .args([
            "advisor",
            "plan",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--stats",
            bad_stats.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!rejected.status.success());
    assert!(output_text(&rejected).contains("unknown advisor stats key"));

    // Apply creates a durable job and runs one step, leaving it in-progress.
    let applied = axion()
        .args([
            "advisor",
            "apply",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--chunk",
            "2",
            "--steps",
            "1",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(applied.status.success(), "{}", output_text(&applied));
    let applied_text = String::from_utf8_lossy(&applied.stdout);
    assert!(applied_text.contains("\"state\":\"building\""), "{applied_text}");
    assert!(applied_text.contains("\"id\":1"), "{applied_text}");

    let status = axion()
        .args([
            "advisor",
            "status",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--job",
            "1",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(status.status.success(), "{}", output_text(&status));
    let status_text = String::from_utf8_lossy(&status.stdout);
    assert!(status_text.contains("\"state\":\"building\""), "{status_text}");
    assert!(status_text.contains("\"total_units\":5"), "{status_text}");

    let stepped = axion()
        .args([
            "advisor",
            "step",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--job",
            "1",
            "--steps",
            "100",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(stepped.status.success(), "{}", output_text(&stepped));
    let stepped_text = String::from_utf8_lossy(&stepped.stdout);
    assert!(stepped_text.contains("\"state\":\"active\""), "{stepped_text}");
    {
        let db = Axion::open(&data_dir).unwrap();
        assert!(db
            .schema("events")
            .unwrap()
            .indexes
            .iter()
            .any(|idx| idx.name == "adv_idx_events_name"));
    }

    // Cancel active job rolls back the created index and restores the manifest.
    let cancelled = axion()
        .args([
            "advisor",
            "cancel",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--job",
            "1",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(cancelled.status.success(), "{}", output_text(&cancelled));
    let cancelled_text = String::from_utf8_lossy(&cancelled.stdout);
    assert!(
        cancelled_text.contains("\"state\":\"rolled_back\""),
        "{cancelled_text}"
    );
    {
        let db = Axion::open(&data_dir).unwrap();
        assert!(!db
            .schema("events")
            .unwrap()
            .indexes
            .iter()
            .any(|idx| idx.name == "adv_idx_events_name"));
    }

    // Pre-activation cancel and status listing.
    let queued = axion()
        .args([
            "advisor",
            "apply",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--kind",
            "index",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(queued.status.success(), "{}", output_text(&queued));
    assert!(String::from_utf8_lossy(&queued.stdout).contains("\"state\":\"pending\""));
    let cancel2 = axion()
        .args([
            "advisor",
            "cancel",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--job",
            "2",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(cancel2.status.success(), "{}", output_text(&cancel2));
    assert!(String::from_utf8_lossy(&cancel2.stdout).contains("\"state\":\"cancelled\""));
    let all_status = axion()
        .args([
            "advisor",
            "status",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    assert!(all_status.status.success(), "{}", output_text(&all_status));
    let all_text = String::from_utf8_lossy(&all_status.stdout);
    assert!(all_text.contains("\"id\":1") && all_text.contains("\"id\":2"));
    assert!(all_text.contains("\"history_len\""));

    // Manifest migration: v1 is canonical/no-op; future versions fail closed.
    let migrated_path = dir.path().join("migrated.mf");
    let migrate = axion()
        .args([
            "manifest",
            "migrate",
            manifest_path.to_str().unwrap(),
            "--out",
            migrated_path.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    assert!(migrate.status.success(), "{}", output_text(&migrate));
    let migrate_text = String::from_utf8_lossy(&migrate.stdout);
    assert!(migrate_text.contains("\"original_version\":1"), "{migrate_text}");
    assert!(migrate_text.contains("\"current_version\":1"), "{migrate_text}");
    assert_eq!(fs::read(&manifest_path).unwrap(), fs::read(&migrated_path).unwrap());

    let future = dir.path().join("future.mf");
    let mut future_bytes = fs::read(&manifest_path).unwrap();
    future_bytes[4..6].copy_from_slice(&2u16.to_le_bytes());
    fs::write(&future, &future_bytes).unwrap();
    let future_out = axion()
        .args(["manifest", "migrate", future.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!future_out.status.success());
    assert!(output_text(&future_out).contains("unsupported AxionManifest format version 2"));

    let help = output_text(&axion().arg("--help").output().unwrap());
    for needle in [
        "manifest migrate",
        "advisor plan|apply|status|step|cancel",
    ] {
        assert!(help.contains(needle), "help missing `{needle}`");
    }
}
