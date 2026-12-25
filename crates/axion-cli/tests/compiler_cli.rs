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
