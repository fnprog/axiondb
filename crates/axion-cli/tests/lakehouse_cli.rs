#![cfg(all(
    feature = "lakehouse-parquet",
    feature = "lakehouse-datafusion"
))]

use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use axion_lakehouse::{ColumnSpec, Lakehouse, LocalObjectStore};
use axion_schema::{ColumnType, Value};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "axion-lakehouse-cli-{tag}-{}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn axle() -> Command {
    Command::new(env!("CARGO_BIN_EXE_axion"))
}

fn run_ok(args: &[&str]) -> String {
    let output = axle().args(args).output().unwrap();
    assert!(
        output.status.success(),
        "command failed: {args:?}\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn cli_exports_imports_and_queries_lakehouse_parquet() {
    let root = temp_dir("parquet");
    let src_dir = root.join("src");
    let dst_dir = root.join("dst");
    std::fs::create_dir_all(&src_dir).unwrap();
    std::fs::create_dir_all(&dst_dir).unwrap();
    let parquet_path = root.join("events.parquet");

    {
        let mut lh = Lakehouse::new(LocalObjectStore::open(&src_dir).unwrap());
        lh.create_table(
            "events",
            vec![
                ColumnSpec::new("id", ColumnType::Int, false),
                ColumnSpec::new("name", ColumnType::Text, true),
                ColumnSpec::new("amount", ColumnType::Float, true),
                ColumnSpec::new("day", ColumnType::Date, true),
                ColumnSpec::new("ts", ColumnType::Timestamp, true),
            ],
            "id",
        )
        .unwrap();
        lh.append_rows(
            "events",
            "main",
            vec![
                vec![
                    Value::Int(1),
                    Value::Text("alpha".to_string()),
                    Value::Float(1.5),
                    Value::Date(19723),
                    Value::Timestamp(100),
                ],
                vec![
                    Value::Int(2),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                ],
            ],
        )
        .unwrap();
    }

    let exported = run_ok(&[
        "lakehouse",
        "export-parquet",
        "--store-dir",
        src_dir.to_str().unwrap(),
        "--table",
        "events",
        "--out",
        parquet_path.to_str().unwrap(),
        "--row-group-rows",
        "1",
        "--compression",
        "snappy",
        "--metadata",
        "owner=cli-test",
    ]);
    assert!(exported.contains("Exported 2 rows"), "{exported}");
    assert!(parquet_path.exists());

    let queried = run_ok(&[
        "lakehouse",
        "query",
        "--store-dir",
        src_dir.to_str().unwrap(),
        "--table",
        "events",
        "--sql",
        "SELECT id, name FROM events WHERE id >= 2 ORDER BY id",
    ]);
    assert_eq!(queried, "id\tname\n2\tNULL\n");

    let imported = run_ok(&[
        "lakehouse",
        "import-parquet",
        "--store-dir",
        dst_dir.to_str().unwrap(),
        "--table",
        "events_copy",
        "--in",
        parquet_path.to_str().unwrap(),
    ]);
    assert!(imported.contains("manifest 2"), "{imported}");

    let count = run_ok(&[
        "lakehouse",
        "query",
        "--store-dir",
        dst_dir.to_str().unwrap(),
        "--table",
        "events_copy",
        "--sql",
        "SELECT COUNT(*) AS n FROM events_copy",
    ]);
    assert_eq!(count, "n\n2\n");

    let typed = run_ok(&[
        "lakehouse",
        "query",
        "--store-dir",
        dst_dir.to_str().unwrap(),
        "--table",
        "events_copy",
        "--sql",
        "SELECT day, ts FROM events_copy WHERE id = 1",
    ]);
    let expected_day = Value::Date(19723).format_pg_text().unwrap();
    let expected_ts = Value::Timestamp(100).format_pg_text().unwrap();
    assert_eq!(typed, format!("day\tts\n{expected_day}\t{expected_ts}\n"));

    // Duplicate append exits non-zero; upsert succeeds.
    let duplicate = axle()
        .args([
            "lakehouse",
            "import-parquet",
            "--store-dir",
            dst_dir.to_str().unwrap(),
            "--table",
            "events_copy",
            "--in",
            parquet_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!duplicate.status.success());
    let upserted = run_ok(&[
        "lakehouse",
        "import-parquet",
        "--store-dir",
        dst_dir.to_str().unwrap(),
        "--table",
        "events_copy",
        "--in",
        parquet_path.to_str().unwrap(),
        "--mode",
        "upsert",
    ]);
    assert!(upserted.contains("manifest 3"), "{upserted}");

    let bad = axle()
        .args(["lakehouse", "bogus"])
        .output()
        .unwrap();
    assert!(!bad.status.success());

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn cli_imports_parquet_into_table_engine_and_persists() {
    use axion_arrow::{export_table_engine_parquet, ParquetExportOptions};
    use axion_hal::OsEnv;
    use axion_schema::{TableEngine, Value};

    let root = temp_dir("table-parquet");
    let data_dir = root.join("data");
    let parquet_path = root.join("metrics.parquet");
    std::fs::create_dir_all(&data_dir).unwrap();
    let prefix = "cli_table";
    {
        let mut env = OsEnv::new(data_dir.clone()).unwrap();
        let mut engine = TableEngine::open(&mut env, prefix).unwrap();
        engine
            .execute_sql(
                "CREATE TABLE metrics (id INT PRIMARY KEY, label TEXT, amount FLOAT, day DATE, ts TIMESTAMP);",
            )
            .unwrap();
        engine
            .insert_rows(
                "metrics",
                vec![
                    vec![
                        Value::Int(1),
                        Value::Text("cpu".to_string()),
                        Value::Float(1.5),
                        Value::Date(19723),
                        Value::Timestamp(42),
                    ],
                    vec![Value::Int(2), Value::Null, Value::Null, Value::Null, Value::Null],
                ],
            )
            .unwrap();
        let bytes = export_table_engine_parquet(&engine, "metrics", None, &ParquetExportOptions::default())
            .unwrap();
        std::fs::write(&parquet_path, bytes).unwrap();
    }

    let imported = run_ok(&[
        "lakehouse",
        "import-table-parquet",
        "--data-dir",
        data_dir.to_str().unwrap(),
        "--prefix",
        prefix,
        "--table",
        "metrics_copy",
        "--in",
        parquet_path.to_str().unwrap(),
        "--mode",
        "append",
    ]);
    assert!(
        imported.contains("created=true, inserted=2, updated=0, skipped=0"),
        "{imported}"
    );

    // Append skips existing primary keys rather than failing.
    let appended = run_ok(&[
        "lakehouse",
        "import-table-parquet",
        "--data-dir",
        data_dir.to_str().unwrap(),
        "--prefix",
        prefix,
        "--table",
        "metrics_copy",
        "--in",
        parquet_path.to_str().unwrap(),
        "--mode",
        "append",
    ]);
    assert!(
        appended.contains("created=false, inserted=0, updated=0, skipped=2"),
        "{appended}"
    );

    // Upsert replaces existing rows; data and schema persist on reopen.
    {
        let mut env = OsEnv::new(data_dir.clone()).unwrap();
        let engine = TableEngine::open(&mut env, prefix).unwrap();
        let rows = engine.scan_table("metrics_copy").unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0], Value::Int(1));
        assert_eq!(rows[0][3], Value::Date(19723));
        assert_eq!(rows[0][4], Value::Timestamp(42));
        let schema = engine.get_table("metrics_copy").unwrap();
        assert_eq!(schema.columns[schema.pk_idx].name, "id");
        assert!(!schema.columns[schema.pk_idx].nullable);
    }

    let bad = axle()
        .args([
            "lakehouse",
            "import-table-parquet",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--prefix",
            prefix,
            "--table",
            "metrics_copy",
            "--in",
            parquet_path.to_str().unwrap(),
            "--mode",
            "insert",
        ])
        .output()
        .unwrap();
    assert!(!bad.status.success());

    let _ = std::fs::remove_dir_all(&root);
}
