use std::path::PathBuf;
use std::process::{Command, Output};

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("axiondb_cli_search_{tag}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn run(dir: &PathBuf, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_axion"))
        .arg("search")
        .args(args)
        .arg("--data-dir")
        .arg(dir)
        .output()
        .expect("failed to run axion search")
}

fn ok(dir: &PathBuf, args: &[&str]) -> String {
    let output = run(dir, args);
    assert!(
        output.status.success(),
        "axion search {args:?} failed: stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn fail(dir: &PathBuf, args: &[&str]) -> String {
    let output = run(dir, args);
    assert!(
        !output.status.success(),
        "axion search {args:?} unexpectedly succeeded: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[test]
fn cli_search_upsert_query_hybrid_filter_and_persist_across_invocations() {
    let dir = temp_dir("flow");
    let created = ok(&dir, &["init", "--index", "docs", "--metric", "cosine"]);
    assert!(created.contains("created search index \"docs\""));

    let up = ok(
        &dir,
        &[
            "upsert",
            "--index",
            "docs",
            "--id",
            "1",
            "--text",
            "quick brown walrus",
            "--vector",
            "[1.0, 0.0]",
            "--attr",
            "lang=en",
            "--attr",
            "price=10",
        ],
    );
    assert!(up.contains("documents=1"), "{up}");
    ok(
        &dir,
        &[
            "upsert",
            "--index",
            "docs",
            "--id",
            "2",
            "--text",
            "walrus walrus walrus",
            "--vector",
            "[0.0, 1.0]",
            "--attr",
            "lang=fr",
            "--attr",
            "price=20",
        ],
    );
    ok(
        &dir,
        &[
            "upsert",
            "--index",
            "docs",
            "--id",
            "3",
            "--text",
            "slow turtle",
            "--vector",
            "[0.9, 0.1]",
            "--attr",
            "lang=en",
            "--attr",
            "price=30",
        ],
    );

    // Each invocation reopens the checksummed snapshot from disk.
    let text = ok(
        &dir,
        &[
            "query", "--index", "docs", "--text", "walrus", "--limit", "5",
        ],
    );
    assert!(text.contains("rank=1 id=2"), "{text}");
    assert!(text.contains("rank=2 id=1"), "{text}");
    assert!(text.contains("vector_score=-"), "{text}");
    assert!(text.contains("text_score="), "{text}");

    let filtered = ok(
        &dir,
        &[
            "query",
            "--index",
            "docs",
            "--text",
            "walrus",
            "--filter",
            "lang = 'en' AND price >= 10",
            "--limit",
            "5",
        ],
    );
    assert!(filtered.contains("id=1"), "{filtered}");
    assert!(!filtered.contains("id=2"), "{filtered}");

    let vector = ok(
        &dir,
        &[
            "query",
            "--index",
            "docs",
            "--vector",
            "[1.0, 0.0]",
            "--filter",
            "lang IN ('en')",
            "--limit",
            "2",
        ],
    );
    assert!(vector.contains("id=1"), "{vector}");
    assert!(vector.contains("id=3"), "{vector}");

    let hybrid = ok(
        &dir,
        &[
            "query",
            "--index",
            "docs",
            "--text",
            "walrus",
            "--vector",
            "[1.0, 0.0]",
            "--hybrid",
            "rrf",
            "--rrf-k",
            "10",
            "--limit",
            "2",
        ],
    );
    assert!(hybrid.contains("id=1"), "{hybrid}");
    assert!(hybrid.contains("score="), "{hybrid}");

    let weighted = ok(
        &dir,
        &[
            "query",
            "--index",
            "docs",
            "--text",
            "walrus",
            "--vector",
            "[1.0, 0.0]",
            "--hybrid",
            "weighted",
            "--vector-weight",
            "0.0",
            "--text-weight",
            "1.0",
            "--filter",
            "lang = 'fr'",
        ],
    );
    assert!(weighted.contains("id=2"), "{weighted}");
    assert!(!weighted.contains("id=1"), "{weighted}");

    let show = ok(&dir, &["show", "--index", "docs"]);
    assert!(show.contains("documents=3"), "{show}");
    assert!(show.contains("metric=cosine"), "{show}");
    assert!(show.contains("vector_dims=2"), "{show}");

    let list = ok(&dir, &["list"]);
    assert_eq!(list.trim(), "docs");

    let deleted = ok(&dir, &["delete", "--index", "docs", "--id", "2"]);
    assert!(deleted.contains("documents=2"), "{deleted}");
    let after_delete = ok(&dir, &["query", "--index", "docs", "--text", "walrus"]);
    assert!(!after_delete.contains("id=2"), "{after_delete}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn cli_search_validation_config_ivf_and_error_paths() {
    let dir = temp_dir("errors");
    let missing = fail(&dir, &["query", "--index", "missing", "--text", "x"]);
    assert!(missing.contains("does not exist"), "{missing}");

    let invalid_name = fail(&dir, &["init", "--index", "../bad"]);
    assert!(
        invalid_name.contains("invalid search index name"),
        "{invalid_name}"
    );

    let bad_config = fail(
        &dir,
        &[
            "init", "--index", "bad", "--nprobe", "0", "--metric", "cosine",
        ],
    );
    assert!(bad_config.contains("nprobe"), "{bad_config}");

    ok(
        &dir,
        &[
            "init",
            "--index",
            "ivf",
            "--metric",
            "l2",
            "--clusters",
            "auto",
            "--nprobe",
            "2",
            "--rerank",
            "16",
            "--k1",
            "1.5",
            "--b",
            "0.5",
        ],
    );
    let duplicate = fail(&dir, &["init", "--index", "ivf"]);
    assert!(duplicate.contains("already exists"), "{duplicate}");

    let upsert = ok(
        &dir,
        &[
            "upsert",
            "--index",
            "ivf",
            "--id",
            "a",
            "--text",
            "alpha beta",
            "--vector",
            "[1.0, 0.0]",
        ],
    );
    assert!(upsert.contains("documents=1"), "{upsert}");
    let ivf_hit = ok(
        &dir,
        &[
            "query",
            "--index",
            "ivf",
            "--vector",
            "[1.0, 0.0]",
            "--limit",
            "1",
        ],
    );
    assert!(ivf_hit.contains("id=a"), "{ivf_hit}");
    let empty = fail(&dir, &["query", "--index", "ivf", "--limit", "5"]);
    assert!(empty.contains("requires a vector or text"), "{empty}");
    let bad_dim = fail(&dir, &["query", "--index", "ivf", "--vector", "[1.0]"]);
    assert!(bad_dim.contains("dimension mismatch"), "{bad_dim}");
    let bad_filter = fail(
        &dir,
        &[
            "query", "--index", "ivf", "--text", "alpha", "--filter", "lang = ",
        ],
    );
    assert!(
        bad_filter.contains("expected literal value"),
        "{bad_filter}"
    );
    let missing_doc = fail(&dir, &["delete", "--index", "ivf", "--id", "nope"]);
    assert!(missing_doc.contains("not found"), "{missing_doc}");

    // Corrupt snapshot is rejected with a checksum error.
    std::fs::write(dir.join("search_ivf.snap"), b"not a valid snapshot").unwrap();
    let corrupt = fail(&dir, &["query", "--index", "ivf", "--text", "alpha"]);
    assert!(corrupt.contains("snapshot"), "{corrupt}");

    let _ = std::fs::remove_dir_all(&dir);
}
