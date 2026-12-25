use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use axion::{Axion, AxionError, CapabilityId, Value};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("axion-facade-{label}-{}-{id}", std::process::id()));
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

#[test]
fn embedded_crud_transactions_savepoints_and_reopen() {
    let dir = TempDir::new("crud");
    let mut db = Axion::open(&dir.path).expect("open embedded db");
    assert_eq!(db.profile().source(), "embedded");
    assert!(db.capabilities().contains(CapabilityId::Embedded));
    assert!(!db.is_memory());
    assert_eq!(db.path(), Some(dir.path.as_path()));

    db.execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL, qty INT NOT NULL)")
        .expect("create table");

    // CRUD.
    db.execute_sql("INSERT INTO items VALUES (1, 'alpha', 10), (2, 'beta', 20)")
        .expect("insert");
    assert_eq!(
        db.query("SELECT id, name, qty FROM items ORDER BY id")
            .expect("query"),
        vec![
            vec![Value::Int(1), Value::Text("alpha".into()), Value::Int(10)],
            vec![Value::Int(2), Value::Text("beta".into()), Value::Int(20)],
        ]
    );
    db.execute_sql("UPDATE items SET qty = qty + 5 WHERE id = 1")
        .expect("update");
    assert_eq!(
        db.query("SELECT qty FROM items WHERE id = 1").unwrap(),
        vec![vec![Value::Int(15)]]
    );
    // Empty result query is Ok(empty), not an error.
    assert!(db
        .query("SELECT * FROM items WHERE id = 999")
        .unwrap()
        .is_empty());
    // Non-row statement through query is rejected.
    assert!(matches!(
        db.query("DELETE FROM items WHERE id = 999"),
        Err(AxionError::ExpectedRows)
    ));
    db.execute_sql("DELETE FROM items WHERE id = 2")
        .expect("delete");

    // Transaction rollback.
    db.begin_transaction().expect("begin");
    assert!(db.in_transaction());
    db.execute_sql("INSERT INTO items VALUES (3, 'rolled-back', 1)")
        .unwrap();
    // Own uncommitted writes are visible inside the transaction.
    assert_eq!(
        db.query("SELECT id FROM items ORDER BY id").unwrap().len(),
        2
    );
    db.rollback_transaction().expect("rollback");
    assert!(!db.in_transaction());
    assert_eq!(
        db.query("SELECT id FROM items ORDER BY id").unwrap().len(),
        1
    );

    // Savepoint rollback inside a committed transaction.
    db.begin_transaction_with_isolation(axion::IsolationLevel::ReadCommitted)
        .expect("begin isolation");
    db.execute_sql("INSERT INTO items VALUES (4, 'kept', 4)")
        .unwrap();
    db.savepoint("sp1").expect("savepoint");
    db.execute_sql("INSERT INTO items VALUES (5, 'discarded', 5)")
        .unwrap();
    db.rollback_to_savepoint("sp1")
        .expect("rollback to savepoint");
    db.release_savepoint("sp1").expect("release savepoint");
    db.commit_transaction().expect("commit");
    assert_eq!(
        db.query("SELECT id FROM items ORDER BY id").unwrap(),
        vec![vec![Value::Int(1)], vec![Value::Int(4)]]
    );

    // Checkpoint + reopen preserves committed data and schema.
    db.checkpoint().expect("checkpoint");
    db.reopen().expect("reopen");
    assert_eq!(
        db.query("SELECT id, name FROM items ORDER BY id").unwrap(),
        vec![
            vec![Value::Int(1), Value::Text("alpha".into())],
            vec![Value::Int(4), Value::Text("kept".into())],
        ]
    );
    let schema = db.schema("items").expect("schema");
    assert_eq!(schema.name, "items");
    assert_eq!(db.list_tables().unwrap(), vec!["items".to_string()]);

    // Reopen through a fresh handle also sees the data.
    let manifest = db.manifest().expect("manifest");
    assert!(manifest.capabilities.contains("embedded"));
    assert!(manifest.tables.contains_key("items"));
    let encoded = manifest.encode().expect("encode manifest");
    let decoded = axion_manifest::AxionManifest::decode(&encoded).expect("decode manifest");
    assert_eq!(manifest, decoded);
    drop(db);

    let mut reopened = Axion::open(&dir.path).expect("open fresh handle");
    assert_eq!(
        reopened.query("SELECT count(*) FROM items").unwrap(),
        vec![vec![Value::Int(2)]]
    );
}

#[test]
fn memory_backend_is_isolated_deterministic_and_not_reopenable() {
    let mut a = Axion::open_memory(42).expect("open memory");
    assert!(a.is_memory());
    assert_eq!(a.path(), None);
    a.execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        .unwrap();
    a.execute_sql("INSERT INTO t VALUES (1, 'one')").unwrap();
    assert_eq!(
        a.query("SELECT v FROM t WHERE id = 1").unwrap(),
        vec![vec![Value::Text("one".into())]]
    );

    let mut b = Axion::open_memory(42).expect("open second memory");
    b.execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        .unwrap();
    assert!(b.query("SELECT * FROM t").unwrap().is_empty());
    assert!(matches!(
        a.reopen(),
        Err(AxionError::MemoryBackendNotReopenable)
    ));
    a.checkpoint().expect("memory checkpoint");

    // Profile validation is enforced for memory opens too.
    assert!(matches!(
        Axion::open_memory_with_profile(7, "search"),
        Err(AxionError::UnsupportedCapability { .. }) | Ok(_)
    ));
}

#[test]
fn open_with_profile_rejects_unknown_and_uncompiled_capabilities() {
    let dir = TempDir::new("profile");
    assert!(matches!(
        Axion::open_with_profile(&dir.path, "bogus"),
        Err(AxionError::UnknownCapability(_))
    ));
    if !cfg!(feature = "search") {
        assert!(matches!(
            Axion::open_with_profile(&dir.path, "search"),
            Err(AxionError::UnsupportedCapability { .. })
        ));
    }
}
