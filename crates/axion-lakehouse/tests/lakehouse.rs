mod common;

use axion_columnar::{AggFunc, ColumnPredicate, FilterExpr};
use axion_hal::{Environment, FaultConfig, SimEnv, StorageFile};
use axion_lakehouse::{
    rows_from_batch, ColumnSpec, EnvObjectStore, Lakehouse, LakehouseError, LocalObjectStore,
    MemoryObjectStore, MutationKind, ObjectMeta, ObjectStore, StoreError, TableRef,
};
use axion_schema::{ColumnType, Value};

fn users_schema() -> Vec<ColumnSpec> {
    vec![
        ColumnSpec::new("id", ColumnType::Int, false),
        ColumnSpec::new("name", ColumnType::Text, false),
        ColumnSpec::new("score", ColumnType::Float, true),
    ]
}

fn user(id: i64, name: &str, score: Option<f64>) -> Vec<Value> {
    vec![
        Value::Int(id),
        Value::Text(name.to_string()),
        score.map(Value::Float).unwrap_or(Value::Null),
    ]
}

fn ids(rows: &[Vec<Value>]) -> Vec<i64> {
    rows.iter()
        .map(|r| match r[0] {
            Value::Int(v) => v,
            _ => panic!("id not int"),
        })
        .collect()
}

#[test]
fn append_scan_is_deterministically_sorted_and_rejects_duplicates() {
    let mut lh = Lakehouse::new(MemoryObjectStore::new());
    lh.create_table("users", users_schema(), "id").unwrap();
    assert!(matches!(
        lh.create_table("users", users_schema(), "id").unwrap_err(),
        LakehouseError::AlreadyExists(_)
    ));

    let manifest_id = lh
        .append_rows(
            "users",
            "main",
            vec![
                user(30, "carol", Some(3.0)),
                user(10, "alice", Some(1.0)),
                user(20, "bob", None),
            ],
        )
        .unwrap();
    assert_eq!(manifest_id, 2);
    let scan = lh.scan_rows("users", &TableRef::main()).unwrap();
    assert_eq!(ids(&scan.rows), vec![10, 20, 30]);
    assert_eq!(scan.rows[1], user(20, "bob", None));

    assert_eq!(
        lh.append_rows("users", "main", vec![user(20, "dup", None)])
            .unwrap_err(),
        LakehouseError::DuplicateKey
    );
    assert_eq!(
        lh.append_rows(
            "users",
            "main",
            vec![user(40, "a", None), user(40, "b", None)]
        )
        .unwrap_err(),
        LakehouseError::DuplicateKey
    );
    // Failed append did not change the table.
    assert_eq!(
        ids(&lh.scan_rows("users", &TableRef::main()).unwrap().rows),
        vec![10, 20, 30]
    );
}

#[test]
fn upsert_delete_and_empty_mutations() {
    let mut lh = Lakehouse::new(MemoryObjectStore::new());
    lh.create_table("users", users_schema(), "id").unwrap();
    lh.append_rows(
        "users",
        "main",
        vec![
            user(1, "a", Some(1.0)),
            user(2, "b", Some(2.0)),
            user(3, "c", Some(3.0)),
        ],
    )
    .unwrap();
    let original_snapshot = lh.resolve_manifest("users", &TableRef::main()).unwrap().id;
    assert_eq!(original_snapshot, 2);

    let upsert_id = lh
        .upsert_rows(
            "users",
            "main",
            vec![
                user(2, "b2", Some(20.0)),
                user(5, "e", None),
                user(2, "b3", Some(21.0)),
            ],
        )
        .unwrap();
    assert_eq!(upsert_id, 3);
    let scan = lh.scan_rows("users", &TableRef::main()).unwrap();
    assert_eq!(ids(&scan.rows), vec![1, 2, 3, 5]);
    assert_eq!(scan.rows[1], user(2, "b3", Some(21.0)));

    let delete_id = lh
        .delete_keys(
            "users",
            "main",
            vec![Value::Int(1), Value::Int(9), Value::Int(3)],
        )
        .unwrap();
    assert_eq!(delete_id, 4);
    let scan = lh.scan_rows("users", &TableRef::main()).unwrap();
    assert_eq!(ids(&scan.rows), vec![2, 5]);
    assert_eq!(scan.rows[0], user(2, "b3", Some(21.0)));

    // Time travel to the original snapshot still sees deleted/overwritten rows.
    let old = lh
        .scan_rows("users", &TableRef::snapshot(original_snapshot))
        .unwrap();
    assert_eq!(ids(&old.rows), vec![1, 2, 3]);
    assert_eq!(old.rows[1], user(2, "b", Some(2.0)));

    // Empty mutations return current head without creating a new manifest.
    assert_eq!(
        lh.append_rows("users", "main", vec![]).unwrap(),
        lh.resolve_manifest("users", &TableRef::main()).unwrap().id
    );
    assert_eq!(
        lh.delete_keys("users", "main", vec![]).unwrap(),
        lh.resolve_manifest("users", &TableRef::main()).unwrap().id
    );

    // Invalid delete key and row validation errors.
    assert!(matches!(
        lh.delete_keys("users", "main", vec![Value::Text("bad".to_string())])
            .unwrap_err(),
        LakehouseError::Schema(_)
    ));
    assert!(matches!(
        lh.upsert_rows(
            "users",
            "main",
            vec![vec![Value::Int(1), Value::Null, Value::Null]]
        )
        .unwrap_err(),
        LakehouseError::Schema(_)
    ));
    assert!(matches!(
        lh.upsert_rows("users", "main", vec![vec![Value::Int(1)]])
            .unwrap_err(),
        LakehouseError::InvalidInput(_)
    ));
}

#[test]
fn branches_tags_and_history() {
    let mut lh = Lakehouse::new(MemoryObjectStore::new());
    lh.create_table("users", users_schema(), "id").unwrap();
    lh.append_rows(
        "users",
        "main",
        vec![user(1, "a", Some(1.0)), user(2, "b", Some(2.0))],
    )
    .unwrap();
    let v1 = lh.resolve_manifest("users", &TableRef::main()).unwrap().id;

    lh.create_tag("users", "v1", &TableRef::snapshot(v1))
        .unwrap();
    lh.create_branch("users", "dev", &TableRef::tag("v1"))
        .unwrap();
    assert!(matches!(
        lh.create_tag("users", "v1", &TableRef::main()).unwrap_err(),
        LakehouseError::AlreadyExists(_)
    ));
    assert!(matches!(
        lh.create_branch("users", "dev", &TableRef::main())
            .unwrap_err(),
        LakehouseError::AlreadyExists(_)
    ));

    lh.append_rows("users", "main", vec![user(3, "c", Some(3.0))])
        .unwrap();
    lh.upsert_rows(
        "users",
        "dev",
        vec![user(2, "b-dev", Some(99.0)), user(4, "d", None)],
    )
    .unwrap();

    let main = lh.scan_rows("users", &TableRef::main()).unwrap();
    assert_eq!(ids(&main.rows), vec![1, 2, 3]);
    let dev = lh.scan_rows("users", &TableRef::branch("dev")).unwrap();
    assert_eq!(ids(&dev.rows), vec![1, 2, 4]);
    assert_eq!(dev.rows[1], user(2, "b-dev", Some(99.0)));
    let tagged = lh.scan_rows("users", &TableRef::tag("v1")).unwrap();
    assert_eq!(ids(&tagged.rows), vec![1, 2]);
    assert_eq!(tagged.rows[1], user(2, "b", Some(2.0)));

    let branches = lh.list_branches("users").unwrap();
    assert_eq!(branches.len(), 2);
    assert!(branches.iter().any(|(n, _)| n == "main"));
    let dev_head = branches.iter().find(|(n, _)| n == "dev").unwrap().1;
    let tags = lh.list_tags("users").unwrap();
    assert_eq!(tags, vec![("v1".to_string(), v1)]);

    let history = lh.history("users", &TableRef::branch("dev")).unwrap();
    assert_eq!(history[0].id, dev_head);
    assert_eq!(history[0].parent, Some(v1));
    assert_eq!(history.last().unwrap().id, 1);
    assert_eq!(history.last().unwrap().parent, None);
    assert_eq!(history.len(), 3);

    // Unknown refs are not found.
    assert!(matches!(
        lh.scan_rows("users", &TableRef::tag("nope")).unwrap_err(),
        LakehouseError::NotFound(_)
    ));
    assert!(matches!(
        lh.scan_rows("users", &TableRef::branch("nope"))
            .unwrap_err(),
        LakehouseError::NotFound(_)
    ));
}

#[test]
fn schema_evolution_adds_columns_with_defaults() {
    let mut lh = Lakehouse::new(MemoryObjectStore::new());
    lh.create_table("users", users_schema(), "id").unwrap();
    lh.append_rows("users", "main", vec![user(1, "a", Some(1.0))])
        .unwrap();
    let old_snapshot = lh.resolve_manifest("users", &TableRef::main()).unwrap().id;

    let mut tag_col = ColumnSpec::new("tag", ColumnType::Text, true);
    tag_col.default = Some(Value::Text("new".to_string()));
    lh.add_column("users", "main", tag_col).unwrap();
    lh.add_column(
        "users",
        "main",
        ColumnSpec::new("extra", ColumnType::Int, false).with_default(Value::Int(7)),
    )
    .unwrap();

    let scan = lh.scan_rows("users", &TableRef::main()).unwrap();
    assert_eq!(scan.schema.len(), 5);
    assert_eq!(
        scan.rows[0],
        vec![
            Value::Int(1),
            Value::Text("a".to_string()),
            Value::Float(1.0),
            Value::Text("new".to_string()),
            Value::Int(7),
        ]
    );

    lh.append_rows(
        "users",
        "main",
        vec![vec![
            Value::Int(2),
            Value::Text("b".to_string()),
            Value::Null,
            Value::Text("custom".to_string()),
            Value::Int(9),
        ]],
    )
    .unwrap();
    lh.upsert_rows(
        "users",
        "main",
        vec![vec![
            Value::Int(1),
            Value::Text("a2".to_string()),
            Value::Float(2.0),
            Value::Text("changed".to_string()),
            Value::Int(5),
        ]],
    )
    .unwrap();
    let scan = lh.scan_rows("users", &TableRef::main()).unwrap();
    assert_eq!(scan.rows[1][3], Value::Text("custom".to_string()));
    assert_eq!(scan.rows[0][3], Value::Text("changed".to_string()));

    // Old snapshot retains the old schema and values.
    let old = lh
        .scan_rows("users", &TableRef::snapshot(old_snapshot))
        .unwrap();
    assert_eq!(old.schema.len(), 3);
    assert_eq!(old.rows[0], user(1, "a", Some(1.0)));

    assert!(matches!(
        lh.add_column(
            "users",
            "main",
            ColumnSpec::new("name", ColumnType::Text, true)
        )
        .unwrap_err(),
        LakehouseError::Schema(_)
    ));
    assert!(matches!(
        lh.add_column(
            "users",
            "main",
            ColumnSpec::new("req", ColumnType::Int, false)
        )
        .unwrap_err(),
        LakehouseError::Schema(_)
    ));
}

#[test]
fn filter_projection_and_aggregate() {
    let mut lh = Lakehouse::new(MemoryObjectStore::new());
    lh.create_table("users", users_schema(), "id").unwrap();
    lh.append_rows(
        "users",
        "main",
        vec![
            user(1, "alice", Some(50.0)),
            user(2, "bob", Some(75.0)),
            user(3, "carol", Some(25.0)),
            user(4, "dave", Some(100.0)),
        ],
    )
    .unwrap();

    let projection = vec!["name".to_string(), "score".to_string()];
    let filter = FilterExpr::pred(ColumnPredicate::Gt(0, Value::Int(1)));
    let batch = lh
        .scan_batch("users", &TableRef::main(), Some(&filter), Some(&projection))
        .unwrap();
    assert_eq!(
        batch
            .schema
            .iter()
            .map(|(n, _)| n.as_str())
            .collect::<Vec<_>>(),
        vec!["name", "score"]
    );
    assert_eq!(batch.num_rows, 3);
    let rows = rows_from_batch(&batch);
    assert_eq!(
        rows[0],
        vec![Value::Text("bob".to_string()), Value::Float(75.0)]
    );
    assert_eq!(
        rows[2],
        vec![Value::Text("dave".to_string()), Value::Float(100.0)]
    );

    let compound = FilterExpr::and(vec![
        FilterExpr::pred(ColumnPredicate::Ge(2, Value::Float(50.0))),
        FilterExpr::pred(ColumnPredicate::Le(0, Value::Int(3))),
    ]);
    let batch = lh
        .scan_batch("users", &TableRef::main(), Some(&compound), None)
        .unwrap();
    assert_eq!(ids(&rows_from_batch(&batch)), vec![1, 2]);

    let all = lh
        .aggregate(
            "users",
            &TableRef::main(),
            None,
            &[
                AggFunc::Count,
                AggFunc::Sum(2),
                AggFunc::Min(0),
                AggFunc::Max(2),
                AggFunc::Avg(2),
            ],
        )
        .unwrap();
    assert_eq!(all[0], Value::Int(4));
    assert_eq!(all[1], Value::Float(250.0));
    assert_eq!(all[2], Value::Int(1));
    assert_eq!(all[3], Value::Float(100.0));
    assert_eq!(all[4], Value::Float(62.5));

    let filtered = lh
        .aggregate(
            "users",
            &TableRef::main(),
            Some(&FilterExpr::pred(ColumnPredicate::Gt(0, Value::Int(2)))),
            &[AggFunc::Count, AggFunc::Sum(2), AggFunc::Min(0)],
        )
        .unwrap();
    assert_eq!(
        filtered,
        vec![Value::Int(2), Value::Float(125.0), Value::Int(3)]
    );

    assert!(matches!(
        lh.scan_batch(
            "users",
            &TableRef::main(),
            None,
            Some(&["missing".to_string()])
        )
        .unwrap_err(),
        LakehouseError::Schema(_)
    ));
}

#[test]
fn local_store_reopen_persists_tables_branches_tags_and_evolved_schema() {
    let dir = common::temp_dir("lakehouse-reopen");
    {
        let store = LocalObjectStore::open(&dir).unwrap();
        let mut lh = Lakehouse::new(store);
        lh.create_table("users", users_schema(), "id").unwrap();
        lh.append_rows("users", "main", vec![user(1, "a", Some(1.0))])
            .unwrap();
        lh.create_tag("users", "v1", &TableRef::main()).unwrap();
        lh.create_branch("users", "dev", &TableRef::tag("v1"))
            .unwrap();
        lh.upsert_rows(
            "users",
            "dev",
            vec![user(1, "dev", Some(2.0)), user(2, "x", None)],
        )
        .unwrap();
        lh.add_column(
            "users",
            "main",
            ColumnSpec::new("kind", ColumnType::Text, true)
                .with_default(Value::Text("old".to_string())),
        )
        .unwrap();
        lh.append_rows(
            "users",
            "main",
            vec![vec![
                Value::Int(3),
                Value::Text("c".to_string()),
                Value::Float(3.0),
                Value::Text("new".to_string()),
            ]],
        )
        .unwrap();
    }
    {
        let store = LocalObjectStore::open(&dir).unwrap();
        let mut lh = Lakehouse::new(store);
        let main = lh.scan_rows("users", &TableRef::main()).unwrap();
        assert_eq!(ids(&main.rows), vec![1, 3]);
        assert_eq!(main.rows[0][3], Value::Text("old".to_string()));
        assert_eq!(main.rows[1][3], Value::Text("new".to_string()));
        let dev = lh.scan_rows("users", &TableRef::branch("dev")).unwrap();
        assert_eq!(ids(&dev.rows), vec![1, 2]);
        assert_eq!(dev.schema.len(), 3);
        assert_eq!(dev.rows[0], user(1, "dev", Some(2.0)));
        let v1 = lh.scan_rows("users", &TableRef::tag("v1")).unwrap();
        assert_eq!(v1.rows, vec![user(1, "a", Some(1.0))]);

        // Writes after reopen advance the persisted id counter.
        let next = lh
            .append_rows(
                "users",
                "main",
                vec![vec![
                    Value::Int(4),
                    Value::Text("d".to_string()),
                    Value::Float(4.0),
                    Value::Text("post-reopen".to_string()),
                ]],
            )
            .unwrap();
        assert_eq!(next, 6);
        assert_eq!(
            ids(&lh.scan_rows("users", &TableRef::main()).unwrap().rows),
            vec![1, 3, 4]
        );

        // Verify immutable index epochs exist and decode.
        let manifest = lh.manifest_at("users", next).unwrap();
        assert_eq!(manifest.segments.len(), 3);
        assert_eq!(manifest.indexes.len(), 3);
        let idx_bytes = lh.store_mut().get(&manifest.indexes[2].key).unwrap();
        let idx = axion_lakehouse::IndexFile::decode(&idx_bytes).unwrap();
        assert_eq!(idx.epoch, next);
        assert_eq!(idx.entries.len(), 1);
        let last_seg = &manifest.segments[2];
        assert_eq!(last_seg.kind, MutationKind::Insert);
        assert_eq!(last_seg.epoch, next);
        assert!(last_seg.min_key.is_some());
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn malformed_manifest_and_segment_objects_are_reported() {
    let mut lh = Lakehouse::new(MemoryObjectStore::new());
    lh.create_table("users", users_schema(), "id").unwrap();
    lh.append_rows("users", "main", vec![user(1, "a", Some(1.0))])
        .unwrap();
    let manifest = lh.resolve_manifest("users", &TableRef::main()).unwrap();

    let segment_key = manifest.segments[0].key.clone();
    let saved = lh.store_mut().get(&segment_key).unwrap();
    lh.store_mut().put(&segment_key, b"not-a-segment").unwrap();
    assert!(matches!(
        lh.scan_rows("users", &TableRef::main()).unwrap_err(),
        LakehouseError::Corrupt(_)
    ));
    lh.store_mut().put(&segment_key, &saved).unwrap();

    let manifest_key = "tables/users/manifests/00000000000000000002.mf";
    lh.store_mut().put(manifest_key, b"not-a-manifest").unwrap();
    assert!(matches!(
        lh.scan_rows("users", &TableRef::main()).unwrap_err(),
        LakehouseError::Corrupt(_)
    ));

    // Missing segment is reported as NotFound.
    let manifest = lh.manifest_at("users", 1).unwrap();
    assert!(manifest.segments.is_empty());
    lh.store_mut().delete(&segment_key).unwrap();
    lh.store_mut().put(manifest_key, b"garbage").unwrap();
    // Replace main ref to point at a valid manifest whose segment is gone.
    let mut fixed = manifest.clone();
    fixed.id = 3;
    fixed.parent = Some(1);
    fixed.segments.push(axion_lakehouse::SegmentRef {
        key: "missing.seg".to_string(),
        epoch: 9,
        row_count: 0,
        kind: MutationKind::Insert,
        min_key: None,
        max_key: None,
        stats: None,
    });
    lh.store_mut()
        .put(
            "tables/users/manifests/00000000000000000003.mf",
            &fixed.encode(),
        )
        .unwrap();
    lh.store_mut()
        .put("tables/users/refs/heads/main", b"3")
        .unwrap();
    assert!(matches!(
        lh.scan_rows("users", &TableRef::main()).unwrap_err(),
        LakehouseError::Store(StoreError::NotFound) | LakehouseError::NotFound(_)
    ));
}

// Wrapper store injecting branch-ref CAS conflicts to verify manifest conflict retry.
struct ConflictStore {
    inner: MemoryObjectStore,
    conflicts_left: usize,
    fail_suffix: String,
}

impl ObjectStore for ConflictStore {
    fn put(&mut self, key: &str, data: &[u8]) -> Result<u64, StoreError> {
        self.inner.put(key, data)
    }
    fn put_if_absent(&mut self, key: &str, data: &[u8]) -> Result<Option<u64>, StoreError> {
        self.inner.put_if_absent(key, data)
    }
    fn cas(&mut self, key: &str, expected: Option<u64>, data: &[u8]) -> Result<u64, StoreError> {
        if self.conflicts_left > 0 && key.ends_with(&self.fail_suffix) {
            self.conflicts_left -= 1;
            let actual = self.inner.head(key).ok().map(|m| m.version);
            return Err(StoreError::Conflict { expected, actual });
        }
        self.inner.cas(key, expected, data)
    }
    fn get(&mut self, key: &str) -> Result<Vec<u8>, StoreError> {
        self.inner.get(key)
    }
    fn get_range(&mut self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>, StoreError> {
        self.inner.get_range(key, offset, len)
    }
    fn head(&mut self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key)
    }
    fn list(&mut self, prefix: &str) -> Result<Vec<ObjectMeta>, StoreError> {
        self.inner.list(prefix)
    }
    fn delete(&mut self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key)
    }
}

#[test]
fn manifest_branch_cas_conflict_retries_without_losing_or_duplicating_rows() {
    let store = ConflictStore {
        inner: MemoryObjectStore::new(),
        conflicts_left: 2,
        fail_suffix: "/refs/heads/main".to_string(),
    };
    let mut lh = Lakehouse::new(store);
    lh.create_table("users", users_schema(), "id").unwrap();
    let id = lh
        .append_rows("users", "main", vec![user(1, "a", Some(1.0))])
        .unwrap();
    assert_eq!(id, 4);
    assert_eq!(lh.store().conflicts_left, 0);
    let scan = lh.scan_rows("users", &TableRef::main()).unwrap();
    assert_eq!(scan.rows, vec![user(1, "a", Some(1.0))]);
    // Two conflicted attempts left orphan immutable manifests/segments, but lineage is clean.
    let history = lh.history("users", &TableRef::main()).unwrap();
    assert_eq!(history.iter().map(|m| m.id).collect::<Vec<_>>(), vec![4, 1]);
    let orphans = lh.store_mut().list("tables/users/manifests/").unwrap();
    assert_eq!(orphans.len(), 4); // ids 1..4 written; ids 2 and 3 orphaned by lost CAS
}

#[test]
fn sim_env_crash_preserves_committed_table_state() {
    let mut lh = Lakehouse::new(EnvObjectStore::new(SimEnv::new(7, FaultConfig::lossless())));
    lh.create_table("users", users_schema(), "id").unwrap();
    lh.append_rows("users", "main", vec![user(1, "a", Some(1.0))])
        .unwrap();

    // Simulate a torn/uncommitted metadata overwrite before crash.
    {
        let mut file = lh
            .store_mut()
            .env_mut()
            .open_file("tables/users/refs/heads/main")
            .unwrap();
        file.write_all_at(0, b"999").unwrap();
    }
    lh.store_mut().env_mut().crash();

    let scan = lh.scan_rows("users", &TableRef::main()).unwrap();
    assert_eq!(scan.rows, vec![user(1, "a", Some(1.0))]);
    lh.append_rows("users", "main", vec![user(2, "b", None)])
        .unwrap();
    lh.store_mut().env_mut().crash();
    let scan = lh.scan_rows("users", &TableRef::main()).unwrap();
    assert_eq!(ids(&scan.rows), vec![1, 2]);
}
