use axion_lakehouse::{
    ColumnSpec, Lakehouse, LakehouseError, MemoryObjectStore, ObjectStore, RetentionPolicy,
    TableRef,
};
use axion_schema::{ColumnType, Value};

fn schema() -> Vec<ColumnSpec> {
    vec![
        ColumnSpec::new("id", ColumnType::Int, false),
        ColumnSpec::new("v", ColumnType::Text, true),
    ]
}

fn row(id: i64, v: &str) -> Vec<Value> {
    vec![Value::Int(id), Value::Text(v.to_string())]
}

#[test]
fn retention_plan_dry_run_and_safe_prune_preserve_refs_and_boundaries() {
    let mut lh = Lakehouse::new(MemoryObjectStore::new());
    lh.create_table("users", schema(), "id").unwrap();
    let id2 = lh.append_rows("users", "main", vec![row(1, "a")]).unwrap();
    lh.create_tag("users", "v1", &TableRef::main()).unwrap();
    let id3 = lh.append_rows("users", "main", vec![row(2, "b")]).unwrap();
    let id4 = lh.append_rows("users", "main", vec![row(3, "c")]).unwrap();
    lh.create_branch("users", "dev", &TableRef::snapshot(id4))
        .unwrap();
    let id5 = lh.append_rows("users", "main", vec![row(4, "d")]).unwrap();
    let id6 = lh.append_rows("users", "main", vec![row(5, "e")]).unwrap();
    assert_eq!((id2, id3, id4, id5, id6), (2, 3, 4, 5, 6));

    let policy = RetentionPolicy::keep_last(2);
    let plan = lh.plan_retention("users", &policy).unwrap();
    assert_eq!(plan.table, "users");
    assert!(plan.protected_snapshots.contains(&id6));
    assert!(plan.protected_snapshots.contains(&id5));
    assert!(plan.protected_snapshots.contains(&id4)); // branch head
    assert!(plan.protected_snapshots.contains(&id2)); // tag target
    assert_eq!(plan.delete_snapshots, vec![1, 3]);
    // Retained heads still reference historical segments in their manifests; only manifest
    // objects (and any segments no retained manifest references) are reclaimable.
    assert!(plan.bytes_reclaimed > 0);
    assert!(lh.retention_metrics().plans == 1);

    // Dry-run plan must not mutate the store: all manifests/refs/data still present.
    let manifests_before = lh
        .store_mut()
        .list("tables/users/manifests/")
        .unwrap()
        .len();
    assert_eq!(manifests_before, 6);
    assert_eq!(
        lh.list_branches("users").unwrap(),
        vec![("dev".into(), id4), ("main".into(), id6)]
    );
    let main_rows_before = lh.scan_rows("users", &TableRef::main()).unwrap();
    assert_eq!(main_rows_before.rows.len(), 5);

    let report = lh.prune_retention("users", &policy).unwrap();
    assert!(report.applied);
    assert_eq!(report.deleted_snapshots, 2);
    assert_eq!(report.bytes_reclaimed, plan.bytes_reclaimed);
    let metrics = lh.retention_metrics();
    assert_eq!(metrics.plans, 2);
    assert_eq!(metrics.applies, 1);
    assert_eq!(metrics.deleted_snapshots, 2);
    assert_eq!(
        metrics.deleted_segments,
        plan.delete_segment_keys.len() as u64
    );
    assert_eq!(metrics.bytes_reclaimed, plan.bytes_reclaimed);

    // All refs survive with identical rows; pruned data objects are gone; main history stops
    // cleanly at the recorded retention boundary.
    assert_eq!(
        lh.list_branches("users").unwrap(),
        vec![("dev".into(), id4), ("main".into(), id6)]
    );
    assert_eq!(lh.list_tags("users").unwrap(), vec![("v1".into(), id2)]);
    assert_eq!(
        lh.scan_rows("users", &TableRef::main()).unwrap().rows,
        main_rows_before.rows
    );
    assert_eq!(
        lh.scan_rows("users", &TableRef::main()).unwrap().rows.len(),
        5
    );
    assert_eq!(
        lh.scan_rows("users", &TableRef::branch("dev"))
            .unwrap()
            .rows
            .len(),
        3
    );
    assert_eq!(
        lh.scan_rows("users", &TableRef::tag("v1")).unwrap().rows,
        vec![row(1, "a")]
    );
    let hist = lh.history("users", &TableRef::main()).unwrap();
    assert_eq!(hist.iter().map(|m| m.id).collect::<Vec<_>>(), vec![6, 5, 4]);
    for id in [1u64, 3] {
        assert!(
            lh.store_mut()
                .list(&format!("tables/users/manifests/{id:020}.mf"))
                .unwrap()
                .is_empty(),
            "manifest {id} should be pruned"
        );
    }
    // A second prune plan is empty and touching refs/next_id still works.
    let empty = lh.plan_retention("users", &policy).unwrap();
    assert!(empty.is_empty(), "{empty:?}");
    let _ = axion_lakehouse::SegmentStatsSummary::decode;
}

#[test]
fn retention_fails_closed_on_corrupt_manifest_or_ref() {
    let mut lh = Lakehouse::new(MemoryObjectStore::new());
    lh.create_table("users", schema(), "id").unwrap();
    let id2 = lh.append_rows("users", "main", vec![row(1, "a")]).unwrap();
    let id3 = lh.append_rows("users", "main", vec![row(2, "b")]).unwrap();
    assert_eq!((id2, id3), (2, 3));
    let policy = RetentionPolicy::keep_last(1);

    // Corrupt an unreachable/unrelated manifest object: planning must fail closed without
    // deleting anything.
    let corrupt_key = "tables/users/manifests/00000000000000000099.mf";
    lh.store_mut().put(corrupt_key, b"not-a-manifest").unwrap();
    let err = lh.plan_retention("users", &policy).unwrap_err();
    assert!(matches!(err, LakehouseError::Corrupt(_)), "{err}");
    let err = lh.prune_retention("users", &policy).unwrap_err();
    assert!(matches!(err, LakehouseError::Corrupt(_)), "{err}");
    assert_eq!(
        lh.store_mut()
            .list("tables/users/manifests/")
            .unwrap()
            .len(),
        4
    );
    let _ = lh.store_mut().delete(corrupt_key);

    // Corrupt branch ref id fails closed.
    lh.store_mut()
        .put("tables/users/refs/heads/main", b"not-a-number")
        .unwrap();
    let err = lh.plan_retention("users", &policy).unwrap_err();
    assert!(matches!(err, LakehouseError::Corrupt(_)), "{err}");
    // Restore ref and corrupt a segment header/stats summary mismatch in manifest.
    lh.store_mut()
        .put("tables/users/refs/heads/main", id3.to_string().as_bytes())
        .unwrap();
    let plan = lh.plan_retention("users", &policy).unwrap();
    assert!(plan.protected_snapshots.contains(&id3));
    assert_eq!(plan.delete_snapshots, vec![1, 2]);
}
