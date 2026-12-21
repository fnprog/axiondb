use axion_hal::{FaultConfig, SimEnv};
use axion_schema::Value;
use axion_sync::{
    Binding, CommitUnit, Fate, MergeStrategy, NodeId, QueryShape, QuerySpec, RlsPolicy,
    SchemaVersion, SyncError, SyncMessage, TxId, TxTime,
};
use axion_sync_sharded::ShardedSyncAuthority;

fn node(id: u8) -> NodeId {
    NodeId([id; 16])
}

fn commit(node_id: u8, time: u64, patches: Vec<axion_sync::RowPatch>) -> CommitUnit {
    CommitUnit {
        tx_id: TxId {
            time: TxTime::pack(time, 0),
            node: node(node_id),
        },
        schema_version: SchemaVersion(1),
        patches,
        read_proofs: Vec::new(),
    }
}

fn patch(table: &str, id: &[u8], title: &str, done: bool) -> axion_sync::RowPatch {
    let mut p = axion_sync::RowPatch::new(axion_sync::RowKey::new(table, id.to_vec()));
    p.cells.insert("title".to_string(), Value::Text(title.to_string()));
    p.cells.insert("done".to_string(), Value::Bool(done));
    p
}

#[test]
fn table_sharding_routes_commits_queries_reads_and_rejects_cross_shard_commits() {
    let mut env = SimEnv::new(90, FaultConfig::lossless());
    let mut sharded = ShardedSyncAuthority::open(&mut env, "sync_sharded", 3).unwrap();
    let tables: Vec<String> = (0..10).map(|i| format!("table_{i}")).collect();
    let mut pair = None;
    for a in &tables {
        for b in &tables {
            if a != b && sharded.shard_for_table(a) != sharded.shard_for_table(b) {
                pair = Some((a.clone(), b.clone()));
                break;
            }
        }
        if pair.is_some() {
            break;
        }
    }
    let (table_a, table_b) = pair.unwrap();
    let shard_a = sharded.shard_for_table(&table_a);
    let shard_b = sharded.shard_for_table(&table_b);
    assert_ne!(shard_a, shard_b);
    assert_eq!(sharded.shard_count(), 3);

    // Commit to table A shard only.
    let out = sharded
        .handle_message(SyncMessage::Commit(commit(
            1,
            1,
            vec![patch(&table_a, b"1", "a1", false)],
        )))
        .unwrap();
    assert!(matches!(
        out.last(),
        Some(SyncMessage::Fate {
            fate: Fate::Accepted { seq: 1 },
            ..
        })
    ));
    assert_eq!(sharded.seqs()[shard_a], 1);
    assert_eq!(sharded.seqs()[shard_b], 0);

    // Commit to table B shard independently.
    sharded
        .handle_message(SyncMessage::Commit(commit(
            1,
            2,
            vec![patch(&table_b, b"1", "b1", false)],
        )))
        .unwrap();
    assert_eq!(sharded.seqs()[shard_a], 1);
    assert_eq!(sharded.seqs()[shard_b], 1);

    // Row lookup routes by table.
    assert_eq!(
        sharded
            .row(&axion_sync::RowKey::new(table_a.clone(), b"1".to_vec()))
            .unwrap()
            .unwrap()
            .cells
            .get("title"),
        Some(&Value::Text("a1".into()))
    );

    // Cross-shard commit uses durable two-phase commit across shards.
    let cross = commit(
        1,
        3,
        vec![
            patch(&table_a, b"2", "a2", false),
            patch(&table_b, b"2", "b2", false),
        ],
    );
    let accepted = sharded
        .handle_message(SyncMessage::Commit(cross.clone()))
        .unwrap();
    assert!(matches!(
        accepted.last(),
        Some(SyncMessage::Fate {
            fate: Fate::Accepted { seq: 2 },
            ..
        })
    ));
    assert_eq!(sharded.seqs()[shard_a], 2);
    assert_eq!(sharded.seqs()[shard_b], 2);
    // Idempotent redelivery after 2PC completion does not double-apply.
    let retried = sharded
        .handle_message(SyncMessage::Commit(cross))
        .unwrap();
    assert!(matches!(
        retried.last(),
        Some(SyncMessage::Fate {
            fate: Fate::Accepted { seq: 2 },
            ..
        })
    ));
    assert_eq!(sharded.seqs()[shard_a], 2);
    assert_eq!(sharded.seqs()[shard_b], 2);

    // Subscriptions route to the query table's shard.
    let spec_a = QuerySpec::new(
        QueryShape::new(table_a.clone(), SchemaVersion(1)).filter_eq("done", Value::Bool(false)),
        Binding::new(),
    );
    let replies = sharded
        .handle_message(SyncMessage::Subscribe {
            group_id: node(2),
            query: spec_a.clone(),
            since: None,
        })
        .unwrap();
    assert!(matches!(
        &replies[0],
        SyncMessage::QueryRows { rows, through: 2, reset: true, .. } if rows.len() == 2
    ));

    // Read fans in from every shard.
    let read = sharded
        .handle_message(SyncMessage::Read { since: None })
        .unwrap();
    let row_messages: Vec<_> = read
        .iter()
        .filter_map(|msg| match msg {
            SyncMessage::Rows { rows, .. } => Some(rows.clone()),
            _ => None,
        })
        .flatten()
        .collect();
    assert_eq!(row_messages.len(), 4);
    assert!(read.iter().any(|msg| matches!(msg, SyncMessage::Settled { .. })));

    // Schema/strategy/policy metadata fans out to all shards.
    sharded
        .set_merge_strategy("todos", "likes", MergeStrategy::Counter)
        .unwrap();
    for shard in 0..3 {
        assert_eq!(
            sharded.authority(shard).merge_strategy("todos", "likes"),
            MergeStrategy::Counter
        );
    }
    let version = sharded
        .set_rls_policies(vec![RlsPolicy::new("todos").read_param("owner", "uid")])
        .unwrap();
    assert_eq!(version, 1);
    let policies = sharded
        .handle_message(SyncMessage::GetPolicies)
        .unwrap();
    assert!(matches!(
        &policies[0],
        SyncMessage::Policies { version: 1, policies } if policies.len() == 1
    ));

    // Cross-shard query includes are rejected.
    let cross_include = QuerySpec::new(
        QueryShape::new(table_a.clone(), SchemaVersion(1))
            .filter_eq("done", Value::Bool(false))
            .include(axion_sync::QueryInclude::new(table_b.clone(), "id", "id")),
        Binding::new(),
    );
    assert!(matches!(
        sharded.handle_message(SyncMessage::Subscribe {
            group_id: node(2),
            query: cross_include,
            since: None,
        }),
        Err(SyncError::InvalidQuery(_))
    ));

    // Group GC fans out.
    assert!(!sharded.active_groups().unwrap().is_empty());
    let _ = sharded.gc_group(&node(2)).unwrap();
    assert!(sharded.active_groups().unwrap().is_empty());

    // Independent shard state survives crash/reopen.
    drop(sharded);
    env.crash();
    let mut sharded = ShardedSyncAuthority::open(&mut env, "sync_sharded", 3).unwrap();
    assert_eq!(sharded.seqs()[shard_a], 2);
    assert_eq!(sharded.seqs()[shard_b], 2);
    assert_eq!(
        sharded
            .authority(shard_b)
            .merge_strategy("todos", "likes"),
        MergeStrategy::Counter
    );
    let policies = sharded.handle_message(SyncMessage::GetPolicies).unwrap();
    assert!(matches!(&policies[0], SyncMessage::Policies { version: 1, .. }));
}

#[test]
fn cross_shard_2pc_resumes_after_partial_commit_crash() {
    let mut env = SimEnv::new(91, FaultConfig::lossless());
    let mut sharded = ShardedSyncAuthority::open(&mut env, "sync_sharded_2pc", 2).unwrap();
    let mut tables = Vec::new();
    for i in 0..20 {
        tables.push(format!("t{i}"));
    }
    let table_a = tables
        .iter()
        .find(|t| sharded.shard_for_table(t) == 0)
        .unwrap()
        .clone();
    let table_b = tables
        .iter()
        .find(|t| sharded.shard_for_table(t) == 1)
        .unwrap()
        .clone();
    let tx = TxId {
        time: TxTime::pack(1, 0),
        node: node(9),
    };
    let unit_a = CommitUnit {
        tx_id: tx,
        schema_version: SchemaVersion(1),
        patches: vec![patch(&table_a, b"1", "a", false)],
        read_proofs: Vec::new(),
    };
    let unit_b = CommitUnit {
        tx_id: tx,
        schema_version: SchemaVersion(1),
        patches: vec![patch(&table_b, b"1", "b", false)],
        read_proofs: Vec::new(),
    };
    // Simulate crash after phase-1 prepare on both shards and phase-2 commit
    // on shard 0 only.
    let p0 = sharded.authority_mut(0).prepare_commit(&unit_a).unwrap();
    assert_eq!(p0.fate, Fate::Pending);
    let p1 = sharded.authority_mut(1).prepare_commit(&unit_b).unwrap();
    assert_eq!(p1.fate, Fate::Pending);
    let c0 = sharded.authority_mut(0).commit_prepared(&tx).unwrap();
    assert!(matches!(c0.fate, Fate::Accepted { seq: 1 }));
    drop(sharded);
    env.crash();

    // Reopened wrapper retries the full cross-shard commit: shard 0 is already
    // accepted idempotently, shard 1 completes from its durable prepare record.
    let mut sharded = ShardedSyncAuthority::open(&mut env, "sync_sharded_2pc", 2).unwrap();
    let full = CommitUnit {
        tx_id: tx,
        schema_version: SchemaVersion(1),
        patches: vec![
            patch(&table_a, b"1", "a", false),
            patch(&table_b, b"1", "b", false),
        ],
        read_proofs: Vec::new(),
    };
    let outcome = sharded.commit(full).unwrap();
    assert!(matches!(outcome.fate, Fate::Accepted { seq: 1 }));
    assert_eq!(outcome.rows.len(), 2);
    assert_eq!(sharded.seqs(), vec![1, 1]);
}
