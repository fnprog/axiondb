use axion_hal::{FaultConfig, SimEnv};
use axion_schema::Value;
use axion_sync::{
    Binding, CommitUnit, Fate, MergeStrategy, NodeId, QueryShape, QuerySpec, RejectionReason,
    RlsPolicy, SchemaVersion, SyncError, SyncMessage, TxId, TxTime,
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

    // Cross-shard commit is rejected atomically with no shard seq advance.
    let rejected = sharded
        .handle_message(SyncMessage::Commit(commit(
            1,
            3,
            vec![
                patch(&table_a, b"2", "a2", false),
                patch(&table_b, b"2", "b2", false),
            ],
        )))
        .unwrap();
    assert!(matches!(
        rejected.last(),
        Some(SyncMessage::Fate {
            fate: Fate::Rejected {
                reason: RejectionReason::MalformedCommit(_)
            },
            ..
        })
    ));
    assert_eq!(sharded.seqs()[shard_a], 1);
    assert_eq!(sharded.seqs()[shard_b], 1);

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
        SyncMessage::QueryRows { rows, through: 1, reset: true, .. } if rows.len() == 1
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
    assert_eq!(row_messages.len(), 2);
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
    assert_eq!(sharded.seqs()[shard_a], 1);
    assert_eq!(sharded.seqs()[shard_b], 1);
    assert_eq!(
        sharded
            .authority(shard_b)
            .merge_strategy("todos", "likes"),
        MergeStrategy::Counter
    );
    let policies = sharded.handle_message(SyncMessage::GetPolicies).unwrap();
    assert!(matches!(&policies[0], SyncMessage::Policies { version: 1, .. }));
}
