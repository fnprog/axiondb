use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{ColumnType, Value};
use axion_sync::{
    Binding, CommitUnit, Fate, MergeStrategy, NodeId, QueryShape, QuerySpec, RlsPolicy, RowKey,
    RowPatch, SchemaDef, SchemaVersion, SyncAuthority, SyncMessage, TxId, TxTime,
};

fn env() -> SimEnv {
    SimEnv::new(77, FaultConfig::lossless())
}

fn commit(title: &str, schema_version: SchemaVersion) -> CommitUnit {
    CommitUnit {
        tx_id: TxId {
            time: TxTime::pack(1, 0),
            node: NodeId([9; 16]),
        },
        schema_version,
        patches: vec![RowPatch::new(RowKey::new("todos", b"1".to_vec()))
            .set("title", Value::Text(title.into()))],
        read_proofs: Vec::new(),
    }
}

#[test]
fn export_import_state_roundtrips_full_authority_durable_state() {
    let mut src_env = env();
    let mut authority = SyncAuthority::open(&mut src_env, "auth").unwrap();
    let schema = SchemaDef::new().with_table(
        "todos",
        [
            ("title", ColumnType::Text),
            ("likes", ColumnType::Int),
        ],
    );
    let version = authority.register_schema(schema).unwrap();
    authority
        .set_rls_policies(vec![RlsPolicy::new("todos").read_param("owner", "uid")])
        .unwrap();
    let first = authority.commit(commit("first", version)).unwrap();
    assert_eq!(first.fate, Fate::Accepted { seq: 1 });
    let mut second = commit("second", version);
    second.tx_id = TxId {
        time: TxTime::pack(2, 0),
        node: NodeId([9; 16]),
    };
    assert_eq!(
        authority.commit(second.clone()).unwrap().fate,
        Fate::Accepted { seq: 2 }
    );
    let group = NodeId([3; 16]);
    let spec = QuerySpec::new(
        QueryShape::new("todos", version).filter_eq("title", Value::Text("second".into())),
        Binding::new(),
    );
    let key = spec.key();
    authority
        .handle_message(SyncMessage::SetDesired {
            group_id: group,
            queries: vec![spec.clone()],
        })
        .unwrap();
    authority
        .handle_message(SyncMessage::Subscribe {
            group_id: group,
            query: spec.clone(),
            since: None,
        })
        .unwrap();

    let exported = authority.export_state().unwrap();
    assert!(exported
        .keys()
        .any(|key| key.starts_with(b"a:hist:")));
    assert!(exported
        .keys()
        .any(|key| key.starts_with(b"a:commit:")));
    assert!(exported
        .keys()
        .any(|key| key.starts_with(b"a:cvr:")));
    assert!(exported
        .keys()
        .any(|key| key.starts_with(b"a:policy:")));
    assert!(exported
        .keys()
        .any(|key| key.starts_with(b"a:schema:")));

    let mut dst_env = env();
    let mut restored = SyncAuthority::open(&mut dst_env, "restored").unwrap();
    restored.import_state(&exported).unwrap();
    assert_eq!(restored.seq(), 2);
    assert_eq!(restored.history(&RowKey::new("todos", b"1".to_vec())).unwrap().len(), 2);
    assert_eq!(restored.merge_strategy("todos", "likes"), MergeStrategy::Lww);
    assert_eq!(restored.policy_version(), 1);
    assert_eq!(restored.schema(version).unwrap().tables.len(), 1);
    assert_eq!(restored.desired_queries(&group).unwrap(), vec![spec.clone()]);
    assert_eq!(restored.query_cursor(&group, &key).unwrap(), Some(2));
    assert_eq!(
        restored.query_members(&group, &key).unwrap(),
        vec![RowKey::new("todos", b"1".to_vec())]
    );
    // Accepted commit dedupe log survives restore: idempotent replay keeps seq 2.
    let replay = restored.commit(second).unwrap();
    assert_eq!(replay.fate, Fate::Accepted { seq: 2 });
    assert_eq!(restored.seq(), 2);

    // Non-empty authority refuses import_state.
    assert!(restored.import_state(&exported).is_err());
}
