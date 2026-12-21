use axion_hal::{FaultConfig, SimEnv};
use axion_schema::Value;
use axion_sync::{
    Binding, NodeId, QueryShape, QuerySpec, Replica, RowKey, RowPatch, SchemaVersion,
    SyncAuthority, SyncMessage,
};
use axion_sync_e2ee::E2eeSession;

fn node(id: u8) -> NodeId {
    NodeId([id; 16])
}

fn schema() -> SchemaVersion {
    SchemaVersion(1)
}

#[test]
fn field_level_e2ee_roundtrip_metadata_filters_and_tamper_checks() {
    let key = [9u8; 32];
    let session = E2eeSession::new(key).with_column("todos", "body");
    let wrong_key = E2eeSession::new([8u8; 32]).with_column("todos", "body");

    let mut auth_env = SimEnv::new(80, FaultConfig::lossless());
    let mut authority = SyncAuthority::open(&mut auth_env, "auth_e2ee").unwrap();
    let mut rep_env = SimEnv::new(81, FaultConfig::lossless());
    let mut replica = Replica::open(&mut rep_env, "rep_e2ee", node(2)).unwrap();

    let row = RowKey::new("todos", b"1".to_vec());
    let plain = RowPatch::new(row.clone())
        .set("title", Value::Text("public-title".into()))
        .set("body", Value::Text("top-secret".into()))
        .set("done", Value::Bool(false));
    let sealed = session.seal_patch(&mut rep_env, &plain).unwrap();
    let body = sealed.cells.get("body").unwrap();
    assert!(matches!(body, Value::Blob(bytes) if !bytes.windows(10).any(|w| w == b"top-secret")));
    assert_eq!(
        sealed.cells.get("title"),
        Some(&Value::Text("public-title".into()))
    );

    let (tx, _) = replica
        .commit_local(&mut rep_env, schema(), vec![sealed])
        .unwrap();
    let replies = authority
        .handle_message(replica.outbound_commits().unwrap().remove(0))
        .unwrap();
    assert!(replies.iter().any(|msg| matches!(
        msg,
        SyncMessage::Fate {
            fate: axion_sync::Fate::Accepted { seq: 1 },
            ..
        }
    )));
    replica.apply_messages(&replies).unwrap();
    assert_eq!(replica.pending_count().unwrap(), 0);

    // Authority stores only ciphertext for the encrypted column.
    let remote = authority.row(&row).unwrap().unwrap();
    let remote_body = remote.cells.get("body").unwrap();
    assert!(matches!(remote_body, Value::Blob(_)));
    assert!(!format!("{remote_body:?}").contains("top-secret"));
    assert_eq!(
        remote.cells.get("title"),
        Some(&Value::Text("public-title".into()))
    );

    // Metadata query filters still work; returned ciphertext decrypts locally.
    let spec = QuerySpec::new(
        QueryShape::new("todos", schema())
            .filter_eq("title", Value::Text("public-title".into())),
        Binding::new(),
    );
    let query_replies = authority
        .handle_message(SyncMessage::Subscribe {
            group_id: node(2),
            query: spec.clone(),
            since: None,
        })
        .unwrap();
    replica.apply_messages(&query_replies).unwrap();
    let local = replica.read_row(&row).unwrap().unwrap();
    assert!(matches!(local.cells.get("body"), Some(Value::Blob(_))));
    let decrypted = session.decrypt_local_row(&local).unwrap();
    assert_eq!(
        decrypted.cells.get("body"),
        Some(&Value::Text("top-secret".into()))
    );
    let decrypted_image = session.decrypt_row_image(&remote).unwrap();
    assert_eq!(
        decrypted_image.cells.get("body"),
        Some(&Value::Text("top-secret".into()))
    );
    assert_eq!(
        decrypted_image.cells.get("title"),
        Some(&Value::Text("public-title".into()))
    );

    // Wrong key, tampered ciphertext, and moved ciphertext (AAD row binding) fail.
    assert!(wrong_key.open_value(&row, "body", remote_body).is_err());
    let mut tampered = remote_body.clone();
    if let Value::Blob(bytes) = &mut tampered {
        bytes[30] ^= 0x01;
    }
    assert!(session.open_value(&row, "body", &tampered).is_err());
    let other_row = RowKey::new("todos", b"2".to_vec());
    assert!(session.open_value(&other_row, "body", remote_body).is_err());
    assert!(session.open_value(&row, "title", remote_body).is_err());

    let _ = tx;
    // Ciphertext and query memberships survive authority/replica crash/reopen.
    drop(replica);
    rep_env.crash();
    let replica = Replica::open(&mut rep_env, "rep_e2ee", node(2)).unwrap();
    let local = replica.read_row(&row).unwrap().unwrap();
    assert_eq!(
        session.decrypt_local_row(&local).unwrap().cells.get("body"),
        Some(&Value::Text("top-secret".into()))
    );
    drop(authority);
    auth_env.crash();
    let authority = SyncAuthority::open(&mut auth_env, "auth_e2ee").unwrap();
    let remote = authority.row(&row).unwrap().unwrap();
    assert_eq!(
        session.decrypt_row_image(&remote).unwrap().cells.get("body"),
        Some(&Value::Text("top-secret".into()))
    );
}

#[test]
fn blind_index_enables_authority_blind_equality_queries() {
    let key = [11u8; 32];
    let wrong_key = [12u8; 32];
    let session = E2eeSession::new(key).with_column("todos", "body");
    let other_session = E2eeSession::new(wrong_key).with_column("todos", "body");
    let mut env = SimEnv::new(82, FaultConfig::lossless());
    let mut authority = SyncAuthority::open(&mut env, "auth_bidx").unwrap();
    let mut rep_env = SimEnv::new(83, FaultConfig::lossless());
    let mut replica = Replica::open(&mut rep_env, "rep_bidx", node(2)).unwrap();
    let row = RowKey::new("todos", b"1".to_vec());
    let plain = RowPatch::new(row.clone())
        .set("title", Value::Text("public".into()))
        .set("body", Value::Text("needle".into()));
    let sealed = session
        .seal_patch_with_blind_index(&mut rep_env, &plain)
        .unwrap();
    let bidx = sealed
        .cells
        .get(&E2eeSession::blind_index_column("body"))
        .unwrap()
        .clone();
    assert_ne!(&session.blind_index("todos", "body", &Value::Text("needle".into())), &other_session.blind_index("todos", "body", &Value::Text("needle".into())));
    replica
        .commit_local(&mut rep_env, schema(), vec![sealed])
        .unwrap();
    let replies = authority
        .handle_message(replica.outbound_commits().unwrap().remove(0))
        .unwrap();
    replica.apply_messages(&replies).unwrap();
    let remote = authority.row(&row).unwrap().unwrap();
    assert_eq!(
        remote.cells.get(&E2eeSession::blind_index_column("body")),
        Some(&bidx)
    );
    assert!(matches!(remote.cells.get("body"), Some(Value::Blob(_))));

    // Filtering by the blind-index token returns the row without server decryption.
    let spec = QuerySpec::new(
        QueryShape::new("todos", schema()).filter_eq(
            E2eeSession::blind_index_column("body"),
            bidx.clone(),
        ),
        Binding::new(),
    );
    let out = authority
        .handle_message(SyncMessage::Subscribe {
            group_id: node(2),
            query: spec.clone(),
            since: None,
        })
        .unwrap();
    assert!(matches!(
        &out[0],
        SyncMessage::QueryRows { rows, .. } if rows.len() == 1 && rows[0].key == row
    ));
    // A different key or plaintext token does not match.
    let wrong_token = other_session.blind_index("todos", "body", &Value::Text("needle".into()));
    let wrong_spec = QuerySpec::new(
        QueryShape::new("todos", schema()).filter_eq(
            E2eeSession::blind_index_column("body"),
            wrong_token,
        ),
        Binding::new(),
    );
    let out = authority
        .handle_message(SyncMessage::Subscribe {
            group_id: node(2),
            query: wrong_spec,
            since: None,
        })
        .unwrap();
    assert!(matches!(
        &out[0],
        SyncMessage::QueryRows { rows, .. } if rows.is_empty()
    ));
    let decrypted = session.decrypt_row_image(&remote).unwrap();
    assert_eq!(decrypted.cells.get("body"), Some(&Value::Text("needle".into())));
}

#[test]
fn encrypted_range_order_and_aggregate_queries_evaluate_locally() {
    use axion_sync::{AggregateSpec, RowPatch};
    use axion_sync_e2ee::{EncryptedFilter, EncryptedFilterOp};

    let session = E2eeSession::new([13u8; 32])
        .with_column("scores", "score")
        .with_column("scores", "note");
    let mut auth_env = SimEnv::new(84, FaultConfig::lossless());
    let mut authority = SyncAuthority::open(&mut auth_env, "auth_e2ee_range").unwrap();
    let mut rep_env = SimEnv::new(85, FaultConfig::lossless());
    let mut replica = Replica::open(&mut rep_env, "rep_e2ee_range", node(2)).unwrap();

    for (id, score, note) in [("1", 30, "low"), ("2", 90, "high"), ("3", 60, "mid")] {
        let plain = RowPatch::new(RowKey::new("scores", id.as_bytes().to_vec()))
            .set("visible", Value::Bool(true))
            .set("score", Value::Int(score))
            .set("note", Value::Text(note.into()));
        let sealed = session
            .seal_patch_with_blind_index(&mut rep_env, &plain)
            .unwrap();
        replica
            .commit_local(&mut rep_env, schema(), vec![sealed])
            .unwrap();
        let replies = authority
            .handle_message(replica.outbound_commits().unwrap().remove(0))
            .unwrap();
        replica.apply_messages(&replies).unwrap();
    }
    // Authority only sees ciphertext for encrypted columns.
    let remote = authority
        .row(&RowKey::new("scores", b"2".to_vec()))
        .unwrap()
        .unwrap();
    assert!(matches!(remote.cells.get("score"), Some(Value::Blob(_))));
    assert!(matches!(remote.cells.get("note"), Some(Value::Blob(_))));

    // Metadata-only subscription ships all encrypted rows (server cannot read them).
    let spec = QuerySpec::new(
        QueryShape::new("scores", schema()).filter_eq("visible", Value::Bool(true)),
        Binding::new(),
    );
    replica.subscribe(spec.clone()).unwrap();
    let replies = authority
        .handle_message(SyncMessage::Subscribe {
            group_id: node(2),
            query: spec.clone(),
            since: None,
        })
        .unwrap();
    replica.apply_messages(&replies).unwrap();
    let local_rows = replica.query_rows(&spec).unwrap();
    assert_eq!(local_rows.len(), 3);

    let filters = vec![EncryptedFilter::new(
        "score",
        EncryptedFilterOp::Ge,
        Value::Int(60),
    )];
    let result = session
        .evaluate_local_query(
            &local_rows,
            &filters,
            Some(("score", false)),
            Some(&AggregateSpec::Sum("score".into())),
        )
        .unwrap();
    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.cells.get("note").cloned().unwrap())
            .collect::<Vec<_>>(),
        vec![Value::Text("high".into()), Value::Text("mid".into())]
    );
    assert_eq!(result.aggregate, Some(Value::Int(150)));

    let avg = session
        .evaluate_local_query(
            &local_rows,
            &filters,
            Some(("score", true)),
            Some(&AggregateSpec::Avg("score".into())),
        )
        .unwrap();
    assert_eq!(avg.aggregate, Some(Value::Float(75.0)));
    assert_eq!(
        avg.rows
            .iter()
            .map(|row| row.cells.get("note").cloned().unwrap())
            .collect::<Vec<_>>(),
        vec![Value::Text("mid".into()), Value::Text("high".into())]
    );
    let lt = session
        .evaluate_local_query(
            &local_rows,
            &[EncryptedFilter::new(
                "score",
                EncryptedFilterOp::Lt,
                Value::Int(60),
            )],
            None,
            Some(&AggregateSpec::Min("score".into())),
        )
        .unwrap();
    assert_eq!(lt.aggregate, Some(Value::Int(30)));
}

#[test]
fn paillier_server_side_encrypted_sum_without_secret_key() {
    use axion_sync::RowPatch;
    use axion_sync_e2ee::{homomorphic_sum_encrypted, PaillierKeypair};
    use std::collections::BTreeSet;

    let mut env = SimEnv::new(86, FaultConfig::lossless());
    let keypair = PaillierKeypair::generate(&mut env).unwrap();
    let mut columns = BTreeSet::new();
    columns.insert(("payroll".to_string(), "salary".to_string()));
    let mut authority = SyncAuthority::open(&mut env, "auth_paillier").unwrap();
    for (id, salary, visible) in [("1", 120, true), ("2", 80, true), ("3", 500, false)] {
        let plain = RowPatch::new(RowKey::new("payroll", id.as_bytes().to_vec()))
            .set("visible", Value::Bool(visible))
            .set("salary", Value::Int(salary));
        let sealed = keypair.seal_patch(&mut env, &plain, &columns).unwrap();
        let mut unit = axion_sync::CommitUnit {
            tx_id: axion_sync::TxId {
                time: axion_sync::TxTime::pack(id.parse::<u64>().unwrap(), 0),
                node: node(1),
            },
            schema_version: schema(),
            patches: vec![sealed],
            read_proofs: Vec::new(),
        };
        unit.patches[0]
            .cells
            .insert("visible".into(), Value::Bool(visible));
        authority.commit(unit).unwrap();
    }
    let rows = authority.all_rows().unwrap();
    assert!(matches!(
        rows[0].cells.get("salary"),
        Some(Value::Blob(bytes)) if bytes.starts_with(&0x4158_5048u32.to_le_bytes())
    ));
    let spec = QuerySpec::new(
        QueryShape::new("payroll", schema()).filter_eq("visible", Value::Bool(true)),
        Binding::new(),
    );
    // Authority-side helper combines ciphertexts without any secret key.
    let encrypted_sum = homomorphic_sum_encrypted(&rows, &spec, "salary")
        .unwrap()
        .unwrap();
    assert_eq!(keypair.decrypt_value(&encrypted_sum).unwrap(), Value::Int(200));

    // Negative values combine modulo the Paillier plaintext space.
    let neg = keypair.encrypt_int(&mut env, -30).unwrap();
    let pos = keypair.encrypt_int(&mut env, 100).unwrap();
    let fake_row = |id: &[u8], cell: Value| axion_sync::RowImage {
        key: RowKey::new("payroll", id.to_vec()),
        seq: 1,
        tx_id: axion_sync::TxId::default(),
        schema_version: schema(),
        cells: std::collections::BTreeMap::from([
            ("visible".to_string(), Value::Bool(true)),
            ("salary".to_string(), cell),
        ]),
        deleted: false,
    };
    let sum = homomorphic_sum_encrypted(
        &[fake_row(b"a", neg), fake_row(b"b", pos)],
        &spec,
        "salary",
    )
    .unwrap()
    .unwrap();
    assert_eq!(keypair.decrypt_value(&sum).unwrap(), Value::Int(70));
}
