use axion_hal::{FaultConfig, SimEnv};
use axion_schema::Value;
use axion_sync::{
    AggregateSpec, Binding, Fate, NodeId, QueryShape, QuerySpec, RejectionReason, Replica,
    RowKey, RowPatch, SchemaVersion, SyncAuthority, SyncMessage,
};
use axion_sync_e2ee::E2eeSession;
use field_service_sync::{claims, group, jobs_policy, jobs_schema};

fn node(id: u8) -> NodeId {
    NodeId([id; 16])
}

fn job(id: &[u8]) -> RowKey {
    RowKey::new("jobs", id.to_vec())
}

fn feed_commit(
    authority: &mut SyncAuthority<SimEnv>,
    replica: &mut Replica<SimEnv>,
    env: &mut SimEnv,
    schema_version: SchemaVersion,
    claims: &Binding,
    patches: Vec<RowPatch>,
) {
    let prior_pending = replica.pending_commits().unwrap();
    let (tx, _) = replica.commit_local(env, schema_version, patches).unwrap();
    let unit = replica
        .pending_commits()
        .unwrap()
        .into_iter()
        .find(|u| u.tx_id == tx)
        .unwrap();
    // Ensure only the new unit is submitted in this helper call.
    let old: Vec<_> = prior_pending.iter().map(|u| u.tx_id).collect();
    assert!(!old.contains(&tx));
    let outcome = authority.commit_authorized(claims, unit.clone()).unwrap();
    let mut replies = Vec::new();
    if !outcome.rows.is_empty() {
        replies.push(SyncMessage::Rows {
            rows: outcome.rows,
            through: None,
        });
    }
    replies.push(SyncMessage::Fate {
        tx_id: unit.tx_id,
        fate: outcome.fate,
    });
    replica.apply_messages(&replies).unwrap();
}

#[test]
fn field_service_offline_merge_rls_e2ee_and_maintained_views() {
    let key = [21u8; 32];
    let session = E2eeSession::new(key).with_column("jobs", "customer_note");
    let alice_claims = claims("alice");
    let bob_claims = claims("bob");
    let schema_version = jobs_schema().version();

    let mut auth_env = SimEnv::new(900, FaultConfig::lossless());
    let mut authority = SyncAuthority::open(&mut auth_env, "field_auth").unwrap();
    assert_eq!(authority.register_schema(jobs_schema()).unwrap(), schema_version);
    authority.set_rls_policies(vec![jobs_policy()]).unwrap();

    let mut env_a = SimEnv::new(901, FaultConfig::lossless());
    let mut device_a = Replica::open(&mut env_a, "device_a", node(2)).unwrap();
    let mut env_b = SimEnv::new(902, FaultConfig::lossless());
    let mut device_b = Replica::open(&mut env_b, "device_b", node(4)).unwrap();
    let mut env_bob = SimEnv::new(903, FaultConfig::lossless());
    let mut bob_device = Replica::open(&mut env_bob, "device_bob", node(5)).unwrap();

    // Initial job with encrypted customer note and base counter delta.
    let initial = RowPatch::new(job(b"j1"))
        .set("title", Value::Text("Furnace repair".into()))
        .set("owner", Value::Text("alice".into()))
        .set("status", Value::Text("open".into()))
        .set("notes", Value::Text("a\nb\nc".into()))
        .set("customer_note", Value::Text("gate code 1234".into()))
        .add_counter("hours", 2);
    let sealed = session.seal_patch_with_blind_index(&mut env_a, &initial).unwrap();
    feed_commit(
        &mut authority,
        &mut device_a,
        &mut env_a,
        schema_version,
        &alice_claims,
        vec![sealed],
    );
    let stored = authority.row(&job(b"j1")).unwrap().unwrap();
    assert!(matches!(stored.cells.get("customer_note"), Some(Value::Blob(_))));
    assert_eq!(
        session
            .decrypt_row_image(&stored)
            .unwrap()
            .cells
            .get("customer_note"),
        Some(&Value::Text("gate code 1234".into()))
    );

    // Two devices edit notes and add hours offline from the same base seq 1.
    let edit_a = RowPatch::new(job(b"j1"))
        .set("notes", Value::Text("A\nb\nc".into()))
        .base(1)
        .add_counter("hours", 4);
    let edit_b = RowPatch::new(job(b"j1"))
        .set("notes", Value::Text("a\nb\nC".into()))
        .base(1)
        .add_counter("hours", 3);
    let sealed_a = session.seal_patch_with_blind_index(&mut env_a, &edit_a).unwrap();
    let sealed_b = session.seal_patch_with_blind_index(&mut env_b, &edit_b).unwrap();
    // Local pending overlay reads before any sync.
    let pending_b = {
        let (tx, _) = device_b
            .commit_local(&mut env_b, schema_version, vec![sealed_b.clone()])
            .unwrap();
        (tx, sealed_b)
    };
    let (unit_a, _) = {
        let (tx, _) = device_a
            .commit_local(&mut env_a, schema_version, vec![sealed_a])
            .unwrap();
        (tx, ())
    };
    let unit_a = device_a
        .pending_commits()
        .unwrap()
        .into_iter()
        .find(|u| u.tx_id == unit_a)
        .unwrap();
    let outcome_a = authority.commit_authorized(&alice_claims, unit_a.clone()).unwrap();
    assert!(matches!(outcome_a.fate, Fate::Accepted { seq: 2 }));
    device_a
        .apply_messages(&[
            SyncMessage::Rows {
                rows: outcome_a.rows,
                through: None,
            },
            SyncMessage::Fate {
                tx_id: unit_a.tx_id,
                fate: outcome_a.fate,
            },
        ])
        .unwrap();

    let (tx_b, _) = pending_b;
    let unit_b = device_b
        .pending_commits()
        .unwrap()
        .into_iter()
        .find(|u| u.tx_id == tx_b)
        .unwrap();
    let outcome_b = authority.commit_authorized(&alice_claims, unit_b.clone()).unwrap();
    assert!(matches!(outcome_b.fate, Fate::Accepted { seq: 3 }));
    device_b
        .apply_messages(&[
            SyncMessage::Rows {
                rows: outcome_b.rows,
                through: None,
            },
            SyncMessage::Fate {
                tx_id: unit_b.tx_id,
                fate: outcome_b.fate,
            },
        ])
        .unwrap();

    let merged = authority.row(&job(b"j1")).unwrap().unwrap();
    assert_eq!(
        merged.cells.get("notes"),
        Some(&Value::Text("A\nb\nC".into()))
    );
    assert_eq!(merged.cells.get("hours"), Some(&Value::Int(9)));

    // Maintained aggregate view for Alice's open jobs.
    let view_spec = QuerySpec::new(
        QueryShape::new("jobs", schema_version)
            .filter_eq("owner", Value::Text("alice".into()))
            .aggregate(AggregateSpec::Sum("hours".into())),
        Binding::new(),
    );
    authority
        .create_maintained_view(&group(2), view_spec.clone())
        .unwrap();
    assert_eq!(
        authority
            .maintained_view_aggregate(&group(2), &view_spec.key())
            .unwrap(),
        Some(Value::Int(9))
    );

    // Bob owns a separate job; Alice cannot edit Bob's job due to RLS.
    let bob_job = RowPatch::new(job(b"j2"))
        .set("title", Value::Text("AC service".into()))
        .set("owner", Value::Text("bob".into()))
        .set("status", Value::Text("open".into()))
        .set("notes", Value::Text("bob".into()))
        .add_counter("hours", 1);
    feed_commit(
        &mut authority,
        &mut bob_device,
        &mut env_bob,
        schema_version,
        &bob_claims,
        vec![bob_job],
    );
    let denied = device_a.commit_local(
        &mut env_a,
        schema_version,
        vec![RowPatch::new(job(b"j2"))
            .set("notes", Value::Text("tampered".into()))],
    );
    assert!(denied.is_ok());
    let tx_denied = device_a.pending_commits().unwrap().last().unwrap().clone();
    let outcome = authority
        .commit_authorized(&alice_claims, tx_denied)
        .unwrap();
    assert_eq!(
        outcome.fate,
        Fate::Rejected {
            reason: RejectionReason::PolicyDenied
        }
    );

    // Reopen authority and verify schema/strategies/policies/view/ciphertext persist.
    drop(device_a);
    drop(device_b);
    drop(bob_device);
    drop(authority);
    auth_env.crash();
    let authority = SyncAuthority::open(&mut auth_env, "field_auth").unwrap();
    let stored = authority.row(&job(b"j1")).unwrap().unwrap();
    assert_eq!(stored.cells.get("hours"), Some(&Value::Int(9)));
    assert_eq!(
        session
            .decrypt_row_image(&stored)
            .unwrap()
            .cells
            .get("customer_note"),
        Some(&Value::Text("gate code 1234".into()))
    );
    assert_eq!(
        authority
            .maintained_view_aggregate(&group(2), &view_spec.key())
            .unwrap(),
        Some(Value::Int(9))
    );
    assert_eq!(authority.schema_count(), 1);
}
