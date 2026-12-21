use axion_hal::{FaultConfig, SimEnv};
use axion_schema::Value;
use axion_sync::SyncAuthority;
use field_service_sync::{jobs_policy, jobs_schema};
use axion_sync_e2ee::E2eeSession;

fn main() {
    let mut env = SimEnv::new(7, FaultConfig::lossless());
    let mut authority = SyncAuthority::open(&mut env, "field_demo").unwrap();
    let version = authority.register_schema(jobs_schema()).unwrap();
    authority.set_rls_policies(vec![jobs_policy()]).unwrap();
    let session = E2eeSession::new([5u8; 32]).with_column("jobs", "customer_note");
    let mut patch = axion_sync::RowPatch::new(axion_sync::RowKey::new("jobs", b"j1".to_vec()))
        .set("owner", Value::Text("alice".into()))
        .set("notes", Value::Text("call ahead".into()))
        .set("customer_note", Value::Text("gate 42".into()))
        .add_counter("hours", 2);
    patch = session.seal_patch(&mut env, &patch).unwrap();
    let claims = field_service_sync::claims("alice");
    let unit = axion_sync::CommitUnit {
        tx_id: axion_sync::TxId {
            time: axion_sync::TxTime::pack(1, 0),
            node: field_service_sync::group(2),
        },
        schema_version: version,
        patches: vec![patch],
        read_proofs: Vec::new(),
    };
    let outcome = authority.commit_authorized(&claims, unit).unwrap();
    let row = authority
        .row(&axion_sync::RowKey::new("jobs", b"j1".to_vec()))
        .unwrap()
        .unwrap();
    println!(
        "schema={} strategy_hours={:?} stored_note_is_ciphertext={} state={:?}",
        version.0,
        authority.merge_strategy("jobs", "hours"),
        matches!(row.cells.get("customer_note"), Some(Value::Blob(_))),
        outcome.fate
    );
}
