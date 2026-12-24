use axion_db::KvCommand;
use axion_storage::WriteBatch;

#[test]
fn test_kv_command_batch_roundtrips_range_delete() {
    let mut batch = WriteBatch::new();
    batch.put(b"a", b"1");
    batch.delete_range(b"b", b"z");
    batch.delete(b"m");
    let cmd = KvCommand::Batch(batch);
    let encoded = cmd.encode().unwrap();
    let decoded = KvCommand::decode(&encoded).unwrap();
    assert_eq!(cmd, decoded);
}
