use axion_hal::crc32c;
use axion_lakehouse::{
    decode_segment, encode_segment, rows_from_batch, ColumnSpec, IndexEntry, IndexFile, Manifest,
    MutationKind, SegmentRef,
};
use axion_schema::{ColumnType, Value};

fn attach_crc(body: &[u8]) -> Vec<u8> {
    let mut out = body.to_vec();
    out.extend_from_slice(&crc32c(body).to_le_bytes());
    out
}

fn strip_crc(bytes: &[u8]) -> &[u8] {
    &bytes[..bytes.len() - 4]
}

#[test]
fn segment_roundtrip_all_types_and_nulls() {
    let schema = vec![
        ("i".to_string(), ColumnType::Int),
        ("f".to_string(), ColumnType::Float),
        ("b".to_string(), ColumnType::Bool),
        ("t".to_string(), ColumnType::Text),
        ("blob".to_string(), ColumnType::Blob),
        ("d".to_string(), ColumnType::Date),
        ("ts".to_string(), ColumnType::Timestamp),
    ];
    let rows = vec![
        vec![
            Value::Int(-7),
            Value::Float(1.5),
            Value::Bool(true),
            Value::Text("hello".to_string()),
            Value::Blob(vec![0, 1, 2]),
            Value::Date(19_000),
            Value::Timestamp(123_456),
        ],
        vec![
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ],
    ];
    let bytes = encode_segment(&schema, &rows).unwrap();
    assert_eq!(bytes, encode_segment(&schema, &rows).unwrap());
    let batch = decode_segment(&bytes).unwrap();
    assert_eq!(batch.schema, schema);
    assert_eq!(batch.num_rows, 2);
    assert_eq!(rows_from_batch(&batch), rows);

    let empty = encode_segment(&schema, &[]).unwrap();
    let batch = decode_segment(&empty).unwrap();
    assert_eq!(batch.num_rows, 0);
    assert!(rows_from_batch(&batch).is_empty());
}

#[test]
fn segment_rejects_corruption_and_trailing_bytes() {
    let schema = vec![("id".to_string(), ColumnType::Int)];
    let rows = vec![vec![Value::Int(1)], vec![Value::Int(2)]];
    let valid = encode_segment(&schema, &rows).unwrap();

    let mut bad_crc = valid.clone();
    *bad_crc.last_mut().unwrap() ^= 0xFF;
    assert!(decode_segment(&bad_crc).is_err());
    assert!(decode_segment(&valid[..valid.len() - 1]).is_err());
    assert!(decode_segment(&[]).is_err());

    let body = strip_crc(&valid);
    let mut trailing = body.to_vec();
    trailing.push(0xAB);
    assert!(decode_segment(&attach_crc(&trailing)).is_err());

    let mut bad_magic = body.to_vec();
    bad_magic[0] ^= 0xFF;
    assert!(decode_segment(&attach_crc(&bad_magic)).is_err());

    let mut bad_version = body.to_vec();
    bad_version[4] = 99;
    assert!(decode_segment(&attach_crc(&bad_version)).is_err());

    // Type mismatch is rejected at encode time.
    assert!(encode_segment(&schema, &[vec![Value::Text("nope".to_string())]]).is_err());
    assert!(encode_segment(&schema, &[vec![Value::Int(1), Value::Int(2)]]).is_err());
}

#[test]
fn manifest_and_index_roundtrip_and_corruption() {
    let manifest = Manifest {
        table: "users".to_string(),
        id: 7,
        parent: Some(6),
        primary_key: "id".to_string(),
        schema: vec![
            ColumnSpec::new("id", ColumnType::Int, false),
            ColumnSpec::new("name", ColumnType::Text, false)
                .with_default(Value::Text("x".to_string())),
            ColumnSpec::new("score", ColumnType::Float, true),
        ],
        segments: vec![SegmentRef {
            key: "tables/users/data/00000000000000000007.seg".to_string(),
            epoch: 7,
            row_count: 2,
            kind: MutationKind::Upsert,
            min_key: Some(vec![1, 2]),
            max_key: None,
        }],
        indexes: vec![axion_lakehouse::IndexRef {
            key: "tables/users/indexes/00000000000000000007.idx".to_string(),
            epoch: 7,
            entry_count: 1,
        }],
    };
    let bytes = manifest.encode();
    assert_eq!(bytes, manifest.encode());
    assert_eq!(Manifest::decode(&bytes).unwrap(), manifest);
    let mut bad = bytes.clone();
    *bad.last_mut().unwrap() ^= 1;
    assert!(Manifest::decode(&bad).is_err());
    assert!(Manifest::decode(&bytes[..bytes.len() - 1]).is_err());
    let mut trailing = strip_crc(&bytes).to_vec();
    trailing.push(0);
    assert!(Manifest::decode(&attach_crc(&trailing)).is_err());

    let index = IndexFile {
        table: "users".to_string(),
        epoch: 7,
        entries: vec![IndexEntry {
            segment_key: "seg".to_string(),
            min_key: Some(vec![1]),
            max_key: Some(vec![9]),
        }],
    };
    let idx_bytes = index.encode();
    assert_eq!(IndexFile::decode(&idx_bytes).unwrap(), index);
    let mut bad_idx = idx_bytes;
    bad_idx[0] ^= 0xFF;
    assert!(IndexFile::decode(&bad_idx).is_err());
}
