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
            stats: None,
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

#[test]
fn legacy_v1_segment_fixture_decodes_and_projects() {
    use axion_lakehouse::{segment_stats, SegmentReader};

    let bytes = include_bytes!("fixtures/segment_v1_basic.bin");
    let reader = SegmentReader::open(bytes).unwrap();
    assert_eq!(reader.version(), 1);
    assert_eq!(reader.num_rows(), 4);
    assert_eq!(reader.row_group_count(), 1);
    assert!(reader.row_group_stats().is_none());
    let stats = segment_stats(bytes).unwrap();
    assert_eq!(stats.version, 1);
    assert!(stats.row_groups.is_none());

    let expected = vec![
        vec![Value::Int(1), Value::Int(10), Value::Text("a".into())],
        vec![Value::Int(2), Value::Null, Value::Null],
        vec![Value::Int(3), Value::Int(30), Value::Text("c".into())],
        vec![Value::Int(4), Value::Int(40), Value::Null],
    ];
    let batch = decode_segment(bytes).unwrap();
    assert_eq!(rows_from_batch(&batch), expected);
    let projected = axion_lakehouse::decode_segment_projected(
        bytes,
        &["note".to_string(), "val".to_string()],
    )
    .unwrap();
    assert_eq!(projected.schema[0].0, "val");
    assert_eq!(projected.schema[1].0, "note");
    assert_eq!(rows_from_batch(&projected).len(), 4);
    assert_eq!(rows_from_batch(&projected)[1], vec![Value::Null, Value::Null]);
}

#[test]
fn v2_row_group_stats_and_projection_roundtrip() {
    use axion_lakehouse::{
        encode_segment_with_row_group_rows, segment_stats, SegmentReader,
    };

    let schema = vec![
        ("id".to_string(), ColumnType::Int),
        ("v".to_string(), ColumnType::Int),
        ("s".to_string(), ColumnType::Text),
    ];
    let rows = vec![
        vec![Value::Int(1), Value::Int(10), Value::Text("a".into())],
        vec![Value::Int(2), Value::Null, Value::Text("b".into())],
        vec![Value::Int(3), Value::Int(30), Value::Text("c".into())],
        vec![Value::Int(4), Value::Int(40), Value::Null],
        vec![Value::Int(5), Value::Int(50), Value::Text("e".into())],
    ];
    let bytes = encode_segment_with_row_group_rows(&schema, &rows, 2).unwrap();
    assert_eq!(
        bytes,
        encode_segment_with_row_group_rows(&schema, &rows, 2).unwrap()
    );
    let stats = segment_stats(&bytes).unwrap();
    assert_eq!(stats.version, 2);
    assert_eq!(stats.num_rows, 5);
    let groups = stats.row_groups.unwrap();
    assert_eq!(groups.len(), 3);
    assert_eq!(groups[0].row_count, 2);
    assert_eq!(groups[1].row_count, 2);
    assert_eq!(groups[2].row_count, 1);
    assert_eq!(groups[0].columns[0].min, Some(Value::Int(1)));
    assert_eq!(groups[0].columns[0].max, Some(Value::Int(2)));
    assert_eq!(groups[0].columns[0].null_count, 0);
    assert_eq!(groups[0].columns[1].null_count, 1);
    assert_eq!(groups[0].columns[1].min, Some(Value::Int(10)));
    assert!(groups[0].columns[1].byte_len > 0);
    assert_eq!(groups[1].columns[2].min, Some(Value::Text("c".into())));
    assert_eq!(groups[1].columns[2].max, Some(Value::Text("c".into())));
    assert_eq!(groups[2].columns[2].null_count, 0);

    let batch = decode_segment(&bytes).unwrap();
    assert_eq!(rows_from_batch(&batch), rows);
    let reader = SegmentReader::open(&bytes).unwrap();
    assert_eq!(reader.row_group_count(), 3);
    let group1 = reader
        .decode_row_group_projected(1, &["s".to_string()])
        .unwrap();
    assert_eq!(group1.schema.len(), 1);
    assert_eq!(
        rows_from_batch(&group1),
        vec![vec![Value::Text("c".into())], vec![Value::Null]]
    );
    let all_projected =
        axion_lakehouse::decode_segment_projected(&bytes, &["s".to_string()]).unwrap();
    assert_eq!(rows_from_batch(&all_projected).len(), 5);
    assert_eq!(all_projected.schema[0].0, "s");

    let empty = encode_segment_with_row_group_rows(&schema, &[], 2).unwrap();
    let empty_stats = segment_stats(&empty).unwrap();
    assert_eq!(empty_stats.version, 2);
    assert_eq!(empty_stats.row_groups.unwrap().len(), 0);
    assert_eq!(decode_segment(&empty).unwrap().num_rows, 0);
}

fn v2_stats_offset(bytes: &[u8]) -> usize {
    let body = strip_crc(bytes);
    let mut pos = 0usize;
    pos += 4 + 1 + 8;
    let num_cols = u32::from_le_bytes(body[pos..pos + 4].try_into().unwrap()) as usize;
    pos += 4;
    for _ in 0..num_cols {
        let len = u32::from_le_bytes(body[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4 + len + 1;
    }
    let num_groups = u32::from_le_bytes(body[pos..pos + 4].try_into().unwrap()) as usize;
    pos += 4;
    pos += num_groups * 8;
    pos += num_groups * num_cols * 16;
    pos
}

#[test]
fn v2_corrupt_persisted_stats_and_directory_fail_closed() {
    use axion_lakehouse::{encode_segment_with_row_group_rows, segment_stats, SegmentReader};

    let schema = vec![("id".to_string(), ColumnType::Int)];
    let rows = vec![
        vec![Value::Int(1)],
        vec![Value::Int(2)],
        vec![Value::Int(3)],
        vec![Value::Int(4)],
    ];
    let bytes = encode_segment_with_row_group_rows(&schema, &rows, 2).unwrap();
    let stats_off = v2_stats_offset(&bytes);

    // null_count > row_count
    let mut bad = strip_crc(&bytes).to_vec();
    bad[stats_off..stats_off + 8].copy_from_slice(&3u64.to_le_bytes());
    let bad = attach_crc(&bad);
    assert!(SegmentReader::open(&bad).is_err());
    assert!(segment_stats(&bad).is_err());
    assert!(decode_segment(&bad).is_err());

    // min present but max absent for a non-null row group
    let mut bad = strip_crc(&bytes).to_vec();
    let max_tag = stats_off + 8 + 18;
    assert_eq!(bad[max_tag], 1);
    bad[max_tag] = 0;
    let bad = attach_crc(&bad);
    assert!(SegmentReader::open(&bad).is_err());

    // non-contiguous directory offset
    let body = strip_crc(&bytes);
    let mut pos = 4 + 1 + 8;
    let num_cols = u32::from_le_bytes(body[pos..pos + 4].try_into().unwrap()) as usize;
    pos += 4;
    for _ in 0..num_cols {
        let len = u32::from_le_bytes(body[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4 + len + 1;
    }
    let num_groups = u32::from_le_bytes(body[pos..pos + 4].try_into().unwrap()) as usize;
    pos += 4 + num_groups * 8;
    let mut bad = body.to_vec();
    bad[pos..pos + 8].copy_from_slice(&7u64.to_le_bytes());
    let bad = attach_crc(&bad);
    assert!(SegmentReader::open(&bad).is_err());
}

#[test]
fn v2_all_types_and_nulls_stats_match_values() {
    use axion_lakehouse::{encode_segment_with_row_group_rows, segment_stats};

    let schema = vec![
        ("id".to_string(), ColumnType::Int),
        ("f".to_string(), ColumnType::Float),
        ("b".to_string(), ColumnType::Bool),
        ("t".to_string(), ColumnType::Text),
        ("blob".to_string(), ColumnType::Blob),
        ("d".to_string(), ColumnType::Date),
        ("ts".to_string(), ColumnType::Timestamp),
        ("tz".to_string(), ColumnType::TimestampTz),
        ("j".to_string(), ColumnType::Jsonb),
        ("u".to_string(), ColumnType::Uuid),
        ("a".to_string(), ColumnType::Array),
        ("ip".to_string(), ColumnType::Inet),
    ];
    let uuid = [7u8; 16];
    let json = Value::Text("{\"k\":1}".into())
        .coerce_for_column(ColumnType::Jsonb)
        .unwrap();
    let json_null = Value::Text("null".into())
        .coerce_for_column(ColumnType::Jsonb)
        .unwrap();
    let rows = vec![
        vec![
            Value::Int(1),
            Value::Float(1.5),
            Value::Bool(true),
            Value::Text("a".into()),
            Value::Blob(vec![1]),
            Value::Date(10),
            Value::Timestamp(100),
            Value::TimestampTz(100),
            json.clone(),
            Value::Uuid(uuid),
            Value::Array(vec![Value::Int(1)]),
            Value::Inet(axion_schema::parse_inet("127.0.0.1/32").unwrap()),
        ],
        {
            let mut row = vec![Value::Null; 12];
            row[0] = Value::Int(2);
            row
        },
        vec![
            Value::Int(3),
            Value::Float(-2.0),
            Value::Bool(false),
            Value::Text("z".into()),
            Value::Blob(vec![]),
            Value::Date(-1),
            Value::Timestamp(-5),
            Value::TimestampTz(-5),
            json_null,
            Value::Uuid(uuid),
            Value::Array(vec![]),
            Value::Inet(axion_schema::parse_inet("::1/128").unwrap()),
        ],
    ];
    let bytes = encode_segment_with_row_group_rows(&schema, &rows, 2).unwrap();
    let stats = segment_stats(&bytes).unwrap();
    let groups = stats.row_groups.unwrap();
    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0].row_count, 2);
    assert_eq!(groups[0].columns[0].null_count, 0);
    assert_eq!(groups[1].row_count, 1);
    assert_eq!(groups[1].columns[1].min, Some(Value::Float(-2.0)));
    let batch = decode_segment(&bytes).unwrap();
    let decoded = rows_from_batch(&batch);
    assert_eq!(decoded.len(), 3);
    assert_eq!(decoded[1][0], Value::Int(2));
    assert!(decoded[1][1..].iter().all(|v| v.is_null()));
    assert_eq!(decoded[0][0], Value::Int(1));
}

#[test]
fn v2_valid_semantics_stats_mismatch_fails_closed_on_decode() {
    use axion_lakehouse::{encode_segment_with_row_group_rows, SegmentReader};

    let schema = vec![("id".to_string(), ColumnType::Int)];
    let rows = vec![
        vec![Value::Int(1)],
        vec![Value::Int(2)],
        vec![Value::Int(3)],
        vec![Value::Int(4)],
    ];
    let bytes = encode_segment_with_row_group_rows(&schema, &rows, 2).unwrap();
    let stats_off = v2_stats_offset(&bytes);
    // First group min encoded INT value payload (10 bytes into min optional mini-row).
    let min_payload = stats_off + 8 + 10;
    let mut body = strip_crc(&bytes).to_vec();
    body[min_payload..min_payload + 8].copy_from_slice(&0u64.to_le_bytes());
    let forged = attach_crc(&body);
    assert!(SegmentReader::open(&forged).is_ok());
    assert!(decode_segment(&forged).is_err());
    assert!(axion_lakehouse::decode_segment_projected(
        &forged,
        &["id".to_string()]
    )
    .is_err());
}
