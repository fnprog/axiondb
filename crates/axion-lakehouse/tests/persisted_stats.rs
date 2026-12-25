use axion_lakehouse::{
    ColumnSpec, Lakehouse, LakehouseError, Manifest, MemoryObjectStore, ObjectStore, TableRef,
};
use axion_schema::{ColumnType, Value};

#[test]
fn manifest_persists_segment_stats_and_detects_mismatched_metadata() {
    let mut lh = Lakehouse::new(MemoryObjectStore::new());
    lh.create_table(
        "t",
        vec![
            ColumnSpec::new("id", ColumnType::Int, false),
            ColumnSpec::new("v", ColumnType::Int, true),
        ],
        "id",
    )
    .unwrap();
    let rows: Vec<Vec<Value>> = (1..=2050i64)
        .map(|id| {
            vec![
                Value::Int(id),
                if id % 5 == 0 {
                    Value::Null
                } else {
                    Value::Int(id * 10)
                },
            ]
        })
        .collect();
    let id = lh.append_rows("t", "main", rows).unwrap();
    let manifest = lh.manifest_at("t", id).unwrap();
    assert_eq!(manifest.segments.len(), 1);
    let summary = manifest.segments[0]
        .stats
        .as_ref()
        .expect("v2 manifest persists segment stats summary");
    let groups = summary.row_groups.as_ref().unwrap();
    assert_eq!(groups.len(), 3);
    assert_eq!(groups[0].row_count, 1024);
    assert_eq!(groups[1].row_count, 1024);
    assert_eq!(groups[2].row_count, 2);
    assert_eq!(groups[0].columns[0].min, Some(Value::Int(1)));
    assert_eq!(groups[0].columns[0].max, Some(Value::Int(1024)));
    assert_eq!(groups[0].columns[1].null_count, 204);

    // Manifest v2 roundtrip with stats, and semantic validation rejects impossible stats.
    let encoded = manifest.encode();
    assert_eq!(Manifest::decode(&encoded).unwrap(), manifest);
    let mut bad_shape = manifest.clone();
    bad_shape.segments[0]
        .stats
        .as_mut()
        .unwrap()
        .row_groups
        .as_mut()
        .unwrap()[0]
        .columns[0]
        .null_count = 99_999;
    assert!(matches!(
        Manifest::decode(&bad_shape.encode()).unwrap_err(),
        LakehouseError::Corrupt(_)
    ));

    // Valid-CRC manifest whose summary min/max is semantically valid but disagrees with the
    // authoritative segment header fails closed on scan.
    let mut tampered = manifest.clone();
    let g = &mut tampered.segments[0]
        .stats
        .as_mut()
        .unwrap()
        .row_groups
        .as_mut()
        .unwrap()[0];
    g.columns[0].max = Some(Value::Int(100));
    let key = format!("tables/t/manifests/{id:020}.mf");
    lh.store_mut().put(&key, &tampered.encode()).unwrap();
    assert!(matches!(
        lh.scan_rows("t", &TableRef::main()).unwrap_err(),
        LakehouseError::Corrupt(_)
    ));
}

fn put_str(buf: &mut Vec<u8>, s: &str) {
    buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
    buf.extend_from_slice(s.as_bytes());
}

fn put_opt_bytes(buf: &mut Vec<u8>, bytes: Option<&[u8]>) {
    match bytes {
        None => buf.push(0),
        Some(b) => {
            buf.push(1);
            buf.extend_from_slice(&(b.len() as u32).to_le_bytes());
            buf.extend_from_slice(b);
        }
    }
}

#[test]
fn legacy_v1_manifest_decodes_without_segment_stats() {
    // Hand-encoded v1 manifest (`AXLM`, version 1) with one segment and no stats field.
    let mut body = Vec::new();
    body.extend_from_slice(b"AXLM");
    body.push(1);
    put_str(&mut body, "t");
    body.extend_from_slice(&7u64.to_le_bytes());
    body.push(0); // parent None
    put_str(&mut body, "id");
    body.extend_from_slice(&1u32.to_le_bytes());
    let col = ColumnSpec::new("id", ColumnType::Int, false).encode();
    body.extend_from_slice(&(col.len() as u32).to_le_bytes());
    body.extend_from_slice(&col);
    body.extend_from_slice(&1u32.to_le_bytes());
    put_str(&mut body, "tables/t/data/00000000000000000007.seg");
    body.extend_from_slice(&7u64.to_le_bytes());
    body.extend_from_slice(&1u64.to_le_bytes());
    body.push(1); // Insert
    put_opt_bytes(&mut body, Some(&[1, 2]));
    put_opt_bytes(&mut body, None);
    body.extend_from_slice(&0u32.to_le_bytes());
    let crc = axion_hal::crc32c(&body);
    body.extend_from_slice(&crc.to_le_bytes());
    let manifest = Manifest::decode(&body).unwrap();
    assert_eq!(manifest.id, 7);
    assert_eq!(manifest.table, "t");
    assert_eq!(manifest.segments.len(), 1);
    assert_eq!(
        manifest.segments[0].key,
        "tables/t/data/00000000000000000007.seg"
    );
    assert!(manifest.segments[0].stats.is_none());
    // New manifests remain forward-compatible and round-trip as v2.
    assert_eq!(Manifest::decode(&manifest.encode()).unwrap(), manifest);
}
