use axion_columnar::{
    read_segment, read_segment_projected, read_segment_stats, row_group_stats_for_batch,
    write_segment_with_row_group_rows, ColumnArray, ColumnBatch, NullBitmap, SegmentReader,
    DEFAULT_AXCOL_ROW_GROUP_ROWS,
};
use axion_hal::{crc32c, Environment, FaultConfig, SimEnv, StorageFile};
use axion_schema::{codec, ColumnType, Value};

fn batch_all_types(n: usize) -> ColumnBatch {
    let mut ids = Vec::new();
    let mut ints = Vec::new();
    let mut floats = Vec::new();
    let mut bools = Vec::new();
    let mut text_off = vec![0u32];
    let mut text_data = Vec::new();
    let mut blob_off = vec![0u32];
    let mut blob_data = Vec::new();
    let mut dates = Vec::new();
    let mut stamps = Vec::new();
    let mut ids_v = NullBitmap::new_empty();
    let mut ints_v = NullBitmap::new_empty();
    let mut floats_v = NullBitmap::new_empty();
    let mut bools_v = NullBitmap::new_empty();
    let mut text_v = NullBitmap::new_empty();
    let mut blob_v = NullBitmap::new_empty();
    let mut dates_v = NullBitmap::new_empty();
    let mut stamps_v = NullBitmap::new_empty();
    for i in 0..n {
        ids_v.push(true);
        ids.push(i as i64 + 1);
        if i % 7 == 0 {
            ints_v.push(false);
            ints.push(0);
        } else {
            ints_v.push(true);
            ints.push((i as i64 % 101) - 50);
        }
        if i % 11 == 0 {
            floats_v.push(false);
            floats.push(0.0);
        } else {
            floats_v.push(true);
            floats.push(i as f64 * 0.25 - 3.0);
        }
        if i % 5 == 0 {
            bools_v.push(false);
            bools.push(false);
        } else {
            bools_v.push(true);
            bools.push(i % 2 == 0);
        }
        if i % 13 == 0 {
            text_v.push(false);
        } else {
            text_v.push(true);
            text_data.extend_from_slice(format!("row-{i}").as_bytes());
        }
        text_off.push(text_data.len() as u32);
        if i % 17 == 0 {
            blob_v.push(false);
        } else {
            blob_v.push(true);
            blob_data.extend_from_slice(&[(i % 251) as u8, 0, (i % 249) as u8]);
        }
        blob_off.push(blob_data.len() as u32);
        if i % 19 == 0 {
            dates_v.push(false);
            dates.push(0);
        } else {
            dates_v.push(true);
            dates.push(i as i32 - 500);
        }
        if i % 23 == 0 {
            stamps_v.push(false);
            stamps.push(0);
        } else {
            stamps_v.push(true);
            stamps.push(i as i64 * 1_000_000 - 9_000);
        }
    }
    ColumnBatch::new(
        vec![
            ("id".into(), ColumnType::Int),
            ("i".into(), ColumnType::Int),
            ("f".into(), ColumnType::Float),
            ("b".into(), ColumnType::Bool),
            ("t".into(), ColumnType::Text),
            ("bl".into(), ColumnType::Blob),
            ("d".into(), ColumnType::Date),
            ("ts".into(), ColumnType::Timestamp),
        ],
        vec![
            ColumnArray::Int64 {
                values: ids,
                validity: ids_v,
            },
            ColumnArray::Int64 {
                values: ints,
                validity: ints_v,
            },
            ColumnArray::Float64 {
                values: floats,
                validity: floats_v,
            },
            ColumnArray::Bool {
                values: bools,
                validity: bools_v,
            },
            ColumnArray::Utf8 {
                offsets: text_off,
                data: text_data,
                validity: text_v,
            },
            ColumnArray::Binary {
                offsets: blob_off,
                data: blob_data,
                validity: blob_v,
            },
            ColumnArray::Date32 {
                values: dates,
                validity: dates_v,
            },
            ColumnArray::Timestamp64 {
                values: stamps,
                validity: stamps_v,
            },
        ],
        n,
    )
}

#[test]
fn v2_row_groups_persist_stats_and_decode_projected() {
    let mut env = SimEnv::new(11, FaultConfig::lossless());
    let batch = batch_all_types(2050);
    let expected_groups = row_group_stats_for_batch(&batch, DEFAULT_AXCOL_ROW_GROUP_ROWS);
    write_segment_with_row_group_rows(&mut env, "rg.axcol", &batch, DEFAULT_AXCOL_ROW_GROUP_ROWS)
        .unwrap();

    let stats = read_segment_stats(&mut env, "rg.axcol").unwrap();
    assert_eq!(stats.version, 2);
    assert_eq!(stats.num_rows, 2050);
    let groups = stats.row_groups.as_ref().unwrap();
    assert_eq!(groups.len(), 3);
    assert_eq!(groups[0].row_count, 1024);
    assert_eq!(groups[1].row_count, 1024);
    assert_eq!(groups[2].row_count, 2);
    assert_eq!(groups.len(), expected_groups.len());
    for (actual, expected) in groups.iter().zip(&expected_groups) {
        assert_eq!(actual.row_count, expected.row_count);
        for (a, e) in actual.columns.iter().zip(&expected.columns) {
            assert_eq!(a.min, e.min);
            assert_eq!(a.max, e.max);
            assert_eq!(a.null_count, e.null_count);
            assert!(a.byte_len > 0);
        }
    }
    assert_eq!(groups[0].columns[0].min, Some(Value::Int(1)));
    assert_eq!(groups[0].columns[0].max, Some(Value::Int(1024)));
    assert_eq!(groups[2].columns[7].null_count, 0);

    let decoded = read_segment(&mut env, "rg.axcol").unwrap();
    assert_eq!(decoded, batch);
    let projected = read_segment_projected(&mut env, "rg.axcol", &["t", "id"]).unwrap();
    assert_eq!(
        projected.schema,
        vec![
            ("t".to_string(), ColumnType::Text),
            ("id".to_string(), ColumnType::Int)
        ]
    );
    assert_eq!(projected.num_rows, 2050);
    assert_eq!(projected.get_value(0, 0), Value::Null);
    assert_eq!(projected.get_value(0, 1), Value::Text("row-1".into()));
    assert_eq!(projected.get_value(1, 2049), Value::Int(2050));

    let raw = {
        let f = env.open_file("rg.axcol").unwrap();
        let len = f.len().unwrap() as usize;
        let mut buf = vec![0u8; len];
        f.read_exact_at(0, &mut buf).unwrap();
        buf
    };
    let reader = SegmentReader::open(&raw).unwrap();
    assert_eq!(reader.row_group_count(), 3);
    let group1 = reader
        .decode_row_group_projected(1, &["b".into(), "id".into()])
        .unwrap();
    assert_eq!(group1.num_rows, 1024);
    assert_eq!(group1.get_value(1, 0), Value::Int(1025));
    assert_eq!(group1.get_value(1, 1023), Value::Int(2048));
}

fn attach_crc(body: &[u8]) -> Vec<u8> {
    let mut out = body.to_vec();
    out.extend_from_slice(&crc32c(body).to_le_bytes());
    out
}

#[test]
fn v2_tampered_stats_fail_closed_and_legacy_v1_decodes() {
    let mut env = SimEnv::new(12, FaultConfig::lossless());
    let batch = batch_all_types(2050);
    write_segment_with_row_group_rows(&mut env, "rg.axcol", &batch, DEFAULT_AXCOL_ROW_GROUP_ROWS)
        .unwrap();
    // Locate per-group stats area by mutating the first column null_count semantically
    // (valid CRC, wrong value) and verifying decoded cross-check rejects it.
    // v2 stats start after header/schema/group counts/directory; find from a small segment.
    let mut small_vals = vec![Value::Int(1), Value::Null, Value::Int(3)];
    let mut small_v = NullBitmap::new_empty();
    for v in &small_vals {
        small_v.push(!v.is_null());
    }
    let _ = &mut small_vals;
    let small = ColumnBatch::new(
        vec![("v".into(), ColumnType::Int)],
        vec![ColumnArray::Int64 {
            values: vec![1, 0, 3],
            validity: small_v,
        }],
        3,
    );
    write_segment_with_row_group_rows(&mut env, "small.axcol", &small, 3).unwrap();
    let mut sraw = {
        let f = env.open_file("small.axcol").unwrap();
        let len = f.len().unwrap() as usize;
        let mut buf = vec![0u8; len];
        f.read_exact_at(0, &mut buf).unwrap();
        buf
    };
    // Header 20 + name(4+1) + tag(1)=26; num_groups 4=30; rowcount 8=38; dir 16=54.
    let stats_off = 54;
    // Change null_count from 1 to 0; CRC remains valid and min/max still semantically valid.
    sraw[stats_off..stats_off + 8].copy_from_slice(&0u64.to_le_bytes());
    let body_end = sraw.len() - 4;
    let crc = crc32c(&sraw[..body_end]);
    sraw[body_end..].copy_from_slice(&crc.to_le_bytes());
    {
        let mut f = env.open_file("small_bad.axcol").unwrap();
        f.set_len(0).unwrap();
        f.write_all_at(0, &sraw).unwrap();
        f.sync_all().unwrap();
    }
    // Open semantics pass; decoding cross-checks against decoded values and fails closed.
    let reader = SegmentReader::open(&sraw).unwrap();
    assert!(reader.decode_all().is_err());
    assert!(read_segment(&mut env, "small_bad.axcol").is_err());

    // Semantically impossible stats (null_count > row_count) fail at open.
    let mut invalid = sraw.clone();
    invalid[stats_off..stats_off + 8].copy_from_slice(&99u64.to_le_bytes());
    let body_end = invalid.len() - 4;
    let crc = crc32c(&invalid[..body_end]);
    invalid[body_end..].copy_from_slice(&crc.to_le_bytes());
    assert!(SegmentReader::open(&invalid).is_err());

    // Hand-built legacy v1 segment with one Int column and one row decodes unchanged.
    let mut v1_body = Vec::new();
    v1_body.extend_from_slice(&0x4158_434Cu32.to_le_bytes());
    v1_body.extend_from_slice(&1u32.to_le_bytes());
    v1_body.extend_from_slice(&1u64.to_le_bytes());
    v1_body.extend_from_slice(&1u32.to_le_bytes());
    // schema entry
    v1_body.extend_from_slice(&1u32.to_le_bytes());
    v1_body.push(b'v');
    v1_body.push(ColumnType::Int.to_tag());
    // data_offset = header 20 + entry 4+1+1+8+8 = 42
    let payload_len = 4u64 + 1 + 8;
    v1_body.extend_from_slice(&42u64.to_le_bytes());
    v1_body.extend_from_slice(&payload_len.to_le_bytes());
    // payload: validity len 1, byte 0x01, value 7
    v1_body.extend_from_slice(&1u32.to_le_bytes());
    v1_body.push(0x01);
    v1_body.extend_from_slice(&7i64.to_le_bytes());
    let v1 = attach_crc(&v1_body);
    {
        let mut f = env.open_file("legacy.axcol").unwrap();
        f.set_len(0).unwrap();
        f.write_all_at(0, &v1).unwrap();
        f.sync_all().unwrap();
    }
    let stats = read_segment_stats(&mut env, "legacy.axcol").unwrap();
    assert_eq!(stats.version, 1);
    assert!(stats.row_groups.is_none());
    let decoded = read_segment(&mut env, "legacy.axcol").unwrap();
    assert_eq!(decoded.num_rows, 1);
    assert_eq!(decoded.get_value(0, 0), Value::Int(7));
    let projected = read_segment_projected(&mut env, "legacy.axcol", &["v"]).unwrap();
    assert_eq!(projected.get_value(0, 0), Value::Int(7));
    let _ = codec::encode_row(&[Value::Int(1)]);
}
