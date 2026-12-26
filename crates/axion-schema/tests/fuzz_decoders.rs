use axion_hal::DeterministicRng;
use axion_schema::codec::{encode_row, decode_row};
use axion_schema::{TextCollation, ColumnDef, ColumnType, FkAction, ForeignKeyDef, IndexDef, TableSchema, Value};

#[test]
fn test_row_and_schema_decoders_fuzz_never_panic() {
    let mut rng = DeterministicRng::new(0xF00D_0422);

    for _ in 0..3_000u64 {
        let len = rng.gen_range(256) as usize;
        let mut bytes = vec![0u8; len];
        rng.fill_bytes(&mut bytes);
        let _ = decode_row(&bytes);
        let _ = TableSchema::decode(&bytes);
    }

    let valid_row = encode_row(&[
        Value::Int(-42),
        Value::Float(3.25),
        Value::Bool(true),
        Value::Text("hello".to_string()),
        Value::Blob(vec![1, 2, 3, 4]),
        Value::Null,
    ]);
    let schema = TableSchema {
        id: 7,
        name: "fuzz_table".to_string(),
        columns: vec![
            ColumnDef {
                name: "id".to_string(),
                col_type: ColumnType::Int,
                nullable: false,
                primary_key: true,
                unique: true,
                default: None, generated: None,
                collation: TextCollation::Binary,
},
            ColumnDef {
                name: "name".to_string(),
                col_type: ColumnType::Text,
                nullable: true,
                primary_key: false,
                unique: false,
                default: None, generated: None,
                collation: TextCollation::Binary,
},
        ],
        pk_idx: 0,
        indexes: vec![IndexDef {
            id: 1,
            name: "fuzz_a_b".to_string(),
            column_idx: 0,
            extra_column_indices: vec![1],
            unique: true,
            jsonb_path: None,
            expr_func: None,
            zone_map: false,

            collation: None,
}],
        next_index_id: 2,
        checks: Vec::new(),
        foreign_keys: vec![ForeignKeyDef {
            name: "fuzz_fk".to_string(),
            column: "id".to_string(),
            extra_columns: vec!["name".to_string()],
            ref_table: "parent".to_string(),
            ref_column: "id".to_string(),
            extra_ref_columns: vec!["code".to_string()],
            on_delete: FkAction::Cascade,
            on_update: FkAction::SetNull,
        }],
        valid_time: None,
        system_time: None,
    };
    let valid_schema = schema.encode();

    for _ in 0..1_500u64 {
        let mut row = valid_row.clone();
        for _ in 0..(1 + rng.gen_range(8)) {
            let idx = rng.gen_range(row.len() as u64) as usize;
            row[idx] ^= (1 + rng.gen_range(255)) as u8;
        }
        if rng.gen_bool(1, 4) {
            let cut = rng.gen_range(row.len() as u64) as usize;
            row.truncate(cut);
        }
        let _ = decode_row(&row);

        let mut encoded = valid_schema.clone();
        for _ in 0..(1 + rng.gen_range(8)) {
            let idx = rng.gen_range(encoded.len() as u64) as usize;
            encoded[idx] ^= (1 + rng.gen_range(255)) as u8;
        }
        if rng.gen_bool(1, 4) {
            let cut = rng.gen_range(encoded.len() as u64) as usize;
            encoded.truncate(cut);
        }
        let _ = TableSchema::decode(&encoded);
    }
}
