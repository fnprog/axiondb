#[cfg(feature = "parquet")]
mod parquet_tests {
    use std::collections::BTreeMap;

    use axion_arrow::{
        export_column_batch_parquet, export_column_batch_parquet_with_specs,
        export_lakehouse_parquet, export_table_engine_parquet, import_lakehouse_parquet,
        import_table_engine_parquet, parquet_file_summary, parquet_to_column_batch,
        read_parquet_table, ParquetCompression, ParquetExportOptions, ParquetImportMode,
        ParquetImportOptions, ParquetTableImportMode, ParquetTableImportOptions,
        PARQUET_PRIMARY_KEY_KEY,
    };
    use axion_columnar::ColumnBatch;
    use axion_hal::{FaultConfig, SimEnv};
    use axion_lakehouse::{
        batch_from_rows, ColumnSpec, Lakehouse, LakehouseError, MemoryObjectStore, TableRef,
    };
    use axion_schema::{ColumnType, TableEngine, Value};

    fn full_schema() -> Vec<ColumnSpec> {
        vec![
            ColumnSpec::new("id", ColumnType::Int, false),
            ColumnSpec::new("name", ColumnType::Text, true),
            ColumnSpec::new("score", ColumnType::Float, true),
            ColumnSpec::new("active", ColumnType::Bool, false),
            ColumnSpec::new("payload", ColumnType::Blob, true),
            ColumnSpec::new("day", ColumnType::Date, true),
            ColumnSpec::new("ts", ColumnType::Timestamp, true),
        ]
    }

    fn full_rows() -> Vec<Vec<Value>> {
        vec![
            vec![
                Value::Int(1),
                Value::Text("alpha".to_string()),
                Value::Float(1.5),
                Value::Bool(true),
                Value::Blob(vec![1, 2, 3]),
                Value::Date(19723),
                Value::Timestamp(1_700_000_000_000_000),
            ],
            vec![
                Value::Int(2),
                Value::Null,
                Value::Null,
                Value::Bool(false),
                Value::Null,
                Value::Null,
                Value::Null,
            ],
            vec![
                Value::Int(3),
                Value::Text("gamma".to_string()),
                Value::Float(-0.25),
                Value::Bool(true),
                Value::Blob(Vec::new()),
                Value::Date(0),
                Value::Timestamp(0),
            ],
        ]
    }

    #[test]
    fn parquet_roundtrip_all_types_metadata_compression_and_stats() {
        let mut lh = Lakehouse::new(MemoryObjectStore::new());
        lh.create_table("all_types", full_schema(), "id").unwrap();
        lh.append_rows("all_types", "main", full_rows()).unwrap();

        let mut meta = BTreeMap::new();
        meta.insert("owner".to_string(), "axion".to_string());
        let options = ParquetExportOptions {
            compression: ParquetCompression::Snappy,
            row_group_rows: 2,
            statistics: true,
            metadata: meta.clone(),
        };
        let bytes = export_lakehouse_parquet(
            &mut lh,
            "all_types",
            &TableRef::main(),
            &options,
        )
        .unwrap();
        assert_eq!(&bytes[..4], b"PAR1");
        assert_eq!(&bytes[bytes.len() - 4..], b"PAR1");

        let summary = parquet_file_summary(&bytes).unwrap();
        assert_eq!(summary.num_rows, 3);
        assert_eq!(summary.num_row_groups, 2);
        assert_eq!(summary.row_group_rows, vec![2, 1]);
        assert!(summary.all_columns_have_statistics);
        assert_eq!(
            summary.metadata.get(PARQUET_PRIMARY_KEY_KEY).map(String::as_str),
            Some("id")
        );
        assert_eq!(summary.metadata.get("owner").map(String::as_str), Some("axion"));

        let parsed = read_parquet_table(&bytes).unwrap();
        assert_eq!(parsed.primary_key.as_deref(), Some("id"));
        assert_eq!(parsed.metadata.get("owner").map(String::as_str), Some("axion"));
        assert_eq!(parsed.schema, full_schema());
        assert_eq!(parsed.rows, full_rows());

        // Snappy compresses repeated text better than uncompressed.
        let uncompressed = export_lakehouse_parquet(
            &mut lh,
            "all_types",
            &TableRef::main(),
            &ParquetExportOptions {
                compression: ParquetCompression::Uncompressed,
                row_group_rows: 100,
                statistics: false,
                metadata: BTreeMap::new(),
            },
        )
        .unwrap();
        let summary_uncompressed = parquet_file_summary(&uncompressed).unwrap();
        assert!(!summary_uncompressed.all_columns_have_statistics);
        assert_eq!(summary_uncompressed.num_row_groups, 1);

        // Import into a fresh lakehouse table and verify exact round trip.
        let mut imported = Lakehouse::new(MemoryObjectStore::new());
        let id = import_lakehouse_parquet(
            &mut imported,
            "all_types",
            "main",
            &bytes,
            &ParquetImportOptions::default(),
        )
        .unwrap();
        assert_eq!(id, 2);
        let scan = imported.scan_rows("all_types", &TableRef::main()).unwrap();
        assert_eq!(scan.schema, full_schema());
        assert_eq!(scan.rows, full_rows());

        // Duplicate append is rejected, upsert replaces existing keys.
        let err = import_lakehouse_parquet(
            &mut imported,
            "all_types",
            "main",
            &bytes,
            &ParquetImportOptions::default(),
        )
        .unwrap_err();
        assert!(matches!(
            err,
            axion_arrow::ParquetConnectorError::Lakehouse(LakehouseError::DuplicateKey)
        ));
        import_lakehouse_parquet(
            &mut imported,
            "all_types",
            "main",
            &bytes,
            &ParquetImportOptions {
                mode: ParquetImportMode::Upsert,
                ..Default::default()
            },
        )
        .unwrap();
        let scan = imported.scan_rows("all_types", &TableRef::main()).unwrap();
        assert_eq!(scan.rows, full_rows());
    }

    #[test]
    fn parquet_batch_and_table_engine_export() {
        let batch = batch_from_rows(
            &[
                ("id".to_string(), ColumnType::Int),
                ("flag".to_string(), ColumnType::Bool),
                ("day".to_string(), ColumnType::Date),
                ("ts".to_string(), ColumnType::Timestamp),
            ],
            &[vec![
                Value::Int(7),
                Value::Bool(true),
                Value::Date(20000),
                Value::Timestamp(123456789),
            ]],
        )
        .unwrap();
        let bytes = export_column_batch_parquet(&batch, &ParquetExportOptions::default()).unwrap();
        let (roundtrip, data) = parquet_to_column_batch(&bytes).unwrap();
        assert_eq!(roundtrip, batch);
        assert!(data.rows.is_empty());
        assert!(data.primary_key.is_none());

        let mut env = SimEnv::new(9700, FaultConfig::lossless());
        let mut engine = TableEngine::open(&mut env, "parquet_db").unwrap();
        engine
            .execute_sql("CREATE TABLE metrics (id INT PRIMARY KEY, label TEXT, day DATE, ts TIMESTAMP);")
            .unwrap();
        engine
            .insert_rows(
                "metrics",
                vec![vec![
                    Value::Int(1),
                    Value::Text("cpu".to_string()),
                    Value::Date(19723),
                    Value::Timestamp(42),
                ]],
            )
            .unwrap();
        let bytes = export_table_engine_parquet(&engine, "metrics", None, &ParquetExportOptions::default())
            .unwrap();
        let data = read_parquet_table(&bytes).unwrap();
        assert_eq!(data.primary_key.as_deref(), Some("id"));
        assert_eq!(data.schema[0].nullable, false);
        assert_eq!(data.schema[1].nullable, true);
        assert_eq!(
            data.rows,
            vec![vec![
                Value::Int(1),
                Value::Text("cpu".to_string()),
                Value::Date(19723),
                Value::Timestamp(42),
            ]]
        );
        let projected = export_table_engine_parquet(
            &engine,
            "metrics",
            Some(&["label"]),
            &ParquetExportOptions::default(),
        )
        .unwrap();
        let projected_data = read_parquet_table(&projected).unwrap();
        assert_eq!(projected_data.schema.len(), 1);
        assert_eq!(projected_data.schema[0].name, "label");
    }

    #[test]
    fn parquet_import_schema_evolution_and_errors() {
        let mut lh = Lakehouse::new(MemoryObjectStore::new());
        lh.create_table(
            "evolved",
            vec![
                ColumnSpec::new("id", ColumnType::Int, false),
                ColumnSpec::new("name", ColumnType::Text, true),
            ],
            "id",
        )
        .unwrap();
        lh.append_rows(
            "evolved",
            "main",
            vec![vec![Value::Int(1), Value::Text("old".to_string())]],
        )
        .unwrap();
        lh.add_column(
            "evolved",
            "main",
            ColumnSpec::new("extra", ColumnType::Int, true).with_default(Value::Int(9)),
        )
        .unwrap();

        let batch: ColumnBatch = batch_from_rows(
            &[
                ("id".to_string(), ColumnType::Int),
                ("name".to_string(), ColumnType::Text),
            ],
            &[vec![Value::Int(2), Value::Text("new".to_string())]],
        )
        .unwrap();
        let bytes = export_column_batch_parquet(&batch, &ParquetExportOptions::default()).unwrap();
        // No primary key metadata, existing table supplies it.
        import_lakehouse_parquet(
            &mut lh,
            "evolved",
            "main",
            &bytes,
            &ParquetImportOptions::default(),
        )
        .unwrap();
        let scan = lh.scan_rows("evolved", &TableRef::main()).unwrap();
        assert_eq!(
            scan.rows,
            vec![
                vec![Value::Int(1), Value::Text("old".to_string()), Value::Int(9)],
                vec![Value::Int(2), Value::Text("new".to_string()), Value::Int(9)],
            ]
        );

        // Missing primary key metadata on a new table is an explicit error.
        let mut fresh = Lakehouse::new(MemoryObjectStore::new());
        let err = import_lakehouse_parquet(
            &mut fresh,
            "fresh",
            "main",
            &bytes,
            &ParquetImportOptions::default(),
        )
        .unwrap_err();
        assert!(matches!(
            err,
            axion_arrow::ParquetConnectorError::InvalidInput(_)
        ));
        // create_table=false does not create a missing table.
        let mut fresh = Lakehouse::new(MemoryObjectStore::new());
        let err = import_lakehouse_parquet(
            &mut fresh,
            "fresh",
            "main",
            &bytes,
            &ParquetImportOptions {
                primary_key: Some("id".to_string()),
                create_table: false,
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(matches!(
            err,
            axion_arrow::ParquetConnectorError::Lakehouse(LakehouseError::NotFound(_))
        ));

        // Type mismatch against existing manifest fails clearly.
        let mut wrong = Lakehouse::new(MemoryObjectStore::new());
        wrong
            .create_table(
                "wrong",
                vec![
                    ColumnSpec::new("id", ColumnType::Int, false),
                    ColumnSpec::new("name", ColumnType::Int, true),
                ],
                "id",
            )
            .unwrap();
        let err = import_lakehouse_parquet(
            &mut wrong,
            "wrong",
            "main",
            &bytes,
            &ParquetImportOptions::default(),
        )
        .unwrap_err();
        assert!(matches!(err, axion_arrow::ParquetConnectorError::Schema(_)));

        // Corrupt bytes and zero row_group_rows are rejected.
        assert!(matches!(
            read_parquet_table(b"not parquet"),
            Err(axion_arrow::ParquetConnectorError::Parquet(_))
        ));
        assert!(matches!(
            export_column_batch_parquet(
                &batch,
                &ParquetExportOptions {
                    row_group_rows: 0,
                    ..Default::default()
                }
            ),
            Err(axion_arrow::ParquetConnectorError::InvalidInput(_))
        ));
        assert!(matches!(
            read_parquet_table(b""),
            Err(axion_arrow::ParquetConnectorError::InvalidInput(_))
        ));

        // Empty batches still produce a valid schema-carrying Parquet file.
        let empty = batch_from_rows(
            &[
                ("id".to_string(), ColumnType::Int),
                ("day".to_string(), ColumnType::Date),
            ],
            &[],
        )
        .unwrap();
        let empty_bytes = export_column_batch_parquet(&empty, &ParquetExportOptions::default()).unwrap();
        let (empty_roundtrip, meta) = parquet_to_column_batch(&empty_bytes).unwrap();
        assert_eq!(empty_roundtrip, empty);
        assert_eq!(meta.schema.len(), 2);
        let mut empty_lh = Lakehouse::new(MemoryObjectStore::new());
        import_lakehouse_parquet(
            &mut empty_lh,
            "empty_t",
            "main",
            &empty_bytes,
            &ParquetImportOptions {
                primary_key: Some("id".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        let scan = empty_lh.scan_rows("empty_t", &TableRef::main()).unwrap();
        assert!(scan.rows.is_empty());

        // Unsupported Arrow types are rejected before writing.
        let unsupported = arrow_array::RecordBatch::try_new(
            std::sync::Arc::new(arrow_schema::Schema::new(vec![
                arrow_schema::Field::new("x", arrow_schema::DataType::Int32, true),
            ])),
            vec![std::sync::Arc::new(arrow_array::Int32Array::from(vec![1]))],
        )
        .unwrap();
        assert!(matches!(
            axion_arrow::export_record_batch_parquet(
                &unsupported,
                &BTreeMap::new(),
                &ParquetExportOptions::default()
            ),
            Err(axion_arrow::ParquetConnectorError::Schema(_))
        ));
    }


    fn parquet_for_specs(specs: &[ColumnSpec], rows: &[Vec<Value>], pk: Option<&str>) -> Vec<u8> {
        let pairs: Vec<(String, ColumnType)> = specs
            .iter()
            .map(|c| (c.name.clone(), c.col_type))
            .collect();
        let batch = batch_from_rows(&pairs, rows).unwrap();
        export_column_batch_parquet_with_specs(
            &batch,
            specs,
            pk,
            &ParquetExportOptions::default(),
        )
        .unwrap()
    }

    #[test]
    fn parquet_import_table_engine_creates_schema_and_persists_across_reopen() {
        let bytes = parquet_for_specs(&full_schema(), &full_rows(), Some("id"));
        let mut env = SimEnv::new(9701, FaultConfig::lossless());
        {
            let mut engine = TableEngine::open(&mut env, "parquet_import_create").unwrap();
            let summary = import_table_engine_parquet(
                &mut engine,
                "all_types",
                &bytes,
                &ParquetTableImportOptions::default(),
            )
            .unwrap();
            assert_eq!(summary.table, "all_types");
            assert!(summary.created);
            assert_eq!(summary.inserted, 3);
            assert_eq!(summary.updated, 0);
            assert_eq!(summary.skipped, 0);
            assert_eq!(summary.inserted + summary.updated + summary.skipped, 3);

            let schema = engine.get_table("all_types").unwrap();
            assert_eq!(schema.columns.len(), full_schema().len());
            assert_eq!(schema.columns[schema.pk_idx].name, "id");
            assert!(schema.columns[schema.pk_idx].primary_key);
            assert!(!schema.columns[schema.pk_idx].nullable);
            let types: Vec<(String, ColumnType, bool)> = schema
                .columns
                .iter()
                .map(|c| (c.name.clone(), c.col_type, c.nullable))
                .collect();
            assert_eq!(
                types,
                vec![
                    ("id".to_string(), ColumnType::Int, false),
                    ("name".to_string(), ColumnType::Text, true),
                    ("score".to_string(), ColumnType::Float, true),
                    ("active".to_string(), ColumnType::Bool, false),
                    ("payload".to_string(), ColumnType::Blob, true),
                    ("day".to_string(), ColumnType::Date, true),
                    ("ts".to_string(), ColumnType::Timestamp, true),
                ]
            );
            assert_eq!(engine.scan_table("all_types").unwrap(), full_rows());
        }
        // Durable reopen: schema, constraints, and rows survive a fresh engine open.
        {
            let reopened = TableEngine::open(&mut env, "parquet_import_create").unwrap();
            let schema = reopened.get_table("all_types").unwrap();
            assert!(schema.columns[schema.pk_idx].primary_key);
            assert!(!schema.columns[schema.pk_idx].nullable);
            assert_eq!(reopened.scan_table("all_types").unwrap(), full_rows());
        }
    }

    #[test]
    fn parquet_import_table_engine_modes_constraints_and_conversions() {
        let mut env = SimEnv::new(9702, FaultConfig::lossless());
        let mut engine = TableEngine::open(&mut env, "parquet_import_modes").unwrap();
        engine
            .execute_sql(
                "CREATE TABLE items (
                    id INT PRIMARY KEY,
                    qty INT DEFAULT 5 CHECK (qty >= 0),
                    label TEXT UNIQUE,
                    day DATE,
                    at TIMESTAMP
                );",
            )
            .unwrap();

        // Missing qty uses the column default; Text columns convert to DATE/TIMESTAMP.
        let base_specs = vec![
            ColumnSpec::new("id", ColumnType::Int, false),
            ColumnSpec::new("label", ColumnType::Text, true),
            ColumnSpec::new("day", ColumnType::Text, true),
            ColumnSpec::new("at", ColumnType::Text, true),
        ];
        let base_rows = vec![
            vec![
                Value::Int(1),
                Value::Text("alpha".to_string()),
                Value::Text("2024-01-02".to_string()),
                Value::Text("2024-01-02 03:04:05".to_string()),
            ],
            vec![Value::Int(2), Value::Text("beta".to_string()), Value::Null, Value::Null],
        ];
        let base = parquet_for_specs(&base_specs, &base_rows, None);
        let options = ParquetTableImportOptions {
            primary_key: Some("id".to_string()),
            mode: ParquetTableImportMode::Insert,
            create_table: true,
        };
        let summary = import_table_engine_parquet(&mut engine, "items", &base, &options).unwrap();
        assert!(!summary.created);
        assert_eq!(summary.inserted, 2);
        let expected_day = axion_schema::types::parse_date("2024-01-02").unwrap();
        let expected_ts = axion_schema::types::parse_timestamp("2024-01-02 03:04:05").unwrap();
        assert_eq!(
            engine.get_by_pk("items", &Value::Int(1)).unwrap(),
            Some(vec![
                Value::Int(1),
                Value::Int(5),
                Value::Text("alpha".to_string()),
                Value::Date(expected_day),
                Value::Timestamp(expected_ts),
            ])
        );

        // Strict Insert rejects duplicates and rolls back the whole transaction.
        let duplicate = parquet_for_specs(
            &base_specs,
            &[
                vec![Value::Int(3), Value::Text("gamma".to_string()), Value::Null, Value::Null],
                vec![
                    Value::Int(1),
                    Value::Text("dup".to_string()),
                    Value::Null,
                    Value::Null,
                ],
            ],
            None,
        );
        let err = import_table_engine_parquet(&mut engine, "items", &duplicate, &options).unwrap_err();
        assert!(matches!(err, axion_arrow::ParquetConnectorError::Schema(_)), "{err:?}");
        assert_eq!(engine.get_by_pk("items", &Value::Int(3)).unwrap(), None);
        assert_eq!(engine.get_by_pk("items", &Value::Int(1)).unwrap().unwrap()[2], Value::Text("alpha".to_string()));

        // Append skips existing primary keys (including repeats in the same file) and inserts new ones.
        let append = parquet_for_specs(
            &base_specs,
            &[
                vec![Value::Int(1), Value::Text("skip1".to_string()), Value::Null, Value::Null],
                vec![Value::Int(3), Value::Text("gamma".to_string()), Value::Null, Value::Null],
                vec![Value::Int(3), Value::Text("skip-duplicate".to_string()), Value::Null, Value::Null],
            ],
            None,
        );
        let summary = import_table_engine_parquet(
            &mut engine,
            "items",
            &append,
            &ParquetTableImportOptions {
                mode: ParquetTableImportMode::Append,
                ..options.clone()
            },
        )
        .unwrap();
        assert_eq!(summary.inserted, 1);
        assert_eq!(summary.skipped, 2);
        assert_eq!(
            engine.get_by_pk("items", &Value::Int(3)).unwrap().unwrap()[2],
            Value::Text("gamma".to_string())
        );

        // Upsert replaces existing rows by primary key and inserts new rows.
        let upsert = parquet_for_specs(
            &base_specs,
            &[
                vec![Value::Int(2), Value::Text("beta2".to_string()), Value::Null, Value::Null],
                vec![Value::Int(4), Value::Text("delta".to_string()), Value::Null, Value::Null],
            ],
            None,
        );
        let summary = import_table_engine_parquet(
            &mut engine,
            "items",
            &upsert,
            &ParquetTableImportOptions {
                mode: ParquetTableImportMode::Upsert,
                ..options.clone()
            },
        )
        .unwrap();
        assert_eq!(summary.inserted, 1);
        assert_eq!(summary.updated, 1);
        assert_eq!(
            engine.get_by_pk("items", &Value::Int(2)).unwrap().unwrap()[2],
            Value::Text("beta2".to_string())
        );

        // Constraint violation during upsert rolls back prior inserts in the same import.
        let bad_upsert = parquet_for_specs(
            &base_specs,
            &[
                vec![Value::Int(5), Value::Text("epsilon".to_string()), Value::Null, Value::Null],
                vec![Value::Int(2), Value::Text("alpha".to_string()), Value::Null, Value::Null],
            ],
            None,
        );
        let err = import_table_engine_parquet(
            &mut engine,
            "items",
            &bad_upsert,
            &ParquetTableImportOptions {
                mode: ParquetTableImportMode::Upsert,
                ..options.clone()
            },
        )
        .unwrap_err();
        assert!(matches!(err, axion_arrow::ParquetConnectorError::Schema(_)), "{err:?}");
        assert_eq!(engine.get_by_pk("items", &Value::Int(5)).unwrap(), None);
        assert_eq!(
            engine.get_by_pk("items", &Value::Int(2)).unwrap().unwrap()[2],
            Value::Text("beta2".to_string())
        );

        // Int -> Float conversion and CHECK constraint enforcement.
        engine
            .execute_sql("CREATE TABLE floats (id INT PRIMARY KEY, amount FLOAT CHECK (amount >= 0));")
            .unwrap();
        let ints = parquet_for_specs(
            &[
                ColumnSpec::new("id", ColumnType::Int, false),
                ColumnSpec::new("amount", ColumnType::Int, true),
            ],
            &[vec![Value::Int(1), Value::Int(7)]],
            Some("id"),
        );
        import_table_engine_parquet(&mut engine, "floats", &ints, &ParquetTableImportOptions::default())
            .unwrap();
        assert_eq!(
            engine.get_by_pk("floats", &Value::Int(1)).unwrap(),
            Some(vec![Value::Int(1), Value::Float(7.0)])
        );
        let negative = parquet_for_specs(
            &[
                ColumnSpec::new("id", ColumnType::Int, false),
                ColumnSpec::new("amount", ColumnType::Int, true),
            ],
            &[
                vec![Value::Int(2), Value::Int(1)],
                vec![Value::Int(3), Value::Int(-1)],
            ],
            Some("id"),
        );
        let err = import_table_engine_parquet(
            &mut engine,
            "floats",
            &negative,
            &ParquetTableImportOptions::default(),
        )
        .unwrap_err();
        assert!(matches!(err, axion_arrow::ParquetConnectorError::Schema(_)), "{err:?}");
        assert_eq!(engine.get_by_pk("floats", &Value::Int(2)).unwrap(), None);

        // PK metadata mismatch against an existing table is rejected.
        let mismatch = parquet_for_specs(
            &[
                ColumnSpec::new("id", ColumnType::Int, false),
                ColumnSpec::new("amount", ColumnType::Int, true),
            ],
            &[vec![Value::Int(4), Value::Int(2)]],
            Some("amount"),
        );
        let err =
            import_table_engine_parquet(&mut engine, "floats", &mismatch, &ParquetTableImportOptions::default())
                .unwrap_err();
        assert!(matches!(err, axion_arrow::ParquetConnectorError::Schema(_)), "{err:?}");
    }

    #[test]
    fn parquet_import_table_engine_rejects_invalid_inputs_atomically() {
        let mut env = SimEnv::new(9703, FaultConfig::lossless());
        let mut engine = TableEngine::open(&mut env, "parquet_import_errors").unwrap();
        engine
            .execute_sql("CREATE TABLE strict (id INT PRIMARY KEY, required TEXT NOT NULL);")
            .unwrap();

        // Missing non-nullable column without default.
        let missing = parquet_for_specs(
            &[ColumnSpec::new("id", ColumnType::Int, false)],
            &[vec![Value::Int(1)]],
            None,
        );
        let err = import_table_engine_parquet(
            &mut engine,
            "strict",
            &missing,
            &ParquetTableImportOptions {
                primary_key: Some("id".to_string()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(matches!(err, axion_arrow::ParquetConnectorError::Schema(_)), "{err:?}");

        // Incompatible source/target types are rejected before writing.
        let wrong_type = parquet_for_specs(
            &[
                ColumnSpec::new("id", ColumnType::Int, false),
                ColumnSpec::new("required", ColumnType::Int, true),
            ],
            &[vec![Value::Int(1), Value::Int(9)]],
            None,
        );
        let err = import_table_engine_parquet(
            &mut engine,
            "strict",
            &wrong_type,
            &ParquetTableImportOptions {
                primary_key: Some("id".to_string()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(matches!(err, axion_arrow::ParquetConnectorError::Schema(_)), "{err:?}");

        // Missing PK metadata on table creation.
        let no_pk = parquet_for_specs(
            &[ColumnSpec::new("id", ColumnType::Int, true)],
            &[vec![Value::Int(1)]],
            None,
        );
        let err = import_table_engine_parquet(
            &mut engine,
            "new_table",
            &no_pk,
            &ParquetTableImportOptions::default(),
        )
        .unwrap_err();
        assert!(matches!(err, axion_arrow::ParquetConnectorError::InvalidInput(_)), "{err:?}");
        assert!(engine.get_table("new_table").is_err());

        // create_table=false refuses a missing table.
        let err = import_table_engine_parquet(
            &mut engine,
            "new_table",
            &no_pk,
            &ParquetTableImportOptions {
                primary_key: Some("id".to_string()),
                create_table: false,
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(matches!(err, axion_arrow::ParquetConnectorError::Schema(_)), "{err:?}");
        assert!(engine.get_table("new_table").is_err());

        // Null in an existing table's NOT NULL column rolls back earlier rows in the import.
        let null_required = parquet_for_specs(
            &[
                ColumnSpec::new("id", ColumnType::Int, false),
                ColumnSpec::new("required", ColumnType::Text, true),
            ],
            &[
                vec![Value::Int(1), Value::Text("ok".to_string())],
                vec![Value::Int(2), Value::Null],
            ],
            Some("id"),
        );
        let err = import_table_engine_parquet(
            &mut engine,
            "strict",
            &null_required,
            &ParquetTableImportOptions::default(),
        )
        .unwrap_err();
        assert!(matches!(err, axion_arrow::ParquetConnectorError::Schema(_)), "{err:?}");
        assert!(engine.scan_table("strict").unwrap().is_empty());

        // Duplicate primary keys in Insert mode roll back table creation too.
        let duplicate_new = parquet_for_specs(
            &[
                ColumnSpec::new("id", ColumnType::Int, false),
                ColumnSpec::new("required", ColumnType::Text, false),
            ],
            &[
                vec![Value::Int(1), Value::Text("one".to_string())],
                vec![Value::Int(1), Value::Text("two".to_string())],
            ],
            Some("id"),
        );
        let err = import_table_engine_parquet(
            &mut engine,
            "new_table",
            &duplicate_new,
            &ParquetTableImportOptions::default(),
        )
        .unwrap_err();
        assert!(matches!(err, axion_arrow::ParquetConnectorError::Schema(_)), "{err:?}");
        assert!(engine.get_table("new_table").is_err());

        // Corrupt input and empty input report typed errors.
        assert!(matches!(
            import_table_engine_parquet(&mut engine, "x", b"not parquet", &Default::default()),
            Err(axion_arrow::ParquetConnectorError::Parquet(_))
        ));
        assert!(matches!(
            import_table_engine_parquet(&mut engine, "x", b"", &Default::default()),
            Err(axion_arrow::ParquetConnectorError::InvalidInput(_))
        ));

        // Valid import into a table created from the file works after earlier failures left no
        // dangling transaction state.
        let valid = parquet_for_specs(
            &[
                ColumnSpec::new("id", ColumnType::Int, false),
                ColumnSpec::new("required", ColumnType::Text, false),
            ],
            &[vec![Value::Int(9), Value::Text("ok".to_string())]],
            Some("id"),
        );
        let summary =
            import_table_engine_parquet(&mut engine, "new_table", &valid, &Default::default())
                .unwrap();
        assert!(summary.created);
        assert_eq!(summary.inserted, 1);
        assert_eq!(
            engine.scan_table("new_table").unwrap(),
            vec![vec![Value::Int(9), Value::Text("ok".to_string())]]
        );
    }
}

#[cfg(feature = "datafusion")]
mod datafusion_tests {
    use axion_arrow::{
        query_lakehouse_sql, query_lakehouse_sql_sync, register_lakehouse_table,
        LakehouseTableProvider,
    };
    use axion_lakehouse::{ColumnSpec, Lakehouse, MemoryObjectStore, TableRef};
    use axion_schema::{ColumnType, Value};
    use datafusion::datasource::TableProvider;
    use datafusion::logical_expr::{col, lit, TableProviderFilterPushDown};
    use datafusion::prelude::SessionContext;

    fn sample_lakehouse() -> Lakehouse<MemoryObjectStore> {
        let mut lh = Lakehouse::new(MemoryObjectStore::new());
        lh.create_table(
            "sales",
            vec![
                ColumnSpec::new("id", ColumnType::Int, false),
                ColumnSpec::new("region", ColumnType::Text, false),
                ColumnSpec::new("amount", ColumnType::Int, true),
                ColumnSpec::new("day", ColumnType::Date, true),
                ColumnSpec::new("ts", ColumnType::Timestamp, true),
            ],
            "id",
        )
        .unwrap();
        lh.append_rows(
            "sales",
            "main",
            vec![
                vec![
                    Value::Int(1),
                    Value::Text("east".to_string()),
                    Value::Int(100),
                    Value::Date(19723),
                    Value::Timestamp(1_700_000_000_000_000),
                ],
                vec![
                    Value::Int(2),
                    Value::Text("west".to_string()),
                    Value::Int(50),
                    Value::Null,
                    Value::Null,
                ],
                vec![
                    Value::Int(3),
                    Value::Text("east".to_string()),
                    Value::Int(25),
                    Value::Date(19724),
                    Value::Timestamp(1_700_000_001_000_000),
                ],
                vec![
                    Value::Int(4),
                    Value::Text("east".to_string()),
                    Value::Null,
                    Value::Date(19725),
                    Value::Timestamp(1_700_000_002_000_000),
                ],
            ],
        )
        .unwrap();
        lh
    }

    #[tokio::test]
    async fn datafusion_queries_lakehouse_with_filter_projection_limit() {
        let ctx = SessionContext::new();
        register_lakehouse_table(
            &ctx,
            "sales",
            sample_lakehouse(),
            "sales",
            TableRef::main(),
        )
        .unwrap();

        let batches = ctx
            .sql(
                "SELECT region, SUM(amount) AS total FROM sales \
                 WHERE amount > 20 AND region = 'east' \
                 GROUP BY region ORDER BY region",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let total = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(total.value(0), 125);

        let limited = ctx
            .sql("SELECT id, region FROM sales WHERE id >= 2 ORDER BY id LIMIT 2")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(limited[0].num_rows(), 2);
        let ids = limited[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(ids.values(), &[2, 3]);

        // Nullable column round trip through DataFusion.
        let nulls = ctx
            .sql("SELECT COUNT(*) AS n FROM sales WHERE amount IS NULL")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let count = nulls[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(count.value(0), 1);
    }

    #[tokio::test]
    async fn datafusion_filter_pushdown_classification_and_query_helper() {
        let provider = LakehouseTableProvider::new(sample_lakehouse(), "sales", TableRef::main()).unwrap();
        let supported = col("amount").gt(lit(20i64));
        let unsupported = (col("amount") + lit(1i64)).gt(lit(20i64));
        let flags = provider
            .supports_filters_pushdown(&[&supported, &unsupported])
            .unwrap();
        assert_eq!(flags[0], TableProviderFilterPushDown::Inexact);
        assert_eq!(flags[1], TableProviderFilterPushDown::Unsupported);

        let result = query_lakehouse_sql(
            sample_lakehouse(),
            "sales",
            TableRef::main(),
            "s",
            "SELECT id, day, ts FROM s WHERE id = 1",
        )
        .await
        .unwrap();
        assert_eq!(result.columns, vec!["id", "day", "ts"]);
        assert_eq!(
            result.rows,
            vec![vec![
                Value::Int(1),
                Value::Date(19723),
                Value::Timestamp(1_700_000_000_000_000),
            ]]
        );

    }

    #[test]
    fn datafusion_query_sync_helper() {
        let sync_result = query_lakehouse_sql_sync(
            sample_lakehouse(),
            "sales",
            TableRef::main(),
            "s",
            "SELECT COUNT(*) AS n FROM s WHERE region = 'west'",
        )
        .unwrap();
        assert_eq!(sync_result.rows, vec![vec![Value::Int(1)]]);
    }

    #[tokio::test]
    async fn datafusion_new_predicates_filter_projection_and_limit_pushdown() {
        use std::sync::Arc;
        let mut lh = Lakehouse::new(MemoryObjectStore::new());
        lh.create_table(
            "big",
            vec![
                ColumnSpec::new("id", ColumnType::Int, false),
                ColumnSpec::new("region", ColumnType::Text, true),
                ColumnSpec::new("amount", ColumnType::Int, true),
                ColumnSpec::new("active", ColumnType::Bool, true),
            ],
            "id",
        )
        .unwrap();
        let rows: Vec<Vec<Value>> = (1..=2050i64)
            .map(|id| {
                vec![
                    Value::Int(id),
                    if id % 3 == 0 {
                        Value::Null
                    } else {
                        Value::Text(format!("region-{}", id % 5))
                    },
                    if id % 7 == 0 {
                        Value::Null
                    } else {
                        Value::Int(id % 100)
                    },
                    if id % 11 == 0 {
                        Value::Null
                    } else {
                        Value::Bool(id % 2 == 0)
                    },
                ]
            })
            .collect();
        lh.append_rows("big", "main", rows).unwrap();
        let provider = Arc::new(
            LakehouseTableProvider::new(lh, "big", TableRef::main()).unwrap(),
        );
        let ctx = SessionContext::new();
        ctx.register_table("big", provider.clone()).unwrap();

        let batches = ctx
            .sql("SELECT id, region FROM big WHERE id BETWEEN 1025 AND 1030 ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(ids.values(), &[1025, 1026, 1027, 1028, 1029, 1030]);
        let stats = provider.last_scan_stats();
        assert!(stats.row_groups_pruned >= 2, "{stats:?}");

        let batches = ctx
            .sql("SELECT id FROM big WHERE id IN (1, 2049) ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(ids.values(), &[1, 2049]);

        let batches = ctx
            .sql("SELECT id, region FROM big WHERE region LIKE 'region-1%' ORDER BY id LIMIT 3")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches[0].num_rows(), 3);

        let batches = ctx
            .sql("SELECT id FROM big WHERE active IS TRUE ORDER BY id LIMIT 4")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(ids.values(), &[2, 4, 6, 8]);

        // Unordered LIMIT can be pushed into the provider scan (single-insert fast path).
        let batches = ctx
            .sql("SELECT id, amount FROM big LIMIT 3")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches[0].num_rows(), 3);
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(ids.values(), &[1, 2, 3]);
        let stats = provider.last_scan_stats();
        assert!(stats.row_groups_scanned <= 1, "{stats:?}");
    }

    #[tokio::test]
    async fn datafusion_lakehouse_snapshot_time_travel() {
        let mut lh = sample_lakehouse();
        let snapshot = lh.resolve_manifest("sales", &TableRef::main()).unwrap().id;
        lh.upsert_rows(
            "sales",
            "main",
            vec![vec![
                Value::Int(1),
                Value::Text("east".to_string()),
                Value::Int(999),
                Value::Date(19723),
                Value::Timestamp(1_700_000_000_000_000),
            ]],
        )
        .unwrap();
        let old = query_lakehouse_sql(
            lh,
            "sales",
            TableRef::snapshot(snapshot),
            "s",
            "SELECT amount FROM s WHERE id = 1",
        )
        .await
        .unwrap();
        assert_eq!(old.rows, vec![vec![Value::Int(100)]]);
    }
}


#[cfg(all(feature = "parquet", feature = "datafusion"))]
mod parquet_datafusion_combined_tests {
    use std::sync::Arc;

    use axion_arrow::{
        export_lakehouse_parquet, import_lakehouse_parquet, LakehouseTableProvider,
        ParquetExportOptions, ParquetImportOptions,
    };
    use axion_lakehouse::{ColumnSpec, Lakehouse, MemoryObjectStore, TableRef};
    use axion_schema::{ColumnType, Value};
    use datafusion::prelude::SessionContext;

    #[tokio::test]
    async fn parquet_roundtrip_after_schema_evolution_queries_through_datafusion() {
        let mut lh = Lakehouse::new(MemoryObjectStore::new());
        lh.create_table(
            "events",
            vec![
                ColumnSpec::new("id", ColumnType::Int, false),
                ColumnSpec::new("kind", ColumnType::Text, true),
                ColumnSpec::new("score", ColumnType::Float, true),
                ColumnSpec::new("day", ColumnType::Date, true),
                ColumnSpec::new("ts", ColumnType::Timestamp, true),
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
                        Value::Text(format!("k{}", id % 4))
                    },
                    if id % 9 == 0 {
                        Value::Null
                    } else {
                        Value::Float(id as f64 * 0.5)
                    },
                    if id % 13 == 0 { Value::Null } else { Value::Date(19_000 + id as i32) },
                    if id % 17 == 0 {
                        Value::Null
                    } else {
                        Value::Timestamp(id * 1_000_000)
                    },
                ]
            })
            .collect();
        lh.append_rows("events", "main", rows).unwrap();
        lh.add_column(
            "events",
            "main",
            ColumnSpec::new("extra", ColumnType::Int, false).with_default(Value::Int(7)),
        )
        .unwrap();
        let bytes = export_lakehouse_parquet(
            &mut lh,
            "events",
            &TableRef::main(),
            &ParquetExportOptions::default(),
        )
        .unwrap();
        let mut copied = Lakehouse::new(MemoryObjectStore::new());
        import_lakehouse_parquet(
            &mut copied,
            "events_copy",
            "main",
            &bytes,
            &ParquetImportOptions::default(),
        )
        .unwrap();
        // Imported table has the evolved extra column with defaults preserved.
        let provider = Arc::new(
            LakehouseTableProvider::new(copied, "events_copy", TableRef::main()).unwrap(),
        );
        let ctx = SessionContext::new();
        ctx.register_table("events_copy", provider.clone()).unwrap();
        let batches = ctx
            .sql(
                "SELECT id, kind, extra FROM events_copy                  WHERE id BETWEEN 2046 AND 2050 AND kind LIKE 'k%'                  ORDER BY id LIMIT 4",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(ids.values(), &[2046, 2047, 2048, 2049]);
        let extras = batches[0]
            .column(2)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(extras.values(), &[7, 7, 7, 7]);
    }
}
