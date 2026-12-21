#[cfg(feature = "arrow")]
mod arrow_tests {
    use arrow_array::{Array, BinaryArray, BooleanArray, Float64Array, Int64Array, StringArray};
    use arrow_schema::DataType;
    use axion_arrow::{export_columnar_to_record_batch, table_to_record_batch};
    use axion_hal::{FaultConfig, SimEnv};
    use axion_schema::{TableEngine, Value};
    use axion_storage::{ColumnarExport, RowStore, StorageEngine};

    #[test]
    fn test_arrow_export_table_to_record_batch() {
        let mut env = SimEnv::new(9400, FaultConfig::lossless());
        let mut engine = TableEngine::open(&mut env, "arrow_db").unwrap();
        engine
            .execute_sql(
                "CREATE TABLE events (
                    id INT PRIMARY KEY,
                    region TEXT NOT NULL,
                    latency FLOAT,
                    ok BOOL NOT NULL,
                    payload BLOB
                );",
            )
            .unwrap();
        engine
            .insert_rows(
                "events",
                vec![
                    vec![
                        Value::Int(1),
                        Value::Text("us-east".to_string()),
                        Value::Float(12.5),
                        Value::Bool(true),
                        Value::Blob(vec![1, 2]),
                    ],
                    vec![
                        Value::Int(2),
                        Value::Text("eu-west".to_string()),
                        Value::Null,
                        Value::Bool(false),
                        Value::Null,
                    ],
                    vec![
                        Value::Int(3),
                        Value::Text("us-east".to_string()),
                        Value::Float(7.25),
                        Value::Bool(true),
                        Value::Blob(vec![3]),
                    ],
                ],
            )
            .unwrap();

        let batch = table_to_record_batch(&engine, "events", None).unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.num_columns(), 5);
        let schema = batch.schema();
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
        assert_eq!(schema.field(2).data_type(), &DataType::Float64);
        assert_eq!(schema.field(3).data_type(), &DataType::Boolean);
        assert_eq!(schema.field(4).data_type(), &DataType::Binary);

        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.values(), &[1, 2, 3]);
        let regions = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(regions.value(0), "us-east");
        assert_eq!(regions.value(2), "us-east");
        let latency = batch
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!(latency.is_null(1));
        assert_eq!(latency.value(0), 12.5);
        let ok = batch
            .column(3)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(!ok.value(1));
        let payload = batch
            .column(4)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        assert_eq!(payload.value(0), &[1u8, 2]);
        assert!(payload.is_null(1));

        let projected = table_to_record_batch(&engine, "events", Some(&["region", "id"])).unwrap();
        assert_eq!(projected.num_columns(), 2);
        assert_eq!(projected.schema().field(0).name(), "region");
        assert_eq!(projected.schema().field(1).name(), "id");
    }

    #[test]
    fn test_arrow_export_columnar_export_row_store() {
        let mut env = SimEnv::new(9401, FaultConfig::lossless());
        let mut store = RowStore::open(&mut env, "arrow_kv").unwrap();
        store.put(b"a", b"one").unwrap();
        store.put(b"b", b"\x00\xff").unwrap();
        let record = export_columnar_to_record_batch(&store).unwrap();
        assert_eq!(record.num_rows(), 2);
        assert_eq!(record.schema().field(0).data_type(), &DataType::Binary);
        let keys = record
            .column(0)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        let values = record
            .column(1)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        assert_eq!(keys.value(0), b"a");
        assert_eq!(values.value(0), b"one");
        assert_eq!(values.value(1), b"\x00\xff");

        // Direct ColumnBatch conversion covers the same path as table export.
        let batch = store.export_kv_columns();
        let from_kv = axion_arrow::kv_columns_to_record_batch(&batch.0, &batch.1).unwrap();
        assert_eq!(from_kv.num_rows(), 2);
    }

    #[test]
    fn test_arrow_empty_batch_and_mismatched_columns_error() {
        use axion_columnar::{ColumnArray, ColumnBatch, NullBitmap};
        use axion_arrow::column_batch_to_record_batch;
        let empty = ColumnBatch::new(
            vec![("id".to_string(), axion_schema::ColumnType::Int)],
            vec![ColumnArray::Int64 {
                values: Vec::new(),
                validity: NullBitmap::new_empty(),
            }],
            0,
        );
        let record = column_batch_to_record_batch(&empty).unwrap();
        assert_eq!(record.num_rows(), 0);
        assert_eq!(record.num_columns(), 1);

        let malformed = ColumnBatch {
            schema: vec![("id".to_string(), axion_schema::ColumnType::Int)],
            columns: Vec::new(),
            num_rows: 0,
        };
        assert!(column_batch_to_record_batch(&malformed).is_err());
    }
}

#[cfg(feature = "datafusion")]
mod datafusion_tests {
    use arrow_array::{Int64Array, StringArray};
    use axion_arrow::{register_columnar_export, register_table_engine};
    use axion_hal::{FaultConfig, SimEnv};
    use axion_schema::TableEngine;
    use axion_storage::{RowStore, StorageEngine};
    use datafusion::prelude::SessionContext;

    #[tokio::test]
    async fn test_datafusion_query_over_axion_table() {
        let mut env = SimEnv::new(9500, FaultConfig::lossless());
        let mut engine = TableEngine::open(&mut env, "df_db").unwrap();
        engine
            .execute_sql(
                "CREATE TABLE sales (
                    id INT PRIMARY KEY,
                    region TEXT NOT NULL,
                    amount INT NOT NULL,
                    active BOOL NOT NULL
                );
                INSERT INTO sales VALUES
                    (1, 'east', 100, true),
                    (2, 'west', 50, true),
                    (3, 'east', 25, false),
                    (4, 'east', 75, true);",
            )
            .unwrap();

        let ctx = SessionContext::new();
        register_table_engine(&ctx, "sales", &engine, "sales", None).unwrap();
        let batches = ctx
            .sql(
                "SELECT region, SUM(amount) AS total \
                 FROM sales WHERE active = true GROUP BY region ORDER BY region",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 2);
        let regions = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let totals = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(regions.value(0), "east");
        assert_eq!(totals.value(0), 175);
        assert_eq!(regions.value(1), "west");
        assert_eq!(totals.value(1), 50);

        let projected = SessionContext::new();
        register_table_engine(&projected, "sales_proj", &engine, "sales", Some(&["region"]))
            .unwrap();
        let counted = projected
            .sql("SELECT COUNT(*) AS n FROM sales_proj")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let count = counted[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(count.value(0), 4);
    }

    #[tokio::test]
    async fn test_datafusion_query_over_columnar_export() {
        let mut env = SimEnv::new(9501, FaultConfig::lossless());
        let mut store = RowStore::open(&mut env, "df_kv").unwrap();
        store.put(b"alpha", b"1").unwrap();
        store.put(b"beta", b"2").unwrap();
        let ctx = SessionContext::new();
        register_columnar_export(&ctx, "kv", &store).unwrap();
        let batches = ctx
            .sql("SELECT COUNT(*) AS n, MIN(key) AS first_key FROM kv")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(count.value(0), 2);
    }
}
