use axion_arrow::rows_to_ipc_stream;
use axion_schema::{ColumnType, Value};

fn sample() -> (Vec<(String, ColumnType)>, Vec<Vec<Value>>) {
    let columns = vec![
        ("id".to_string(), ColumnType::Int),
        ("ratio".to_string(), ColumnType::Float),
        ("ok".to_string(), ColumnType::Bool),
        ("name".to_string(), ColumnType::Text),
        ("payload".to_string(), ColumnType::Blob),
        ("day".to_string(), ColumnType::Date),
        ("ts".to_string(), ColumnType::Timestamp),
    ];
    let rows = vec![
        vec![
            Value::Int(1),
            Value::Float(1.5),
            Value::Bool(true),
            Value::Text("alpha".to_string()),
            Value::Blob(vec![1, 2, 3]),
            Value::Date(19_723),
            Value::Timestamp(1_700_000_000_000_000),
        ],
        vec![
            Value::Int(2),
            Value::Null,
            Value::Bool(false),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ],
    ];
    (columns, rows)
}

#[test]
fn ipc_stream_writer_is_deterministic_and_rejects_bad_rows() {
    let (columns, rows) = sample();
    let first = rows_to_ipc_stream(&columns, &rows).unwrap();
    let second = rows_to_ipc_stream(&columns, &rows).unwrap();
    assert_eq!(first, second);
    assert_eq!(&first[0..4], &[0xFF, 0xFF, 0xFF, 0xFF]);
    assert!(first.len() > 16);
    assert_eq!(
        &first[first.len() - 8..],
        &[0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0]
    );

    let empty = rows_to_ipc_stream(&columns, &[]).unwrap();
    assert_eq!(empty, rows_to_ipc_stream(&columns, &[]).unwrap());

    assert!(rows_to_ipc_stream(&columns, &[vec![Value::Int(1)]]).is_err());
    assert!(
        rows_to_ipc_stream(&columns, &[vec![Value::Text("bad".into()); columns.len()]]).is_err()
    );
}

#[cfg(feature = "arrow")]
mod arrow_ipc_decode {
    use super::*;
    use arrow_array::{
        Array, BinaryArray, BooleanArray, Date32Array, Float64Array, Int64Array, StringArray,
        TimestampMicrosecondArray,
    };
    use arrow_schema::{DataType, TimeUnit};
    use axion_arrow::{ipc_stream_to_record_batches, record_batch_to_ipc_stream};

    #[test]
    fn hand_written_stream_decodes_with_apache_arrow() {
        let (columns, rows) = sample();
        let bytes = rows_to_ipc_stream(&columns, &rows).unwrap();
        let batches = ipc_stream_to_record_batches(&bytes).unwrap();
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 7);
        let schema = batch.schema();
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).data_type(), &DataType::Float64);
        assert_eq!(schema.field(2).data_type(), &DataType::Boolean);
        assert_eq!(schema.field(3).data_type(), &DataType::Utf8);
        assert_eq!(schema.field(4).data_type(), &DataType::Binary);
        assert_eq!(schema.field(5).data_type(), &DataType::Date32);
        assert_eq!(
            schema.field(6).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );

        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.values(), &[1, 2]);
        let ratios = batch
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(ratios.value(0), 1.5);
        assert!(ratios.is_null(1));
        let oks = batch
            .column(2)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(oks.value(0));
        assert!(!oks.value(1));
        let names = batch
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "alpha");
        assert!(names.is_null(1));
        let payloads = batch
            .column(4)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        assert_eq!(payloads.value(0), &[1, 2, 3]);
        assert!(payloads.is_null(1));
        let days = batch
            .column(5)
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();
        assert_eq!(days.value(0), 19_723);
        assert!(days.is_null(1));
        let timestamps = batch
            .column(6)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(timestamps.value(0), 1_700_000_000_000_000);
        assert!(timestamps.is_null(1));

        // Apache Arrow's own stream encoder round-trips through our decoder.
        let encoded = record_batch_to_ipc_stream(batch).unwrap();
        let decoded = ipc_stream_to_record_batches(&encoded).unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].num_rows(), 2);
    }

    #[test]
    fn empty_result_stream_decodes_with_apache_arrow() {
        let (columns, _) = sample();
        let bytes = rows_to_ipc_stream(&columns, &[]).unwrap();
        let batches = ipc_stream_to_record_batches(&bytes).unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 0);
        assert_eq!(batches[0].num_columns(), columns.len());
    }
}
