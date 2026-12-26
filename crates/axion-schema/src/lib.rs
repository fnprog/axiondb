//! Durable schema catalog, typed rows, secondary indexes, and SQL engine (`axion-schema`).

pub mod catalog;
pub mod cdc;
pub mod codec;
pub mod eqp;
pub mod exec_mem;
#[cfg(feature = "extensions")]
pub mod ext;
pub mod ivm;
pub mod optimizer;
pub mod sql;
pub mod stats;
pub mod types;
pub mod yield_hooks;

pub use catalog::{CatalogInfo, HistoryOp, HistoryRecord, TableEngine, MAX_TRIGGER_DEPTH};
pub use cdc::{
    CdcMeta, ChangeBatch, ChangeEvent, ChangeOp, ChangeSink, ChangefeedDef, JsonlSink,
    MemorySink,
};
pub use eqp::{
    eqp_json, eqp_json_with_plan, parse_eqp_json, EqpSourceEstimate, EqpSummary,
    EQP_JSON_VERSION,
};
pub use exec_mem::{
    external_sort_bytes, BloomFilter, ExternalMergeCursor, ExternalSorter, MemoryBudget, RowSet,
};
#[cfg(feature = "extensions")]
pub use ext::{
    EqualityIndexMethod, ExtensionRegistry, IndexLookup, IndexMethod, MemoryVirtualTable,
    VirtualTable, VirtualTableSchema,
};
pub use ivm::{CompiledDeltaPlan, ZSet};
pub use optimizer::{OptimizationReport, OptimizerConfig};
pub use sql::{QueryResult, ScanPlan};
pub use yield_hooks::{
    check_point, check_point_io, check_rows, with_execution_hooks, ExecutionHooks,
    FailureInjector, RecordingHooks, YieldInjector, YieldPoint,
};
pub use stats::{
    estimate_join_rows, ColumnStats, HistogramBucket, TableStats,
};
pub use types::{
    cmp_value, cmp_values_collated, collation_key_value, format_array, format_date, format_inet,
    format_timestamp, format_timestamptz, format_uuid, parse_array_text, parse_date, parse_inet,
    parse_timestamp, parse_timestamptz, parse_uuid, CheckDef, CheckOp, ColumnDef, ColumnType,
    TextCollation,
    FkAction, ForeignKeyDef, FunctionDef, IndexDef, MaterializedViewDef, RowFilter, SchemaError,
    TableSchema, TriggerDef, TriggerEvent, SystemTimeDef, ValidTimeDef, Value, InetAddr, PartitionBound,
    PartitionStrategy,
};
pub use axion_storage::IsolationLevel;




#[cfg(kani)]
mod kani_proofs {
    use super::*;

    #[kani::proof]
    fn proof_int_key_encoding_preserves_order() {
        let a: i64 = kani::any();
        let b: i64 = kani::any();
        kani::assume(a < b);
        let ea = codec::encode_key_value(&Value::Int(a));
        let eb = codec::encode_key_value(&Value::Int(b));
        assert!(ea < eb);
    }

    #[kani::proof]
    fn proof_bool_key_encoding_preserves_order() {
        let a: bool = kani::any();
        let b: bool = kani::any();
        kani::assume(!a && b);
        assert!(
            codec::encode_key_value(&Value::Bool(a)) < codec::encode_key_value(&Value::Bool(b))
        );
    }

    #[kani::proof]
    fn proof_date_key_encoding_preserves_order() {
        let a: i32 = kani::any();
        let b: i32 = kani::any();
        kani::assume(a < b);
        let ea = codec::encode_key_value(&Value::Date(a));
        let eb = codec::encode_key_value(&Value::Date(b));
        assert!(ea < eb);
    }

    #[kani::proof]
    fn proof_timestamp_key_encoding_preserves_order() {
        let a: i64 = kani::any();
        let b: i64 = kani::any();
        kani::assume(a < b);
        let ea = codec::encode_key_value(&Value::Timestamp(a));
        let eb = codec::encode_key_value(&Value::Timestamp(b));
        assert!(ea < eb);
    }

    #[kani::proof]
    fn proof_encoded_value_len_matches_key_encoding() {
        let value = Value::Int(kani::any());
        let encoded = codec::encode_key_value(&value);
        assert_eq!(codec::encoded_value_len(&encoded).unwrap(), encoded.len());
    }

    #[kani::proof]
    fn proof_scalar_key_lengths_match_encoding() {
        let bool_key = codec::encode_key_value(&Value::Bool(kani::any()));
        assert_eq!(bool_key.len(), 2);
        assert_eq!(codec::encoded_value_len(&bool_key).unwrap(), bool_key.len());

        let date_key = codec::encode_key_value(&Value::Date(kani::any()));
        assert_eq!(date_key.len(), 5);
        assert_eq!(codec::encoded_value_len(&date_key).unwrap(), date_key.len());

        let ts_key = codec::encode_key_value(&Value::Timestamp(kani::any()));
        assert_eq!(ts_key.len(), 9);
        assert_eq!(codec::encoded_value_len(&ts_key).unwrap(), ts_key.len());
    }

    #[kani::proof]
    fn proof_blob_key_length_matches_encoding() {
        let byte: u8 = kani::any();
        let value = Value::Blob(vec![byte]);
        let encoded = codec::encode_key_value(&value);
        if byte == 0 {
            let canonical = [0x05u8, 0x00, 0xFF, 0x00, 0x00];
            assert!(encoded.as_slice() == &canonical);
            let decoded_len = codec::encoded_value_len(&canonical).unwrap_or(usize::MAX);
            assert!(decoded_len == 5);
        } else {
            let canonical = [0x05u8, byte, 0x00, 0x00];
            assert!(encoded.as_slice() == &canonical);
            let decoded_len = codec::encoded_value_len(&canonical).unwrap_or(usize::MAX);
            assert!(decoded_len == 4);
        }
    }

    fn row_roundtrips(rows: &[Value]) -> bool {
        let encoded = codec::encode_row(rows);
        match codec::decode_row(&encoded) {
            Ok(decoded) => decoded == rows,
            Err(_) => false,
        }
    }

    #[kani::proof]
    fn proof_scalar_row_roundtrip() {
        assert!(row_roundtrips(&[Value::Int(kani::any())]));
        assert!(row_roundtrips(&[Value::Bool(kani::any())]));
        assert!(row_roundtrips(&[Value::Date(kani::any())]));
        assert!(row_roundtrips(&[Value::Timestamp(kani::any())]));
    }
}
