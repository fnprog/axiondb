//! Durable schema catalog, typed rows, secondary indexes, and SQL engine (`axion-schema`).

pub mod catalog;
pub mod cdc;
pub mod codec;
pub mod optimizer;
pub mod sql;
pub mod stats;
pub mod types;

pub use catalog::{CatalogInfo, HistoryOp, HistoryRecord, TableEngine, MAX_TRIGGER_DEPTH};
pub use cdc::{
    CdcMeta, ChangeBatch, ChangeEvent, ChangeOp, ChangeSink, ChangefeedDef, JsonlSink,
    MemorySink,
};
pub use optimizer::{OptimizationReport, OptimizerConfig};
pub use sql::{QueryResult, ScanPlan};
pub use stats::{
    estimate_join_rows, ColumnStats, HistogramBucket, TableStats,
};
pub use types::{
    cmp_value, CheckDef, CheckOp, ColumnDef, ColumnType, FkAction, ForeignKeyDef, FunctionDef,
    IndexDef, MaterializedViewDef, RowFilter, SchemaError, TableSchema, TriggerDef, TriggerEvent,
    ValidTimeDef, Value,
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
    fn proof_encoded_value_len_matches_key_encoding() {
        let value = Value::Int(kani::any());
        let encoded = codec::encode_key_value(&value);
        assert_eq!(codec::encoded_value_len(&encoded).unwrap(), encoded.len());
    }
}
