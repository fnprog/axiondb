//! Shared configuration/schema helpers for the field-service sync example.

use axion_schema::{ColumnType, Value};
use axion_sync::{
    Binding, MergeStrategy, NodeId, RlsPolicy, SchemaDef,
};

pub fn jobs_schema() -> SchemaDef {
    SchemaDef::new()
        .with_table(
            "jobs",
            [
                ("title", ColumnType::Text),
                ("owner", ColumnType::Text),
                ("status", ColumnType::Text),
                ("hours", ColumnType::Int),
                ("notes", ColumnType::Text),
                ("customer_note", ColumnType::Text),
            ],
        )
        .with_strategy("jobs", "hours", MergeStrategy::Counter)
        .with_strategy("jobs", "notes", MergeStrategy::TextMerge)
}

pub fn jobs_policy() -> RlsPolicy {
    RlsPolicy::new("jobs")
        .read_param("owner", "tech")
        .write_param("owner", "tech")
}

pub fn claims(tech: &str) -> Binding {
    Binding::new().bind("tech", Value::Text(tech.into()))
}

pub fn group(id: u8) -> NodeId {
    NodeId([id; 16])
}
