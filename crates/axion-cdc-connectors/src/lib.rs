//! Std-only edge connectors for AxionDB CDC/changefeeds:
//! external-source ingestion (tailed NDJSON and HTTP cursor polling) and durable sinks
//! (rotating JSONL files, HTTP webhooks, checkpointed at-least-once dispatcher).

pub mod error;
pub mod http;
pub mod json;
pub mod mapping;
pub mod sink;
pub mod source;
pub mod state;

pub use error::ConnectorError;
pub use http::{HttpEndpoint, HttpResponse, RetryPolicy, RetryTrace};
pub use json::{parse_json, JsonValue};
pub use mapping::{
    apply_record, parse_source_record, ApplyOutcome, SourceMapping, SourceOp, SourceRecord,
};
pub use sink::{
    DispatchReport, JsonlSinkState, RotatingJsonlSink, RotatingJsonlSinkConfig, SinkDispatcher,
    WebhookSink,
};
pub use source::{
    ChangeSource, HttpPollSource, IngestOptions, IngestReport, JsonlSource, RecordError,
};
pub use state::{load_cursor, save_cursor, SourceCheckpoint};
