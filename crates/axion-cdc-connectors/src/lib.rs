//! Edge connectors for AxionDB CDC/changefeeds: external-source ingestion (tailed NDJSON,
//! HTTP cursor polling, PostgreSQL logical replication and Kafka wire protocol over TCP/TLS
//! with SCRAM/MD5/SASL auth) and durable sinks (rotating JSONL files, HTTP webhooks, Kafka,
//! checkpointed at-least-once dispatcher).

pub mod auth;
pub mod error;
pub mod http;
pub mod json;
pub mod kafka;
pub mod kafka_protocol;
pub mod mapping;
pub mod pg;
pub mod sink;
pub mod source;
pub mod state;
pub mod tls;

pub use error::ConnectorError;
pub use http::{HttpEndpoint, HttpResponse, RetryPolicy, RetryTrace};
pub use json::{parse_json, JsonValue};
pub use kafka::{
    HeartbeatStatus, KafkaClient, KafkaClientConfig, KafkaConsumerGroup, KafkaProducer,
    KafkaSaslConfig, KafkaSaslMechanism, KafkaSink, KafkaSource, KafkaSourceConfig,
    KafkaStartOffset,
};
pub use kafka_protocol::{
    KafkaCompression, KafkaRecord, MetadataResponse, ProduceResult,
};
pub use mapping::{
    apply_record, parse_source_record, ApplyOutcome, SourceMapping, SourceOp, SourceRecord,
};
pub use pg::{
    decode_copy_data, decode_pgoutput_message, Lsn, PgColumn, PgCopyData, PgField, PgOutputMessage,
    PgRelation, PgReplicationConfig, PgReplicationSource, PgTuple, PgTupleKind,
};
pub use sink::{
    DispatchReport, JsonlSinkState, RotatingJsonlSink, RotatingJsonlSinkConfig, SinkDispatcher,
    WebhookSink,
};
pub use source::{
    ChangeSource, HttpPollSource, IngestOptions, IngestReport, JsonlSource, RecordError,
};
pub use state::{load_cursor, save_cursor, SourceCheckpoint};
pub use tls::TlsClientConfig;
