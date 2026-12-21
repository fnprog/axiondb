//! Deterministic client-local-first replica and authority sync foundation.
//!
//! Phase 5 starts with the smallest end-to-end contract: immutable authority
//! row images, per-column last-writer-wins, a separate deletion register,
//! pending local commits with Local durability, idempotent authority commits,
//! and resumable full-row snapshot sync (`Read`/`Rows`/`Settled`).
//! Query-driven shapes, policies, schema lenses, merge strategies, and edge
//! bindings build on this crate.

pub mod authority;
pub mod model;
pub mod policy;
pub mod query;
pub mod replica;
pub mod schema;
mod storage_keys;
pub mod wire;

pub use authority::{CommitOutcome, SyncAuthority};
pub use model::{
    validate_commit, CommitUnit, DurabilityTier, EvictionPolicy, EvictionReport, Fate,
    LocalRow, MergeStrategy, NodeId, ReadProof, RejectionReason, RowImage, RowKey, RowPatch, SchemaVersion, SyncError,
    SyncMessage, TxId, TxTime,
};
pub use policy::RlsPolicy;
pub use query::{
    AggregateSpec, Binding, BindingId, Operand, QueryCoverage, QueryFilter, QueryInclude,
    QueryKey, QueryShape, QuerySpec, ShapeId,
};
pub use replica::Replica;
pub use schema::{MigrationLens, SchemaDef};
pub use wire::{
    decode_message, encode_chunked_pokes, encode_message, ChunkAssembler, SYNC_CHUNK_MAGIC,
    SYNC_WIRE_MAGIC, SYNC_WIRE_VERSION,
};
