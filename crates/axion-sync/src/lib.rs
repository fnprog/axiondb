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
    validate_commit, BranchView, CommitUnit, DurabilityTier, EvictionPolicy, EvictionReport,
    Fate, GroupGcReport, LocalRow, MaintainedViewInfo, MergeStrategy, NodeId, ReadProof,
    RejectionReason, ReplicaCacheStats, RowImage, RowKey, RowPatch, SchemaVersion, SyncError,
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



#[cfg(kani)]
mod kani_proofs {
    use crate::model::TxTime;

    #[kani::proof]
    fn proof_tx_time_next_after_is_monotonic() {
        let physical: u64 = kani::any();
        kani::assume(physical < (1u64 << 46));
        let logical: u32 = kani::any();
        kani::assume(logical <= 0x3_FFFF);
        let last = TxTime::pack(physical, logical);
        let now: u64 = kani::any();
        let next = TxTime::next_after(last, now);
        if last.0 != u64::MAX {
            assert!(next.0 > last.0);
        }
        assert_eq!(last.physical(), physical);
        assert_eq!(last.logical(), logical);
    }

    #[kani::proof]
    fn proof_tx_time_pack_unpack_roundtrip() {
        let packed: u64 = kani::any();
        let time = TxTime(packed);
        let repacked = TxTime::pack(time.physical(), time.logical());
        assert!(repacked.0 == packed);

        let physical: u64 = kani::any();
        kani::assume(physical < (1u64 << 46));
        let logical: u32 = kani::any();
        kani::assume(logical <= 0x3_FFFF);
        let time = TxTime::pack(physical, logical);
        assert!(time.physical() == physical);
        assert!(time.logical() == logical);
    }

    #[kani::proof]
    fn proof_tx_time_next_after_overflow_guard() {
        let last: u64 = kani::any();
        let now: u64 = kani::any();
        let next = TxTime::next_after(TxTime(last), now);
        if last == u64::MAX {
            assert!(next.0 == u64::MAX);
        } else {
            assert!(next.0 > last);
        }
    }
}
