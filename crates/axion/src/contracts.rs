//! Phase 0/1 contract prototypes for the adaptive table and availability
//! layers. These traits are intentionally small and not yet wired into
//! `TableEngine`; concrete adapters land in later phases (see
//! `docs/facade.md` and `docs/adaptive-plan.md`).

use axion_manifest::{TableLayout, TableSchema, TierKind};
use axion_schema::Value;

use crate::AxionError;

/// One logical table surface across row, columnar, lakehouse, and specialized
/// index access paths. Row results are the baseline; columnar batch and
/// search methods are added by later phases without changing kernel storage.
pub trait TableProvider {
    fn schema(&self) -> &TableSchema;

    fn layout(&self) -> TableLayout {
        TableLayout::Row
    }

    /// Point lookup by primary key at the latest committed snapshot (or an
    /// explicit snapshot LSN when the provider supports time travel).
    fn get_by_pk(&self, pk: &Value) -> Result<Option<Vec<Value>>, AxionError>;

    /// Ordered row scan with optional projection and limit. Providers that
    /// support snapshots interpret `snapshot_lsn`; `None` means latest.
    fn scan_rows(
        &self,
        snapshot_lsn: Option<u64>,
        projection: Option<&[String]>,
        limit: Option<usize>,
    ) -> Result<Vec<Vec<Value>>, AxionError>;
}

/// A physical tier in the hot → warm → cold lifecycle. Derived tiers are
/// materialized asynchronously from committed LSNs and must never block the
/// hot write path unless policy explicitly opts into synchronous writes.
pub trait StorageTier {
    fn kind(&self) -> TierKind;

    /// Whether writes to this tier must be durable before commit acknowledgment.
    fn is_synchronous(&self) -> bool {
        false
    }

    /// Materializes state up to `snapshot_lsn` into this tier.
    fn materialize(&mut self, snapshot_lsn: u64) -> Result<(), AxionError>;

    /// Reclaims derived data no longer needed below `through_lsn`.
    fn compact(&mut self, _through_lsn: u64) -> Result<(), AxionError> {
        Ok(())
    }
}

/// Replicated commit-log surface shared by sync, HA, DR, sharding, and CDC
/// adapters. Entries carry term/index/LSN metadata plus CRC-framed payloads;
/// adapters over `axion-ha` and `axion-consensus` implement this in Phase 4+.
pub trait ReplicationLog {
    type Entry;

    /// Appends an entry and returns its assigned LSN.
    fn append(&mut self, entry: Self::Entry) -> Result<u64, AxionError>;

    /// Returns entries with LSN greater than `after_lsn`, bounded by `limit`.
    fn entries_after(&self, after_lsn: u64, limit: usize) -> Result<Vec<Self::Entry>, AxionError>;

    /// Highest LSN known to be durably committed.
    fn commit_lsn(&self) -> u64;
}
