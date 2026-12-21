//! Sync domain types and validation.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;

use axion_hal::{Environment, IoError};
use axion_schema::Value;

use crate::policy::RlsPolicy;
use crate::query::{QueryKey, QuerySpec};

/// Packed hybrid logical clock: 46 bits of physical milliseconds above an
/// 18-bit logical counter. Its unsigned order is its canonical order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct TxTime(pub u64);

const LOGICAL_BITS: u32 = 18;
const LOGICAL_MASK: u64 = (1u64 << LOGICAL_BITS) - 1;
const PHYSICAL_MASK: u64 = (1u64 << (64 - LOGICAL_BITS)) - 1;

impl TxTime {
    pub fn pack(physical_ms: u64, logical: u32) -> Self {
        debug_assert!(logical as u64 <= LOGICAL_MASK, "TxTime logical counter overflow");
        Self(
            ((physical_ms & PHYSICAL_MASK) << LOGICAL_BITS)
                | ((logical as u64) & LOGICAL_MASK),
        )
    }

    pub fn physical(self) -> u64 {
        self.0 >> LOGICAL_BITS
    }

    pub fn logical(self) -> u32 {
        (self.0 & LOGICAL_MASK) as u32
    }

    /// Returns a monotonically greater time than `last`, using the physical
    /// clock when it advanced and the logical counter otherwise.
    pub fn next_after(last: TxTime, physical_now_ms: u64) -> TxTime {
        let now = physical_now_ms & PHYSICAL_MASK;
        if now > last.physical() {
            TxTime::pack(now, 0)
        } else if last.logical() < LOGICAL_MASK as u32 {
            TxTime::pack(last.physical(), last.logical() + 1)
        } else if last.physical() < PHYSICAL_MASK {
            TxTime::pack(last.physical() + 1, 0)
        } else {
            TxTime(u64::MAX)
        }
    }
}

/// Wire-stable node identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct NodeId(pub [u8; 16]);

impl NodeId {
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// Draws a deterministic simulation-sourced node id from the environment.
    pub fn random<E: Environment>(env: &mut E) -> Self {
        let mut bytes = [0u8; 16];
        bytes[..8].copy_from_slice(&env.random_u64().to_le_bytes());
        bytes[8..].copy_from_slice(&env.random_u64().to_le_bytes());
        Self(bytes)
    }
}

/// Transaction identity: HLC time plus the issuing node UUID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct TxId {
    pub time: TxTime,
    pub node: NodeId,
}

/// Opaque content-addressed application schema version placeholder for the
/// first slice; lenses and catalogue admission arrive in a later slice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct SchemaVersion(pub u64);

/// Logical row identity: table name plus encoded primary key bytes.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RowKey {
    pub table: String,
    pub key: Vec<u8>,
}

impl RowKey {
    pub fn new(table: impl Into<String>, key: impl Into<Vec<u8>>) -> Self {
        Self {
            table: table.into(),
            key: key.into(),
        }
    }
}

/// Authored row change. Only present cells are written; `deleted` authors the
/// separate deletion register when set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowPatch {
    pub key: RowKey,
    pub cells: BTreeMap<String, Value>,
    /// Counter-column operations: additive delta from the base image.
    pub counter_deltas: BTreeMap<String, i64>,
    pub deleted: Option<bool>,
    /// Authority sequence the writer built this patch on, when known.
    pub base_seq: Option<u64>,
}

impl RowPatch {
    pub fn new(key: RowKey) -> Self {
        Self {
            key,
            cells: BTreeMap::new(),
            counter_deltas: BTreeMap::new(),
            deleted: None,
            base_seq: None,
        }
    }

    pub fn set(mut self, column: impl Into<String>, value: Value) -> Self {
        self.cells.insert(column.into(), value);
        self
    }

    pub fn add_counter(mut self, column: impl Into<String>, delta: i64) -> Self {
        self.counter_deltas.insert(column.into(), delta);
        self
    }

    pub fn delete(mut self) -> Self {
        self.deleted = Some(true);
        self
    }

    pub fn restore(mut self) -> Self {
        self.deleted = Some(false);
        self
    }

    pub fn base(mut self, seq: u64) -> Self {
        self.base_seq = Some(seq);
        self
    }

    pub fn has_authored_change(&self) -> bool {
        !self.cells.is_empty() || !self.counter_deltas.is_empty() || self.deleted.is_some()
    }
}

/// Proof that a row (or predicate result set) was read at a given authority
/// sequence and must not have changed for the commit to serialize.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadProof {
    /// Observed row version at read time (`None` means the row was absent).
    Row {
        key: RowKey,
        observed_seq: Option<u64>,
    },
    /// Observed equality-filtered table query at `through_seq`.
    Predicate {
        table: String,
        filters: BTreeMap<String, Value>,
        through_seq: u64,
    },
}

/// One idempotent atomic upstream commit unit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitUnit {
    pub tx_id: TxId,
    pub schema_version: SchemaVersion,
    pub patches: Vec<RowPatch>,
    /// Optional read-set proofs enabling serializable conflict rejection.
    pub read_proofs: Vec<ReadProof>,
}

impl CommitUnit {
    pub fn with_read_proof(mut self, proof: ReadProof) -> Self {
        self.read_proofs.push(proof);
        self
    }

    pub fn with_read_proofs(mut self, proofs: Vec<ReadProof>) -> Self {
        self.read_proofs = proofs;
        self
    }
}

/// Authority post-image of one row, including its independent deletion flag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowImage {
    pub key: RowKey,
    pub seq: u64,
    pub tx_id: TxId,
    pub schema_version: SchemaVersion,
    pub cells: BTreeMap<String, Value>,
    pub deleted: bool,
}

/// A row as currently observed locally: confirmed authoritative state with
/// pending local patches overlaid.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalRow {
    pub key: RowKey,
    pub cells: BTreeMap<String, Value>,
    pub deleted: bool,
    /// Last authoritative sequence known for this row (0 when pending-only).
    pub confirmed_seq: u64,
    /// Whether at least one pending local commit touched this row.
    pub pending: bool,
}

/// Deterministic cache/query eviction policy (based on authority seq cursors,
/// not wall-clock time).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct EvictionPolicy {
    /// Evict got queries whose cursor trails the replica's confirmed `through`
    /// seq by more than this many sequences.
    pub max_cursor_lag: Option<u64>,
    /// Keep at most this many desired/got queries, evicting lowest cursors first.
    pub max_queries: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct EvictionReport {
    pub evicted_queries: Vec<QueryKey>,
    pub evicted_rows: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct GroupGcReport {
    pub group_id: NodeId,
    pub removed_queries: usize,
    pub removed_members: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaintainedViewInfo {
    pub group_id: NodeId,
    pub query: QueryKey,
    pub row_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BranchView {
    pub through_seq: u64,
    pub rows: Vec<RowImage>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReplicaCacheStats {
    pub confirmed_rows: usize,
    pub pending_commits: usize,
    pub desired_queries: usize,
    pub got_queries: usize,
    pub cached_members: usize,
    pub rejected_commits: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RejectionReason {
    ConflictingCommitUnit,
    MalformedCommit(String),
    UnknownSchema(SchemaVersion),
    PolicyDenied,
    SerializationConflict,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fate {
    Pending,
    Accepted { seq: u64 },
    Rejected { reason: RejectionReason },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurabilityTier {
    None,
    Local,
    Global,
}

/// First-slice sync protocol. All client and authority roles share it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncMessage {
    /// Client -> authority: one transaction's writes.
    Commit(CommitUnit),
    /// Authority -> client: outcome of a commit.
    Fate { tx_id: TxId, fate: Fate },
    /// Client -> authority: request current row images after `since`.
    Read { since: Option<u64> },
    /// Authority -> client: self-contained row images. `through` is set only
    /// for a read/snapshot response, where the images are complete through
    /// that seq; commit replies carry just the touched rows.
    Rows {
        rows: Vec<RowImage>,
        through: Option<u64>,
    },
    /// Authority -> client: all requested rows are complete through this seq.
    Settled { through: u64 },
    /// Client -> authority: the complete desired query set for a client group.
    SetDesired {
        group_id: NodeId,
        queries: Vec<QuerySpec>,
    },
    /// Client -> authority: open/resume/incrementally update one desired query.
    Subscribe {
        group_id: NodeId,
        query: QuerySpec,
        since: Option<u64>,
    },
    /// Authority -> client: rows for a query, optionally replacing its whole set.
    QueryRows {
        group_id: NodeId,
        query: QueryKey,
        rows: Vec<RowImage>,
        through: u64,
        reset: bool,
    },
    /// Authority -> client: rows that left a query's result set (deleted,
    /// filtered out, or no longer accessible) and may be evicted locally.
    AccessLost {
        group_id: NodeId,
        query: QueryKey,
        rows: Vec<RowKey>,
        through: u64,
    },
    /// Client -> authority: request the complete current policy set.
    GetPolicies,
    /// Authority -> client: atomically shipped complete policy set at `version`.
    Policies {
        version: u64,
        policies: Vec<RlsPolicy>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncError {
    Io(IoError),
    Codec(String),
    InvalidCommit(String),
    InvalidQuery(String),
    UnexpectedMessage(&'static str),
    NodeMismatch,
    Schema(String),
    Policy(String),
}

impl fmt::Display for SyncError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SyncError::Io(err) => write!(f, "sync io error: {err}"),
            SyncError::Codec(msg) => write!(f, "sync codec error: {msg}"),
            SyncError::InvalidCommit(msg) => write!(f, "invalid commit: {msg}"),
            SyncError::InvalidQuery(msg) => write!(f, "invalid query: {msg}"),
            SyncError::UnexpectedMessage(msg) => write!(f, "unexpected sync message: {msg}"),
            SyncError::NodeMismatch => write!(f, "replica node identity mismatch"),
            SyncError::Schema(msg) => write!(f, "schema catalogue error: {msg}"),
            SyncError::Policy(msg) => write!(f, "policy error: {msg}"),
        }
    }
}

impl std::error::Error for SyncError {}

impl From<IoError> for SyncError {
    fn from(err: IoError) -> Self {
        SyncError::Io(err)
    }
}

pub(crate) fn validate_patches(patches: &[RowPatch]) -> Result<(), SyncError> {
    if patches.is_empty() {
        return Err(SyncError::InvalidCommit(
            "commit must contain at least one row patch".to_string(),
        ));
    }
    let mut seen: BTreeSet<(&str, &[u8])> = BTreeSet::new();
    for patch in patches {
        if patch.key.table.is_empty() {
            return Err(SyncError::InvalidCommit(
                "row patch table name must not be empty".to_string(),
            ));
        }
        if !patch.has_authored_change() {
            return Err(SyncError::InvalidCommit(
                "row patch must author cells or deletion state".to_string(),
            ));
        }
        for column in patch.cells.keys() {
            if column.is_empty() {
                return Err(SyncError::InvalidCommit(
                    "row patch column name must not be empty".to_string(),
                ));
            }
        }
        for column in patch.counter_deltas.keys() {
            if column.is_empty() {
                return Err(SyncError::InvalidCommit(
                    "counter column name must not be empty".to_string(),
                ));
            }
            if patch.cells.contains_key(column) {
                return Err(SyncError::InvalidCommit(format!(
                    "row patch authors column '{column}' as both a set and a counter delta"
                )));
            }
        }
        if !seen.insert((patch.key.table.as_str(), patch.key.key.as_slice())) {
            return Err(SyncError::InvalidCommit(
                "commit contains duplicate row keys".to_string(),
            ));
        }
    }
    Ok(())
}

pub fn validate_commit(unit: &CommitUnit) -> Result<(), SyncError> {
    validate_patches(&unit.patches)?;
    for proof in &unit.read_proofs {
        match proof {
            ReadProof::Row { key, .. } => {
                if key.table.is_empty() {
                    return Err(SyncError::InvalidCommit(
                        "row read proof table must not be empty".to_string(),
                    ));
                }
            }
            ReadProof::Predicate { table, .. } => {
                if table.is_empty() {
                    return Err(SyncError::InvalidCommit(
                        "predicate read proof table must not be empty".to_string(),
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Column merge behavior. Default is authority-order column LWW. Counter
/// columns must be written as additive deltas and are summed by the authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum MergeStrategy {
    #[default]
    Lww,
    /// Additive i64 deltas summed by the authority.
    Counter,
    /// Line-oriented text merge: preserves existing line order and appends
    /// incoming lines not already present (deterministic and idempotent).
    TextMerge,
    /// Line-oriented set union: content is the lexicographically sorted,
    /// deduplicated union of all lines.
    SetUnion,
}
