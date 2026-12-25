//! Deterministic horizontal sharding: key router plus multi-Raft shard groups.

pub mod cluster;
pub mod read;
pub mod reshard;
pub mod router;
pub mod routing;
pub mod sql_router;
mod sql_reshard;

pub use cluster::{ShardedCluster, TransactionOutcome};
pub use read::{ReadConsistency, ReadReport};
pub use reshard::{
    PendingReshard, ReshardPhase, ReshardProgress,
};
pub use router::ShardRouter;
pub use routing::{ReshardOp, RoutingTable, TokenRange};
pub use sql_router::{
    RecoveryReport, RouterError, SqlShardCluster, SqlTxnOutcome, TxnFault, TXN_MARKER_TABLE,
};
