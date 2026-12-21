//! Deterministic horizontal sharding: key router plus multi-Raft shard groups.

pub mod cluster;
pub mod router;

pub use cluster::{
    ShardedCluster, TransactionOutcome,
};
pub use router::ShardRouter;
