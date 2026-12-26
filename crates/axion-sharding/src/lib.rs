//! Deterministic horizontal sharding: key router plus multi-Raft shard groups.

pub mod cluster;
pub mod control;
pub mod read;
pub mod reshard;
pub mod router;
pub mod routing;
pub mod shard_replica;
pub mod sql_router;
mod sql_reshard;
mod stream;

pub use cluster::{ShardedCluster, TransactionOutcome};
pub use control::{
    AppliedMetadata, ClusterMetadata, ControlCommand, ControlError, ControlPlaneClient,
    ControlPlaneConfig, ControlPlaneNode, ControlReply, ControlRequest, ControlResponse,
    ControlStatus, IntentStatus, JournalIntent, MemberInfo, RemoteCoordinator,
};
pub use read::{ReadConsistency, ReadReport};
pub use reshard::{
    PendingReshard, ReshardPhase, ReshardProgress,
};
pub use router::ShardRouter;
pub use routing::{ReshardOp, RoutingTable, TokenRange};
#[cfg(feature = "tls")]
pub use shard_replica::shard_replica_status_with_tls;
pub use shard_replica::{
    shard_replica_status, ShardReplicaConfig, ShardReplicaServer, ShardReplicaStatus,
    ShardReplication, TcpShardReplicator,
};
pub use sql_router::{
    split_sql_statements, RecoveryReport, RouterError, SqlShardCluster, SqlTxnOutcome, TxnFault,
    TXN_MARKER_TABLE,
};
