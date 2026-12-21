//! Single-threaded deterministic Raft consensus crate (`axion-consensus`).

pub mod cluster;
pub mod msg;
pub mod raft;

pub use cluster::{
    run_cluster_liveness_simulation, run_cluster_simulation, ClusterSimReport, LivenessSimReport,
    SimCluster,
};
pub use msg::{LogEntry, NodeId, RaftMessage};
pub use raft::{RaftConfig, RaftNode, Role};
