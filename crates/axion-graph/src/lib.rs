//! Deterministic std-only property graph capability for AxionDB.
//!
//! Compares to the Kuzu/TOGET property-graph slot: typed nodes and edges using
//! [`axion_schema::Value`] properties, deterministic ordering, lazily rebuilt CSR adjacency
//! indices, traversal/shortest-path/component/PageRank/triangle algorithms, and versioned
//! checksummed snapshots persisted atomically through the HAL [`axion_hal::Environment`].
//!
//! All mutation and query APIs take `&mut self` so adjacency caches can be invalidated on
//! mutation and rebuilt lazily on the next read without interior mutability. There is no
//! wall-clock time, OS entropy, nondeterministic iteration, direct OS I/O, or async runtime.

pub mod algo;
pub mod capability;
pub mod error;
pub mod graph;
pub mod pgq;
pub mod snapshot;
pub mod types;
pub mod wal;

pub use capability::{
    graph_capability, GraphCapability, GraphOperation, GraphPlanHint, GraphPlanRequest,
    PlannerRoute, CAPABILITY_NAME, CAPABILITY_VERSION, PLANNER_SLOT,
};
pub use error::{GraphError, GraphResult};
pub use graph::{Graph, GraphStats};
pub use pgq::{
    execute_sql as execute_graph_sql,
    execute_sql_script as execute_graph_sql_script,
    execute_sql_script_with_params as execute_graph_sql_script_with_params,
    execute_sql_with_params as execute_graph_sql_with_params,
    graph_sql_is_write,
    is_graph_sql,
    is_transaction_control,
    plan_graph_sql,
    plan_prepared_graph_sql,
    prepare_graph_sql,
    GraphSqlPlan,
    GraphSqlPlanStatement,
    GraphSqlResult,
    GraphSqlRoute,
    GraphSqlScriptResult,
    PreparedGraphSql,
    MAX_EXPR_DEPTH,
    MAX_PATTERN_HOPS,
    MAX_RESULT_ROWS,
    MAX_SQL_BYTES,
    MAX_STATEMENTS,
    MAX_TOKENS,
    MAX_VARLEN_EXPANSIONS,
    MAX_VARLEN_HOPS,
};
pub use snapshot::{
    GraphSnapshotMeta, SNAPSHOT_MAGIC, SNAPSHOT_VERSION, SNAPSHOT_VERSION_V1,
};
pub use types::{
    value_eq, Direction, Edge, GraphId, LabelField, LabelFieldType, LabelSchema, Node, NodeFilter,
    PageRankConfig, PropPredicate, ShortestPath, TraversalOptions, TraversalResult, VisitedNode,
    WeightSpec,
};
pub use wal::{
    export_persistent_snapshot, export_wal_frames, GraphReplicationHook, GraphWalBatch,
    GraphWalFrame, GraphWalHeader, GraphWalOp, GraphWalRecord, GRAPH_WAL_BATCH_MAGIC,
    GRAPH_WAL_FILE, GRAPH_WAL_FRAME_MAGIC, GRAPH_WAL_HEADER_LEN, GRAPH_WAL_MAGIC,
    GRAPH_WAL_MAX_BATCH_BYTES, GRAPH_WAL_MAX_BATCH_FRAMES, GRAPH_WAL_VERSION,
};
