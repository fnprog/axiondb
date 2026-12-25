//! Capability metadata and planner hook surface for `AxionManifest`/SQL-PGQ wiring.
//!
//! `axion-graph` stays std-only; this module describes what the crate provides so the
//! `axion` facade (`graph` feature), manifest `GraphDescriptor`, and adaptive multi-backend
//! planner can register a `Graph` slot without changing kernel crates. The bounded SQL/PGQ
//! parser/planner lives in [`crate::pgq`] and reports its routing through these hints.

use crate::snapshot::SNAPSHOT_VERSION;

pub const CAPABILITY_NAME: &str = "graph";
pub const CAPABILITY_VERSION: u32 = 1;
/// Planner backend slot name alongside `Row`, `Columnar`, `Vector`, `DataFusion`, `TS`.
pub const PLANNER_SLOT: &str = "Graph";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GraphOperation {
    AddNode,
    UpdateNode,
    DeleteNode,
    AddEdge,
    UpdateEdge,
    DeleteEdge,
    Transaction,
    Script,
    Match,
    MutatingMatch,
    Merge,
    Ddl,
    Neighbors,
    Bfs,
    Dfs,
    ShortestPath,
    ShortestPathWeighted,
    WeakComponents,
    StrongComponents,
    PageRank,
    TriangleCount,
    SnapshotSave,
    SnapshotLoad,
}

impl GraphOperation {
    pub const ALL: &'static [GraphOperation] = &[
        GraphOperation::AddNode,
        GraphOperation::UpdateNode,
        GraphOperation::DeleteNode,
        GraphOperation::AddEdge,
        GraphOperation::UpdateEdge,
        GraphOperation::DeleteEdge,
        GraphOperation::Transaction,
        GraphOperation::Script,
        GraphOperation::Match,
        GraphOperation::MutatingMatch,
        GraphOperation::Merge,
        GraphOperation::Ddl,
        GraphOperation::Neighbors,
        GraphOperation::Bfs,
        GraphOperation::Dfs,
        GraphOperation::ShortestPath,
        GraphOperation::ShortestPathWeighted,
        GraphOperation::WeakComponents,
        GraphOperation::StrongComponents,
        GraphOperation::PageRank,
        GraphOperation::TriangleCount,
        GraphOperation::SnapshotSave,
        GraphOperation::SnapshotLoad,
    ];

    pub fn name(self) -> &'static str {
        match self {
            GraphOperation::AddNode => "add_node",
            GraphOperation::UpdateNode => "update_node",
            GraphOperation::DeleteNode => "delete_node",
            GraphOperation::AddEdge => "add_edge",
            GraphOperation::UpdateEdge => "update_edge",
            GraphOperation::DeleteEdge => "delete_edge",
            GraphOperation::Transaction => "transaction",
            GraphOperation::Script => "script",
            GraphOperation::Match => "match",
            GraphOperation::MutatingMatch => "mutating_match",
            GraphOperation::Merge => "merge",
            GraphOperation::Ddl => "ddl",
            GraphOperation::Neighbors => "neighbors",
            GraphOperation::Bfs => "bfs",
            GraphOperation::Dfs => "dfs",
            GraphOperation::ShortestPath => "shortest_path",
            GraphOperation::ShortestPathWeighted => "shortest_path_weighted",
            GraphOperation::WeakComponents => "weak_components",
            GraphOperation::StrongComponents => "strong_components",
            GraphOperation::PageRank => "page_rank",
            GraphOperation::TriangleCount => "triangle_count",
            GraphOperation::SnapshotSave => "snapshot_save",
            GraphOperation::SnapshotLoad => "snapshot_load",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlannerRoute {
    Graph,
    RowFallback,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphPlanRequest {
    pub operation: GraphOperation,
    pub has_label_filter: bool,
    pub has_property_filter: bool,
    pub weighted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphPlanHint {
    pub capability: &'static str,
    pub backend: &'static str,
    pub route: PlannerRoute,
    pub algorithm: &'static str,
    pub reason: &'static str,
}

/// Descriptor for the standalone capability; cheap to copy into manifest/planner metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct GraphCapability;

impl GraphCapability {
    pub const NAME: &'static str = CAPABILITY_NAME;
    pub const VERSION: u32 = CAPABILITY_VERSION;
    pub const PLANNER_SLOT: &'static str = PLANNER_SLOT;

    pub fn new() -> Self {
        Self
    }

    pub fn name(&self) -> &'static str {
        CAPABILITY_NAME
    }

    pub fn version(&self) -> u32 {
        CAPABILITY_VERSION
    }

    pub fn snapshot_version(&self) -> u8 {
        SNAPSHOT_VERSION
    }

    pub fn operations(&self) -> &'static [GraphOperation] {
        GraphOperation::ALL
    }

    pub fn supports(&self, operation: GraphOperation) -> bool {
        GraphOperation::ALL.contains(&operation)
    }

    /// Deterministic planner hint for the adaptive multi-backend planner.
    ///
    /// Every native operation currently routes to the `Graph` backend; SQL/PGQ front-ends
    /// can use this hook to map parsed queries before falling back to row SQL for
    /// non-graph relational shapes.
    pub fn plan(&self, request: &GraphPlanRequest) -> GraphPlanHint {
        let algorithm = match request.operation {
            GraphOperation::Match => "pgq-pattern-match",
            GraphOperation::MutatingMatch => "pgq-pattern-mutation",
            GraphOperation::Merge => "pgq-merge-upsert",
            GraphOperation::Ddl => "graph-label-catalog",
            GraphOperation::Neighbors => "csr-adjacency",
            GraphOperation::Bfs => "bfs",
            GraphOperation::Dfs => "dfs",
            GraphOperation::ShortestPath => "bfs-shortest-path",
            GraphOperation::ShortestPathWeighted => "dijkstra",
            GraphOperation::WeakComponents => "weak-components",
            GraphOperation::StrongComponents => "kosaraju-scc",
            GraphOperation::PageRank => "pagerank",
            GraphOperation::TriangleCount => "degree-oriented-triangle-count",
            GraphOperation::Transaction => "graph-transaction-control",
            GraphOperation::Script => "pgq-script",
            GraphOperation::AddNode
            | GraphOperation::UpdateNode
            | GraphOperation::DeleteNode
            | GraphOperation::AddEdge
            | GraphOperation::UpdateEdge
            | GraphOperation::DeleteEdge => "btreemap-store-csr-invalidation",
            GraphOperation::SnapshotSave | GraphOperation::SnapshotLoad => "checksummed-snapshot",
        };
        GraphPlanHint {
            capability: CAPABILITY_NAME,
            backend: PLANNER_SLOT,
            route: PlannerRoute::Graph,
            algorithm,
            reason: "native graph capability",
        }
    }
}

pub fn graph_capability() -> GraphCapability {
    GraphCapability
}
