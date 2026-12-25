//! Feature-gated property-graph facade surface (`graph` feature).
//!
//! The graph lives in memory for the handle lifetime and is persisted as a
//! deterministic `axion-graph` snapshot sidecar `graph.snap` in the data
//! directory. `save_graph` writes it; `open_with_profile` and `reopen` reload
//! it when the active profile includes the `graph` capability.

use std::path::{Path, PathBuf};

use axion_graph::{
    Direction, Graph, GraphId, GraphResult, NodeFilter, PageRankConfig, ShortestPath, WeightSpec,
};
pub use axion_graph::{GraphSqlPlan, GraphSqlResult, GraphSqlRoute};
use axion_hal::{Environment, OsEnv};

use crate::{Axion, AxionError, CapabilityId};

/// Deterministic graph snapshot path relative to the data directory.
pub const GRAPH_SNAPSHOT_FILE: &str = "graph.snap";

/// Small typed graph query surface for embedding/facade callers.
///
/// This is intentionally not SQL/Cypher/PGQ; it maps directly onto the
/// deterministic `axion-graph` algorithms.
#[derive(Debug, Clone)]
pub enum GraphQuery {
    Neighbors {
        node: GraphId,
        direction: Direction,
        edge_label: Option<String>,
        node_filter: Option<NodeFilter>,
        limit: Option<usize>,
    },
    ShortestPath {
        from: GraphId,
        to: GraphId,
        edge_label: Option<String>,
        node_filter: Option<NodeFilter>,
        weighted: Option<WeightSpec>,
    },
    PageRank {
        config: PageRankConfig,
        edge_label: Option<String>,
        node_filter: Option<NodeFilter>,
    },
    Triangles {
        node_filter: Option<NodeFilter>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum GraphQueryResult {
    Nodes(Vec<GraphId>),
    Path(Option<ShortestPath>),
    PageRank(Vec<(GraphId, f64)>),
    TriangleCount(u64),
}

impl GraphQuery {
    pub fn neighbors(node: GraphId, direction: Direction) -> Self {
        Self::Neighbors {
            node,
            direction,
            edge_label: None,
            node_filter: None,
            limit: None,
        }
    }

    pub fn shortest_path(from: GraphId, to: GraphId) -> Self {
        Self::ShortestPath {
            from,
            to,
            edge_label: None,
            node_filter: None,
            weighted: None,
        }
    }

    pub fn page_rank() -> Self {
        Self::PageRank {
            config: PageRankConfig::default(),
            edge_label: None,
            node_filter: None,
        }
    }

    pub fn triangles() -> Self {
        Self::Triangles { node_filter: None }
    }
}

pub(crate) fn load_graph_sidecar(path: &Path) -> Result<Graph, AxionError> {
    let mut env = OsEnv::new(path.to_path_buf())?;
    if env.file_exists(GRAPH_SNAPSHOT_FILE) {
        Ok(Graph::load(&mut env, GRAPH_SNAPSHOT_FILE)?)
    } else {
        Ok(Graph::new())
    }
}

impl Axion {
    fn ensure_graph_enabled(&self) -> Result<(), AxionError> {
        if !self.profile.capabilities().contains(CapabilityId::Graph) {
            return Err(AxionError::CapabilityNotEnabled("graph".to_string()));
        }
        Ok(())
    }

    /// Returns the handle's property graph if the `graph` capability is enabled.
    pub fn graph(&self) -> Result<&Graph, AxionError> {
        self.ensure_graph_enabled()?;
        self.engine.as_ref().ok_or(AxionError::Closed)?;
        Ok(&self.graph)
    }

    /// Mutable access to the handle's property graph if `graph` is enabled.
    pub fn graph_mut(&mut self) -> Result<&mut Graph, AxionError> {
        self.ensure_graph_enabled()?;
        self.engine.as_ref().ok_or(AxionError::Closed)?;
        Ok(&mut self.graph)
    }

    /// Writes the graph sidecar atomically through the HAL. Memory handles
    /// cannot persist a sidecar and return `MemoryBackendNotPersistent`.
    pub fn save_graph(&self) -> Result<(), AxionError> {
        self.ensure_graph_enabled()?;
        self.engine.as_ref().ok_or(AxionError::Closed)?;
        let path = self
            .path
            .as_ref()
            .ok_or(AxionError::MemoryBackendNotPersistent)?;
        let mut env = OsEnv::new(path.clone())?;
        self.graph.save(&mut env, GRAPH_SNAPSHOT_FILE)?;
        Ok(())
    }

    /// Absolute sidecar path for disk handles, `None` for memory handles.
    pub fn graph_snapshot_path(&self) -> Option<PathBuf> {
        self.path
            .as_ref()
            .map(|path| path.join(GRAPH_SNAPSHOT_FILE))
    }

    /// Executes one typed graph query against the handle's graph.
    pub fn execute_graph_query(
        &mut self,
        query: &GraphQuery,
    ) -> Result<GraphQueryResult, AxionError> {
        let graph = self.graph_mut()?;
        run_graph_query(graph, query).map_err(AxionError::from)
    }

    /// Parses and executes one read-only SQL/PGQ statement (`MATCH ... RETURN ...` or
    /// `CALL GRAPH.<function>(...)`) against the handle's graph.
    ///
    /// Mutations are not supported by graph SQL; use `graph_mut()` and call `save_graph()`
    /// to persist the `graph.snap` sidecar after changing the graph. This query API does not
    /// write the sidecar automatically.
    pub fn execute_graph_sql(&mut self, sql: &str) -> Result<GraphSqlResult, AxionError> {
        let graph = self.graph_mut()?;
        axion_graph::execute_graph_sql(graph, sql).map_err(AxionError::from)
    }

    /// Plans a SQL statement for the adaptive planner without executing it. Supported
    /// graph statements route to the `Graph` backend; non-graph/unsupported forms return a
    /// `RowFallback` plan with diagnostics. Requires the `graph` capability on the profile.
    pub fn plan_graph_sql(&self, sql: &str) -> Result<GraphSqlPlan, AxionError> {
        self.ensure_graph_enabled()?;
        self.engine.as_ref().ok_or(AxionError::Closed)?;
        Ok(axion_graph::plan_graph_sql(sql))
    }
}

fn run_graph_query(graph: &mut Graph, query: &GraphQuery) -> GraphResult<GraphQueryResult> {
    match query {
        GraphQuery::Neighbors {
            node,
            direction,
            edge_label,
            node_filter,
            limit,
        } => {
            let nodes = graph.neighbors(
                node,
                *direction,
                edge_label.as_deref(),
                node_filter.as_ref(),
                *limit,
            )?;
            Ok(GraphQueryResult::Nodes(nodes))
        }
        GraphQuery::ShortestPath {
            from,
            to,
            edge_label,
            node_filter,
            weighted,
        } => {
            let path = match weighted {
                Some(weights) => graph.shortest_path_weighted(
                    from,
                    to,
                    edge_label.as_deref(),
                    node_filter.as_ref(),
                    weights,
                )?,
                None => {
                    graph.shortest_path(from, to, edge_label.as_deref(), node_filter.as_ref())?
                }
            };
            Ok(GraphQueryResult::Path(path))
        }
        GraphQuery::PageRank {
            config,
            edge_label,
            node_filter,
        } => {
            let ranked = graph.page_rank(config, edge_label.as_deref(), node_filter.as_ref())?;
            Ok(GraphQueryResult::PageRank(ranked))
        }
        GraphQuery::Triangles { node_filter } => {
            let count = graph.triangle_count(node_filter.as_ref())?;
            Ok(GraphQueryResult::TriangleCount(count))
        }
    }
}
