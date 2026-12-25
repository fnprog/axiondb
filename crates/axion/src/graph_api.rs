//! Feature-gated property-graph facade surface (`graph` feature).
//!
//! The graph lives in memory for the handle lifetime and is persisted as a
//! deterministic `axion-graph` snapshot sidecar `graph.snap` in the data
//! directory. `save_graph` writes it; `open_with_profile` and `reopen` reload
//! it when the active profile includes the `graph` capability. Graph SQL
//! mutations/commits auto-persist the sidecar for disk handles; explicit
//! transactions keep changes staged until `COMMIT`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use axion_graph::{
    Direction, Graph, GraphError, GraphId, GraphResult, GraphSqlScriptResult, NodeFilter,
    PageRankConfig, ShortestPath, WeightSpec,
};
pub use axion_graph::{
    execute_graph_sql_script as execute_graph_sql_script_raw,
    graph_sql_is_write, is_graph_sql, plan_prepared_graph_sql, prepare_graph_sql,
    GraphSqlPlan, GraphSqlPlanStatement, GraphSqlResult, GraphSqlRoute, PreparedGraphSql,
};
use axion_hal::{Environment, IoError, OsEnv};
#[cfg(feature = "sql-http")]
use axion_schema::QueryResult;
use axion_schema::{SchemaError, Value};

use crate::{Axion, AxionError, CapabilityId};

/// Deterministic graph snapshot path relative to the data directory.
pub const GRAPH_SNAPSHOT_FILE: &str = "graph.snap";

/// Pluggable sidecar persistence for [`GraphSqlService`].
pub trait GraphSidecar: Send + Sync {
    /// Loads the persisted graph; `None` means no sidecar exists yet.
    fn load_graph(&self) -> Result<Option<Graph>, AxionError>;
    /// Atomically persists the graph snapshot.
    fn save_graph(&self, graph: &Graph) -> Result<(), AxionError>;
}

/// Default sidecar store using `OsEnv` under a data directory.
#[derive(Debug, Clone)]
pub struct OsGraphSidecar {
    pub dir: PathBuf,
}

impl OsGraphSidecar {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }
}

impl GraphSidecar for OsGraphSidecar {
    fn load_graph(&self) -> Result<Option<Graph>, AxionError> {
        let mut env = OsEnv::new(self.dir.clone())?;
        if env.file_exists(GRAPH_SNAPSHOT_FILE) {
            Ok(Some(Graph::load(&mut env, GRAPH_SNAPSHOT_FILE)?))
        } else {
            Ok(None)
        }
    }

    fn save_graph(&self, graph: &Graph) -> Result<(), AxionError> {
        let mut env = OsEnv::new(self.dir.clone())?;
        graph
            .save(&mut env, GRAPH_SNAPSHOT_FILE)
            .map_err(AxionError::from)
    }
}

/// Shared graph backend + optional sidecar used by the PGWire/SQL HTTP hooks and
/// reusable from the CLI server path.
pub struct GraphSqlService {
    graph: Mutex<Graph>,
    sidecar: Option<Arc<dyn GraphSidecar>>,
}

impl std::fmt::Debug for GraphSqlService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GraphSqlService")
            .field("sidecar", &self.sidecar.is_some())
            .finish()
    }
}

impl GraphSqlService {
    pub fn new(graph: Graph, sidecar: Option<Arc<dyn GraphSidecar>>) -> Self {
        Self {
            graph: Mutex::new(graph),
            sidecar,
        }
    }

    pub fn from_sidecar(sidecar: Arc<dyn GraphSidecar>) -> Result<Self, AxionError> {
        let graph = sidecar.load_graph()?.unwrap_or_else(Graph::new);
        Ok(Self {
            graph: Mutex::new(graph),
            sidecar: Some(sidecar),
        })
    }

    pub fn graph_clone(&self) -> Result<Graph, AxionError> {
        self.graph
            .lock()
            .map(|guard| guard.clone())
            .map_err(|_| AxionError::Server("graph mutex poisoned".to_string()))
    }

    fn execute_sql_text(
        &self,
        sql: &str,
        read_only: bool,
    ) -> Result<GraphSqlScriptResult, SchemaError> {
        let params = BTreeMap::new();
        self.execute_sql_text_with_params(sql, read_only, &params)
    }

    fn execute_sql_text_with_params(
        &self,
        sql: &str,
        read_only: bool,
        params: &BTreeMap<String, axion_schema::Value>,
    ) -> Result<GraphSqlScriptResult, SchemaError> {
        let prepared =
            axion_graph::prepare_graph_sql(sql).map_err(graph_error_to_schema)?;
        if read_only && prepared.is_mutating() {
            return Err(SchemaError::PermissionDenied(
                "read-only mode denies graph mutation statements".to_string(),
            ));
        }
        let mut graph = self.graph.lock().map_err(|_| {
            SchemaError::Io(IoError::Other("graph mutex poisoned".to_string()))
        })?;
        let before = graph.clone();
        let script = prepared
            .execute_script_with_params(&mut graph, params)
            .map_err(graph_error_to_schema)?;
        if script.mutated && !script.in_transaction {
            if let Some(sidecar) = &self.sidecar {
                if let Err(err) = sidecar.save_graph(&graph) {
                    *graph = before;
                    return Err(SchemaError::Io(IoError::Other(format!(
                        "graph sidecar save failed: {err}"
                    ))));
                }
            }
        }
        Ok(script)
    }

    /// Executes graph SQL directly (read-only flag enforces mutation denial).
    pub fn execute(
        &self,
        sql: &str,
        read_only: bool,
    ) -> Result<GraphSqlScriptResult, SchemaError> {
        self.execute_sql_text(sql, read_only)
    }

    /// Executes graph SQL with named parameter bindings (read-only denies mutations).
    pub fn execute_with_params(
        &self,
        sql: &str,
        read_only: bool,
        params: &BTreeMap<String, axion_schema::Value>,
    ) -> Result<GraphSqlScriptResult, SchemaError> {
        self.execute_sql_text_with_params(sql, read_only, params)
    }

    /// Executes a pre-prepared graph SQL script with named parameter bindings.
    pub fn execute_prepared_with_params(
        &self,
        prepared: &PreparedGraphSql,
        read_only: bool,
        params: &BTreeMap<String, axion_schema::Value>,
    ) -> Result<GraphSqlScriptResult, SchemaError> {
        if read_only && prepared.is_mutating() {
            return Err(SchemaError::PermissionDenied(
                "read-only mode denies graph mutation statements".to_string(),
            ));
        }
        let mut graph = self.graph.lock().map_err(|_| {
            SchemaError::Io(IoError::Other("graph mutex poisoned".to_string()))
        })?;
        let before = graph.clone();
        let script = prepared
            .execute_script_with_params(&mut graph, params)
            .map_err(graph_error_to_schema)?;
        if script.mutated && !script.in_transaction {
            if let Some(sidecar) = &self.sidecar {
                if let Err(err) = sidecar.save_graph(&graph) {
                    *graph = before;
                    return Err(SchemaError::Io(IoError::Other(format!(
                        "graph sidecar save failed: {err}"
                    ))));
                }
            }
        }
        Ok(script)
    }

    #[cfg(any(feature = "server", feature = "sql-http"))]
    fn in_transaction_locked(&self) -> bool {
        self.graph
            .lock()
            .map(|guard| guard.in_transaction())
            .unwrap_or(false)
    }
}

#[cfg(feature = "server")]
impl axion_pgwire::GraphSqlHook for GraphSqlService {
    fn handles(&self, sql: &str) -> bool {
        axion_graph::is_graph_sql(sql)
            || (self.in_transaction_locked() && axion_graph::is_transaction_control(sql))
    }

    fn is_write(&self, sql: &str) -> bool {
        axion_graph::graph_sql_is_write(sql)
    }

    fn execute(
        &self,
        sql: &str,
        read_only: bool,
    ) -> Result<axion_pgwire::GraphSqlOutcome, SchemaError> {
        let script = self.execute_sql_text(sql, read_only)?;
        Ok(axion_pgwire::GraphSqlOutcome {
            results: script
                .results
                .into_iter()
                .map(GraphSqlResult::into_query_result)
                .collect(),
            in_transaction: script.in_transaction,
        })
    }

    fn in_transaction(&self) -> bool {
        self.in_transaction_locked()
    }
}

#[cfg(feature = "sql-http")]
impl axion_sql_http::GraphSqlHook for GraphSqlService {
    fn handles(&self, sql: &str) -> bool {
        axion_graph::is_graph_sql(sql)
            || (self.in_transaction_locked() && axion_graph::is_transaction_control(sql))
    }

    fn is_write(&self, sql: &str) -> bool {
        axion_graph::graph_sql_is_write(sql)
    }

    fn execute(
        &self,
        sql: &str,
        read_only: bool,
    ) -> Result<Vec<QueryResult>, SchemaError> {
        self.execute_sql_text(sql, read_only).map(|script| {
            script
                .results
                .into_iter()
                .map(GraphSqlResult::into_query_result)
                .collect()
        })
    }
}

pub fn graph_error_to_schema(err: GraphError) -> SchemaError {
    match err {
        GraphError::Io(io) => SchemaError::Io(io),
        GraphError::CorruptSnapshot(msg) => SchemaError::CorruptCatalog(msg),
        GraphError::Sql(msg) if msg.contains("transaction is aborted") => {
            SchemaError::TransactionAborted
        }
        GraphError::Sql(msg) => SchemaError::ParseError(msg),
        other => SchemaError::ParseError(other.to_string()),
    }
}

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

fn save_graph_sidecar(path: &Path, graph: &Graph) -> Result<(), AxionError> {
    let mut env = OsEnv::new(path.to_path_buf())?;
    graph
        .save(&mut env, GRAPH_SNAPSHOT_FILE)
        .map_err(AxionError::from)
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
        save_graph_sidecar(path, &self.graph)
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

    /// Parses, validates, and normalizes graph SQL without executing it.
    pub fn prepare_graph_sql(&self, sql: &str) -> Result<PreparedGraphSql, AxionError> {
        self.ensure_graph_enabled()?;
        self.engine.as_ref().ok_or(AxionError::Closed)?;
        axion_graph::prepare_graph_sql(sql).map_err(AxionError::from)
    }

    /// Plans an already-prepared graph SQL script without executing it.
    pub fn plan_prepared_graph_sql(
        &self,
        prepared: &PreparedGraphSql,
    ) -> Result<GraphSqlPlan, AxionError> {
        self.ensure_graph_enabled()?;
        self.engine.as_ref().ok_or(AxionError::Closed)?;
        Ok(prepared.plan())
    }

    fn execute_prepared_graph_script(
        &mut self,
        prepared: &PreparedGraphSql,
    ) -> Result<GraphSqlScriptResult, AxionError> {
        let params = BTreeMap::new();
        self.execute_prepared_graph_script_with_params(prepared, &params)
    }

    fn execute_prepared_graph_script_with_params(
        &mut self,
        prepared: &PreparedGraphSql,
        params: &BTreeMap<String, Value>,
    ) -> Result<GraphSqlScriptResult, AxionError> {
        self.ensure_graph_enabled()?;
        if self.engine.is_none() {
            return Err(AxionError::Closed);
        }
        let before = self.graph.clone();
        let script = prepared
            .execute_script_with_params(&mut self.graph, params)
            .map_err(AxionError::from)?;
        if script.mutated && !script.in_transaction {
            if let Some(path) = self.path.clone() {
                if let Err(err) = save_graph_sidecar(&path, &self.graph) {
                    self.graph = before;
                    return Err(err);
                }
            }
        }
        Ok(script)
    }

    /// Parses and executes one graph SQL script (`MATCH`/`OPTIONAL MATCH`/`WITH`/`UNION`/
    /// `CALL GRAPH`/mutations/transaction control) and returns the last statement result.
    /// Disk handles auto-persist the `graph.snap` sidecar after committed mutations.
    pub fn execute_graph_sql(&mut self, sql: &str) -> Result<GraphSqlResult, AxionError> {
        let prepared = self.prepare_graph_sql(sql)?;
        let script = self.execute_prepared_graph_script(&prepared)?;
        script
            .results
            .into_iter()
            .last()
            .ok_or_else(|| AxionError::Graph(GraphError::Sql("empty graph SQL script".into())))
    }

    /// Parses and executes one graph SQL script and returns every statement result.
    pub fn execute_graph_sql_script(
        &mut self,
        sql: &str,
    ) -> Result<Vec<GraphSqlResult>, AxionError> {
        let prepared = self.prepare_graph_sql(sql)?;
        Ok(self.execute_prepared_graph_script(&prepared)?.results)
    }

    /// Parses and executes one graph SQL script with named parameter bindings.
    pub fn execute_graph_sql_with_params(
        &mut self,
        sql: &str,
        params: &BTreeMap<String, Value>,
    ) -> Result<GraphSqlResult, AxionError> {
        let prepared = self.prepare_graph_sql(sql)?;
        let script = self.execute_prepared_graph_script_with_params(&prepared, params)?;
        script
            .results
            .into_iter()
            .last()
            .ok_or_else(|| AxionError::Graph(GraphError::Sql("empty graph SQL script".into())))
    }

    /// Parses and executes one graph SQL script with named parameter bindings and returns all results.
    pub fn execute_graph_sql_script_with_params(
        &mut self,
        sql: &str,
        params: &BTreeMap<String, Value>,
    ) -> Result<Vec<GraphSqlResult>, AxionError> {
        let prepared = self.prepare_graph_sql(sql)?;
        Ok(self
            .execute_prepared_graph_script_with_params(&prepared, params)?
            .results)
    }

    /// Executes a prepared graph SQL script, returning the last statement result.
    pub fn execute_prepared_graph_sql(
        &mut self,
        prepared: &PreparedGraphSql,
    ) -> Result<GraphSqlResult, AxionError> {
        let script = self.execute_prepared_graph_script(prepared)?;
        script
            .results
            .into_iter()
            .last()
            .ok_or_else(|| AxionError::Graph(GraphError::Sql("empty graph SQL script".into())))
    }

    /// Executes a prepared graph SQL script, returning every statement result.
    pub fn execute_prepared_graph_sql_script(
        &mut self,
        prepared: &PreparedGraphSql,
    ) -> Result<Vec<GraphSqlResult>, AxionError> {
        Ok(self.execute_prepared_graph_script(prepared)?.results)
    }

    /// Executes a prepared graph SQL script with named parameter bindings, returning the
    /// last statement result.
    pub fn execute_prepared_graph_sql_with_params(
        &mut self,
        prepared: &PreparedGraphSql,
        params: &BTreeMap<String, Value>,
    ) -> Result<GraphSqlResult, AxionError> {
        let script = self.execute_prepared_graph_script_with_params(prepared, params)?;
        script
            .results
            .into_iter()
            .last()
            .ok_or_else(|| AxionError::Graph(GraphError::Sql("empty graph SQL script".into())))
    }

    /// Executes a prepared graph SQL script with named parameter bindings and returns all results.
    pub fn execute_prepared_graph_sql_script_with_params(
        &mut self,
        prepared: &PreparedGraphSql,
        params: &BTreeMap<String, Value>,
    ) -> Result<Vec<GraphSqlResult>, AxionError> {
        Ok(self
            .execute_prepared_graph_script_with_params(prepared, params)?
            .results)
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
