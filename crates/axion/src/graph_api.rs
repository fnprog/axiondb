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

pub use axion_graph::{
    execute_graph_sql_script as execute_graph_sql_script_raw, graph_sql_is_write, is_graph_sql,
    plan_prepared_graph_sql, prepare_graph_sql, GraphSqlPlan, GraphSqlPlanStatement,
    GraphSqlResult, GraphSqlRoute, PreparedGraphSql,
};
use axion_graph::{
    Direction, Graph, GraphError, GraphId, GraphReplicationHook, GraphResult, GraphSqlScriptResult,
    GraphWalBatch, NodeFilter, PageRankConfig, ShortestPath, WeightSpec,
};
use axion_hal::{Environment, IoError, OsEnv};
#[cfg(feature = "sql-http")]
use axion_schema::QueryResult;
use axion_schema::{SchemaError, Value};

use crate::{Axion, AxionError, CapabilityId};

/// Deterministic graph snapshot path relative to the data directory.
pub const GRAPH_SNAPSHOT_FILE: &str = "graph.snap";
/// Deterministic CRC32C-framed graph WAL path relative to the data directory.
pub const GRAPH_WAL_FILE: &str = "graph.wal";

/// Pluggable sidecar persistence for [`GraphSqlService`].
pub trait GraphSidecar: Send + Sync {
    /// Loads the persisted graph (snapshot + replayed WAL); `None` means no sidecar exists yet.
    fn load_graph(&self) -> Result<Option<Graph>, AxionError>;
    /// Atomically persists the graph checkpoint/snapshot.
    fn save_graph(&self, graph: &Graph) -> Result<(), AxionError>;
    /// Appends pending graph WAL journal records, returning the committed frame batch.
    /// The default preserves legacy custom sidecars by saving a snapshot.
    fn append_wal(&self, graph: &mut Graph) -> Result<Option<GraphWalBatch>, AxionError> {
        self.save_graph(graph)?;
        graph.clear_wal_journal();
        Ok(None)
    }
    /// Atomically writes a full checkpoint snapshot and compacts the WAL.
    fn checkpoint_graph(&self, graph: &mut Graph) -> Result<(), AxionError> {
        self.save_graph(graph)?;
        graph.clear_wal_journal();
        Ok(())
    }
    /// Encodes a replication snapshot (canonical v2 snapshot bytes).
    fn export_replication_snapshot(&self, graph: &Graph) -> Result<Vec<u8>, AxionError> {
        graph
            .export_replication_snapshot()
            .map_err(AxionError::from)
    }
    /// Installs a replicated snapshot atomically (snapshot + WAL base reset).
    fn install_replication_snapshot(
        &self,
        graph: &mut Graph,
        snapshot: &[u8],
    ) -> Result<(), AxionError> {
        let decoded = Graph::decode_snapshot(snapshot)?;
        *graph = decoded;
        self.save_graph(graph)?;
        graph.clear_wal_journal();
        Ok(())
    }
    /// Applies a replicated WAL batch idempotently and persists it.
    fn apply_replication_batch(
        &self,
        graph: &mut Graph,
        batch: &GraphWalBatch,
    ) -> Result<bool, AxionError> {
        let updated = graph.apply_wal_batch(batch)?;
        if updated {
            self.save_graph(graph)?;
            graph.clear_wal_journal();
        }
        Ok(updated)
    }
    /// Discards a locally appended batch after replication failure (best effort;
    /// disk implementations rewrite the prior checkpoint/WAL state).
    fn discard_unreplicated_wal(&self, _graph: &mut Graph) -> Result<(), AxionError> {
        Ok(())
    }
}

fn open_persistent_graph(
    env: &mut impl Environment,
    write_empty_snapshot: bool,
) -> Result<Option<Graph>, AxionError> {
    if env.file_exists(GRAPH_SNAPSHOT_FILE) || env.file_exists(GRAPH_WAL_FILE) {
        Ok(Some(Graph::load_persistent(
            env,
            GRAPH_SNAPSHOT_FILE,
            GRAPH_WAL_FILE,
        )?))
    } else if write_empty_snapshot {
        let mut graph = Graph::new();
        graph.checkpoint_persistent(env, GRAPH_SNAPSHOT_FILE, GRAPH_WAL_FILE)?;
        Ok(Some(graph))
    } else {
        Ok(None)
    }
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
        open_persistent_graph(&mut env, true)
    }

    fn save_graph(&self, graph: &Graph) -> Result<(), AxionError> {
        let mut env = OsEnv::new(self.dir.clone())?;
        let mut clone = graph.clone();
        clone
            .checkpoint_persistent(&mut env, GRAPH_SNAPSHOT_FILE, GRAPH_WAL_FILE)
            .map_err(AxionError::from)?;
        Ok(())
    }

    fn append_wal(&self, graph: &mut Graph) -> Result<Option<GraphWalBatch>, AxionError> {
        let mut env = OsEnv::new(self.dir.clone())?;
        graph
            .append_wal(&mut env, GRAPH_SNAPSHOT_FILE, GRAPH_WAL_FILE)
            .map_err(AxionError::from)
    }

    fn checkpoint_graph(&self, graph: &mut Graph) -> Result<(), AxionError> {
        let mut env = OsEnv::new(self.dir.clone())?;
        graph
            .checkpoint_persistent(&mut env, GRAPH_SNAPSHOT_FILE, GRAPH_WAL_FILE)
            .map_err(AxionError::from)?;
        Ok(())
    }

    fn install_replication_snapshot(
        &self,
        graph: &mut Graph,
        snapshot: &[u8],
    ) -> Result<(), AxionError> {
        let mut env = OsEnv::new(self.dir.clone())?;
        let installed = Graph::install_persistent_snapshot(
            &mut env,
            GRAPH_SNAPSHOT_FILE,
            GRAPH_WAL_FILE,
            snapshot,
        )?;
        *graph = installed;
        Ok(())
    }

    fn apply_replication_batch(
        &self,
        graph: &mut Graph,
        batch: &GraphWalBatch,
    ) -> Result<bool, AxionError> {
        let mut env = OsEnv::new(self.dir.clone())?;
        let before = graph.clone();
        let updated = match graph.apply_wal_batch(batch) {
            Ok(updated) => updated,
            Err(err) => {
                *graph = before;
                return Err(err.into());
            }
        };
        if updated {
            if let Err(err) =
                graph.checkpoint_persistent(&mut env, GRAPH_SNAPSHOT_FILE, GRAPH_WAL_FILE)
            {
                *graph = before;
                return Err(err.into());
            }
        }
        Ok(updated)
    }

    fn discard_unreplicated_wal(&self, graph: &mut Graph) -> Result<(), AxionError> {
        let mut env = OsEnv::new(self.dir.clone())?;
        graph
            .checkpoint_persistent(&mut env, GRAPH_SNAPSHOT_FILE, GRAPH_WAL_FILE)
            .map_err(AxionError::from)?;
        Ok(())
    }
}

/// Shared graph backend + optional sidecar used by the PGWire/SQL HTTP hooks and
/// reusable from the CLI server path.
pub struct GraphSqlService {
    graph: Mutex<Graph>,
    sidecar: Option<Arc<dyn GraphSidecar>>,
    replication: Mutex<Option<Arc<dyn GraphReplicationHook>>>,
    replication_snapshot: Mutex<Option<Vec<u8>>>,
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
        let snapshot = graph.export_replication_snapshot().ok();
        Self {
            graph: Mutex::new(graph),
            sidecar,
            replication: Mutex::new(None),
            replication_snapshot: Mutex::new(snapshot),
        }
    }

    pub fn from_sidecar(sidecar: Arc<dyn GraphSidecar>) -> Result<Self, AxionError> {
        let graph = sidecar.load_graph()?.unwrap_or_else(Graph::new);
        let snapshot = graph.export_replication_snapshot().ok();
        Ok(Self {
            graph: Mutex::new(graph),
            sidecar: Some(sidecar),
            replication: Mutex::new(None),
            replication_snapshot: Mutex::new(snapshot),
        })
    }

    /// Installs a synchronous graph replication hook (HA primary/standby).
    pub fn set_replication_hook(&self, hook: Arc<dyn GraphReplicationHook>) {
        if let Ok(mut guard) = self.replication.lock() {
            *guard = Some(hook);
        }
    }

    pub fn clear_replication_hook(&self) {
        if let Ok(mut guard) = self.replication.lock() {
            *guard = None;
        }
    }

    fn replication_hook(&self) -> Option<Arc<dyn GraphReplicationHook>> {
        self.replication.lock().ok().and_then(|guard| guard.clone())
    }

    fn refresh_replication_snapshot(&self, graph: &Graph) {
        if let Ok(bytes) = graph.export_replication_snapshot() {
            if let Ok(mut guard) = self.replication_snapshot.lock() {
                *guard = Some(bytes);
            }
        }
    }

    /// Encodes the current committed graph state as a replication snapshot.
    pub fn export_replication_snapshot(&self) -> Result<Vec<u8>, AxionError> {
        if let Ok(guard) = self.replication_snapshot.lock() {
            if let Some(bytes) = guard.as_ref() {
                return Ok(bytes.clone());
            }
        }
        let graph = self.graph_clone()?;
        match &self.sidecar {
            Some(sidecar) => sidecar.export_replication_snapshot(&graph),
            None => graph
                .export_replication_snapshot()
                .map_err(AxionError::from),
        }
    }

    /// Installs a replicated snapshot atomically (used by HA snapshot bootstrap).
    pub fn install_replication_snapshot(&self, snapshot: &[u8]) -> Result<(), AxionError> {
        let mut graph = self
            .graph
            .lock()
            .map_err(|_| AxionError::Server("graph mutex poisoned".to_string()))?;
        let before = graph.clone();
        let result = match &self.sidecar {
            Some(sidecar) => sidecar.install_replication_snapshot(&mut graph, snapshot),
            None => {
                let decoded = Graph::decode_snapshot(snapshot)?;
                *graph = decoded;
                graph.clear_wal_journal();
                Ok(())
            }
        };
        if result.is_err() {
            *graph = before;
        } else {
            self.refresh_replication_snapshot(&graph);
        }
        result
    }

    /// Applies a replicated WAL batch idempotently (used by HA standby).
    pub fn apply_replication_batch(&self, batch: &GraphWalBatch) -> Result<bool, AxionError> {
        let mut graph = self
            .graph
            .lock()
            .map_err(|_| AxionError::Server("graph mutex poisoned".to_string()))?;
        let before = graph.clone();
        let result = match &self.sidecar {
            Some(sidecar) => sidecar.apply_replication_batch(&mut graph, batch),
            None => graph.apply_wal_batch(batch).map_err(AxionError::from),
        };
        match result {
            Ok(updated) => {
                if updated {
                    self.refresh_replication_snapshot(&graph);
                }
                Ok(updated)
            }
            Err(err) => {
                *graph = before;
                Err(err)
            }
        }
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
        params: &BTreeMap<String, Value>,
    ) -> Result<GraphSqlScriptResult, SchemaError> {
        let prepared = axion_graph::prepare_graph_sql(sql).map_err(graph_error_to_schema)?;
        self.execute_prepared_with_params(&prepared, read_only, params)
    }

    /// Executes graph SQL directly (read-only flag enforces mutation denial).
    pub fn execute(&self, sql: &str, read_only: bool) -> Result<GraphSqlScriptResult, SchemaError> {
        self.execute_sql_text(sql, read_only)
    }

    /// Executes graph SQL with named parameter bindings (read-only denies mutations).
    pub fn execute_with_params(
        &self,
        sql: &str,
        read_only: bool,
        params: &BTreeMap<String, Value>,
    ) -> Result<GraphSqlScriptResult, SchemaError> {
        self.execute_sql_text_with_params(sql, read_only, params)
    }

    /// Executes a pre-prepared graph SQL script with named parameter bindings.
    pub fn execute_prepared_with_params(
        &self,
        prepared: &PreparedGraphSql,
        read_only: bool,
        params: &BTreeMap<String, Value>,
    ) -> Result<GraphSqlScriptResult, SchemaError> {
        if read_only && prepared.is_mutating() {
            return Err(SchemaError::PermissionDenied(
                "read-only mode denies graph mutation statements".to_string(),
            ));
        }
        if prepared.is_mutating() {
            if let Some(hook) = self.replication_hook() {
                if let Err(msg) = hook.check_write_allowed() {
                    return Err(SchemaError::PermissionDenied(format!(
                        "graph write rejected: {msg}"
                    )));
                }
            }
        }
        let mut graph = self
            .graph
            .lock()
            .map_err(|_| SchemaError::Io(IoError::Other("graph mutex poisoned".to_string())))?;
        let before = graph.clone();
        let script = prepared
            .execute_script_with_params(&mut graph, params)
            .map_err(graph_error_to_schema)?;
        if !script.in_transaction && graph.has_pending_wal() {
            let batch = if let Some(sidecar) = &self.sidecar {
                match sidecar.append_wal(&mut graph) {
                    Ok(batch) => batch,
                    Err(err) => {
                        *graph = before;
                        return Err(SchemaError::Io(IoError::Other(format!(
                            "graph WAL append failed: {err}"
                        ))));
                    }
                }
            } else {
                None
            };
            if let Some(batch) = batch {
                self.refresh_replication_snapshot(&graph);
                if let Some(hook) = self.replication_hook() {
                    if let Err(msg) = hook.replicate(&batch) {
                        *graph = before;
                        if let Some(sidecar) = &self.sidecar {
                            let _ = sidecar.discard_unreplicated_wal(&mut graph);
                        }
                        self.refresh_replication_snapshot(&graph);
                        return Err(SchemaError::PermissionDenied(format!(
                            "graph replication failed: {msg}"
                        )));
                    }
                }
            } else {
                self.refresh_replication_snapshot(&graph);
            }
        } else if !script.in_transaction && script.mutated {
            self.refresh_replication_snapshot(&graph);
        }
        Ok(script)
    }

    #[cfg_attr(not(any(feature = "server", feature = "sql-http")), allow(dead_code))]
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

    fn execute(&self, sql: &str, read_only: bool) -> Result<Vec<QueryResult>, SchemaError> {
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
        GraphError::CorruptWal(msg) => SchemaError::CorruptCatalog(msg),
        GraphError::WalGap(msg) => SchemaError::Io(IoError::Other(format!("graph WAL gap: {msg}"))),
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
    match open_persistent_graph(&mut env, true)? {
        Some(graph) => Ok(graph),
        None => Ok(Graph::new()),
    }
}

fn append_graph_wal_sidecar(path: &Path, graph: &mut Graph) -> Result<(), AxionError> {
    if !graph.has_pending_wal() {
        return Ok(());
    }
    let mut env = OsEnv::new(path.to_path_buf())?;
    graph
        .append_wal(&mut env, GRAPH_SNAPSHOT_FILE, GRAPH_WAL_FILE)
        .map_err(AxionError::from)?;
    Ok(())
}

pub(crate) fn checkpoint_graph_sidecar_pub(
    path: &Path,
    graph: &mut Graph,
) -> Result<(), AxionError> {
    checkpoint_graph_sidecar(path, graph)
}

fn checkpoint_graph_sidecar(path: &Path, graph: &mut Graph) -> Result<(), AxionError> {
    let mut env = OsEnv::new(path.to_path_buf())?;
    graph
        .checkpoint_persistent(&mut env, GRAPH_SNAPSHOT_FILE, GRAPH_WAL_FILE)
        .map_err(AxionError::from)?;
    Ok(())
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

    /// Writes the graph sidecar atomically through the HAL, flushing pending
    /// graph WAL journal records and compacting the WAL. Memory handles cannot
    /// persist a sidecar and return `MemoryBackendNotPersistent`.
    pub fn save_graph(&mut self) -> Result<(), AxionError> {
        self.ensure_graph_enabled()?;
        self.engine.as_ref().ok_or(AxionError::Closed)?;
        let path = self
            .path
            .clone()
            .ok_or(AxionError::MemoryBackendNotPersistent)?;
        let before = self.graph.clone();
        if let Err(err) = checkpoint_graph_sidecar(&path, &mut self.graph) {
            self.graph = before;
            return Err(err);
        }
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
        if !script.in_transaction && self.graph.has_pending_wal() {
            if let Some(path) = self.path.clone() {
                if let Err(err) = append_graph_wal_sidecar(&path, &mut self.graph) {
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
