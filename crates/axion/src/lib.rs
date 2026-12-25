//! `axion`: embedded-first facade for AxionDB.
//!
//! The default build is std-only and dependency-free beyond workspace kernel
//! crates. Optional capabilities are enabled with Cargo features (`server`,
//! `sql-http`, `search`, `analytics`, `sync`, `ha`, `graph`, `compiler`, `hybrid`,
//! `hybrid-lakehouse`), and a runtime profile fails closed if it requests a
//! capability that was not compiled in.

#[cfg(feature = "compiler")]
pub mod advisor_api;
#[cfg(feature = "analytics")]
pub mod analytics;
pub mod contracts;
#[cfg(feature = "doc")]
pub use axion_doc;
#[cfg(feature = "cluster")]
pub mod cluster;
pub mod error;
#[cfg(feature = "graph")]
pub mod graph_api;
#[cfg(feature = "hybrid")]
pub mod hybrid_api;
#[cfg(feature = "hybrid")]
pub mod hybrid_worker;
pub mod profile;
#[cfg(any(feature = "server", feature = "sql-http", feature = "sync"))]
pub mod server;

use std::path::{Path, PathBuf};

use axion_hal::{FaultConfig, OsEnv, SimEnv};
use axion_manifest::{AxionManifest, TableEntry};
use axion_schema::TableEngine;

#[cfg(feature = "compiler")]
pub use axion_compiler as compiler;
#[cfg(feature = "graph")]
pub use axion_graph as graph;
#[cfg(feature = "hybrid")]
pub use axion_hybrid as hybrid;
#[cfg(feature = "hybrid-lakehouse")]
pub use axion_hybrid::{
    ColdManifest, ColdSnapshotRef, ColdStaleReason, ColdStatus, ColdVerification,
};
#[cfg(feature = "hybrid")]
pub use axion_hybrid::{
    HybridError, HybridStats, ProjectionManifest, ReadConsistency, ReadPath, RefreshPolicy,
    RouteReason, RoutedSqlResult, SqlQueryResult,
};
pub use axion_manifest as manifest;
pub use axion_schema as schema;
pub use axion_schema::{QueryResult, TableSchema, Value};
pub use axion_storage::{CheckpointStats, IsolationLevel};
#[cfg(feature = "cluster")]
pub use cluster::{
    ShardedClusterNodeServeConfig, ShardedClusterServeConfig, ShardedPgConfig, ShardedSqlServer,
};
#[cfg(feature = "cluster")]
pub use axion_sharding::{
    ControlPlaneClient as ShardedControlPlaneClient, ControlPlaneConfig as ShardedControlPlaneConfig,
    ControlStatus as ShardedControlStatus, ShardReplicaConfig as ShardedReplicaConfig,
    ShardReplicaServer as ShardedReplicaServer, ShardReplicaStatus as ShardedReplicaStatus,
    TcpShardReplicator as ShardedTcpReplicator,
};
pub use error::AxionError;
#[cfg(feature = "graph")]
pub use graph_api::{
    GraphQuery, GraphQueryResult, GraphSidecar, GraphSqlPlan, GraphSqlPlanStatement,
    GraphSqlResult, GraphSqlRoute, GraphSqlService, OsGraphSidecar, PreparedGraphSql,
    GRAPH_SNAPSHOT_FILE, GRAPH_WAL_FILE,
};
#[cfg(feature = "hybrid")]
pub use hybrid_worker::{
    HybridMaterializer, HybridWorkerConfig, HybridWorkerMetrics, MaterializeOutcome,
    MaterializeTarget,
};
pub use profile::{
    capability, capability_registry, resolve_capabilities, resolve_profile, Capabilities,
    CapabilityDescriptor, CapabilityId, CapabilityStatus, Profile,
};
#[cfg(any(feature = "server", feature = "sql-http", feature = "sync"))]
pub use server::{AxionServer, ServeConfig};

const ENGINE_PREFIX: &str = "axion";

enum Engine {
    Disk(TableEngine<OsEnv>),
    Memory(TableEngine<SimEnv>),
    #[cfg(feature = "hybrid")]
    HybridDisk(axion_hybrid::HybridTable<OsEnv>),
    #[cfg(feature = "hybrid")]
    HybridMemory(axion_hybrid::HybridTable<SimEnv>),
}

/// Embedded database handle with a resolved capability profile.
pub struct Axion {
    engine: Option<Engine>,
    profile: Profile,
    path: Option<PathBuf>,
    #[cfg(feature = "graph")]
    graph: axion_graph::Graph,
    #[cfg(feature = "compiler")]
    pub(crate) advisor_state: axion_compiler::AdvisorState,
}

impl Axion {
    /// Opens (or creates) an embedded database directory with the default
    /// `embedded` profile.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, AxionError> {
        Self::open_with_profile(path, "embedded")
    }

    /// Opens a database directory with a parsed and compiled profile check.
    pub fn open_with_profile(path: impl AsRef<Path>, profile: &str) -> Result<Self, AxionError> {
        let profile = Profile::parse_validated(profile)?;
        let path = path.as_ref().to_path_buf();
        let env = OsEnv::new(path.clone())?;
        let engine = TableEngine::open_owned(env, ENGINE_PREFIX)?;
        #[cfg(feature = "hybrid")]
        let engine = if profile.capabilities().contains(CapabilityId::Hybrid) {
            Engine::HybridDisk(axion_hybrid::HybridTable::from_engine(
                engine,
                ENGINE_PREFIX,
                "",
                axion_hybrid::RefreshPolicy::manual(),
            )?)
        } else {
            Engine::Disk(engine)
        };
        #[cfg(not(feature = "hybrid"))]
        let engine = Engine::Disk(engine);
        #[cfg(feature = "graph")]
        let graph = if profile.capabilities().contains(CapabilityId::Graph) {
            graph_api::load_graph_sidecar(&path)?
        } else {
            axion_graph::Graph::new()
        };
        #[cfg(feature = "compiler")]
        let advisor_state = advisor_api::load_state(&path)?;
        Ok(Self {
            engine: Some(engine),
            profile,
            path: Some(path),
            #[cfg(feature = "graph")]
            graph,
            #[cfg(feature = "compiler")]
            advisor_state,
        })
    }

    /// Opens a deterministic in-memory simulation database with the default
    /// `embedded` profile.
    pub fn open_memory(seed: u64) -> Result<Self, AxionError> {
        Self::open_memory_with_profile(seed, "embedded")
    }

    /// Opens an in-memory deterministic database with a profile check.
    pub fn open_memory_with_profile(seed: u64, profile: &str) -> Result<Self, AxionError> {
        let profile = Profile::parse_validated(profile)?;
        let env = SimEnv::new(seed, FaultConfig::lossless());
        let engine = TableEngine::open_owned(env, ENGINE_PREFIX)?;
        #[cfg(feature = "hybrid")]
        let engine = if profile.capabilities().contains(CapabilityId::Hybrid) {
            Engine::HybridMemory(axion_hybrid::HybridTable::from_engine(
                engine,
                ENGINE_PREFIX,
                "",
                axion_hybrid::RefreshPolicy::manual(),
            )?)
        } else {
            Engine::Memory(engine)
        };
        #[cfg(not(feature = "hybrid"))]
        let engine = Engine::Memory(engine);
        Ok(Self {
            engine: Some(engine),
            profile,
            path: None,
            #[cfg(feature = "graph")]
            graph: axion_graph::Graph::new(),
            #[cfg(feature = "compiler")]
            advisor_state: axion_compiler::AdvisorState::default(),
        })
    }

    /// Validates a manifest structurally and checks that its capabilities are
    /// compiled and enabled by this handle's profile.
    pub fn validate_manifest(&self, manifest: &AxionManifest) -> Result<(), AxionError> {
        validate_manifest_for_profile(&self.profile, manifest)
    }

    /// Opens (or creates) a database directory with the default `embedded`
    /// profile and applies the manifest schema before returning.
    #[cfg(feature = "compiler")]
    pub fn open_with_manifest(
        path: impl AsRef<Path>,
        manifest: &AxionManifest,
    ) -> Result<Self, AxionError> {
        let profile_source = manifest_open_profile(manifest);
        let profile = Profile::parse_validated(profile_source)?;
        validate_manifest_for_profile(&profile, manifest)?;
        let mut db = Self::open_with_profile(path, profile_source)?;
        db.apply_manifest(manifest)?;
        Ok(db)
    }

    /// Opens an in-memory deterministic database and applies the manifest.
    #[cfg(feature = "compiler")]
    pub fn open_memory_with_manifest(
        seed: u64,
        manifest: &AxionManifest,
    ) -> Result<Self, AxionError> {
        let profile_source = manifest_open_profile(manifest);
        let profile = Profile::parse_validated(profile_source)?;
        validate_manifest_for_profile(&profile, manifest)?;
        let mut db = Self::open_memory_with_profile(seed, profile_source)?;
        db.apply_manifest(manifest)?;
        Ok(db)
    }

    /// Applies manifest tables/indexes to the active engine after validating
    /// the manifest against this handle's profile. Idempotent for compatible
    /// existing tables; incompatible schemas and manifest capabilities fail
    /// closed before the engine is mutated.
    #[cfg(feature = "compiler")]
    pub fn apply_manifest(&mut self, manifest: &AxionManifest) -> Result<(), AxionError> {
        self.validate_manifest(manifest)?;
        let engine = self.engine.as_mut().ok_or(AxionError::Closed)?;
        let result = match engine {
            Engine::Disk(engine) => axion_compiler::apply_manifest(engine, manifest),
            Engine::Memory(engine) => axion_compiler::apply_manifest(engine, manifest),
            #[cfg(feature = "hybrid")]
            Engine::HybridDisk(table) => {
                axion_compiler::apply_manifest(table.engine_mut(), manifest)
            }
            #[cfg(feature = "hybrid")]
            Engine::HybridMemory(table) => {
                axion_compiler::apply_manifest(table.engine_mut(), manifest)
            }
        };
        result.map_err(AxionError::from)?;
        #[cfg(feature = "hybrid")]
        if self.profile.capabilities().contains(CapabilityId::Hybrid) {
            match self.engine.as_mut() {
                Some(Engine::HybridDisk(table)) => {
                    hybrid_api::materialize_manifest_hints(table, manifest)?;
                }
                Some(Engine::HybridMemory(table)) => {
                    hybrid_api::materialize_manifest_hints(table, manifest)?;
                }
                _ => {}
            }
        }
        self.advisor_state.active_manifest = Some(manifest.clone());
        advisor_api::persist_state(self.path.as_deref(), &self.advisor_state)?;
        Ok(())
    }

    pub fn profile(&self) -> &Profile {
        &self.profile
    }

    pub fn capabilities(&self) -> &Capabilities {
        self.profile.capabilities()
    }

    /// Builds a v1 manifest reflecting active capabilities and current catalog
    /// tables (default `Row` layout).
    pub fn manifest(&self) -> Result<AxionManifest, AxionError> {
        let engine = self.engine.as_ref().ok_or(AxionError::Closed)?;
        let mut manifest = AxionManifest::new();
        manifest.capabilities = self.capabilities().manifest_capability_names();
        for name in engine_list_tables(engine)? {
            let schema = engine_get_table(engine, &name)?;
            manifest.tables.insert(name, TableEntry::new(schema));
        }
        manifest.validate()?;
        Ok(manifest)
    }

    /// Executes one or more semicolon-separated SQL statements.
    pub fn execute_sql(&mut self, sql: &str) -> Result<Vec<QueryResult>, AxionError> {
        let result = {
            let engine = self.engine.as_mut().ok_or(AxionError::Closed)?;
            match engine {
                #[cfg(feature = "hybrid")]
                Engine::HybridDisk(table) => table
                    .execute_sql_routed(sql, &[], ReadConsistency::Auto)
                    .map(|result| result.results)
                    .map_err(AxionError::from),
                #[cfg(feature = "hybrid")]
                Engine::HybridMemory(table) => table
                    .execute_sql_routed(sql, &[], ReadConsistency::Auto)
                    .map(|result| result.results)
                    .map_err(AxionError::from),
                Engine::Disk(_) | Engine::Memory(_) => {
                    engine_execute(engine, sql).map_err(AxionError::from)
                }
            }
        };
        if result.is_ok() {
            #[cfg(feature = "compiler")]
            self.record_query_best_effort(sql);
        }
        result
    }

    /// Convenience row query: runs SQL and returns the last row-producing
    /// result's rows; errors if the SQL produced no rows.
    pub fn query(&mut self, sql: &str) -> Result<Vec<Vec<Value>>, AxionError> {
        let results = self.execute_sql(sql)?;
        for result in results.into_iter().rev() {
            if let QueryResult::Rows { rows, .. } = result {
                return Ok(rows);
            }
        }
        Err(AxionError::ExpectedRows)
    }

    pub fn list_tables(&self) -> Result<Vec<String>, AxionError> {
        let engine = self.engine.as_ref().ok_or(AxionError::Closed)?;
        engine_list_tables(engine).map_err(AxionError::from)
    }

    pub fn schema(&self, table: &str) -> Result<TableSchema, AxionError> {
        let engine = self.engine.as_ref().ok_or(AxionError::Closed)?;
        engine_get_table(engine, table).map_err(AxionError::from)
    }

    pub fn begin_transaction(&mut self) -> Result<(), AxionError> {
        let engine = self.engine.as_mut().ok_or(AxionError::Closed)?;
        engine_begin(engine, None).map_err(AxionError::from)
    }

    pub fn begin_transaction_with_isolation(
        &mut self,
        isolation: IsolationLevel,
    ) -> Result<(), AxionError> {
        let engine = self.engine.as_mut().ok_or(AxionError::Closed)?;
        engine_begin(engine, Some(isolation)).map_err(AxionError::from)
    }

    pub fn commit_transaction(&mut self) -> Result<(), AxionError> {
        let engine = self.engine.as_mut().ok_or(AxionError::Closed)?;
        engine_commit(engine).map_err(AxionError::from)
    }

    pub fn rollback_transaction(&mut self) -> Result<(), AxionError> {
        let engine = self.engine.as_mut().ok_or(AxionError::Closed)?;
        engine_rollback(engine).map_err(AxionError::from)
    }

    pub fn savepoint(&mut self, name: &str) -> Result<(), AxionError> {
        let engine = self.engine.as_mut().ok_or(AxionError::Closed)?;
        engine_savepoint(engine, name).map_err(AxionError::from)
    }

    pub fn rollback_to_savepoint(&mut self, name: &str) -> Result<(), AxionError> {
        let engine = self.engine.as_mut().ok_or(AxionError::Closed)?;
        engine_rollback_to_savepoint(engine, name).map_err(AxionError::from)
    }

    pub fn release_savepoint(&mut self, name: &str) -> Result<(), AxionError> {
        let engine = self.engine.as_mut().ok_or(AxionError::Closed)?;
        engine_release_savepoint(engine, name).map_err(AxionError::from)
    }

    pub fn in_transaction(&self) -> bool {
        match self.engine.as_ref() {
            Some(Engine::Disk(engine)) => engine.in_transaction(),
            Some(Engine::Memory(engine)) => engine.in_transaction(),
            #[cfg(feature = "hybrid")]
            Some(Engine::HybridDisk(table)) => table.engine().in_transaction(),
            #[cfg(feature = "hybrid")]
            Some(Engine::HybridMemory(table)) => table.engine().in_transaction(),
            None => false,
        }
    }

    /// Flushes the active engine (owned env checkpoint) and, for graph-enabled
    /// disk handles, checkpoints the durable graph WAL into `graph.snap` and
    /// compacts the WAL (pending direct `graph_mut` edits remain staged until
    /// `save_graph`).
    pub fn checkpoint(&mut self) -> Result<CheckpointStats, AxionError> {
        let stats = {
            let engine = self.engine.as_mut().ok_or(AxionError::Closed)?;
            match engine {
                Engine::Disk(e) => e.checkpoint_owned().map_err(AxionError::from)?,
                Engine::Memory(e) => e.checkpoint_owned().map_err(AxionError::from)?,
                #[cfg(feature = "hybrid")]
                Engine::HybridDisk(e) => e
                    .engine_mut()
                    .checkpoint_owned()
                    .map_err(AxionError::from)?,
                #[cfg(feature = "hybrid")]
                Engine::HybridMemory(e) => e
                    .engine_mut()
                    .checkpoint_owned()
                    .map_err(AxionError::from)?,
            }
        };
        #[cfg(feature = "graph")]
        if self.profile.capabilities().contains(CapabilityId::Graph)
            && !self.graph.has_pending_wal()
        {
            if let Some(path) = self.path.clone() {
                let before = self.graph.clone();
                if let Err(err) = graph_api::checkpoint_graph_sidecar_pub(&path, &mut self.graph) {
                    self.graph = before;
                    return Err(err);
                }
            }
        }
        Ok(stats)
    }

    /// Drops and reopens the on-disk engine, verifying that committed data
    /// survives a close/open cycle. In-memory handles cannot be reopened.
    pub fn reopen(&mut self) -> Result<(), AxionError> {
        let Some(path) = self.path.clone() else {
            return Err(AxionError::MemoryBackendNotReopenable);
        };
        let old = self.engine.take();
        drop(old);
        let env = OsEnv::new(path.clone())?;
        let engine = TableEngine::open_owned(env, ENGINE_PREFIX)?;
        #[cfg(feature = "hybrid")]
        let engine = if self.profile.capabilities().contains(CapabilityId::Hybrid) {
            Engine::HybridDisk(axion_hybrid::HybridTable::from_engine(
                engine,
                ENGINE_PREFIX,
                "",
                axion_hybrid::RefreshPolicy::manual(),
            )?)
        } else {
            Engine::Disk(engine)
        };
        #[cfg(not(feature = "hybrid"))]
        let engine = Engine::Disk(engine);
        #[cfg(feature = "graph")]
        let graph = if self.profile.capabilities().contains(CapabilityId::Graph) {
            graph_api::load_graph_sidecar(&path)?
        } else {
            axion_graph::Graph::new()
        };
        #[cfg(feature = "compiler")]
        let advisor_state = advisor_api::load_state(&path)?;
        self.engine = Some(engine);
        #[cfg(feature = "graph")]
        {
            self.graph = graph;
        }
        #[cfg(feature = "compiler")]
        {
            self.advisor_state = advisor_state;
        }
        Ok(())
    }

    pub fn is_memory(&self) -> bool {
        #[cfg(feature = "hybrid")]
        {
            matches!(
                self.engine.as_ref(),
                Some(Engine::Memory(_)) | Some(Engine::HybridMemory(_))
            )
        }
        #[cfg(not(feature = "hybrid"))]
        {
            matches!(self.engine.as_ref(), Some(Engine::Memory(_)))
        }
    }

    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Consumes the facade handle and returns the owned disk-backed engine so
    /// network frontends (`PgServer`, `SqlHttpServer`) can share it. In-memory
    /// simulation handles cannot be served and return `MemoryBackendNotShareable`.
    pub fn into_engine(self) -> Result<TableEngine<OsEnv>, AxionError> {
        match self.engine {
            Some(Engine::Disk(engine)) => Ok(engine),
            Some(Engine::Memory(_)) => Err(AxionError::MemoryBackendNotShareable),
            #[cfg(feature = "hybrid")]
            Some(Engine::HybridDisk(table)) => Ok(table.into_engine()),
            #[cfg(feature = "hybrid")]
            Some(Engine::HybridMemory(_)) => Err(AxionError::MemoryBackendNotShareable),
            None => Err(AxionError::Closed),
        }
    }

    /// Consumes the facade handle and starts the unified server surface for the
    /// effective profile (this handle's profile unless `config.profile` overrides it).
    #[cfg(any(feature = "server", feature = "sql-http", feature = "sync"))]
    pub fn serve(self, config: ServeConfig) -> Result<AxionServer, AxionError> {
        AxionServer::from_axion(self, config)
    }
}

macro_rules! engine_method {
    ($engine:expr, $method:ident($($arg:expr),*)) => {
        match $engine {
            Engine::Disk(e) => e.$method($($arg),*),
            Engine::Memory(e) => e.$method($($arg),*),
            #[cfg(feature = "hybrid")]
            Engine::HybridDisk(e) => e.engine_mut().$method($($arg),*),
            #[cfg(feature = "hybrid")]
            Engine::HybridMemory(e) => e.engine_mut().$method($($arg),*),
        }
    };
}

fn engine_execute(
    engine: &mut Engine,
    sql: &str,
) -> Result<Vec<QueryResult>, axion_schema::SchemaError> {
    engine_method!(engine, execute_sql(sql))
}

fn engine_list_tables(engine: &Engine) -> Result<Vec<String>, axion_schema::SchemaError> {
    match engine {
        Engine::Disk(e) => e.list_tables(),
        Engine::Memory(e) => e.list_tables(),
        #[cfg(feature = "hybrid")]
        Engine::HybridDisk(e) => e.engine().list_tables(),
        #[cfg(feature = "hybrid")]
        Engine::HybridMemory(e) => e.engine().list_tables(),
    }
}

fn engine_get_table(
    engine: &Engine,
    table: &str,
) -> Result<TableSchema, axion_schema::SchemaError> {
    match engine {
        Engine::Disk(e) => e.get_table(table),
        Engine::Memory(e) => e.get_table(table),
        #[cfg(feature = "hybrid")]
        Engine::HybridDisk(e) => e.engine().get_table(table),
        #[cfg(feature = "hybrid")]
        Engine::HybridMemory(e) => e.engine().get_table(table),
    }
}

fn engine_begin(
    engine: &mut Engine,
    isolation: Option<IsolationLevel>,
) -> Result<(), axion_schema::SchemaError> {
    match isolation {
        Some(level) => match engine {
            Engine::Disk(e) => e.begin_transaction_with_isolation(level),
            Engine::Memory(e) => e.begin_transaction_with_isolation(level),
            #[cfg(feature = "hybrid")]
            Engine::HybridDisk(e) => e.engine_mut().begin_transaction_with_isolation(level),
            #[cfg(feature = "hybrid")]
            Engine::HybridMemory(e) => e.engine_mut().begin_transaction_with_isolation(level),
        },
        None => match engine {
            Engine::Disk(e) => e.begin_transaction(),
            Engine::Memory(e) => e.begin_transaction(),
            #[cfg(feature = "hybrid")]
            Engine::HybridDisk(e) => e.engine_mut().begin_transaction(),
            #[cfg(feature = "hybrid")]
            Engine::HybridMemory(e) => e.engine_mut().begin_transaction(),
        },
    }
}

fn engine_commit(engine: &mut Engine) -> Result<(), axion_schema::SchemaError> {
    engine_method!(engine, commit_transaction())
}

fn engine_rollback(engine: &mut Engine) -> Result<(), axion_schema::SchemaError> {
    engine_method!(engine, rollback_transaction())
}

fn engine_savepoint(engine: &mut Engine, name: &str) -> Result<(), axion_schema::SchemaError> {
    engine_method!(engine, savepoint(name))
}

fn engine_rollback_to_savepoint(
    engine: &mut Engine,
    name: &str,
) -> Result<(), axion_schema::SchemaError> {
    engine_method!(engine, rollback_to_savepoint(name))
}

fn engine_release_savepoint(
    engine: &mut Engine,
    name: &str,
) -> Result<(), axion_schema::SchemaError> {
    engine_method!(engine, release_savepoint(name))
}

fn validate_manifest_for_profile(
    profile: &Profile,
    manifest: &AxionManifest,
) -> Result<(), AxionError> {
    manifest.validate()?;
    profile.capabilities().validate_manifest(manifest)
}

#[cfg(feature = "compiler")]
fn manifest_open_profile(manifest: &AxionManifest) -> &'static str {
    #[cfg(feature = "hybrid")]
    if manifest.capabilities.contains("hybrid") {
        return "hybrid";
    }
    let _ = manifest;
    "embedded"
}
