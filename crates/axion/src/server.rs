//! Unified local server surface over the facade's owned `TableEngine<OsEnv>`.
//!
//! [`AxionServer`] binds the requested frontends synchronously (so endpoint
//! addresses are immediately known and bind errors fail closed), then serves
//! PGWire (`server` feature) and optionally SQL HTTP (`sql-http` feature) over
//! the same shared engine mutex. A single shutdown flag stops every listener.

use std::net::SocketAddr;
#[cfg(feature = "sync")]
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
#[cfg(feature = "server")]
use std::thread::{self, JoinHandle};

use axion_hal::OsEnv;
use axion_schema::TableEngine;

#[cfg(feature = "server")]
use axion_pgwire::{AdminHttpServer, PgServer, PgServerConfig};
#[cfg(feature = "sql-http")]
use axion_sql_http::{SqlHttpConfig, SqlHttpServer};
#[cfg(feature = "sync")]
use axion_sync_server::{SyncServer, SyncServerConfig};
#[cfg(feature = "analytics")]
use crate::analytics::{AnalyticsHttpConfig, AnalyticsHttpServer};

#[cfg(feature = "graph")]
use crate::graph_api::{GraphSidecar, GraphSqlService, OsGraphSidecar};

use crate::error::AxionError;
use crate::profile::{CapabilityId, Profile};
use crate::Axion;

#[cfg(feature = "hybrid")]
use crate::hybrid_api::{HybridRouteStats, HybridServerRouter};

fn io_err(err: std::io::Error) -> AxionError {
    AxionError::Server(err.to_string())
}

/// Configuration for [`AxionServer`].
///
/// `profile` defaults to `server` for standalone [`AxionServer::from_engine`]
/// callers and to the facade handle's profile for [`AxionServer::from_axion`].
/// The default `pg_addr` preserves the local PGWire default; set it to `None`
/// (or use [`ServeConfig::without_pg`]) for a SQL-HTTP-only profile.
pub struct ServeConfig {
    pub profile: Option<String>,
    pub pg_addr: Option<String>,
    #[cfg(feature = "sql-http")]
    pub sql_http_addr: Option<String>,
    pub admin_addr: Option<String>,
    #[cfg(feature = "server")]
    pub pg: PgServerConfig,
    #[cfg(feature = "sql-http")]
    pub sql_http: SqlHttpConfig,
    /// Optional read-only analytics HTTP listener (requires profile `analytics`).
    #[cfg(feature = "analytics")]
    pub analytics_addr: Option<String>,
    /// Optional bearer token for analytics endpoints (GET /health stays public).
    #[cfg(feature = "analytics")]
    pub analytics_auth_token: Option<String>,
    #[cfg(feature = "analytics")]
    pub analytics: AnalyticsHttpConfig,
    /// Optional local-first sync authority HTTP/WS/SSE listener (`sync` feature).
    #[cfg(feature = "sync")]
    pub sync_addr: Option<String>,
    /// Sync authority `RowStore` data dir; defaults to `<data_dir>/sync` for
    /// `Axion::serve` and is required for `AxionServer::from_engine`.
    #[cfg(feature = "sync")]
    pub sync_data_dir: Option<PathBuf>,
    /// Static example root for the sync server; defaults to `sync_data_dir`.
    #[cfg(feature = "sync")]
    pub sync_static_root: Option<PathBuf>,
    /// Optional bearer token for sync endpoints (GET /health stays public).
    #[cfg(feature = "sync")]
    pub sync_auth_token: Option<String>,
    /// Optional sync TLS certificate/key files (TLS-only when configured).
    #[cfg(feature = "sync")]
    pub sync_tls_cert: Option<PathBuf>,
    #[cfg(feature = "sync")]
    pub sync_tls_key: Option<PathBuf>,
    /// Optional client CA for sync mTLS verification.
    #[cfg(feature = "sync")]
    pub sync_tls_ca: Option<PathBuf>,
    /// Require verified sync client certificates (requires `sync_tls_ca`).
    #[cfg(feature = "sync")]
    pub sync_tls_require_client_auth: bool,
    /// Optional at-rest encryption key for the sync authority/search store.
    #[cfg(feature = "sync")]
    pub sync_data_key: Option<[u8; 32]>,
    /// Failed sync bearer-auth attempts before lockout (`0` disables).
    #[cfg(feature = "sync")]
    pub sync_auth_max_failures: usize,
    #[cfg(feature = "sync")]
    pub sync_auth_failure_window_secs: u64,
    #[cfg(feature = "sync")]
    pub sync_auth_lockout_secs: u64,
    /// Optional shared graph SQL backend (`graph` feature). `Axion::serve` builds
    /// this automatically from the handle's loaded `graph.snap` sidecar.
    #[cfg(feature = "graph")]
    pub graph: Option<Arc<GraphSqlService>>,
}

impl Default for ServeConfig {
    fn default() -> Self {
        Self {
            profile: None,
            pg_addr: Some("127.0.0.1:5432".to_string()),
            #[cfg(feature = "sql-http")]
            sql_http_addr: None,
            admin_addr: None,
            #[cfg(feature = "server")]
            pg: PgServerConfig::default(),
            #[cfg(feature = "sql-http")]
            sql_http: SqlHttpConfig::default(),
            #[cfg(feature = "analytics")]
            analytics_addr: None,
            #[cfg(feature = "analytics")]
            analytics_auth_token: None,
            #[cfg(feature = "analytics")]
            analytics: AnalyticsHttpConfig::default(),
            #[cfg(feature = "sync")]
            sync_addr: None,
            #[cfg(feature = "sync")]
            sync_data_dir: None,
            #[cfg(feature = "sync")]
            sync_static_root: None,
            #[cfg(feature = "sync")]
            sync_auth_token: None,
            #[cfg(feature = "sync")]
            sync_tls_cert: None,
            #[cfg(feature = "sync")]
            sync_tls_key: None,
            #[cfg(feature = "sync")]
            sync_tls_ca: None,
            #[cfg(feature = "sync")]
            sync_tls_require_client_auth: false,
            #[cfg(feature = "sync")]
            sync_data_key: None,
            #[cfg(feature = "sync")]
            sync_auth_max_failures: 10,
            #[cfg(feature = "sync")]
            sync_auth_failure_window_secs: 300,
            #[cfg(feature = "sync")]
            sync_auth_lockout_secs: 30,
            #[cfg(feature = "graph")]
            graph: None,
        }
    }
}

impl std::fmt::Debug for ServeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut out = f.debug_struct("ServeConfig");
        out.field("profile", &self.profile)
            .field("pg_addr", &self.pg_addr)
            .field("admin_addr", &self.admin_addr);
        #[cfg(feature = "sql-http")]
        out.field("sql_http_addr", &self.sql_http_addr)
            .field("sql_http", &self.sql_http);
        #[cfg(feature = "server")]
        out.field("pg", &self.pg);
        #[cfg(feature = "analytics")]
        out.field("analytics_addr", &self.analytics_addr)
            .field("analytics_auth_configured", &self.analytics_auth_token.is_some());
        #[cfg(feature = "sync")]
        out.field("sync_addr", &self.sync_addr)
            .field("sync_data_dir", &self.sync_data_dir)
            .field("sync_static_root", &self.sync_static_root)
            .field("sync_auth_configured", &self.sync_auth_token.is_some())
            .field("sync_tls_configured", &self.sync_tls_cert.is_some())
            .field("sync_mtls_ca_configured", &self.sync_tls_ca.is_some())
            .field(
                "sync_mtls_required",
                &self.sync_tls_require_client_auth,
            )
            .field("sync_data_key_configured", &self.sync_data_key.is_some())
            .field("sync_auth_max_failures", &self.sync_auth_max_failures)
            .field(
                "sync_auth_failure_window_secs",
                &self.sync_auth_failure_window_secs,
            )
            .field("sync_auth_lockout_secs", &self.sync_auth_lockout_secs);
        #[cfg(feature = "graph")]
        out.field("graph_enabled", &self.graph.is_some());
        out.finish_non_exhaustive()
    }
}

impl ServeConfig {
    pub fn with_profile(mut self, profile: impl Into<String>) -> Self {
        self.profile = Some(profile.into());
        self
    }

    pub fn with_pg_addr(mut self, addr: impl Into<String>) -> Self {
        self.pg_addr = Some(addr.into());
        self
    }

    pub fn without_pg(mut self) -> Self {
        self.pg_addr = None;
        self
    }

    #[cfg(feature = "sql-http")]
    pub fn with_sql_http_addr(mut self, addr: impl Into<String>) -> Self {
        self.sql_http_addr = Some(addr.into());
        self
    }

    pub fn with_admin_addr(mut self, addr: impl Into<String>) -> Self {
        self.admin_addr = Some(addr.into());
        self
    }

    #[cfg(feature = "analytics")]
    pub fn with_analytics_addr(mut self, addr: impl Into<String>) -> Self {
        self.analytics_addr = Some(addr.into());
        self
    }

    #[cfg(feature = "analytics")]
    pub fn with_analytics_auth_token(mut self, token: impl Into<String>) -> Self {
        self.analytics_auth_token = Some(token.into());
        self
    }

    #[cfg(feature = "sync")]
    pub fn with_sync_addr(mut self, addr: impl Into<String>) -> Self {
        self.sync_addr = Some(addr.into());
        self
    }

    #[cfg(feature = "sync")]
    pub fn with_sync_data_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.sync_data_dir = Some(dir.into());
        self
    }

    #[cfg(feature = "sync")]
    pub fn with_sync_static_root(mut self, dir: impl Into<PathBuf>) -> Self {
        self.sync_static_root = Some(dir.into());
        self
    }

    #[cfg(feature = "sync")]
    pub fn with_sync_auth_token(mut self, token: impl Into<String>) -> Self {
        self.sync_auth_token = Some(token.into());
        self
    }

    #[cfg(feature = "sync")]
    pub fn with_sync_tls(
        mut self,
        cert: impl Into<PathBuf>,
        key: impl Into<PathBuf>,
    ) -> Self {
        self.sync_tls_cert = Some(cert.into());
        self.sync_tls_key = Some(key.into());
        self
    }

    #[cfg(feature = "sync")]
    pub fn with_sync_data_key(mut self, key: [u8; 32]) -> Self {
        self.sync_data_key = Some(key);
        self
    }

    #[cfg(feature = "sync")]
    pub fn with_sync_tls_client_ca(mut self, ca: impl Into<PathBuf>, require: bool) -> Self {
        self.sync_tls_ca = Some(ca.into());
        self.sync_tls_require_client_auth = require;
        self
    }

    #[cfg(feature = "sync")]
    pub fn with_sync_auth_rate_limit(
        mut self,
        max_failures: usize,
        window_secs: u64,
        lockout_secs: u64,
    ) -> Self {
        self.sync_auth_max_failures = max_failures;
        self.sync_auth_failure_window_secs = window_secs;
        self.sync_auth_lockout_secs = lockout_secs;
        self
    }

    #[cfg(feature = "graph")]
    pub fn with_graph_service(mut self, graph: Arc<GraphSqlService>) -> Self {
        self.graph = Some(graph);
        self
    }
}

fn validate_endpoints(config: &ServeConfig) -> Result<Profile, AxionError> {
    let source = config.profile.as_deref().unwrap_or("server");
    let profile = Profile::parse_validated(source)?;
    let caps = profile.capabilities();

    let wants_pg = config.pg_addr.is_some();
    let wants_admin = config.admin_addr.is_some();
    #[cfg(feature = "sql-http")]
    let wants_sql_http = config.sql_http_addr.is_some();
    #[cfg(not(feature = "sql-http"))]
    let wants_sql_http = false;
    #[cfg(feature = "sync")]
    let wants_sync = config.sync_addr.is_some();
    #[cfg(not(feature = "sync"))]
    let wants_sync = false;
    #[cfg(feature = "analytics")]
    let wants_analytics = config.analytics_addr.is_some();
    #[cfg(not(feature = "analytics"))]
    let wants_analytics = false;

    if (wants_pg || wants_admin) && !caps.contains(CapabilityId::Server) {
        return Err(AxionError::CapabilityNotEnabled("server".to_string()));
    }
    #[cfg(feature = "graph")]
    if caps.contains(CapabilityId::Graph)
        && (wants_pg || wants_admin || wants_sql_http)
        && config.graph.is_none()
    {
        return Err(AxionError::ServerConfig(
            "profile enables `graph` but no graph backend was configured (use Axion::serve or ServeConfig::with_graph_service)".to_string(),
        ));
    }
    #[cfg(feature = "sql-http")]
    if wants_sql_http && !caps.contains(CapabilityId::SqlHttp) {
        return Err(AxionError::CapabilityNotEnabled("sql-http".to_string()));
    }
    #[cfg(feature = "sync")]
    if wants_sync && !caps.contains(CapabilityId::Sync) {
        return Err(AxionError::CapabilityNotEnabled("sync".to_string()));
    }
    #[cfg(feature = "analytics")]
    if wants_analytics && !caps.contains(CapabilityId::Analytics) {
        return Err(AxionError::CapabilityNotEnabled("analytics".to_string()));
    }
    #[cfg(feature = "analytics")]
    if !wants_analytics
        && (config.analytics_auth_token.is_some()
            || config.analytics != AnalyticsHttpConfig::default())
    {
        return Err(AxionError::ServerConfig(
            "analytics_* options require analytics_addr".to_string(),
        ));
    }
    #[cfg(feature = "analytics")]
    if wants_analytics {
        for token in [config.analytics_auth_token.as_deref(), config.analytics.auth_token.as_deref()]
            .into_iter()
            .flatten()
        {
            if token.is_empty() {
                return Err(AxionError::ServerConfig(
                    "analytics auth token must not be empty".to_string(),
                ));
            }
        }
        let addr = config.analytics_addr.as_deref().unwrap_or("");
        let host = addr.rsplit_once(':').map(|(h, _)| h).unwrap_or(addr);
        let host = host.trim_matches(['[', ']']);
        let loopback = host.eq_ignore_ascii_case("localhost")
            || host
                .parse::<std::net::IpAddr>()
                .map(|ip| ip.is_loopback())
                .unwrap_or(false);
        if !loopback && config.analytics_auth_token.is_none() {
            return Err(AxionError::ServerConfig(format!(
                "refusing non-loopback analytics_addr {addr} without analytics_auth_token (analytics HTTP has no TLS)"
            )));
        }
    }
    #[cfg(feature = "analytics")]
    if !wants_analytics && config.analytics.auth_token.is_some() {
        return Err(AxionError::ServerConfig(
            "analytics auth token must be set via analytics_auth_token for ServeConfig".to_string(),
        ));
    }
    #[cfg(feature = "sync")]
    if !wants_sync
        && (config.sync_data_dir.is_some()
            || config.sync_static_root.is_some()
            || config.sync_auth_token.is_some()
            || config.sync_tls_cert.is_some()
            || config.sync_tls_key.is_some()
            || config.sync_tls_ca.is_some()
            || config.sync_tls_require_client_auth
            || config.sync_data_key.is_some()
            || config.sync_auth_max_failures != 10
            || config.sync_auth_failure_window_secs != 300
            || config.sync_auth_lockout_secs != 30)
    {
        return Err(AxionError::ServerConfig(
            "sync_* options require sync_addr".to_string(),
        ));
    }
    #[cfg(feature = "sync")]
    if wants_sync {
        if let Some(token) = &config.sync_auth_token {
            if token.is_empty() {
                return Err(AxionError::ServerConfig(
                    "sync_auth_token must not be empty".to_string(),
                ));
            }
        }
        if config.sync_tls_cert.is_some() != config.sync_tls_key.is_some() {
            return Err(AxionError::ServerConfig(
                "sync_tls_cert and sync_tls_key must be configured together".to_string(),
            ));
        }
        if (config.sync_tls_ca.is_some() || config.sync_tls_require_client_auth)
            && config.sync_tls_cert.is_none()
        {
            return Err(AxionError::ServerConfig(
                "sync_tls_ca/sync_tls_require_client_auth require sync_tls_cert and sync_tls_key"
                    .to_string(),
            ));
        }
        if config.sync_tls_require_client_auth && config.sync_tls_ca.is_none() {
            return Err(AxionError::ServerConfig(
                "sync_tls_require_client_auth requires sync_tls_ca".to_string(),
            ));
        }
        if config.sync_auth_max_failures > 0
            && (config.sync_auth_failure_window_secs == 0 || config.sync_auth_lockout_secs == 0)
        {
            return Err(AxionError::ServerConfig(
                "sync_auth_failure_window_secs and sync_auth_lockout_secs must be > 0"
                    .to_string(),
            ));
        }
    }
    if wants_admin && config.pg_addr.is_none() {
        return Err(AxionError::ServerConfig(
            "admin_addr requires pg_addr (admin HTTP is served through PGWire)".to_string(),
        ));
    }
    #[cfg(not(feature = "server"))]
    if wants_pg || wants_admin {
        return Err(AxionError::UnsupportedCapability {
            capability: "server".to_string(),
            feature_gate: Some("server"),
        });
    }
    if !wants_pg && !wants_sql_http && !wants_admin && !wants_sync && !wants_analytics {
        return Err(AxionError::ServerConfig(
            "no server endpoints configured (set pg_addr, sql_http_addr, analytics_addr, and/or sync_addr)"
                .to_string(),
        ));
    }
    Ok(profile)
}

/// Running unified server handle. Listeners are bound before construction
/// succeeds; call [`stop`](Self::stop) (or drop) for graceful shutdown/flush.
pub struct AxionServer {
    shutdown: Arc<AtomicBool>,
    profile: Profile,
    engine: Arc<Mutex<TableEngine<OsEnv>>>,
    #[cfg(feature = "server")]
    pg: Option<Arc<PgServer<OsEnv>>>,
    #[cfg(feature = "server")]
    pg_thread: Option<JoinHandle<std::io::Result<()>>>,
    #[cfg(feature = "server")]
    pg_addr: Option<SocketAddr>,
    #[cfg(feature = "server")]
    _admin: Option<AdminHttpServer>,
    #[cfg(feature = "server")]
    admin_addr: Option<SocketAddr>,
    #[cfg(feature = "sql-http")]
    sql_http: Option<SqlHttpServer>,
    #[cfg(feature = "sql-http")]
    sql_http_addr: Option<SocketAddr>,
    #[cfg(feature = "analytics")]
    analytics: Option<AnalyticsHttpServer>,
    #[cfg(feature = "analytics")]
    analytics_addr: Option<SocketAddr>,
    #[cfg(feature = "sync")]
    sync: Option<SyncServer>,
    #[cfg(feature = "sync")]
    sync_addr: Option<SocketAddr>,
    #[cfg(feature = "hybrid")]
    hybrid: Option<Arc<HybridServerRouter<OsEnv>>>,
    stopped: bool,
}

impl AxionServer {
    /// Starts serving the profile over an existing shared disk engine.
    pub fn from_engine(
        engine: Arc<Mutex<TableEngine<OsEnv>>>,
        config: ServeConfig,
    ) -> Result<Self, AxionError> {
        let profile = validate_endpoints(&config)?;
        let shutdown = Arc::new(AtomicBool::new(false));
        #[cfg(feature = "hybrid")]
        let hybrid: Option<Arc<HybridServerRouter<OsEnv>>> = if profile
            .capabilities()
            .contains(CapabilityId::Hybrid)
        {
            Some(Arc::new(HybridServerRouter::placeholder(
                crate::ENGINE_PREFIX,
                axion_hybrid::RefreshPolicy::manual(),
            )?))
        } else {
            None
        };

        #[cfg(feature = "server")]
        let mut pg_server: Option<Arc<PgServer<OsEnv>>> = None;
        #[cfg(feature = "server")]
        let mut pg_addr: Option<SocketAddr> = None;
        #[cfg(feature = "server")]
        if let Some(addr) = &config.pg_addr {
            let mut pg_config = config.pg.clone();
            #[cfg(feature = "graph")]
            if let Some(graph) = config
                .graph
                .as_ref()
                .filter(|_| profile.capabilities().contains(CapabilityId::Graph))
            {
                pg_config.graph_hook = Some(
                    Arc::clone(graph) as Arc<dyn axion_pgwire::GraphSqlHook>
                );
            }
            #[cfg(feature = "hybrid")]
            let router: Option<Arc<dyn axion_pgwire::SqlRoutingHook<OsEnv>>> = hybrid
                .as_ref()
                .map(|r| Arc::clone(r) as Arc<dyn axion_pgwire::SqlRoutingHook<OsEnv>>);
            #[cfg(not(feature = "hybrid"))]
            let router: Option<Arc<dyn axion_pgwire::SqlRoutingHook<OsEnv>>> = None;
            let server = Arc::new(
                PgServer::bind_with_config_and_router(
                    addr,
                    Arc::clone(&engine),
                    pg_config,
                    router,
                )
                .map_err(io_err)?,
            );
            pg_addr = Some(server.local_addr().map_err(io_err)?);
            pg_server = Some(server);
        }

        #[cfg(feature = "sql-http")]
        let mut sql_http_server: Option<SqlHttpServer> = None;
        #[cfg(feature = "sql-http")]
        let mut sql_http_addr: Option<SocketAddr> = None;
        #[cfg(feature = "sql-http")]
        if let Some(addr) = &config.sql_http_addr {
            #[allow(unused_mut)]
            let mut http_config = config.sql_http.clone();
            #[cfg(feature = "graph")]
            if let Some(graph) = config
                .graph
                .as_ref()
                .filter(|_| profile.capabilities().contains(CapabilityId::Graph))
            {
                http_config.graph_hook = Some(
                    Arc::clone(graph) as Arc<dyn axion_sql_http::GraphSqlHook>
                );
            }
            #[cfg(feature = "hybrid")]
            let router: Option<Arc<dyn axion_sql_http::SqlHttpRoutingHook<OsEnv>>> = hybrid
                .as_ref()
                .map(|r| Arc::clone(r) as Arc<dyn axion_sql_http::SqlHttpRoutingHook<OsEnv>>);
            #[cfg(not(feature = "hybrid"))]
            let router: Option<Arc<dyn axion_sql_http::SqlHttpRoutingHook<OsEnv>>> = None;
            let server = SqlHttpServer::bind_shared_with_shutdown_and_router(
                addr,
                Arc::clone(&engine),
                http_config,
                Arc::clone(&shutdown),
                router,
            )
            .map_err(io_err)?;
            sql_http_addr = Some(server.local_addr());
            sql_http_server = Some(server);
        }

        #[cfg(feature = "analytics")]
        let mut analytics_server: Option<AnalyticsHttpServer> = None;
        #[cfg(feature = "analytics")]
        let mut analytics_listener_addr: Option<SocketAddr> = None;
        #[cfg(feature = "analytics")]
        if let Some(addr) = &config.analytics_addr {
            let mut analytics_config = config.analytics.clone();
            if let Some(token) = &config.analytics_auth_token {
                analytics_config.auth_token = Some(token.clone());
            }
            #[cfg(feature = "hybrid")]
            let router: Option<Arc<dyn crate::analytics::AnalyticsSqlRouter<OsEnv>>> = hybrid
                .as_ref()
                .map(|r| Arc::clone(r) as Arc<dyn crate::analytics::AnalyticsSqlRouter<OsEnv>>);
            #[cfg(not(feature = "hybrid"))]
            let router: Option<Arc<dyn crate::analytics::AnalyticsSqlRouter<OsEnv>>> = None;
            match AnalyticsHttpServer::bind_shared_with_shutdown(
                addr,
                Arc::clone(&engine),
                router,
                analytics_config,
                Arc::clone(&shutdown),
            ) {
                Ok(server) => {
                    analytics_listener_addr = Some(server.local_addr());
                    analytics_server = Some(server);
                }
                Err(err) => {
                    shutdown.store(true, Ordering::SeqCst);
                    #[cfg(feature = "sql-http")]
                    if let Some(http) = sql_http_server.take() {
                        http.shutdown();
                    }
                    return Err(io_err(err));
                }
            }
        }

        #[cfg(feature = "sync")]
        let mut sync_server: Option<SyncServer> = None;
        #[cfg(feature = "sync")]
        let mut sync_addr: Option<SocketAddr> = None;
        #[cfg(feature = "sync")]
        if let Some(addr) = &config.sync_addr {
            let Some(data_dir) = config.sync_data_dir.clone() else {
                return Err(AxionError::ServerConfig(
                    "sync_addr requires sync_data_dir for AxionServer::from_engine (Axion::serve defaults to <data_dir>/sync)"
                        .to_string(),
                ));
            };
            let static_root = config
                .sync_static_root
                .clone()
                .unwrap_or_else(|| data_dir.clone());
            let tls = match (&config.sync_tls_cert, &config.sync_tls_key) {
                (Some(cert), Some(key)) => Some(
                    axion_sync_server::SyncTls::from_files_with_client_auth(
                        cert,
                        key,
                        config.sync_tls_ca.as_deref(),
                        config.sync_tls_require_client_auth,
                    )
                    .map_err(io_err)?,
                ),
                (None, None) => None,
                _ => {
                    return Err(AxionError::ServerConfig(
                        "sync_tls_cert and sync_tls_key must be configured together".to_string(),
                    ))
                }
            };
            let addr_host = addr.split(':').next().unwrap_or("");
            let loopback = addr_host.eq_ignore_ascii_case("localhost")
                || addr_host
                    .parse::<std::net::IpAddr>()
                    .map(|ip| ip.is_loopback())
                    .unwrap_or(false);
            if !loopback && config.sync_auth_token.is_none() && tls.is_none() {
                return Err(AxionError::ServerConfig(format!(
                    "refusing non-loopback sync_addr {addr} without sync_auth_token or sync TLS"
                )));
            }
            let mirror = Arc::new(axion_sync_server::bridge::SqlSyncMirror::new(
                Arc::clone(&engine),
                None,
                false,
            ));
            let sync_config = SyncServerConfig {
                addr: addr.clone(),
                data_dir,
                static_root,
                auth_token: config.sync_auth_token.clone(),
                tls,
                data_key: config.sync_data_key,
                data_algorithm: axion_sync_server::CryptoAlgorithm::XChaCha20Poly1305,
                mirror: Some(mirror),
                auth_max_failures: config.sync_auth_max_failures,
                auth_failure_window_secs: config.sync_auth_failure_window_secs,
                auth_lockout_secs: config.sync_auth_lockout_secs,
            };
            match SyncServer::bind_shared(sync_config, Arc::clone(&shutdown)) {
                Ok(server) => {
                    sync_addr = Some(server.local_addr());
                    sync_server = Some(server);
                }
                Err(err) => {
                    shutdown.store(true, Ordering::SeqCst);
                    #[cfg(feature = "sql-http")]
                    if let Some(http) = sql_http_server.take() {
                        http.shutdown();
                    }
                    return Err(io_err(err));
                }
            }
        }

        #[cfg(feature = "server")]
        let mut pg_thread: Option<JoinHandle<std::io::Result<()>>> = None;
        #[cfg(feature = "server")]
        if let Some(server) = &pg_server {
            let run = Arc::clone(server);
            let flag = Arc::clone(&shutdown);
            let handle = match thread::Builder::new()
                .name("axion-server-pgwire".to_string())
                .spawn(move || run.serve_with_shutdown(flag))
            {
                Ok(handle) => handle,
                Err(err) => {
                    shutdown.store(true, Ordering::SeqCst);
                    #[cfg(feature = "sql-http")]
                    if let Some(http) = sql_http_server.take() {
                        http.shutdown();
                    }
                    #[cfg(feature = "sync")]
                    if let Some(mut sync) = sync_server.take() {
                        let _ = sync.stop();
                    }
                    return Err(io_err(err));
                }
            };
            pg_thread = Some(handle);
        }

        #[cfg(feature = "server")]
        let mut admin_server: Option<AdminHttpServer> = None;
        #[cfg(feature = "server")]
        let mut admin_addr: Option<SocketAddr> = None;
        #[cfg(feature = "server")]
        if let Some(addr) = &config.admin_addr {
            let Some(server) = &pg_server else {
                return Err(AxionError::ServerConfig(
                    "admin_addr requires pg_addr".to_string(),
                ));
            };
            match server.spawn_admin_http_server_with_shutdown(addr, Arc::clone(&shutdown)) {
                Ok(admin) => {
                    admin_addr = Some(admin.local_addr());
                    admin_server = Some(admin);
                }
                Err(err) => {
                    shutdown.store(true, Ordering::SeqCst);
                    #[cfg(feature = "sql-http")]
                    if let Some(http) = sql_http_server.take() {
                        http.shutdown();
                    }
                    #[cfg(feature = "sync")]
                    if let Some(mut sync) = sync_server.take() {
                        let _ = sync.stop();
                    }
                    if let Some(handle) = pg_thread.take() {
                        let _ = handle.join();
                    }
                    return Err(io_err(err));
                }
            }
        }

        Ok(Self {
            shutdown,
            profile,
            engine,
            #[cfg(feature = "server")]
            pg: pg_server,
            #[cfg(feature = "server")]
            pg_thread,
            #[cfg(feature = "server")]
            pg_addr,
            #[cfg(feature = "server")]
            _admin: admin_server,
            #[cfg(feature = "server")]
            admin_addr,
            #[cfg(feature = "sql-http")]
            sql_http: sql_http_server,
            #[cfg(feature = "sql-http")]
            sql_http_addr,
            #[cfg(feature = "analytics")]
            analytics: analytics_server,
            #[cfg(feature = "analytics")]
            analytics_addr: analytics_listener_addr,
            #[cfg(feature = "sync")]
            sync: sync_server,
            #[cfg(feature = "sync")]
            sync_addr,
            #[cfg(feature = "hybrid")]
            hybrid,
            stopped: false,
        })
    }

    /// Consumes a facade handle, validates/serves its profile over the same
    /// engine, and keeps committed data visible to both frontends.
    pub fn from_axion(#[allow(unused_mut)] mut db: Axion, mut config: ServeConfig) -> Result<Self, AxionError> {
        if config.profile.is_none() {
            config.profile = Some(db.profile().source().to_string());
        }
        #[cfg(feature = "graph")]
        if config.graph.is_none() && db.profile.capabilities().contains(CapabilityId::Graph) {
            let graph = std::mem::replace(&mut db.graph, axion_graph::Graph::new());
            let sidecar: Option<Arc<dyn GraphSidecar>> = db
                .path
                .as_ref()
                .map(|path| Arc::new(OsGraphSidecar::new(path.clone())) as Arc<dyn GraphSidecar>);
            config.graph = Some(Arc::new(GraphSqlService::new(graph, sidecar)));
        }
        #[cfg(feature = "sync")]
        if config.sync_addr.is_some() && config.sync_data_dir.is_none() {
            if let Some(path) = db.path() {
                config.sync_data_dir = Some(path.join("sync"));
            }
        }
        let engine = db.into_engine()?;
        Self::from_engine(Arc::new(Mutex::new(engine)), config)
    }

    pub fn profile(&self) -> &Profile {
        &self.profile
    }

    #[cfg(feature = "server")]
    pub fn pg_addr(&self) -> Option<SocketAddr> {
        self.pg_addr
    }

    #[cfg(not(feature = "server"))]
    pub fn pg_addr(&self) -> Option<SocketAddr> {
        None
    }

    #[cfg(feature = "sql-http")]
    pub fn sql_http_addr(&self) -> Option<SocketAddr> {
        self.sql_http_addr
    }

    #[cfg(not(feature = "sql-http"))]
    pub fn sql_http_addr(&self) -> Option<SocketAddr> {
        None
    }

    #[cfg(feature = "analytics")]
    pub fn analytics_addr(&self) -> Option<SocketAddr> {
        self.analytics_addr
    }

    #[cfg(not(feature = "analytics"))]
    pub fn analytics_addr(&self) -> Option<SocketAddr> {
        None
    }

    #[cfg(feature = "server")]
    pub fn admin_addr(&self) -> Option<SocketAddr> {
        self.admin_addr
    }

    #[cfg(not(feature = "server"))]
    pub fn admin_addr(&self) -> Option<SocketAddr> {
        None
    }

    #[cfg(feature = "sync")]
    pub fn sync_addr(&self) -> Option<SocketAddr> {
        self.sync_addr
    }

    #[cfg(not(feature = "sync"))]
    pub fn sync_addr(&self) -> Option<SocketAddr> {
        None
    }

    /// Route counters and last hybrid decision when the active profile includes
    /// `hybrid`; `None` otherwise.
    #[cfg(feature = "hybrid")]
    pub fn hybrid_route_stats(&self) -> Option<HybridRouteStats> {
        self.hybrid.as_ref().map(|r| r.route_stats())
    }

    /// Materializes the warm `.axcol` projection for `table` on the shared engine.
    #[cfg(feature = "hybrid")]
    pub fn refresh_hybrid(
        &self,
        table: &str,
    ) -> Result<axion_hybrid::ProjectionManifest, AxionError> {
        let router = self.hybrid.as_ref().ok_or_else(|| {
            AxionError::CapabilityNotEnabled("hybrid".to_string())
        })?;
        let mut engine = self
            .engine
            .lock()
            .map_err(|_| AxionError::Server("engine mutex poisoned".to_string()))?;
        router.refresh(&mut engine, table)
    }

    /// Refreshes the feature-gated cold lakehouse projection for `table`.
    #[cfg(all(feature = "hybrid", feature = "hybrid-lakehouse"))]
    pub fn refresh_hybrid_cold(
        &self,
        table: &str,
    ) -> Result<axion_hybrid::ColdManifest, AxionError> {
        let router = self.hybrid.as_ref().ok_or_else(|| {
            AxionError::CapabilityNotEnabled("hybrid".to_string())
        })?;
        let mut engine = self
            .engine
            .lock()
            .map_err(|_| AxionError::Server("engine mutex poisoned".to_string()))?;
        router.refresh_cold(&mut engine, table)
    }

    /// Maintenance counters and projection metrics for `table` on the shared engine.
    #[cfg(feature = "hybrid")]
    pub fn hybrid_stats(
        &self,
        table: &str,
    ) -> Result<axion_hybrid::HybridStats, AxionError> {
        let router = self.hybrid.as_ref().ok_or_else(|| {
            AxionError::CapabilityNotEnabled("hybrid".to_string())
        })?;
        let mut engine = self
            .engine
            .lock()
            .map_err(|_| AxionError::Server("engine mutex poisoned".to_string()))?;
        router.stats(&mut engine, table)
    }

    /// Sets the refresh policy on the shared hybrid router.
    #[cfg(feature = "hybrid")]
    pub fn set_hybrid_policy(
        &self,
        policy: axion_hybrid::RefreshPolicy,
    ) -> Result<(), AxionError> {
        let router = self.hybrid.as_ref().ok_or_else(|| {
            AxionError::CapabilityNotEnabled("hybrid".to_string())
        })?;
        router.set_policy(policy);
        Ok(())
    }

    /// Shared graceful-shutdown flag used by every listener.
    pub fn shutdown_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.shutdown)
    }

    /// Requests graceful shutdown without blocking; call [`stop`](Self::stop)
    /// to join the listeners and flush state.
    pub fn request_shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
    }

    /// True until shutdown has been requested/stopped; listeners are already bound.
    pub fn is_ready(&self) -> bool {
        !self.stopped && !self.shutdown.load(Ordering::SeqCst)
    }

    pub fn is_shutting_down(&self) -> bool {
        self.shutdown.load(Ordering::SeqCst)
    }

    /// Flushes PGWire operational state and checkpoints the shared engine.
    pub fn flush(&self) -> Result<(), AxionError> {
        #[cfg(feature = "server")]
        if let Some(pg) = &self.pg {
            pg.flush_ops_state().map_err(io_err)?;
        }
        let mut engine = self
            .engine
            .lock()
            .map_err(|_| AxionError::Server("engine mutex poisoned".to_string()))?;
        engine.checkpoint_owned().map_err(AxionError::from)?;
        Ok(())
    }

    /// Stops all listeners, joins the PGWire loop, flushes operational state,
    /// and checkpoints the engine. Idempotent.
    pub fn stop(&mut self) -> Result<(), AxionError> {
        if self.stopped {
            return Ok(());
        }
        self.shutdown.store(true, Ordering::SeqCst);
        #[cfg(feature = "sql-http")]
        if let Some(http) = self.sql_http.take() {
            http.shutdown();
            drop(http);
        }
        #[cfg(feature = "analytics")]
        if let Some(analytics) = self.analytics.take() {
            analytics.shutdown();
            drop(analytics);
        }
        #[cfg(feature = "sync")]
        if let Some(mut sync) = self.sync.take() {
            sync.stop().map_err(io_err)?;
        }
        #[cfg(feature = "server")]
        if let Some(handle) = self.pg_thread.take() {
            match handle.join() {
                Ok(Ok(())) => {}
                Ok(Err(err)) => return Err(io_err(err)),
                Err(_) => {
                    return Err(AxionError::Server(
                        "PGWire server thread panicked".to_string(),
                    ))
                }
            }
        }
        self.flush()?;
        #[cfg(feature = "server")]
        {
            self.pg = None;
        }
        self.stopped = true;
        Ok(())
    }
}

impl std::fmt::Debug for AxionServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AxionServer")
            .field("profile", &self.profile.source())
            .field("pg_addr", &self.pg_addr())
            .field("sql_http_addr", &self.sql_http_addr())
            .field("analytics_addr", &self.analytics_addr())
            .field("admin_addr", &self.admin_addr())
            .field("sync_addr", &self.sync_addr())
            .field("ready", &self.is_ready())
            .finish()
    }
}

impl Drop for AxionServer {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}
