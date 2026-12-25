//! Unified local server surface over the facade's owned `TableEngine<OsEnv>`.
//!
//! [`AxionServer`] binds the requested frontends synchronously (so endpoint
//! addresses are immediately known and bind errors fail closed), then serves
//! PGWire (`server` feature) and optionally SQL HTTP (`sql-http` feature) over
//! the same shared engine mutex. A single shutdown flag stops every listener.

use std::net::SocketAddr;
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

use crate::error::AxionError;
use crate::profile::{CapabilityId, Profile};
use crate::Axion;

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

    if (wants_pg || wants_admin) && !caps.contains(CapabilityId::Server) {
        return Err(AxionError::CapabilityNotEnabled("server".to_string()));
    }
    #[cfg(feature = "sql-http")]
    if wants_sql_http && !caps.contains(CapabilityId::SqlHttp) {
        return Err(AxionError::CapabilityNotEnabled("sql-http".to_string()));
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
    if !wants_pg && !wants_sql_http && !wants_admin {
        return Err(AxionError::ServerConfig(
            "no server endpoints configured (set pg_addr and/or sql_http_addr)".to_string(),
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

        #[cfg(feature = "server")]
        let mut pg_server: Option<Arc<PgServer<OsEnv>>> = None;
        #[cfg(feature = "server")]
        let mut pg_addr: Option<SocketAddr> = None;
        #[cfg(feature = "server")]
        if let Some(addr) = &config.pg_addr {
            let server = Arc::new(
                PgServer::bind_with_config(addr, Arc::clone(&engine), config.pg.clone())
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
            let server = SqlHttpServer::bind_shared_with_shutdown(
                addr,
                Arc::clone(&engine),
                config.sql_http.clone(),
                Arc::clone(&shutdown),
            )
            .map_err(io_err)?;
            sql_http_addr = Some(server.local_addr());
            sql_http_server = Some(server);
        }

        #[cfg(feature = "server")]
        let mut pg_thread: Option<JoinHandle<std::io::Result<()>>> = None;
        #[cfg(feature = "server")]
        if let Some(server) = &pg_server {
            let run = Arc::clone(server);
            let flag = Arc::clone(&shutdown);
            let handle = thread::Builder::new()
                .name("axion-server-pgwire".to_string())
                .spawn(move || run.serve_with_shutdown(flag))
                .map_err(io_err)?;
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
                    drop(sql_http_server.take());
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
            stopped: false,
        })
    }

    /// Consumes a facade handle, validates/serves its profile over the same
    /// engine, and keeps committed data visible to both frontends.
    pub fn from_axion(db: Axion, mut config: ServeConfig) -> Result<Self, AxionError> {
        if config.profile.is_none() {
            config.profile = Some(db.profile().source().to_string());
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

    #[cfg(feature = "server")]
    pub fn admin_addr(&self) -> Option<SocketAddr> {
        self.admin_addr
    }

    #[cfg(not(feature = "server"))]
    pub fn admin_addr(&self) -> Option<SocketAddr> {
        None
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
            .field("admin_addr", &self.admin_addr())
            .field("ready", &self.is_ready())
            .finish()
    }
}

impl Drop for AxionServer {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}
