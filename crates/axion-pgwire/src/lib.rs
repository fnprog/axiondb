//! TCP server wrapper exposing `axion-schema` over PostgreSQL Wire Protocol v3 (`axion-pgwire`).

pub mod audit;
pub mod auth;
pub mod protocol;

use std::io;
use std::net::{SocketAddr, TcpListener, ToSocketAddrs};
use std::sync::{Arc, Mutex};
use std::thread;

use axion_hal::Environment;
use axion_metrics::Metrics;

pub use audit::{AuditLog, AuditRecord};
use axion_schema::TableEngine;

pub use axion_metrics::{MetricKind, MetricSample, Metrics as StructuredMetrics};
pub use auth::{
    check_sql_permission, load_client_tls_config, load_tls_config, PgAuthConfig, PgRole,
    PgServerConfig, SCRAM_SHA_256,
};
pub use protocol::{
    serve_stream, serve_stream_with_config, PgClient, PgQueryOutput,
};
use protocol::{serve_stream_with_committer_config, GroupCommitter};

pub struct PgServer<E: Environment + Send + 'static> {
    listener: TcpListener,
    committer: GroupCommitter,
    metrics: Arc<Metrics>,
    audit: Arc<AuditLog>,
    config: PgServerConfig,
    _marker: std::marker::PhantomData<E>,
}

impl<E: Environment + Send + 'static> PgServer<E> {
    pub fn bind<A: ToSocketAddrs>(addr: A, engine: Arc<Mutex<TableEngine<E>>>) -> io::Result<Self>
    where
        E::File: Send,
    {
        Self::bind_with_config(addr, engine, PgServerConfig::default())
    }

    pub fn bind_with_config<A: ToSocketAddrs>(
        addr: A,
        engine: Arc<Mutex<TableEngine<E>>>,
        config: PgServerConfig,
    ) -> io::Result<Self>
    where
        E::File: Send,
    {
        let listener = TcpListener::bind(addr)?;
        let metrics = Arc::new(Metrics::new());
        let audit = Arc::new(AuditLog::new());
        let committer = GroupCommitter::spawn_with_metrics(engine, Arc::clone(&metrics));
        Ok(Self {
            listener,
            committer,
            metrics,
            audit,
            config,
            _marker: std::marker::PhantomData,
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Returns the structured metrics registry for this server.
    pub fn metrics(&self) -> Arc<Metrics> {
        Arc::clone(&self.metrics)
    }

    /// Returns the server-wide audit trail.
    pub fn audit_log(&self) -> Arc<AuditLog> {
        Arc::clone(&self.audit)
    }

    /// Accepts and handles a single client connection synchronously on the calling thread.
    pub fn accept_one(&self) -> io::Result<()> {
        let (stream, _peer) = self.listener.accept()?;
        serve_stream_with_committer_config(stream, &self.committer, &self.config, &self.audit)
    }

    /// Runs the accept loop forever, spawning one thread per client connection.
    pub fn serve_forever(&self) -> io::Result<()>
    where
        E::File: Send,
    {
        for incoming in self.listener.incoming() {
            let stream = incoming?;
            let committer = self.committer.clone();
            let config = self.config.clone();
            let audit = Arc::clone(&self.audit);
            thread::spawn(move || {
                let _ = serve_stream_with_committer_config(stream, &committer, &config, &audit);
            });
        }
        Ok(())
    }
}
