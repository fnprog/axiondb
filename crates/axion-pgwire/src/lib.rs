//! TCP server wrapper exposing `axion-schema` over PostgreSQL Wire Protocol v3 (`axion-pgwire`).

pub mod admin;
pub mod audit;
pub mod auth;
mod copy;
pub mod jwt;
pub mod ldap;
pub mod oidc;
pub mod protocol;

use std::io;
use std::net::{SocketAddr, TcpListener, ToSocketAddrs};
use std::sync::{Arc, Mutex};
use std::thread;

use axion_hal::Environment;
use axion_metrics::Metrics;

pub use admin::{spawn_admin_http_server, AdminHttpServer, AdminState};
pub use audit::{AuditLog, AuditRecord};
use axion_schema::TableEngine;

pub use auth::{
    check_session_sql_permission, check_sql_permission, extract_index_refs, extract_table_refs,
    load_client_tls_config, load_tls_config, ApiKeyError, ApiKeyMetadata, ApiKeySpec, ApiKeyStore,
    ClaimRowPolicy, CreatedApiKey, PgAuthConfig, PgRole, PgServerConfig, PgSession, SCRAM_SHA_256,
    SQLSTATE_QUOTA_EXCEEDED,
};
pub use axion_metrics::{
    timeout_exceeded, CancellationToken, MetricKind, MetricSample, Metrics as StructuredMetrics,
    QosError, QosLease, QosLimits, QosRegistry, QuotaExceeded, QuotaLimits, QuotaRegistry,
    QuotaResource, QuotaUsage, ServiceClass,
};
pub use jwt::{JwtAlgorithm, JwtConfig, JwtError, JwtIdentity};
pub use ldap::{
    resolve_group_role, AuthError, AuthenticatedIdentity, LdapAuthenticator, LdapConfig,
    LdapTlsMode, PasswordAuthenticator, StaticAuthenticator,
};
pub use oidc::{HttpResponse, OidcConfig, OidcHttpTransport, OidcRuntime, StdOidcHttpTransport};
pub use protocol::{
    serve_stream, serve_stream_with_config, PgClient, PgCopyIn, PgCopyOut, PgQueryOutput,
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

    /// Returns the shared quota registry for inspection or resets.
    pub fn quotas(&self) -> Arc<QuotaRegistry> {
        Arc::clone(&self.config.quotas)
    }

    /// Returns the shared API-key store for revoke/list/inspect operations.
    pub fn api_keys(&self) -> Arc<ApiKeyStore> {
        Arc::clone(&self.config.api_keys)
    }

    /// Returns the shared QoS registry for cancel/introspection operations.
    pub fn qos(&self) -> Arc<QosRegistry> {
        Arc::clone(&self.config.qos)
    }

    /// Returns the active server configuration.
    pub fn config(&self) -> &PgServerConfig {
        &self.config
    }

    /// Spawns the HTTP/JSON admin surface for this server (health/metrics/config/audit/keys/quotas).
    pub fn spawn_admin_http_server(&self, addr: &str) -> io::Result<AdminHttpServer> {
        let state = AdminState::from_config(
            &self.config,
            Arc::clone(&self.metrics),
            Arc::clone(&self.audit),
        );
        admin::spawn_admin_http_server(addr, state)
    }

    /// Accepts and handles a single client connection synchronously on the calling thread.
    pub fn accept_one(&self) -> io::Result<()> {
        let (stream, _peer) = self.listener.accept()?;
        serve_stream_with_committer_config(
            stream,
            &self.committer,
            &self.config,
            &self.audit,
            &self.metrics,
        )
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
            let metrics = Arc::clone(&self.metrics);
            thread::spawn(move || {
                let _ = serve_stream_with_committer_config(
                    stream, &committer, &config, &audit, &metrics,
                );
            });
        }
        Ok(())
    }
}
