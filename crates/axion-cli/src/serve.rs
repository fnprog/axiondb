//! Production configuration and startup for `axion serve`.
//!
//! Config parsing is std-only and fail-closed: strict JSON (unknown keys and wrong
//! types are rejected), security checks run before any listener is bound, and
//! credentials/TLS/key files are validated during preparation.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicPtr, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use axion_crypto::{
    CryptoAlgorithm, CryptoKey, EncryptedEnv, EnvKeyProvider, FileKeyProvider, FipsAttestation,
    FipsPolicy, HttpKmsProvider,
};
use axion_ha::{HaConfig, HaEncryption, HaPeer, HaPrimary, HaRole, HaStandby};
use axion_hal::{Environment, OsEnv};
use axion_pgwire::ldap::encode_filter;
use axion_pgwire::{
    load_client_tls_config, load_client_tls_config_with_identity, load_system_client_tls_config,
    load_system_client_tls_config_with_identity, load_tls_config, validate_admin_auth, AdminScopes,
    AdminTokenEntry, JwtConfig, LdapAuthenticator, LdapConfig, LdapTlsMode, OidcConfig,
    OnlineBackupConfig, PasswordAuthenticator, PgAuthConfig, PgRole, PgServer, PgServerConfig,
    DEFAULT_AUDIT_MAX_ENTRIES,
};
use axion::{GraphSidecar, GraphSqlService};
use axion::graph::Graph;
use axion_schema::TableEngine;
use axion_sql_http::SqlHttpConfig;
use axion_sync_server::SyncServerConfig;

const MAX_STATE_FLUSH_INTERVAL_MS: u64 = 86_400_000;

#[derive(Clone, PartialEq, Eq)]
pub struct ServeAdminTokenSpec {
    pub token: Option<String>,
    pub token_env: Option<String>,
    pub token_file: Option<PathBuf>,
    pub scopes: Vec<String>,
    pub label: Option<String>,
}

impl std::fmt::Debug for ServeAdminTokenSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServeAdminTokenSpec")
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("token_env", &self.token_env)
            .field("token_file", &self.token_file)
            .field("scopes", &self.scopes)
            .field("label", &self.label)
            .finish()
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct ServeConfig {
    pub addr: String,
    pub data_dir: PathBuf,
    /// Capability profile (comma/whitespace separated); resolved CLI > AXION_PROFILE > `server`.
    pub profile: Option<String>,
    /// Optional JSON-over-HTTP SQL listener sharing the PGWire engine.
    pub sql_http_addr: Option<String>,
    pub sql_http_token: Option<String>,
    pub sql_http_token_file: Option<PathBuf>,
    pub sql_http_token_env: Option<String>,
    pub sql_http_read_only: bool,
    pub sql_http_max_request_bytes: Option<u64>,
    pub sql_http_max_sql_bytes: Option<u64>,
    pub sql_http_max_result_rows: Option<u64>,
    pub sql_http_max_response_bytes: Option<u64>,
    pub sql_http_max_statements: Option<u64>,
    /// Optional sharded SQL HTTP listener (requires profile `cluster`; reuses
    /// `sql_http_token*`, `sql_http_read_only`, and `sql_http_max_*` controls).
    pub cluster_http_addr: Option<String>,
    pub cluster_shard_count: Option<u64>,
    /// Base directory for generated shard dirs (`shard-N`) and coordinator dir.
    pub cluster_data_dir: Option<PathBuf>,
    /// Explicit per-shard data directories (overrides generated `shard-N` dirs).
    pub cluster_shard_dirs: Vec<PathBuf>,
    /// Mirrored coordinator journal directories (majority quorum), default `<cluster_data_dir>/coordinator`.
    pub cluster_coordinator_dirs: Vec<PathBuf>,
    /// Optional sharded PostgreSQL Wire Protocol listener (requires profile `cluster`).
    pub cluster_pg_addr: Option<String>,
    /// Optional networked Raft control-plane peer/client TCP listener.
    pub cluster_control_addr: Option<String>,
    /// Stable node id for the networked control plane (required with cluster_control_addr).
    pub cluster_node_id: Option<u64>,
    /// Known control-plane peers as `id=addr` entries (repeatable; self may be omitted).
    pub cluster_peers: Vec<String>,
    /// Shared bearer token protecting control-plane peer/client frames.
    pub cluster_token: Option<String>,
    pub cluster_token_file: Option<PathBuf>,
    pub cluster_token_env: Option<String>,
    /// Control-plane Raft state directory (default `<cluster_data_dir>/control-<node_id>`).
    pub cluster_control_data_dir: Option<PathBuf>,
    /// Synchronous shard replica entries `shard_index=host:port`.
    pub cluster_shard_replicas: Vec<String>,
    pub cluster_replica_token: Option<String>,
    pub cluster_replica_token_file: Option<PathBuf>,
    pub cluster_replica_token_env: Option<String>,
    /// CA PEM used to verify peer certificates for TLS-enabled control-plane and
    /// shard-replica transports (defaults to system roots).
    pub cluster_tls_ca: Option<PathBuf>,
    /// Optional read-only analytics HTTP listener (requires profile `analytics`).
    pub analytics_addr: Option<String>,
    pub analytics_token: Option<String>,
    pub analytics_token_file: Option<PathBuf>,
    pub analytics_token_env: Option<String>,
    /// Optional local-first sync HTTP/WS/SSE authority listener (requires profile `sync`).
    pub sync_addr: Option<String>,
    /// Sync authority RowStore data dir (default: `<data_dir>/sync`).
    pub sync_data_dir: Option<PathBuf>,
    /// Static file root for the sync server (default: `sync_data_dir`; no repo-root exposure).
    pub sync_static_root: Option<PathBuf>,
    pub sync_token: Option<String>,
    pub sync_token_file: Option<PathBuf>,
    pub sync_token_env: Option<String>,
    pub sync_tls_cert: Option<PathBuf>,
    pub sync_tls_key: Option<PathBuf>,
    pub sync_tls_ca: Option<PathBuf>,
    pub sync_tls_require: bool,
    pub sync_auth_max_failures: Option<u64>,
    pub sync_auth_failure_window_secs: Option<u64>,
    pub sync_auth_lockout_secs: Option<u64>,
    pub maintenance_interval_ms: u64,
    pub state_flush_interval_ms: u64,
    pub admin_addr: Option<String>,
    pub admin_token: Option<String>,
    pub admin_token_file: Option<PathBuf>,
    pub admin_token_env: Option<String>,
    pub admin_tokens: Vec<ServeAdminTokenSpec>,
    pub admin_tokens_file: Option<PathBuf>,
    pub admin_tls_cert: Option<PathBuf>,
    pub admin_tls_key: Option<PathBuf>,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub require_tls: Option<bool>,
    pub users: Vec<String>,
    pub user_file: Option<PathBuf>,
    pub jwt_hs256_secret: Option<String>,
    pub jwt_hs256_secret_file: Option<PathBuf>,
    pub jwks_file: Option<PathBuf>,
    pub oidc_discovery_url: Option<String>,
    pub oidc_tls_ca_file: Option<PathBuf>,
    pub oidc_system_roots: bool,
    pub oidc_http_proxy: Option<String>,
    pub oidc_https_proxy: Option<String>,
    pub oidc_background_refresh_secs: Option<u64>,
    pub jwt_issuer: Option<String>,
    pub jwt_audience: Option<String>,
    pub ldap_url: Option<String>,
    pub ldap_base_dn: Option<String>,
    pub ldap_tls_mode: Option<String>,
    pub ldap_tls_ca_file: Option<PathBuf>,
    pub ldap_tls_system_roots: bool,
    pub ldap_tls_client_cert: Option<PathBuf>,
    pub ldap_tls_client_key: Option<PathBuf>,
    pub ldap_tls_server_name: Option<String>,
    pub ldap_sasl: Option<String>,
    pub ldap_connect_timeout_secs: Option<u64>,
    pub ldap_io_timeout_secs: Option<u64>,
    pub ldap_bind_dn_template: Option<String>,
    pub ldap_search_bind_dn: Option<String>,
    pub ldap_search_bind_password: Option<String>,
    pub ldap_user_search_base: Option<String>,
    pub ldap_user_search_filter: Option<String>,
    pub ldap_user_groups_attribute: Option<String>,
    pub ldap_group_search_base: Option<String>,
    pub ldap_group_search_filter: Option<String>,
    pub ldap_group_attribute: Option<String>,
    pub ldap_group_roles: BTreeMap<String, String>,
    pub ldap_group_tenants: BTreeMap<String, String>,
    pub ldap_tenant_attribute: Option<String>,
    pub ldap_page_size: Option<u64>,
    pub ldap_max_search_entries: Option<u64>,
    pub ldap_max_search_pages: Option<u64>,
    pub ldap_follow_referrals: bool,
    pub data_key_file: Option<PathBuf>,
    pub data_key_env: Option<String>,
    pub ha_key_file: Option<PathBuf>,
    pub ha_key_env: Option<String>,
    pub data_cipher: Option<String>,
    pub fips_mode: bool,
    pub require_auth: bool,
    pub api_keys_file: Option<PathBuf>,
    pub audit_file: Option<PathBuf>,
    pub audit_max_entries: Option<u64>,
    pub quota_file: Option<PathBuf>,
    pub metrics_file: Option<PathBuf>,
    pub max_connections: Option<u64>,
    pub max_pending_queries: Option<u64>,
    pub read_timeout_ms: Option<u64>,
    pub write_timeout_ms: Option<u64>,
    pub idle_timeout_ms: Option<u64>,
    pub shutdown_grace_ms: Option<u64>,
    pub auth_max_failures: Option<u64>,
    pub auth_failure_window_secs: Option<u64>,
    pub auth_lockout_secs: Option<u64>,
    pub online_backup_repo: Option<PathBuf>,
    pub online_backup_prefix: Option<String>,
    pub online_backup_incremental: Option<bool>,
    pub online_backup_async: Option<bool>,
    pub online_backup_max_jobs: Option<u64>,
    pub online_backup_jobs_file: Option<PathBuf>,
    pub online_backup_key_file: Option<PathBuf>,
    pub online_backup_key_env: Option<String>,
    pub online_backup_cipher: Option<String>,
    pub online_backup_kms_url: Option<String>,
    pub online_backup_kms_timeout_ms: Option<u64>,
    pub online_backup_kms_token_env: Option<String>,
    pub online_backup_fips_mode: bool,
    pub online_backup_kms_attestation_provider: Option<String>,
    pub online_backup_kms_attestation_module: Option<String>,
    pub online_backup_kms_attestation_certificate: Option<String>,
    /// CLI-only escape hatch for non-loopback plaintext binds; never read from JSON.
    pub allow_insecure: bool,
    /// Optional synchronous HA role: "primary" or "standby".
    pub ha_role: Option<String>,
    pub ha_node_id: Option<String>,
    pub ha_listen: Option<String>,
    pub ha_peers: Vec<String>,
    pub ha_primary_addr: Option<String>,
    pub ha_sync_replicas: Option<u64>,
    pub ha_promote: bool,
    pub ha_force_promote: bool,
    pub ha_quorum_timeout_ms: Option<u64>,
    pub ha_io_timeout_ms: Option<u64>,
    pub ha_token: Option<String>,
    pub ha_token_file: Option<PathBuf>,
    pub ha_token_env: Option<String>,
    pub ha_tls_cert: Option<PathBuf>,
    pub ha_tls_key: Option<PathBuf>,
    pub ha_tls_ca: Option<PathBuf>,
    pub ha_tls_require: bool,
    pub ha_tls_client_cert: Option<PathBuf>,
    pub ha_tls_client_key: Option<PathBuf>,
    pub ha_tls_server_name: Option<String>,
    pub ha_compact_after_entries: Option<u64>,
    pub ha_compact_after_bytes: Option<u64>,
    pub ha_auto_election: bool,
    pub ha_election_timeout_ms: Option<u64>,
    pub ha_heartbeat_interval_ms: Option<u64>,
    pub ha_leader_lease_ms: Option<u64>,
    pub ha_read_max_staleness_ms: Option<u64>,
    /// CLI-only path of the startup config file, if any (never read from JSON).
    pub config_path: Option<PathBuf>,
    /// CLI-only original `serve` args used to re-read the same config on SIGHUP.
    pub reload_args: Option<Vec<String>>,
}

impl Default for ServeConfig {
    fn default() -> Self {
        Self {
            addr: "127.0.0.1:5432".to_string(),
            data_dir: PathBuf::from("./axion_data"),
            profile: None,
            sql_http_addr: None,
            sql_http_token: None,
            sql_http_token_file: None,
            sql_http_token_env: None,
            sql_http_read_only: false,
            sql_http_max_request_bytes: None,
            sql_http_max_sql_bytes: None,
            sql_http_max_result_rows: None,
            sql_http_max_response_bytes: None,
            sql_http_max_statements: None,
            cluster_http_addr: None,
            cluster_shard_count: None,
            cluster_data_dir: None,
            cluster_shard_dirs: Vec::new(),
            cluster_coordinator_dirs: Vec::new(),
            cluster_pg_addr: None,
            cluster_control_addr: None,
            cluster_node_id: None,
            cluster_peers: Vec::new(),
            cluster_token: None,
            cluster_token_file: None,
            cluster_token_env: None,
            cluster_control_data_dir: None,
            cluster_shard_replicas: Vec::new(),
            cluster_replica_token: None,
            cluster_replica_token_file: None,
            cluster_replica_token_env: None,
            cluster_tls_ca: None,
            analytics_addr: None,
            analytics_token: None,
            analytics_token_file: None,
            analytics_token_env: None,
            sync_addr: None,
            sync_data_dir: None,
            sync_static_root: None,
            sync_token: None,
            sync_token_file: None,
            sync_token_env: None,
            sync_tls_cert: None,
            sync_tls_key: None,
            sync_tls_ca: None,
            sync_tls_require: false,
            sync_auth_max_failures: None,
            sync_auth_failure_window_secs: None,
            sync_auth_lockout_secs: None,
            maintenance_interval_ms: 1_000,
            state_flush_interval_ms: 5_000,
            admin_addr: None,
            admin_token: None,
            admin_token_file: None,
            admin_token_env: None,
            admin_tokens: Vec::new(),
            admin_tokens_file: None,
            admin_tls_cert: None,
            admin_tls_key: None,
            tls_cert: None,
            tls_key: None,
            require_tls: None,
            users: Vec::new(),
            user_file: None,
            jwt_hs256_secret: None,
            jwt_hs256_secret_file: None,
            jwks_file: None,
            oidc_discovery_url: None,
            oidc_tls_ca_file: None,
            oidc_system_roots: false,
            oidc_http_proxy: None,
            oidc_https_proxy: None,
            oidc_background_refresh_secs: None,
            jwt_issuer: None,
            jwt_audience: None,
            ldap_url: None,
            ldap_base_dn: None,
            ldap_tls_mode: None,
            ldap_tls_ca_file: None,
            ldap_tls_system_roots: false,
            ldap_tls_client_cert: None,
            ldap_tls_client_key: None,
            ldap_tls_server_name: None,
            ldap_sasl: None,
            ldap_connect_timeout_secs: None,
            ldap_io_timeout_secs: None,
            ldap_bind_dn_template: None,
            ldap_search_bind_dn: None,
            ldap_search_bind_password: None,
            ldap_user_search_base: None,
            ldap_user_search_filter: None,
            ldap_user_groups_attribute: None,
            ldap_group_search_base: None,
            ldap_group_search_filter: None,
            ldap_group_attribute: None,
            ldap_group_roles: BTreeMap::new(),
            ldap_group_tenants: BTreeMap::new(),
            ldap_tenant_attribute: None,
            ldap_page_size: None,
            ldap_max_search_entries: None,
            ldap_max_search_pages: None,
            ldap_follow_referrals: false,
            data_key_file: None,
            data_key_env: None,
            ha_key_file: None,
            ha_key_env: None,
            data_cipher: None,
            fips_mode: false,
            require_auth: false,
            api_keys_file: None,
            audit_file: None,
            audit_max_entries: Some(DEFAULT_AUDIT_MAX_ENTRIES as u64),
            quota_file: None,
            metrics_file: None,
            max_connections: None,
            max_pending_queries: None,
            read_timeout_ms: None,
            write_timeout_ms: None,
            idle_timeout_ms: None,
            shutdown_grace_ms: None,
            auth_max_failures: None,
            auth_failure_window_secs: None,
            auth_lockout_secs: None,
            online_backup_repo: None,
            online_backup_prefix: None,
            online_backup_incremental: None,
            online_backup_async: None,
            online_backup_max_jobs: None,
            online_backup_jobs_file: None,
            online_backup_key_file: None,
            online_backup_key_env: None,
            online_backup_cipher: None,
            online_backup_kms_url: None,
            online_backup_kms_timeout_ms: None,
            online_backup_kms_token_env: None,
            online_backup_fips_mode: false,
            online_backup_kms_attestation_provider: None,
            online_backup_kms_attestation_module: None,
            online_backup_kms_attestation_certificate: None,
            allow_insecure: false,
            ha_role: None,
            ha_node_id: None,
            ha_listen: None,
            ha_peers: Vec::new(),
            ha_primary_addr: None,
            ha_sync_replicas: None,
            ha_promote: false,
            ha_force_promote: false,
            ha_quorum_timeout_ms: None,
            ha_io_timeout_ms: None,
            ha_token: None,
            ha_token_file: None,
            ha_token_env: None,
            ha_tls_cert: None,
            ha_tls_key: None,
            ha_tls_ca: None,
            ha_tls_require: false,
            ha_tls_client_cert: None,
            ha_tls_client_key: None,
            ha_tls_server_name: None,
            ha_compact_after_entries: None,
            ha_compact_after_bytes: None,
            ha_auto_election: false,
            ha_election_timeout_ms: None,
            ha_heartbeat_interval_ms: None,
            ha_leader_lease_ms: None,
            ha_read_max_staleness_ms: None,
            config_path: None,
            reload_args: None,
        }
    }
}

impl std::fmt::Debug for ServeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServeConfig")
            .field("addr", &self.addr)
            .field("data_dir", &self.data_dir)
            .field("profile", &self.profile)
            .field("sql_http_addr", &self.sql_http_addr)
            .field(
                "sql_http_token_configured",
                &(self.sql_http_token.is_some()
                    || self.sql_http_token_file.is_some()
                    || self.sql_http_token_env.is_some()),
            )
            .field("sql_http_read_only", &self.sql_http_read_only)
            .field("cluster_http_addr", &self.cluster_http_addr)
            .field("cluster_shard_count", &self.cluster_shard_count)
            .field("cluster_data_dir", &self.cluster_data_dir)
            .field("cluster_shard_dirs", &self.cluster_shard_dirs)
            .field("cluster_coordinator_dirs", &self.cluster_coordinator_dirs)
            .field("cluster_pg_addr", &self.cluster_pg_addr)
            .field("cluster_control_addr", &self.cluster_control_addr)
            .field("cluster_node_id", &self.cluster_node_id)
            .field("cluster_peers", &self.cluster_peers)
            .field(
                "cluster_token_configured",
                &(self.cluster_token.is_some()
                    || self.cluster_token_file.is_some()
                    || self.cluster_token_env.is_some()),
            )
            .field("cluster_control_data_dir", &self.cluster_control_data_dir)
            .field("cluster_shard_replicas", &self.cluster_shard_replicas)
            .field(
                "cluster_replica_token_configured",
                &(self.cluster_replica_token.is_some()
                    || self.cluster_replica_token_file.is_some()
                    || self.cluster_replica_token_env.is_some()),
            )
            .field("cluster_tls_ca", &self.cluster_tls_ca)
            .field("analytics_addr", &self.analytics_addr)
            .field(
                "analytics_token_configured",
                &(self.analytics_token.is_some()
                    || self.analytics_token_file.is_some()
                    || self.analytics_token_env.is_some()),
            )
            .field("sync_addr", &self.sync_addr)
            .field("sync_data_dir", &self.sync_data_dir)
            .field("sync_static_root", &self.sync_static_root)
            .field(
                "sync_auth_configured",
                &(self.sync_token.is_some()
                    || self.sync_token_file.is_some()
                    || self.sync_token_env.is_some()),
            )
            .field("sync_tls_configured", &self.sync_tls_cert.is_some())
            .field("sync_tls_ca_configured", &self.sync_tls_ca.is_some())
            .field("sync_tls_require", &self.sync_tls_require)
            .field("sync_auth_max_failures", &self.sync_auth_max_failures)
            .field(
                "sync_auth_failure_window_secs",
                &self.sync_auth_failure_window_secs,
            )
            .field("sync_auth_lockout_secs", &self.sync_auth_lockout_secs)
            .field("admin_addr", &self.admin_addr)
            .field("admin_auth_configured", &(self.admin_token.is_some() || self.admin_token_file.is_some() || self.admin_token_env.is_some() || !self.admin_tokens.is_empty() || self.admin_tokens_file.is_some()))
            .field("admin_tokens_inline", &self.admin_tokens.len())
            .field("admin_tls_configured", &self.admin_tls_cert.is_some())
            .field("tls_configured", &self.tls_cert.is_some())
            .field("users_inline", &self.users.len())
            .field("user_file", &self.user_file)
            .field("jwt_secret_configured", &(self.jwt_hs256_secret.is_some() || self.jwt_hs256_secret_file.is_some()))
            .field("jwks_file", &self.jwks_file)
            .field("oidc_discovery_url", &self.oidc_discovery_url)
            .field("ldap_url", &self.ldap_url)
            .field("ldap_sasl", &self.ldap_sasl)
            .field("ldap_search_bind_password_configured", &self.ldap_search_bind_password.is_some())
            .field("data_key_configured", &(self.data_key_file.is_some() || self.data_key_env.is_some()))
            .field("ha_key_configured", &(self.ha_key_file.is_some() || self.ha_key_env.is_some()))
            .field("require_auth", &self.require_auth)
            .field("ha_enabled", &self.ha_role.is_some())
            .field("ha_token_configured", &(self.ha_token.is_some() || self.ha_token_file.is_some() || self.ha_token_env.is_some()))
            .field("ha_tls_configured", &self.ha_tls_cert.is_some())
            .field("ha_tls_require", &self.ha_tls_require)
            .field("auth_max_failures", &self.auth_max_failures)
            .field("auth_failure_window_secs", &self.auth_failure_window_secs)
            .field("auth_lockout_secs", &self.auth_lockout_secs)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub struct PreparedSqlHttp {
    pub addr: String,
    pub config: SqlHttpConfig,
}

impl std::fmt::Debug for PreparedSqlHttp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedSqlHttp")
            .field("addr", &self.addr)
            .field("config", &self.config)
            .finish()
    }
}

struct CliGraphSidecar {
    dir: PathBuf,
    key: Option<CryptoKey>,
    algorithm: CryptoAlgorithm,
}

impl CliGraphSidecar {
    fn with_plain_env<T>(
        &self,
        f: impl FnOnce(&mut OsEnv) -> Result<T, axion::AxionError>,
    ) -> Result<T, axion::AxionError> {
        let mut env = OsEnv::new(self.dir.clone()).map_err(axion::AxionError::Io)?;
        f(&mut env)
    }

    fn with_crypto_env<T>(
        &self,
        f: impl FnOnce(&mut EncryptedEnv<OsEnv>) -> Result<T, axion::AxionError>,
    ) -> Result<T, axion::AxionError> {
        let env = OsEnv::new(self.dir.clone()).map_err(axion::AxionError::Io)?;
        let mut env =
            EncryptedEnv::new_with_algorithm(env, self.key.unwrap_or([0u8; 32]), self.algorithm);
        f(&mut env)
    }
}

fn load_cli_graph_env<E: Environment>(env: &mut E) -> Result<Option<Graph>, axion::AxionError> {
    if env.file_exists("graph.snap") || env.file_exists("graph.wal") {
        Ok(Some(Graph::load_persistent(
            env,
            "graph.snap",
            "graph.wal",
        )?))
    } else {
        let mut empty = Graph::new();
        empty.checkpoint_persistent(env, "graph.snap", "graph.wal")?;
        Ok(Some(empty))
    }
}

impl GraphSidecar for CliGraphSidecar {
    fn load_graph(&self) -> Result<Option<Graph>, axion::AxionError> {
        if self.key.is_some() {
            self.with_crypto_env(|env| load_cli_graph_env(env))
        } else {
            self.with_plain_env(|env| load_cli_graph_env(env))
        }
    }

    fn save_graph(&self, graph: &Graph) -> Result<(), axion::AxionError> {
        if self.key.is_some() {
            self.with_crypto_env(|env| {
                let mut clone = graph.clone();
                clone.checkpoint_persistent(env, "graph.snap", "graph.wal")?;
                Ok(())
            })
        } else {
            self.with_plain_env(|env| {
                let mut clone = graph.clone();
                clone.checkpoint_persistent(env, "graph.snap", "graph.wal")?;
                Ok(())
            })
        }
    }

    fn append_wal(
        &self,
        graph: &mut Graph,
    ) -> Result<Option<axion::graph::GraphWalBatch>, axion::AxionError> {
        if self.key.is_some() {
            self.with_crypto_env(|env| {
                graph
                    .append_wal(env, "graph.snap", "graph.wal")
                    .map_err(axion::AxionError::from)
            })
        } else {
            self.with_plain_env(|env| {
                graph
                    .append_wal(env, "graph.snap", "graph.wal")
                    .map_err(axion::AxionError::from)
            })
        }
    }

    fn checkpoint_graph(&self, graph: &mut Graph) -> Result<(), axion::AxionError> {
        if self.key.is_some() {
            self.with_crypto_env(|env| {
                graph
                    .checkpoint_persistent(env, "graph.snap", "graph.wal")
                    .map_err(axion::AxionError::from)?;
                Ok(())
            })
        } else {
            self.with_plain_env(|env| {
                graph
                    .checkpoint_persistent(env, "graph.snap", "graph.wal")
                    .map_err(axion::AxionError::from)?;
                Ok(())
            })
        }
    }

    fn install_replication_snapshot(
        &self,
        graph: &mut Graph,
        snapshot: &[u8],
    ) -> Result<(), axion::AxionError> {
        if self.key.is_some() {
            self.with_crypto_env(|env| {
                let installed =
                    Graph::install_persistent_snapshot(env, "graph.snap", "graph.wal", snapshot)?;
                *graph = installed;
                Ok(())
            })
        } else {
            self.with_plain_env(|env| {
                let installed =
                    Graph::install_persistent_snapshot(env, "graph.snap", "graph.wal", snapshot)?;
                *graph = installed;
                Ok(())
            })
        }
    }

    fn apply_replication_batch(
        &self,
        graph: &mut Graph,
        batch: &axion::graph::GraphWalBatch,
    ) -> Result<bool, axion::AxionError> {
        let mut apply = |env: &mut dyn FnMut(&mut Graph) -> Result<bool, axion::AxionError>| {
            let before = graph.clone();
            let updated = match graph.apply_wal_batch(batch) {
                Ok(updated) => updated,
                Err(err) => {
                    *graph = before;
                    return Err(err.into());
                }
            };
            if updated {
                env(graph)?;
            }
            Ok(updated)
        };
        if self.key.is_some() {
            self.with_crypto_env(|crypto_env| {
                apply(&mut |g| {
                    g.checkpoint_persistent(crypto_env, "graph.snap", "graph.wal")?;
                    Ok(true)
                })
            })
        } else {
            self.with_plain_env(|plain_env| {
                apply(&mut |g| {
                    g.checkpoint_persistent(plain_env, "graph.snap", "graph.wal")?;
                    Ok(true)
                })
            })
        }
    }

    fn discard_unreplicated_wal(&self, graph: &mut Graph) -> Result<(), axion::AxionError> {
        self.checkpoint_graph(graph)
    }
}

#[derive(Clone)]
pub struct PreparedCluster {
    pub http_addr: Option<String>,
    pub pg_addr: Option<String>,
    pub pg_config: Option<PgServerConfig>,
    pub pg_max_sql_bytes: Option<usize>,
    pub control: Option<axion::ShardedControlPlaneConfig>,
    pub shard_replicas: Vec<Vec<String>>,
    pub shard_replica_token: Option<String>,
    pub cluster_tls_client: Option<Arc<rustls::ClientConfig>>,
    pub shard_dirs: Vec<PathBuf>,
    pub coordinator_dirs: Vec<PathBuf>,
    pub sql_http: SqlHttpConfig,
    pub shutdown_grace: Duration,
}

impl std::fmt::Debug for PreparedCluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedCluster")
            .field("http_addr", &self.http_addr)
            .field("pg_addr", &self.pg_addr)
            .field("pg_config", &self.pg_config)
            .field("pg_max_sql_bytes", &self.pg_max_sql_bytes)
            .field("control", &self.control)
            .field("shard_replicas", &self.shard_replicas)
            .field("shard_replica_token_configured", &self.shard_replica_token.is_some())
            .field("cluster_tls_client_configured", &self.cluster_tls_client.is_some())
            .field("shard_dirs", &self.shard_dirs)
            .field("coordinator_dirs", &self.coordinator_dirs)
            .field("sql_http", &self.sql_http)
            .field("shutdown_grace", &self.shutdown_grace)
            .finish()
    }
}

#[derive(Clone)]
pub struct PreparedAnalytics {
    pub addr: String,
    pub config: axion::analytics::AnalyticsHttpConfig,
}

impl std::fmt::Debug for PreparedAnalytics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedAnalytics")
            .field("addr", &self.addr)
            .field("config", &self.config)
            .finish()
    }
}

#[derive(Clone)]
pub struct PreparedSync {
    pub addr: String,
    pub config: SyncServerConfig,
}

impl std::fmt::Debug for PreparedSync {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedSync")
            .field("addr", &self.addr)
            .field("config", &self.config)
            .finish()
    }
}

pub struct PreparedServe {
    pub profile: axion::Profile,
    pub pg_config: PgServerConfig,
    pub data_key: Option<CryptoKey>,
    pub ha: Option<HaConfig>,
    pub data_algorithm: CryptoAlgorithm,
    pub sql_http: Option<PreparedSqlHttp>,
    pub analytics: Option<PreparedAnalytics>,
    pub sync: Option<PreparedSync>,
    pub graph_enabled: bool,
    pub cluster: Option<PreparedCluster>,
}

impl std::fmt::Debug for PreparedServe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedServe")
            .field("profile", &self.profile.source())
            .field("pg_config", &self.pg_config)
            .field("data_key_configured", &self.data_key.is_some())
            .field("ha", &self.ha)
            .field("data_algorithm", &self.data_algorithm)
            .field("sql_http", &self.sql_http)
            .field("analytics", &self.analytics)
            .field("sync", &self.sync)
            .field("graph_enabled", &self.graph_enabled)
            .field("cluster", &self.cluster)
            .finish()
    }
}

// ---------------------------------------------------------------------------
// Strict std-only JSON parser
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JsonValue {
    Null,
    Bool(bool),
    Number(String),
    String(String),
    Array(Vec<JsonValue>),
    Object(BTreeMap<String, JsonValue>),
}

const MAX_JSON_DEPTH: usize = 32;

/// Strict std-only JSON entry point shared by CLI config/advisor parsing.
pub(crate) fn parse_json_value(input: &str) -> Result<JsonValue, String> {
    JsonParser::parse(input)
}

struct JsonParser<'a> {
    input: &'a str,
    bytes: &'a [u8],
    pos: usize,
    depth: usize,
}

impl<'a> JsonParser<'a> {
    fn parse(input: &'a str) -> Result<JsonValue, String> {
        let mut parser = Self {
            input,
            bytes: input.as_bytes(),
            pos: 0,
            depth: 0,
        };
        parser.skip_ws();
        let value = parser.parse_value()?;
        parser.skip_ws();
        if parser.pos != parser.bytes.len() {
            return Err(format!("trailing characters at byte {}", parser.pos));
        }
        Ok(value)
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn bump(&mut self) -> Option<u8> {
        let byte = self.peek()?;
        self.pos += 1;
        Some(byte)
    }

    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            self.pos += 1;
        }
    }

    fn expect_bytes(&mut self, expected: &[u8], what: &str) -> Result<(), String> {
        for &byte in expected {
            if self.bump() != Some(byte) {
                return Err(format!("invalid JSON: expected {what} at byte {}", self.pos));
            }
        }
        Ok(())
    }

    fn parse_value(&mut self) -> Result<JsonValue, String> {
        if self.depth >= MAX_JSON_DEPTH {
            return Err("invalid JSON: nesting too deep".to_string());
        }
        match self.peek() {
            Some(b'n') => {
                self.expect_bytes(b"null", "null")?;
                Ok(JsonValue::Null)
            }
            Some(b't') => {
                self.expect_bytes(b"true", "true")?;
                Ok(JsonValue::Bool(true))
            }
            Some(b'f') => {
                self.expect_bytes(b"false", "false")?;
                Ok(JsonValue::Bool(false))
            }
            Some(b'"') => Ok(JsonValue::String(self.parse_string()?)),
            Some(b'{') => self.parse_object(),
            Some(b'[') => self.parse_array(),
            Some(b'-' | b'0'..=b'9') => self.parse_number(),
            Some(other) => Err(format!(
                "invalid JSON: unexpected byte 0x{other:02x} at byte {}",
                self.pos
            )),
            None => Err("invalid JSON: unexpected end of input".to_string()),
        }
    }

    fn parse_object(&mut self) -> Result<JsonValue, String> {
        self.depth += 1;
        self.bump(); // '{'
        let mut map = BTreeMap::new();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.bump();
            self.depth -= 1;
            return Ok(JsonValue::Object(map));
        }
        loop {
            self.skip_ws();
            if self.peek() != Some(b'"') {
                return Err(format!(
                    "invalid JSON: expected string key at byte {}",
                    self.pos
                ));
            }
            let key = self.parse_string()?;
            self.skip_ws();
            if self.bump() != Some(b':') {
                return Err(format!("invalid JSON: expected ':' at byte {}", self.pos));
            }
            self.skip_ws();
            let value = self.parse_value()?;
            if map.contains_key(&key) {
                return Err(format!("invalid JSON: duplicate key {key:?}"));
            }
            map.insert(key, value);
            self.skip_ws();
            match self.bump() {
                Some(b',') => continue,
                Some(b'}') => break,
                _ => {
                    return Err(format!(
                        "invalid JSON: expected ',' or '}}' at byte {}",
                        self.pos
                    ))
                }
            }
        }
        self.depth -= 1;
        Ok(JsonValue::Object(map))
    }

    fn parse_array(&mut self) -> Result<JsonValue, String> {
        self.depth += 1;
        self.bump(); // '['
        let mut items = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.bump();
            self.depth -= 1;
            return Ok(JsonValue::Array(items));
        }
        loop {
            self.skip_ws();
            items.push(self.parse_value()?);
            self.skip_ws();
            match self.bump() {
                Some(b',') => continue,
                Some(b']') => break,
                _ => {
                    return Err(format!(
                        "invalid JSON: expected ',' or ']' at byte {}",
                        self.pos
                    ))
                }
            }
        }
        self.depth -= 1;
        Ok(JsonValue::Array(items))
    }

    fn parse_string(&mut self) -> Result<String, String> {
        if self.bump() != Some(b'"') {
            return Err(format!("invalid JSON: expected string at byte {}", self.pos));
        }
        let mut out = String::new();
        loop {
            let Some(byte) = self.bump() else {
                return Err("invalid JSON: unterminated string".to_string());
            };
            match byte {
                b'"' => return Ok(out),
                b'\\' => {
                    let escaped = self
                        .bump()
                        .ok_or_else(|| "invalid JSON: unterminated escape".to_string())?;
                    match escaped {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{0008}'),
                        b'f' => out.push('\u{000c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let first = self.parse_hex4()?;
                            let code = if (0xD800..=0xDBFF).contains(&first) {
                                if self.bump() != Some(b'\\') || self.bump() != Some(b'u') {
                                    return Err(
                                        "invalid JSON: high surrogate without low surrogate"
                                            .to_string(),
                                    );
                                }
                                let second = self.parse_hex4()?;
                                if !(0xDC00..=0xDFFF).contains(&second) {
                                    return Err("invalid JSON: invalid low surrogate".to_string());
                                }
                                0x10000
                                    + (((first as u32) - 0xD800) << 10)
                                    + ((second as u32) - 0xDC00)
                            } else if (0xDC00..=0xDFFF).contains(&first) {
                                return Err("invalid JSON: lone low surrogate".to_string());
                            } else {
                                first as u32
                            };
                            let ch = char::from_u32(code)
                                .ok_or_else(|| "invalid JSON: invalid unicode escape".to_string())?;
                            out.push(ch);
                        }
                        other => {
                            return Err(format!(
                                "invalid JSON: unknown escape \\{}",
                                other as char
                            ))
                        }
                    }
                }
                0x00..=0x1F => {
                    return Err(format!(
                        "invalid JSON: unescaped control byte 0x{byte:02x} in string"
                    ))
                }
                0x20..=0x7F => out.push(byte as char),
                _ => {
                    let start = self.pos - 1;
                    let ch = self.input[start..]
                        .chars()
                        .next()
                        .ok_or_else(|| "invalid JSON: invalid UTF-8".to_string())?;
                    out.push(ch);
                    self.pos = start + ch.len_utf8();
                }
            }
        }
    }

    fn parse_hex4(&mut self) -> Result<u16, String> {
        let mut value = 0u16;
        for _ in 0..4 {
            let byte = self
                .bump()
                .ok_or_else(|| "invalid JSON: truncated unicode escape".to_string())?;
            let digit = match byte {
                b'0'..=b'9' => byte - b'0',
                b'a'..=b'f' => byte - b'a' + 10,
                b'A'..=b'F' => byte - b'A' + 10,
                _ => return Err("invalid JSON: invalid unicode escape".to_string()),
            };
            value = (value << 4) | digit as u16;
        }
        Ok(value)
    }

    fn parse_number(&mut self) -> Result<JsonValue, String> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.bump();
        }
        match self.peek() {
            Some(b'0') => {
                self.bump();
                if matches!(self.peek(), Some(b'0'..=b'9')) {
                    return Err(format!(
                        "invalid JSON: leading zero in number at byte {start}"
                    ));
                }
            }
            Some(b'1'..=b'9') => {
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.bump();
                }
            }
            _ => {
                return Err(format!(
                    "invalid JSON: expected digit at byte {}",
                    self.pos
                ))
            }
        }
        if self.peek() == Some(b'.') {
            self.bump();
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(format!(
                    "invalid JSON: expected digit after decimal point at byte {}",
                    self.pos
                ));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.bump();
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.bump();
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.bump();
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(format!(
                    "invalid JSON: expected exponent digits at byte {}",
                    self.pos
                ));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.bump();
            }
        }
        Ok(JsonValue::Number(self.input[start..self.pos].to_string()))
    }
}

fn json_string(value: &JsonValue, key: &str) -> Result<String, String> {
    match value {
        JsonValue::String(text) => Ok(text.clone()),
        _ => Err(format!("config key {key:?} must be a string")),
    }
}

fn json_bool(value: &JsonValue, key: &str) -> Result<bool, String> {
    match value {
        JsonValue::Bool(flag) => Ok(*flag),
        _ => Err(format!("config key {key:?} must be a boolean")),
    }
}

fn json_u64(value: &JsonValue, key: &str) -> Result<u64, String> {
    match value {
        JsonValue::Number(raw)
            if !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit()) =>
        {
            raw.parse::<u64>()
                .map_err(|_| format!("config key {key:?} has an invalid u64 value: {raw}"))
        }
        JsonValue::Number(raw) => {
            Err(format!("config key {key:?} must be an unsigned integer, got {raw}"))
        }
        _ => Err(format!("config key {key:?} must be an unsigned integer")),
    }
}

fn json_string_map(value: &JsonValue, key: &str) -> Result<BTreeMap<String, String>, String> {
    let JsonValue::Object(map) = value else {
        return Err(format!(
            "config key {key:?} must be an object mapping strings to strings"
        ));
    };
    let mut out = BTreeMap::new();
    for (entry, raw) in map {
        let text = json_string(raw, &format!("{key}.{entry}"))?;
        out.insert(entry.clone(), text);
    }
    Ok(out)
}

fn json_string_array(value: &JsonValue, key: &str) -> Result<Vec<String>, String> {
    let JsonValue::Array(items) = value else {
        return Err(format!("config key {key:?} must be an array of strings"));
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(json_string(item, &format!("{key}[]"))?);
    }
    Ok(out)
}

fn parse_admin_token_spec(
    value: &JsonValue,
    context: &str,
) -> Result<ServeAdminTokenSpec, String> {
    let JsonValue::Object(obj) = value else {
        return Err(format!("{context} must be a JSON object"));
    };
    let mut spec = ServeAdminTokenSpec {
        token: None,
        token_env: None,
        token_file: None,
        scopes: Vec::new(),
        label: None,
    };
    for (key, value) in obj {
        match key.as_str() {
            "token" => {
                spec.token = Some(json_string(value, &format!("{context}.token"))?)
            }
            "token_env" => {
                spec.token_env = Some(json_string(value, &format!("{context}.token_env"))?)
            }
            "token_file" => {
                spec.token_file = Some(PathBuf::from(json_string(
                    value,
                    &format!("{context}.token_file"),
                )?))
            }
            "scopes" => match value {
                JsonValue::Array(items) => {
                    for item in items {
                        spec.scopes.push(json_string(
                            item,
                            &format!("{context}.scopes[]"),
                        )?);
                    }
                }
                _ => {
                    return Err(format!(
                        "{context}.scopes must be an array of strings"
                    ))
                }
            },
            "label" => spec.label = Some(json_string(value, &format!("{context}.label"))?),
            other => return Err(format!("{context}: unknown field {other:?}")),
        }
    }
    Ok(spec)
}

fn parse_admin_tokens_json(
    value: &JsonValue,
    context: &str,
) -> Result<Vec<ServeAdminTokenSpec>, String> {
    let JsonValue::Array(items) = value else {
        return Err(format!("{context} must be an array of token objects"));
    };
    items
        .iter()
        .enumerate()
        .map(|(idx, item)| {
            parse_admin_token_spec(item, &format!("{context}[{idx}]"))
        })
        .collect()
}

fn parse_config_json(text: &str) -> Result<ServeConfig, String> {
    let root = JsonParser::parse(text)?;
    let JsonValue::Object(map) = root else {
        return Err("config root must be a JSON object".to_string());
    };
    let mut cfg = ServeConfig::default();
    for (key, value) in map {
        match key.as_str() {
            "addr" => cfg.addr = json_string(&value, &key)?,
            "data_dir" => cfg.data_dir = PathBuf::from(json_string(&value, &key)?),
            "profile" => cfg.profile = Some(json_string(&value, &key)?),
            "sql_http_addr" => cfg.sql_http_addr = Some(json_string(&value, &key)?),
            "sql_http_token" => cfg.sql_http_token = Some(json_string(&value, &key)?),
            "sql_http_token_file" => {
                cfg.sql_http_token_file = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "sql_http_token_env" => {
                cfg.sql_http_token_env = Some(json_string(&value, &key)?)
            }
            "sql_http_read_only" => cfg.sql_http_read_only = json_bool(&value, &key)?,
            "sql_http_max_request_bytes" => {
                cfg.sql_http_max_request_bytes = Some(json_u64(&value, &key)?)
            }
            "sql_http_max_sql_bytes" => {
                cfg.sql_http_max_sql_bytes = Some(json_u64(&value, &key)?)
            }
            "sql_http_max_result_rows" => {
                cfg.sql_http_max_result_rows = Some(json_u64(&value, &key)?)
            }
            "sql_http_max_response_bytes" => {
                cfg.sql_http_max_response_bytes = Some(json_u64(&value, &key)?)
            }
            "sql_http_max_statements" => {
                cfg.sql_http_max_statements = Some(json_u64(&value, &key)?)
            }
            "cluster_http_addr" => {
                cfg.cluster_http_addr = Some(json_string(&value, &key)?)
            }
            "cluster_shard_count" => {
                cfg.cluster_shard_count = Some(json_u64(&value, &key)?)
            }
            "cluster_data_dir" => {
                cfg.cluster_data_dir = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "cluster_shard_dirs" => {
                cfg.cluster_shard_dirs = json_string_array(&value, &key)?
                    .into_iter()
                    .map(PathBuf::from)
                    .collect();
            }
            "cluster_coordinator_dirs" => {
                cfg.cluster_coordinator_dirs = json_string_array(&value, &key)?
                    .into_iter()
                    .map(PathBuf::from)
                    .collect();
            }
            "cluster_pg_addr" => {
                cfg.cluster_pg_addr = Some(json_string(&value, &key)?)
            }
            "cluster_control_addr" => {
                cfg.cluster_control_addr = Some(json_string(&value, &key)?)
            }
            "cluster_node_id" => {
                cfg.cluster_node_id = Some(json_u64(&value, &key)?)
            }
            "cluster_peers" => {
                cfg.cluster_peers = json_string_array(&value, &key)?;
            }
            "cluster_token" => cfg.cluster_token = Some(json_string(&value, &key)?),
            "cluster_token_file" => {
                cfg.cluster_token_file = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "cluster_token_env" => {
                cfg.cluster_token_env = Some(json_string(&value, &key)?)
            }
            "cluster_control_data_dir" => {
                cfg.cluster_control_data_dir = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "cluster_shard_replicas" => {
                cfg.cluster_shard_replicas = json_string_array(&value, &key)?;
            }
            "cluster_replica_token" => {
                cfg.cluster_replica_token = Some(json_string(&value, &key)?)
            }
            "cluster_replica_token_file" => {
                cfg.cluster_replica_token_file =
                    Some(PathBuf::from(json_string(&value, &key)?))
            }
            "cluster_replica_token_env" => {
                cfg.cluster_replica_token_env = Some(json_string(&value, &key)?)
            }
            "cluster_tls_ca" => {
                cfg.cluster_tls_ca = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "analytics_addr" => cfg.analytics_addr = Some(json_string(&value, &key)?),
            "analytics_token" => cfg.analytics_token = Some(json_string(&value, &key)?),
            "analytics_token_file" => {
                cfg.analytics_token_file = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "analytics_token_env" => {
                cfg.analytics_token_env = Some(json_string(&value, &key)?)
            }
            "sync_addr" => cfg.sync_addr = Some(json_string(&value, &key)?),
            "sync_data_dir" => {
                cfg.sync_data_dir = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "sync_static_root" => {
                cfg.sync_static_root = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "sync_token" => cfg.sync_token = Some(json_string(&value, &key)?),
            "sync_token_file" => {
                cfg.sync_token_file = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "sync_token_env" => cfg.sync_token_env = Some(json_string(&value, &key)?),
            "sync_tls_cert" => {
                cfg.sync_tls_cert = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "sync_tls_key" => {
                cfg.sync_tls_key = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "sync_tls_ca" => cfg.sync_tls_ca = Some(PathBuf::from(json_string(&value, &key)?)),
            "sync_tls_require" => cfg.sync_tls_require = json_bool(&value, &key)?,
            "sync_auth_max_failures" => {
                cfg.sync_auth_max_failures = Some(json_u64(&value, &key)?)
            }
            "sync_auth_failure_window_secs" => {
                cfg.sync_auth_failure_window_secs = Some(json_u64(&value, &key)?)
            }
            "sync_auth_lockout_secs" => {
                cfg.sync_auth_lockout_secs = Some(json_u64(&value, &key)?)
            }
            "maintenance_interval_ms" => {
                cfg.maintenance_interval_ms = json_u64(&value, &key)?;
            }
            "state_flush_interval_ms" => {
                cfg.state_flush_interval_ms = json_u64(&value, &key)?;
            }
            "admin_addr" => cfg.admin_addr = Some(json_string(&value, &key)?),
            "admin_token" => cfg.admin_token = Some(json_string(&value, &key)?),
            "admin_token_file" => {
                cfg.admin_token_file = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "admin_token_env" => cfg.admin_token_env = Some(json_string(&value, &key)?),
            "admin_tokens" => cfg.admin_tokens = parse_admin_tokens_json(&value, "admin_tokens")?,
            "admin_tokens_file" => {
                cfg.admin_tokens_file = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "admin_tls_cert" => {
                cfg.admin_tls_cert = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "admin_tls_key" => {
                cfg.admin_tls_key = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "tls_cert" => cfg.tls_cert = Some(PathBuf::from(json_string(&value, &key)?)),
            "tls_key" => cfg.tls_key = Some(PathBuf::from(json_string(&value, &key)?)),
            "require_tls" => cfg.require_tls = Some(json_bool(&value, &key)?),
            "users" => match value {
                JsonValue::Array(items) => {
                    for item in items {
                        cfg.users.push(json_string(&item, "users[]")?);
                    }
                }
                _ => return Err("config key \"users\" must be an array of strings".to_string()),
            },
            "user_file" => cfg.user_file = Some(PathBuf::from(json_string(&value, &key)?)),
            "jwt_hs256_secret" => cfg.jwt_hs256_secret = Some(json_string(&value, &key)?),
            "jwt_hs256_secret_file" => {
                cfg.jwt_hs256_secret_file = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "jwks_file" => cfg.jwks_file = Some(PathBuf::from(json_string(&value, &key)?)),
            "oidc_discovery_url" => {
                cfg.oidc_discovery_url = Some(json_string(&value, &key)?)
            }
            "oidc_tls_ca_file" => {
                cfg.oidc_tls_ca_file = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "oidc_system_roots" => cfg.oidc_system_roots = json_bool(&value, &key)?,
            "oidc_http_proxy" => {
                cfg.oidc_http_proxy = Some(json_string(&value, &key)?)
            }
            "oidc_https_proxy" => {
                cfg.oidc_https_proxy = Some(json_string(&value, &key)?)
            }
            "oidc_background_refresh_secs" => {
                cfg.oidc_background_refresh_secs = Some(json_u64(&value, &key)?)
            }
            "jwt_issuer" => cfg.jwt_issuer = Some(json_string(&value, &key)?),
            "jwt_audience" => cfg.jwt_audience = Some(json_string(&value, &key)?),
            "ldap_url" => cfg.ldap_url = Some(json_string(&value, &key)?),
            "ldap_base_dn" => cfg.ldap_base_dn = Some(json_string(&value, &key)?),
            "ldap_tls_mode" => cfg.ldap_tls_mode = Some(json_string(&value, &key)?),
            "ldap_tls_ca_file" => {
                cfg.ldap_tls_ca_file = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "ldap_tls_system_roots" => {
                cfg.ldap_tls_system_roots = json_bool(&value, &key)?
            }
            "ldap_tls_client_cert" => {
                cfg.ldap_tls_client_cert = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "ldap_tls_client_key" => {
                cfg.ldap_tls_client_key = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "ldap_tls_server_name" => {
                cfg.ldap_tls_server_name = Some(json_string(&value, &key)?)
            }
            "ldap_sasl" => cfg.ldap_sasl = Some(json_string(&value, &key)?),
            "ldap_connect_timeout_secs" => {
                cfg.ldap_connect_timeout_secs = Some(json_u64(&value, &key)?)
            }
            "ldap_io_timeout_secs" => cfg.ldap_io_timeout_secs = Some(json_u64(&value, &key)?),
            "ldap_bind_dn_template" => {
                cfg.ldap_bind_dn_template = Some(json_string(&value, &key)?)
            }
            "ldap_search_bind_dn" => {
                cfg.ldap_search_bind_dn = Some(json_string(&value, &key)?)
            }
            "ldap_search_bind_password" => {
                cfg.ldap_search_bind_password = Some(json_string(&value, &key)?)
            }
            "ldap_user_search_base" => {
                cfg.ldap_user_search_base = Some(json_string(&value, &key)?)
            }
            "ldap_user_search_filter" => {
                cfg.ldap_user_search_filter = Some(json_string(&value, &key)?)
            }
            "ldap_user_groups_attribute" => {
                cfg.ldap_user_groups_attribute = Some(json_string(&value, &key)?)
            }
            "ldap_group_search_base" => {
                cfg.ldap_group_search_base = Some(json_string(&value, &key)?)
            }
            "ldap_group_search_filter" => {
                cfg.ldap_group_search_filter = Some(json_string(&value, &key)?)
            }
            "ldap_group_attribute" => {
                cfg.ldap_group_attribute = Some(json_string(&value, &key)?)
            }
            "ldap_group_roles" => cfg.ldap_group_roles = json_string_map(&value, &key)?,
            "ldap_group_tenants" => cfg.ldap_group_tenants = json_string_map(&value, &key)?,
            "ldap_tenant_attribute" => {
                cfg.ldap_tenant_attribute = Some(json_string(&value, &key)?)
            }
            "ldap_page_size" => cfg.ldap_page_size = Some(json_u64(&value, &key)?),
            "ldap_max_search_entries" => {
                cfg.ldap_max_search_entries = Some(json_u64(&value, &key)?)
            }
            "ldap_max_search_pages" => {
                cfg.ldap_max_search_pages = Some(json_u64(&value, &key)?)
            }
            "ldap_follow_referrals" => cfg.ldap_follow_referrals = json_bool(&value, &key)?,
            "data_key_file" => {
                cfg.data_key_file = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "data_key_env" => cfg.data_key_env = Some(json_string(&value, &key)?),
            "ha_key_file" => {
                cfg.ha_key_file = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "ha_key_env" => cfg.ha_key_env = Some(json_string(&value, &key)?),
            "data_cipher" => cfg.data_cipher = Some(json_string(&value, &key)?),
            "fips_mode" => cfg.fips_mode = json_bool(&value, &key)?,
            "require_auth" => cfg.require_auth = json_bool(&value, &key)?,
            "api_keys_file" => {
                cfg.api_keys_file = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "audit_file" => cfg.audit_file = Some(PathBuf::from(json_string(&value, &key)?)),
            "audit_max_entries" => {
                cfg.audit_max_entries = Some(json_u64(&value, &key)?)
            }
            "quota_file" => cfg.quota_file = Some(PathBuf::from(json_string(&value, &key)?)),
            "metrics_file" => {
                cfg.metrics_file = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "max_connections" => cfg.max_connections = Some(json_u64(&value, &key)?),
            "max_pending_queries" => {
                cfg.max_pending_queries = Some(json_u64(&value, &key)?)
            }
            "read_timeout_ms" => cfg.read_timeout_ms = Some(json_u64(&value, &key)?),
            "write_timeout_ms" => cfg.write_timeout_ms = Some(json_u64(&value, &key)?),
            "idle_timeout_ms" => cfg.idle_timeout_ms = Some(json_u64(&value, &key)?),
            "shutdown_grace_ms" => cfg.shutdown_grace_ms = Some(json_u64(&value, &key)?),
            "auth_max_failures" => cfg.auth_max_failures = Some(json_u64(&value, &key)?),
            "auth_failure_window_secs" => {
                cfg.auth_failure_window_secs = Some(json_u64(&value, &key)?)
            }
            "auth_lockout_secs" => cfg.auth_lockout_secs = Some(json_u64(&value, &key)?),
            "online_backup_repo" => {
                cfg.online_backup_repo = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "online_backup_prefix" => {
                cfg.online_backup_prefix = Some(json_string(&value, &key)?)
            }
            "online_backup_incremental" => {
                cfg.online_backup_incremental = Some(json_bool(&value, &key)?)
            }
            "online_backup_async" => {
                cfg.online_backup_async = Some(json_bool(&value, &key)?)
            }
            "online_backup_max_jobs" => {
                cfg.online_backup_max_jobs = Some(json_u64(&value, &key)?)
            }
            "online_backup_jobs_file" => {
                cfg.online_backup_jobs_file =
                    Some(PathBuf::from(json_string(&value, &key)?))
            }
            "online_backup_key_file" => {
                cfg.online_backup_key_file = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "online_backup_key_env" => {
                cfg.online_backup_key_env = Some(json_string(&value, &key)?)
            }
            "ha_role" => cfg.ha_role = Some(json_string(&value, &key)?),
            "ha_node_id" => cfg.ha_node_id = Some(json_string(&value, &key)?),
            "ha_listen" => cfg.ha_listen = Some(json_string(&value, &key)?),
            "ha_peers" => match value {
                JsonValue::Array(items) => {
                    for item in items {
                        cfg.ha_peers.push(json_string(&item, "ha_peers[]")?);
                    }
                }
                _ => return Err("config key \"ha_peers\" must be an array of strings".to_string()),
            },
            "ha_primary_addr" => {
                cfg.ha_primary_addr = Some(json_string(&value, &key)?)
            }
            "ha_sync_replicas" => {
                cfg.ha_sync_replicas = Some(json_u64(&value, &key)?)
            }
            "ha_promote" => cfg.ha_promote = json_bool(&value, &key)?,
            "ha_force_promote" => cfg.ha_force_promote = json_bool(&value, &key)?,
            "ha_quorum_timeout_ms" => {
                cfg.ha_quorum_timeout_ms = Some(json_u64(&value, &key)?)
            }
            "ha_io_timeout_ms" => cfg.ha_io_timeout_ms = Some(json_u64(&value, &key)?),
            "ha_token" => cfg.ha_token = Some(json_string(&value, &key)?),
            "ha_token_file" => {
                cfg.ha_token_file = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "ha_token_env" => cfg.ha_token_env = Some(json_string(&value, &key)?),
            "ha_tls_cert" => cfg.ha_tls_cert = Some(PathBuf::from(json_string(&value, &key)?)),
            "ha_tls_key" => cfg.ha_tls_key = Some(PathBuf::from(json_string(&value, &key)?)),
            "ha_tls_ca" => cfg.ha_tls_ca = Some(PathBuf::from(json_string(&value, &key)?)),
            "ha_tls_require" => cfg.ha_tls_require = json_bool(&value, &key)?,
            "ha_tls_client_cert" => {
                cfg.ha_tls_client_cert = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "ha_tls_client_key" => {
                cfg.ha_tls_client_key = Some(PathBuf::from(json_string(&value, &key)?))
            }
            "ha_tls_server_name" => {
                cfg.ha_tls_server_name = Some(json_string(&value, &key)?)
            }
            "ha_compact_after_entries" => {
                cfg.ha_compact_after_entries = Some(json_u64(&value, &key)?)
            }
            "ha_compact_after_bytes" => {
                cfg.ha_compact_after_bytes = Some(json_u64(&value, &key)?)
            }
            "ha_auto_election" => cfg.ha_auto_election = json_bool(&value, &key)?,
            "ha_election_timeout_ms" => {
                cfg.ha_election_timeout_ms = Some(json_u64(&value, &key)?)
            }
            "ha_heartbeat_interval_ms" => {
                cfg.ha_heartbeat_interval_ms = Some(json_u64(&value, &key)?)
            }
            "ha_leader_lease_ms" => {
                cfg.ha_leader_lease_ms = Some(json_u64(&value, &key)?)
            }
            "ha_read_max_staleness_ms" => {
                cfg.ha_read_max_staleness_ms = Some(json_u64(&value, &key)?)
            }
            "online_backup_cipher" => {
                cfg.online_backup_cipher = Some(json_string(&value, &key)?)
            }
            "online_backup_kms_url" => {
                cfg.online_backup_kms_url = Some(json_string(&value, &key)?)
            }
            "online_backup_kms_timeout_ms" => {
                cfg.online_backup_kms_timeout_ms = Some(json_u64(&value, &key)?)
            }
            "online_backup_kms_token_env" => {
                cfg.online_backup_kms_token_env = Some(json_string(&value, &key)?)
            }
            "online_backup_fips_mode" => {
                cfg.online_backup_fips_mode = json_bool(&value, &key)?
            }
            "online_backup_kms_attestation_provider" => {
                cfg.online_backup_kms_attestation_provider = Some(json_string(&value, &key)?)
            }
            "online_backup_kms_attestation_module" => {
                cfg.online_backup_kms_attestation_module = Some(json_string(&value, &key)?)
            }
            "online_backup_kms_attestation_certificate" => {
                cfg.online_backup_kms_attestation_certificate = Some(json_string(&value, &key)?)
            }
            other => return Err(format!("unknown config key: {other}")),
        }
    }
    Ok(cfg)
}

fn require_value(args: &[String], i: &mut usize, flag: &str) -> Result<String, String> {
    *i += 1;
    args.get(*i)
        .cloned()
        .ok_or_else(|| format!("missing value for {flag}"))
}

pub fn parse_serve_args(args: &[String]) -> Result<ServeConfig, String> {
    let mut config_path: Option<PathBuf> = None;
    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "--config" => {
                let value = require_value(args, &mut i, "--config")?;
                if config_path.replace(PathBuf::from(value)).is_some() {
                    return Err("--config may only be specified once".to_string());
                }
            }
            "-h" | "--help" => {
                crate::print_usage();
                std::process::exit(0);
            }
            _ => {}
        }
        i += 1;
    }

    let mut cfg = match &config_path {
        Some(path) => {
            let text = fs::read_to_string(path)
                .map_err(|e| format!("failed to read config {}: {e}", path.display()))?;
            parse_config_json(&text)
                .map_err(|e| format!("invalid config {}: {e}", path.display()))?
        }
        None => ServeConfig::default(),
    };

    let mut cli_users_seen = false;
    let mut cli_ldap_group_roles_seen = false;
    let mut cli_ldap_group_tenants_seen = false;
    i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--config" => {
                let _ = require_value(args, &mut i, "--config")?;
            }
            "--addr" => cfg.addr = require_value(args, &mut i, "--addr")?,
            "--data-dir" => {
                cfg.data_dir = PathBuf::from(require_value(args, &mut i, "--data-dir")?)
            }
            "--profile" => cfg.profile = Some(require_value(args, &mut i, "--profile")?),
            "--sql-http-addr" => {
                cfg.sql_http_addr = Some(require_value(args, &mut i, "--sql-http-addr")?)
            }
            "--sql-http-token" => {
                cfg.sql_http_token = Some(require_value(args, &mut i, "--sql-http-token")?)
            }
            "--sql-http-token-file" => {
                cfg.sql_http_token_file = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--sql-http-token-file",
                )?))
            }
            "--sql-http-token-env" => {
                cfg.sql_http_token_env =
                    Some(require_value(args, &mut i, "--sql-http-token-env")?)
            }
            "--sql-http-read-only" => cfg.sql_http_read_only = true,
            "--sql-http-max-request-bytes" => {
                let val = require_value(args, &mut i, "--sql-http-max-request-bytes")?;
                cfg.sql_http_max_request_bytes = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --sql-http-max-request-bytes value: {val}")
                })?);
            }
            "--sql-http-max-sql-bytes" => {
                let val = require_value(args, &mut i, "--sql-http-max-sql-bytes")?;
                cfg.sql_http_max_sql_bytes = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --sql-http-max-sql-bytes value: {val}")
                })?);
            }
            "--sql-http-max-result-rows" => {
                let val = require_value(args, &mut i, "--sql-http-max-result-rows")?;
                cfg.sql_http_max_result_rows = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --sql-http-max-result-rows value: {val}")
                })?);
            }
            "--sql-http-max-response-bytes" => {
                let val = require_value(args, &mut i, "--sql-http-max-response-bytes")?;
                cfg.sql_http_max_response_bytes = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --sql-http-max-response-bytes value: {val}")
                })?);
            }
            "--sql-http-max-statements" => {
                let val = require_value(args, &mut i, "--sql-http-max-statements")?;
                cfg.sql_http_max_statements = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --sql-http-max-statements value: {val}")
                })?);
            }
            "--cluster-http-addr" => {
                cfg.cluster_http_addr = Some(require_value(args, &mut i, "--cluster-http-addr")?)
            }
            "--cluster-shard-count" => {
                let val = require_value(args, &mut i, "--cluster-shard-count")?;
                cfg.cluster_shard_count = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --cluster-shard-count value: {val}")
                })?);
            }
            "--cluster-data-dir" => {
                cfg.cluster_data_dir = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--cluster-data-dir",
                )?))
            }
            "--cluster-shard-dir" => {
                cfg.cluster_shard_dirs.push(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--cluster-shard-dir",
                )?))
            }
            "--cluster-coordinator-dir" => {
                cfg.cluster_coordinator_dirs.push(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--cluster-coordinator-dir",
                )?))
            }
            "--cluster-pg-addr" => {
                cfg.cluster_pg_addr = Some(require_value(args, &mut i, "--cluster-pg-addr")?)
            }
            "--cluster-control-addr" => {
                cfg.cluster_control_addr =
                    Some(require_value(args, &mut i, "--cluster-control-addr")?)
            }
            "--cluster-node-id" => {
                let val = require_value(args, &mut i, "--cluster-node-id")?;
                cfg.cluster_node_id = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --cluster-node-id value: {val}")
                })?);
            }
            "--cluster-peer" => {
                cfg.cluster_peers
                    .push(require_value(args, &mut i, "--cluster-peer")?)
            }
            "--cluster-token" => {
                cfg.cluster_token = Some(require_value(args, &mut i, "--cluster-token")?)
            }
            "--cluster-token-file" => {
                cfg.cluster_token_file = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--cluster-token-file",
                )?))
            }
            "--cluster-token-env" => {
                cfg.cluster_token_env =
                    Some(require_value(args, &mut i, "--cluster-token-env")?)
            }
            "--cluster-control-data-dir" => {
                cfg.cluster_control_data_dir = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--cluster-control-data-dir",
                )?))
            }
            "--cluster-shard-replica" => {
                cfg.cluster_shard_replicas
                    .push(require_value(args, &mut i, "--cluster-shard-replica")?)
            }
            "--cluster-replica-token" => {
                cfg.cluster_replica_token =
                    Some(require_value(args, &mut i, "--cluster-replica-token")?)
            }
            "--cluster-replica-token-file" => {
                cfg.cluster_replica_token_file = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--cluster-replica-token-file",
                )?))
            }
            "--cluster-replica-token-env" => {
                cfg.cluster_replica_token_env =
                    Some(require_value(args, &mut i, "--cluster-replica-token-env")?)
            }
            "--cluster-tls-ca" => {
                cfg.cluster_tls_ca = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--cluster-tls-ca",
                )?))
            }
            "--analytics-addr" => {
                cfg.analytics_addr = Some(require_value(args, &mut i, "--analytics-addr")?)
            }
            "--analytics-token" => {
                cfg.analytics_token = Some(require_value(args, &mut i, "--analytics-token")?)
            }
            "--analytics-token-file" => {
                cfg.analytics_token_file = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--analytics-token-file",
                )?))
            }
            "--analytics-token-env" => {
                cfg.analytics_token_env =
                    Some(require_value(args, &mut i, "--analytics-token-env")?)
            }
            "--sync-addr" => cfg.sync_addr = Some(require_value(args, &mut i, "--sync-addr")?),
            "--sync-data-dir" => {
                cfg.sync_data_dir = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--sync-data-dir",
                )?))
            }
            "--sync-static-root" => {
                cfg.sync_static_root = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--sync-static-root",
                )?))
            }
            "--sync-token" => {
                cfg.sync_token = Some(require_value(args, &mut i, "--sync-token")?)
            }
            "--sync-token-file" => {
                cfg.sync_token_file = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--sync-token-file",
                )?))
            }
            "--sync-token-env" => {
                cfg.sync_token_env = Some(require_value(args, &mut i, "--sync-token-env")?)
            }
            "--sync-tls-cert" => {
                cfg.sync_tls_cert = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--sync-tls-cert",
                )?))
            }
            "--sync-tls-key" => {
                cfg.sync_tls_key = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--sync-tls-key",
                )?))
            }
            "--sync-tls-ca" => {
                cfg.sync_tls_ca = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--sync-tls-ca",
                )?))
            }
            "--sync-tls-require" => cfg.sync_tls_require = true,
            "--sync-auth-max-failures" => {
                cfg.sync_auth_max_failures = Some(
                    require_value(args, &mut i, "--sync-auth-max-failures")?
                        .parse::<u64>()
                        .map_err(|_| "invalid --sync-auth-max-failures value".to_string())?,
                )
            }
            "--sync-auth-failure-window-secs" => {
                cfg.sync_auth_failure_window_secs = Some(
                    require_value(args, &mut i, "--sync-auth-failure-window-secs")?
                        .parse::<u64>()
                        .map_err(|_| {
                            "invalid --sync-auth-failure-window-secs value".to_string()
                        })?,
                )
            }
            "--sync-auth-lockout-secs" => {
                cfg.sync_auth_lockout_secs = Some(
                    require_value(args, &mut i, "--sync-auth-lockout-secs")?
                        .parse::<u64>()
                        .map_err(|_| "invalid --sync-auth-lockout-secs value".to_string())?,
                )
            }
            "--maintenance-interval-ms" => {
                let val = require_value(args, &mut i, "--maintenance-interval-ms")?;
                cfg.maintenance_interval_ms = val.parse::<u64>().map_err(|_| {
                    format!("invalid --maintenance-interval-ms value: {val}")
                })?;
            }
            "--state-flush-interval-ms" => {
                let val = require_value(args, &mut i, "--state-flush-interval-ms")?;
                cfg.state_flush_interval_ms = val.parse::<u64>().map_err(|_| {
                    format!("invalid --state-flush-interval-ms value: {val}")
                })?;
            }
            "--admin-addr" => cfg.admin_addr = Some(require_value(args, &mut i, "--admin-addr")?),
            "--admin-token" => {
                cfg.admin_token = Some(require_value(args, &mut i, "--admin-token")?)
            }
            "--admin-token-file" => {
                cfg.admin_token_file = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--admin-token-file",
                )?))
            }
            "--admin-token-env" => {
                cfg.admin_token_env =
                    Some(require_value(args, &mut i, "--admin-token-env")?)
            }
            "--admin-tokens-file" => {
                cfg.admin_tokens_file = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--admin-tokens-file",
                )?))
            }
            "--admin-readonly-token" => {
                cfg.admin_tokens.push(ServeAdminTokenSpec {
                    token: Some(require_value(args, &mut i, "--admin-readonly-token")?),
                    token_env: None,
                    token_file: None,
                    scopes: vec!["read".to_string()],
                    label: Some("readonly".to_string()),
                });
            }
            "--admin-tls-cert" => {
                cfg.admin_tls_cert = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--admin-tls-cert",
                )?))
            }
            "--admin-tls-key" => {
                cfg.admin_tls_key = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--admin-tls-key",
                )?))
            }
            "--tls-cert" => {
                cfg.tls_cert = Some(PathBuf::from(require_value(args, &mut i, "--tls-cert")?))
            }
            "--tls-key" => {
                cfg.tls_key = Some(PathBuf::from(require_value(args, &mut i, "--tls-key")?))
            }
            "--require-tls" => cfg.require_tls = Some(true),
            "--user" => {
                if !cli_users_seen {
                    cfg.users.clear();
                    cli_users_seen = true;
                }
                cfg.users.push(require_value(args, &mut i, "--user")?);
            }
            "--user-file" => {
                cfg.user_file = Some(PathBuf::from(require_value(args, &mut i, "--user-file")?))
            }
            "--jwt-hs256-secret" => {
                cfg.jwt_hs256_secret =
                    Some(require_value(args, &mut i, "--jwt-hs256-secret")?)
            }
            "--jwt-hs256-secret-file" => {
                cfg.jwt_hs256_secret_file = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--jwt-hs256-secret-file",
                )?))
            }
            "--jwks-file" => {
                cfg.jwks_file = Some(PathBuf::from(require_value(args, &mut i, "--jwks-file")?))
            }
            "--oidc-discovery-url" => {
                cfg.oidc_discovery_url =
                    Some(require_value(args, &mut i, "--oidc-discovery-url")?)
            }
            "--oidc-tls-ca-file" => {
                cfg.oidc_tls_ca_file = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--oidc-tls-ca-file",
                )?))
            }
            "--oidc-system-roots" => cfg.oidc_system_roots = true,
            "--oidc-http-proxy" => {
                cfg.oidc_http_proxy = Some(require_value(args, &mut i, "--oidc-http-proxy")?)
            }
            "--oidc-https-proxy" => {
                cfg.oidc_https_proxy = Some(require_value(args, &mut i, "--oidc-https-proxy")?)
            }
            "--oidc-background-refresh-secs" => {
                let val = require_value(args, &mut i, "--oidc-background-refresh-secs")?;
                cfg.oidc_background_refresh_secs = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --oidc-background-refresh-secs value: {val}")
                })?);
            }
            "--jwt-issuer" => {
                cfg.jwt_issuer = Some(require_value(args, &mut i, "--jwt-issuer")?)
            }
            "--jwt-audience" => {
                cfg.jwt_audience = Some(require_value(args, &mut i, "--jwt-audience")?)
            }
            "--ldap-url" => cfg.ldap_url = Some(require_value(args, &mut i, "--ldap-url")?),
            "--ldap-base-dn" => {
                cfg.ldap_base_dn = Some(require_value(args, &mut i, "--ldap-base-dn")?)
            }
            "--ldap-tls-mode" => {
                cfg.ldap_tls_mode = Some(require_value(args, &mut i, "--ldap-tls-mode")?)
            }
            "--ldap-tls-ca-file" => {
                cfg.ldap_tls_ca_file = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--ldap-tls-ca-file",
                )?))
            }
            "--ldap-tls-system-roots" => cfg.ldap_tls_system_roots = true,
            "--ldap-tls-client-cert" => {
                cfg.ldap_tls_client_cert = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--ldap-tls-client-cert",
                )?))
            }
            "--ldap-tls-client-key" => {
                cfg.ldap_tls_client_key = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--ldap-tls-client-key",
                )?))
            }
            "--ldap-tls-server-name" => {
                cfg.ldap_tls_server_name =
                    Some(require_value(args, &mut i, "--ldap-tls-server-name")?)
            }
            "--ldap-sasl" => cfg.ldap_sasl = Some(require_value(args, &mut i, "--ldap-sasl")?),
            "--ldap-connect-timeout-secs" => {
                let val = require_value(args, &mut i, "--ldap-connect-timeout-secs")?;
                cfg.ldap_connect_timeout_secs = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --ldap-connect-timeout-secs value: {val}")
                })?);
            }
            "--ldap-io-timeout-secs" => {
                let val = require_value(args, &mut i, "--ldap-io-timeout-secs")?;
                cfg.ldap_io_timeout_secs = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --ldap-io-timeout-secs value: {val}")
                })?);
            }
            "--ldap-bind-dn-template" => {
                cfg.ldap_bind_dn_template =
                    Some(require_value(args, &mut i, "--ldap-bind-dn-template")?)
            }
            "--ldap-search-bind-dn" => {
                cfg.ldap_search_bind_dn =
                    Some(require_value(args, &mut i, "--ldap-search-bind-dn")?)
            }
            "--ldap-search-bind-password" => {
                cfg.ldap_search_bind_password =
                    Some(require_value(args, &mut i, "--ldap-search-bind-password")?)
            }
            "--ldap-user-search-base" => {
                cfg.ldap_user_search_base =
                    Some(require_value(args, &mut i, "--ldap-user-search-base")?)
            }
            "--ldap-user-search-filter" => {
                cfg.ldap_user_search_filter =
                    Some(require_value(args, &mut i, "--ldap-user-search-filter")?)
            }
            "--ldap-user-groups-attribute" => {
                cfg.ldap_user_groups_attribute = Some(require_value(
                    args,
                    &mut i,
                    "--ldap-user-groups-attribute",
                )?)
            }
            "--ldap-group-search-base" => {
                cfg.ldap_group_search_base =
                    Some(require_value(args, &mut i, "--ldap-group-search-base")?)
            }
            "--ldap-group-search-filter" => {
                cfg.ldap_group_search_filter =
                    Some(require_value(args, &mut i, "--ldap-group-search-filter")?)
            }
            "--ldap-group-attribute" => {
                cfg.ldap_group_attribute =
                    Some(require_value(args, &mut i, "--ldap-group-attribute")?)
            }
            "--ldap-group-role" => {
                if !cli_ldap_group_roles_seen {
                    cfg.ldap_group_roles.clear();
                    cli_ldap_group_roles_seen = true;
                }
                let raw = require_value(args, &mut i, "--ldap-group-role")?;
                let (group, role) = raw
                    .split_once('=')
                    .ok_or_else(|| format!("invalid --ldap-group-role value (expected group=role): {raw}"))?;
                if group.is_empty() || role.is_empty() {
                    return Err(format!(
                        "invalid --ldap-group-role value (expected group=role): {raw}"
                    ));
                }
                cfg.ldap_group_roles.insert(group.to_string(), role.to_string());
            }
            "--ldap-group-tenant" => {
                if !cli_ldap_group_tenants_seen {
                    cfg.ldap_group_tenants.clear();
                    cli_ldap_group_tenants_seen = true;
                }
                let raw = require_value(args, &mut i, "--ldap-group-tenant")?;
                let (group, tenant) = raw.split_once('=').ok_or_else(|| {
                    format!("invalid --ldap-group-tenant value (expected group=tenant): {raw}")
                })?;
                if group.is_empty() || tenant.is_empty() {
                    return Err(format!(
                        "invalid --ldap-group-tenant value (expected group=tenant): {raw}"
                    ));
                }
                cfg.ldap_group_tenants
                    .insert(group.to_string(), tenant.to_string());
            }
            "--ldap-tenant-attribute" => {
                cfg.ldap_tenant_attribute =
                    Some(require_value(args, &mut i, "--ldap-tenant-attribute")?)
            }
            "--ldap-page-size" => {
                let val = require_value(args, &mut i, "--ldap-page-size")?;
                cfg.ldap_page_size = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --ldap-page-size value: {val}")
                })?);
            }
            "--ldap-max-search-entries" => {
                let val = require_value(args, &mut i, "--ldap-max-search-entries")?;
                cfg.ldap_max_search_entries = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --ldap-max-search-entries value: {val}")
                })?);
            }
            "--ldap-max-search-pages" => {
                let val = require_value(args, &mut i, "--ldap-max-search-pages")?;
                cfg.ldap_max_search_pages = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --ldap-max-search-pages value: {val}")
                })?);
            }
            "--ldap-follow-referrals" => cfg.ldap_follow_referrals = true,
            "--data-key-file" => {
                cfg.data_key_file = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--data-key-file",
                )?))
            }
            "--data-key-env" => {
                cfg.data_key_env = Some(require_value(args, &mut i, "--data-key-env")?)
            }
            "--ha-key-file" => {
                cfg.ha_key_file = Some(PathBuf::from(require_value(args, &mut i, "--ha-key-file")?))
            }
            "--ha-key-env" => {
                cfg.ha_key_env = Some(require_value(args, &mut i, "--ha-key-env")?)
            }
            "--data-cipher" => {
                cfg.data_cipher = Some(require_value(args, &mut i, "--data-cipher")?)
            }
            "--fips-mode" => cfg.fips_mode = true,
            "--require-auth" => cfg.require_auth = true,
            "--api-keys-file" => {
                cfg.api_keys_file = Some(PathBuf::from(require_value(args, &mut i, "--api-keys-file")?))
            }
            "--audit-file" => {
                cfg.audit_file = Some(PathBuf::from(require_value(args, &mut i, "--audit-file")?))
            }
            "--audit-max-entries" => {
                let val = require_value(args, &mut i, "--audit-max-entries")?;
                cfg.audit_max_entries = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --audit-max-entries value: {val}")
                })?);
            }
            "--quota-file" => {
                cfg.quota_file = Some(PathBuf::from(require_value(args, &mut i, "--quota-file")?))
            }
            "--metrics-file" => {
                cfg.metrics_file = Some(PathBuf::from(require_value(args, &mut i, "--metrics-file")?))
            }
            "--max-connections" => {
                let val = require_value(args, &mut i, "--max-connections")?;
                cfg.max_connections = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --max-connections value: {val}")
                })?);
            }
            "--max-pending-queries" => {
                let val = require_value(args, &mut i, "--max-pending-queries")?;
                cfg.max_pending_queries = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --max-pending-queries value: {val}")
                })?);
            }
            "--auth-max-failures" => {
                let val = require_value(args, &mut i, "--auth-max-failures")?;
                cfg.auth_max_failures = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --auth-max-failures value: {val}")
                })?);
            }
            "--auth-failure-window-secs" => {
                let val = require_value(args, &mut i, "--auth-failure-window-secs")?;
                cfg.auth_failure_window_secs = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --auth-failure-window-secs value: {val}")
                })?);
            }
            "--auth-lockout-secs" => {
                let val = require_value(args, &mut i, "--auth-lockout-secs")?;
                cfg.auth_lockout_secs = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --auth-lockout-secs value: {val}")
                })?);
            }
            "--read-timeout-ms" => {
                let val = require_value(args, &mut i, "--read-timeout-ms")?;
                cfg.read_timeout_ms = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --read-timeout-ms value: {val}")
                })?);
            }
            "--write-timeout-ms" => {
                let val = require_value(args, &mut i, "--write-timeout-ms")?;
                cfg.write_timeout_ms = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --write-timeout-ms value: {val}")
                })?);
            }
            "--idle-timeout-ms" => {
                let val = require_value(args, &mut i, "--idle-timeout-ms")?;
                cfg.idle_timeout_ms = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --idle-timeout-ms value: {val}")
                })?);
            }
            "--shutdown-grace-ms" => {
                let val = require_value(args, &mut i, "--shutdown-grace-ms")?;
                cfg.shutdown_grace_ms = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --shutdown-grace-ms value: {val}")
                })?);
            }
            "--online-backup-repo" => {
                cfg.online_backup_repo = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--online-backup-repo",
                )?))
            }
            "--online-backup-prefix" => {
                cfg.online_backup_prefix =
                    Some(require_value(args, &mut i, "--online-backup-prefix")?)
            }
            "--online-backup-incremental" => cfg.online_backup_incremental = Some(true),
            "--online-backup-async" => cfg.online_backup_async = Some(true),
            "--online-backup-max-jobs" => {
                let val = require_value(args, &mut i, "--online-backup-max-jobs")?;
                cfg.online_backup_max_jobs = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --online-backup-max-jobs value: {val}")
                })?);
            }
            "--online-backup-jobs-file" => {
                cfg.online_backup_jobs_file = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--online-backup-jobs-file",
                )?))
            }
            "--online-backup-key-file" => {
                cfg.online_backup_key_file = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--online-backup-key-file",
                )?))
            }
            "--online-backup-key-env" => {
                cfg.online_backup_key_env =
                    Some(require_value(args, &mut i, "--online-backup-key-env")?)
            }
            "--ha-role" => cfg.ha_role = Some(require_value(args, &mut i, "--ha-role")?),
            "--ha-node-id" => {
                cfg.ha_node_id = Some(require_value(args, &mut i, "--ha-node-id")?)
            }
            "--ha-listen" => {
                cfg.ha_listen = Some(require_value(args, &mut i, "--ha-listen")?)
            }
            "--ha-peer" => {
                cfg.ha_peers.push(require_value(args, &mut i, "--ha-peer")?)
            }
            "--ha-primary-addr" => {
                cfg.ha_primary_addr =
                    Some(require_value(args, &mut i, "--ha-primary-addr")?)
            }
            "--ha-sync-replicas" => {
                let val = require_value(args, &mut i, "--ha-sync-replicas")?;
                cfg.ha_sync_replicas = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --ha-sync-replicas value: {val}")
                })?);
            }
            "--ha-promote" => cfg.ha_promote = true,
            "--ha-force-promote" => cfg.ha_force_promote = true,
            "--ha-quorum-timeout-ms" => {
                let val = require_value(args, &mut i, "--ha-quorum-timeout-ms")?;
                cfg.ha_quorum_timeout_ms = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --ha-quorum-timeout-ms value: {val}")
                })?);
            }
            "--ha-io-timeout-ms" => {
                let val = require_value(args, &mut i, "--ha-io-timeout-ms")?;
                cfg.ha_io_timeout_ms = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --ha-io-timeout-ms value: {val}")
                })?);
            }
            "--ha-token" => cfg.ha_token = Some(require_value(args, &mut i, "--ha-token")?),
            "--ha-token-file" => {
                cfg.ha_token_file = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--ha-token-file",
                )?))
            }
            "--ha-token-env" => {
                cfg.ha_token_env = Some(require_value(args, &mut i, "--ha-token-env")?)
            }
            "--ha-tls-cert" => {
                cfg.ha_tls_cert = Some(PathBuf::from(require_value(args, &mut i, "--ha-tls-cert")?))
            }
            "--ha-tls-key" => {
                cfg.ha_tls_key = Some(PathBuf::from(require_value(args, &mut i, "--ha-tls-key")?))
            }
            "--ha-tls-ca" => {
                cfg.ha_tls_ca = Some(PathBuf::from(require_value(args, &mut i, "--ha-tls-ca")?))
            }
            "--ha-tls-require" => cfg.ha_tls_require = true,
            "--ha-tls-client-cert" => {
                cfg.ha_tls_client_cert = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--ha-tls-client-cert",
                )?))
            }
            "--ha-tls-client-key" => {
                cfg.ha_tls_client_key = Some(PathBuf::from(require_value(
                    args,
                    &mut i,
                    "--ha-tls-client-key",
                )?))
            }
            "--ha-tls-server-name" => {
                cfg.ha_tls_server_name =
                    Some(require_value(args, &mut i, "--ha-tls-server-name")?)
            }
            "--ha-compact-after-entries" => {
                let val = require_value(args, &mut i, "--ha-compact-after-entries")?;
                cfg.ha_compact_after_entries = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --ha-compact-after-entries value: {val}")
                })?);
            }
            "--ha-compact-after-bytes" => {
                let val = require_value(args, &mut i, "--ha-compact-after-bytes")?;
                cfg.ha_compact_after_bytes = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --ha-compact-after-bytes value: {val}")
                })?);
            }
            "--ha-auto-election" => cfg.ha_auto_election = true,
            "--ha-election-timeout-ms" => {
                let val = require_value(args, &mut i, "--ha-election-timeout-ms")?;
                cfg.ha_election_timeout_ms = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --ha-election-timeout-ms value: {val}")
                })?);
            }
            "--ha-heartbeat-interval-ms" => {
                let val = require_value(args, &mut i, "--ha-heartbeat-interval-ms")?;
                cfg.ha_heartbeat_interval_ms = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --ha-heartbeat-interval-ms value: {val}")
                })?);
            }
            "--ha-leader-lease-ms" => {
                let val = require_value(args, &mut i, "--ha-leader-lease-ms")?;
                cfg.ha_leader_lease_ms = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --ha-leader-lease-ms value: {val}")
                })?);
            }
            "--ha-read-max-staleness-ms" => {
                let val = require_value(args, &mut i, "--ha-read-max-staleness-ms")?;
                cfg.ha_read_max_staleness_ms = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --ha-read-max-staleness-ms value: {val}")
                })?);
            }
            "--online-backup-cipher" => {
                cfg.online_backup_cipher =
                    Some(require_value(args, &mut i, "--online-backup-cipher")?)
            }
            "--online-backup-kms-url" => {
                cfg.online_backup_kms_url =
                    Some(require_value(args, &mut i, "--online-backup-kms-url")?)
            }
            "--online-backup-kms-timeout-ms" => {
                let val = require_value(args, &mut i, "--online-backup-kms-timeout-ms")?;
                cfg.online_backup_kms_timeout_ms = Some(val.parse::<u64>().map_err(|_| {
                    format!("invalid --online-backup-kms-timeout-ms value: {val}")
                })?);
            }
            "--online-backup-kms-token-env" => {
                cfg.online_backup_kms_token_env =
                    Some(require_value(args, &mut i, "--online-backup-kms-token-env")?)
            }
            "--online-backup-fips-mode" => cfg.online_backup_fips_mode = true,
            "--online-backup-kms-attestation-provider" => {
                cfg.online_backup_kms_attestation_provider = Some(require_value(
                    args,
                    &mut i,
                    "--online-backup-kms-attestation-provider",
                )?)
            }
            "--online-backup-kms-attestation-module" => {
                cfg.online_backup_kms_attestation_module = Some(require_value(
                    args,
                    &mut i,
                    "--online-backup-kms-attestation-module",
                )?)
            }
            "--online-backup-kms-attestation-certificate" => {
                cfg.online_backup_kms_attestation_certificate = Some(require_value(
                    args,
                    &mut i,
                    "--online-backup-kms-attestation-certificate",
                )?)
            }
            "--allow-insecure" => cfg.allow_insecure = true,
            "-h" | "--help" => {
                crate::print_usage();
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }

    cfg.config_path = config_path;
    cfg.reload_args = Some(args.to_vec());
    Ok(cfg)
}

// ---------------------------------------------------------------------------
// Validation and configuration building
// ---------------------------------------------------------------------------

fn split_host_port<'a>(spec: &'a str, what: &str) -> Result<(&'a str, u16), String> {
    let (host, port) = if let Some(rest) = spec.strip_prefix('[') {
        let (host, tail) = rest
            .split_once(']')
            .ok_or_else(|| format!("invalid {what} (unclosed IPv6 bracket): {spec}"))?;
        let port = tail
            .strip_prefix(':')
            .ok_or_else(|| format!("invalid {what} (missing :port): {spec}"))?;
        (host, port)
    } else {
        let (host, port) = spec
            .rsplit_once(':')
            .ok_or_else(|| format!("invalid {what} (expected host:port): {spec}"))?;
        if host.contains(':') {
            return Err(format!(
                "invalid {what} (IPv6 addresses require brackets): {spec}"
            ));
        }
        (host, port)
    };
    if host.is_empty() || host.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(format!("invalid {what} host: {spec}"));
    }
    let port = port
        .parse::<u16>()
        .map_err(|_| format!("invalid {what} port: {spec}"))?;
    Ok((host, port))
}

fn is_loopback_addr(spec: &str, what: &str) -> Result<bool, String> {
    let (host, _port) = split_host_port(spec, what)?;
    if host.eq_ignore_ascii_case("localhost") {
        return Ok(true);
    }
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        return Ok(ip.is_loopback());
    }
    Ok(false)
}

fn parse_data_key(raw: &str, source: &str) -> Result<CryptoKey, String> {
    if raw.len() != 64 {
        return Err(format!(
            "{source}: data key must be exactly 64 hex characters (got {})",
            raw.len()
        ));
    }
    if !raw.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!(
            "{source}: data key contains non-hex characters"
        ));
    }
    let mut key = [0u8; 32];
    for (i, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&raw[i * 2..i * 2 + 2], 16)
            .map_err(|_| format!("{source}: invalid hex in data key"))?;
    }
    Ok(key)
}

/// Loads an optional 64-hex XChaCha20-Poly1305 key from a file or env var with
/// caller-supplied flag names for strict, fail-closed diagnostics.
pub(crate) fn load_key_sources(
    file: Option<&Path>,
    env_var: Option<&str>,
    file_flag: &str,
    env_flag: &str,
) -> Result<Option<CryptoKey>, String> {
    match (file, env_var) {
        (Some(_), Some(_)) => Err(format!(
            "specify only one of {file_flag} or {env_flag}"
        )),
        (Some(path), None) => {
            check_secret_file_permissions(path, file_flag)?;
            let raw = fs::read_to_string(path)
                .map_err(|e| format!("failed to read {file_flag} {}: {e}", path.display()))?;
            parse_data_key(raw.trim(), &format!("{file_flag} {}", path.display())).map(Some)
        }
        (None, Some(var)) => {
            if var.is_empty() {
                return Err(format!("{env_flag} must not be empty"));
            }
            let raw = std::env::var(var)
                .map_err(|_| format!("environment variable {var} for {env_flag} is not set"))?;
            parse_data_key(raw.trim(), &format!("environment variable {var}")).map(Some)
        }
        (None, None) => Ok(None),
    }
}

/// Loads an optional 64-hex XChaCha20-Poly1305 data key from a file or env var.
/// Shared by `axion serve` and offline backup/restore/verify commands.
pub(crate) fn load_data_key_sources(
    file: Option<&Path>,
    env_var: Option<&str>,
) -> Result<Option<CryptoKey>, String> {
    load_key_sources(file, env_var, "--data-key-file", "--data-key-env")
}

fn parse_user_role(role: &str, context: &str) -> Result<PgRole, String> {
    match role {
        "read_only" => Ok(PgRole::ReadOnly),
        "read_write" => Ok(PgRole::ReadWrite),
        "admin" => Ok(PgRole::Admin),
        other => Err(format!(
            "{context}: invalid role {other:?} (expected read_only, read_write, or admin)"
        )),
    }
}

fn add_user_spec(
    auth: &mut PgAuthConfig,
    seen: &mut BTreeSet<String>,
    spec: &str,
    context: &str,
) -> Result<(), String> {
    let parts: Vec<&str> = spec.split(':').collect();
    if parts.len() != 3 {
        return Err(format!(
            "{context}: user entry must be user:role:password (got {} fields)",
            parts.len()
        ));
    }
    let (user, role, password) = (parts[0], parts[1], parts[2]);
    if user.is_empty()
        || user
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == ':')
    {
        return Err(format!("{context}: invalid or empty username"));
    }
    if password.is_empty() {
        return Err(format!("{context}: empty password for user {user:?}"));
    }
    if password.contains(['\r', '\n']) {
        return Err(format!("{context}: password for user {user:?} contains a newline"));
    }
    let role = parse_user_role(role, context)?;
    if !seen.insert(user.to_string()) {
        return Err(format!("{context}: duplicate user {user:?}"));
    }
    auth.add_user_role(user, password, role);
    Ok(())
}

/// Refuses group/world-accessible regular files for credential/key material.
/// Mirrors the `user_file` policy for all secret-bearing config file paths.
#[cfg(unix)]
pub(crate) fn check_secret_file_permissions(path: &Path, what: &str) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    let meta = fs::metadata(path)
        .map_err(|e| format!("failed to stat {what} {}: {e}", path.display()))?;
    if !meta.is_file() {
        return Err(format!("{what} {} is not a regular file", path.display()));
    }
    let mode = meta.permissions().mode() & 0o777;
    if mode & 0o077 != 0 {
        return Err(format!(
            "{what} {} has permissions {mode:04o}; refusing group/world accessible credential file (run chmod 600 {})",
            path.display(),
            path.display()
        ));
    }
    Ok(())
}

#[cfg(not(unix))]
pub(crate) fn check_secret_file_permissions(path: &Path, what: &str) -> Result<(), String> {
    let meta = fs::metadata(path)
        .map_err(|e| format!("failed to stat {what} {}: {e}", path.display()))?;
    if !meta.is_file() {
        return Err(format!("{what} {} is not a regular file", path.display()));
    }
    Ok(())
}

fn load_users(cfg: &ServeConfig) -> Result<Option<PgAuthConfig>, String> {
    let mut auth = PgAuthConfig::new();
    let mut seen = BTreeSet::new();
    let mut any = false;
    for (idx, spec) in cfg.users.iter().enumerate() {
        add_user_spec(&mut auth, &mut seen, spec, &format!("users[{idx}]"))?;
        any = true;
    }
    if let Some(path) = &cfg.user_file {
        check_secret_file_permissions(path, "user_file")?;
        let text = fs::read_to_string(path)
            .map_err(|e| format!("failed to read user_file {}: {e}", path.display()))?;
        for (idx, raw) in text.lines().enumerate() {
            let line = raw.trim_end_matches('\r');
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            add_user_spec(
                &mut auth,
                &mut seen,
                trimmed,
                &format!("{}:{}", path.display(), idx + 1),
            )?;
            any = true;
        }
    }
    Ok(any.then_some(auth))
}

fn load_jwt(cfg: &ServeConfig) -> Result<Option<JwtConfig>, String> {
    let secret_both =
        cfg.jwt_hs256_secret.is_some() && cfg.jwt_hs256_secret_file.is_some();
    if secret_both {
        return Err(
            "specify only one of jwt_hs256_secret or jwt_hs256_secret_file".to_string(),
        );
    }
    let jwt_requested = cfg.jwt_hs256_secret.is_some()
        || cfg.jwt_hs256_secret_file.is_some()
        || cfg.jwks_file.is_some()
        || cfg.oidc_discovery_url.is_some()
        || cfg.oidc_tls_ca_file.is_some()
        || cfg.oidc_system_roots
        || cfg.oidc_http_proxy.is_some()
        || cfg.oidc_https_proxy.is_some()
        || cfg.oidc_background_refresh_secs.is_some()
        || cfg.jwt_issuer.is_some()
        || cfg.jwt_audience.is_some();
    if !jwt_requested {
        return Ok(None);
    }

    let mut jwt = JwtConfig::new();
    if let Some(secret) = &cfg.jwt_hs256_secret {
        if secret.is_empty() {
            return Err("jwt_hs256_secret must not be empty".to_string());
        }
        jwt = jwt.with_hs256_secret(secret.as_bytes().to_vec());
    }
    if let Some(path) = &cfg.jwt_hs256_secret_file {
        check_secret_file_permissions(path, "jwt_hs256_secret_file")?;
        let raw = fs::read_to_string(path)
            .map_err(|e| format!("failed to read jwt_hs256_secret_file {}: {e}", path.display()))?;
        let secret = raw.trim_end_matches(['\r', '\n']);
        if secret.is_empty() {
            return Err(format!(
                "jwt_hs256_secret_file {} is empty",
                path.display()
            ));
        }
        jwt = jwt.with_hs256_secret(secret.as_bytes().to_vec());
    }
    if let Some(path) = &cfg.jwks_file {
        check_secret_file_permissions(path, "jwks_file")?;
        let text = fs::read_to_string(path)
            .map_err(|e| format!("failed to read jwks_file {}: {e}", path.display()))?;
        jwt = jwt.with_jwks_json(&text)
            .map_err(|e| format!("invalid jwks_file {}: {e}", path.display()))?;
    }
    if let Some(issuer) = &cfg.jwt_issuer {
        if issuer.is_empty() {
            return Err("jwt_issuer must not be empty".to_string());
        }
        jwt = jwt.with_issuer(issuer.clone());
    }
    if let Some(audience) = &cfg.jwt_audience {
        if audience.is_empty() {
            return Err("jwt_audience must not be empty".to_string());
        }
        jwt = jwt.with_audience(audience.clone());
    }
    if let Some(url) = &cfg.oidc_discovery_url {
        if url.is_empty() {
            return Err("oidc_discovery_url must not be empty".to_string());
        }
        let mut oidc = OidcConfig::discovery(url.clone());
        if let Some(issuer) = &cfg.jwt_issuer {
            oidc = oidc.with_issuer(issuer.clone());
        }
        if let Some(path) = &cfg.oidc_tls_ca_file {
            let pem = fs::read(path).map_err(|e| {
                format!("failed to read oidc_tls_ca_file {}: {e}", path.display())
            })?;
            oidc = oidc.with_tls_ca_pem(&pem).map_err(|e| {
                format!("invalid oidc_tls_ca_file {}: {e}", path.display())
            })?;
        }
        if cfg.oidc_system_roots {
            // Explicit oidc_tls_ca_file wins; system roots are a fallback.
            oidc = oidc
                .with_system_roots()
                .map_err(|e| format!("invalid oidc_system_roots: {e}"))?;
        }
        if let Some(proxy) = &cfg.oidc_http_proxy {
            oidc = oidc.with_http_proxy(proxy.clone());
        }
        if let Some(proxy) = &cfg.oidc_https_proxy {
            oidc = oidc.with_https_proxy(proxy.clone());
        }
        if let Some(secs) = cfg.oidc_background_refresh_secs {
            oidc = oidc.with_background_refresh(Duration::from_secs(secs));
        }
        jwt = jwt.with_oidc(oidc);
    } else if cfg.oidc_tls_ca_file.is_some()
        || cfg.oidc_system_roots
        || cfg.oidc_http_proxy.is_some()
        || cfg.oidc_https_proxy.is_some()
        || cfg.oidc_background_refresh_secs.is_some()
    {
        return Err(
            "oidc_tls_ca_file/oidc_system_roots/oidc_http_proxy/oidc_https_proxy/oidc_background_refresh_secs require oidc_discovery_url"
                .to_string(),
        );
    }
    if !jwt.has_keys() {
        return Err(
            "JWT/OIDC settings require at least one of jwt_hs256_secret, jwt_hs256_secret_file, jwks_file, or oidc_discovery_url"
                .to_string(),
        );
    }
    Ok(Some(jwt))
}

fn ldap_config_string(value: &Option<String>, key: &str) -> Result<Option<String>, String> {
    match value {
        Some(text) => {
            if text.is_empty() {
                return Err(format!("{key} must not be empty"));
            }
            if text.contains(['\0', '\r', '\n']) {
                return Err(format!("{key} must not contain NUL or newline characters"));
            }
            Ok(Some(text.clone()))
        }
        None => Ok(None),
    }
}

fn ldap_config_nonblank(value: &Option<String>, key: &str) -> Result<Option<String>, String> {
    let value = ldap_config_string(value, key)?;
    if let Some(text) = &value {
        if text.trim().is_empty() {
            return Err(format!("{key} must not be blank"));
        }
    }
    Ok(value)
}

fn parse_ldap_tls_mode(raw: &str) -> Result<LdapTlsMode, String> {
    match raw {
        "plain" => Ok(LdapTlsMode::Plain),
        "start_tls" => Ok(LdapTlsMode::StartTls),
        "ldaps" => Ok(LdapTlsMode::Ldaps),
        other => Err(format!(
            "invalid ldap_tls_mode {other:?} (expected plain, start_tls, or ldaps)"
        )),
    }
}

fn parse_ldap_url_config(raw: &str) -> Result<(String, LdapTlsMode), String> {
    let (rest, scheme_mode, default_port) =
        if let Some(rest) = raw.strip_prefix("ldap://") {
            (rest, LdapTlsMode::Plain, 389u16)
        } else if let Some(rest) = raw.strip_prefix("ldaps://") {
            (rest, LdapTlsMode::Ldaps, 636u16)
        } else {
            return Err(format!(
                "invalid ldap_url {raw:?} (expected ldap:// or ldaps:// URL)"
            ));
        };
    let rest = rest.strip_suffix('/').unwrap_or(rest);
    if rest.is_empty()
        || rest.contains(['/', '?', '#', '@'])
        || rest.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(format!(
            "invalid ldap_url {raw:?} (expected scheme://host[:port] without path, query, fragment, or credentials)"
        ));
    }
    let (host, port) = if let Some(after) = rest.strip_prefix('[') {
        let (host, tail) = after
            .split_once(']')
            .ok_or_else(|| format!("invalid ldap_url {raw:?} (unclosed IPv6 bracket)"))?;
        let port = if tail.is_empty() {
            default_port
        } else if let Some(port) = tail.strip_prefix(':') {
            port.parse::<u16>()
                .map_err(|_| format!("invalid ldap_url {raw:?} port"))?
        } else {
            return Err(format!("invalid ldap_url {raw:?} after IPv6 bracket"));
        };
        (host, port)
    } else if let Some((host, port)) = rest.rsplit_once(':') {
        if host.contains(':') {
            return Err(format!(
                "invalid ldap_url {raw:?} (IPv6 addresses require brackets)"
            ));
        }
        let port = port
            .parse::<u16>()
            .map_err(|_| format!("invalid ldap_url {raw:?} port"))?;
        (host, port)
    } else {
        (rest, default_port)
    };
    if host.is_empty() || host.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(format!("invalid ldap_url {raw:?} host"));
    }
    if port == 0 {
        return Err(format!("invalid ldap_url {raw:?} port must be > 0"));
    }
    let server = if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    Ok((server, scheme_mode))
}

fn validate_ldap_filter(
    template: &str,
    replacements: &[(&str, &str)],
    key: &str,
) -> Result<(), String> {
    let mut expanded = template.to_string();
    for (token, value) in replacements {
        expanded = expanded.replace(token, value);
    }
    encode_filter(&expanded)
        .map_err(|err| format!("{key}: invalid LDAP filter template: {err}"))?;
    Ok(())
}

fn load_ldap(cfg: &ServeConfig) -> Result<Option<Arc<dyn PasswordAuthenticator>>, String> {
    let requested = cfg.ldap_url.is_some()
        || cfg.ldap_base_dn.is_some()
        || cfg.ldap_tls_mode.is_some()
        || cfg.ldap_tls_ca_file.is_some()
        || cfg.ldap_tls_system_roots
        || cfg.ldap_tls_client_cert.is_some()
        || cfg.ldap_tls_client_key.is_some()
        || cfg.ldap_tls_server_name.is_some()
        || cfg.ldap_sasl.is_some()
        || cfg.ldap_connect_timeout_secs.is_some()
        || cfg.ldap_io_timeout_secs.is_some()
        || cfg.ldap_bind_dn_template.is_some()
        || cfg.ldap_search_bind_dn.is_some()
        || cfg.ldap_search_bind_password.is_some()
        || cfg.ldap_user_search_base.is_some()
        || cfg.ldap_user_search_filter.is_some()
        || cfg.ldap_user_groups_attribute.is_some()
        || cfg.ldap_group_search_base.is_some()
        || cfg.ldap_group_search_filter.is_some()
        || cfg.ldap_group_attribute.is_some()
        || !cfg.ldap_group_roles.is_empty()
        || !cfg.ldap_group_tenants.is_empty()
        || cfg.ldap_tenant_attribute.is_some()
        || cfg.ldap_page_size.is_some()
        || cfg.ldap_max_search_entries.is_some()
        || cfg.ldap_max_search_pages.is_some()
        || cfg.ldap_follow_referrals;
    if !requested {
        return Ok(None);
    }
    let url = cfg
        .ldap_url
        .as_deref()
        .ok_or_else(|| "ldap_url is required when LDAP settings are configured".to_string())?;
    if url.is_empty() {
        return Err("ldap_url must not be empty".to_string());
    }
    let (server, scheme_mode) = parse_ldap_url_config(url)?;
    let base_dn = ldap_config_nonblank(&cfg.ldap_base_dn, "ldap_base_dn")?
        .ok_or_else(|| "ldap_base_dn is required with ldap_url".to_string())?;
    let tls_mode = match &cfg.ldap_tls_mode {
        Some(raw) => {
            let mode = parse_ldap_tls_mode(raw)?;
            if scheme_mode == LdapTlsMode::Ldaps && mode != LdapTlsMode::Ldaps {
                return Err(format!(
                    "ldap_tls_mode {raw:?} conflicts with ldaps:// ldap_url (use ldap:// for start_tls/plain)"
                ));
            }
            if scheme_mode == LdapTlsMode::Plain && mode == LdapTlsMode::Ldaps {
                return Err(
                    "ldap_tls_mode \"ldaps\" requires an ldaps:// ldap_url (or use start_tls with ldap://)"
                        .to_string(),
                );
            }
            mode
        }
        None => scheme_mode,
    };
    let tls_fields_requested = cfg.ldap_tls_ca_file.is_some()
        || cfg.ldap_tls_system_roots
        || cfg.ldap_tls_client_cert.is_some()
        || cfg.ldap_tls_client_key.is_some()
        || cfg.ldap_tls_server_name.is_some();
    if tls_mode == LdapTlsMode::Plain && tls_fields_requested {
        return Err(
            "ldap_tls_* settings require ldap_tls_mode start_tls or an ldaps:// ldap_url"
                .to_string(),
        );
    }
    let sasl_plain = match cfg.ldap_sasl.as_deref() {
        None => false,
        Some("plain") => {
            if tls_mode == LdapTlsMode::Plain {
                return Err(
                    "ldap_sasl \"plain\" requires ldap_tls_mode start_tls or an ldaps:// ldap_url (refusing cleartext SASL PLAIN)"
                        .to_string(),
                );
            }
            true
        }
        Some("external") => {
            return Err(
                "ldap_sasl \"external\" is not supported (only \"plain\" over TLS is supported)"
                    .to_string(),
            )
        }
        Some(other) => {
            return Err(format!(
                "invalid ldap_sasl {other:?} (supported: plain)"
            ))
        }
    };
    let tls_server_name = ldap_config_nonblank(&cfg.ldap_tls_server_name, "ldap_tls_server_name")?;
    let client_identity = match (&cfg.ldap_tls_client_cert, &cfg.ldap_tls_client_key) {
        (None, None) => None,
        (Some(_), None) => {
            return Err("ldap_tls_client_key is required when ldap_tls_client_cert is set".to_string())
        }
        (None, Some(_)) => {
            return Err("ldap_tls_client_cert is required when ldap_tls_client_key is set".to_string())
        }
        (Some(cert_path), Some(key_path)) => {
            if cert_path.as_os_str().is_empty() || key_path.as_os_str().is_empty() {
                return Err("ldap_tls_client_cert and ldap_tls_client_key must not be empty".to_string());
            }
            let cert = fs::read(cert_path).map_err(|e| {
                format!(
                    "failed to read ldap_tls_client_cert {}: {e}",
                    cert_path.display()
                )
            })?;
            check_secret_file_permissions(key_path, "ldap_tls_client_key")?;
            let key = fs::read(key_path).map_err(|e| {
                format!("failed to read ldap_tls_client_key {}: {e}", key_path.display())
            })?;
            Some((cert, key))
        }
    };
    let tls_config = if tls_mode == LdapTlsMode::Plain {
        None
    } else if let Some(ca_path) = &cfg.ldap_tls_ca_file {
        if ca_path.as_os_str().is_empty() {
            return Err("ldap_tls_ca_file must not be empty".to_string());
        }
        let ca = fs::read(ca_path)
            .map_err(|e| format!("failed to read ldap_tls_ca_file {}: {e}", ca_path.display()))?;
        let loaded = match &client_identity {
            Some((cert, key)) => load_client_tls_config_with_identity(&ca, cert, key),
            None => load_client_tls_config(&ca),
        }
        .map_err(|e| format!("invalid LDAP TLS CA/client certificate configuration: {e}"))?;
        Some(loaded)
    } else if cfg.ldap_tls_system_roots {
        let loaded = match &client_identity {
            Some((cert, key)) => {
                load_system_client_tls_config_with_identity(Some((cert.as_slice(), key.as_slice())))
            }
            None => load_system_client_tls_config(),
        }
        .map_err(|e| format!("invalid LDAP TLS system roots/client certificate configuration: {e}"))?;
        Some(loaded)
    } else {
        return Err(
            "LDAP TLS requires ldap_tls_ca_file or ldap_tls_system_roots (explicit CA file wins; system roots read SSL_CERT_FILE or /etc/ssl/certs/ca-certificates.crt)"
                .to_string(),
        );
    };
    let connect_timeout = match cfg.ldap_connect_timeout_secs {
        Some(0) => return Err("ldap_connect_timeout_secs must be > 0".to_string()),
        Some(secs) => Duration::from_secs(secs),
        None => Duration::from_secs(5),
    };
    let io_timeout = match cfg.ldap_io_timeout_secs {
        Some(0) => return Err("ldap_io_timeout_secs must be > 0".to_string()),
        Some(secs) => Duration::from_secs(secs),
        None => Duration::from_secs(5),
    };
    let bind_dn_template = ldap_config_nonblank(&cfg.ldap_bind_dn_template, "ldap_bind_dn_template")?;
    let search_bind_dn = ldap_config_nonblank(&cfg.ldap_search_bind_dn, "ldap_search_bind_dn")?;
    let search_bind_password =
        ldap_config_string(&cfg.ldap_search_bind_password, "ldap_search_bind_password")?;
    match (&search_bind_dn, &search_bind_password) {
        (Some(_), None) => {
            return Err("ldap_search_bind_password is required with ldap_search_bind_dn".to_string())
        }
        (None, Some(_)) => {
            return Err("ldap_search_bind_dn is required with ldap_search_bind_password".to_string())
        }
        _ => {}
    }
    let user_search_base = ldap_config_nonblank(&cfg.ldap_user_search_base, "ldap_user_search_base")?;
    let user_search_filter =
        ldap_config_nonblank(&cfg.ldap_user_search_filter, "ldap_user_search_filter")?;
    let user_groups_attribute =
        ldap_config_nonblank(&cfg.ldap_user_groups_attribute, "ldap_user_groups_attribute")?;
    let group_search_base =
        ldap_config_nonblank(&cfg.ldap_group_search_base, "ldap_group_search_base")?;
    let group_search_filter =
        ldap_config_nonblank(&cfg.ldap_group_search_filter, "ldap_group_search_filter")?;
    let group_attribute = ldap_config_nonblank(&cfg.ldap_group_attribute, "ldap_group_attribute")?;
    let tenant_attribute =
        ldap_config_nonblank(&cfg.ldap_tenant_attribute, "ldap_tenant_attribute")?;
    if search_bind_dn.is_some() && user_search_base.is_none() && group_search_base.is_none() {
        return Err(
            "ldap_search_bind_dn requires ldap_user_search_base or ldap_group_search_base"
                .to_string(),
        );
    }
    if user_search_filter.is_some() && user_search_base.is_none() {
        return Err("ldap_user_search_filter requires ldap_user_search_base".to_string());
    }
    if (user_groups_attribute.is_some() || tenant_attribute.is_some())
        && user_search_base.is_none()
    {
        return Err(
            "ldap_user_groups_attribute/ldap_tenant_attribute require ldap_user_search_base"
                .to_string(),
        );
    }
    if (group_search_filter.is_some() || group_attribute.is_some()) && group_search_base.is_none()
    {
        return Err(
            "ldap_group_search_filter/ldap_group_attribute require ldap_group_search_base"
                .to_string(),
        );
    }
    if let Some(filter) = &user_search_filter {
        validate_ldap_filter(
            filter,
            &[("{user}", "alice"), ("{base_dn}", &base_dn)],
            "ldap_user_search_filter",
        )?;
    }
    if let Some(filter) = group_search_filter.as_deref() {
        let sample_dn = format!("uid=alice,{base_dn}");
        validate_ldap_filter(
            filter,
            &[
                ("{dn}", &sample_dn),
                ("{user}", "alice"),
                ("{base_dn}", &base_dn),
            ],
            "ldap_group_search_filter",
        )?;
    }
    let group_roles = cfg
        .ldap_group_roles
        .iter()
        .map(|(group, raw_role)| {
            if group.trim().is_empty() {
                return Err("ldap_group_roles: group name must not be empty".to_string());
            }
            let role = parse_user_role(raw_role, &format!("ldap_group_roles[{group:?}]"))?;
            Ok((group.clone(), role))
        })
        .collect::<Result<BTreeMap<_, _>, String>>()?;
    let group_tenants = cfg
        .ldap_group_tenants
        .iter()
        .map(|(group, tenant)| {
            if group.trim().is_empty() {
                return Err("ldap_group_tenants: group name must not be empty".to_string());
            }
            if tenant.trim().is_empty() {
                return Err(format!(
                    "ldap_group_tenants[{group:?}]: tenant name must not be empty"
                ));
            }
            Ok((group.clone(), tenant.clone()))
        })
        .collect::<Result<BTreeMap<_, _>, String>>()?;
    let page_size = match cfg.ldap_page_size {
        Some(value) => u32::try_from(value)
            .map_err(|_| format!("ldap_page_size value {value} is too large"))?,
        None => 0,
    };
    let max_search_entries = match cfg.ldap_max_search_entries {
        Some(0) => return Err("ldap_max_search_entries must be > 0".to_string()),
        Some(value) => usize::try_from(value)
            .map_err(|_| format!("ldap_max_search_entries value {value} is too large"))?,
        None => 1024,
    };
    let max_search_pages = match cfg.ldap_max_search_pages {
        Some(0) => return Err("ldap_max_search_pages must be > 0".to_string()),
        Some(value) => usize::try_from(value)
            .map_err(|_| format!("ldap_max_search_pages value {value} is too large"))?,
        None => 64,
    };

    let mut ldap = LdapConfig::new(server, base_dn)
        .with_tls_mode(tls_mode, tls_config)
        .with_connect_timeout(connect_timeout)
        .with_io_timeout(io_timeout)
        .with_follow_referrals(cfg.ldap_follow_referrals)
        .with_page_size(page_size)
        .with_max_search_entries(max_search_entries)
        .with_max_search_pages(max_search_pages);
    if sasl_plain {
        ldap = ldap.with_sasl_plain();
    }
    if let Some(template) = bind_dn_template {
        ldap = ldap.with_bind_template(template);
    }
    if let Some(name) = tls_server_name {
        ldap = ldap.with_tls_server_name(name);
    }
    if let (Some(dn), Some(password)) = (search_bind_dn, search_bind_password) {
        ldap = ldap.with_search_bind(dn, password);
    }
    if let Some(base) = user_search_base {
        ldap = ldap.with_user_search(
            base,
            user_search_filter.unwrap_or_else(|| "(uid={user})".to_string()),
        );
    }
    if let Some(attribute) = user_groups_attribute {
        ldap = ldap.with_user_groups_attribute(attribute);
    }
    if let Some(base) = group_search_base {
        ldap = ldap.with_group_search(
            base,
            group_search_filter.unwrap_or_else(|| "(member={dn})".to_string()),
            group_attribute.unwrap_or_else(|| "cn".to_string()),
        );
    }
    if let Some(attribute) = tenant_attribute {
        ldap = ldap.with_tenant_attribute(attribute);
    }
    for (group, role) in group_roles {
        ldap = ldap.with_group_role(group, role);
    }
    for (group, tenant) in group_tenants {
        ldap = ldap.with_group_tenant(group, tenant);
    }
    Ok(Some(
        Arc::new(LdapAuthenticator::new(ldap)) as Arc<dyn PasswordAuthenticator>
    ))
}

fn load_data_key(cfg: &ServeConfig) -> Result<Option<CryptoKey>, String> {
    load_data_key_sources(cfg.data_key_file.as_deref(), cfg.data_key_env.as_deref())
}

fn parse_cipher_option(
    raw: Option<&str>,
    field: &str,
) -> Result<CryptoAlgorithm, String> {
    match raw {
        None => Ok(CryptoAlgorithm::XChaCha20Poly1305),
        Some(value) => CryptoAlgorithm::parse(value)
            .map_err(|e| format!("invalid {field}: {e}")),
    }
}

fn parse_online_backup_attestation(
    cfg: &ServeConfig,
) -> Result<Option<FipsAttestation>, String> {
    match (
        cfg.online_backup_kms_attestation_provider.as_deref(),
        cfg.online_backup_kms_attestation_module.as_deref(),
        cfg.online_backup_kms_attestation_certificate.as_deref(),
    ) {
        (Some(provider), Some(module), Some(certificate)) => {
            let attestation = FipsAttestation::new(provider, module, certificate);
            if !attestation.is_complete() {
                return Err(
                    "online_backup_kms_attestation_* fields must be non-empty".to_string(),
                );
            }
            Ok(Some(attestation))
        }
        (None, None, None) => Ok(None),
        _ => Err(
            "online_backup_kms_attestation_provider/module/certificate must be supplied together"
                .to_string(),
        ),
    }
}

fn load_online_backup_config(
    cfg: &ServeConfig,
    data_key: Option<CryptoKey>,
) -> Result<Option<OnlineBackupConfig>, String> {
    let Some(repo_dir) = &cfg.online_backup_repo else {
        if cfg.online_backup_prefix.is_some()
            || cfg.online_backup_incremental.is_some()
            || cfg.online_backup_async.is_some()
            || cfg.online_backup_max_jobs.is_some()
            || cfg.online_backup_jobs_file.is_some()
            || cfg.online_backup_key_file.is_some()
            || cfg.online_backup_key_env.is_some()
            || cfg.online_backup_cipher.is_some()
            || cfg.online_backup_kms_url.is_some()
            || cfg.online_backup_kms_timeout_ms.is_some()
            || cfg.online_backup_kms_token_env.is_some()
            || cfg.online_backup_fips_mode
            || cfg.online_backup_kms_attestation_provider.is_some()
            || cfg.online_backup_kms_attestation_module.is_some()
            || cfg.online_backup_kms_attestation_certificate.is_some()
        {
            return Err(
                "online_backup_* options require online_backup_repo".to_string(),
            );
        }
        return Ok(None);
    };
    if repo_dir.as_os_str().is_empty() {
        return Err("online_backup_repo must not be empty".to_string());
    }
    match fs::metadata(repo_dir) {
        Ok(meta) if meta.is_dir() => {}
        Ok(_) => {
            return Err(format!(
                "online_backup_repo {} must be a directory",
                repo_dir.display()
            ))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(format!(
                "failed to stat online_backup_repo {}: {err}",
                repo_dir.display()
            ))
        }
    }
    if let Some(parent) = repo_dir.parent().filter(|p| !p.as_os_str().is_empty()) {
        match fs::metadata(parent) {
            Ok(meta) if !meta.is_dir() => {
                return Err(format!(
                    "online_backup_repo {} parent {} is not a directory",
                    repo_dir.display(),
                    parent.display()
                ))
            }
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                return Err(format!(
                    "failed to stat parent {} for online_backup_repo: {err}",
                    parent.display()
                ))
            }
        }
    }
    let prefix = cfg
        .online_backup_prefix
        .clone()
        .unwrap_or_else(|| "axion".to_string());
    if prefix.is_empty() {
        return Err("online_backup_prefix must not be empty".to_string());
    }
    let backup_algorithm =
        parse_cipher_option(cfg.online_backup_cipher.as_deref(), "online_backup_cipher")?;
    let attestation = parse_online_backup_attestation(cfg)?;
    let key_source_count = usize::from(cfg.online_backup_key_file.is_some())
        + usize::from(cfg.online_backup_key_env.is_some())
        + usize::from(cfg.online_backup_kms_url.is_some());
    if key_source_count > 1 {
        return Err(
            "specify only one of online_backup_key_file, online_backup_key_env, or online_backup_kms_url"
                .to_string(),
        );
    }
    if cfg.online_backup_fips_mode {
        if cfg.online_backup_kms_url.is_none() {
            return Err(
                "online_backup_fips_mode requires online_backup_kms_url with an operator-attested external KMS/HSM provider; software key files/env are not FIPS-attested"
                    .to_string(),
            );
        }
        if backup_algorithm != CryptoAlgorithm::Aes256Gcm {
            return Err(
                "online_backup_fips_mode requires online_backup_cipher aes-256-gcm".to_string(),
            );
        }
        if attestation.is_none() {
            return Err(
                "online_backup_fips_mode requires online_backup_kms_attestation_provider/module/certificate"
                    .to_string(),
            );
        }
    } else if cfg.online_backup_kms_url.is_none() && attestation.is_some() {
        return Err(
            "online_backup_kms_attestation_* options require online_backup_kms_url".to_string(),
        );
    }
    let provider: Option<Arc<dyn axion_crypto::KeyProvider>> =
        if let Some(path) = &cfg.online_backup_key_file {
            if path.as_os_str().is_empty() {
                return Err("online_backup_key_file must not be empty".to_string());
            }
            check_secret_file_permissions(path, "online_backup_key_file")?;
            let provider = FileKeyProvider::from_path(path.to_string_lossy().into_owned())
                .map_err(|err| {
                    format!(
                        "invalid online_backup_key_file {}: {err}",
                        path.display()
                    )
                })?
                .with_algorithm(backup_algorithm);
            Some(Arc::new(provider))
        } else if let Some(var) = &cfg.online_backup_key_env {
            if var.is_empty() {
                return Err("online_backup_key_env must not be empty".to_string());
            }
            let provider = EnvKeyProvider::from_env(var.clone())
                .map_err(|err| format!("invalid online_backup_key_env {var}: {err}"))?
                .with_algorithm(backup_algorithm);
            Some(Arc::new(provider))
        } else if let Some(url) = &cfg.online_backup_kms_url {
            if url.trim().is_empty() {
                return Err("online_backup_kms_url must not be empty".to_string());
            }
            let mut provider = HttpKmsProvider::new(
                url,
                backup_algorithm,
                cfg.online_backup_kms_timeout_ms,
            )
            .map_err(|err| format!("invalid online_backup_kms_url: {err}"))?;
            if let Some(var) = &cfg.online_backup_kms_token_env {
                if var.is_empty() {
                    return Err("online_backup_kms_token_env must not be empty".to_string());
                }
                let token = std::env::var(var).map_err(|_| {
                    format!(
                        "environment variable {var} for online_backup_kms_token_env is not set"
                    )
                })?;
                if token.is_empty() {
                    return Err(format!(
                        "environment variable {var} for online_backup_kms_token_env is empty"
                    ));
                }
                provider = provider.with_bearer_token(token);
            }
            if let Some(attestation) = attestation {
                provider = provider.with_fips_attestation(attestation);
            }
            if cfg.online_backup_fips_mode {
                provider = provider.with_policy(FipsPolicy::fips_strict());
            }
            Some(Arc::new(provider))
        } else {
            if cfg.online_backup_cipher.is_some() {
                return Err(
                    "online_backup_cipher requires online_backup_key_file, online_backup_key_env, or online_backup_kms_url"
                        .to_string(),
                );
            }
            None
        };
    let max_jobs = match cfg.online_backup_max_jobs {
        Some(0) => return Err("online_backup_max_jobs must be > 0".to_string()),
        Some(value) => usize::try_from(value)
            .map_err(|_| "online_backup_max_jobs is too large".to_string())?,
        None => axion_pgwire::DEFAULT_MAX_JOB_HISTORY,
    };
    let mut online = OnlineBackupConfig::new(repo_dir.clone())
        .with_prefix(prefix)
        .with_incremental(cfg.online_backup_incremental.unwrap_or(false))
        .with_async_default(cfg.online_backup_async.unwrap_or(false))
        .with_max_job_history(max_jobs)
        .with_source_data_dir(cfg.data_dir.clone());
    if let Some(path) = &cfg.online_backup_jobs_file {
        online = online.with_jobs_file(path.clone());
    }
    if let Some(key) = data_key {
        online = online.with_source_data_key(key);
    }
    if let Some(provider) = provider {
        online = online.with_key_provider(provider);
    }
    Ok(Some(online))
}

fn validate_state_file_path(key: &str, path: &Path) -> Result<(), String> {
    if path.as_os_str().is_empty() {
        return Err(format!("{key} must not be empty"));
    }
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        match fs::metadata(parent) {
            Ok(meta) if !meta.is_dir() => {
                return Err(format!(
                    "{key} {} parent {} is not a directory",
                    path.display(),
                    parent.display()
                ))
            }
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                return Err(format!(
                    "failed to stat parent {} for {key}: {err}",
                    parent.display()
                ))
            }
        }
    }
    match fs::metadata(path) {
        Ok(meta) if meta.is_file() => {
            if key == "api_keys_file" {
                check_secret_file_permissions(path, key)?;
            }
        }
        Ok(_) => {
            return Err(format!(
                "{key} {} must be a regular file",
                path.display()
            ))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(format!("failed to stat {key} {}: {err}", path.display()))
        }
    }
    Ok(())
}

fn validate_and_apply_ops_config(
    cfg: &ServeConfig,
    mut pg: PgServerConfig,
) -> Result<PgServerConfig, String> {
    let state_paths = [
        ("api_keys_file", cfg.api_keys_file.as_deref()),
        ("audit_file", cfg.audit_file.as_deref()),
        ("quota_file", cfg.quota_file.as_deref()),
        ("metrics_file", cfg.metrics_file.as_deref()),
        ("online_backup_jobs_file", cfg.online_backup_jobs_file.as_deref()),
    ];
    let mut seen = BTreeSet::new();
    for (key, path) in state_paths {
        let Some(path) = path else { continue };
        validate_state_file_path(key, path)?;
        if !seen.insert(path.to_path_buf()) {
            return Err(format!(
                "state file path {} is configured for more than one key ({key})",
                path.display()
            ));
        }
    }
    if let Some(path) = &cfg.api_keys_file {
        pg = pg.with_api_keys_file(path.clone());
    }
    if let Some(path) = &cfg.audit_file {
        pg = pg.with_audit_file(path.clone());
    }
    if let Some(max) = cfg.audit_max_entries {
        if max == 0 {
            return Err("audit_max_entries must be > 0".to_string());
        }
        let max = usize::try_from(max)
            .map_err(|_| format!("audit_max_entries value {max} is too large for this platform"))?;
        pg = pg.with_audit_max_entries(max);
    }
    if let Some(path) = &cfg.quota_file {
        pg = pg.with_quota_file(path.clone());
    }
    if let Some(path) = &cfg.metrics_file {
        pg = pg.with_metrics_file(path.clone());
    }
    if let Some(max) = cfg.max_connections {
        if max == 0 {
            return Err("max_connections must be > 0".to_string());
        }
        let max = usize::try_from(max)
            .map_err(|_| format!("max_connections value {max} is too large for this platform"))?;
        pg = pg.with_max_connections(max);
    }
    if let Some(max) = cfg.max_pending_queries {
        if max == 0 {
            return Err("max_pending_queries must be > 0".to_string());
        }
        let max = usize::try_from(max)
            .map_err(|_| format!("max_pending_queries value {max} is too large for this platform"))?;
        pg = pg.with_max_pending_queries(max);
    }
    for (key, value) in [
        ("read_timeout_ms", cfg.read_timeout_ms),
        ("write_timeout_ms", cfg.write_timeout_ms),
        ("idle_timeout_ms", cfg.idle_timeout_ms),
    ] {
        if let Some(ms) = value {
            if ms == 0 {
                return Err(format!("{key} must be > 0"));
            }
            let duration = Duration::from_millis(ms);
            pg = match key {
                "read_timeout_ms" => pg.with_read_timeout(duration),
                "write_timeout_ms" => pg.with_write_timeout(duration),
                _ => pg.with_idle_timeout(duration),
            };
        }
    }
    if let Some(ms) = cfg.shutdown_grace_ms {
        pg = pg.with_shutdown_grace(Duration::from_millis(ms));
    }
    let max_failures = match cfg.auth_max_failures {
        Some(0) => 0usize,
        Some(value) => usize::try_from(value)
            .map_err(|_| "auth_max_failures is too large".to_string())?,
        None => axion_pgwire::auth::DEFAULT_AUTH_MAX_FAILURES,
    };
    let failure_window = cfg
        .auth_failure_window_secs
        .unwrap_or(axion_pgwire::auth::DEFAULT_AUTH_FAILURE_WINDOW_SECS);
    let lockout = cfg
        .auth_lockout_secs
        .unwrap_or(axion_pgwire::auth::DEFAULT_AUTH_LOCKOUT_SECS);
    if failure_window == 0 {
        return Err("auth_failure_window_secs must be > 0".to_string());
    }
    if lockout == 0 {
        return Err("auth_lockout_secs must be > 0".to_string());
    }
    pg = pg.with_auth_rate_limit(max_failures, failure_window, lockout);
    pg = pg.with_state_flush_interval(Duration::from_millis(cfg.state_flush_interval_ms));
    Ok(pg)
}

fn resolve_admin_token_source(
    token: &Option<String>,
    token_env: &Option<String>,
    token_file: &Option<PathBuf>,
    context: &str,
) -> Result<String, String> {
    let sources = [
        token.is_some(),
        token_env.is_some(),
        token_file.is_some(),
    ]
    .into_iter()
    .filter(|present| *present)
    .count();
    if sources != 1 {
        return Err(format!(
            "{context}: specify exactly one of token, token_env, or token_file"
        ));
    }
    if let Some(token) = token {
        if token.is_empty() {
            return Err(format!("{context}: token must not be empty"));
        }
        return Ok(token.clone());
    }
    if let Some(var) = token_env {
        if var.is_empty() {
            return Err(format!("{context}: token_env must not be empty"));
        }
        let raw = std::env::var(var).map_err(|_| {
            format!("environment variable {var} for {context} is not set")
        })?;
        let token = raw.trim_end_matches(['\r', '\n']);
        if token.is_empty() {
            return Err(format!(
                "environment variable {var} for {context} is empty"
            ));
        }
        return Ok(token.to_string());
    }
    let path = token_file.as_ref().expect("source count checked");
    if path.as_os_str().is_empty() {
        return Err(format!("{context}: token_file must not be empty"));
    }
    check_secret_file_permissions(path, context)?;
    let raw = fs::read_to_string(path).map_err(|e| {
        format!("failed to read {context} token_file {}: {e}", path.display())
    })?;
    let token = raw.trim_end_matches(['\r', '\n']);
    if token.is_empty() {
        return Err(format!("{context} token_file {} is empty", path.display()));
    }
    Ok(token.to_string())
}

fn load_admin_tokens(
    cfg: &ServeConfig,
) -> Result<(Option<String>, Vec<AdminTokenEntry>), String> {
    let legacy = match (
        &cfg.admin_token,
        &cfg.admin_token_file,
        &cfg.admin_token_env,
    ) {
        (Some(_), Some(_), _) | (Some(_), _, Some(_)) | (_, Some(_), Some(_)) => {
            return Err(
                "specify only one of admin_token, admin_token_file, or admin_token_env"
                    .to_string(),
            )
        }
        (Some(token), None, None) => {
            if token.is_empty() {
                return Err("admin_token must not be empty".to_string());
            }
            Some(token.clone())
        }
        (None, Some(path), None) => {
            check_secret_file_permissions(path, "admin_token_file")?;
            let raw = fs::read_to_string(path).map_err(|e| {
                format!("failed to read admin_token_file {}: {e}", path.display())
            })?;
            let token = raw.trim_end_matches(['\r', '\n']);
            if token.is_empty() {
                return Err(format!("admin_token_file {} is empty", path.display()));
            }
            Some(token.to_string())
        }
        (None, None, Some(var)) => {
            if var.is_empty() {
                return Err("admin_token_env must not be empty".to_string());
            }
            let raw = std::env::var(var).map_err(|_| {
                format!("environment variable {var} for admin_token_env is not set")
            })?;
            let token = raw.trim_end_matches(['\r', '\n']);
            if token.is_empty() {
                return Err(format!(
                    "environment variable {var} for admin_token_env is empty"
                ));
            }
            Some(token.to_string())
        }
        (None, None, None) => None,
    };

    let mut specs = cfg.admin_tokens.clone();
    if let Some(path) = &cfg.admin_tokens_file {
        check_secret_file_permissions(path, "admin_tokens_file")?;
        let text = fs::read_to_string(path).map_err(|e| {
            format!("failed to read admin_tokens_file {}: {e}", path.display())
        })?;
        let value = JsonParser::parse(&text).map_err(|e| {
            format!("invalid admin_tokens_file {}: {e}", path.display())
        })?;
        specs.extend(
            parse_admin_tokens_json(&value, "admin_tokens_file")
                .map_err(|e| format!("invalid admin_tokens_file {}: {e}", path.display()))?,
        );
    }

    let mut entries = Vec::with_capacity(specs.len());
    for (idx, spec) in specs.iter().enumerate() {
        let context = format!("admin_tokens[{idx}]");
        let token = resolve_admin_token_source(
            &spec.token,
            &spec.token_env,
            &spec.token_file,
            &context,
        )?;
        if spec.scopes.is_empty() {
            return Err(format!("{context}: scopes must not be empty"));
        }
        let mut scopes = AdminScopes::EMPTY;
        for name in &spec.scopes {
            let scope = AdminScopes::parse(name)
                .map_err(|err| format!("{context}: {err}"))?;
            scopes = scopes.union(scope);
        }
        let label = match &spec.label {
            Some(label) if label.is_empty() => {
                return Err(format!("{context}: label must not be empty"))
            }
            Some(label) => label.clone(),
            None => format!("token-{}", idx + 1),
        };
        entries.push(AdminTokenEntry::new(token, scopes).with_label(label));
    }
    validate_admin_auth(&legacy, &entries)
        .map_err(|err| format!("invalid admin token configuration: {err}"))?;
    Ok((legacy, entries))
}

/// Validates and loads all configuration, failing closed before any bind or data-dir open.
fn load_ha_token(cfg: &ServeConfig) -> Result<Option<String>, String> {
    let sources = usize::from(cfg.ha_token.is_some())
        + usize::from(cfg.ha_token_file.is_some())
        + usize::from(cfg.ha_token_env.is_some());
    if sources > 1 {
        return Err(
            "specify at most one of ha_token, ha_token_file, or ha_token_env".to_string(),
        );
    }
    let token = if let Some(token) = &cfg.ha_token {
        token.clone()
    } else if let Some(path) = &cfg.ha_token_file {
        let raw = fs::read_to_string(path)
            .map_err(|e| format!("failed to read ha_token_file {}: {e}", path.display()))?;
        raw.trim_end_matches(['\r', '\n']).to_string()
    } else if let Some(var) = &cfg.ha_token_env {
        if var.is_empty() {
            return Err("ha_token_env must not be empty".to_string());
        }
        std::env::var(var)
            .map_err(|_| format!("environment variable {var} for ha_token_env is not set"))?
            .trim_end_matches(['\r', '\n'])
            .to_string()
    } else {
        String::new()
    };
    if token.len() > 512 {
        return Err("HA token exceeds 512 bytes".to_string());
    }
    Ok(if token.is_empty() { None } else { Some(token) })
}

#[cfg(test)]
fn prepare_ha_config(cfg: &ServeConfig, data_key: Option<&CryptoKey>) -> Result<Option<HaConfig>, String> {
    prepare_ha_config_with_cipher(cfg, data_key, CryptoAlgorithm::XChaCha20Poly1305)
}

fn prepare_ha_config_with_cipher(
    cfg: &ServeConfig,
    data_key: Option<&CryptoKey>,
    data_algorithm: CryptoAlgorithm,
) -> Result<Option<HaConfig>, String> {
    let requested = cfg.ha_role.is_some()
        || cfg.ha_node_id.is_some()
        || cfg.ha_listen.is_some()
        || !cfg.ha_peers.is_empty()
        || cfg.ha_primary_addr.is_some()
        || cfg.ha_sync_replicas.is_some()
        || cfg.ha_promote
        || cfg.ha_force_promote
        || cfg.ha_quorum_timeout_ms.is_some()
        || cfg.ha_io_timeout_ms.is_some()
        || cfg.ha_token.is_some()
        || cfg.ha_token_file.is_some()
        || cfg.ha_token_env.is_some()
        || cfg.ha_key_file.is_some()
        || cfg.ha_key_env.is_some()
        || cfg.ha_tls_cert.is_some()
        || cfg.ha_tls_key.is_some()
        || cfg.ha_tls_ca.is_some()
        || cfg.ha_tls_require
        || cfg.ha_tls_client_cert.is_some()
        || cfg.ha_tls_client_key.is_some()
        || cfg.ha_tls_server_name.is_some()
        || cfg.ha_compact_after_entries.is_some()
        || cfg.ha_compact_after_bytes.is_some()
        || cfg.ha_auto_election
        || cfg.ha_election_timeout_ms.is_some()
        || cfg.ha_heartbeat_interval_ms.is_some()
        || cfg.ha_leader_lease_ms.is_some()
        || cfg.ha_read_max_staleness_ms.is_some();
    if !requested {
        return Ok(None);
    }
    let ha_key = load_key_sources(
        cfg.ha_key_file.as_deref(),
        cfg.ha_key_env.as_deref(),
        "--ha-key-file",
        "--ha-key-env",
    )?;
    let role_text = cfg
        .ha_role
        .as_deref()
        .ok_or_else(|| "HA requires ha_role (primary|standby or auto with auto_election)".to_string())?;
    let role = match role_text {
        "primary" => HaRole::Primary {
            promote: cfg.ha_promote,
            force_promote: cfg.ha_force_promote,
        },
        "standby" | "auto" => {
            if cfg.ha_promote || cfg.ha_force_promote {
                return Err("ha_promote/ha_force_promote require ha_role=primary".to_string());
            }
            HaRole::Standby
        }
        other => {
            return Err(format!(
                "invalid ha_role {other:?} (expected primary, standby, or auto)"
            ))
        }
    };
    let auto_election = cfg.ha_auto_election || role_text == "auto";
    if role_text == "auto" && !auto_election {
        return Err("ha_role=auto requires ha_auto_election=true".to_string());
    }
    if cfg.ha_force_promote && !cfg.ha_promote {
        return Err("ha_force_promote requires ha_promote".to_string());
    }
    let node_id = cfg
        .ha_node_id
        .clone()
        .ok_or_else(|| "HA requires ha_node_id".to_string())?;
    let listen = cfg
        .ha_listen
        .clone()
        .ok_or_else(|| "HA requires ha_listen".to_string())?;
    let _ = split_host_port(&listen, "ha_listen")?;
    if cfg.ha_peers.is_empty() {
        return Err("HA requires at least one --ha-peer id=host:port (including this node)".to_string());
    }
    let mut peers = Vec::new();
    for spec in &cfg.ha_peers {
        let (id, addr) = spec
            .split_once('=')
            .ok_or_else(|| format!("invalid --ha-peer (expected id=host:port): {spec}"))?;
        if id.is_empty() || addr.is_empty() {
            return Err(format!("invalid --ha-peer (expected id=host:port): {spec}"));
        }
        let _ = split_host_port(addr, "ha_peer addr")?;
        peers.push(HaPeer {
            id: id.to_string(),
            addr: addr.to_string(),
        });
    }
    if let Some(primary_addr) = &cfg.ha_primary_addr {
        let _ = split_host_port(primary_addr, "ha_primary_addr")?;
    }
    let token = load_ha_token(cfg)?;
    let loopback = is_loopback_addr(&listen, "ha_listen")?;
    if !loopback && token.is_none() {
        return Err(format!(
            "refusing to bind non-loopback ha_listen {listen} without ha_token/ha_token_file/ha_token_env"
        ));
    }
    let io_timeout = Duration::from_millis(cfg.ha_io_timeout_ms.unwrap_or(5_000).max(1));
    let quorum_timeout =
        Duration::from_millis(cfg.ha_quorum_timeout_ms.unwrap_or(5_000).max(1));
    let mut ha = HaConfig::new(node_id, role, listen, peers, cfg.data_dir.clone());
    ha.sync_replicas = cfg.ha_sync_replicas.map(|v| v as usize);
    ha.token = token;
    ha.io_timeout = io_timeout;
    ha.quorum_timeout = quorum_timeout;
    ha.primary_addr = cfg.ha_primary_addr.clone();
    ha.tls_cert = cfg.ha_tls_cert.clone();
    ha.tls_key = cfg.ha_tls_key.clone();
    ha.tls_ca = cfg.ha_tls_ca.clone();
    ha.tls_require = cfg.ha_tls_require;
    ha.tls_client_cert = cfg.ha_tls_client_cert.clone();
    ha.tls_client_key = cfg.ha_tls_client_key.clone();
    ha.tls_server_name = cfg.ha_tls_server_name.clone();
    if let Some(v) = cfg.ha_compact_after_entries {
        ha.compact_after_entries = v.min(usize::MAX as u64) as usize;
    }
    if let Some(v) = cfg.ha_compact_after_bytes {
        ha.compact_after_bytes = v;
    }
    ha.auto_election = auto_election;
    ha.election_timeout = Duration::from_millis(
        cfg.ha_election_timeout_ms.unwrap_or(1_500).max(1),
    );
    ha.heartbeat_interval = Duration::from_millis(
        cfg.ha_heartbeat_interval_ms.unwrap_or(100).max(1),
    );
    ha.leader_lease = Duration::from_millis(cfg.ha_leader_lease_ms.unwrap_or(800).max(1));
    ha.read_max_staleness = cfg
        .ha_read_max_staleness_ms
        .map(|v| Duration::from_millis(v.max(1)));
    if let Some(key) = ha_key.as_ref().or(data_key) {
        ha.encryption = Some(HaEncryption::new(*key, data_algorithm));
    }
    if ha.read_max_staleness.is_some() && matches!(ha.role, HaRole::Primary { .. }) {
        return Err("ha_read_max_staleness_ms applies to a standby/auto standby, not ha_role=primary".to_string());
    }
    axion_ha::validate_quorum(&ha).map_err(|e| e.to_string())?;
    ha.tls_settings()
        .build()
        .map_err(|e| format!("invalid HA TLS configuration: {e}"))?;
    Ok(Some(ha))
}

fn load_sql_http_token(cfg: &ServeConfig) -> Result<Option<String>, String> {
    let mut sources = Vec::new();
    if cfg.sql_http_token.is_some() {
        sources.push("sql_http_token");
    }
    if cfg.sql_http_token_file.is_some() {
        sources.push("sql_http_token_file");
    }
    if cfg.sql_http_token_env.is_some() {
        sources.push("sql_http_token_env");
    }
    if sources.len() > 1 {
        return Err(format!(
            "specify only one of sql_http_token, sql_http_token_file, or sql_http_token_env (got {})",
            sources.join(", ")
        ));
    }
    let token = if let Some(token) = &cfg.sql_http_token {
        if token.is_empty() {
            return Err("sql_http_token must not be empty".to_string());
        }
        Some(token.clone())
    } else if let Some(path) = &cfg.sql_http_token_file {
        check_secret_file_permissions(path, "sql_http_token_file")?;
        let raw = fs::read_to_string(path).map_err(|e| {
            format!("failed to read sql_http_token_file {}: {e}", path.display())
        })?;
        let token = raw.trim_end_matches(['\r', '\n']).to_string();
        if token.is_empty() {
            return Err(format!("sql_http_token_file {} is empty", path.display()));
        }
        Some(token)
    } else if let Some(var) = &cfg.sql_http_token_env {
        if var.is_empty() {
            return Err("sql_http_token_env must not be empty".to_string());
        }
        let token = std::env::var(var).map_err(|_| {
            format!("environment variable {var} for sql_http_token_env is not set")
        })?;
        if token.is_empty() {
            return Err(format!(
                "environment variable {var} for sql_http_token_env is empty"
            ));
        }
        Some(token)
    } else {
        None
    };
    Ok(token)
}

fn sql_http_limit(value: Option<u64>, key: &str) -> Result<Option<usize>, String> {
    match value {
        None => Ok(None),
        Some(0) => Err(format!("{key} must be > 0")),
        Some(v) => usize::try_from(v)
            .map(Some)
            .map_err(|_| format!("{key} value {v} is too large for this platform")),
    }
}

fn load_sql_http_config(cfg: &ServeConfig) -> Result<SqlHttpConfig, String> {
    let token = load_sql_http_token(cfg)?;
    let mut config = SqlHttpConfig::default();
    config.auth_token = token;
    config.read_only = cfg.sql_http_read_only;
    if let Some(v) = sql_http_limit(cfg.sql_http_max_request_bytes, "sql_http_max_request_bytes")? {
        config.max_request_bytes = v;
    }
    if let Some(v) = sql_http_limit(cfg.sql_http_max_sql_bytes, "sql_http_max_sql_bytes")? {
        config.max_sql_bytes = v;
    }
    if let Some(v) = sql_http_limit(cfg.sql_http_max_result_rows, "sql_http_max_result_rows")? {
        config.max_result_rows = v;
    }
    if let Some(v) = sql_http_limit(cfg.sql_http_max_response_bytes, "sql_http_max_response_bytes")? {
        config.max_response_bytes = v;
    }
    if let Some(v) = sql_http_limit(cfg.sql_http_max_statements, "sql_http_max_statements")? {
        config.max_statements = v;
    }
    Ok(config)
}

fn prepare_sql_http(
    cfg: &ServeConfig,
    profile: &axion::Profile,
) -> Result<Option<PreparedSqlHttp>, String> {
    let has_options = cfg.sql_http_token.is_some()
        || cfg.sql_http_token_file.is_some()
        || cfg.sql_http_token_env.is_some()
        || cfg.sql_http_read_only
        || cfg.sql_http_max_request_bytes.is_some()
        || cfg.sql_http_max_sql_bytes.is_some()
        || cfg.sql_http_max_result_rows.is_some()
        || cfg.sql_http_max_response_bytes.is_some()
        || cfg.sql_http_max_statements.is_some();
    let Some(addr) = &cfg.sql_http_addr else {
        if has_options {
            return Err(
                "sql_http_addr is required when other sql_http_* options are configured"
                    .to_string(),
            );
        }
        return Ok(None);
    };
    if !profile
        .capabilities()
        .contains(axion::CapabilityId::SqlHttp)
    {
        return Err(format!(
            "sql_http_addr requires the `sql-http` capability (profile `{}` does not enable it)",
            profile.source()
        ));
    }
    let loopback = is_loopback_addr(addr, "sql_http_addr")?;
    let config = load_sql_http_config(cfg)?;
    let has_tls = cfg.tls_cert.is_some() && cfg.tls_key.is_some();
    if !loopback && config.auth_token.is_none() && !has_tls {
        return Err(format!(
            "refusing to bind non-loopback sql_http_addr {addr} without sql_http_token or TLS (configure tls_cert/tls_key)"
        ));
    }
    Ok(Some(PreparedSqlHttp {
        addr: addr.clone(),
        config,
    }))
}

fn has_sharded_cluster_options(cfg: &ServeConfig) -> bool {
    cfg.cluster_http_addr.is_some()
        || cfg.cluster_shard_count.is_some()
        || cfg.cluster_data_dir.is_some()
        || !cfg.cluster_shard_dirs.is_empty()
        || !cfg.cluster_coordinator_dirs.is_empty()
        || cfg.cluster_pg_addr.is_some()
        || cfg.cluster_control_addr.is_some()
        || cfg.cluster_node_id.is_some()
        || !cfg.cluster_peers.is_empty()
        || cfg.cluster_token.is_some()
        || cfg.cluster_token_file.is_some()
        || cfg.cluster_token_env.is_some()
        || cfg.cluster_control_data_dir.is_some()
        || !cfg.cluster_shard_replicas.is_empty()
        || cfg.cluster_replica_token.is_some()
        || cfg.cluster_replica_token_file.is_some()
        || cfg.cluster_replica_token_env.is_some()
        || cfg.cluster_tls_ca.is_some()
}

fn has_ha_options(cfg: &ServeConfig) -> bool {
    cfg.ha_key_file.is_some()
        || cfg.ha_key_env.is_some()
        || cfg.ha_role.is_some()
        || cfg.ha_node_id.is_some()
        || cfg.ha_listen.is_some()
        || !cfg.ha_peers.is_empty()
        || cfg.ha_primary_addr.is_some()
        || cfg.ha_sync_replicas.is_some()
        || cfg.ha_promote
        || cfg.ha_force_promote
        || cfg.ha_quorum_timeout_ms.is_some()
        || cfg.ha_io_timeout_ms.is_some()
        || cfg.ha_token.is_some()
        || cfg.ha_token_file.is_some()
        || cfg.ha_token_env.is_some()
        || cfg.ha_tls_cert.is_some()
        || cfg.ha_tls_key.is_some()
        || cfg.ha_tls_ca.is_some()
        || cfg.ha_tls_require
        || cfg.ha_tls_client_cert.is_some()
        || cfg.ha_tls_client_key.is_some()
        || cfg.ha_tls_server_name.is_some()
        || cfg.ha_compact_after_entries.is_some()
        || cfg.ha_compact_after_bytes.is_some()
        || cfg.ha_auto_election
        || cfg.ha_election_timeout_ms.is_some()
        || cfg.ha_heartbeat_interval_ms.is_some()
        || cfg.ha_leader_lease_ms.is_some()
        || cfg.ha_read_max_staleness_ms.is_some()
}

fn load_cluster_token(cfg: &ServeConfig) -> Result<Option<String>, String> {
    let mut sources = Vec::new();
    if cfg.cluster_token.is_some() {
        sources.push("cluster_token");
    }
    if cfg.cluster_token_file.is_some() {
        sources.push("cluster_token_file");
    }
    if cfg.cluster_token_env.is_some() {
        sources.push("cluster_token_env");
    }
    if sources.len() > 1 {
        return Err(format!(
            "specify only one of cluster_token, cluster_token_file, or cluster_token_env (got {})",
            sources.join(", ")
        ));
    }
    let token = if let Some(token) = &cfg.cluster_token {
        if token.is_empty() || token.len() > 512 {
            return Err("cluster_token must be 1..=512 bytes".to_string());
        }
        Some(token.clone())
    } else if let Some(path) = &cfg.cluster_token_file {
        check_secret_file_permissions(path, "cluster_token_file")?;
        let raw = fs::read_to_string(path).map_err(|e| {
            format!("failed to read cluster_token_file {}: {e}", path.display())
        })?;
        let token = raw.trim_end_matches(['\r', '\n']).to_string();
        if token.is_empty() || token.len() > 512 {
            return Err(format!(
                "cluster_token_file {} must contain 1..=512 bytes",
                path.display()
            ));
        }
        Some(token)
    } else if let Some(var) = &cfg.cluster_token_env {
        if var.is_empty() {
            return Err("cluster_token_env must not be empty".to_string());
        }
        let token = std::env::var(var).map_err(|_| {
            format!("environment variable {var} for cluster_token_env is not set")
        })?;
        if token.is_empty() || token.len() > 512 {
            return Err(format!(
                "environment variable {var} for cluster_token_env must hold 1..=512 bytes"
            ));
        }
        Some(token)
    } else {
        None
    };
    Ok(token)
}

fn parse_cluster_peers(entries: &[String]) -> Result<BTreeMap<u64, String>, String> {
    let mut peers = BTreeMap::new();
    let mut addrs = BTreeSet::new();
    for entry in entries {
        let Some((id_raw, addr)) = entry.split_once('=') else {
            return Err(format!(
                "cluster_peers entry `{entry}` must be `id=host:port`"
            ));
        };
        let id = id_raw.parse::<u64>().map_err(|_| {
            format!("invalid cluster_peers id `{id_raw}` (must be an unsigned integer)")
        })?;
        if id == 0 {
            return Err("cluster_peers id must be > 0".to_string());
        }
        let addr = addr.trim();
        if addr.is_empty() {
            return Err(format!("cluster_peers entry `{entry}` has empty address"));
        }
        if peers.insert(id, addr.to_string()).is_some() {
            return Err(format!("duplicate cluster_peers id {id}"));
        }
        if !addrs.insert(addr.to_string()) {
            return Err(format!("duplicate cluster_peers address {addr}"));
        }
    }
    Ok(peers)
}

fn load_cluster_replica_token(cfg: &ServeConfig) -> Result<Option<String>, String> {
    let mut sources = Vec::new();
    if cfg.cluster_replica_token.is_some() {
        sources.push("cluster_replica_token");
    }
    if cfg.cluster_replica_token_file.is_some() {
        sources.push("cluster_replica_token_file");
    }
    if cfg.cluster_replica_token_env.is_some() {
        sources.push("cluster_replica_token_env");
    }
    if sources.len() > 1 {
        return Err(format!(
            "specify only one of cluster_replica_token, cluster_replica_token_file, or cluster_replica_token_env (got {})",
            sources.join(", ")
        ));
    }
    if let Some(token) = &cfg.cluster_replica_token {
        if token.is_empty() || token.len() > 512 {
            return Err("cluster_replica_token must be 1..=512 bytes".to_string());
        }
        return Ok(Some(token.clone()));
    }
    if let Some(path) = &cfg.cluster_replica_token_file {
        check_secret_file_permissions(path, "cluster_replica_token_file")?;
        let raw = fs::read_to_string(path).map_err(|e| {
            format!(
                "failed to read cluster_replica_token_file {}: {e}",
                path.display()
            )
        })?;
        let token = raw.trim_end_matches(['\r', '\n']).to_string();
        if token.is_empty() || token.len() > 512 {
            return Err(format!(
                "cluster_replica_token_file {} must contain 1..=512 bytes",
                path.display()
            ));
        }
        return Ok(Some(token));
    }
    if let Some(var) = &cfg.cluster_replica_token_env {
        if var.is_empty() {
            return Err("cluster_replica_token_env must not be empty".to_string());
        }
        let token = std::env::var(var).map_err(|_| {
            format!("environment variable {var} for cluster_replica_token_env is not set")
        })?;
        if token.is_empty() || token.len() > 512 {
            return Err(format!(
                "environment variable {var} for cluster_replica_token_env must hold 1..=512 bytes"
            ));
        }
        return Ok(Some(token));
    }
    Ok(None)
}

fn parse_shard_replica_entries(
    entries: &[String],
    shard_count: usize,
    token: Option<&str>,
) -> Result<Vec<Vec<String>>, String> {
    let mut out = vec![Vec::new(); shard_count];
    for entry in entries {
        let Some((shard_raw, addr)) = entry.split_once('=') else {
            return Err(format!(
                "cluster_shard_replicas entry `{entry}` must be `shard_index=host:port`"
            ));
        };
        let shard = shard_raw.parse::<usize>().map_err(|_| {
            format!("invalid cluster_shard_replicas shard index `{shard_raw}`")
        })?;
        if shard >= shard_count {
            return Err(format!(
                "cluster_shard_replicas shard {shard} out of range for {shard_count} shards"
            ));
        }
        let addr = addr.trim();
        if addr.is_empty() {
            return Err(format!("cluster_shard_replicas entry `{entry}` has empty address"));
        }
        if !is_loopback_addr(addr, "cluster_shard_replicas")? && token.is_none() {
            return Err(format!(
                "refusing non-loopback shard replica {addr} without cluster_replica_token"
            ));
        }
        if out[shard].contains(&addr.to_string()) {
            return Err(format!("duplicate cluster_shard_replicas address {addr} for shard {shard}"));
        }
        out[shard].push(addr.to_string());
    }
    Ok(out)
}

fn prepare_sharded_cluster(
    cfg: &ServeConfig,
    profile: &axion::Profile,
) -> Result<PreparedCluster, String> {
    if !profile
        .capabilities()
        .contains(axion::CapabilityId::Cluster)
    {
        return Err(format!(
            "sharded cluster options require the `cluster` capability/profile (profile `{}` does not enable it)",
            profile.source()
        ));
    }
    if has_ha_options(cfg) {
        return Err(
            "sharded cluster mode cannot be combined with HA configuration; omit --ha-*/ha_* options or remove cluster sharded options to use HA"
                .to_string(),
        );
    }
    if cfg.sql_http_addr.is_some() {
        return Err(
            "sharded cluster mode uses cluster_http_addr; sql_http_addr (single-engine SQL HTTP) is not supported in this mode"
                .to_string(),
        );
    }
    if cfg.admin_addr.is_some() || cfg.sync_addr.is_some() {
        return Err(
            "sharded cluster mode does not support admin_addr or sync_addr listeners".to_string(),
        );
    }
    if cfg.analytics_addr.is_some()
        || cfg.analytics_token.is_some()
        || cfg.analytics_token_file.is_some()
        || cfg.analytics_token_env.is_some()
    {
        return Err(
            "sharded cluster mode does not support analytics_addr/analytics_token options"
                .to_string(),
        );
    }
    if cfg.data_key_file.is_some() || cfg.data_key_env.is_some() || cfg.data_cipher.is_some() {
        return Err(
            "sharded cluster mode does not support encrypted data directories/data_key_*"
                .to_string(),
        );
    }
    if cfg.online_backup_repo.is_some()
        || cfg.online_backup_jobs_file.is_some()
        || cfg.online_backup_prefix.is_some()
        || cfg.online_backup_incremental.is_some()
        || cfg.online_backup_async.is_some()
        || cfg.online_backup_max_jobs.is_some()
        || cfg.online_backup_key_file.is_some()
        || cfg.online_backup_key_env.is_some()
        || cfg.online_backup_cipher.is_some()
        || cfg.online_backup_kms_url.is_some()
        || cfg.online_backup_kms_timeout_ms.is_some()
        || cfg.online_backup_kms_token_env.is_some()
        || cfg.online_backup_fips_mode
        || cfg.online_backup_kms_attestation_provider.is_some()
        || cfg.online_backup_kms_attestation_module.is_some()
        || cfg.online_backup_kms_attestation_certificate.is_some()
    {
        return Err(
            "sharded cluster mode does not support online_backup_repo (single-engine only)"
                .to_string(),
        );
    }
    if cfg.admin_token.is_some()
        || cfg.admin_token_file.is_some()
        || cfg.admin_token_env.is_some()
        || !cfg.admin_tokens.is_empty()
        || cfg.admin_tokens_file.is_some()
        || cfg.admin_tls_cert.is_some()
        || cfg.admin_tls_key.is_some()
    {
        return Err(
            "sharded cluster mode does not support admin_token*/admin_tls_* options (no admin listener in sharded mode)"
                .to_string(),
        );
    }
    let has_pg = cfg.cluster_pg_addr.is_some();
    if !has_pg {
        if cfg.require_auth
            || !cfg.users.is_empty()
            || cfg.user_file.is_some()
            || cfg.jwt_hs256_secret.is_some()
            || cfg.jwt_hs256_secret_file.is_some()
            || cfg.jwks_file.is_some()
            || cfg.oidc_discovery_url.is_some()
            || cfg.ldap_url.is_some()
        {
            return Err(
                "sharded cluster mode only supports the sharded SQL HTTP frontend; PGWire auth/admin options are not supported (use sql_http_token*/sql_http_read_only/sql_http_max_* or configure cluster_pg_addr)"
                    .to_string(),
            );
        }
    }
    if cfg.api_keys_file.is_some()
        || cfg.audit_file.is_some()
        || cfg.quota_file.is_some()
        || cfg.metrics_file.is_some()
    {
        return Err(
            "sharded cluster mode does not support durable PGWire ops state files (api_keys_file/audit_file/quota_file/metrics_file)"
                .to_string(),
        );
    }
    if cfg.cluster_http_addr.is_none() && cfg.cluster_pg_addr.is_none() {
        return Err(
            "cluster_http_addr is required for sharded cluster mode (or configure cluster_pg_addr)"
                .to_string(),
        );
    }
    let tls = match (&cfg.tls_cert, &cfg.tls_key) {
        (None, None) => None,
        (Some(_), None) => {
            return Err("tls_cert is set without tls_key; both are required".to_string())
        }
        (None, Some(_)) => {
            return Err("tls_key is set without tls_cert; both are required".to_string())
        }
        (Some(cert_path), Some(key_path)) => {
            let cert = fs::read(cert_path)
                .map_err(|e| format!("failed to read tls_cert {}: {e}", cert_path.display()))?;
            check_secret_file_permissions(key_path, "tls_key")?;
            let key = fs::read(key_path)
                .map_err(|e| format!("failed to read tls_key {}: {e}", key_path.display()))?;
            let loaded = load_tls_config(&cert, &key)
                .map_err(|e| format!("invalid TLS cert/key configuration: {e}"))?;
            Some(loaded)
        }
    };
    if cfg.cluster_tls_ca.is_some() && tls.is_none() {
        return Err(
            "cluster_tls_ca requires tls_cert and tls_key (control-plane/replica TLS is enabled with the cluster TLS certificate)"
                .to_string(),
        );
    }
    let cluster_tls_client = if tls.is_some() {
        let client = match &cfg.cluster_tls_ca {
            Some(ca_path) => {
                let ca = fs::read(ca_path).map_err(|e| {
                    format!("failed to read cluster_tls_ca {}: {e}", ca_path.display())
                })?;
                load_client_tls_config(&ca)
                    .map_err(|e| format!("invalid cluster_tls_ca configuration: {e}"))?
            }
            None => load_system_client_tls_config().map_err(|e| {
                format!("failed to load system TLS roots for cluster transport: {e}")
            })?,
        };
        Some(client)
    } else {
        None
    };
    let require_tls = cfg.require_tls.unwrap_or(tls.is_some());
    if require_tls && tls.is_none() {
        return Err("require_tls is enabled but tls_cert and tls_key are not configured".to_string());
    }
    let mut sql_http = load_sql_http_config(cfg)?;
    if let Some(tls_config) = &tls {
        sql_http.set_tls_config(Arc::clone(tls_config));
    }
    if let Some(http_addr) = &cfg.cluster_http_addr {
        let loopback = is_loopback_addr(http_addr, "cluster_http_addr")?;
        if !loopback && sql_http.auth_token.is_none() && tls.is_none() {
            return Err(format!(
                "refusing to bind non-loopback cluster_http_addr {http_addr} without sql_http_token or TLS (configure tls_cert/tls_key)"
            ));
        }
    }
    let pg_max_sql_bytes = sql_http_limit(cfg.sql_http_max_sql_bytes, "sql_http_max_sql_bytes")?;

    let pg_config = if let Some(pg_addr) = &cfg.cluster_pg_addr {
        let loopback = is_loopback_addr(pg_addr, "cluster_pg_addr")?;
        let mut pg = PgServerConfig::default();
        pg.tls = tls.clone();
        pg.require_tls = require_tls;
        if !loopback && !cfg.allow_insecure && !(pg.tls.is_some() && pg.require_tls) {
            return Err(format!(
                "refusing to bind non-loopback cluster_pg_addr {pg_addr} without required TLS; configure tls_cert/tls_key (with require_tls) or pass --allow-insecure"
            ));
        }
        if let Some(auth) = load_users(cfg)? {
            pg.auth = Some(auth);
        }
        if let Some(jwt) = load_jwt(cfg)? {
            pg = pg.with_jwt(jwt);
        }
        if let Some(ldap) = load_ldap(cfg)? {
            pg = pg.with_authenticator(ldap);
        }
        if cfg.require_auth && !pg.auth_required() {
            return Err(
                "require_auth is enabled but no authentication is configured (users/user_file, JWT/OIDC, or LDAP)"
                    .to_string(),
            );
        }
        pg = validate_and_apply_ops_config(cfg, pg)?;
        Some(pg)
    } else {
        None
    };

    let any_control_option = cfg.cluster_control_addr.is_some()
        || cfg.cluster_node_id.is_some()
        || !cfg.cluster_peers.is_empty()
        || cfg.cluster_control_data_dir.is_some()
        || cfg.cluster_token.is_some()
        || cfg.cluster_token_file.is_some()
        || cfg.cluster_token_env.is_some();
    let control = if any_control_option {
        let Some(addr) = cfg.cluster_control_addr.clone() else {
            return Err(
                "cluster_control_addr is required when cluster control plane options are configured"
                    .to_string(),
            );
        };
        let Some(node_id) = cfg.cluster_node_id else {
            return Err("cluster_node_id is required with cluster_control_addr".to_string());
        };
        if node_id == 0 {
            return Err("cluster_node_id must be > 0".to_string());
        }
        let peers = parse_cluster_peers(&cfg.cluster_peers)?;
        let token = load_cluster_token(cfg)?;
        let base_dir = cfg
            .cluster_data_dir
            .clone()
            .unwrap_or_else(|| cfg.data_dir.join("cluster"));
        let control_data_dir = cfg
            .cluster_control_data_dir
            .clone()
            .unwrap_or_else(|| base_dir.join(format!("control-{node_id}")));
        if control_data_dir.as_os_str().is_empty() {
            return Err("cluster_control_data_dir must not be empty".to_string());
        }
        let mut cc = axion::ShardedControlPlaneConfig::new(node_id, addr, control_data_dir);
        cc.peers = peers;
        cc.token = token;
        if let (Some(server), Some(client)) = (&tls, &cluster_tls_client) {
            cc = cc.with_tls(Arc::clone(server), Arc::clone(client), None);
        }
        cc.validate()
            .map_err(|e| format!("invalid cluster control plane configuration: {e}"))?;
        Some(cc)
    } else {
        None
    };

    let base_dir = cfg
        .cluster_data_dir
        .clone()
        .unwrap_or_else(|| cfg.data_dir.join("cluster"));
    if base_dir.as_os_str().is_empty() {
        return Err("cluster_data_dir must not be empty".to_string());
    }
    let shard_dirs = if !cfg.cluster_shard_dirs.is_empty() {
        if let Some(count) = cfg.cluster_shard_count {
            if count == 0 {
                return Err("cluster_shard_count must be > 0".to_string());
            }
            if count as usize != cfg.cluster_shard_dirs.len() {
                return Err(format!(
                    "cluster_shard_count ({count}) must match cluster_shard_dirs length ({})",
                    cfg.cluster_shard_dirs.len()
                ));
            }
        }
        for dir in &cfg.cluster_shard_dirs {
            if dir.as_os_str().is_empty() {
                return Err("cluster_shard_dirs entries must not be empty".to_string());
            }
        }
        cfg.cluster_shard_dirs.clone()
    } else {
        let count = cfg.cluster_shard_count.ok_or_else(|| {
            "sharded cluster mode requires cluster_shard_count or cluster_shard_dirs".to_string()
        })?;
        if count == 0 {
            return Err("cluster_shard_count must be > 0".to_string());
        }
        if count > 1024 {
            return Err("cluster_shard_count must be <= 1024".to_string());
        }
        (0..count)
            .map(|idx| base_dir.join(format!("shard-{idx}")))
            .collect()
    };
    let coordinator_dirs = if cfg.cluster_coordinator_dirs.is_empty() {
        vec![base_dir.join("coordinator")]
    } else {
        for dir in &cfg.cluster_coordinator_dirs {
            if dir.as_os_str().is_empty() {
                return Err("cluster_coordinator_dirs entries must not be empty".to_string());
            }
        }
        cfg.cluster_coordinator_dirs.clone()
    };
    let replica_token = load_cluster_replica_token(cfg)?;
    if replica_token.is_some() && cfg.cluster_shard_replicas.is_empty() {
        return Err("cluster_replica_token requires cluster_shard_replicas entries".to_string());
    }
    let shard_replicas =
        parse_shard_replica_entries(&cfg.cluster_shard_replicas, shard_dirs.len(), replica_token.as_deref())?;
    let shutdown_grace = Duration::from_millis(cfg.shutdown_grace_ms.unwrap_or(5_000));
    Ok(PreparedCluster {
        http_addr: cfg.cluster_http_addr.clone(),
        pg_addr: cfg.cluster_pg_addr.clone(),
        pg_config,
        pg_max_sql_bytes,
        control,
        shard_replicas,
        shard_replica_token: replica_token,
        cluster_tls_client,
        shard_dirs,
        coordinator_dirs,
        sql_http,
        shutdown_grace,
    })
}

fn load_analytics_token(cfg: &ServeConfig) -> Result<Option<String>, String> {
    let mut sources = Vec::new();
    if cfg.analytics_token.is_some() {
        sources.push("analytics_token");
    }
    if cfg.analytics_token_file.is_some() {
        sources.push("analytics_token_file");
    }
    if cfg.analytics_token_env.is_some() {
        sources.push("analytics_token_env");
    }
    if sources.len() > 1 {
        return Err(format!(
            "specify only one of analytics_token, analytics_token_file, or analytics_token_env (got {})",
            sources.join(", ")
        ));
    }
    let token = if let Some(token) = &cfg.analytics_token {
        if token.is_empty() {
            return Err("analytics_token must not be empty".to_string());
        }
        Some(token.clone())
    } else if let Some(path) = &cfg.analytics_token_file {
        check_secret_file_permissions(path, "analytics_token_file")?;
        let raw = fs::read_to_string(path).map_err(|e| {
            format!("failed to read analytics_token_file {}: {e}", path.display())
        })?;
        let token = raw.trim_end_matches(['\r', '\n']).to_string();
        if token.is_empty() {
            return Err(format!("analytics_token_file {} is empty", path.display()));
        }
        Some(token)
    } else if let Some(var) = &cfg.analytics_token_env {
        if var.is_empty() {
            return Err("analytics_token_env must not be empty".to_string());
        }
        let token = std::env::var(var).map_err(|_| {
            format!("environment variable {var} for analytics_token_env is not set")
        })?;
        if token.is_empty() {
            return Err(format!(
                "environment variable {var} for analytics_token_env is empty"
            ));
        }
        Some(token)
    } else {
        None
    };
    Ok(token)
}

fn prepare_analytics(
    cfg: &ServeConfig,
    profile: &axion::Profile,
) -> Result<Option<PreparedAnalytics>, String> {
    let has_options = cfg.analytics_token.is_some()
        || cfg.analytics_token_file.is_some()
        || cfg.analytics_token_env.is_some();
    let Some(addr) = &cfg.analytics_addr else {
        if has_options {
            return Err(
                "analytics_addr is required when other analytics_* options are configured"
                    .to_string(),
            );
        }
        return Ok(None);
    };
    if !profile
        .capabilities()
        .contains(axion::CapabilityId::Analytics)
    {
        return Err(format!(
            "analytics_addr requires the `analytics` capability (profile `{}` does not enable it; add analytics to --profile)",
            profile.source()
        ));
    }
    let loopback = is_loopback_addr(addr, "analytics_addr")?;
    let token = load_analytics_token(cfg)?;
    let has_tls = cfg.tls_cert.is_some() && cfg.tls_key.is_some();
    if !loopback && token.is_none() && !has_tls {
        return Err(format!(
            "refusing to bind non-loopback analytics_addr {addr} without analytics_token or TLS (configure tls_cert/tls_key)"
        ));
    }
    let mut config = axion::analytics::AnalyticsHttpConfig::default();
    config.auth_token = token;
    Ok(Some(PreparedAnalytics {
        addr: addr.clone(),
        config,
    }))
}

fn load_sync_token(cfg: &ServeConfig) -> Result<Option<String>, String> {
    let mut sources = Vec::new();
    if cfg.sync_token.is_some() {
        sources.push("sync_token");
    }
    if cfg.sync_token_file.is_some() {
        sources.push("sync_token_file");
    }
    if cfg.sync_token_env.is_some() {
        sources.push("sync_token_env");
    }
    if sources.len() > 1 {
        return Err(format!(
            "specify only one of sync_token, sync_token_file, or sync_token_env (got {})",
            sources.join(", ")
        ));
    }
    if let Some(token) = &cfg.sync_token {
        if token.is_empty() {
            return Err("sync_token must not be empty".to_string());
        }
        return Ok(Some(token.clone()));
    }
    if let Some(path) = &cfg.sync_token_file {
        check_secret_file_permissions(path, "sync_token_file")?;
        let raw = fs::read_to_string(path)
            .map_err(|e| format!("failed to read sync_token_file {}: {e}", path.display()))?;
        let token = raw.trim_end_matches(['\r', '\n']).to_string();
        if token.is_empty() {
            return Err(format!("sync_token_file {} is empty", path.display()));
        }
        return Ok(Some(token));
    }
    if let Some(var) = &cfg.sync_token_env {
        if var.is_empty() {
            return Err("sync_token_env must not be empty".to_string());
        }
        let token = std::env::var(var)
            .map_err(|_| format!("environment variable {var} for sync_token_env is not set"))?;
        if token.is_empty() {
            return Err(format!(
                "environment variable {var} for sync_token_env is empty"
            ));
        }
        return Ok(Some(token));
    }
    Ok(None)
}

fn prepare_sync(
    cfg: &ServeConfig,
    profile: &axion::Profile,
    data_key: Option<&CryptoKey>,
    data_algorithm: CryptoAlgorithm,
) -> Result<Option<PreparedSync>, String> {
    let has_options = cfg.sync_data_dir.is_some()
        || cfg.sync_static_root.is_some()
        || cfg.sync_token.is_some()
        || cfg.sync_token_file.is_some()
        || cfg.sync_token_env.is_some()
        || cfg.sync_tls_cert.is_some()
        || cfg.sync_tls_key.is_some()
        || cfg.sync_tls_ca.is_some()
        || cfg.sync_tls_require
        || cfg.sync_auth_max_failures.is_some()
        || cfg.sync_auth_failure_window_secs.is_some()
        || cfg.sync_auth_lockout_secs.is_some();
    let Some(addr) = &cfg.sync_addr else {
        if has_options {
            return Err(
                "sync_addr is required when sync_data_dir, sync_static_root, sync_token*, or sync_tls_* options are configured"
                    .to_string(),
            );
        }
        return Ok(None);
    };
    if !profile.capabilities().contains(axion::CapabilityId::Sync) {
        return Err(format!(
            "sync_addr requires the `sync` capability (profile `{}` does not enable it)",
            profile.source()
        ));
    }
    let token = load_sync_token(cfg)?;
    if (cfg.sync_tls_ca.is_some() || cfg.sync_tls_require)
        && (cfg.sync_tls_cert.is_none() || cfg.sync_tls_key.is_none())
    {
        return Err(
            "sync_tls_ca/sync_tls_require require sync_tls_cert and sync_tls_key".to_string(),
        );
    }
    if cfg.sync_tls_require && cfg.sync_tls_ca.is_none() {
        return Err("sync_tls_require requires sync_tls_ca".to_string());
    }
    let tls = match (&cfg.sync_tls_cert, &cfg.sync_tls_key) {
        (None, None) => None,
        (Some(_), None) => {
            return Err("sync_tls_cert is set without sync_tls_key; both are required".to_string())
        }
        (None, Some(_)) => {
            return Err("sync_tls_key is set without sync_tls_cert; both are required".to_string())
        }
        (Some(cert), Some(key)) => Some(
            axion_sync_server::SyncTls::from_files_with_client_auth(
                cert,
                key,
                cfg.sync_tls_ca.as_deref(),
                cfg.sync_tls_require,
            )
            .map_err(|e| format!("invalid sync TLS cert/key configuration: {e}"))?,
        ),
    };
    let auth_max_failures = cfg.sync_auth_max_failures.unwrap_or(10);
    let auth_failure_window_secs = cfg.sync_auth_failure_window_secs.unwrap_or(300);
    let auth_lockout_secs = cfg.sync_auth_lockout_secs.unwrap_or(30);
    let auth_max_failures = usize::try_from(auth_max_failures)
        .map_err(|_| "sync_auth_max_failures is too large".to_string())?;
    if auth_max_failures > 0 && (auth_failure_window_secs == 0 || auth_lockout_secs == 0) {
        return Err(
            "sync_auth_failure_window_secs and sync_auth_lockout_secs must be > 0".to_string(),
        );
    }
    let loopback = is_loopback_addr(addr, "sync_addr")?;
    if !loopback && token.is_none() && tls.is_none() && !cfg.allow_insecure {
        return Err(format!(
            "refusing to bind non-loopback sync_addr {addr} without sync_token or sync TLS (or --allow-insecure)"
        ));
    }
    let data_dir = cfg
        .sync_data_dir
        .clone()
        .unwrap_or_else(|| cfg.data_dir.join("sync"));
    if data_dir.as_os_str().is_empty() {
        return Err("sync_data_dir must not be empty".to_string());
    }
    let static_root = cfg
        .sync_static_root
        .clone()
        .unwrap_or_else(|| data_dir.clone());
    let config = SyncServerConfig {
        addr: addr.clone(),
        data_dir,
        static_root,
        auth_token: token,
        tls,
        data_key: data_key.copied(),
        data_algorithm,
        mirror: None,
        auth_max_failures,
        auth_failure_window_secs,
        auth_lockout_secs,
    };
    Ok(Some(PreparedSync {
        addr: addr.clone(),
        config,
    }))
}

pub fn prepare_serve(cfg: &ServeConfig) -> Result<PreparedServe, String> {
    if cfg.state_flush_interval_ms > MAX_STATE_FLUSH_INTERVAL_MS {
        return Err(format!(
            "state_flush_interval_ms must be <= {MAX_STATE_FLUSH_INTERVAL_MS}"
        ));
    }
    if cfg.data_dir.as_os_str().is_empty() {
        return Err("data_dir must not be empty".to_string());
    }
    let env_profile = std::env::var("AXION_PROFILE").ok();
    let profile = axion::resolve_profile(
        cfg.profile.as_deref(),
        env_profile.as_deref(),
        Some("server"),
    )
    .map_err(|e| format!("invalid serve profile: {e}"))?;
    profile
        .validate()
        .map_err(|e| format!("serve profile `{}` is not compiled: {e}", profile.source()))?;
    if !profile.capabilities().contains(axion::CapabilityId::Server) {
        return Err(format!(
            "axion serve requires the `server` capability (profile `{}` does not enable it)",
            profile.source()
        ));
    }
    if has_sharded_cluster_options(cfg) {
        let cluster = prepare_sharded_cluster(cfg, &profile)?;
        let graph_enabled = profile.capabilities().contains(axion::CapabilityId::Graph);
        return Ok(PreparedServe {
            profile,
            pg_config: PgServerConfig::default(),
            data_key: None,
            ha: None,
            data_algorithm: CryptoAlgorithm::XChaCha20Poly1305,
            sql_http: None,
            analytics: None,
            sync: None,
            graph_enabled,
            cluster: Some(cluster),
        });
    }
    let mut sql_http = prepare_sql_http(cfg, &profile)?;
    let graph_enabled = profile.capabilities().contains(axion::CapabilityId::Graph);
    let mut analytics = prepare_analytics(cfg, &profile)?;
    let addr_loopback = is_loopback_addr(&cfg.addr, "addr")?;
    let (admin_token, admin_tokens) = load_admin_tokens(cfg)?;

    let mut pg = PgServerConfig::default();

    // TLS: cert/key must be paired; enabled only after successful PEM load.
    let tls = match (&cfg.tls_cert, &cfg.tls_key) {
        (None, None) => None,
        (Some(_), None) => {
            return Err("tls_cert is set without tls_key; both are required".to_string())
        }
        (None, Some(_)) => {
            return Err("tls_key is set without tls_cert; both are required".to_string())
        }
        (Some(cert_path), Some(key_path)) => {
            let cert = fs::read(cert_path)
                .map_err(|e| format!("failed to read tls_cert {}: {e}", cert_path.display()))?;
            check_secret_file_permissions(key_path, "tls_key")?;
            let key = fs::read(key_path)
                .map_err(|e| format!("failed to read tls_key {}: {e}", key_path.display()))?;
            let loaded = load_tls_config(&cert, &key)
                .map_err(|e| format!("invalid TLS cert/key configuration: {e}"))?;
            Some(loaded)
        }
    };
    if let (Some(prepared), Some(tls_config)) = (sql_http.as_mut(), tls.as_ref()) {
        prepared.config.set_tls_config(Arc::clone(tls_config));
    }
    if let (Some(prepared), Some(tls_config)) = (analytics.as_mut(), tls.as_ref()) {
        prepared.config.set_tls_config(Arc::clone(tls_config));
    }
    let require_tls = cfg.require_tls.unwrap_or(tls.is_some());
    if require_tls && tls.is_none() {
        return Err(
            "require_tls is enabled but tls_cert and tls_key are not configured".to_string(),
        );
    }
    pg.tls = tls;
    pg.require_tls = require_tls;

    if !addr_loopback && !cfg.allow_insecure && !(pg.tls.is_some() && pg.require_tls) {
        return Err(format!(
            "refusing to bind non-loopback addr {} without required TLS; configure tls_cert/tls_key (with require_tls) or pass --allow-insecure",
            cfg.addr
        ));
    }

    if let Some(admin_addr) = &cfg.admin_addr {
        let admin_loopback = is_loopback_addr(admin_addr, "admin_addr")?;
        let token_ok = admin_token.is_some() || !admin_tokens.is_empty();
        if !admin_loopback && !token_ok {
            return Err(format!(
                "refusing to bind non-loopback admin_addr {admin_addr} without admin_token or admin_tokens"
            ));
        }
    }
    let admin_tls = match (&cfg.admin_tls_cert, &cfg.admin_tls_key) {
        (None, None) => None,
        (Some(_), None) => {
            return Err("admin_tls_cert is set without admin_tls_key; both are required".to_string())
        }
        (None, Some(_)) => {
            return Err("admin_tls_key is set without admin_tls_cert; both are required".to_string())
        }
        (Some(cert_path), Some(key_path)) => {
            let cert = fs::read(cert_path).map_err(|e| {
                format!("failed to read admin_tls_cert {}: {e}", cert_path.display())
            })?;
            check_secret_file_permissions(key_path, "admin_tls_key")?;
            let key = fs::read(key_path).map_err(|e| {
                format!("failed to read admin_tls_key {}: {e}", key_path.display())
            })?;
            let loaded = load_tls_config(&cert, &key)
                .map_err(|e| format!("invalid admin TLS cert/key configuration: {e}"))?;
            Some(loaded)
        }
    };
    if admin_tls.is_some() && cfg.admin_addr.is_none() {
        return Err("admin_tls_cert and admin_tls_key require admin_addr".to_string());
    }
    pg.admin_tls = admin_tls;
    pg.admin_token = admin_token;
    pg.admin_tokens = admin_tokens;

    if let Some(auth) = load_users(cfg)? {
        pg.auth = Some(auth);
    }
    if let Some(jwt) = load_jwt(cfg)? {
        pg = pg.with_jwt(jwt);
    }
    if let Some(ldap) = load_ldap(cfg)? {
        pg = pg.with_authenticator(ldap);
    }
    if cfg.require_auth && !pg.auth_required() {
        return Err(
            "require_auth is enabled but no authentication is configured (users/user_file, JWT/OIDC, or LDAP)"
                .to_string(),
        );
    }

    let data_key = load_data_key(cfg)?;
    let data_algorithm = parse_cipher_option(cfg.data_cipher.as_deref(), "data_cipher")?;
    let sync = prepare_sync(cfg, &profile, data_key.as_ref(), data_algorithm)?;
    let ha = prepare_ha_config_with_cipher(cfg, data_key.as_ref(), data_algorithm)?;
    let ha_capability = profile.capabilities().contains(axion::CapabilityId::Ha)
        || profile
            .capabilities()
            .contains(axion::CapabilityId::Cluster);
    if ha_capability && ha.is_none() {
        return Err(format!(
            "serve profile `{}` enables the `ha`/`cluster` capability and requires complete HA configuration (ha_role, ha_node_id, ha_listen, ha_peers; see docs/ha.md); no implicit single-node fallback",
            profile.source()
        ));
    }
    if cfg.fips_mode {
        return Err(
            "fips_mode is enabled but serve data encryption uses raw keys/plaintext which are not provider-attested; fips_strict requires an attested external KMS/HSM path (online backup KMS path is configured separately via online_backup_fips_mode) and fails closed"
                .to_string(),
        );
    }
    pg = validate_and_apply_ops_config(cfg, pg)?;
    if let Some(online) = load_online_backup_config(cfg, data_key)? {
        pg = pg.with_online_backup(online);
    }

    Ok(PreparedServe {
        profile,
        pg_config: pg,
        data_key,
        ha,
        data_algorithm,
        sql_http,
        analytics,
        sync,
        graph_enabled,
        cluster: None,
    })
}

// ---------------------------------------------------------------------------
// Server startup
// ---------------------------------------------------------------------------

fn validate_reload_immutable(old: &ServeConfig, new: &ServeConfig) -> Result<(), String> {
    let mut changed = Vec::new();
    macro_rules! check_immutable {
        ($field:ident) => {
            if old.$field != new.$field {
                changed.push(stringify!($field));
            }
        };
    }
    check_immutable!(addr);
    check_immutable!(data_dir);
    check_immutable!(profile);
    check_immutable!(sql_http_addr);
    check_immutable!(sql_http_token);
    check_immutable!(sql_http_token_file);
    check_immutable!(sql_http_token_env);
    check_immutable!(sql_http_read_only);
    check_immutable!(sql_http_max_request_bytes);
    check_immutable!(sql_http_max_sql_bytes);
    check_immutable!(sql_http_max_result_rows);
    check_immutable!(sql_http_max_response_bytes);
    check_immutable!(sql_http_max_statements);
    check_immutable!(cluster_http_addr);
    check_immutable!(cluster_shard_count);
    check_immutable!(cluster_data_dir);
    check_immutable!(cluster_shard_dirs);
    check_immutable!(cluster_coordinator_dirs);
    check_immutable!(cluster_pg_addr);
    check_immutable!(cluster_control_addr);
    check_immutable!(cluster_node_id);
    check_immutable!(cluster_peers);
    check_immutable!(cluster_token);
    check_immutable!(cluster_token_file);
    check_immutable!(cluster_token_env);
    check_immutable!(cluster_control_data_dir);
    check_immutable!(cluster_shard_replicas);
    check_immutable!(cluster_replica_token);
    check_immutable!(cluster_replica_token_file);
    check_immutable!(cluster_replica_token_env);
    check_immutable!(cluster_tls_ca);
    check_immutable!(analytics_addr);
    check_immutable!(analytics_token);
    check_immutable!(analytics_token_file);
    check_immutable!(analytics_token_env);
    check_immutable!(sync_addr);
    check_immutable!(sync_data_dir);
    check_immutable!(sync_static_root);
    check_immutable!(sync_token);
    check_immutable!(sync_token_file);
    check_immutable!(sync_token_env);
    check_immutable!(sync_auth_max_failures);
    check_immutable!(sync_auth_failure_window_secs);
    check_immutable!(sync_auth_lockout_secs);
    check_immutable!(maintenance_interval_ms);
    check_immutable!(state_flush_interval_ms);
    check_immutable!(admin_addr);
    check_immutable!(data_key_file);
    check_immutable!(data_key_env);
    check_immutable!(ha_key_file);
    check_immutable!(ha_key_env);
    check_immutable!(data_cipher);
    check_immutable!(fips_mode);
    check_immutable!(api_keys_file);
    check_immutable!(audit_file);
    check_immutable!(audit_max_entries);
    check_immutable!(quota_file);
    check_immutable!(metrics_file);
    check_immutable!(max_connections);
    check_immutable!(max_pending_queries);
    check_immutable!(read_timeout_ms);
    check_immutable!(write_timeout_ms);
    check_immutable!(idle_timeout_ms);
    check_immutable!(shutdown_grace_ms);
    check_immutable!(auth_max_failures);
    check_immutable!(auth_failure_window_secs);
    check_immutable!(auth_lockout_secs);
    check_immutable!(online_backup_repo);
    check_immutable!(online_backup_prefix);
    check_immutable!(online_backup_incremental);
    check_immutable!(online_backup_async);
    check_immutable!(online_backup_max_jobs);
    check_immutable!(online_backup_jobs_file);
    check_immutable!(online_backup_key_file);
    check_immutable!(online_backup_key_env);
    check_immutable!(online_backup_cipher);
    check_immutable!(online_backup_kms_url);
    check_immutable!(online_backup_kms_timeout_ms);
    check_immutable!(online_backup_kms_token_env);
    check_immutable!(online_backup_fips_mode);
    check_immutable!(online_backup_kms_attestation_provider);
    check_immutable!(online_backup_kms_attestation_module);
    check_immutable!(online_backup_kms_attestation_certificate);
    check_immutable!(allow_insecure);
    check_immutable!(ha_role);
    check_immutable!(ha_node_id);
    check_immutable!(ha_listen);
    check_immutable!(ha_peers);
    check_immutable!(ha_primary_addr);
    check_immutable!(ha_sync_replicas);
    check_immutable!(ha_promote);
    check_immutable!(ha_force_promote);
    check_immutable!(ha_quorum_timeout_ms);
    check_immutable!(ha_io_timeout_ms);
    check_immutable!(ha_token);
    check_immutable!(ha_token_file);
    check_immutable!(ha_token_env);
    check_immutable!(ha_tls_cert);
    check_immutable!(ha_tls_key);
    check_immutable!(ha_tls_ca);
    check_immutable!(ha_tls_require);
    check_immutable!(ha_tls_client_cert);
    check_immutable!(ha_tls_client_key);
    check_immutable!(ha_tls_server_name);
    check_immutable!(ha_compact_after_entries);
    check_immutable!(ha_compact_after_bytes);
    check_immutable!(ha_auto_election);
    check_immutable!(ha_election_timeout_ms);
    check_immutable!(ha_heartbeat_interval_ms);
    check_immutable!(ha_leader_lease_ms);
    check_immutable!(ha_read_max_staleness_ms);
    if changed.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "cannot reload immutable config key(s): {} (restart required)",
            changed.join(", ")
        ))
    }
}

fn reload_serve_config(
    cfg: &ServeConfig,
    expected_data_key: Option<CryptoKey>,
) -> Result<PreparedServe, String> {
    let args = cfg
        .reload_args
        .as_deref()
        .ok_or_else(|| "no startup arguments captured for reload".to_string())?;
    let new_cfg = parse_serve_args(args)?;
    validate_reload_immutable(cfg, &new_cfg)?;
    let prepared = prepare_serve(&new_cfg)?;
    if prepared.data_key != expected_data_key {
        return Err("data key change requires restart".to_string());
    }
    Ok(prepared)
}

pub fn run_serve(cfg: &ServeConfig, prepared: PreparedServe) -> Result<(), String> {
    if cfg.allow_insecure {
        eprintln!(
            "warning: --allow-insecure permits non-loopback plaintext binds; do not use in production"
        );
    }
    let _data_lock = crate::lock::DataDirLock::acquire(&cfg.data_dir)
        .map_err(|e| format!("cannot start server: {e}"))?;
    let enable_hybrid = prepared
        .profile
        .capabilities()
        .contains(axion::CapabilityId::Hybrid);
    let PreparedServe {
        profile: _,
        pg_config,
        data_key: expected_data_key,
        ha,
        data_algorithm,
        sql_http,
        sync,
        analytics,
        cluster,
        graph_enabled,
    } = prepared;
    if let Some(cluster) = cluster {
        return run_sharded_cluster_serve(cfg, cluster);
    }
    match expected_data_key {
        Some(key) => {
            let env = OsEnv::new(cfg.data_dir.clone())
                .map_err(|e| format!("failed to open data directory {}: {e}", cfg.data_dir.display()))?;
            let encrypted =
                EncryptedEnv::new_with_algorithm(env, key, data_algorithm);
            let hybrid_router = if enable_hybrid {
                let (dir, placeholder) =
                    create_placeholder_engine_encrypted(key, data_algorithm)?;
                Some(Arc::new(
                    axion::hybrid_api::HybridServerRouter::from_placeholder_engine(
                        placeholder,
                        "axion",
                        axion::RefreshPolicy::manual(),
                        Some(dir),
                    )
                    .map_err(|e| format!("failed to initialize hybrid SQL router: {e}"))?,
                ))
            } else {
                None
            };
            serve_with_env(
                encrypted,
                cfg,
                pg_config,
                ha,
                sql_http,
                analytics,
                sync,
                graph_enabled,
                hybrid_router,
                data_algorithm,
                "encrypted",
                expected_data_key,
            )
        }
        None => {
            let env = OsEnv::new(cfg.data_dir.clone())
                .map_err(|e| format!("failed to open data directory {}: {e}", cfg.data_dir.display()))?;
            let hybrid_router = if enable_hybrid {
                let (dir, placeholder) = create_placeholder_engine_plain()?;
                Some(Arc::new(
                    axion::hybrid_api::HybridServerRouter::from_placeholder_engine(
                        placeholder,
                        "axion",
                        axion::RefreshPolicy::manual(),
                        Some(dir),
                    )
                    .map_err(|e| format!("failed to initialize hybrid SQL router: {e}"))?,
                ))
            } else {
                None
            };
            serve_with_env(
                env,
                cfg,
                pg_config,
                ha,
                sql_http,
                analytics,
                sync,
                graph_enabled,
                hybrid_router,
                data_algorithm,
                "plaintext",
                None,
            )
        }
    }
}

fn run_sharded_cluster_serve(
    cfg: &ServeConfig,
    cluster: PreparedCluster,
) -> Result<(), String> {
    let shutdown = Arc::new(AtomicBool::new(false));
    let reload_requested = Arc::new(AtomicBool::new(false));
    shutdown_signal::install(Arc::clone(&shutdown), reload_requested);
    let PreparedCluster {
        http_addr,
        pg_addr,
        pg_config,
        pg_max_sql_bytes,
        control,
        shard_replicas,
        shard_replica_token,
        cluster_tls_client,
        shard_dirs,
        coordinator_dirs,
        sql_http,
        shutdown_grace,
    } = cluster;
    let pg_auth_required = pg_config
        .as_ref()
        .is_some_and(|cfg| cfg.auth_required());
    let pg_tls_required = pg_config
        .as_ref()
        .is_some_and(|cfg| cfg.tls.is_some() && cfg.require_tls);
    let http = http_addr.map(|http_addr| axion::ShardedClusterServeConfig {
        http_addr,
        sql_http,
        shutdown_grace,
    });
    let pg = match (pg_addr, pg_config) {
        (Some(pg_addr), Some(pg_config)) => Some(axion::ShardedPgConfig {
            pg_addr,
            pg_config,
            max_sql_bytes: pg_max_sql_bytes,
        }),
        _ => None,
    };
    let node_config = axion::ShardedClusterNodeServeConfig {
        http,
        pg,
        control,
        shard_replicas,
        shard_replica_token,
        shard_replica_tls: cluster_tls_client,
        shutdown_grace,
    };
    let mut server = axion::ShardedSqlServer::bind_node_disk(
        &shard_dirs,
        &coordinator_dirs,
        node_config,
        Arc::clone(&shutdown),
    )
    .map_err(|e| format!("failed to start sharded cluster server: {e}"))?;
    if let Some(addr) = server.local_http_addr() {
        println!(
            "AxionDB sharded SQL HTTP listening on {} (profile: cluster, shards: {}, data-dir: {}, storage: plaintext)",
            addr,
            server.shard_count(),
            cfg.data_dir.display()
        );
    }
    if let Some(addr) = server.local_pg_addr() {
        println!(
            "AxionDB sharded PGWire listening on {} (profile: cluster, shards: {}, data-dir: {}, storage: plaintext, auth: {}, tls_required: {})",
            addr,
            server.shard_count(),
            cfg.data_dir.display(),
            if pg_auth_required { "configured" } else { "none" },
            pg_tls_required
        );
    }
    if let Some(status) = server.control_status() {
        println!(
            "AxionDB cluster control plane listening on {} (node_id: {}, role: {}, term: {}, epoch: {}, commit_index: {}, applied_index: {}, snapshot_index: {}, metadata_revision: {}, high_water: {}, intents: {}, members: {}, quorum: {})",
            status.addr,
            status.node_id,
            status.role,
            status.term,
            status.epoch,
            status.commit_index,
            status.applied_index,
            status.snapshot_index,
            status.metadata_revision,
            status.high_water,
            status.intent_count,
            status.member_count,
            status.quorum
        );
    }
    while !shutdown.load(Ordering::SeqCst) {
        thread::sleep(Duration::from_millis(25));
    }
    server
        .stop()
        .map_err(|e| format!("sharded cluster server error: {e}"))
}

/// `axion cluster replica --shard <n> --addr <host:port> --data-dir <dir> [--tls-cert <pem> --tls-key <pem>]`
/// runs a synchronous shard replica process for the sharded cluster serve mode.
pub fn run_cluster_replica(args: &[String]) -> Result<(), String> {
    let mut shard: Option<usize> = None;
    let mut addr: Option<String> = None;
    let mut data_dir: Option<PathBuf> = None;
    let mut token: Option<String> = None;
    let mut token_file: Option<PathBuf> = None;
    let mut token_env: Option<String> = None;
    let mut tls_cert: Option<PathBuf> = None;
    let mut tls_key: Option<PathBuf> = None;
    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "--shard" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| "missing value for --shard".to_string())?;
                shard = Some(
                    raw.parse::<usize>()
                        .map_err(|_| format!("invalid --shard value: {raw}"))?,
                );
            }
            "--addr" => {
                i += 1;
                addr = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --addr".to_string())?
                        .clone(),
                );
            }
            "--data-dir" => {
                i += 1;
                data_dir = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| "missing value for --data-dir".to_string())?,
                ));
            }
            "--token" => {
                i += 1;
                token = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --token".to_string())?
                        .clone(),
                );
            }
            "--token-file" => {
                i += 1;
                token_file = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| "missing value for --token-file".to_string())?,
                ));
            }
            "--token-env" => {
                i += 1;
                token_env = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --token-env".to_string())?
                        .clone(),
                );
            }
            "--tls-cert" => {
                i += 1;
                tls_cert = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| "missing value for --tls-cert".to_string())?,
                ));
            }
            "--tls-key" => {
                i += 1;
                tls_key = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| "missing value for --tls-key".to_string())?,
                ));
            }
            other => return Err(format!("unknown cluster replica option: {other}")),
        }
        i += 1;
    }
    let shard = shard.ok_or_else(|| "cluster replica requires --shard <n>".to_string())?;
    let addr = addr.ok_or_else(|| "cluster replica requires --addr <host:port>".to_string())?;
    let data_dir =
        data_dir.ok_or_else(|| "cluster replica requires --data-dir <dir>".to_string())?;
    let sources = [token.is_some(), token_file.is_some(), token_env.is_some()]
        .into_iter()
        .filter(|x| *x)
        .count();
    if sources > 1 {
        return Err("specify only one of --token, --token-file, or --token-env".to_string());
    }
    if let Some(path) = &token_file {
        check_secret_file_permissions(path, "token_file")?;
        let raw = fs::read_to_string(path)
            .map_err(|e| format!("failed to read token_file {}: {e}", path.display()))?;
        let value = raw.trim_end_matches(['\r', '\n']).to_string();
        if value.is_empty() {
            return Err(format!("token_file {} is empty", path.display()));
        }
        token = Some(value);
    }
    if let Some(var) = &token_env {
        if var.is_empty() {
            return Err("--token-env must not be empty".to_string());
        }
        let value = std::env::var(var)
            .map_err(|_| format!("environment variable {var} is not set"))?;
        if value.is_empty() {
            return Err(format!("environment variable {var} is empty"));
        }
        token = Some(value);
    }
    let tls_server = match (&tls_cert, &tls_key) {
        (None, None) => None,
        (Some(_), None) => return Err("--tls-cert requires --tls-key".to_string()),
        (None, Some(_)) => return Err("--tls-key requires --tls-cert".to_string()),
        (Some(cert_path), Some(key_path)) => {
            let cert = fs::read(cert_path)
                .map_err(|e| format!("failed to read --tls-cert {}: {e}", cert_path.display()))?;
            check_secret_file_permissions(key_path, "tls_key")?;
            let key = fs::read(key_path)
                .map_err(|e| format!("failed to read --tls-key {}: {e}", key_path.display()))?;
            Some(
                load_tls_config(&cert, &key)
                    .map_err(|e| format!("invalid replica TLS cert/key configuration: {e}"))?,
            )
        }
    };
    let cfg = axion::ShardedReplicaConfig {
        shard_index: shard,
        listen_addr: addr,
        data_dir: data_dir.clone(),
        token: token.clone(),
        tls_server,
    };
    let shutdown = Arc::new(AtomicBool::new(false));
    let reload = Arc::new(AtomicBool::new(false));
    shutdown_signal::install(Arc::clone(&shutdown), reload);
    let mut server = axion::ShardedReplicaServer::start_with_shutdown(cfg, Arc::clone(&shutdown))
        .map_err(|e| format!("start shard replica: {e}"))?;
    println!(
        "AxionDB shard replica listening on {} (shard: {}, data-dir: {}, token_required: {}, tls: {})",
        server.local_addr(),
        server.shard_index(),
        data_dir.display(),
        token.is_some(),
        tls_cert.is_some()
    );
    while !shutdown.load(Ordering::SeqCst) {
        thread::sleep(Duration::from_millis(25));
    }
    server.stop();
    Ok(())
}

/// `axion cluster status --addr <host:port> [--addr ...] [--token ...] [--tls-ca <pem>]`
/// queries local diagnostic status from control-plane nodes and prints
/// topology/leader/epoch/journal state (text or `--json`).
pub fn run_cluster_status(args: &[String]) -> Result<(), String> {
    let mut addrs: Vec<String> = Vec::new();
    let mut token: Option<String> = None;
    let mut token_file: Option<PathBuf> = None;
    let mut token_env: Option<String> = None;
    let mut tls_ca: Option<PathBuf> = None;
    let mut tls_server_name: Option<String> = None;
    let mut timeout_ms: u64 = 1500;
    let mut json = false;
    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" | "--control-addr" => {
                i += 1;
                let Some(value) = args.get(i) else {
                    return Err("missing value for --addr".to_string());
                };
                for part in value.split(',') {
                    let part = part.trim();
                    if part.is_empty() {
                        return Err("--addr entries must not be empty".to_string());
                    }
                    addrs.push(part.to_string());
                }
            }
            "--token" => {
                i += 1;
                token = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --token".to_string())?
                        .clone(),
                );
            }
            "--token-file" => {
                i += 1;
                token_file = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| "missing value for --token-file".to_string())?,
                ));
            }
            "--token-env" => {
                i += 1;
                token_env = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --token-env".to_string())?
                        .clone(),
                );
            }
            "--timeout-ms" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| "missing value for --timeout-ms".to_string())?;
                timeout_ms = raw
                    .parse::<u64>()
                    .map_err(|_| format!("invalid --timeout-ms value: {raw}"))?;
                if timeout_ms == 0 {
                    return Err("--timeout-ms must be > 0".to_string());
                }
            }
            "--tls-ca" => {
                i += 1;
                tls_ca = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| "missing value for --tls-ca".to_string())?,
                ));
            }
            "--tls-server-name" => {
                i += 1;
                tls_server_name = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --tls-server-name".to_string())?
                        .clone(),
                );
            }
            "--json" => json = true,
            other => return Err(format!("unknown cluster status option: {other}")),
        }
        i += 1;
    }
    if addrs.is_empty() {
        return Err("cluster status requires at least one --addr <host:port>".to_string());
    }
    let sources = [
        token.is_some(),
        token_file.is_some(),
        token_env.is_some(),
    ]
    .into_iter()
    .filter(|x| *x)
    .count();
    if sources > 1 {
        return Err("specify only one of --token, --token-file, or --token-env".to_string());
    }
    if let Some(path) = &token_file {
        check_secret_file_permissions(path, "token_file")?;
        let raw = fs::read_to_string(path)
            .map_err(|e| format!("failed to read token_file {}: {e}", path.display()))?;
        let trimmed = raw.trim_end_matches(['\r', '\n']).to_string();
        if trimmed.is_empty() {
            return Err(format!("token_file {} is empty", path.display()));
        }
        token = Some(trimmed);
    }
    if let Some(var) = &token_env {
        if var.is_empty() {
            return Err("--token-env must not be empty".to_string());
        }
        let value = std::env::var(var)
            .map_err(|_| format!("environment variable {var} is not set"))?;
        if value.is_empty() {
            return Err(format!("environment variable {var} is empty"));
        }
        token = Some(value);
    }
    if let Some(token) = &token {
        if token.is_empty() || token.len() > 512 {
            return Err("cluster token must be 1..=512 bytes".to_string());
        }
    }
    if tls_server_name.is_some() && tls_ca.is_none() {
        return Err("--tls-server-name requires --tls-ca".to_string());
    }
    if tls_server_name.as_deref().is_some_and(|name| name.trim().is_empty()) {
        return Err("--tls-server-name must not be empty".to_string());
    }
    let tls_client = match &tls_ca {
        Some(path) => {
            let ca = fs::read(path)
                .map_err(|e| format!("failed to read --tls-ca {}: {e}", path.display()))?;
            Some(
                load_client_tls_config(&ca)
                    .map_err(|e| format!("invalid --tls-ca configuration: {e}"))?,
            )
        }
        None => None,
    };
    let timeout = Duration::from_millis(timeout_ms);
    let mut statuses = Vec::new();
    let mut errors = Vec::new();
    for addr in &addrs {
        let status = match &tls_client {
            Some(client) => axion::ShardedControlPlaneClient::request_status_at_with_tls(
                addr,
                token.as_deref(),
                timeout,
                Arc::clone(client),
                tls_server_name.clone(),
            ),
            None => axion::ShardedControlPlaneClient::request_status_at(
                addr,
                token.as_deref(),
                timeout,
            ),
        };
        match status {
            Ok(status) => statuses.push(status),
            Err(err) => errors.push(format!("{addr}: {err}")),
        }
    }
    if json {
        let mut out = String::from("{\"ok\":");
        out.push_str(if errors.is_empty() { "true" } else { "false" });
        out.push_str(",\"nodes\":[");
        for (idx, st) in statuses.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            let esc = |v: &str| v.replace('\\', "\\\\").replace('"', "\\\"");
            out.push_str(&format!(
                "{{\"addr\":\"{}\",\"node_id\":{},\"role\":\"{}\",\"term\":{},\"epoch\":{},\"leader_id\":{},\"leader_addr\":{},\"commit_index\":{},\"applied_index\":{},\"last_log_index\":{},\"snapshot_index\":{},\"metadata_revision\":{},\"routing_version\":{},\"high_water\":{},\"intent_count\":{},\"member_count\":{},\"quorum\":{},\"needs_log_repair\":{}}}",
                esc(&st.addr),
                st.node_id,
                esc(&st.role),
                st.term,
                st.epoch,
                st.leader_id
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "null".to_string()),
                st.leader_addr
                    .as_ref()
                    .map(|v| format!("\"{}\"", esc(v)))
                    .unwrap_or_else(|| "null".to_string()),
                st.commit_index,
                st.applied_index,
                st.last_log_index,
                st.snapshot_index,
                st.metadata_revision,
                st.routing_version
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "null".to_string()),
                st.high_water,
                st.intent_count,
                st.member_count,
                st.quorum,
                st.needs_log_repair,
            ));
        }
        out.push_str("],\"errors\":[");
        for (idx, err) in errors.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push('"');
            out.push_str(&err.replace('\\', "\\\\").replace('"', "\\\""));
            out.push('"');
        }
        out.push_str("]}");
        println!("{out}");
    } else {
        for st in &statuses {
            println!(
                "node_id={} addr={} role={} term={} epoch={} leader_id={} leader_addr={} commit_index={} applied_index={} last_log_index={} snapshot_index={} metadata_revision={} routing_version={} high_water={} intents={} members={} quorum={} needs_log_repair={}",
                st.node_id,
                st.addr,
                st.role,
                st.term,
                st.epoch,
                st.leader_id
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "none".to_string()),
                st.leader_addr.as_deref().unwrap_or("none"),
                st.commit_index,
                st.applied_index,
                st.last_log_index,
                st.snapshot_index,
                st.metadata_revision,
                st.routing_version
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "none".to_string()),
                st.high_water,
                st.intent_count,
                st.member_count,
                st.quorum,
                st.needs_log_repair,
            );
        }
        for err in &errors {
            eprintln!("error: {err}");
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(format!("failed to query {} control-plane node(s)", errors.len()))
    }
}

#[cfg(unix)]
mod shutdown_signal {
    use super::*;
    use std::ffi::c_void;

    static SHUTDOWN_SLOT: AtomicPtr<AtomicBool> = AtomicPtr::new(std::ptr::null_mut());
    static RELOAD_SLOT: AtomicPtr<AtomicBool> = AtomicPtr::new(std::ptr::null_mut());

    extern "C" {
        fn signal(signum: i32, handler: *mut c_void) -> *mut c_void;
    }

    extern "C" fn handle_shutdown_signal(_signum: i32) {
        let ptr = SHUTDOWN_SLOT.load(Ordering::SeqCst);
        if !ptr.is_null() {
            // Signal-safe: only an atomic store on the pre-allocated flag.
            unsafe {
                (*ptr).store(true, Ordering::SeqCst);
            }
        }
    }

    extern "C" fn handle_reload_signal(_signum: i32) {
        let ptr = RELOAD_SLOT.load(Ordering::SeqCst);
        if !ptr.is_null() {
            // Signal-safe: only an atomic store on the pre-allocated flag.
            unsafe {
                (*ptr).store(true, Ordering::SeqCst);
            }
        }
    }

    fn install_slot(slot: &AtomicPtr<AtomicBool>, flag: Arc<AtomicBool>) {
        let raw = Arc::into_raw(flag) as *mut AtomicBool;
        let old = slot.swap(raw, Ordering::SeqCst);
        if !old.is_null() {
            unsafe {
                drop(Arc::from_raw(old as *const AtomicBool));
            }
        }
    }

    pub fn install(shutdown: Arc<AtomicBool>, reload: Arc<AtomicBool>) {
        // SIGINT/SIGTERM/SIGHUP are 2/15/1 on Linux and other Unix platforms supported here.
        const SIGINT: i32 = 2;
        const SIGTERM: i32 = 15;
        const SIGHUP: i32 = 1;
        install_slot(&SHUTDOWN_SLOT, shutdown);
        install_slot(&RELOAD_SLOT, reload);
        let handler = handle_shutdown_signal as *const () as *mut c_void;
        let reload_handler = handle_reload_signal as *const () as *mut c_void;
        unsafe {
            signal(SIGINT, handler);
            signal(SIGTERM, handler);
            signal(SIGHUP, reload_handler);
        }
    }
}

#[cfg(not(unix))]
mod shutdown_signal {
    use super::*;

    pub fn install(_shutdown: Arc<AtomicBool>, _reload: Arc<AtomicBool>) {
        // Non-Unix builds rely on normal process termination; serve_with_shutdown still
        // flushes state when the accept loop exits.
    }
}

struct HaStandbyHook {
    standby: Arc<HaStandby>,
}

impl axion_pgwire::HaReplicationHook for HaStandbyHook {
    fn check_fenced(&self) -> Result<(), String> {
        self.standby.check_fenced().map_err(|e| e.to_string())
    }

    fn is_read_only(&self) -> bool {
        self.standby.is_read_only()
    }

    fn check_read(&self) -> Result<(), String> {
        self.standby.check_read().map_err(|e| e.to_string())
    }

    fn replicate(&self, frames: &[axion_storage::WalFrame]) -> Result<(), String> {
        self.standby.replicate_frames(frames).map_err(|e| e.to_string())
    }
}

struct HaWalReplicator {
    primary: Arc<HaPrimary>,
}

impl axion_sync_server::bridge::WalReplicator for HaWalReplicator {
    fn replicate(&self, frames: &[axion_storage::WalFrame]) -> Result<(), String> {
        self.primary
            .replicate_frames(frames)
            .map_err(|e| e.to_string())
    }
}

struct HaPrimaryHook {
    primary: Arc<HaPrimary>,
}

impl axion_pgwire::HaReplicationHook for HaPrimaryHook {
    fn check_fenced(&self) -> Result<(), String> {
        self.primary.check_fenced().map_err(|e| e.to_string())
    }

    fn replicate(&self, frames: &[axion_storage::WalFrame]) -> Result<(), String> {
        self.primary.replicate_frames(frames).map_err(|e| e.to_string())
    }
}

struct ServeGraphAux {
    service: Arc<GraphSqlService>,
}

impl axion_ha::HaAuxState for ServeGraphAux {
    fn export_aux_snapshot(&self) -> Result<Vec<u8>, String> {
        self.service
            .export_replication_snapshot()
            .map_err(|e| e.to_string())
    }

    fn install_aux_snapshot(&self, bytes: &[u8]) -> Result<(), String> {
        self.service
            .install_replication_snapshot(bytes)
            .map_err(|e| e.to_string())
    }

    fn apply_aux_frame(&self, payload: &[u8]) -> Result<(), String> {
        let batch = axion::graph::GraphWalBatch::decode(payload).map_err(|e| e.to_string())?;
        self.service
            .apply_replication_batch(&batch)
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
}

struct GraphPrimaryReplicationHook {
    primary: Arc<HaPrimary>,
}

impl axion::graph::GraphReplicationHook for GraphPrimaryReplicationHook {
    fn check_write_allowed(&self) -> Result<(), String> {
        self.primary.check_fenced().map_err(|e| e.to_string())
    }

    fn replicate(&self, batch: &axion::graph::GraphWalBatch) -> Result<(), String> {
        let bytes = batch.encode().map_err(|e| e.to_string())?;
        self.primary
            .replicate_aux_frame(&bytes)
            .map_err(|e| e.to_string())
    }
}

struct GraphStandbyReplicationHook {
    standby: Arc<HaStandby>,
}

impl axion::graph::GraphReplicationHook for GraphStandbyReplicationHook {
    fn check_write_allowed(&self) -> Result<(), String> {
        if self.standby.is_read_only() {
            return Err("HA standby is read-only; graph writes are rejected".to_string());
        }
        self.standby.check_fenced().map_err(|e| e.to_string())
    }

    fn replicate(&self, batch: &axion::graph::GraphWalBatch) -> Result<(), String> {
        let bytes = batch.encode().map_err(|e| e.to_string())?;
        self.standby
            .replicate_aux_frame(&bytes)
            .map_err(|e| e.to_string())
    }
}

fn placeholder_scratch_dir() -> PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let id = NEXT.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "axion-cli-hybrid-router-{}-{id}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    dir
}

fn create_placeholder_engine_plain(
) -> Result<(PathBuf, TableEngine<OsEnv>), String> {
    let dir = placeholder_scratch_dir();
    let env = OsEnv::new(dir.clone())
        .map_err(|e| format!("failed to create hybrid router scratch dir: {e}"))?;
    let engine = TableEngine::open_owned(env, "placeholder")
        .map_err(|e| format!("failed to open hybrid router placeholder engine: {e}"))?;
    Ok((dir, engine))
}

fn create_placeholder_engine_encrypted(
    key: CryptoKey,
    algorithm: CryptoAlgorithm,
) -> Result<(PathBuf, TableEngine<EncryptedEnv<OsEnv>>), String> {
    let dir = placeholder_scratch_dir();
    let env = OsEnv::new(dir.clone())
        .map_err(|e| format!("failed to create hybrid router scratch dir: {e}"))?;
    let encrypted = EncryptedEnv::new_with_algorithm(env, key, algorithm);
    let engine = TableEngine::open_owned(encrypted, "placeholder")
        .map_err(|e| format!("failed to open hybrid router placeholder engine: {e}"))?;
    Ok((dir, engine))
}

fn serve_with_env<E: Environment + Send + Sync + 'static>(
    env: E,
    cfg: &ServeConfig,
    mut pg_config: PgServerConfig,
    ha: Option<HaConfig>,
    sql_http: Option<PreparedSqlHttp>,
    analytics: Option<PreparedAnalytics>,
    sync: Option<PreparedSync>,
    graph_enabled: bool,
    hybrid_router: Option<Arc<axion::hybrid_api::HybridServerRouter<E>>>,
    data_algorithm: CryptoAlgorithm,
    storage_mode: &str,
    expected_data_key: Option<CryptoKey>,
) -> Result<(), String>
where
    E::File: Send,
{
    let shutdown = Arc::new(AtomicBool::new(false));
    let reload_requested = Arc::new(AtomicBool::new(false));
    shutdown_signal::install(Arc::clone(&shutdown), Arc::clone(&reload_requested));
    let engine = Arc::new(Mutex::new(
        TableEngine::open_owned(env, "axion")
            .map_err(|e| format!("failed to open TableEngine: {e}"))?,
    ));
    let graph_service: Option<Arc<GraphSqlService>> = if graph_enabled {
        let sidecar = Arc::new(CliGraphSidecar {
            dir: cfg.data_dir.clone(),
            key: expected_data_key,
            algorithm: data_algorithm,
        });
        Some(Arc::new(
            GraphSqlService::from_sidecar(sidecar)
                .map_err(|e| format!("failed to load graph sidecar: {e}"))?,
        ))
    } else {
        None
    };
    if let Some(graph) = &graph_service {
        pg_config = pg_config.with_graph_hook(
            Arc::clone(graph) as Arc<dyn axion_pgwire::GraphSqlHook>,
        );
    }
    let graph_aux: Option<Arc<dyn axion_ha::HaAuxState>> = graph_service.as_ref().map(|service| {
        Arc::new(ServeGraphAux {
            service: Arc::clone(service),
        }) as Arc<dyn axion_ha::HaAuxState>
    });
    let mut ha_primary: Option<Arc<HaPrimary>> = None;
    let mut ha_standby: Option<Arc<HaStandby>> = None;
    let mut ha_description = String::new();
    if let Some(ha_cfg) = ha {
        match &ha_cfg.role {
            HaRole::Primary { .. } => {
                match HaPrimary::start_with_aux(
                    Arc::clone(&engine),
                    ha_cfg.clone(),
                    graph_aux.clone(),
                ) {
                    Ok(primary) => {
                        let primary = Arc::new(primary);
                        ha_description = format!(
                            "ha=primary node={} ha_listen={} epoch={} auto_election={} tls={}",
                            ha_cfg.node_id,
                            primary.local_addr(),
                            primary.status().epoch,
                            ha_cfg.auto_election,
                            ha_cfg.tls_settings().enabled()
                        );
                        pg_config = pg_config.with_ha_hook(Arc::new(HaPrimaryHook {
                            primary: Arc::clone(&primary),
                        }));
                        ha_primary = Some(primary);
                    }
                    Err(err)
                        if ha_cfg.auto_election
                            && matches!(
                                err,
                                axion_ha::HaError::Fenced(_) | axion_ha::HaError::Quorum(_)
                            ) =>
                    {
                        eprintln!(
                            "axion serve: old primary is stale/fenced ({err}); rejoining as read-only auto standby"
                        );
                        let mut standby_cfg = ha_cfg.clone();
                        standby_cfg.role = HaRole::Standby;
                        let standby = Arc::new(
                            HaStandby::start_with_aux(
                                Arc::clone(&engine),
                                standby_cfg,
                                graph_aux.clone(),
                            )
                                .map_err(|e| format!("failed to start HA standby: {e}"))?,
                        );
                        ha_description = format!(
                            "ha=standby node={} ha_listen={} epoch={} read_only=true auto_election={} tls={}",
                            ha_cfg.node_id,
                            standby.local_addr(),
                            standby.status().epoch,
                            ha_cfg.auto_election,
                            ha_cfg.tls_settings().enabled()
                        );
                        pg_config = pg_config.with_ha_hook(Arc::new(HaStandbyHook {
                            standby: Arc::clone(&standby),
                        }));
                        ha_standby = Some(standby);
                    }
                    Err(err) => {
                        return Err(format!("failed to start HA primary: {err}"));
                    }
                }
            }
            HaRole::Standby => {
                let standby = Arc::new(
                    HaStandby::start_with_aux(
                        Arc::clone(&engine),
                        ha_cfg.clone(),
                        graph_aux.clone(),
                    )
                        .map_err(|e| format!("failed to start HA standby: {e}"))?,
                );
                ha_description = format!(
                    "ha=standby node={} ha_listen={} epoch={} read_only={} auto_election={} tls={}",
                    ha_cfg.node_id,
                    standby.local_addr(),
                    standby.status().epoch,
                    standby.is_read_only(),
                    ha_cfg.auto_election,
                    ha_cfg.tls_settings().enabled()
                );
                if ha_cfg.auto_election || ha_cfg.read_max_staleness.is_some() {
                    pg_config = pg_config.with_ha_hook(Arc::new(HaStandbyHook {
                        standby: Arc::clone(&standby),
                    }));
                } else {
                    pg_config = pg_config.with_read_only(true);
                }
                ha_standby = Some(standby);
            }
        }
    }
    if let Some(graph) = &graph_service {
        if let Some(primary) = &ha_primary {
            graph.set_replication_hook(Arc::new(GraphPrimaryReplicationHook {
                primary: Arc::clone(primary),
            }));
        } else if let Some(standby) = &ha_standby {
            graph.set_replication_hook(Arc::new(GraphStandbyReplicationHook {
                standby: Arc::clone(standby),
            }));
        }
    }
    let pg_router: Option<Arc<dyn axion_pgwire::SqlRoutingHook<E>>> = hybrid_router
        .as_ref()
        .map(|r| Arc::clone(r) as Arc<dyn axion_pgwire::SqlRoutingHook<E>>);
    let server = Arc::new(
        PgServer::bind_with_config_and_router(
            &cfg.addr,
            Arc::clone(&engine),
            pg_config,
            pg_router,
        )
        .map_err(|e| format!("failed to bind PostgreSQL wire server at {}: {e}", cfg.addr))?,
    );
    if cfg.maintenance_interval_ms > 0 {
        let maintenance_engine = Arc::clone(&engine);
        let interval = Duration::from_millis(cfg.maintenance_interval_ms);
        thread::spawn(move || loop {
            thread::sleep(interval);
            if let Ok(mut guard) = maintenance_engine.lock() {
                let _ = guard.checkpoint_owned();
            }
        });
    }
    let bound = server
        .local_addr()
        .map_err(|e| format!("failed to read local server address: {e}"))?;
    println!(
        "AxionDB PGWire v3 listening on {bound} (data-dir: {}, maintenance: {} ms, storage: {}{})",
        cfg.data_dir.display(),
        cfg.maintenance_interval_ms,
        storage_mode,
        if ha_description.is_empty() {
            String::new()
        } else {
            format!(", {ha_description}")
        }
    );
    if let Some(admin_addr) = &cfg.admin_addr {
        let admin = server.spawn_admin_http_server(admin_addr).map_err(|e| {
            format!("failed to bind admin HTTP server at {admin_addr}: {e}")
        })?;
        println!("AxionDB admin HTTP listening on {}", admin.local_addr());
    }
    let sql_http_server = if let Some(mut prepared_http) = sql_http {
        if let Some(graph) = &graph_service {
            prepared_http.config.graph_hook =
                Some(Arc::clone(graph) as Arc<dyn axion_sql_http::GraphSqlHook>);
        }
        let http_router: Option<Arc<dyn axion_sql_http::SqlHttpRoutingHook<E>>> =
            hybrid_router
                .as_ref()
                .map(|r| Arc::clone(r) as Arc<dyn axion_sql_http::SqlHttpRoutingHook<E>>);
        let http = axion_sql_http::SqlHttpServer::bind_shared_with_shutdown_and_router(
            &prepared_http.addr,
            Arc::clone(&engine),
            prepared_http.config,
            Arc::clone(&shutdown),
            http_router,
        )
        .map_err(|e| {
            format!(
                "failed to bind SQL HTTP server at {}: {e}",
                prepared_http.addr
            )
        })?;
        println!("AxionDB SQL HTTP listening on {}", http.local_addr());
        Some(http)
    } else {
        None
    };
    let analytics_server = if let Some(prepared_analytics) = analytics {
        let analytics_router: Option<Arc<dyn axion::analytics::AnalyticsSqlRouter<E>>> =
            hybrid_router
                .as_ref()
                .map(|r| Arc::clone(r) as Arc<dyn axion::analytics::AnalyticsSqlRouter<E>>);
        let server = axion::analytics::AnalyticsHttpServer::bind_shared_with_shutdown(
            &prepared_analytics.addr,
            Arc::clone(&engine),
            analytics_router,
            prepared_analytics.config,
            Arc::clone(&shutdown),
        )
        .map_err(|e| {
            format!(
                "failed to bind analytics HTTP server at {}: {e}",
                prepared_analytics.addr
            )
        })?;
        println!(
            "AxionDB analytics HTTP listening on {}",
            server.local_addr()
        );
        Some(server)
    } else {
        None
    };
    let sync_server = if let Some(mut prepared_sync) = sync {
        let replicator: Option<Arc<dyn axion_sync_server::bridge::WalReplicator>> =
            ha_primary.as_ref().map(|primary| {
                Arc::new(HaWalReplicator {
                    primary: Arc::clone(primary),
                }) as Arc<dyn axion_sync_server::bridge::WalReplicator>
            });
        let read_only = ha_standby.is_some();
        let mirror = Arc::new(axion_sync_server::bridge::SqlSyncMirror::new(
            Arc::clone(&engine),
            replicator,
            read_only,
        ));
        prepared_sync.config.mirror = Some(mirror);
        let sync = axion_sync_server::SyncServer::bind_shared(
            prepared_sync.config,
            Arc::clone(&shutdown),
        )
        .map_err(|e| {
            format!(
                "failed to bind sync HTTP/WS/SSE server at {}: {e}",
                prepared_sync.addr
            )
        })?;
        println!("AxionDB sync HTTP listening on {}", sync.local_addr());
        Some(sync)
    } else {
        None
    };
    let sync_reloader = sync_server.as_ref().map(|sync| sync.reload_handle());
    let reload_server = Arc::clone(&server);
    let reload_cfg = cfg.clone();
    let reload_flag = Arc::clone(&reload_requested);
    let reload_shutdown = Arc::clone(&shutdown);
    let reload_thread = thread::spawn(move || loop {
        if reload_shutdown.load(Ordering::SeqCst) {
            break;
        }
        if reload_flag.swap(false, Ordering::SeqCst) {
            let source = reload_cfg
                .config_path
                .as_ref()
                .map(|path| path.display().to_string())
                .unwrap_or_else(|| "startup arguments".to_string());
            match reload_serve_config(&reload_cfg, expected_data_key) {
                Ok(prepared) => {
                    let new_sync_tls = prepared
                        .sync
                        .as_ref()
                        .map(|prepared_sync| prepared_sync.config.tls.clone());
                    match reload_server.reload_config(prepared.pg_config) {
                        Ok(()) => {
                            let mut sync_ok = true;
                            if let (Some(reloader), Some(tls)) = (&sync_reloader, new_sync_tls) {
                                if let Err(err) = reloader.reload_tls(tls) {
                                    sync_ok = false;
                                    eprintln!(
                                        "axion serve: sync TLS reload failed: {err}; keeping previous sync TLS"
                                    );
                                }
                            }
                            if sync_ok {
                                eprintln!("axion serve: reloaded configuration from {source}");
                            }
                        }
                        Err(err) => eprintln!(
                            "axion serve: configuration reload failed: {err}; keeping previous configuration"
                        ),
                    }
                }
                Err(err) => eprintln!(
                    "axion serve: configuration reload failed: {err}; keeping previous configuration"
                ),
            }
        }
        thread::sleep(Duration::from_millis(25));
    });
    let serve_result = server
        .serve_with_shutdown(Arc::clone(&shutdown))
        .map_err(|e| format!("server error: {e}"));
    shutdown.store(true, Ordering::SeqCst);
    drop(analytics_server);
    drop(sql_http_server);
    if let Some(mut sync) = sync_server {
        let _ = sync.stop();
    }
    let _ = reload_thread.join();
    if let Some(primary) = &ha_primary {
        primary.signal_shutdown();
    }
    if let Some(standby) = &ha_standby {
        standby.signal_shutdown();
    }
    serve_result
}

#[cfg(test)]
mod tests {
    use super::*;
    use axion_schema::Value;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static NEXT_TEMP: AtomicUsize = AtomicUsize::new(0);

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "axion_cli_serve_{}_{}_{}",
                tag,
                std::process::id(),
                NEXT_TEMP.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn write_file(dir: &TempDir, name: &str, bytes: &[u8]) -> PathBuf {
        let path = dir.path().join(name);
        fs::write(&path, bytes).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        }
        path
    }

    fn cfg_with_dir(dir: &TempDir) -> ServeConfig {
        ServeConfig {
            data_dir: dir.path().join("data"),
            ..ServeConfig::default()
        }
    }

    fn http_post_json(addr: std::net::SocketAddr, body: &str) -> (u16, String) {
        use std::io::{Read, Write};
        let mut stream = std::net::TcpStream::connect(addr).expect("connect HTTP");
        stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let request = format!(
            "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(request.as_bytes()).expect("write HTTP");
        let mut response = Vec::new();
        stream.read_to_end(&mut response).expect("read HTTP");
        let text = String::from_utf8(response).expect("UTF-8 response");
        let (head, body) = text.split_once("\r\n\r\n").expect("HTTP split");
        let status = head
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|code| code.parse::<u16>().ok())
            .expect("HTTP status");
        (status, body.to_string())
    }

    #[test]
    fn json_parser_handles_values_and_rejects_malformed() {
        let parsed = JsonParser::parse(
            r#"{"a":"x\n\u0041\uD83D\uDE00","b":[true,false,null,-12,1.5e2],"c":{}}"#,
        )
        .unwrap();
        let JsonValue::Object(map) = parsed else {
            panic!("expected object")
        };
        assert_eq!(
            map.get("a"),
            Some(&JsonValue::String("x\nA\u{1F600}".to_string()))
        );
        assert_eq!(
            map.get("b"),
            Some(&JsonValue::Array(vec![
                JsonValue::Bool(true),
                JsonValue::Bool(false),
                JsonValue::Null,
                JsonValue::Number("-12".to_string()),
                JsonValue::Number("1.5e2".to_string()),
            ]))
        );
        assert_eq!(map.get("c"), Some(&JsonValue::Object(BTreeMap::new())));

        for bad in [
            r#"{"a":1,"a":2}"#,
            r#"{"a":1} trailing"#,
            r#"{"a":01}"#,
            r#"{"a":"\uD800"}"#,
            r#"{"a":"\q"}"#,
            r#"{"a":1,}"#,
            r#"[1,]"#,
            r#"{"a":"unterminated}"#,
            "{\"a\":\"line\nbreak\"}",
            r#"{"a":-}"#,
            r#"{"a":1.}"#,
        ] {
            assert!(JsonParser::parse(bad).is_err(), "accepted malformed JSON: {bad}");
        }
        let deep = format!("{}1{}", "[".repeat(40), "]".repeat(40));
        assert!(JsonParser::parse(&deep).unwrap_err().contains("deep"));
    }

    #[test]
    fn config_schema_accepts_all_keys_and_rejects_unknown_or_wrong_types() {
        let json = r#"{
            "addr":"127.0.0.1:6543",
            "data_dir":"/tmp/axion",
            "profile":"server,search",
            "sql_http_addr":"127.0.0.1:8088",
            "sql_http_token":"http-tok",
            "sql_http_token_file":"/tmp/http.token",
            "sql_http_token_env":"AXION_HTTP_TOKEN",
            "sql_http_read_only":true,
            "sql_http_max_request_bytes":2097152,
            "sql_http_max_sql_bytes":65536,
            "sql_http_max_result_rows":200,
            "sql_http_max_response_bytes":1048576,
            "sql_http_max_statements":8,
            "cluster_http_addr":"127.0.0.1:8089",
            "cluster_shard_count":3,
            "cluster_data_dir":"/tmp/cluster-data",
            "cluster_shard_dirs":["/tmp/q0","/tmp/q1","/tmp/q2"],
            "cluster_coordinator_dirs":["/tmp/coord0"],
            "sync_addr":"127.0.0.1:8788",
            "sync_data_dir":"/tmp/axion-sync",
            "sync_static_root":"/tmp/static",
            "sync_token":"sync-tok",
            "sync_token_file":"/tmp/sync.token",
            "sync_token_env":"AXION_SYNC_TOKEN",
            "sync_tls_cert":"/tmp/sync-cert.pem",
            "sync_tls_key":"/tmp/sync-key.pem",
            "maintenance_interval_ms":250,
            "state_flush_interval_ms":7500,
            "admin_addr":"127.0.0.1:9090",
            "admin_token":"tok",
            "admin_tokens":[{"token":"read-tok","scopes":["read","keys"],"label":"ci"},{"token_env":"AXION_OPS_TOKEN","scopes":["ops"]}],
            "admin_tokens_file":"/tmp/admin_tokens.json",
            "admin_tls_cert":"/tmp/admin-cert.pem",
            "admin_tls_key":"/tmp/admin-key.pem",
            "tls_cert":"/tmp/cert.pem",
            "tls_key":"/tmp/key.pem",
            "require_tls":true,
            "users":["alice:read_only:pw"],
            "user_file":"/tmp/users",
            "jwt_hs256_secret":"secret",
            "jwt_hs256_secret_file":"/tmp/jwt.secret",
            "jwks_file":"/tmp/jwks.json",
            "oidc_discovery_url":"https://issuer.example/.well-known/openid-configuration",
            "oidc_tls_ca_file":"/tmp/ca.pem",
            "oidc_system_roots":false,
            "oidc_http_proxy":"http://proxy.internal:3128",
            "oidc_https_proxy":"http://proxy.internal:3128",
            "oidc_background_refresh_secs":300,
            "jwt_issuer":"https://issuer.example",
            "jwt_audience":"axion",
            "ldap_url":"ldaps://ldap.example:636",
            "ldap_base_dn":"dc=example,dc=org",
            "ldap_tls_mode":"ldaps",
            "ldap_tls_ca_file":"/tmp/ldap-ca.pem",
            "ldap_tls_system_roots":false,
            "ldap_tls_client_cert":"/tmp/ldap-client.pem",
            "ldap_tls_client_key":"/tmp/ldap-client.key",
            "ldap_tls_server_name":"ldap.example",
            "ldap_connect_timeout_secs":5,
            "ldap_io_timeout_secs":6,
            "ldap_bind_dn_template":"uid={user},{base_dn}",
            "ldap_search_bind_dn":"cn=svc,dc=example,dc=org",
            "ldap_search_bind_password":"svc-pw",
            "ldap_user_search_base":"ou=people,dc=example,dc=org",
            "ldap_user_search_filter":"(uid={user})",
            "ldap_user_groups_attribute":"memberOf",
            "ldap_group_search_base":"ou=groups,dc=example,dc=org",
            "ldap_group_search_filter":"(member={dn})",
            "ldap_group_attribute":"cn",
            "ldap_group_roles":{"editors":"read_write"},
            "ldap_group_tenants":{"editors":"acme"},
            "ldap_tenant_attribute":"tenant",
            "ldap_page_size":0,
            "ldap_max_search_entries":2048,
            "ldap_max_search_pages":32,
            "ldap_follow_referrals":true,
            "data_key_file":"/tmp/data.key",
            "data_key_env":"AXION_KEY",
            "require_auth":true,
            "api_keys_file":"/tmp/state/api_keys.json",
            "audit_file":"/tmp/state/audit.jsonl",
            "quota_file":"/tmp/state/quotas.json",
            "metrics_file":"/tmp/state/metrics.json",
            "max_connections":128,
            "read_timeout_ms":30000,
            "write_timeout_ms":30000,
            "idle_timeout_ms":600000,
            "shutdown_grace_ms":5000,
            "online_backup_repo":"/tmp/backups",
            "online_backup_prefix":"axion",
            "online_backup_incremental":true,
            "online_backup_jobs_file":"/tmp/state/online_backup_jobs.json",
            "online_backup_key_file":"/tmp/backup.key",
            "online_backup_key_env":"AXION_BACKUP_KEY"
        }"#;
        let cfg = parse_config_json(json).unwrap();
        assert_eq!(cfg.addr, "127.0.0.1:6543");
        assert_eq!(cfg.data_dir, PathBuf::from("/tmp/axion"));
        assert_eq!(cfg.profile.as_deref(), Some("server,search"));
        assert_eq!(cfg.sql_http_addr.as_deref(), Some("127.0.0.1:8088"));
        assert_eq!(cfg.sql_http_token.as_deref(), Some("http-tok"));
        assert_eq!(cfg.sql_http_token_file, Some(PathBuf::from("/tmp/http.token")));
        assert_eq!(cfg.sql_http_token_env.as_deref(), Some("AXION_HTTP_TOKEN"));
        assert!(cfg.sql_http_read_only);
        assert_eq!(cfg.sql_http_max_request_bytes, Some(2097152));
        assert_eq!(cfg.sql_http_max_sql_bytes, Some(65536));
        assert_eq!(cfg.sql_http_max_result_rows, Some(200));
        assert_eq!(cfg.sql_http_max_response_bytes, Some(1048576));
        assert_eq!(cfg.sql_http_max_statements, Some(8));
        assert_eq!(cfg.cluster_http_addr.as_deref(), Some("127.0.0.1:8089"));
        assert_eq!(cfg.cluster_shard_count, Some(3));
        assert_eq!(cfg.cluster_data_dir, Some(PathBuf::from("/tmp/cluster-data")));
        assert_eq!(
            cfg.cluster_shard_dirs,
            vec![
                PathBuf::from("/tmp/q0"),
                PathBuf::from("/tmp/q1"),
                PathBuf::from("/tmp/q2")
            ]
        );
        assert_eq!(cfg.cluster_coordinator_dirs, vec![PathBuf::from("/tmp/coord0")]);
        assert_eq!(cfg.sync_addr.as_deref(), Some("127.0.0.1:8788"));
        assert_eq!(cfg.sync_data_dir, Some(PathBuf::from("/tmp/axion-sync")));
        assert_eq!(cfg.sync_static_root, Some(PathBuf::from("/tmp/static")));
        assert_eq!(cfg.sync_token.as_deref(), Some("sync-tok"));
        assert_eq!(cfg.sync_token_file, Some(PathBuf::from("/tmp/sync.token")));
        assert_eq!(cfg.sync_token_env.as_deref(), Some("AXION_SYNC_TOKEN"));
        assert_eq!(cfg.sync_tls_cert, Some(PathBuf::from("/tmp/sync-cert.pem")));
        assert_eq!(cfg.sync_tls_key, Some(PathBuf::from("/tmp/sync-key.pem")));
        assert_eq!(cfg.maintenance_interval_ms, 250);
        assert_eq!(cfg.state_flush_interval_ms, 7500);
        assert_eq!(cfg.admin_addr.as_deref(), Some("127.0.0.1:9090"));
        assert_eq!(cfg.admin_token.as_deref(), Some("tok"));
        assert_eq!(cfg.admin_tls_cert, Some(PathBuf::from("/tmp/admin-cert.pem")));
        assert_eq!(cfg.admin_tls_key, Some(PathBuf::from("/tmp/admin-key.pem")));
        assert_eq!(cfg.tls_cert, Some(PathBuf::from("/tmp/cert.pem")));
        assert_eq!(cfg.tls_key, Some(PathBuf::from("/tmp/key.pem")));
        assert_eq!(cfg.require_tls, Some(true));
        assert_eq!(cfg.users, vec!["alice:read_only:pw"]);
        assert_eq!(cfg.user_file, Some(PathBuf::from("/tmp/users")));
        assert_eq!(cfg.jwt_hs256_secret.as_deref(), Some("secret"));
        assert_eq!(cfg.jwt_hs256_secret_file, Some(PathBuf::from("/tmp/jwt.secret")));
        assert_eq!(cfg.jwks_file, Some(PathBuf::from("/tmp/jwks.json")));
        assert_eq!(
            cfg.oidc_discovery_url.as_deref(),
            Some("https://issuer.example/.well-known/openid-configuration")
        );
        assert_eq!(cfg.oidc_tls_ca_file, Some(PathBuf::from("/tmp/ca.pem")));
        assert!(!cfg.oidc_system_roots);
        assert_eq!(cfg.oidc_http_proxy.as_deref(), Some("http://proxy.internal:3128"));
        assert_eq!(cfg.oidc_https_proxy.as_deref(), Some("http://proxy.internal:3128"));
        assert_eq!(cfg.oidc_background_refresh_secs, Some(300));
        assert_eq!(cfg.jwt_issuer.as_deref(), Some("https://issuer.example"));
        assert_eq!(cfg.jwt_audience.as_deref(), Some("axion"));
        assert_eq!(cfg.ldap_url.as_deref(), Some("ldaps://ldap.example:636"));
        assert_eq!(cfg.ldap_base_dn.as_deref(), Some("dc=example,dc=org"));
        assert_eq!(cfg.ldap_tls_mode.as_deref(), Some("ldaps"));
        assert_eq!(cfg.ldap_tls_ca_file, Some(PathBuf::from("/tmp/ldap-ca.pem")));
        assert!(!cfg.ldap_tls_system_roots);
        assert_eq!(
            cfg.ldap_tls_client_cert,
            Some(PathBuf::from("/tmp/ldap-client.pem"))
        );
        assert_eq!(
            cfg.ldap_tls_client_key,
            Some(PathBuf::from("/tmp/ldap-client.key"))
        );
        assert_eq!(cfg.ldap_tls_server_name.as_deref(), Some("ldap.example"));
        assert_eq!(cfg.ldap_connect_timeout_secs, Some(5));
        assert_eq!(cfg.ldap_io_timeout_secs, Some(6));
        assert_eq!(
            cfg.ldap_bind_dn_template.as_deref(),
            Some("uid={user},{base_dn}")
        );
        assert_eq!(
            cfg.ldap_search_bind_dn.as_deref(),
            Some("cn=svc,dc=example,dc=org")
        );
        assert_eq!(cfg.ldap_search_bind_password.as_deref(), Some("svc-pw"));
        assert_eq!(
            cfg.ldap_user_search_base.as_deref(),
            Some("ou=people,dc=example,dc=org")
        );
        assert_eq!(cfg.ldap_user_search_filter.as_deref(), Some("(uid={user})"));
        assert_eq!(cfg.ldap_user_groups_attribute.as_deref(), Some("memberOf"));
        assert_eq!(
            cfg.ldap_group_search_base.as_deref(),
            Some("ou=groups,dc=example,dc=org")
        );
        assert_eq!(cfg.ldap_group_search_filter.as_deref(), Some("(member={dn})"));
        assert_eq!(cfg.ldap_group_attribute.as_deref(), Some("cn"));
        assert_eq!(cfg.ldap_group_roles.get("editors").map(String::as_str), Some("read_write"));
        assert_eq!(cfg.ldap_group_tenants.get("editors").map(String::as_str), Some("acme"));
        assert_eq!(cfg.ldap_tenant_attribute.as_deref(), Some("tenant"));
        assert_eq!(cfg.ldap_page_size, Some(0));
        assert_eq!(cfg.ldap_max_search_entries, Some(2048));
        assert_eq!(cfg.ldap_max_search_pages, Some(32));
        assert!(cfg.ldap_follow_referrals);
        assert_eq!(cfg.data_key_file, Some(PathBuf::from("/tmp/data.key")));
        assert_eq!(cfg.data_key_env.as_deref(), Some("AXION_KEY"));
        assert!(cfg.require_auth);
        assert_eq!(cfg.api_keys_file, Some(PathBuf::from("/tmp/state/api_keys.json")));
        assert_eq!(cfg.audit_file, Some(PathBuf::from("/tmp/state/audit.jsonl")));
        assert_eq!(cfg.quota_file, Some(PathBuf::from("/tmp/state/quotas.json")));
        assert_eq!(cfg.metrics_file, Some(PathBuf::from("/tmp/state/metrics.json")));
        assert_eq!(cfg.max_connections, Some(128));
        assert_eq!(cfg.read_timeout_ms, Some(30000));
        assert_eq!(cfg.write_timeout_ms, Some(30000));
        assert_eq!(cfg.idle_timeout_ms, Some(600000));
        assert_eq!(cfg.shutdown_grace_ms, Some(5000));
        assert_eq!(cfg.online_backup_repo, Some(PathBuf::from("/tmp/backups")));
        assert_eq!(cfg.online_backup_prefix.as_deref(), Some("axion"));
        assert_eq!(cfg.online_backup_incremental, Some(true));
        assert_eq!(
            cfg.online_backup_jobs_file,
            Some(PathBuf::from("/tmp/state/online_backup_jobs.json"))
        );
        assert_eq!(cfg.online_backup_key_file, Some(PathBuf::from("/tmp/backup.key")));
        assert_eq!(cfg.online_backup_key_env.as_deref(), Some("AXION_BACKUP_KEY"));
        assert!(!cfg.allow_insecure);

        for (json, needle) in [
            (r#"{"bogus":1}"#, "unknown config key"),
            (r#"{"allow_insecure":true}"#, "unknown config key"),
            (r#"{"maintenance_interval_ms":"5"}"#, "unsigned integer"),
            (r#"{"max_connections":"5"}"#, "unsigned integer"),
            (r#"{"max_connections":-1}"#, "unsigned integer"),
            (r#"{"read_timeout_ms":1.5}"#, "unsigned integer"),
            (r#"{"write_timeout_ms":true}"#, "unsigned integer"),
            (r#"{"idle_timeout_ms":null}"#, "unsigned integer"),
            (r#"{"shutdown_grace_ms":"5"}"#, "unsigned integer"),
            (r#"{"api_keys_file":1}"#, "must be a string"),
            (r#"{"admin_tls_cert":1}"#, "must be a string"),
            (r#"{"admin_tls_key":null}"#, "must be a string"),
            (r#"{"oidc_system_roots":"yes"}"#, "must be a boolean"),
            (r#"{"oidc_http_proxy":1}"#, "must be a string"),
            (r#"{"oidc_https_proxy":null}"#, "must be a string"),
            (r#"{"oidc_background_refresh_secs":"5"}"#, "unsigned integer"),
            (r#"{"oidc_background_refresh_secs":-1}"#, "unsigned integer"),
            (r#"{"audit_file":null}"#, "must be a string"),
            (r#"{"quota_file":[]}"#, "must be a string"),
            (r#"{"metrics_file":{}}"#, "must be a string"),
            (r#"{"state_flush_interval_ms":"5"}"#, "unsigned integer"),
            (r#"{"state_flush_interval_ms":-1}"#, "unsigned integer"),
            (r#"{"maintenance_interval_ms":1.5}"#, "unsigned integer"),
            (r#"{"maintenance_interval_ms":-1}"#, "unsigned integer"),
            (r#"{"users":"alice:admin:pw"}"#, "array of strings"),
            (r#"{"users":[1]}"#, "must be a string"),
            (r#"{"require_tls":1}"#, "must be a boolean"),
            (r#"{"ldap_url":1}"#, "must be a string"),
            (r#"{"ldap_base_dn":null}"#, "must be a string"),
            (r#"{"ldap_tls_mode":[]}"#, "must be a string"),
            (r#"{"ldap_tls_system_roots":"yes"}"#, "must be a boolean"),
            (r#"{"ldap_follow_referrals":1}"#, "must be a boolean"),
            (r#"{"ldap_connect_timeout_secs":"5"}"#, "unsigned integer"),
            (r#"{"ldap_io_timeout_secs":-1}"#, "unsigned integer"),
            (r#"{"ldap_page_size":1.5}"#, "unsigned integer"),
            (r#"{"ldap_group_roles":[]}"#, "object mapping strings to strings"),
            (r#"{"ldap_group_roles":{"editors":1}}"#, "must be a string"),
            (r#"{"ldap_group_tenants":{"editors":null}}"#, "must be a string"),
            (r#"{"require_tls":1}"#, "must be a boolean"),
            (r#"{"addr":123}"#, "must be a string"),
            (r#"{"addr":null}"#, "must be a string"),
            (r#"[]"#, "root must be a JSON object"),
            (r#"{"addr":"a","addr":"b"}"#, "duplicate key"),
            (r#"{"profile":1}"#, "must be a string"),
            (r#"{"profile":null}"#, "must be a string"),
            (r#"{"sql_http_addr":1}"#, "must be a string"),
            (r#"{"sql_http_token":null}"#, "must be a string"),
            (r#"{"sql_http_token_file":1}"#, "must be a string"),
            (r#"{"sql_http_token_env":null}"#, "must be a string"),
            (r#"{"sql_http_read_only":"yes"}"#, "must be a boolean"),
            (r#"{"sql_http_max_request_bytes":"5"}"#, "unsigned integer"),
            (r#"{"sql_http_max_sql_bytes":-1}"#, "unsigned integer"),
            (r#"{"sql_http_max_result_rows":1.5}"#, "unsigned integer"),
            (r#"{"sql_http_max_response_bytes":null}"#, "unsigned integer"),
            (r#"{"sql_http_max_statements":true}"#, "unsigned integer"),
            (r#"{"cluster_http_addr":1}"#, "must be a string"),
            (r#"{"cluster_shard_count":"2"}"#, "unsigned integer"),
            (r#"{"cluster_data_dir":null}"#, "must be a string"),
            (r#"{"cluster_shard_dirs":"x"}"#, "array of strings"),
            (r#"{"cluster_shard_dirs":[1]}"#, "must be a string"),
            (r#"{"cluster_coordinator_dirs":{}}"#, "array of strings"),
            (r#"{"sync_addr":1}"#, "must be a string"),
            (r#"{"sync_data_dir":null}"#, "must be a string"),
            (r#"{"sync_static_root":[]}"#, "must be a string"),
            (r#"{"sync_token":1}"#, "must be a string"),
            (r#"{"sync_tls_cert":[]}"#, "must be a string"),
        ] {
            let err = parse_config_json(json).unwrap_err();
            assert!(err.contains(needle), "json={json} err={err}");
        }
    }

    #[test]
    fn args_load_config_and_cli_flags_override_it() {
        let dir = TempDir::new("args");
        let config = write_file(
            &dir,
            "serve.json",
            br#"{
                "addr":"127.0.0.1:6000",
                "data_dir":"/tmp/from-config",
                "maintenance_interval_ms":500,
                "state_flush_interval_ms":9000,
                "users":["alice:read_only:old"],
                "require_auth":true,
                "require_tls":false
            }"#,
        );
        let args: Vec<String> = vec![
            "--config".into(),
            config.to_string_lossy().into_owned(),
            "--addr".into(),
            "127.0.0.1:7000".into(),
            "--profile".into(),
            "server,search".into(),
            "--sql-http-addr".into(),
            "127.0.0.1:8088".into(),
            "--sql-http-token".into(),
            "http-tok".into(),
            "--sql-http-read-only".into(),
            "--sql-http-max-request-bytes".into(),
            "2048".into(),
            "--sql-http-max-sql-bytes".into(),
            "1024".into(),
            "--sql-http-max-result-rows".into(),
            "50".into(),
            "--sql-http-max-response-bytes".into(),
            "4096".into(),
            "--sql-http-max-statements".into(),
            "4".into(),
            "--sync-addr".into(),
            "127.0.0.1:8788".into(),
            "--sync-data-dir".into(),
            "/tmp/override-sync".into(),
            "--sync-static-root".into(),
            "/tmp/override-static".into(),
            "--maintenance-interval-ms".into(),
            "25".into(),
            "--state-flush-interval-ms".into(),
            "1500".into(),
            "--user".into(),
            "bob:admin:newpw".into(),
            "--require-tls".into(),
            "--admin-addr".into(),
            "127.0.0.1:9999".into(),
            "--admin-tls-cert".into(),
            "/tmp/admin.crt".into(),
            "--admin-tls-key".into(),
            "/tmp/admin.key".into(),
            "--api-keys-file".into(),
            "/tmp/keys-state.json".into(),
            "--audit-file".into(),
            "/tmp/audit-state.jsonl".into(),
            "--quota-file".into(),
            "/tmp/quota-state.json".into(),
            "--metrics-file".into(),
            "/tmp/metrics-state.json".into(),
            "--max-connections".into(),
            "64".into(),
            "--read-timeout-ms".into(),
            "1000".into(),
            "--write-timeout-ms".into(),
            "2000".into(),
            "--idle-timeout-ms".into(),
            "3000".into(),
            "--shutdown-grace-ms".into(),
            "4000".into(),
        ];
        let cfg = parse_serve_args(&args).unwrap();
        assert_eq!(cfg.addr, "127.0.0.1:7000");
        assert_eq!(cfg.data_dir, PathBuf::from("/tmp/from-config"));
        assert_eq!(cfg.profile.as_deref(), Some("server,search"));
        assert_eq!(cfg.sql_http_addr.as_deref(), Some("127.0.0.1:8088"));
        assert_eq!(cfg.sql_http_token.as_deref(), Some("http-tok"));
        assert!(cfg.sql_http_read_only);
        assert_eq!(cfg.sql_http_max_request_bytes, Some(2048));
        assert_eq!(cfg.sql_http_max_sql_bytes, Some(1024));
        assert_eq!(cfg.sql_http_max_result_rows, Some(50));
        assert_eq!(cfg.sql_http_max_response_bytes, Some(4096));
        assert_eq!(cfg.sql_http_max_statements, Some(4));
        assert_eq!(cfg.sync_addr.as_deref(), Some("127.0.0.1:8788"));
        assert_eq!(cfg.sync_data_dir, Some(PathBuf::from("/tmp/override-sync")));
        assert_eq!(cfg.sync_static_root, Some(PathBuf::from("/tmp/override-static")));
        assert_eq!(cfg.maintenance_interval_ms, 25);
        assert_eq!(cfg.state_flush_interval_ms, 1500);
        assert_eq!(cfg.users, vec!["bob:admin:newpw"]);
        assert!(cfg.require_auth);
        assert_eq!(cfg.require_tls, Some(true));
        assert_eq!(cfg.admin_addr.as_deref(), Some("127.0.0.1:9999"));
        assert_eq!(cfg.admin_tls_cert, Some(PathBuf::from("/tmp/admin.crt")));
        assert_eq!(cfg.admin_tls_key, Some(PathBuf::from("/tmp/admin.key")));
        assert_eq!(cfg.api_keys_file, Some(PathBuf::from("/tmp/keys-state.json")));
        assert_eq!(cfg.audit_file, Some(PathBuf::from("/tmp/audit-state.jsonl")));
        assert_eq!(cfg.quota_file, Some(PathBuf::from("/tmp/quota-state.json")));
        assert_eq!(cfg.metrics_file, Some(PathBuf::from("/tmp/metrics-state.json")));
        assert_eq!(cfg.max_connections, Some(64));
        assert_eq!(cfg.read_timeout_ms, Some(1000));
        assert_eq!(cfg.write_timeout_ms, Some(2000));
        assert_eq!(cfg.idle_timeout_ms, Some(3000));
        assert_eq!(cfg.shutdown_grace_ms, Some(4000));

        for flag in [
            "--max-connections",
            "--state-flush-interval-ms",
            "--read-timeout-ms",
            "--write-timeout-ms",
            "--idle-timeout-ms",
            "--shutdown-grace-ms",
            "--sql-http-max-request-bytes",
            "--sql-http-max-sql-bytes",
            "--sql-http-max-result-rows",
            "--sql-http-max-response-bytes",
            "--sql-http-max-statements",
        ] {
            let bad = parse_serve_args(&[flag.to_string(), "nope".to_string()]);
            assert!(bad.unwrap_err().contains("invalid "), "flag={flag}");
        }
        let missing = parse_serve_args(&["--config".to_string()]);
        assert!(missing.unwrap_err().contains("missing value for --config"));
        let missing_file = parse_serve_args(&[
            "--config".into(),
            dir.path().join("missing.json").to_string_lossy().into_owned(),
        ]);
        assert!(missing_file.unwrap_err().contains("failed to read config"));
        let twice = parse_serve_args(&[
            "--config".into(),
            config.to_string_lossy().into_owned(),
            "--config".into(),
            config.to_string_lossy().into_owned(),
        ]);
        assert!(twice.unwrap_err().contains("only be specified once"));
        let unknown = parse_serve_args(&["--bogus".to_string()]);
        assert!(unknown.unwrap_err().contains("unknown argument"));
    }

    #[test]
    fn serve_profile_validation_sql_http_limits_and_smoke() {
        let dir = TempDir::new("profile_sql_http");
        let mut cfg = cfg_with_dir(&dir);
        cfg.addr = "127.0.0.1:0".into();
        cfg.sql_http_addr = Some("127.0.0.1:0".into());
        cfg.sql_http_max_result_rows = Some(10);
        cfg.sql_http_max_statements = Some(3);
        let prepared = prepare_serve(&cfg).expect("prepare default server profile");
        assert_eq!(prepared.profile.source(), "server");
        assert!(prepared.profile.capabilities().contains(axion::CapabilityId::Server));
        let http = prepared.sql_http.as_ref().expect("sql http prepared");
        assert_eq!(http.addr, "127.0.0.1:0");
        assert_eq!(http.config.max_result_rows, 10);
        assert_eq!(http.config.max_statements, 3);
        assert!(!http.config.read_only);
        assert!(http.config.auth_token.is_none());

        cfg.profile = Some("server,search".into());
        cfg.sql_http_read_only = true;
        cfg.sql_http_token = Some("secret-http-token".into());
        let prepared = prepare_serve(&cfg).expect("prepare server,search");
        assert_eq!(prepared.profile.source(), "server,search");
        assert!(prepared.profile.capabilities().contains(axion::CapabilityId::Search));
        let http = prepared.sql_http.as_ref().unwrap();
        assert!(http.config.read_only);
        assert_eq!(http.config.auth_token.as_deref(), Some("secret-http-token"));
        assert!(!format!("{cfg:?}").contains("secret-http-token"));
        assert!(!format!("{http:?}").contains("secret-http-token"));

        for (profile, needle) in [
            ("embedded", "requires the `server` capability"),
            ("sql-http", "requires the `server` capability"),
            ("server,nope", "invalid serve profile"),
        ] {
            let mut bad = cfg_with_dir(&dir);
            bad.addr = "127.0.0.1:0".into();
            bad.profile = Some(profile.into());
            let err = prepare_serve(&bad).unwrap_err();
            assert!(err.contains(needle), "profile={profile} err={err}");
        }

        let mut bad = cfg_with_dir(&dir);
        bad.addr = "127.0.0.1:0".into();
        bad.sql_http_token = Some("t".into());
        assert!(prepare_serve(&bad).unwrap_err().contains("sql_http_addr is required"));

        let mut bad = cfg_with_dir(&dir);
        bad.addr = "127.0.0.1:0".into();
        bad.sql_http_addr = Some("127.0.0.1:0".into());
        bad.sql_http_token = Some("a".into());
        bad.sql_http_token_env = Some("AXION_TEST_TOKEN".into());
        assert!(prepare_serve(&bad).unwrap_err().contains("only one"));

        let mut bad = cfg_with_dir(&dir);
        bad.addr = "127.0.0.1:0".into();
        bad.sql_http_addr = Some("0.0.0.0:8088".into());
        assert!(prepare_serve(&bad).unwrap_err().contains("non-loopback sql_http_addr"));
        bad.sql_http_token = Some("tok".into());
        assert!(prepare_serve(&bad).is_ok());

        let mut bad = cfg_with_dir(&dir);
        bad.addr = "127.0.0.1:0".into();
        bad.sql_http_addr = Some("127.0.0.1:0".into());
        bad.sql_http_max_result_rows = Some(0);
        assert!(prepare_serve(&bad).unwrap_err().contains("must be > 0"));

        let token_file = write_file(&dir, "http.token", b"file-token\n");
        let mut ok = cfg_with_dir(&dir);
        ok.addr = "127.0.0.1:0".into();
        ok.sql_http_addr = Some("127.0.0.1:0".into());
        ok.sql_http_token_file = Some(token_file);
        let prepared = prepare_serve(&ok).expect("token file");
        assert_eq!(
            prepared.sql_http.as_ref().unwrap().config.auth_token.as_deref(),
            Some("file-token")
        );

        let mut sync_cfg = cfg_with_dir(&dir);
        sync_cfg.addr = "127.0.0.1:0".into();
        sync_cfg.sync_addr = Some("127.0.0.1:0".into());
        assert!(prepare_serve(&sync_cfg)
            .unwrap_err()
            .contains("requires the `sync` capability"));
        sync_cfg.profile = Some("server,sync".into());
        let prepared = prepare_serve(&sync_cfg).expect("prepare sync");
        let sync = prepared.sync.expect("sync prepared");
        assert_eq!(sync.addr, "127.0.0.1:0");
        assert_eq!(sync.config.data_dir, dir.path().join("data").join("sync"));
        assert_eq!(sync.config.static_root, dir.path().join("data").join("sync"));
        let expected_data_dir = sync_cfg.data_dir.join("sync");
        assert_eq!(sync.config.data_dir, expected_data_dir);

        let mut bad = cfg_with_dir(&dir);
        bad.addr = "127.0.0.1:0".into();
        bad.profile = Some("server,sync".into());
        bad.sync_data_dir = Some(dir.path().join("sync-custom"));
        assert!(prepare_serve(&bad)
            .unwrap_err()
            .contains("sync_addr is required"));

        let mut bad = cfg_with_dir(&dir);
        bad.addr = "127.0.0.1:0".into();
        bad.profile = Some("server,sync".into());
        bad.sync_addr = Some("0.0.0.0:8788".into());
        assert!(prepare_serve(&bad)
            .unwrap_err()
            .contains("non-loopback sync_addr"));
        bad.allow_insecure = true;
        assert!(prepare_serve(&bad).is_ok());

        let mut encrypted_cfg = cfg_with_dir(&dir);
        encrypted_cfg.addr = "127.0.0.1:0".into();
        encrypted_cfg.profile = Some("server,sync".into());
        encrypted_cfg.sync_addr = Some("127.0.0.1:0".into());
        encrypted_cfg.data_key_file =
            Some(write_file(&dir, "sync-data.key", "33".repeat(32).as_bytes()));
        let prepared = prepare_serve(&encrypted_cfg).expect("encrypted sync prepared");
        let sync = prepared.sync.expect("sync prepared");
        assert_eq!(sync.config.data_key, Some([0x33; 32]));

        let mut token_cfg = cfg_with_dir(&dir);
        token_cfg.addr = "127.0.0.1:0".into();
        token_cfg.profile = Some("server,sync".into());
        token_cfg.sync_addr = Some("127.0.0.1:0".into());
        token_cfg.sync_token = Some("sync-secret".into());
        let prepared = prepare_serve(&token_cfg).expect("sync token prepared");
        assert_eq!(
            prepared.sync.unwrap().config.auth_token.as_deref(),
            Some("sync-secret")
        );
        assert!(!format!("{token_cfg:?}").contains("sync-secret"));
        token_cfg.sync_token_env = Some("AXION_TEST_SYNC_TOKEN".into());
        assert!(prepare_serve(&token_cfg).unwrap_err().contains("only one"));

        // Non-loopback sync with token is allowed without --allow-insecure.
        let mut remote = cfg_with_dir(&dir);
        remote.addr = "127.0.0.1:0".into();
        remote.profile = Some("server,sync".into());
        remote.sync_addr = Some("0.0.0.0:8788".into());
        remote.sync_token = Some("tok".into());
        assert!(prepare_serve(&remote).is_ok());
        remote.sync_tls_cert = Some(dir.path().join("missing-cert.pem"));
        assert!(prepare_serve(&remote).unwrap_err().contains("sync_tls_key"));
        remote.sync_tls_key = Some(dir.path().join("missing-key.pem"));
        assert!(prepare_serve(&remote).unwrap_err().contains("sync TLS"));

        let mut smoke_cfg = cfg_with_dir(&dir);
        smoke_cfg.addr = "127.0.0.1:0".into();
        smoke_cfg.sql_http_addr = Some("127.0.0.1:0".into());
        let prepared = prepare_serve(&smoke_cfg).expect("smoke prepare");
        let http = prepared.sql_http.expect("sql http");
        let env = OsEnv::new(dir.path().to_path_buf()).expect("open env");
        let engine =
            Arc::new(Mutex::new(TableEngine::open_owned(env, "axion").expect("open engine")));
        let shutdown = Arc::new(AtomicBool::new(false));
        let server = axion_sql_http::SqlHttpServer::bind_shared_with_shutdown(
            &http.addr,
            engine,
            http.config,
            Arc::clone(&shutdown),
        )
        .expect("bind sql http");
        let addr = server.local_addr();
        let (status, body) = http_post_json(
            addr,
            r#"{"sql":"CREATE TABLE smoke (id INT PRIMARY KEY, name TEXT)"}"#,
        );
        assert_eq!(status, 200, "{body}");
        let (status, body) =
            http_post_json(addr, r#"{"sql":"INSERT INTO smoke VALUES (1, 'ok')"}"#);
        assert_eq!(status, 200, "{body}");
        let (status, body) = http_post_json(
            addr,
            r#"{"sql":"SELECT name FROM smoke WHERE id = 1"}"#,
        );
        assert_eq!(status, 200, "{body}");
        assert!(body.contains("ok"), "{body}");
        shutdown.store(true, Ordering::SeqCst);
        drop(server);
        assert!(std::net::TcpStream::connect(addr).is_err());
    }

    #[test]
    fn admin_token_sources_resolve_scopes_files_env_and_reject_invalid() {
        let dir = TempDir::new("admin_tokens");
        let token_file = write_file(&dir, "token", b"legacy-file-token\n");
        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_addr = Some("127.0.0.1:9090".into());
        cfg.admin_token_file = Some(token_file);
        cfg.admin_tokens = vec![
            ServeAdminTokenSpec {
                token: Some("read-direct".into()),
                token_env: None,
                token_file: None,
                scopes: vec!["read".into(), "keys".into()],
                label: Some("ci".into()),
            },
            ServeAdminTokenSpec {
                token: None,
                token_env: Some("AXION_CLI_TEST_ADMIN_TOKEN".into()),
                token_file: None,
                scopes: vec!["ops".into()],
                label: None,
            },
        ];
        let env_var = format!("AXION_CLI_TEST_ADMIN_TOKEN_{}", std::process::id());
        cfg.admin_tokens[1].token_env = Some(env_var.clone());
        std::env::set_var(&env_var, "ops-env-token\n");
        let prepared = prepare_serve(&cfg).unwrap();
        assert_eq!(
            prepared.pg_config.admin_token.as_deref(),
            Some("legacy-file-token")
        );
        assert_eq!(prepared.pg_config.admin_tokens.len(), 2);
        assert_eq!(prepared.pg_config.admin_tokens[0].token, "read-direct");
        assert_eq!(
            prepared.pg_config.admin_tokens[0].scopes,
            AdminScopes::READ | AdminScopes::KEYS
        );
        assert_eq!(prepared.pg_config.admin_tokens[0].label, "ci");
        assert_eq!(prepared.pg_config.admin_tokens[1].token, "ops-env-token");
        assert_eq!(prepared.pg_config.admin_tokens[1].scopes, AdminScopes::OPS);
        assert_eq!(prepared.pg_config.admin_tokens[1].label, "token-2");
        std::env::remove_var(&env_var);

        // Scoped token file entries with per-entry token_file.
        let scoped_token = write_file(&dir, "scoped", b"backup-file-token\r\n");
        let scoped_file = write_file(
            &dir,
            "admin_tokens.json",
            format!(
                r#"[{{"token_file":{},"scopes":["backup"],"label":"backup"}}]"#,
                serde_json_string(scoped_token.to_str().unwrap())
            )
            .as_bytes(),
        );
        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_tokens_file = Some(scoped_file);
        let prepared = prepare_serve(&cfg).unwrap();
        assert_eq!(prepared.pg_config.admin_tokens.len(), 1);
        assert_eq!(prepared.pg_config.admin_tokens[0].token, "backup-file-token");
        assert_eq!(
            prepared.pg_config.admin_tokens[0].scopes,
            AdminScopes::BACKUP
        );
        assert_eq!(prepared.pg_config.admin_tokens[0].label, "backup");

        // Non-loopback admin accepts scoped tokens as auth.
        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_addr = Some("0.0.0.0:9090".into());
        cfg.admin_tokens.push(ServeAdminTokenSpec {
            token: Some("read-only-token".into()),
            token_env: None,
            token_file: None,
            scopes: vec!["read".into()],
            label: None,
        });
        assert!(prepare_serve(&cfg).is_ok());

        // Duplicate direct/file tokens and conflicting sources fail without leaking tokens.
        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_token = Some("dup-secret-value".into());
        cfg.admin_tokens.push(ServeAdminTokenSpec {
            token: Some("dup-secret-value".into()),
            token_env: None,
            token_file: None,
            scopes: vec!["read".into()],
            label: Some("dup".into()),
        });
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("duplicate"), "{err}");
        assert!(!err.contains("dup-secret-value"), "{err}");

        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_token = Some("a".into());
        cfg.admin_token_env = Some("SOME_VAR".into());
        assert!(prepare_serve(&cfg).unwrap_err().contains("only one"));

        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_tokens.push(ServeAdminTokenSpec {
            token: Some("t".into()),
            token_env: None,
            token_file: None,
            scopes: vec!["bogus".into()],
            label: None,
        });
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("unknown admin scope"), "{err}");

        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_tokens.push(ServeAdminTokenSpec {
            token: Some("t".into()),
            token_env: None,
            token_file: None,
            scopes: Vec::new(),
            label: None,
        });
        assert!(prepare_serve(&cfg).unwrap_err().contains("scopes must not be empty"));
    }

    #[test]
    fn user_specs_validate_roles_and_reject_duplicates_and_bad_lines() {
        let dir = TempDir::new("users");
        let cfg = ServeConfig {
            users: vec![
                "alice:read_only:pw1".into(),
                "bob:read_write:pw2".into(),
                "carol:admin:pw3".into(),
            ],
            data_dir: dir.path().join("data"),
            ..ServeConfig::default()
        };
        let auth = load_users(&cfg).unwrap().unwrap();
        assert_eq!(auth.role_for("alice"), Some(PgRole::ReadOnly));
        assert_eq!(auth.role_for("bob"), Some(PgRole::ReadWrite));
        assert_eq!(auth.role_for("carol"), Some(PgRole::Admin));
        assert_eq!(auth.credentials.get("alice").map(String::as_str), Some("pw1"));

        for (spec, needle) in [
            ("dave:owner:pw", "invalid role"),
            ("dave:read_only", "user:role:password"),
            ("dave::pw", "invalid role"),
            (":admin:pw", "username"),
            ("dave:admin:", "empty password"),
            ("dave:admin:a:b", "user:role:password"),
            ("dave:admin:pw\n", "newline"),
        ] {
            let cfg = ServeConfig {
                users: vec![spec.to_string()],
                data_dir: dir.path().join("data"),
                ..ServeConfig::default()
            };
            let err = load_users(&cfg).unwrap_err();
            assert!(err.contains(needle), "spec={spec:?} err={err}");
        }
        let cfg = ServeConfig {
            users: vec!["alice:admin:a".into(), "alice:read_only:b".into()],
            data_dir: dir.path().join("data"),
            ..ServeConfig::default()
        };
        assert!(load_users(&cfg).unwrap_err().contains("duplicate user"));

        let user_file = write_file(
            &dir,
            "users.txt",
            b"# comment\n\nalice:read_only:pw\r\nbob:admin:pw2\n",
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&user_file, fs::Permissions::from_mode(0o600)).unwrap();
        }
        let cfg = ServeConfig {
            user_file: Some(user_file.clone()),
            data_dir: dir.path().join("data"),
            ..ServeConfig::default()
        };
        let auth = load_users(&cfg).unwrap().unwrap();
        assert_eq!(auth.role_for("alice"), Some(PgRole::ReadOnly));
        assert_eq!(auth.role_for("bob"), Some(PgRole::Admin));

        let dup_file = write_file(&dir, "dup.txt", b"alice:admin:pw\nalice:read_only:pw2\n");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&dup_file, fs::Permissions::from_mode(0o600)).unwrap();
        }
        let cfg = ServeConfig {
            user_file: Some(dup_file),
            data_dir: dir.path().join("data"),
            ..ServeConfig::default()
        };
        assert!(load_users(&cfg).unwrap_err().contains("duplicate user"));
    }

    #[cfg(unix)]
    #[test]
    fn user_file_rejects_group_or_world_accessible_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let dir = TempDir::new("perms");
        let user_file = write_file(&dir, "users.txt", b"alice:admin:pw\n");
        for mode in [0o644, 0o640, 0o604, 0o660] {
            fs::set_permissions(&user_file, fs::Permissions::from_mode(mode)).unwrap();
            let cfg = ServeConfig {
                user_file: Some(user_file.clone()),
                data_dir: dir.path().join("data"),
                ..ServeConfig::default()
            };
            let err = load_users(&cfg).unwrap_err();
            assert!(err.contains("permissions"), "mode={mode:o} err={err}");
            assert!(err.contains("chmod 600"), "mode={mode:o} err={err}");
        }
        fs::set_permissions(&user_file, fs::Permissions::from_mode(0o600)).unwrap();
        let cfg = ServeConfig {
            user_file: Some(user_file),
            data_dir: dir.path().join("data"),
            ..ServeConfig::default()
        };
        assert!(load_users(&cfg).unwrap().is_some());
    }

    #[test]
    fn non_loopback_bind_and_admin_require_fail_closed_rules() {
        let dir = TempDir::new("bind");
        let mut cfg = cfg_with_dir(&dir);
        cfg.addr = "0.0.0.0:5432".into();
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("non-loopback"), "{err}");
        cfg.allow_insecure = true;
        assert!(prepare_serve(&cfg).is_ok());

        for loopback in ["127.0.0.1:5432", "127.1.2.3:1", "[::1]:5432", "localhost:5432"] {
            let mut cfg = cfg_with_dir(&dir);
            cfg.addr = loopback.into();
            assert!(prepare_serve(&cfg).is_ok(), "loopback rejected: {loopback}");
        }
        for non_loopback in ["192.168.1.5:5432", "db.example.com:5432", "[::]:5432"] {
            let mut cfg = cfg_with_dir(&dir);
            cfg.addr = non_loopback.into();
            assert!(
                prepare_serve(&cfg).unwrap_err().contains("non-loopback"),
                "non-loopback accepted: {non_loopback}"
            );
        }

        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_addr = Some("0.0.0.0:9090".into());
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("admin_addr") && err.contains("admin_token"), "{err}");
        cfg.admin_token = Some("secret".into());
        assert!(prepare_serve(&cfg).is_ok());
        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_addr = Some("127.0.0.1:9090".into());
        assert!(prepare_serve(&cfg).is_ok());
        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_token = Some(String::new());
        assert!(prepare_serve(&cfg).unwrap_err().contains("admin_token must not be empty"));

        for bad in ["not-an-addr", "127.0.0.1", "localhost:notaport", "[::1:5432", " 127.0.0.1:80"] {
            let mut cfg = cfg_with_dir(&dir);
            cfg.addr = bad.into();
            assert!(prepare_serve(&cfg).is_err(), "bad addr accepted: {bad:?}");
        }

        let mut cfg = cfg_with_dir(&dir);
        cfg.require_auth = true;
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("require_auth"), "{err}");
        cfg.users = vec!["alice:read_only:pw".into()];
        assert!(prepare_serve(&cfg).is_ok());
        let mut cfg = cfg_with_dir(&dir);
        cfg.require_auth = true;
        cfg.jwt_hs256_secret = Some("secret".into());
        assert!(prepare_serve(&cfg).is_ok());
    }

    #[test]
    fn tls_cert_and_key_pair_errors_are_fail_closed() {
        let dir = TempDir::new("tls");
        let mut cfg = cfg_with_dir(&dir);
        cfg.tls_cert = Some(write_file(&dir, "cert.pem", b"x"));
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("tls_key"), "{err}");

        let mut cfg = cfg_with_dir(&dir);
        cfg.tls_key = Some(write_file(&dir, "key.pem", b"x"));
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("tls_cert"), "{err}");

        let mut cfg = cfg_with_dir(&dir);
        cfg.tls_cert = Some(dir.path().join("missing-cert.pem"));
        cfg.tls_key = Some(write_file(&dir, "key.pem", b"x"));
        assert!(prepare_serve(&cfg).unwrap_err().contains("failed to read tls_cert"));

        let mut cfg = cfg_with_dir(&dir);
        cfg.tls_cert = Some(write_file(&dir, "bad-cert.pem", b"not a pem"));
        cfg.tls_key = Some(write_file(&dir, "bad-key.pem", b"not a pem"));
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("invalid TLS"), "{err}");

        let mut cfg = cfg_with_dir(&dir);
        cfg.require_tls = Some(true);
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("require_tls"), "{err}");

        let cert = write_file(&dir, "server_cert.pem", include_bytes!("../../axion-cli/tests/fixtures/server_cert.pem"));
        let key = write_file(&dir, "server_key.pem", include_bytes!("../../axion-cli/tests/fixtures/server_key.pem"));
        let mut cfg = cfg_with_dir(&dir);
        cfg.tls_cert = Some(cert);
        cfg.tls_key = Some(key);
        let prepared = prepare_serve(&cfg).unwrap();
        assert!(prepared.pg_config.tls.is_some());
        assert!(prepared.pg_config.require_tls);

        cfg.addr = "0.0.0.0:5432".into();
        assert!(prepare_serve(&cfg).is_ok());
        cfg.require_tls = Some(false);
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("non-loopback"), "{err}");
        cfg.allow_insecure = true;
        let prepared = prepare_serve(&cfg).unwrap();
        assert!(!prepared.pg_config.require_tls);
        assert!(prepared.pg_config.tls.is_some());
    }

    #[test]
    fn admin_tls_config_validates_pair_and_pem_and_requires_admin_addr() {
        let dir = TempDir::new("admin_tls");
        let cert = write_file(
            &dir,
            "server_cert.pem",
            include_bytes!("../../axion-cli/tests/fixtures/server_cert.pem"),
        );
        let key = write_file(
            &dir,
            "server_key.pem",
            include_bytes!("../../axion-cli/tests/fixtures/server_key.pem"),
        );

        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_addr = Some("127.0.0.1:9090".into());
        cfg.admin_tls_cert = Some(cert.clone());
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("admin_tls_key"), "{err}");

        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_addr = Some("127.0.0.1:9090".into());
        cfg.admin_tls_key = Some(key.clone());
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("admin_tls_cert"), "{err}");

        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_addr = Some("127.0.0.1:9090".into());
        cfg.admin_tls_cert = Some(dir.path().join("missing-cert.pem"));
        cfg.admin_tls_key = Some(key.clone());
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("failed to read admin_tls_cert"), "{err}");

        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_addr = Some("127.0.0.1:9090".into());
        cfg.admin_tls_cert = Some(write_file(&dir, "bad-cert.pem", b"not a pem"));
        cfg.admin_tls_key = Some(write_file(&dir, "bad-key.pem", b"not a pem"));
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("invalid admin TLS"), "{err}");

        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_addr = Some("127.0.0.1:9090".into());
        cfg.admin_tls_cert = Some(cert.clone());
        cfg.admin_tls_key = Some(key.clone());
        let prepared = prepare_serve(&cfg).unwrap();
        assert!(prepared.pg_config.admin_tls.is_some());

        cfg.admin_addr = None;
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("require admin_addr"), "{err}");
    }

    #[test]
    fn reload_serve_config_reloads_credentials_and_tls_files_and_rejects_immutable() {
        let dir = TempDir::new("reload");
        let user_file = write_file(&dir, "users.txt", b"alice:admin:oldpw\n");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&user_file, fs::Permissions::from_mode(0o600)).unwrap();
        }
        let cert = write_file(
            &dir,
            "server_cert.pem",
            include_bytes!("../../axion-cli/tests/fixtures/server_cert.pem"),
        );
        let key = write_file(
            &dir,
            "server_key.pem",
            include_bytes!("../../axion-cli/tests/fixtures/server_key.pem"),
        );
        let admin_cert = write_file(
            &dir,
            "admin_cert.pem",
            include_bytes!("../../axion-cli/tests/fixtures/server_cert.pem"),
        );
        let admin_key = write_file(
            &dir,
            "admin_key.pem",
            include_bytes!("../../axion-cli/tests/fixtures/server_key.pem"),
        );
        let config_path = dir.path().join("serve.json");
        let config_body = format!(
            r#"{{"addr":"127.0.0.1:0","data_dir":{},"maintenance_interval_ms":0,"admin_addr":"127.0.0.1:0","admin_token":"tok1","admin_tls_cert":{},"admin_tls_key":{},"tls_cert":{},"tls_key":{},"user_file":{},"max_connections":4}}"#,
            serde_json_string(dir.path().join("data").to_str().unwrap()),
            serde_json_string(admin_cert.to_str().unwrap()),
            serde_json_string(admin_key.to_str().unwrap()),
            serde_json_string(cert.to_str().unwrap()),
            serde_json_string(key.to_str().unwrap()),
            serde_json_string(user_file.to_str().unwrap()),
        );
        fs::write(&config_path, &config_body).unwrap();
        let args = vec![
            "--config".to_string(),
            config_path.to_string_lossy().into_owned(),
        ];
        let cfg = parse_serve_args(&args).unwrap();
        assert_eq!(cfg.config_path.as_deref(), Some(config_path.as_path()));
        let prepared = prepare_serve(&cfg).unwrap();
        assert!(prepared.pg_config.admin_tls.is_some());
        assert!(prepared.pg_config.tls.is_some());
        let old_tls = prepared.pg_config.tls.clone().unwrap();
        let old_admin_tls = prepared.pg_config.admin_tls.clone().unwrap();

        // Update user_file contents (same path) and replace the certificate files.
        fs::write(&user_file, b"alice:admin:newpw\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&user_file, fs::Permissions::from_mode(0o600)).unwrap();
        }
        fs::write(
            &cert,
            include_bytes!("../../axion-cli/tests/fixtures/server2_cert.pem"),
        )
        .unwrap();
        fs::write(
            &key,
            include_bytes!("../../axion-cli/tests/fixtures/server2_key.pem"),
        )
        .unwrap();
        fs::write(
            &admin_cert,
            include_bytes!("../../axion-cli/tests/fixtures/server2_cert.pem"),
        )
        .unwrap();
        fs::write(
            &admin_key,
            include_bytes!("../../axion-cli/tests/fixtures/server2_key.pem"),
        )
        .unwrap();
        let reloaded = reload_serve_config(&cfg, prepared.data_key).unwrap();
        let auth = reloaded.pg_config.auth.as_ref().unwrap();
        assert_eq!(auth.credentials.get("alice").map(String::as_str), Some("newpw"));
        assert!(!Arc::ptr_eq(&old_tls, reloaded.pg_config.tls.as_ref().unwrap()));
        assert!(!Arc::ptr_eq(
            &old_admin_tls,
            reloaded.pg_config.admin_tls.as_ref().unwrap()
        ));

        // Immutable key changes are rejected.
        let immutable_body = config_body.replace("\"max_connections\":4", "\"max_connections\":8");
        fs::write(&config_path, &immutable_body).unwrap();
        let err = reload_serve_config(&cfg, prepared.data_key).unwrap_err();
        assert!(err.contains("immutable") && err.contains("max_connections"), "{err}");

        let base = ServeConfig::default();
        for mutate in [
            |c: &mut ServeConfig| c.profile = Some("server,search".into()),
            |c: &mut ServeConfig| c.sql_http_addr = Some("127.0.0.1:8080".into()),
            |c: &mut ServeConfig| c.sql_http_max_statements = Some(99),
            |c: &mut ServeConfig| c.state_flush_interval_ms = 6000,
            |c: &mut ServeConfig| c.online_backup_async = Some(true),
            |c: &mut ServeConfig| c.online_backup_max_jobs = Some(5),
            |c: &mut ServeConfig| c.online_backup_jobs_file = Some(PathBuf::from("/tmp/jobs.json")),
        ] {
            let mut changed = base.clone();
            mutate(&mut changed);
            let err = validate_reload_immutable(&base, &changed).unwrap_err();
            assert!(err.contains("immutable"), "{err}");
        }

        // Invalid config file fails closed.
        fs::write(&config_path, b"{not json").unwrap();
        assert!(reload_serve_config(&cfg, prepared.data_key).is_err());

        // Changing the data key requires a restart.
        fs::write(&config_path, &config_body).unwrap();
        let wrong_key = Some([0x55u8; 32]);
        let err = reload_serve_config(&cfg, wrong_key).unwrap_err();
        assert!(err.contains("data key"), "{err}");
    }

    #[test]
    fn jwt_and_oidc_configuration_builds_or_fails_closed() {
        let dir = TempDir::new("jwt");
        let mut cfg = cfg_with_dir(&dir);
        cfg.jwt_hs256_secret = Some("secret".into());
        let prepared = prepare_serve(&cfg).unwrap();
        let jwt = prepared.pg_config.jwt.as_ref().unwrap();
        assert_eq!(jwt.hmac_secrets.get("default"), Some(&b"secret".to_vec()));

        let secret_file = write_file(&dir, "jwt.secret", b"file-secret\n");
        let mut cfg = cfg_with_dir(&dir);
        cfg.jwt_hs256_secret_file = Some(secret_file.clone());
        let prepared = prepare_serve(&cfg).unwrap();
        assert_eq!(
            prepared.pg_config.jwt.as_ref().unwrap().hmac_secrets.get("default"),
            Some(&b"file-secret".to_vec())
        );

        let mut cfg = cfg_with_dir(&dir);
        cfg.jwt_hs256_secret = Some("secret".into());
        cfg.jwt_hs256_secret_file = Some(secret_file);
        assert!(prepare_serve(&cfg).unwrap_err().contains("only one"));

        let mut cfg = cfg_with_dir(&dir);
        cfg.jwt_issuer = Some("issuer".into());
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("JWT/OIDC"), "{err}");
        assert!(err.contains("at least one"), "{err}");

        let bad_jwks = write_file(&dir, "bad_jwks.json", b"{not json");
        let mut cfg = cfg_with_dir(&dir);
        cfg.jwks_file = Some(bad_jwks);
        assert!(prepare_serve(&cfg).unwrap_err().contains("invalid jwks_file"));
        let good_jwks = write_file(
            &dir,
            "jwks.json",
            br#"{"keys":[{"kty":"oct","kid":"k1","k":"c2VjcmV0"}]}"#,
        );
        let mut cfg = cfg_with_dir(&dir);
        cfg.jwks_file = Some(good_jwks);
        cfg.jwt_issuer = Some("https://issuer.example".into());
        cfg.jwt_audience = Some("axion".into());
        let prepared = prepare_serve(&cfg).unwrap();
        let jwt = prepared.pg_config.jwt.as_ref().unwrap();
        assert!(jwt.hmac_secrets.contains_key("k1"));
        assert_eq!(jwt.issuer.as_deref(), Some("https://issuer.example"));
        assert_eq!(jwt.audience.as_deref(), Some("axion"));

        let ca = write_file(&dir, "ca.pem", include_bytes!("../../axion-cli/tests/fixtures/ca_cert.pem"));
        let mut cfg = cfg_with_dir(&dir);
        cfg.oidc_discovery_url = Some("https://issuer.example/.well-known/openid-configuration".into());
        cfg.oidc_tls_ca_file = Some(ca.clone());
        cfg.jwt_issuer = Some("https://issuer.example".into());
        cfg.oidc_http_proxy = Some("http://proxy.internal:3128".into());
        cfg.oidc_https_proxy = Some("http://proxy.internal:3128".into());
        cfg.oidc_background_refresh_secs = Some(3600);
        let prepared = prepare_serve(&cfg).unwrap();
        let oidc = prepared
            .pg_config
            .jwt
            .as_ref()
            .unwrap()
            .oidc
            .as_ref()
            .unwrap()
            .config();
        assert_eq!(oidc.http_proxy.as_deref(), Some("http://proxy.internal:3128"));
        assert_eq!(oidc.https_proxy.as_deref(), Some("http://proxy.internal:3128"));
        assert_eq!(oidc.background_refresh, Some(Duration::from_secs(3600)));
        assert!(oidc.tls_config.is_some());

        let mut cfg = cfg_with_dir(&dir);
        cfg.oidc_tls_ca_file = Some(write_file(&dir, "ca2.pem", b"nope"));
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("oidc_discovery_url"), "{err}");

        for mutate in [
            |c: &mut ServeConfig| c.oidc_system_roots = true,
            |c: &mut ServeConfig| c.oidc_http_proxy = Some("http://proxy:3128".into()),
            |c: &mut ServeConfig| c.oidc_https_proxy = Some("http://proxy:3128".into()),
            |c: &mut ServeConfig| c.oidc_background_refresh_secs = Some(300),
        ] {
            let mut cfg = cfg_with_dir(&dir);
            mutate(&mut cfg);
            let err = prepare_serve(&cfg).unwrap_err();
            assert!(err.contains("oidc_discovery_url"), "{err}");
        }

        let bad_ca = write_file(&dir, "bad_ca.pem", b"not a pem");
        let mut cfg = cfg_with_dir(&dir);
        cfg.oidc_discovery_url = Some("https://issuer.example/.well-known/openid-configuration".into());
        cfg.oidc_tls_ca_file = Some(bad_ca);
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("invalid oidc_tls_ca_file"), "{err}");
    }

    #[test]
    fn ldap_config_cli_overrides_and_validation_fail_closed() {
        let dir = TempDir::new("ldap");
        let ca = write_file(
            &dir,
            "ca.pem",
            include_bytes!("../../axion-cli/tests/fixtures/ca_cert.pem"),
        );
        let client_cert = write_file(
            &dir,
            "client_cert.pem",
            include_bytes!("../../axion-cli/tests/fixtures/server_cert.pem"),
        );
        let client_key = write_file(
            &dir,
            "client_key.pem",
            include_bytes!("../../axion-cli/tests/fixtures/server_key.pem"),
        );
        let data_dir = dir.path().join("data");
        let config_path = write_file(
            &dir,
            "serve.json",
            format!(
                r#"{{"addr":"127.0.0.1:0","data_dir":{},"require_auth":true,"ldap_url":"ldap://old.example:389","ldap_base_dn":"dc=old,dc=org","ldap_group_roles":{{"old":"read_only"}},"ldap_group_tenants":{{"old":"oldtenant"}}}}"#,
                serde_json_string(data_dir.to_str().unwrap())
            )
            .as_bytes(),
        );
        let args: Vec<String> = vec![
            "--config".into(),
            config_path.to_string_lossy().into_owned(),
            "--ldap-url".into(),
            "ldap://127.0.0.1:1389".into(),
            "--ldap-base-dn".into(),
            "dc=example,dc=org".into(),
            "--ldap-tls-mode".into(),
            "start_tls".into(),
            "--ldap-tls-ca-file".into(),
            ca.to_string_lossy().into_owned(),
            "--ldap-tls-client-cert".into(),
            client_cert.to_string_lossy().into_owned(),
            "--ldap-tls-client-key".into(),
            client_key.to_string_lossy().into_owned(),
            "--ldap-tls-server-name".into(),
            "ldap.example".into(),
            "--ldap-connect-timeout-secs".into(),
            "2".into(),
            "--ldap-io-timeout-secs".into(),
            "3".into(),
            "--ldap-bind-dn-template".into(),
            "cn={user},{base_dn}".into(),
            "--ldap-search-bind-dn".into(),
            "cn=svc,dc=example,dc=org".into(),
            "--ldap-search-bind-password".into(),
            "svc-pw".into(),
            "--ldap-user-search-base".into(),
            "ou=people,dc=example,dc=org".into(),
            "--ldap-user-search-filter".into(),
            "(&(uid={user})(objectClass=person))".into(),
            "--ldap-user-groups-attribute".into(),
            "memberOf".into(),
            "--ldap-group-search-base".into(),
            "ou=groups,dc=example,dc=org".into(),
            "--ldap-group-search-filter".into(),
            "(member={dn})".into(),
            "--ldap-group-attribute".into(),
            "cn".into(),
            "--ldap-group-role".into(),
            "editors=read_write".into(),
            "--ldap-group-role".into(),
            "ops=admin".into(),
            "--ldap-group-tenant".into(),
            "editors=acme".into(),
            "--ldap-tenant-attribute".into(),
            "tenant".into(),
            "--ldap-page-size".into(),
            "100".into(),
            "--ldap-max-search-entries".into(),
            "50".into(),
            "--ldap-max-search-pages".into(),
            "4".into(),
            "--ldap-follow-referrals".into(),
        ];
        let cfg = parse_serve_args(&args).unwrap();
        assert_eq!(cfg.ldap_url.as_deref(), Some("ldap://127.0.0.1:1389"));
        assert_eq!(cfg.ldap_base_dn.as_deref(), Some("dc=example,dc=org"));
        assert_eq!(cfg.ldap_tls_mode.as_deref(), Some("start_tls"));
        assert_eq!(cfg.ldap_tls_ca_file.as_deref(), Some(ca.as_path()));
        assert_eq!(cfg.ldap_tls_client_cert.as_deref(), Some(client_cert.as_path()));
        assert_eq!(cfg.ldap_tls_client_key.as_deref(), Some(client_key.as_path()));
        assert_eq!(cfg.ldap_tls_server_name.as_deref(), Some("ldap.example"));
        assert_eq!(cfg.ldap_connect_timeout_secs, Some(2));
        assert_eq!(cfg.ldap_io_timeout_secs, Some(3));
        assert_eq!(cfg.ldap_bind_dn_template.as_deref(), Some("cn={user},{base_dn}"));
        assert_eq!(cfg.ldap_search_bind_dn.as_deref(), Some("cn=svc,dc=example,dc=org"));
        assert_eq!(cfg.ldap_search_bind_password.as_deref(), Some("svc-pw"));
        assert_eq!(cfg.ldap_user_search_base.as_deref(), Some("ou=people,dc=example,dc=org"));
        assert_eq!(
            cfg.ldap_user_search_filter.as_deref(),
            Some("(&(uid={user})(objectClass=person))")
        );
        assert_eq!(cfg.ldap_user_groups_attribute.as_deref(), Some("memberOf"));
        assert_eq!(cfg.ldap_group_search_base.as_deref(), Some("ou=groups,dc=example,dc=org"));
        assert_eq!(cfg.ldap_group_search_filter.as_deref(), Some("(member={dn})"));
        assert_eq!(cfg.ldap_group_attribute.as_deref(), Some("cn"));
        assert_eq!(cfg.ldap_group_roles.len(), 2);
        assert_eq!(cfg.ldap_group_roles.get("editors").map(String::as_str), Some("read_write"));
        assert_eq!(cfg.ldap_group_roles.get("ops").map(String::as_str), Some("admin"));
        assert_eq!(cfg.ldap_group_tenants.get("editors").map(String::as_str), Some("acme"));
        assert_eq!(cfg.ldap_tenant_attribute.as_deref(), Some("tenant"));
        assert_eq!(cfg.ldap_page_size, Some(100));
        assert_eq!(cfg.ldap_max_search_entries, Some(50));
        assert_eq!(cfg.ldap_max_search_pages, Some(4));
        assert!(cfg.ldap_follow_referrals);
        let prepared = prepare_serve(&cfg).unwrap();
        assert_eq!(
            prepared.pg_config.authenticator.as_ref().map(|a| a.method()),
            Some("ldap")
        );
        assert!(prepared.pg_config.auth_required());

        // Valid ldaps/system-roots/client identity configuration builds.
        let mut cfg = cfg_with_dir(&dir);
        cfg.ldap_url = Some("ldaps://[::1]:636/".into());
        cfg.ldap_base_dn = Some("dc=example,dc=org".into());
        cfg.ldap_tls_system_roots = true;
        cfg.ldap_follow_referrals = true;
        cfg.require_auth = true;
        let prepared = prepare_serve(&cfg).unwrap();
        assert_eq!(
            prepared.pg_config.authenticator.as_ref().map(|a| a.method()),
            Some("ldap")
        );
        // Explicit CA wins over system roots and supports mTLS client identity.
        cfg.ldap_tls_ca_file = Some(ca.clone());
        cfg.ldap_tls_server_name = Some("ldap.example".into());
        cfg.ldap_tls_client_cert = Some(client_cert.clone());
        cfg.ldap_tls_client_key = Some(client_key.clone());
        assert!(prepare_serve(&cfg).is_ok());

        // CLI syntax/numeric floor errors.
        for (args, needle) in [
            (vec!["--ldap-group-role", "editors"], "group=role"),
            (vec!["--ldap-group-role", "=admin"], "group=role"),
            (vec!["--ldap-group-tenant", "editors"], "group=tenant"),
            (vec!["--ldap-connect-timeout-secs", "nope"], "invalid --ldap-connect-timeout-secs"),
            (vec!["--ldap-io-timeout-secs", "-1"], "invalid --ldap-io-timeout-secs"),
            (vec!["--ldap-page-size", "x"], "invalid --ldap-page-size"),
            (vec!["--ldap-max-search-entries", "1.5"], "invalid --ldap-max-search-entries"),
            (vec!["--ldap-max-search-pages", "x"], "invalid --ldap-max-search-pages"),
        ] {
            let owned: Vec<String> = args.iter().map(|s| s.to_string()).collect();
            let err = parse_serve_args(&owned).unwrap_err();
            assert!(err.contains(needle), "args={args:?} err={err}");
        }

        // Config validation failures.
        let base = cfg_with_dir(&dir);
        let cases: Vec<(&str, Box<dyn Fn(&mut ServeConfig)>, &str)> = vec![
            (
                "missing url",
                Box::new(|c: &mut ServeConfig| c.ldap_base_dn = Some("dc=example,dc=org".into())),
                "ldap_url is required",
            ),
            (
                "bad scheme",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("http://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                }),
                "ldap:// or ldaps://",
            ),
            (
                "missing base dn",
                Box::new(|c: &mut ServeConfig| c.ldap_url = Some("ldap://ldap.example".into())),
                "ldap_base_dn is required",
            ),
            (
                "blank base dn",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example".into());
                    c.ldap_base_dn = Some("   ".into());
                }),
                "must not be blank",
            ),
            (
                "bad url path",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example/dc=x".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                }),
                "without path",
            ),
            (
                "bad url credentials",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://user:pass@ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                }),
                "without path",
            ),
            (
                "bad url port",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example:0".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                }),
                "port must be > 0",
            ),
            (
                "unbracketed ipv6",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://::1:389".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                }),
                "IPv6 addresses require brackets",
            ),
            (
                "bad tls mode",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_tls_mode = Some("tls".into());
                }),
                "invalid ldap_tls_mode",
            ),
            (
                "ldaps conflict",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldaps://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_tls_mode = Some("start_tls".into());
                }),
                "conflicts with ldaps://",
            ),
            (
                "ldap ldaps mismatch",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_tls_mode = Some("ldaps".into());
                }),
                "requires an ldaps:// ldap_url",
            ),
            (
                "tls fields with plain",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_tls_ca_file = Some(PathBuf::from("/tmp/ca.pem"));
                }),
                "require ldap_tls_mode start_tls",
            ),
            (
                "tls missing trust",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldaps://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                }),
                "requires ldap_tls_ca_file or ldap_tls_system_roots",
            ),
            (
                "missing ca file",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldaps://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_tls_ca_file = Some(PathBuf::from("/nonexistent/ldap-ca.pem"));
                }),
                "failed to read ldap_tls_ca_file",
            ),
            (
                "client cert without key",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldaps://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_tls_system_roots = true;
                    c.ldap_tls_client_cert = Some(PathBuf::from("/tmp/client.pem"));
                }),
                "ldap_tls_client_key is required",
            ),
            (
                "zero connect timeout",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_connect_timeout_secs = Some(0);
                }),
                "ldap_connect_timeout_secs must be > 0",
            ),
            (
                "zero io timeout",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_io_timeout_secs = Some(0);
                }),
                "ldap_io_timeout_secs must be > 0",
            ),
            (
                "blank bind template",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_bind_dn_template = Some(" ".into());
                }),
                "ldap_bind_dn_template must not be blank",
            ),
            (
                "search bind dn without password",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_user_search_base = Some("ou=people,dc=example,dc=org".into());
                    c.ldap_search_bind_dn = Some("cn=svc,dc=example,dc=org".into());
                }),
                "ldap_search_bind_password is required",
            ),
            (
                "search bind password without dn",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_user_search_base = Some("ou=people,dc=example,dc=org".into());
                    c.ldap_search_bind_password = Some("svc-pw".into());
                }),
                "ldap_search_bind_dn is required",
            ),
            (
                "search bind without search base",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_search_bind_dn = Some("cn=svc,dc=example,dc=org".into());
                    c.ldap_search_bind_password = Some("svc-pw".into());
                }),
                "requires ldap_user_search_base or ldap_group_search_base",
            ),
            (
                "user filter without base",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_user_search_filter = Some("(uid={user})".into());
                }),
                "ldap_user_search_filter requires ldap_user_search_base",
            ),
            (
                "tenant attribute without user search base",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_tenant_attribute = Some("tenant".into());
                }),
                "require ldap_user_search_base",
            ),
            (
                "bad user filter",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_user_search_base = Some("ou=people,dc=example,dc=org".into());
                    c.ldap_user_search_filter = Some("(uid={user}".into());
                }),
                "invalid LDAP filter",
            ),
            (
                "group filter without base",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_group_search_filter = Some("(member={dn})".into());
                }),
                "require ldap_group_search_base",
            ),
            (
                "bad group filter",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_group_search_base = Some("ou=groups,dc=example,dc=org".into());
                    c.ldap_group_search_filter = Some("(&(member={dn})".into());
                }),
                "invalid LDAP filter",
            ),
            (
                "bad group role",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_group_roles.insert("editors".into(), "owner".into());
                }),
                "invalid role",
            ),
            (
                "empty group tenant",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_group_tenants.insert("editors".into(), " ".into());
                }),
                "tenant name must not be empty",
            ),
            (
                "zero max entries",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_max_search_entries = Some(0);
                }),
                "ldap_max_search_entries must be > 0",
            ),
            (
                "zero max pages",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_max_search_pages = Some(0);
                }),
                "ldap_max_search_pages must be > 0",
            ),
            (
                "page size overflow",
                Box::new(|c: &mut ServeConfig| {
                    c.ldap_url = Some("ldap://ldap.example".into());
                    c.ldap_base_dn = Some("dc=example,dc=org".into());
                    c.ldap_page_size = Some(u64::from(u32::MAX) + 1);
                }),
                "ldap_page_size",
            ),
        ];
        for (name, mutate, needle) in cases {
            let mut cfg = base.clone();
            mutate(&mut cfg);
            let err = prepare_serve(&cfg).unwrap_err();
            assert!(err.contains(needle), "case={name} err={err}");
        }
        let bad_ca = write_file(&dir, "bad-ca.pem", b"not a pem");
        let mut cfg = base.clone();
        cfg.ldap_url = Some("ldap://ldap.example".into());
        cfg.ldap_base_dn = Some("dc=example,dc=org".into());
        cfg.ldap_tls_mode = Some("start_tls".into());
        cfg.ldap_tls_ca_file = Some(bad_ca);
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("invalid LDAP TLS"), "{err}");

        // LDAP reload config rebuilds authenticator; immutable fields stay rejected.
        let config_file = write_file(
            &dir,
            "reload.json",
            format!(
                r#"{{"addr":"127.0.0.1:0","data_dir":{},"maintenance_interval_ms":0,"ldap_url":"ldap://127.0.0.1:1389","ldap_base_dn":"dc=example,dc=org","ldap_group_roles":{{"editors":"read_only"}}}}"#,
                serde_json_string(data_dir.to_str().unwrap())
            )
            .as_bytes(),
        );
        let reload_args = vec![
            "--config".to_string(),
            config_file.to_string_lossy().into_owned(),
        ];
        let startup = parse_serve_args(&reload_args).unwrap();
        let prepared = prepare_serve(&startup).unwrap();
        assert_eq!(
            prepared.pg_config.authenticator.as_ref().map(|a| a.method()),
            Some("ldap")
        );
        fs::write(
            &config_file,
            format!(
                r#"{{"addr":"127.0.0.1:0","data_dir":{},"maintenance_interval_ms":0,"ldap_url":"ldap://127.0.0.1:1389","ldap_base_dn":"dc=example,dc=org","ldap_group_roles":{{"editors":"admin"}}}}"#,
                serde_json_string(data_dir.to_str().unwrap())
            )
            .as_bytes(),
        )
        .unwrap();
        let reloaded = reload_serve_config(&startup, prepared.data_key).unwrap();
        assert_eq!(
            reloaded.pg_config.authenticator.as_ref().map(|a| a.method()),
            Some("ldap")
        );
        let changed = reloaded.pg_config.authenticator.as_ref().unwrap();
        let old = prepared.pg_config.authenticator.as_ref().unwrap();
        assert!(!Arc::ptr_eq(old, changed), "LDAP reload reused old authenticator");
    }

    #[test]
    fn encrypted_data_key_config_and_server_setup() {
        let dir = TempDir::new("crypto");
        let hex_key = "11".repeat(32);
        let key_file = write_file(&dir, "data.key", format!("{hex_key}\n").as_bytes());
        let mut cfg = cfg_with_dir(&dir);
        cfg.data_key_file = Some(key_file);
        let prepared = prepare_serve(&cfg).unwrap();
        let key = prepared.data_key.unwrap();
        assert_eq!(key, [0x11u8; 32]);

        let env = EncryptedEnv::new(
            OsEnv::new(cfg.data_dir.clone()).unwrap(),
            key,
        );
        let engine = Arc::new(Mutex::new(TableEngine::open_owned(env, "axion").unwrap()));
        let server = PgServer::bind_with_config("127.0.0.1:0", engine, prepared.pg_config).unwrap();
        assert_ne!(server.local_addr().unwrap().port(), 0);
        drop(server);
        assert!(cfg.data_dir.exists());

        let plain = cfg_with_dir(&dir);
        assert!(prepare_serve(&plain).unwrap().data_key.is_none());

        let env_var = format!("AXION_CLI_TEST_DATA_KEY_{}", std::process::id());
        std::env::set_var(&env_var, &hex_key);
        let mut cfg = cfg_with_dir(&dir);
        cfg.data_key_env = Some(env_var.clone());
        let prepared = prepare_serve(&cfg).unwrap();
        assert_eq!(prepared.data_key, Some([0x11u8; 32]));
        std::env::remove_var(&env_var);

        let mut cfg = cfg_with_dir(&dir);
        cfg.data_key_file = Some(write_file(&dir, "short.key", b"abcd"));
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("64 hex"), "{err}");

        let mut cfg = cfg_with_dir(&dir);
        cfg.data_key_file = Some(write_file(&dir, "badhex.key", "zz".repeat(32).as_bytes()));
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("non-hex"), "{err}");

        let mut cfg = cfg_with_dir(&dir);
        cfg.data_key_file = Some(write_file(&dir, "k1.key", hex_key.as_bytes()));
        cfg.data_key_env = Some("SOME_VAR".into());
        assert!(prepare_serve(&cfg).unwrap_err().contains("only one"));

        let mut cfg = cfg_with_dir(&dir);
        cfg.data_key_env = Some(format!("AXION_CLI_TEST_MISSING_{}", std::process::id()));
        assert!(prepare_serve(&cfg).unwrap_err().contains("is not set"));
    }

    #[test]
    fn ops_config_ranges_and_state_paths_fail_closed() {
        let dir = TempDir::new("ops");
        let mut cfg = cfg_with_dir(&dir);
        cfg.max_connections = Some(0);
        assert!(prepare_serve(&cfg).unwrap_err().contains("max_connections must be > 0"));
        cfg.max_connections = Some(16);
        for (key, setter) in [
            ("read_timeout_ms", 0usize),
            ("write_timeout_ms", 1),
            ("idle_timeout_ms", 2),
        ] {
            let mut bad = cfg.clone();
            match setter {
                0 => bad.read_timeout_ms = Some(0),
                1 => bad.write_timeout_ms = Some(0),
                _ => bad.idle_timeout_ms = Some(0),
            }
            let err = prepare_serve(&bad).unwrap_err();
            assert!(err.contains(key) && err.contains("> 0"), "{key}: {err}");
        }
        cfg.read_timeout_ms = Some(100);
        cfg.write_timeout_ms = Some(200);
        cfg.idle_timeout_ms = Some(300);
        cfg.shutdown_grace_ms = Some(0);
        cfg.state_flush_interval_ms = 0;
        let prepared = prepare_serve(&cfg).unwrap();
        assert_eq!(prepared.pg_config.state_flush_interval, Some(Duration::from_millis(0)));
        cfg.state_flush_interval_ms = MAX_STATE_FLUSH_INTERVAL_MS + 1;
        assert!(prepare_serve(&cfg)
            .unwrap_err()
            .contains("state_flush_interval_ms must be <="));
        cfg.state_flush_interval_ms = 5_000;
        let prepared = prepare_serve(&cfg).unwrap();
        assert_eq!(prepared.pg_config.max_connections, Some(16));
        assert_eq!(prepared.pg_config.read_timeout, Some(Duration::from_millis(100)));
        assert_eq!(prepared.pg_config.write_timeout, Some(Duration::from_millis(200)));
        assert_eq!(prepared.pg_config.idle_timeout, Some(Duration::from_millis(300)));
        assert_eq!(prepared.pg_config.shutdown_grace, Some(Duration::from_millis(0)));

        let mut empty = cfg.clone();
        empty.audit_file = Some(PathBuf::new());
        assert!(prepare_serve(&empty).unwrap_err().contains("must not be empty"));

        let mut dir_path = cfg.clone();
        dir_path.metrics_file = Some(dir.path().to_path_buf());
        assert!(prepare_serve(&dir_path).unwrap_err().contains("regular file"));

        let parent_file = write_file(&dir, "notadirectory", b"x");
        let mut bad_parent = cfg.clone();
        bad_parent.quota_file = Some(parent_file.join("quotas.json"));
        let err = prepare_serve(&bad_parent).unwrap_err();
        assert!(err.contains("parent") && err.contains("not a directory"), "{err}");

        let mut duplicate = cfg.clone();
        duplicate.api_keys_file = Some(dir.path().join("state/state.json"));
        duplicate.audit_file = Some(dir.path().join("state/state.json"));
        assert!(prepare_serve(&duplicate).unwrap_err().contains("more than one key"));
        let mut duplicate_jobs = cfg.clone();
        duplicate_jobs.online_backup_repo = Some(dir.path().join("backups"));
        duplicate_jobs.metrics_file = Some(dir.path().join("state/state.json"));
        duplicate_jobs.online_backup_jobs_file = Some(dir.path().join("state/state.json"));
        assert!(prepare_serve(&duplicate_jobs)
            .unwrap_err()
            .contains("more than one key"));

        let mut good = cfg.clone();
        good.api_keys_file = Some(dir.path().join("nested/state/api_keys.json"));
        good.audit_file = Some(dir.path().join("nested/state/audit.jsonl"));
        good.quota_file = Some(dir.path().join("nested/state/quotas.json"));
        good.metrics_file = Some(dir.path().join("nested/state/metrics.json"));
        let prepared = prepare_serve(&good).unwrap();
        assert_eq!(prepared.pg_config.api_keys_file, good.api_keys_file);
        assert_eq!(prepared.pg_config.audit_file, good.audit_file);
        assert_eq!(prepared.pg_config.quota_file, good.quota_file);
        assert_eq!(prepared.pg_config.metrics_file, good.metrics_file);
    }

    #[test]
    fn online_backup_config_parses_validates_and_redacts_keys() {
        let dir = TempDir::new("online_config");
        let data_dir = dir.path().join("data");
        let repo = dir.path().join("backups");
        let key_ring = "active=b1\nb1=".to_string() + &"33".repeat(32);
        let key_file = write_file(&dir, "backup.key", key_ring.as_bytes());

        let mut cfg = cfg_with_dir(&dir);
        cfg.data_dir = data_dir.clone();
        cfg.online_backup_repo = Some(repo.clone());
        cfg.online_backup_prefix = Some("axion".into());
        cfg.online_backup_incremental = Some(true);
        cfg.online_backup_async = Some(true);
        cfg.online_backup_max_jobs = Some(7);
        cfg.online_backup_jobs_file = Some(dir.path().join("state/jobs.json"));
        cfg.online_backup_key_file = Some(key_file.clone());
        let prepared = prepare_serve(&cfg).unwrap();
        let online = prepared.pg_config.online_backup.as_ref().unwrap();
        assert_eq!(online.repo_dir, repo);
        assert_eq!(online.prefix, "axion");
        assert!(online.incremental);
        assert!(online.async_default);
        assert_eq!(online.max_job_history, 7);
        assert_eq!(
            online.jobs_file.as_deref(),
            Some(dir.path().join("state/jobs.json").as_path())
        );
        assert!(online.key_provider.is_some());
        assert_eq!(online.source_data_dir.as_deref(), Some(data_dir.as_path()));
        let debug = format!("{:?}", prepared.pg_config);
        assert!(debug.contains("key_configured: true") || debug.contains("key_provider: true"));
        assert!(!debug.contains(&"33".repeat(32)));

        // Defaults: prefix axion, full, unencrypted.
        let mut defaults = cfg_with_dir(&dir);
        defaults.online_backup_repo = Some(repo.clone());
        let prepared = prepare_serve(&defaults).unwrap();
        let online = prepared.pg_config.online_backup.as_ref().unwrap();
        assert_eq!(online.prefix, "axion");
        assert!(!online.incremental);
        assert!(!online.async_default);
        assert_eq!(online.max_job_history, 100);
        assert!(online.key.is_none() && online.key_provider.is_none());

        // Data key is reused as fallback source key for encrypted data dirs.
        let data_key = "44".repeat(32);
        let data_key_file = write_file(&dir, "data.key", data_key.as_bytes());
        let mut with_data_key = defaults.clone();
        with_data_key.data_key_file = Some(data_key_file);
        let prepared = prepare_serve(&with_data_key).unwrap();
        let online = prepared.pg_config.online_backup.as_ref().unwrap();
        assert_eq!(online.source_data_key, Some([0x44; 32]));

        // CLI flags override config values.
        let config_path = write_file(
            &dir,
            "serve.json",
            format!(
                r#"{{"online_backup_repo":{},"online_backup_prefix":"old","online_backup_incremental":false}}"#,
                serde_json_string(repo.to_str().unwrap())
            )
            .as_bytes(),
        );
        let args: Vec<String> = vec![
            "--config".into(),
            config_path.to_string_lossy().into_owned(),
            "--data-dir".into(),
            data_dir.to_string_lossy().into_owned(),
            "--online-backup-repo".into(),
            repo.to_string_lossy().into_owned(),
            "--online-backup-prefix".into(),
            "custom".into(),
            "--online-backup-incremental".into(),
            "--online-backup-jobs-file".into(),
            dir.path().join("cli-jobs.json").to_string_lossy().into_owned(),
            "--online-backup-key-file".into(),
            key_file.to_string_lossy().into_owned(),
        ];
        let parsed = parse_serve_args(&args).unwrap();
        assert_eq!(parsed.online_backup_repo.as_deref(), Some(repo.as_path()));
        assert_eq!(parsed.online_backup_prefix.as_deref(), Some("custom"));
        assert_eq!(parsed.online_backup_incremental, Some(true));
        assert_eq!(
            parsed.online_backup_jobs_file.as_deref(),
            Some(dir.path().join("cli-jobs.json").as_path())
        );
        assert_eq!(parsed.online_backup_key_file.as_deref(), Some(key_file.as_path()));
        let prepared = prepare_serve(&parsed).unwrap();
        assert!(prepared.pg_config.online_backup.is_some());

        // Validation failures.
        let mut missing_repo = cfg_with_dir(&dir);
        missing_repo.online_backup_prefix = Some("axion".into());
        assert!(prepare_serve(&missing_repo)
            .unwrap_err()
            .contains("require online_backup_repo"));
        let mut empty_repo = cfg_with_dir(&dir);
        empty_repo.online_backup_repo = Some(PathBuf::new());
        assert!(prepare_serve(&empty_repo)
            .unwrap_err()
            .contains("online_backup_repo must not be empty"));
        let repo_file = write_file(&dir, "repo-file", b"x");
        let mut file_repo = cfg_with_dir(&dir);
        file_repo.online_backup_repo = Some(repo_file);
        assert!(prepare_serve(&file_repo)
            .unwrap_err()
            .contains("must be a directory"));
        let mut empty_prefix = defaults.clone();
        empty_prefix.online_backup_prefix = Some(String::new());
        let mut zero_jobs = defaults.clone();
        zero_jobs.online_backup_max_jobs = Some(0);
        assert!(prepare_serve(&zero_jobs)
            .unwrap_err()
            .contains("online_backup_max_jobs must be > 0"));
        assert!(prepare_serve(&empty_prefix)
            .unwrap_err()
            .contains("online_backup_prefix must not be empty"));
        let mut both_keys = defaults.clone();
        both_keys.online_backup_key_file = Some(key_file.clone());
        both_keys.online_backup_key_env = Some("AXION_BACKUP_KEY".into());
        assert!(prepare_serve(&both_keys)
            .unwrap_err()
            .contains("only one of online_backup_key_file"));
        let mut bad_key = defaults.clone();
        bad_key.online_backup_key_file = Some(write_file(&dir, "bad.key", b"active=x"));
        assert!(prepare_serve(&bad_key)
            .unwrap_err()
            .contains("invalid online_backup_key_file"));
        let mut missing_env = defaults;
        missing_env.online_backup_key_env =
            Some(format!("AXION_TEST_MISSING_BACKUP_KEY_{}", std::process::id()));
        assert!(prepare_serve(&missing_env)
            .unwrap_err()
            .contains("invalid online_backup_key_env"));
    }

    fn serde_json_string(text: &str) -> String {
        let mut out = String::from("\"");
        for ch in text.chars() {
            match ch {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                c => out.push(c),
            }
        }
        out.push('"');
        out
    }

    #[test]
    fn sharded_cluster_pg_control_and_replica_config_validation() {
        let dir = TempDir::new("cluster_pg_cfg");
        let mut cfg = cfg_with_dir(&dir);
        cfg.profile = Some("cluster".into());
        cfg.cluster_pg_addr = Some("127.0.0.1:0".into());
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("requires cluster_shard_count or cluster_shard_dirs"), "{err}");
        cfg.cluster_shard_count = Some(2);
        let prepared = prepare_serve(&cfg).unwrap();
        let cluster = prepared.cluster.unwrap();
        assert!(cluster.http_addr.is_none());
        assert_eq!(cluster.pg_addr.as_deref(), Some("127.0.0.1:0"));
        assert!(cluster.pg_config.is_some());
        assert!(cluster.control.is_none());

        // Non-loopback PGWire requires TLS (or explicit --allow-insecure).
        let mut remote_pg = cfg.clone();
        remote_pg.cluster_pg_addr = Some("0.0.0.0:5432".into());
        let err = prepare_serve(&remote_pg).unwrap_err();
        assert!(err.contains("non-loopback cluster_pg_addr"), "{err}");
        remote_pg.allow_insecure = true;
        assert!(prepare_serve(&remote_pg).is_ok());

        // Control plane requires node id and rejects non-loopback without token.
        let mut ctl = cfg.clone();
        ctl.cluster_control_addr = Some("127.0.0.1:0".into());
        let err = prepare_serve(&ctl).unwrap_err();
        assert!(err.contains("cluster_node_id is required"), "{err}");
        ctl.cluster_node_id = Some(0);
        let err = prepare_serve(&ctl).unwrap_err();
        assert!(err.contains("cluster_node_id must be > 0"), "{err}");
        ctl.cluster_node_id = Some(1);
        let prepared = prepare_serve(&ctl).unwrap();
        let cluster = prepared.cluster.unwrap();
        let control = cluster.control.unwrap();
        assert_eq!(control.node_id, 1);
        assert_eq!(control.listen_addr, "127.0.0.1:0");
        assert!(control.data_dir.ends_with("cluster/control-1"));
        let mut remote_ctl = ctl.clone();
        remote_ctl.cluster_control_addr = Some("0.0.0.0:7000".into());
        let err = prepare_serve(&remote_ctl).unwrap_err();
        assert!(err.contains("non-loopback control plane listener") || err.contains("without a token"), "{err}");
        remote_ctl.cluster_token = Some("secret".into());
        assert!(prepare_serve(&remote_ctl).is_ok());
        let mut token_only = cfg.clone();
        token_only.cluster_token = Some("secret".into());
        let err = prepare_serve(&token_only).unwrap_err();
        assert!(err.contains("cluster_control_addr is required"), "{err}");
        let mut bad_peer = ctl.clone();
        bad_peer.cluster_peers = vec!["x=127.0.0.1:7001".into()];
        assert!(prepare_serve(&bad_peer).unwrap_err().contains("invalid cluster_peers id"));
        bad_peer.cluster_peers = vec!["1=127.0.0.1:7001".into(), "1=127.0.0.1:7002".into()];
        assert!(prepare_serve(&bad_peer).unwrap_err().contains("duplicate"));

        // Shard replica entries validate format, shard range and token rule.
        let mut repl = cfg.clone();
        repl.cluster_shard_replicas = vec!["bad".into()];
        assert!(prepare_serve(&repl)
            .unwrap_err()
            .contains("shard_index=host:port"));
        repl.cluster_shard_replicas = vec!["5=127.0.0.1:9000".into()];
        assert!(prepare_serve(&repl).unwrap_err().contains("out of range"));
        repl.cluster_shard_replicas = vec!["0=0.0.0.0:9000".into()];
        assert!(prepare_serve(&repl).unwrap_err().contains("non-loopback shard replica"));
        repl.cluster_replica_token = Some("repl-secret".into());
        let prepared = prepare_serve(&repl).unwrap();
        let cluster = prepared.cluster.unwrap();
        assert_eq!(cluster.shard_replicas.len(), 2);
        assert_eq!(cluster.shard_replicas[0], vec!["0.0.0.0:9000"]);
        assert!(cluster.shard_replicas[1].is_empty());
        assert_eq!(cluster.shard_replica_token.as_deref(), Some("repl-secret"));
        let mut token_no_repl = cfg.clone();
        token_no_repl.cluster_replica_token = Some("x".into());
        assert!(prepare_serve(&token_no_repl)
            .unwrap_err()
            .contains("requires cluster_shard_replicas"));

        // Strict JSON accepts the new keys with typed values.
        let json = r#"{"profile":"cluster","cluster_pg_addr":"127.0.0.1:0","cluster_control_addr":"127.0.0.1:0","cluster_node_id":2,"cluster_peers":["1=127.0.0.1:7001"],"cluster_token":"tok","cluster_shard_replicas":["0=127.0.0.1:9000"],"cluster_replica_token":"rtok","cluster_tls_ca":"/tmp/cluster-ca.pem","cluster_control_data_dir":"/tmp/control-x"}"#;
        let parsed = parse_config_json(json).unwrap();
        assert_eq!(parsed.cluster_pg_addr.as_deref(), Some("127.0.0.1:0"));
        assert_eq!(parsed.cluster_node_id, Some(2));
        assert_eq!(parsed.cluster_peers, vec!["1=127.0.0.1:7001"]);
        assert_eq!(parsed.cluster_shard_replicas, vec!["0=127.0.0.1:9000"]);
        assert_eq!(parsed.cluster_replica_token.as_deref(), Some("rtok"));
        assert_eq!(parsed.cluster_tls_ca, Some(PathBuf::from("/tmp/cluster-ca.pem")));
    }

    #[test]
    fn serve_profile_drives_analytics_and_ha_requirements() {
        let dir = TempDir::new("profile_analytics_ha");
        // analytics is compiled in axion-cli and resolves server,analytics.
        let mut cfg = cfg_with_dir(&dir);
        cfg.addr = "127.0.0.1:0".into();
        cfg.profile = Some("server,analytics".into());
        let prepared = prepare_serve(&cfg).expect("prepare server,analytics");
        assert!(prepared
            .profile
            .capabilities()
            .contains(axion::CapabilityId::Analytics));
        assert!(prepared.ha.is_none());
        assert!(prepared.sync.is_none());

        // Profile-enabled HA capability fails closed without complete HA config.
        for profile in ["server,ha", "cluster"] {
            let mut bad = cfg_with_dir(&dir);
            bad.addr = "127.0.0.1:0".into();
            bad.profile = Some(profile.into());
            let err = prepare_serve(&bad).unwrap_err();
            assert!(
                err.contains("requires complete HA configuration"),
                "profile={profile} err={err}"
            );
        }
        // Partial HA config fails closed with the specific missing field.
        let mut partial = cfg_with_dir(&dir);
        partial.addr = "127.0.0.1:0".into();
        partial.profile = Some("server,ha".into());
        partial.ha_role = Some("standby".into());
        let err = prepare_serve(&partial).unwrap_err();
        assert!(err.contains("ha_node_id"), "{err}");

        // Complete complete HA config starts HA through the profile.
        for profile in ["server,ha", "cluster"] {
            let mut ok = cfg_with_dir(&dir);
            ok.addr = "127.0.0.1:0".into();
            ok.profile = Some(profile.into());
            ok.ha_role = Some("standby".into());
            ok.ha_node_id = Some("b".into());
            ok.ha_listen = Some("127.0.0.1:7000".into());
            ok.ha_peers = vec![
                "a=127.0.0.1:7001".into(),
                "b=127.0.0.1:7000".into(),
            ];
            ok.ha_token = Some("ha-token".into());
            let prepared = prepare_serve(&ok).expect("prepare profile HA");
            let ha = prepared.ha.expect("HA config prepared from profile");
            assert_eq!(ha.node_id, "b");
            assert!(matches!(ha.role, HaRole::Standby));
            assert!(prepared
                .profile
                .capabilities()
                .contains(axion::CapabilityId::Ha));
        }
        // Back-compat: server profile with explicit --ha-* still starts HA.
        let mut legacy = cfg_with_dir(&dir);
        legacy.addr = "127.0.0.1:0".into();
        legacy.ha_role = Some("standby".into());
        legacy.ha_node_id = Some("b".into());
        legacy.ha_listen = Some("127.0.0.1:7000".into());
        legacy.ha_peers = vec!["a=127.0.0.1:7001".into(), "b=127.0.0.1:7000".into()];
        let prepared = prepare_serve(&legacy).expect("legacy server + ha flags");
        assert!(prepared.ha.is_some());
    }

    #[test]
    fn ha_config_parsing_and_validation() {
        let args: Vec<String> = [
            "--addr",
            "127.0.0.1:0",
            "--ha-role",
            "standby",
            "--ha-node-id",
            "b",
            "--ha-listen",
            "127.0.0.1:7000",
            "--ha-peer",
            "a=127.0.0.1:7001",
            "--ha-peer",
            "b=127.0.0.1:7000",
            "--ha-primary-addr",
            "127.0.0.1:7001",
            "--ha-sync-replicas",
            "1",
            "--ha-quorum-timeout-ms",
            "1234",
            "--ha-token",
            "t0k",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let parsed = parse_serve_args(&args).unwrap();
        assert_eq!(parsed.ha_role.as_deref(), Some("standby"));
        assert_eq!(parsed.ha_node_id.as_deref(), Some("b"));
        assert_eq!(parsed.ha_peers.len(), 2);
        assert_eq!(parsed.ha_quorum_timeout_ms, Some(1234));
        let ha = prepare_ha_config(&parsed, None).unwrap().unwrap();
        assert_eq!(ha.node_id, "b");
        assert_eq!(ha.sync_replicas, Some(1));
        assert_eq!(ha.quorum_timeout, Duration::from_millis(1234));
        assert_eq!(ha.token.as_deref(), Some("t0k"));

        // Unsafe below-majority config is rejected.
        let mut bad = parsed.clone();
        bad.ha_sync_replicas = Some(0);
        assert!(prepare_ha_config(&bad, None)
            .unwrap_err()
            .contains("below majority"));

        // Encrypted data dirs reuse the data key for HA at-rest files (and honor
        // the configured cipher); a separate HA key overrides it.
        let ha_enc = prepare_ha_config_with_cipher(
            &parsed,
            Some(&[0x5au8; 32]),
            CryptoAlgorithm::Aes256Gcm,
        )
        .unwrap()
        .unwrap();
        let enc = ha_enc.encryption.as_ref().expect("data key must enable HA encryption");
        assert!(enc.key_matches(&[0x5au8; 32]));
        assert_eq!(enc.algorithm(), CryptoAlgorithm::Aes256Gcm);

        let dir = TempDir::new("ha-key");
        let ha_key_file = write_file(&dir, "ha.key", "33".repeat(32).as_bytes());
        let mut separate = parsed.clone();
        separate.ha_key_file = Some(ha_key_file.clone());
        let ha_sep = prepare_ha_config_with_cipher(
            &separate,
            Some(&[0x5au8; 32]),
            CryptoAlgorithm::XChaCha20Poly1305,
        )
        .unwrap()
        .unwrap();
        let enc = ha_sep.encryption.as_ref().unwrap();
        assert!(enc.key_matches(&[0x33u8; 32]));
        assert!(!enc.key_matches(&[0x5au8; 32]));

        let mut conflict = separate.clone();
        conflict.ha_key_env = Some("AXION_HA_KEY".into());
        let err = prepare_ha_config(&conflict, None).unwrap_err();
        assert!(err.contains("only one"), "{err}");
        let mut bad_ha_key = separate.clone();
        bad_ha_key.ha_key_file = Some(write_file(&dir, "bad-ha.key", b"short"));
        let err = prepare_ha_config(&bad_ha_key, None).unwrap_err();
        assert!(err.contains("64 hex"), "{err}");
        let json_key = format!(
            r#"{{"addr":"127.0.0.1:0","data_key_file":"{}","ha_key_file":"{}","ha_role":"standby","ha_node_id":"b","ha_listen":"127.0.0.1:7000","ha_peers":["a=127.0.0.1:7001","b=127.0.0.1:7000"]}}"#,
            dir.path().join("data.key").display(),
            ha_key_file.display()
        );
        // data.key need not exist for prepare_ha_config; JSON must accept ha_key_file.
        let parsed_key_json = parse_config_json(&json_key).unwrap();
        assert_eq!(parsed_key_json.ha_key_file, Some(ha_key_file.clone()));

        // Non-loopback HA listener requires a token.
        let mut no_token = parsed.clone();
        no_token.ha_token = None;
        no_token.ha_listen = Some("0.0.0.0:7000".into());
        assert!(prepare_ha_config(&no_token, None)
            .unwrap_err()
            .contains("without ha_token"));

        // Promote flags only apply to primary role; force requires promote.
        let mut bad_role = parsed;
        bad_role.ha_role = Some("standby".into());
        bad_role.ha_promote = true;
        assert!(prepare_ha_config(&bad_role, None)
            .unwrap_err()
            .contains("require ha_role=primary"));

        let json = r#"{"ha_role":"primary","ha_node_id":"a","ha_listen":"127.0.0.1:7000","ha_peers":["a=127.0.0.1:7000","b=127.0.0.1:7001"],"ha_promote":true,"ha_force_promote":true,"ha_compact_after_entries":7,"ha_compact_after_bytes":4096}"#;
        let parsed_json = parse_config_json(json).unwrap();
        assert_eq!(parsed_json.ha_role.as_deref(), Some("primary"));
        assert!(parsed_json.ha_force_promote);
        let ha_json = prepare_ha_config(&parsed_json, None).unwrap().unwrap();
        assert!(matches!(
            ha_json.role,
            HaRole::Primary { promote: true, force_promote: true }
        ));
        assert_eq!(ha_json.compact_after_entries, 7);
        assert_eq!(ha_json.compact_after_bytes, 4096);

        // Auto-election/lease/read-staleness flags and JSON keys parse.
        let auto_args: Vec<String> = [
            "--addr", "127.0.0.1:0",
            "--ha-role", "standby",
            "--ha-node-id", "b",
            "--ha-listen", "127.0.0.1:7001",
            "--ha-peer", "a=127.0.0.1:7000",
            "--ha-peer", "b=127.0.0.1:7001",
            "--ha-peer", "c=127.0.0.1:7002",
            "--ha-auto-election",
            "--ha-election-timeout-ms", "900",
            "--ha-heartbeat-interval-ms", "100",
            "--ha-leader-lease-ms", "500",
            "--ha-read-max-staleness-ms", "250",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let parsed_auto = parse_serve_args(&auto_args).unwrap();
        assert!(parsed_auto.ha_auto_election);
        assert_eq!(parsed_auto.ha_election_timeout_ms, Some(900));
        assert_eq!(parsed_auto.ha_heartbeat_interval_ms, Some(100));
        assert_eq!(parsed_auto.ha_leader_lease_ms, Some(500));
        assert_eq!(parsed_auto.ha_read_max_staleness_ms, Some(250));
        let ha_auto = prepare_ha_config(&parsed_auto, None).unwrap().unwrap();
        assert!(ha_auto.auto_election);
        assert_eq!(ha_auto.election_timeout, Duration::from_millis(900));
        assert_eq!(ha_auto.heartbeat_interval, Duration::from_millis(100));
        assert_eq!(ha_auto.leader_lease, Duration::from_millis(500));
        assert_eq!(ha_auto.read_max_staleness, Some(Duration::from_millis(250)));

        let auto_json = r#"{"ha_role":"standby","ha_node_id":"b","ha_listen":"127.0.0.1:7001","ha_peers":["a=127.0.0.1:7000","b=127.0.0.1:7001","c=127.0.0.1:7002"],"ha_auto_election":true,"ha_election_timeout_ms":1200,"ha_heartbeat_interval_ms":100,"ha_leader_lease_ms":600,"ha_read_max_staleness_ms":300}"#;
        let parsed_auto_json = parse_config_json(auto_json).unwrap();
        let ha_auto_json = prepare_ha_config(&parsed_auto_json, None).unwrap().unwrap();
        assert!(ha_auto_json.auto_election);
        assert_eq!(ha_auto_json.election_timeout, Duration::from_millis(1200));
        assert_eq!(ha_auto_json.leader_lease, Duration::from_millis(600));
        assert_eq!(ha_auto_json.read_max_staleness, Some(Duration::from_millis(300)));

        // 2-node auto election is rejected (needs external arbiter/operator fence).
        let mut two_node_auto = parsed_auto.clone();
        two_node_auto.ha_peers.pop();
        let err = prepare_ha_config(&two_node_auto, None).unwrap_err();
        assert!(err.contains("3 voters"), "{err}");
        assert!(err.contains("arbiter") || err.contains("force-promote"), "{err}");

        // Unsafe lease/timeout relation is rejected.
        let mut bad_timeouts = parsed_auto.clone();
        bad_timeouts.ha_election_timeout_ms = Some(200);
        bad_timeouts.ha_leader_lease_ms = Some(500);
        let err = prepare_ha_config(&bad_timeouts, None).unwrap_err();
        assert!(err.contains("election_timeout_ms"), "{err}");

        // ha_role=auto implies auto_election.
        let mut alias = parsed_auto.clone();
        alias.ha_role = Some("auto".into());
        alias.ha_auto_election = false;
        let ha_alias = prepare_ha_config(&alias, None).unwrap().unwrap();
        assert!(ha_alias.auto_election);

        // HA TLS flags parse and build with valid PEM; partial/bad config fails closed.
        let dir = TempDir::new("ha-tls");
        let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let fixture = manifest.join("../axion-ha/tests/fixtures");
        let cert_bytes = fs::read(fixture.join("server_cert.pem")).unwrap();
        let key_bytes = fs::read(fixture.join("server_key.pem")).unwrap();
        let ca_bytes = fs::read(fixture.join("ca_cert.pem")).unwrap();
        let cert = write_file(&dir, "server_cert.pem", &cert_bytes);
        let key = write_file(&dir, "server_key.pem", &key_bytes);
        let ca = write_file(&dir, "ca_cert.pem", &ca_bytes);
        let mut tls_cfg = parsed_json.clone();
        tls_cfg.ha_tls_cert = Some(cert.clone());
        tls_cfg.ha_tls_key = Some(key.clone());
        tls_cfg.ha_tls_ca = Some(ca.clone());
        tls_cfg.ha_tls_require = false;
        let ha_tls = prepare_ha_config(&tls_cfg, None).unwrap().unwrap();
        assert!(ha_tls.tls_settings().enabled());
        assert!(ha_tls.tls_settings().build().unwrap().is_some());
        let mut missing_ca = tls_cfg.clone();
        missing_ca.ha_tls_ca = None;
        assert!(prepare_ha_config(&missing_ca, None)
            .unwrap_err()
            .contains("tls_ca"));
        let bad_pem = write_file(&dir, "bad.pem", b"not a pem");
        let mut bad_cfg = tls_cfg.clone();
        bad_cfg.ha_tls_cert = Some(bad_pem);
        assert!(prepare_ha_config(&bad_cfg, None)
            .unwrap_err()
            .contains("TLS"));
        let mut require_no_identity = tls_cfg;
        require_no_identity.ha_tls_require = true;
        assert!(prepare_ha_config(&require_no_identity, None)
            .unwrap_err()
            .contains("mTLS"));
    }

    #[test]
    fn table_engine_encrypted_env_roundtrips_smoke() {
        // Compile-time/runtime proof that the generic server env accepts EncryptedEnv.
        fn assert_env<E: Environment + Send + 'static>() where E::File: Send {}
        assert_env::<EncryptedEnv<OsEnv>>();
        assert_env::<OsEnv>();
        let _ = Value::Text("ok".into());
    }
    #[test]
    fn data_cipher_and_fips_mode_wiring_fails_closed() {
        let dir = TempDir::new("cipher-fips");
        let key_file = write_file(&dir, "data.key", "11".repeat(32).as_bytes());
        let mut cfg = cfg_with_dir(&dir);
        cfg.data_key_file = Some(key_file.clone());
        cfg.data_cipher = Some("aes-256-gcm".into());
        let prepared = prepare_serve(&cfg).unwrap();
        assert_eq!(prepared.data_algorithm, CryptoAlgorithm::Aes256Gcm);
        assert!(prepared.data_key.is_some());

        let mut bad = cfg.clone();
        bad.data_cipher = Some("rot13".into());
        assert!(prepare_serve(&bad)
            .unwrap_err()
            .contains("invalid data_cipher"));

        let mut fips = cfg.clone();
        fips.fips_mode = true;
        let err = prepare_serve(&fips).unwrap_err();
        assert!(err.contains("fips_mode"), "{err}");
        assert!(err.contains("not provider-attested"), "{err}");

        let json = format!(
            r#"{{"addr":"127.0.0.1:0","data_dir":{},"data_key_file":{},"data_cipher":"aes-256-gcm","fips_mode":true,"online_backup_repo":{},"online_backup_cipher":"aes-256-gcm","online_backup_kms_url":"http://127.0.0.1:1","online_backup_fips_mode":true,"online_backup_kms_attestation_provider":"p","online_backup_kms_attestation_module":"m","online_backup_kms_attestation_certificate":"c"}}"#,
            serde_json_string(dir.path().join("data").to_str().unwrap()),
            serde_json_string(key_file.to_str().unwrap()),
            serde_json_string(dir.path().join("repo").to_str().unwrap()),
        );
        let cfg_path = write_file(&dir, "cipher-fips.json", json.as_bytes());
        let parsed = parse_serve_args(&[
            "--config".to_string(),
            cfg_path.to_string_lossy().into_owned(),
        ])
        .unwrap();
        assert!(parsed.fips_mode);
        assert_eq!(parsed.data_cipher.as_deref(), Some("aes-256-gcm"));
        assert!(parsed.online_backup_fips_mode);
        assert_eq!(parsed.online_backup_cipher.as_deref(), Some("aes-256-gcm"));
        assert_eq!(
            parsed.online_backup_kms_url.as_deref(),
            Some("http://127.0.0.1:1")
        );

        let mut online = cfg.clone();
        online.fips_mode = false;
        online.online_backup_repo = Some(dir.path().join("repo"));
        online.online_backup_fips_mode = true;
        assert!(prepare_serve(&online)
            .unwrap_err()
            .contains("online_backup_fips_mode requires online_backup_kms_url"));
        online.online_backup_kms_url = Some("http://127.0.0.1:1".into());
        assert!(prepare_serve(&online)
            .unwrap_err()
            .contains("online_backup_cipher aes-256-gcm"));
        online.online_backup_cipher = Some("aes-256-gcm".into());
        assert!(prepare_serve(&online)
            .unwrap_err()
            .contains("online_backup_kms_attestation_provider/module/certificate"));
        online.online_backup_kms_attestation_provider = Some("provider".into());
        online.online_backup_kms_attestation_module = Some("module".into());
        online.online_backup_kms_attestation_certificate = Some("cert".into());
        let prepared = prepare_serve(&online).unwrap();
        assert!(prepared.pg_config.online_backup.is_some());

        let mut soft_fips = cfg.clone();
        soft_fips.online_backup_repo = Some(dir.path().join("repo-soft"));
        soft_fips.online_backup_fips_mode = true;
        assert!(prepare_serve(&soft_fips)
            .unwrap_err()
            .contains("online_backup_fips_mode requires online_backup_kms_url"));
    }

    #[test]
    fn audit_ring_and_pending_queue_config_defaults_validation_and_flags() {
        let cfg = parse_config_json("{}").unwrap();
        assert_eq!(cfg.audit_max_entries, Some(DEFAULT_AUDIT_MAX_ENTRIES as u64));
        assert_eq!(cfg.max_pending_queries, None);

        let cfg = parse_config_json(
            r#"{"audit_max_entries":512,"max_pending_queries":64}"#,
        )
        .unwrap();
        assert_eq!(cfg.audit_max_entries, Some(512));
        assert_eq!(cfg.max_pending_queries, Some(64));

        let args: Vec<String> = vec![
            "--audit-max-entries".into(),
            "256".into(),
            "--max-pending-queries".into(),
            "32".into(),
        ];
        let cfg = parse_serve_args(&args).unwrap();
        assert_eq!(cfg.audit_max_entries, Some(256));
        assert_eq!(cfg.max_pending_queries, Some(32));

        let dir = TempDir::new("backpressure_cfg");
        let mut good = cfg_with_dir(&dir);
        good.audit_max_entries = Some(512);
        good.max_pending_queries = Some(64);
        let prepared = prepare_serve(&good).unwrap();
        assert_eq!(prepared.pg_config.audit_max_entries, Some(512));
        assert_eq!(prepared.pg_config.max_pending_queries, Some(64));

        let mut bad_audit = good.clone();
        bad_audit.audit_max_entries = Some(0);
        assert!(prepare_serve(&bad_audit)
            .unwrap_err()
            .contains("audit_max_entries must be > 0"));
        let mut bad_queue = good.clone();
        bad_queue.max_pending_queries = Some(0);
        assert!(prepare_serve(&bad_queue)
            .unwrap_err()
            .contains("max_pending_queries must be > 0"));

        let mut reload = good.clone();
        reload.audit_max_entries = Some(1024);
        assert!(validate_reload_immutable(&good, &reload)
            .unwrap_err()
            .contains("audit_max_entries"));
        let mut reload = good.clone();
        reload.max_pending_queries = Some(128);
        assert!(validate_reload_immutable(&good, &reload)
            .unwrap_err()
            .contains("max_pending_queries"));

        for (json, needle) in [
            (r#"{"audit_max_entries":"5"}"#, "unsigned integer"),
            (r#"{"max_pending_queries":-1}"#, "unsigned integer"),
        ] {
            let err = parse_config_json(json).unwrap_err();
            assert!(err.contains(needle), "json={json} err={err}");
        }
    }


    #[test]
    fn secret_and_key_files_reject_group_or_world_accessible_permissions() {
        let dir = TempDir::new("secret_perms");
        let hex_key = "11".repeat(32);

        let data_key = write_file(&dir, "data.key", hex_key.as_bytes());
        let mut cfg = cfg_with_dir(&dir);
        cfg.data_key_file = Some(data_key.clone());
        assert!(prepare_serve(&cfg).is_ok());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&data_key, fs::Permissions::from_mode(0o644)).unwrap();
            let err = prepare_serve(&cfg).unwrap_err();
            assert!(err.contains("permissions") && err.contains("data.key"), "{err}");
            fs::set_permissions(&data_key, fs::Permissions::from_mode(0o600)).unwrap();
        }

        let jwt_secret = write_file(&dir, "jwt.secret", b"secret\n");
        let mut cfg = cfg_with_dir(&dir);
        cfg.jwt_hs256_secret_file = Some(jwt_secret.clone());
        assert!(prepare_serve(&cfg).is_ok());
        let jwks = write_file(
            &dir,
            "jwks.json",
            br#"{"keys":[{"kty":"oct","kid":"k1","k":"c2VjcmV0"}]}"#,
        );
        let mut cfg = cfg_with_dir(&dir);
        cfg.jwks_file = Some(jwks.clone());
        assert!(prepare_serve(&cfg).is_ok());
        let token_file = write_file(&dir, "token", b"admin-token\n");
        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_token_file = Some(token_file.clone());
        assert!(prepare_serve(&cfg).is_ok());
        let tokens_file = write_file(
            &dir,
            "tokens.json",
            br#"[{"token":"tok","scopes":["read"]}]"#,
        );
        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_tokens_file = Some(tokens_file.clone());
        assert!(prepare_serve(&cfg).is_ok());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for (path, expected) in [
                (&jwt_secret, "jwt_hs256_secret_file"),
                (&jwks, "jwks_file"),
                (&token_file, "admin_token_file"),
                (&tokens_file, "admin_tokens_file"),
            ] {
                fs::set_permissions(path, fs::Permissions::from_mode(0o640)).unwrap();
                let mut cfg = cfg_with_dir(&dir);
                match expected {
                    "jwt_hs256_secret_file" => cfg.jwt_hs256_secret_file = Some(path.clone()),
                    "jwks_file" => cfg.jwks_file = Some(path.clone()),
                    "admin_token_file" => cfg.admin_token_file = Some(path.clone()),
                    _ => cfg.admin_tokens_file = Some(path.clone()),
                }
                let err = prepare_serve(&cfg).unwrap_err();
                assert!(
                    err.contains("permissions") && err.contains(expected),
                    "{expected}: {err}"
                );
                fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
            }
        }

        let repo_dir = dir.path().join("repo");
        fs::create_dir_all(&repo_dir).unwrap();
        let backup_key = write_file(
            &dir,
            "backup.key",
            format!("active=k1\nk1={hex_key}\n").as_bytes(),
        );
        let mut cfg = cfg_with_dir(&dir);
        cfg.online_backup_repo = Some(repo_dir.clone());
        cfg.online_backup_key_file = Some(backup_key.clone());
        assert!(prepare_serve(&cfg).is_ok());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&backup_key, fs::Permissions::from_mode(0o604)).unwrap();
            let err = prepare_serve(&cfg).unwrap_err();
            assert!(err.contains("online_backup_key_file") && err.contains("permissions"), "{err}");
            fs::set_permissions(&backup_key, fs::Permissions::from_mode(0o600)).unwrap();
        }

        let cert = write_file(
            &dir,
            "server_cert.pem",
            include_bytes!("../../axion-cli/tests/fixtures/server_cert.pem"),
        );
        let key = write_file(
            &dir,
            "server_key.pem",
            include_bytes!("../../axion-cli/tests/fixtures/server_key.pem"),
        );
        let mut cfg = cfg_with_dir(&dir);
        cfg.tls_cert = Some(cert.clone());
        cfg.tls_key = Some(key.clone());
        assert!(prepare_serve(&cfg).is_ok());
        let mut cfg = cfg_with_dir(&dir);
        cfg.admin_addr = Some("127.0.0.1:9090".into());
        cfg.admin_tls_cert = Some(cert);
        cfg.admin_tls_key = Some(key.clone());
        assert!(prepare_serve(&cfg).is_ok());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&key, fs::Permissions::from_mode(0o644)).unwrap();
            let mut tls_cfg = cfg_with_dir(&dir);
            tls_cfg.tls_cert = Some(dir.path().join("server_cert.pem"));
            tls_cfg.tls_key = Some(key.clone());
            assert!(prepare_serve(&tls_cfg).unwrap_err().contains("tls_key"));
            let mut admin_cfg = cfg_with_dir(&dir);
            admin_cfg.admin_addr = Some("127.0.0.1:9090".into());
            admin_cfg.admin_tls_cert = Some(dir.path().join("server_cert.pem"));
            admin_cfg.admin_tls_key = Some(key.clone());
            assert!(prepare_serve(&admin_cfg).unwrap_err().contains("admin_tls_key"));
        }
    }

    #[test]
    fn auth_rate_limit_and_ldap_sasl_config_parse_validate_and_redact() {
        let mut cfg = parse_config_json(
            r#"{"auth_max_failures":5,"auth_failure_window_secs":120,"auth_lockout_secs":15,"ldap_url":"ldaps://ldap.example","ldap_base_dn":"dc=example","ldap_sasl":"plain"}"#,
        )
        .unwrap();
        assert_eq!(cfg.auth_max_failures, Some(5));
        assert_eq!(cfg.auth_failure_window_secs, Some(120));
        assert_eq!(cfg.auth_lockout_secs, Some(15));
        assert_eq!(cfg.ldap_sasl.as_deref(), Some("plain"));
        let debug = format!("{cfg:?}");
        assert!(!debug.contains("admin-token"), "{debug}");

        let args: Vec<String> = vec![
            "--auth-max-failures".into(),
            "7".into(),
            "--auth-failure-window-secs".into(),
            "90".into(),
            "--auth-lockout-secs".into(),
            "12".into(),
            "--ldap-url".into(),
            "ldaps://ldap.example".into(),
            "--ldap-base-dn".into(),
            "dc=example".into(),
            "--ldap-sasl".into(),
            "plain".into(),
        ];
        let parsed = parse_serve_args(&args).unwrap();
        assert_eq!(parsed.auth_max_failures, Some(7));
        assert_eq!(parsed.auth_failure_window_secs, Some(90));
        assert_eq!(parsed.auth_lockout_secs, Some(12));
        assert_eq!(parsed.ldap_sasl.as_deref(), Some("plain"));

        let dir = TempDir::new("sasl_cfg");
        cfg.data_dir = dir.path().join("data");
        assert_eq!(
            prepare_serve(&cfg).unwrap_err(),
            "LDAP TLS requires ldap_tls_ca_file or ldap_tls_system_roots (explicit CA file wins; system roots read SSL_CERT_FILE or /etc/ssl/certs/ca-certificates.crt)"
        );
        let mut plain = parse_config_json(
            r#"{"ldap_url":"ldap://ldap.example","ldap_base_dn":"dc=example","ldap_sasl":"plain"}"#,
        )
        .unwrap();
        plain.data_dir = dir.path().join("data");
        assert!(prepare_serve(&plain)
            .unwrap_err()
            .contains("requires ldap_tls_mode"));
        let mut ext = parse_config_json(
            r#"{"ldap_url":"ldaps://ldap.example","ldap_base_dn":"dc=example","ldap_sasl":"external"}"#,
        )
        .unwrap();
        ext.data_dir = dir.path().join("data");
        assert!(prepare_serve(&ext).unwrap_err().contains("not supported"));

        let mut bad_window = cfg_with_dir(&dir);
        bad_window.auth_failure_window_secs = Some(0);
        assert!(prepare_serve(&bad_window).unwrap_err().contains("auth_failure_window_secs"));
        let mut bad_lockout = cfg_with_dir(&dir);
        bad_lockout.auth_lockout_secs = Some(0);
        assert!(prepare_serve(&bad_lockout).unwrap_err().contains("auth_lockout_secs"));

        // Debug redaction of inline secrets and token specs.
        cfg.admin_token = Some("inline-admin-secret".into());
        cfg.jwt_hs256_secret = Some("inline-jwt-secret".into());
        cfg.users = vec!["u:admin:inline-user-pw".into()];
        cfg.admin_tokens.push(ServeAdminTokenSpec {
            token: Some("inline-scoped-secret".into()),
            token_env: None,
            token_file: None,
            scopes: vec!["read".into()],
            label: None,
        });
        let debug = format!("{cfg:?}");
        for secret in ["inline-admin-secret", "inline-jwt-secret", "inline-user-pw", "inline-scoped-secret"] {
            assert!(!debug.contains(secret), "Debug leaked {secret}: {debug}");
        }
        let spec_debug = format!("{:?}", cfg.admin_tokens[0]);
        assert!(!spec_debug.contains("inline-scoped-secret"), "{spec_debug}");
    }

    #[test]
    fn sync_mtls_rate_limit_config_reload_and_redaction() {
        let cfg = parse_config_json(
            r#"{"sync_addr":"127.0.0.1:0","sync_tls_cert":"/tmp/c.pem","sync_tls_key":"/tmp/k.pem","sync_tls_ca":"/tmp/ca.pem","sync_tls_require":true,"sync_auth_max_failures":3,"sync_auth_failure_window_secs":120,"sync_auth_lockout_secs":45}"#,
        )
        .unwrap();
        assert_eq!(cfg.sync_tls_ca, Some(PathBuf::from("/tmp/ca.pem")));
        assert!(cfg.sync_tls_require);
        assert_eq!(cfg.sync_auth_max_failures, Some(3));
        assert_eq!(cfg.sync_auth_failure_window_secs, Some(120));
        assert_eq!(cfg.sync_auth_lockout_secs, Some(45));

        let args: Vec<String> = vec![
            "--sync-addr".into(),
            "127.0.0.1:0".into(),
            "--sync-tls-cert".into(),
            "/tmp/c.pem".into(),
            "--sync-tls-key".into(),
            "/tmp/k.pem".into(),
            "--sync-tls-ca".into(),
            "/tmp/ca.pem".into(),
            "--sync-tls-require".into(),
            "--sync-auth-max-failures".into(),
            "4".into(),
            "--sync-auth-failure-window-secs".into(),
            "90".into(),
            "--sync-auth-lockout-secs".into(),
            "20".into(),
        ];
        let parsed = parse_serve_args(&args).unwrap();
        assert_eq!(parsed.sync_tls_ca, Some(PathBuf::from("/tmp/ca.pem")));
        assert!(parsed.sync_tls_require);
        assert_eq!(parsed.sync_auth_max_failures, Some(4));

        let dir = TempDir::new("sync_mtls_cfg");
        let cert = write_file(
            &dir,
            "sync_cert.pem",
            include_bytes!("../../axion-ha/tests/fixtures/server_cert.pem"),
        );
        let key = write_file(
            &dir,
            "sync_key.pem",
            include_bytes!("../../axion-ha/tests/fixtures/server_key.pem"),
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).unwrap();
        }
        let ca = write_file(
            &dir,
            "sync_ca.pem",
            include_bytes!("../../axion-ha/tests/fixtures/ca_cert.pem"),
        );
        let mut cfg = cfg_with_dir(&dir);
        cfg.addr = "127.0.0.1:0".into();
        cfg.profile = Some("server,sync".into());
        cfg.sync_addr = Some("127.0.0.1:0".into());
        cfg.sync_token = Some("sync-secret-token".into());
        cfg.sync_tls_cert = Some(cert.clone());
        cfg.sync_tls_key = Some(key.clone());
        cfg.sync_tls_ca = Some(ca.clone());
        cfg.sync_tls_require = true;
        cfg.sync_auth_max_failures = Some(3);
        cfg.sync_auth_failure_window_secs = Some(60);
        cfg.sync_auth_lockout_secs = Some(30);
        let prepared = prepare_serve(&cfg).expect("prepare sync mTLS");
        let sync = prepared.sync.as_ref().expect("sync prepared");
        assert!(sync.config.tls.is_some());
        assert_eq!(sync.config.auth_max_failures, 3);
        assert_eq!(sync.config.auth_failure_window_secs, 60);
        assert_eq!(sync.config.auth_lockout_secs, 30);
        assert_eq!(sync.config.auth_token.as_deref(), Some("sync-secret-token"));
        let debug = format!("{cfg:?}");
        assert!(!debug.contains("sync-secret-token"), "{debug}");
        assert!(!format!("{sync:?}").contains("sync-secret-token"));

        let mut bad = cfg.clone();
        bad.sync_tls_ca = None;
        let err = prepare_serve(&bad).unwrap_err();
        assert!(err.contains("sync_tls_require requires sync_tls_ca"), "{err}");
        let mut bad = cfg.clone();
        bad.sync_tls_require = false;
        bad.sync_tls_cert = None;
        let err = prepare_serve(&bad).unwrap_err();
        assert!(err.contains("sync_tls_ca/sync_tls_require"), "{err}");
        let mut bad = cfg.clone();
        bad.sync_auth_failure_window_secs = Some(0);
        let err = prepare_serve(&bad).unwrap_err();
        assert!(err.contains("sync_auth_failure_window_secs"), "{err}");

        // Reload accepts sync TLS path/config changes (SIGHUP hot reload) and rejects limiter changes.
        let mut reload = cfg.clone();
        reload.sync_tls_ca = Some(ca.clone());
        reload.sync_tls_require = true;
        reload.sync_tls_cert = Some(cert.clone());
        assert!(validate_reload_immutable(&cfg, &reload).is_ok());
        let mut reject = cfg.clone();
        reject.sync_auth_max_failures = Some(9);
        let err = validate_reload_immutable(&cfg, &reject).unwrap_err();
        assert!(err.contains("sync_auth_max_failures"), "{err}");

        let config_path = dir.path().join("serve.json");
        fs::write(
            &config_path,
            format!(
                r#"{{"addr":"127.0.0.1:0","data_dir":{},"profile":"server,sync","sync_addr":"127.0.0.1:0","sync_token":"sync-secret-token","sync_tls_cert":{},"sync_tls_key":{},"sync_tls_ca":{},"sync_tls_require":true,"sync_auth_max_failures":3,"maintenance_interval_ms":0}}"#,
                serde_json_string_for_test(cfg.data_dir.to_str().unwrap()),
                serde_json_string_for_test(cert.to_str().unwrap()),
                serde_json_string_for_test(key.to_str().unwrap()),
                serde_json_string_for_test(ca.to_str().unwrap()),
            ),
        )
        .unwrap();
        let startup = parse_serve_args(&[
            "--config".to_string(),
            config_path.to_string_lossy().into_owned(),
        ])
        .unwrap();
        let prepared = prepare_serve(&startup).unwrap();
        let reloaded = reload_serve_config(&startup, prepared.data_key).unwrap();
        assert!(reloaded.sync.as_ref().unwrap().config.tls.is_some());
        // Invalid cert on reload fails closed (caller keeps previous TLS).
        fs::write(&cert, b"not a pem").unwrap();
        assert!(reload_serve_config(&startup, prepared.data_key).is_err());
    }

    fn serde_json_string_for_test(raw: &str) -> String {
        let mut out = String::from("\"");
        for ch in raw.chars() {
            match ch {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                c => out.push(c),
            }
        }
        out.push('"');
        out
    }

    #[test]
    fn sharded_cluster_config_prepare_flags_and_fail_closed_rules() {
        let dir = TempDir::new("sharded_cfg");
        let shard_a = dir.path().join("shard-a");
        let shard_b = dir.path().join("shard-b");
        let coord = dir.path().join("coord");
        let args: Vec<String> = vec![
            "--profile".into(),
            "cluster".into(),
            "--cluster-http-addr".into(),
            "127.0.0.1:0".into(),
            "--cluster-data-dir".into(),
            dir.path().join("cluster-base").to_string_lossy().into_owned(),
            "--cluster-shard-dir".into(),
            shard_a.to_string_lossy().into_owned(),
            "--cluster-shard-dir".into(),
            shard_b.to_string_lossy().into_owned(),
            "--cluster-coordinator-dir".into(),
            coord.to_string_lossy().into_owned(),
            "--sql-http-token".into(),
            "cluster-secret".into(),
            "--sql-http-read-only".into(),
            "--sql-http-max-result-rows".into(),
            "17".into(),
        ];
        let mut cfg = parse_serve_args(&args).unwrap();
        cfg.addr = "127.0.0.1:0".into();
        cfg.data_dir = dir.path().join("data");
        let prepared = prepare_serve(&cfg).expect("prepare sharded cluster profile");
        assert!(prepared.ha.is_none(), "sharded mode must not require/start HA");
        let cluster = prepared.cluster.as_ref().expect("cluster prepared");
        assert_eq!(cluster.http_addr.as_deref(), Some("127.0.0.1:0"));
        assert_eq!(cluster.shard_dirs, vec![shard_a.clone(), shard_b.clone()]);
        assert_eq!(cluster.coordinator_dirs, vec![coord.clone()]);
        assert_eq!(cluster.sql_http.auth_token.as_deref(), Some("cluster-secret"));
        assert!(cluster.sql_http.read_only);
        assert_eq!(cluster.sql_http.max_result_rows, 17);
        let debug = format!("{prepared:?}");
        assert!(!debug.contains("cluster-secret"), "{debug}");

        // Generated shard dirs + default coordinator dir + regular profile cluster
        // (no HA config) is still a sharded deployment, not an HA one.
        let mut generated = cfg_with_dir(&dir);
        generated.addr = "127.0.0.1:0".into();
        generated.profile = Some("cluster".into());
        generated.cluster_http_addr = Some("127.0.0.1:0".into());
        generated.cluster_shard_count = Some(3);
        let prepared = prepare_serve(&generated).unwrap();
        let cluster = prepared.cluster.unwrap();
        assert_eq!(cluster.shard_dirs.len(), 3);
        assert_eq!(cluster.shard_dirs[0], generated.data_dir.join("cluster/shard-0"));
        assert_eq!(cluster.shard_dirs[2], generated.data_dir.join("cluster/shard-2"));
        assert_eq!(
            cluster.coordinator_dirs,
            vec![generated.data_dir.join("cluster/coordinator")]
        );

        // Non-loopback requires token; token permits it.
        let mut remote = generated.clone();
        remote.cluster_http_addr = Some("0.0.0.0:8789".into());
        let err = prepare_serve(&remote).unwrap_err();
        assert!(err.contains("non-loopback cluster_http_addr"), "{err}");
        remote.sql_http_token = Some("token".into());
        assert!(prepare_serve(&remote).is_ok());

        // TLS also satisfies the non-loopback requirement for sharded SQL HTTP.
        let fixtures = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../axion-pgwire/tests/fixtures");
        let tls_cert = write_file(
            &dir,
            "cluster_server_cert.pem",
            include_bytes!("../../axion-pgwire/tests/fixtures/server_cert.pem"),
        );
        let tls_key = write_file(
            &dir,
            "cluster_server_key.pem",
            include_bytes!("../../axion-pgwire/tests/fixtures/server_key.pem"),
        );
        let mut tls_remote = generated.clone();
        tls_remote.cluster_http_addr = Some("0.0.0.0:8789".into());
        tls_remote.tls_cert = Some(tls_cert);
        tls_remote.tls_key = Some(tls_key);
        let prepared = prepare_serve(&tls_remote).expect("remote sharded TLS");
        assert!(prepared.cluster.unwrap().sql_http.tls_enabled());

        // cluster_tls_ca requires the cluster TLS cert/key; with them it enables
        // TLS on the control plane and replica transports via the same identity.
        let mut ca_without_tls = generated.clone();
        ca_without_tls.cluster_tls_ca = Some(fixtures.join("ca_cert.pem"));
        let err = prepare_serve(&ca_without_tls).unwrap_err();
        assert!(err.contains("cluster_tls_ca requires tls_cert and tls_key"), "{err}");
        let mut tls_control = tls_remote.clone();
        tls_control.cluster_tls_ca = Some(fixtures.join("ca_cert.pem"));
        tls_control.cluster_control_addr = Some("127.0.0.1:0".into());
        tls_control.cluster_node_id = Some(1);
        let prepared = prepare_serve(&tls_control).expect("sharded TLS control plane");
        let cluster = prepared.cluster.unwrap();
        assert!(cluster.cluster_tls_client.is_some());
        let control = cluster.control.expect("control config");
        assert!(control.tls_server.is_some());
        assert!(control.tls_client.is_some());

        let cases: Vec<Box<dyn Fn(&mut ServeConfig)>> = vec![
            Box::new(|c| c.profile = Some("server".into())),
            Box::new(|c| c.cluster_shard_dirs = vec![shard_a.clone(), shard_b.clone()]),
            Box::new(|c| c.cluster_shard_count = Some(0)),
            Box::new(|c| c.cluster_shard_count = None),
            Box::new(|c| c.cluster_http_addr = None),
            Box::new(|c| c.ha_role = Some("primary".into())),
            Box::new(|c| {
                c.cluster_shard_dirs = vec![shard_a.clone(), shard_b.clone()];
                c.cluster_shard_count = Some(1);
            }),
            Box::new(|c| c.sql_http_addr = Some("127.0.0.1:0".into())),
            Box::new(|c| c.admin_addr = Some("127.0.0.1:9090".into())),
            Box::new(|c| c.sync_addr = Some("127.0.0.1:8788".into())),
            Box::new(|c| c.data_key_file = Some(dir.path().join("data.key"))),
            Box::new(|c| c.online_backup_repo = Some(dir.path().join("backups"))),
            Box::new(|c| c.users = vec!["alice:admin:pw".into()]),
        ];
        let expected = [
            "require the `cluster` capability",
            "must match cluster_shard_dirs length",
            "must be > 0",
            "requires cluster_shard_count or cluster_shard_dirs",
            "cluster_http_addr is required",
            "cannot be combined with HA configuration",
            "must match cluster_shard_dirs length",
            "sql_http_addr (single-engine SQL HTTP) is not supported",
            "does not support admin_addr or sync_addr",
            "does not support admin_addr or sync_addr",
            "does not support encrypted data directories",
            "does not support online_backup_repo",
            "only supports the sharded SQL HTTP frontend",
        ];
        for (mutate, needle) in cases.into_iter().zip(expected) {
            let mut bad = generated.clone();
            mutate(&mut bad);
            let err = prepare_serve(&bad).unwrap_err();
            assert!(err.contains(needle), "needle={needle} err={err}");
        }
    }

    #[test]
    fn analytics_serve_config_validates_profile_loopback_and_strict_keys() {
        let dir = TempDir::new("analytics_cfg");
        let mut cfg = cfg_with_dir(&dir);
        cfg.addr = "127.0.0.1:0".into();
        cfg.analytics_addr = Some("127.0.0.1:0".into());
        // Default server profile does not enable analytics.
        let err = prepare_serve(&cfg).unwrap_err();
        assert!(err.contains("analytics") && err.contains("capability"), "{err}");

        cfg.profile = Some("server,analytics".into());
        let prepared = prepare_serve(&cfg).expect("prepare analytics listener");
        let analytics = prepared.analytics.as_ref().expect("analytics prepared");
        assert_eq!(analytics.addr, "127.0.0.1:0");
        assert!(analytics.config.auth_token.is_none());
        assert!(!format!("{prepared:?}").contains("analytics-secret"));

        let mut remote = cfg.clone();
        remote.analytics_addr = Some("0.0.0.0:0".into());
        let err = prepare_serve(&remote).unwrap_err();
        assert!(err.contains("non-loopback analytics_addr"), "{err}");
        remote.analytics_token = Some("analytics-secret".into());
        let prepared = prepare_serve(&remote).expect("remote analytics with token");
        assert_eq!(
            prepared.analytics.unwrap().config.auth_token.as_deref(),
            Some("analytics-secret")
        );
        assert!(!format!("{remote:?}").contains("analytics-secret"));

        let mut no_addr = cfg_with_dir(&dir);
        no_addr.profile = Some("server,analytics".into());
        no_addr.analytics_token = Some("tok".into());
        let err = prepare_serve(&no_addr).unwrap_err();
        assert!(err.contains("analytics_addr is required"), "{err}");

        let mut bad_empty = cfg_with_dir(&dir);
        bad_empty.profile = Some("server,analytics".into());
        bad_empty.analytics_addr = Some("127.0.0.1:0".into());
        bad_empty.analytics_token = Some(String::new());
        assert!(prepare_serve(&bad_empty)
            .unwrap_err()
            .contains("analytics_token must not be empty"));

        let parsed = parse_config_json(
            r#"{"profile":"server,analytics","analytics_addr":"127.0.0.1:8089","analytics_token":"abc"}"#,
        )
        .unwrap();
        assert_eq!(parsed.analytics_addr.as_deref(), Some("127.0.0.1:8089"));
        assert_eq!(parsed.analytics_token.as_deref(), Some("abc"));
        let args: Vec<String> = vec![
            "--analytics-addr".into(),
            "127.0.0.1:8089".into(),
            "--analytics-token-file".into(),
            "/tmp/token".into(),
        ];
        let cli = parse_serve_args(&args).unwrap();
        assert_eq!(cli.analytics_addr.as_deref(), Some("127.0.0.1:8089"));
        assert_eq!(cli.analytics_token_file.as_deref(), Some(Path::new("/tmp/token")));

        // Token sources are mutually exclusive.
        let mut both = cfg_with_dir(&dir);
        both.analytics_addr = Some("127.0.0.1:0".into());
        both.analytics_token = Some("a".into());
        both.analytics_token_env = Some("TOKEN_ENV".into());
        both.profile = Some("server,analytics".into());
        assert!(prepare_serve(&both)
            .unwrap_err()
            .contains("specify only one of analytics_token"));
    }

    #[test]
    fn tls_cert_wires_into_sql_http_and_analytics_and_allows_remote_tls() {
        let dir = TempDir::new("tls_frontends");
        let cert = write_file(
            &dir,
            "server_cert.pem",
            include_bytes!("../../axion-pgwire/tests/fixtures/server_cert.pem"),
        );
        let key = write_file(
            &dir,
            "server_key.pem",
            include_bytes!("../../axion-pgwire/tests/fixtures/server_key.pem"),
        );

        let mut cfg = cfg_with_dir(&dir);
        cfg.addr = "127.0.0.1:0".into();
        cfg.profile = Some("server,analytics".into());
        cfg.sql_http_addr = Some("127.0.0.1:0".into());
        cfg.analytics_addr = Some("127.0.0.1:0".into());
        cfg.tls_cert = Some(cert.clone());
        cfg.tls_key = Some(key.clone());
        let prepared = prepare_serve(&cfg).expect("prepare TLS frontends");
        assert!(prepared.sql_http.as_ref().expect("sql http").config.tls_enabled());
        assert!(prepared.analytics.as_ref().expect("analytics").config.tls_enabled());

        // TLS satisfies the non-loopback requirement for these plaintext-capable listeners.
        let mut remote = cfg.clone();
        remote.sql_http_addr = Some("0.0.0.0:8088".into());
        remote.analytics_addr = Some("0.0.0.0:8089".into());
        let prepared = prepare_serve(&remote).expect("prepare remote TLS frontends");
        assert!(prepared.sql_http.as_ref().unwrap().config.tls_enabled());
        assert!(prepared.analytics.as_ref().unwrap().config.tls_enabled());
    }

}
