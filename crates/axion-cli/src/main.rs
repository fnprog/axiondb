mod advisor;
mod graph;
mod lock;
mod rekey;
mod search;
mod serve;
#[cfg(feature = "lakehouse")]
mod lakehouse;

use std::path::{Path, PathBuf};
use std::process;
use std::sync::Arc;
use std::time::Instant;

use axion_backup::{
    backup_table_engine, list_backups, list_backups_with_provider, prune_backups,
    prune_backups_with_provider, restore_backup, rewrap_repository_with_options, verify_backup,
    verify_backup_with_provider, BackupOptions, RestoreOptions, RewrapOptions,
};
use axion_crypto::{
    CryptoAlgorithm, EncryptedEnv, EnvKeyProvider, FileKeyProvider, FipsAttestation, FipsPolicy,
    HttpKmsProvider, KeyProvider,
};
use axion::compiler::compile_schema;
use axion::manifest::AxionManifest;
use axion::{Axion, CapabilityId, Profile};
use axion_consensus::run_cluster_simulation;
use axion_hal::{Environment, OsEnv};
use axion_schema::TableEngine;
use axion_storage::{
    repair_store, verify_store, RepairOptions, RowStore, StorageEngine, WriteBatch,
};
use axion_wal::run_wal_crash_simulation;

use crate::lock::{DataDirLock, LOCK_FILE_NAME};

pub(crate) fn print_usage() {
    eprintln!(
        "AxionDB CLI (Phase 3 Columnar, Codegen, Schema, PGWire & Replication)\n\
         \n\
         USAGE:\n\
         \taxion sim [--seed <u64>] [--cycles <usize>]\n\
         \taxion cluster-sim [--nodes <usize>] [--ticks <u64>] [--seed <u64>]\n\
         \taxion cluster status --addr <host:port> [--addr ...] [--token <token>|--token-file <path>|--token-env <var>] [--tls-ca <pem>] [--tls-server-name <name>] [--timeout-ms <ms>] [--json]\n\
         \taxion bench [--ops <usize>] [--batch-size <usize>]\n\
         \taxion serve [--config <path>] [options]\n\
         \taxion verify [--data-dir <path>] [--prefix <name>] [--repair] [--salvage]\n\
         \t              [--data-key-file <path> | --data-key-env <var>]\n\
         \taxion compile <schema.axion> [--out <file.rs>] [--manifest-out <file>] [--manifest-stdout] [--profile <list>]\n\
         \taxion manifest validate <manifest> [--profile <list>]\n\
         \taxion schema apply --data-dir <dir> --manifest <file> [--profile <list>]\n\
         	axion manifest migrate <manifest> [--out <file>] [--json]\n\
         	axion advisor plan|apply|status|step|cancel [options]\n\
         	axion graph query|exec --data-dir <dir> --sql <sql> [--profile <list>]\n\
         \taxion graph plan --sql <sql>\n\
         \taxion backup create --data-dir <dir> --repo <dir> [--prefix <p>] [--incremental]\n\
         \t              [--key <hex64> | --key-file <path> | --key-env <var>]\n\
         \t              [--data-key-file <path> | --data-key-env <var>]\n\
         \taxion backup list|verify|prune --repo <dir> [--backup-id <id>] [--keep <n>] [--key <hex64>]\n\
         \taxion backup rewrap --repo <dir> [--old-key <hex64> | --old-key-file <path> | --old-key-env <var>]\n\
         \t                    (--new-key <hex64> | --new-key-file <path> | --new-key-env <var>)\n\
         \taxion restore --repo <dir> --data-dir <dir> [--prefix <p>] [--backup-id <id>] [--target-lsn <lsn>]\n\
         \t              [--key <hex64> | --key-file <path> | --key-env <var>] [--force]\n\
         \t              [--data-key-file <path> | --data-key-env <var>]\n\
         \taxion rekey --data-dir <src> --out <new-dir>\n\
         \t              (--old-data-key-file <path> | --old-data-key-env <var>)\n\
         \t              (--new-data-key-file <path> | --new-data-key-env <var>)\n\
         \t              [--prefix <name>] [--data-cipher <alg>] [--force]\n\
         \taxion search <init|upsert|delete|query|show|list> [options]\n\
         \taxion lakehouse export-parquet|import-parquet|import-table-parquet|query [options]\n\
         \n\
         \t--prefix <p>         TableEngine/LSM storage prefix (default: axion)\n\
         \t--key <hex64>        32-byte raw AEAD key as 64 hex characters for encrypted backups\n\
         \t--cipher <alg>       Cipher for new backup objects: xchacha20-poly1305 (default) or aes-256-gcm\n\
         \t--data-cipher <alg>  Cipher for new encrypted data-dir files: xchacha20-poly1305 (default) or aes-256-gcm\n\
         \t--fips-mode          Strict FIPS mode (requires --cipher aes-256-gcm, --kms-url, and --kms-attestation-*)\n\
         \t--kms-url <url>      External HTTP KMS provider (http://127.0.0.1:port; use local TLS proxy for remote)\n\
         \t--kms-timeout-ms <ms> KMS socket timeout (default 5000)\n\
         \t--kms-token-env <var> Environment variable holding a KMS bearer token\n\
         \t--kms-attestation-provider <id> --kms-attestation-module <id> --kms-attestation-certificate <id>\n\
         \t                     Operator-declared FIPS 140 attestation for the external KMS/HSM provider\n\
         \t--key-file <path>    Key-ring file (active=<id> plus <id>=<64-hex> lines) for envelope backups\n\
         \t--key-env <var>      Environment variable holding a key ring (semicolon or newline separated)\n\
         \t--data-key-file <path>  64-hex data key file for an encrypted data dir (cipher via --data-cipher)\n\
         \t--data-key-env <var>    Environment variable holding the 64-hex data key for an encrypted data dir\n\
         \t--old-data-key-file <path>  64-hex old data key file for offline rekey of an encrypted data dir\n\
         \t--old-data-key-env <var>    Environment variable holding the old 64-hex data key for offline rekey\n\
         \t--new-data-key-file <path>  64-hex new data key file for offline rekey of an encrypted data dir\n\
         \t--new-data-key-env <var>    Environment variable holding the new 64-hex data key for offline rekey\n\
         \t--old-ha-key-file <path> / --old-ha-key-env <var>  Optional old HA at-rest key for .axion-ha-* files (defaults to old data key)\n\
         \t--new-ha-key-file <path> / --new-ha-key-env <var>  Optional new HA at-rest key for .axion-ha-* files (defaults to new data key)\n\
         \t                     Rekey also migrates an encrypted <data_dir>/sync subtree (authority/search + marker), verifies it with the new key, and rejects unmarked/plaintext or mismatched-key sync trees.\n\
         \t--force              With restore, allow a non-empty target (only target-prefix files are cleaned); with rekey, clean only files recorded by a prior marked rekey run\n\
         \t--backup-id <id>     Explicit backup id to restore/verify\n\
         \t--target-lsn <lsn>   Point-in-time WAL LSN for restore\n\
         \t--keep <n>           Retention count for backup prune (must be >= 1)\n\
         \n\
         OPTIONS (sim):\n\
         \t--seed <u64>         Deterministic PRNG seed (default: 42)\n\
         \t--cycles <usize>     Number of simulated operations (default: 100000)\n\
         \n\
         OPTIONS (cluster-sim):\n\
         \t--nodes <usize>      Number of Raft nodes in cluster (default: 5)\n\
         \t--ticks <u64>        Number of virtual simulation ticks (default: 5000)\n\
         \t--seed <u64>         Deterministic PRNG seed (default: 42)\n\
         \n\
         OPTIONS (bench):\n\
         \t--ops <usize>        Number of buffered/get operations (default: 2000)\n\
         \t--batch-size <usize> Keys per synced WriteBatch (default: 10)\n\
         \n\
         OPTIONS (serve):\n\
         \t--config <path>      Strict JSON config file (unknown keys/wrong types rejected); CLI flags override it\n\
         \t--profile <list>     Capability profile, comma/space separated (default: server; e.g. server,search,ha,cluster,analytics); uncompiled capabilities fail closed; ha/cluster profiles require complete HA config unless sharded cluster options are configured\n\
         \t--addr <host:port>   TCP listen address (default: 127.0.0.1:5432)\n\
         \t--data-dir <path>    Storage directory (default: ./axion_data)\n\
         \t--sql-http-addr <host:port>  Optional SQL HTTP listener over the same engine (requires the compiled server/sql-http profile)\n\
         \t--sql-http-token <token> | --sql-http-token-file <path> | --sql-http-token-env <var>  SQL HTTP bearer/X-API-Key auth (required for non-loopback sql_http_addr)\n\
         \t--sql-http-read-only  Restrict SQL HTTP to read-only statements\n\
         \t--sql-http-max-request-bytes <n> --sql-http-max-sql-bytes <n> --sql-http-max-result-rows <n>\n\
         	--sql-http-max-response-bytes <n> --sql-http-max-statements <n>  SQL HTTP request/result limits (> 0; also apply to sharded cluster HTTP)
\
         	--analytics-addr <host:port> Optional read-only analytics HTTP listener (JSON + Arrow IPC; requires profile analytics; non-loopback requires analytics token)
\
         	--analytics-token <token> | --analytics-token-file <path> | --analytics-token-env <var>  Analytics HTTP bearer/X-API-Key auth (required for non-loopback analytics_addr)
\
         	--cluster-http-addr <host:port>  Sharded SQL HTTP listener (requires profile cluster; reuses sql_http_token*/sql_http_read_only/sql_http_max_*)
\
         	--cluster-shard-count <n>        Number of disk shards under cluster_data_dir (dirs shard-0..; > 0)
\
         	--cluster-data-dir <path>        Base dir for cluster shards and coordinator (default: <data-dir>/cluster)
\
         	--cluster-shard-dir <path>       Explicit shard data dir (repeatable; overrides generated shard dirs)
\
         	--cluster-coordinator-dir <path> Mirrored coordinator journal dir (repeatable; majority quorum; default <cluster-data-dir>/coordinator)
             --cluster-pg-addr <host:port>   Sharded PGWire listener (requires profile cluster; reuses users/tls/require_auth/QoS/limits; PG-only or alongside cluster-http-addr)\n\
             --cluster-control-addr <host:port> Networked Raft control-plane listener (peer+client TCP; requires --cluster-node-id; non-loopback requires --cluster-token)\n\
             --cluster-node-id <n>          Stable control-plane node id (> 0; required with --cluster-control-addr)\n\
             --cluster-peer <id=addr>        Control-plane peer mapping (repeatable; self may be omitted)\n\
             --cluster-token <token>|--cluster-token-file <path>|--cluster-token-env <var>  Control-plane shared bearer token\n\
             --cluster-control-data-dir <path> Control-plane Raft state dir (default <cluster-data-dir>/control-<node_id>)\n\
             --cluster-shard-replica <shard=addr> Synchronous shard replica endpoint (repeatable; non-loopback requires --cluster-replica-token)\n\
             --cluster-replica-token <token>|--cluster-replica-token-file <path>|--cluster-replica-token-env <var>  Shard replication token\n\
             --cluster-tls-ca <pem>          CA bundle verifying peer certs for TLS-enabled control-plane/shard-replica transports (uses tls_cert/tls_key as cluster identity; defaults to system roots)\n\
\
         \t--sync-addr <host:port>  Optional local-first sync HTTP/WS/SSE authority listener (requires profile sync; non-loopback requires sync token or sync TLS unless --allow-insecure)\n\
         \t--sync-data-dir <path>   Sync authority RowStore directory (default: <data-dir>/sync; encrypted when data_key_* is set; mirrored into SQL tables for backup/HA)\n\
         \t--sync-static-root <path> Static example file root for the sync server (default: sync_data_dir)\n\
         \t--sync-token <token>      Bearer token for sync endpoints (or --sync-token-file / --sync-token-env; GET /health stays public)\n\
         \t--sync-tls-cert <pem>     Sync listener TLS certificate chain (with --sync-tls-key; TLS-only, no plaintext fallback)\n\
         \t--sync-tls-key <pem>      Sync listener TLS private key (0600 or stricter)\n\
         	--sync-addr <host:port>  Optional local-first sync HTTP/WS/SSE authority listener (requires profile sync; non-loopback requires sync token or sync TLS unless --allow-insecure)\n\
         	--sync-data-dir <path>   Sync authority RowStore directory (default: <data-dir>/sync; encrypted when data_key_* is set; mirrored into SQL tables for backup/HA)\n\
         	--sync-static-root <path> Static example file root for the sync server (default: sync_data_dir)\n\
         	--sync-token <token>      Bearer token for sync endpoints (or --sync-token-file / --sync-token-env; GET /health stays public)\n\
         	--sync-tls-cert <pem>     Sync listener TLS certificate chain (with --sync-tls-key; TLS-only, no plaintext fallback)\n\
         	--sync-tls-key <pem>      Sync listener TLS private key (0600 or stricter)\n\
         	--sync-tls-ca <pem>       Sync mTLS client CA certificate (with --sync-tls-require for mandatory client certs)\n\
         	--sync-tls-require        Require verified sync client certificates (mTLS; requires --sync-tls-ca)\n\
         	--sync-auth-max-failures <n> --sync-auth-failure-window-secs <n> --sync-auth-lockout-secs <n>  Sync bearer-auth failure lockout (defaults 10/300/30; max-failures 0 disables)\n\
                 --profile json key: `profile`; SQL HTTP json keys mirror the flags (`sql_http_addr`, `sql_http_token*`, `sql_http_read_only`, `sql_http_max_*`); analytics json keys: `analytics_addr`, `analytics_token`, `analytics_token_file`, `analytics_token_env`; sync json keys: `sync_addr`, `sync_data_dir`, `sync_static_root`, `sync_token*`, `sync_tls_cert`, `sync_tls_key`, `sync_tls_ca`, `sync_tls_require`, `sync_auth_max_failures`, `sync_auth_failure_window_secs`, `sync_auth_lockout_secs`; cluster json keys: `cluster_http_addr`, `cluster_pg_addr`, `cluster_shard_count`, `cluster_shard_dirs`, `cluster_data_dir`, `cluster_coordinator_dirs`, `cluster_control_addr`, `cluster_node_id`, `cluster_peers`, `cluster_token*`, `cluster_control_data_dir`, `cluster_shard_replicas`, `cluster_replica_token*`, `cluster_tls_ca`.\n\
                 Profiles validate compiled capabilities only: this binary includes embedded, sql-http, server, search, sync, ha, cluster, analytics, graph, hybrid, and lakehouse (compiler is a facade/Cargo feature, hybrid-lakehouse is a Cargo feature, and doc is not compiled into this CLI). Profiles containing ha/cluster require complete --ha-* configuration and start HA when no sharded cluster options are configured; sharded cluster mode (cluster_http_addr and/or cluster_pg_addr plus cluster_shard_count/cluster_shard_dirs) requires profile cluster and starts dedicated sharded SQL HTTP and/or PGWire listeners over SqlShardCluster without HA; optional `cluster_control_*` starts a networked Raft metadata/2PC control plane and `cluster_shard_replicas` enables bounded synchronous shard replication; server with explicit --ha-* flags remains supported; analytics starts the optional read-only analytics HTTP listener (--analytics-addr, optional --analytics-token*) when configured and requires profile analytics; profile hybrid routes eligible single-table SELECTs through warm/cold projections over PGWire, SQL HTTP, and the analytics listener; sync starts when sync_addr is set (encrypted store via data_key_*); graph SQL/PGQ (including mutations/transactions) is available through the embedded facade, `axion graph query|exec|plan`, and PGWire/SQL HTTP when the `graph` capability is enabled, with RBAC/read-only/RLS fail-closed checks.\n\
         \t--maintenance-interval-ms <u64>  Background checkpoint/compaction interval (default: 1000, 0 disables)\n\
         \t--state-flush-interval-ms <ms>   Periodic flush of dirty quota/metrics state while serving (default: 5000, 0 disables; max 86400000)\n\
         \t--admin-addr <host:port>          Optional admin HTTP/JSON address (health/metrics/audit/config/keys/quotas)\n\
         \t--admin-token <token>             Optional full-access bearer token for admin endpoints except /health\n\
         \t--admin-token-file <path>         Read the full-access admin token from a file\n\
         \t--admin-token-env <var>           Read the full-access admin token from an environment variable\n\
         \t--admin-tokens-file <path>        JSON array of scoped admin tokens (token or token_env or token_file, scopes, label)\n\
         \t--admin-readonly-token <token>    Additional admin bearer token with read-only scope\n\
         \t--admin-tls-cert <pem> --admin-tls-key <pem>  Optional HTTPS cert/key for admin_addr (must be paired)\n\
         \t--tls-cert <pem> --tls-key <pem>   TLS certificate chain + private key (must be paired)\n\
         \t--require-tls        Require TLS on all PGWire connections (default: true when TLS cert/key set)\n\
         \t--user <user:role:password>       SCRAM user (repeatable; role read_only|read_write|admin)\n\
         \t--user-file <path>   SCRAM user file (lines user:role:password; chmod 600 required on Unix)\n\
         \t--jwt-hs256-secret <secret>       JWT HS256 shared secret\n\
         \t--jwt-hs256-secret-file <path>    JWT HS256 shared secret file\n\
         \t--jwks-file <path>   Static JWKS JSON file for JWT verification\n\
         \t--oidc-discovery-url <url>        OIDC discovery document URL (JWKS via discovery)\n\
         \t--oidc-tls-ca-file <pem>          Optional CA PEM trusted for HTTPS OIDC discovery/JWKS\n\
         \t--oidc-system-roots               Use system CA roots (SSL_CERT_FILE or /etc/ssl/certs/ca-certificates.crt) when no CA file is set\n\
         \t--oidc-http-proxy <url>           HTTP(S) proxy URL (optional user:pass@ basic proxy auth) for http:// OIDC/JWKS requests (empty string disables env proxy)\n\
         \t--oidc-https-proxy <url>          HTTP(S) proxy URL (optional user:pass@ basic proxy auth) for https:// OIDC/JWKS via CONNECT (empty string disables env proxy)\n\
         \t--oidc-background-refresh-secs <n> Background OIDC/JWKS refresh interval in seconds (0 disables)\n\
         \t--jwt-issuer <iss>   Expected JWT/OIDC issuer\n\
         \t--jwt-audience <aud> Expected JWT audience\n\
         \t--ldap-url <ldap://host[:port]|ldaps://host[:port]> LDAP directory URL (default ports 389/636)\n\
         \t--ldap-base-dn <dn>                 LDAP base DN (required with LDAP)\n\
         \t--ldap-tls-mode <mode>              plain|start_tls|ldaps (default: plain for ldap://, ldaps for ldaps://)\n\
         \t--ldap-tls-ca-file <pem>            CA PEM trusted for LDAP StartTLS/LDAPS (explicit CA wins over system roots)\n\
         \t--ldap-tls-system-roots             Use system CA roots (SSL_CERT_FILE or /etc/ssl/certs/ca-certificates.crt) for LDAP TLS\n\
         \t--ldap-tls-client-cert <pem>        Optional client certificate PEM for LDAP mTLS (paired with --ldap-tls-client-key)\n\
         \t--ldap-tls-client-key <pem>         Optional client private key PEM for LDAP mTLS\n\
         \t--ldap-tls-server-name <name>       Optional LDAP TLS SNI/verification server name (default: URL host)\n\
         \t--ldap-connect-timeout-secs <n>     LDAP TCP connect timeout in seconds (> 0, default 5)\n\
         \t--ldap-io-timeout-secs <n>          LDAP socket read/write timeout in seconds (> 0, default 5)\n\
         \t--ldap-bind-dn-template <tmpl>      Direct bind DN template with {{user}}/{{base_dn}} (default: uid={{user}},{{base_dn}})\n\
         \t--ldap-search-bind-dn <dn>          Optional service-account bind DN for user/group search\n\
         \t--ldap-search-bind-password <pw>    Service-account bind password (required with --ldap-search-bind-dn)\n\
         \t--ldap-user-search-base <dn>        Search base for user entries; enables search-then-bind\n\
         \t--ldap-user-search-filter <filter>  User search filter template {{user}}/{{base_dn}} (default: (uid={{user}}))\n\
         \t--ldap-user-groups-attribute <attr> User entry attribute listing groups (default: memberOf)\n\
         \t--ldap-group-search-base <dn>       Optional group search base\n\
         \t--ldap-group-search-filter <filter> Group search filter template {{dn}}/{{user}}/{{base_dn}} (default: (member={{dn}}))\n\
         \t--ldap-group-attribute <attr>       Group entry name attribute or dn (default: cn)\n\
         \t--ldap-group-role <group=role>      Repeatable group to role map override (read_only|read_write|admin)\n\
         \t--ldap-group-tenant <group=tenant>  Repeatable group to tenant map override\n\
         \t--ldap-tenant-attribute <attr>      Optional user entry attribute supplying the tenant\n\
         \t--ldap-page-size <n>                LDAP RFC 2696 paged-results page size (0 disables paging)\n\
         \t--ldap-max-search-entries <n>       Maximum LDAP search entries (> 0, default 1024)\n\
         \t--ldap-max-search-pages <n>         Maximum LDAP paged-search pages (> 0, default 64)\n\
         \t--ldap-follow-referrals             Follow ldap:// / ldaps:// referrals anonymously (default: ignore)\n\
         \t--ldap-sasl <plain>                 Use LDAP SASL PLAIN bind (requires start_tls or ldaps)\n\
         \t--data-key-file <path>            64-hex data key file (encrypted data dir; default cipher xchacha20-poly1305)\n\
         \t--data-cipher <alg>               Cipher for new data-dir files: xchacha20-poly1305 (default) or aes-256-gcm\n\
         \t--fips-mode                       Fail closed: raw serve data keys are not FIPS-attested\n\
         \t--data-key-env <var>              Environment variable holding the 64-hex data key\n\
         \t--require-auth       Refuse startup unless SCRAM users, JWT/OIDC, or LDAP auth is configured\n\
         \t--api-keys-file <path>            Durable API-key state JSON file (loaded at bind, persisted atomically)\n\
         \t--audit-file <path>               Durable audit JSONL file (appended durably per record)\n\
         \t--audit-max-entries <n>           Max in-memory audit ring entries (> 0, default 10000; file append keeps all)\n\
         \t--quota-file <path>               Durable quota state JSON file (loaded/flushed on resets/shutdown)\n\
         \t--metrics-file <path>             Durable metrics snapshot JSON file (loaded/flushed on shutdown)\n\
         \t--max-connections <n>             Maximum concurrent PGWire connections (> 0)\n\
         \t--max-pending-queries <n>         Max queued pending queries (> 0, default 1024; overflow fails 53300)\n\
         \t--auth-max-failures <n>           Failed logins per username before lockout (0 disables, default 10)\n\
         \t--auth-failure-window-secs <s>    Failed-login counting window in seconds (default 300)\n\
         \t--auth-lockout-secs <s>           Lockout/backoff duration in seconds (default 30)\n\
         \t--read-timeout-ms <ms>            Socket read timeout (> 0, default none)\n\
         \t--write-timeout-ms <ms>           Socket write timeout (> 0, default none)\n\
         \t--idle-timeout-ms <ms>            Idle socket timeout combined with read timeout (> 0)\n\
         \t--shutdown-grace-ms <ms>          Drain grace on SIGINT/SIGTERM (default 5000, 0 = immediate)\n\
         \t--online-backup-repo <dir>        Enable online backups into this repository directory via admin POST /backups\n\
         \t--online-backup-prefix <p>        Storage prefix for online backups (default: axion)\n\
         \t--online-backup-incremental       Default online backups to incremental (reuse unchanged blobs)\n\
         \t--online-backup-async             Default POST /backups to background jobs (202 + job_id)\n\
         \t--online-backup-max-jobs <n>      Retained online backup job records (default 100)\n\
         \t--online-backup-jobs-file <path>  Durable online backup job history JSON file\n\
         \t--online-backup-key-file <path>   Backup key-ring file for online backup encryption (active=<id>;<id>=<64-hex>)\n\
         \t--online-backup-key-env <var>     Environment variable holding the online backup key ring\n\
         \t--online-backup-cipher <alg>      Online backup cipher: xchacha20-poly1305 (default) or aes-256-gcm\n\
         \t--online-backup-kms-url <url>     External HTTP KMS provider for online backup envelope keys\n\
         \t--online-backup-kms-timeout-ms <ms> KMS socket timeout (default 5000)\n\
         \t--online-backup-kms-token-env <var> Environment variable holding KMS bearer token\n\
         \t--online-backup-fips-mode         Strict FIPS online backup mode (requires KMS URL, aes-256-gcm, attestation)\n\
         \t--online-backup-kms-attestation-provider/module/certificate <id> Operator-declared FIPS attestation\n\
         \t--allow-insecure     CLI-only override allowing non-loopback addr without TLS\n\
         \tHA OPTIONS (serve, synchronous primary/standby replication; see docs/ha.md):\n\
         \t--ha-role <primary|standby>       Enable synchronous HA for SQL commits/reads\n\
         \t--ha-node-id <id>                Stable node id (must appear in --ha-peer list)\n\
         \t--ha-listen <host:port>          HA replication/vote/status listener address\n\
         \t--ha-peer <id=host:port>         Voter address (repeatable; include all voters and this node)\n\
         \t--ha-primary-addr <host:port>    Preferred primary HA address for a standby (falls back to discovery)\n\
         \t--ha-sync-replicas <n>           Standby acks required per write batch (default: majority-1)\n\
         \t--ha-promote                     Promote a standby data dir to primary at epoch+1 (majority vote)\n\
         \t--ha-force-promote               With --ha-promote, skip election on operator fencing assertion (single-node quorum)\n\
         \t--ha-quorum-timeout-ms <ms>      Max wait for quorum before fencing primary (default 5000)\n\
         \t--ha-io-timeout-ms <ms>          HA TCP connect/read/write timeout (default 5000)\n\
         \t--ha-token <token> | --ha-token-file <path> | --ha-token-env <var>  Shared HA RPC token\n\
         \t--ha-key-file <path> | --ha-key-env <var>  Optional separate HA at-rest key (defaults to data key; encrypted HA state/log/snapshot)\n\
         \t--ha-tls-cert <pem> --ha-tls-key <pem> --ha-tls-ca <pem>  Enable TLS/mTLS on HA RPCs (fail closed; no plaintext fallback)\n\
         \t--ha-tls-require                 Require mTLS client certificates (with --ha-tls-ca and client identity)\n\
         \t--ha-tls-client-cert <pem> --ha-tls-client-key <pem>  Client certificate/key for outbound HA mTLS\n\
         \t--ha-tls-server-name <name>      TLS SNI/verification name override (default: peer address host)\n\
         \t--ha-compact-after-entries <n>   Auto checkpoint/compact HA log after n entries (0 disables, default 1024)\n\
         \t--ha-compact-after-bytes <bytes> Auto checkpoint/compact HA log after n bytes (0 disables, default 64MiB)\n\
         \tDynamic membership/drain/transfer: use `axion-ha add-member|remove-member|drain|promote-other`\n\
         \t                                 against the running primary's --ha-listen address (same token/TLS).\n\
         \t                                 Add a standby first, let it catch up, then promote it to voter;\n\
         \t                                 manual/auto promotion snapshots the base for online standby resnapshot.\n\
         \tAcknowledged SQL writes wait for the configured quorum (default majority). Standbys are read-only,\n\
         \tapply exact WAL frames under the engine lock, persist resume state, and discover promoted primaries.\n\
         \tHA TLS enables rustls server/client verification; configured TLS with missing/bad cert/key/CA fails closed.\n\
         \tLog compaction checkpoints the committed LSM state into .axion-ha-snapshot, advances base index/LSN,\n\
         \tand compacts covered log entries; lagging standbys stream the snapshot in CRC32C-checked chunks and resume the tail.\n\
         \tFenced primaries reject SQL; promotion requires a majority vote (or explicit --ha-force-promote).\n\
         \tSIGINT/SIGTERM stop accepting, drain up to the shutdown grace, and flush operational state.\n\
         \tAPI keys and audit appends are synchronous; quota/metrics can lose up to state_flush_interval_ms on hard crash. QoS/session state stays in memory.\n\
         	SIGHUP atomically reloads the same --config file and referenced TLS/user/JWT/LDAP files;
         	  reloadable: TLS cert/key, admin TLS cert/key, users/user_file, JWT/OIDC, LDAP (URLs/credentials/TLS),
         	  admin_token/scoped admin tokens. Invalid reloads or immutable key changes log an error and keep the previous config.
         	Auth precedence: API key/tenant token, then JWT startup token, then LDAP password auth,
         	  then SCRAM password auth (LDAP shadows SCRAM for password logins when both are configured).
         	Non-loopback admin_addr requires admin_token or admin_tokens; invalid configs exit before binding.
         \n\
         OPTIONS (verify):\n\
         \t--data-dir <path>    Storage directory (default: ./axion_data)\n\
         \t--prefix <name>      Store prefix (default: axion)\n\
         \t--repair             Repair torn WAL tails, stale tmp files, and corrupt manifests from backup\n\
         \t--salvage            With --repair, drop corrupt SST tables (reports lost table ids)\n\
         \t--data-key-file <path>  64-hex data key file for an encrypted data dir\n\
         \t--data-key-env <var>    Environment variable holding the 64-hex data key\n\
         \n\
         OPTIONS (compile):\n\
         \t--out <file.rs>      Write generated Rust to file instead of stdout\n\
         \t--manifest-out <file> Write deterministic binary AxionManifest v1 to file\n\
         \t--manifest-stdout    Write binary AxionManifest v1 to stdout (suppresses Rust stdout)\n\
         \t--profile <list>     Validate manifest capabilities against this profile (default: compiled capabilities)\n\
         OPTIONS (manifest validate):\n\
         \t--profile <list>     Validate manifest capabilities against this profile (default: compiled capabilities)\n\
         OPTIONS (manifest migrate):\n\
         \t--out <file>         Write canonical migrated manifest bytes\n\
         \t--json               Print migration report as JSON\n\
         OPTIONS (schema apply):\n\
         \t--data-dir <dir>     Storage directory (default: ./axion_data)\n\
         \t--manifest <file>    Binary AxionManifest v1 file to apply\n\
         \t--profile <list>     Capability profile for the facade handle (default: embedded)\n\
         OPTIONS (graph):\n\
         \t--data-dir <dir>     Data directory containing graph.snap (default: ./axion_data)\n\
         \t--sql <sql>          Graph SQL/PGQ script (MATCH/WITH/UNION/CALL GRAPH, mutations, transactions)\n\
         \t--profile <list>     Capability profile for graph query (default: graph)\n\
         \n\
         \t-h, --help           Print help"
    );
}

fn parse_sim_args(args: &[String]) -> Result<(u64, usize), String> {
    let mut seed: u64 = 42;
    let mut cycles: usize = 100_000;
    let mut i = 0;

    while i < args.len() {
        match args[i].as_str() {
            "--seed" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --seed".to_string())?;
                seed = val
                    .parse::<u64>()
                    .map_err(|_| format!("invalid --seed value: {val}"))?;
            }
            "--cycles" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --cycles".to_string())?;
                cycles = val
                    .parse::<usize>()
                    .map_err(|_| format!("invalid --cycles value: {val}"))?;
            }
            "-h" | "--help" => {
                print_usage();
                process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }

    Ok((seed, cycles))
}

fn parse_cluster_sim_args(args: &[String]) -> Result<(usize, u64, u64), String> {
    let mut nodes: usize = 5;
    let mut ticks: u64 = 5_000;
    let mut seed: u64 = 42;
    let mut i = 0;

    while i < args.len() {
        match args[i].as_str() {
            "--nodes" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --nodes".to_string())?;
                nodes = val
                    .parse::<usize>()
                    .map_err(|_| format!("invalid --nodes value: {val}"))?;
                if nodes == 0 {
                    return Err("--nodes must be >= 1".to_string());
                }
            }
            "--ticks" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --ticks".to_string())?;
                ticks = val
                    .parse::<u64>()
                    .map_err(|_| format!("invalid --ticks value: {val}"))?;
            }
            "--seed" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --seed".to_string())?;
                seed = val
                    .parse::<u64>()
                    .map_err(|_| format!("invalid --seed value: {val}"))?;
            }
            "-h" | "--help" => {
                print_usage();
                process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }

    Ok((nodes, ticks, seed))
}

fn parse_bench_args(args: &[String]) -> Result<(usize, usize), String> {
    let mut ops: usize = 2_000;
    let mut batch_size: usize = 10;
    let mut i = 0;

    while i < args.len() {
        match args[i].as_str() {
            "--ops" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --ops".to_string())?;
                ops = val
                    .parse::<usize>()
                    .map_err(|_| format!("invalid --ops value: {val}"))?;
                if ops == 0 {
                    return Err("--ops must be > 0".to_string());
                }
            }
            "--batch-size" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --batch-size".to_string())?;
                batch_size = val
                    .parse::<usize>()
                    .map_err(|_| format!("invalid --batch-size value: {val}"))?;
                if batch_size == 0 {
                    return Err("--batch-size must be > 0".to_string());
                }
            }
            "-h" | "--help" => {
                print_usage();
                process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }

    Ok((ops, batch_size))
}

fn percentile(sorted: &[u128], pct: usize) -> u128 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() - 1) * pct) / 100;
    sorted[idx]
}

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn run_bench(ops: usize, batch_size: usize) {
    let dir = std::env::temp_dir().join(format!("axiondb_bench_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let guard = TempDirGuard(dir.clone());

    let mut env = OsEnv::new(dir).expect("failed to create OsEnv bench directory");
    let mut store = RowStore::open(&mut env, "bench").expect("failed to open RowStore");

    let val = [0xABu8; 64];
    let keys: Vec<Vec<u8>> = (0..ops)
        .map(|i| format!("key:{i:08}").into_bytes())
        .collect();

    let t_put = Instant::now();
    for k in &keys {
        store.put(k, &val).expect("put failed");
    }
    store.flush().expect("flush failed");
    let put_elapsed = t_put.elapsed();
    let put_ops_sec = (ops as f64) / put_elapsed.as_secs_f64().max(1e-9);

    let num_batches = (ops / batch_size).max(1);
    let mut latencies_us = Vec::with_capacity(num_batches);
    let t_batches = Instant::now();
    for b in 0..num_batches {
        let mut batch = WriteBatch::new();
        for j in 0..batch_size {
            let k = format!("batch:{b:06}:{j:04}").into_bytes();
            batch.put(k, val);
        }
        let t_one = Instant::now();
        store.apply_batch(&batch).expect("apply_batch failed");
        store.flush().expect("batch flush failed");
        latencies_us.push(t_one.elapsed().as_micros());
    }
    let batch_elapsed = t_batches.elapsed();
    latencies_us.sort_unstable();
    let batches_sec = (num_batches as f64) / batch_elapsed.as_secs_f64().max(1e-9);

    let t_get = Instant::now();
    for k in &keys {
        let got = store.get(k).expect("get failed");
        assert!(got.is_some());
    }
    let get_elapsed = t_get.elapsed();
    let get_ops_sec = (ops as f64) / get_elapsed.as_secs_f64().max(1e-9);

    let t_ckpt = Instant::now();
    let ckpt = store.checkpoint(&mut env).expect("checkpoint failed");
    let ckpt_ms = t_ckpt.elapsed().as_secs_f64() * 1000.0;
    drop(store);

    let t_open = Instant::now();
    let reopened = RowStore::open(&mut env, "bench").expect("reopen failed");
    let open_ms = t_open.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(reopened.len(), ckpt.entries_written);
    drop(reopened);
    drop(guard);

    println!(
        "AxionDB OsEnv Benchmark\n\
         \tops:                    {}\n\
         \tbatch_size:             {}\n\
         \tbuffered_put_flush:     {:.0} ops/s ({:.2} ms)\n\
         \tsynced_write_batches:   {:.1} batches/s (p50={} us, p95={} us, p99={} us)\n\
         \tpoint_get:              {:.0} ops/s ({:.2} ms)\n\
         \tcheckpoint ({} rows): {:.2} ms\n\
         \tcold_reopen:            {:.2} ms",
        ops,
        batch_size,
        put_ops_sec,
        put_elapsed.as_secs_f64() * 1000.0,
        batches_sec,
        percentile(&latencies_us, 50),
        percentile(&latencies_us, 95),
        percentile(&latencies_us, 99),
        get_ops_sec,
        get_elapsed.as_secs_f64() * 1000.0,
        ckpt.entries_written,
        ckpt_ms,
        open_ms,
    );
}

#[derive(Default, Clone)]
struct BackupCliArgs {
    data_dir: Option<PathBuf>,
    repo: Option<PathBuf>,
    prefix: Option<String>,
    incremental: bool,
    key: Option<[u8; 32]>,
    key_file: Option<String>,
    key_env: Option<String>,
    old_key: Option<[u8; 32]>,
    old_key_file: Option<String>,
    old_key_env: Option<String>,
    new_key: Option<[u8; 32]>,
    new_key_file: Option<String>,
    new_key_env: Option<String>,
    backup_id: Option<u64>,
    target_lsn: Option<u64>,
    keep: Option<usize>,
    data_key_file: Option<PathBuf>,
    data_key_env: Option<String>,
    cipher: Option<CryptoAlgorithm>,
    data_cipher: Option<CryptoAlgorithm>,
    fips_mode: bool,
    kms_url: Option<String>,
    kms_timeout_ms: Option<u64>,
    kms_token_env: Option<String>,
    kms_attestation_provider: Option<String>,
    kms_attestation_module: Option<String>,
    kms_attestation_certificate: Option<String>,
    attestation: Option<FipsAttestation>,
    force: bool,
}

fn parse_backup_key(value: &str) -> Result<[u8; 32], String> {
    if value.len() != 64 {
        return Err("--key must be exactly 64 hex characters (32 bytes)".to_string());
    }
    let mut key = [0u8; 32];
    for (i, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&value[i * 2..i * 2 + 2], 16)
            .map_err(|_| "--key contains invalid hex characters".to_string())?;
    }
    Ok(key)
}

fn parse_backup_cli_args(args: &[String]) -> Result<BackupCliArgs, String> {
    let mut parsed = BackupCliArgs::default();
    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => {
                i += 1;
                parsed.data_dir = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| "missing value for --data-dir".to_string())?,
                ));
            }
            "--repo" => {
                i += 1;
                parsed.repo = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| "missing value for --repo".to_string())?,
                ));
            }
            "--prefix" => {
                i += 1;
                parsed.prefix = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --prefix".to_string())?
                        .clone(),
                );
            }
            "--incremental" => parsed.incremental = true,
            "--key" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --key".to_string())?;
                parsed.key = Some(parse_backup_key(val)?);
            }
            "--key-file" => {
                i += 1;
                parsed.key_file = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --key-file".to_string())?
                        .clone(),
                );
            }
            "--key-env" => {
                i += 1;
                parsed.key_env = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --key-env".to_string())?
                        .clone(),
                );
            }
            "--data-key-file" => {
                i += 1;
                parsed.data_key_file = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| "missing value for --data-key-file".to_string())?,
                ));
            }
            "--data-key-env" => {
                i += 1;
                parsed.data_key_env = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --data-key-env".to_string())?
                        .clone(),
                );
            }
            "--force" => parsed.force = true,
            "--cipher" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --cipher".to_string())?;
                parsed.cipher = Some(CryptoAlgorithm::parse(val).map_err(|e| e.to_string())?);
            }
            "--data-cipher" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --data-cipher".to_string())?;
                parsed.data_cipher =
                    Some(CryptoAlgorithm::parse(val).map_err(|e| e.to_string())?);
            }
            "--fips-mode" => parsed.fips_mode = true,
            "--kms-url" => {
                i += 1;
                parsed.kms_url = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --kms-url".to_string())?
                        .clone(),
                );
            }
            "--kms-timeout-ms" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --kms-timeout-ms".to_string())?;
                parsed.kms_timeout_ms = Some(
                    val.parse::<u64>()
                        .map_err(|_| format!("invalid --kms-timeout-ms value: {val}"))?,
                );
            }
            "--kms-token-env" => {
                i += 1;
                parsed.kms_token_env = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --kms-token-env".to_string())?
                        .clone(),
                );
            }
            "--kms-attestation-provider" => {
                i += 1;
                parsed.kms_attestation_provider = Some(
                    args.get(i)
                        .ok_or_else(|| {
                            "missing value for --kms-attestation-provider".to_string()
                        })?
                        .clone(),
                );
            }
            "--kms-attestation-module" => {
                i += 1;
                parsed.kms_attestation_module = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --kms-attestation-module".to_string())?
                        .clone(),
                );
            }
            "--kms-attestation-certificate" => {
                i += 1;
                parsed.kms_attestation_certificate = Some(
                    args.get(i)
                        .ok_or_else(|| {
                            "missing value for --kms-attestation-certificate".to_string()
                        })?
                        .clone(),
                );
            }
            "--old-key" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --old-key".to_string())?;
                parsed.old_key = Some(parse_backup_key(val)?);
            }
            "--old-key-file" => {
                i += 1;
                parsed.old_key_file = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --old-key-file".to_string())?
                        .clone(),
                );
            }
            "--old-key-env" => {
                i += 1;
                parsed.old_key_env = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --old-key-env".to_string())?
                        .clone(),
                );
            }
            "--new-key" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --new-key".to_string())?;
                parsed.new_key = Some(parse_backup_key(val)?);
            }
            "--new-key-file" => {
                i += 1;
                parsed.new_key_file = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --new-key-file".to_string())?
                        .clone(),
                );
            }
            "--new-key-env" => {
                i += 1;
                parsed.new_key_env = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --new-key-env".to_string())?
                        .clone(),
                );
            }
            "--backup-id" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --backup-id".to_string())?;
                parsed.backup_id = Some(
                    val.parse::<u64>()
                        .map_err(|_| format!("invalid --backup-id value: {val}"))?,
                );
            }
            "--target-lsn" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --target-lsn".to_string())?;
                parsed.target_lsn = Some(
                    val.parse::<u64>()
                        .map_err(|_| format!("invalid --target-lsn value: {val}"))?,
                );
            }
            "--keep" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --keep".to_string())?;
                parsed.keep = Some(
                    val.parse::<usize>()
                        .map_err(|_| format!("invalid --keep value: {val}"))?,
                );
            }
            "-h" | "--help" => {
                print_usage();
                process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    parsed.attestation = match (
        parsed.kms_attestation_provider.as_deref(),
        parsed.kms_attestation_module.as_deref(),
        parsed.kms_attestation_certificate.as_deref(),
    ) {
        (Some(provider), Some(module), Some(certificate)) => Some(FipsAttestation::new(
            provider,
            module,
            certificate,
        )),
        (None, None, None) => None,
        _ => {
            return Err(
                "--kms-attestation-provider, --kms-attestation-module, and --kms-attestation-certificate must be supplied together"
                    .to_string(),
            )
        }
    };
    Ok(parsed)
}

#[derive(Default, Clone)]
struct CliKeySpec {
    raw: Option<[u8; 32]>,
    file: Option<String>,
    env: Option<String>,
    kms_url: Option<String>,
    kms_timeout_ms: Option<u64>,
    kms_token_env: Option<String>,
    cipher: Option<CryptoAlgorithm>,
    fips_mode: bool,
    attestation: Option<FipsAttestation>,
}

impl CliKeySpec {
    fn is_empty(&self) -> bool {
        self.raw.is_none()
            && self.file.is_none()
            && self.env.is_none()
            && self.kms_url.is_none()
    }

    fn resolve(&self) -> Result<Option<CliKey>, String> {
        let count = usize::from(self.raw.is_some())
            + usize::from(self.file.is_some())
            + usize::from(self.env.is_some())
            + usize::from(self.kms_url.is_some());
        if count > 1 {
            return Err(
                "specify only one of --key, --key-file, --key-env, or --kms-url".to_string(),
            );
        }
        if let Some(key) = self.raw {
            if self.fips_mode {
                return Err(
                    "--fips-mode requires --kms-url with an operator-attested external provider; raw keys are not FIPS-attested"
                        .to_string(),
                );
            }
            return Ok(Some(CliKey::Raw(key)));
        }
        if let Some(path) = &self.file {
            if self.fips_mode {
                return Err(
                    "--fips-mode requires --kms-url with an operator-attested external provider; software key files are not FIPS-attested"
                        .to_string(),
                );
            }
            serve::check_secret_file_permissions(Path::new(path), "--key-file")?;
            let provider = FileKeyProvider::from_path(path.clone())
                .map_err(|e| e.to_string())?
                .with_algorithm(self.cipher.unwrap_or(CryptoAlgorithm::XChaCha20Poly1305));
            return Ok(Some(CliKey::Provider(Arc::new(provider))));
        }
        if let Some(var) = &self.env {
            if self.fips_mode {
                return Err(
                    "--fips-mode requires --kms-url with an operator-attested external provider; software env key rings are not FIPS-attested"
                        .to_string(),
                );
            }
            let provider = EnvKeyProvider::from_env(var.clone())
                .map_err(|e| e.to_string())?
                .with_algorithm(self.cipher.unwrap_or(CryptoAlgorithm::XChaCha20Poly1305));
            return Ok(Some(CliKey::Provider(Arc::new(provider))));
        }
        if let Some(url) = &self.kms_url {
            let algorithm = self.cipher.unwrap_or(CryptoAlgorithm::XChaCha20Poly1305);
            let mut provider = HttpKmsProvider::new(url, algorithm, self.kms_timeout_ms)
                .map_err(|e| e.to_string())?;
            if let Some(var) = &self.kms_token_env {
                if var.is_empty() {
                    return Err("--kms-token-env must not be empty".to_string());
                }
                let token = std::env::var(var)
                    .map_err(|_| format!("environment variable {var} for --kms-token-env is not set"))?;
                if token.is_empty() {
                    return Err(format!("environment variable {var} for --kms-token-env is empty"));
                }
                provider = provider.with_bearer_token(token);
            }
            if self.fips_mode {
                if algorithm != CryptoAlgorithm::Aes256Gcm {
                    return Err(
                        "--fips-mode requires --cipher aes-256-gcm".to_string(),
                    );
                }
                let attestation = self.attestation.clone().ok_or_else(|| {
                    "--fips-mode requires --kms-attestation-provider, --kms-attestation-module, and --kms-attestation-certificate"
                        .to_string()
                })?;
                if !attestation.is_complete() {
                    return Err(
                        "--fips-mode requires complete non-empty KMS attestation fields"
                            .to_string(),
                    );
                }
                provider = provider
                    .with_fips_attestation(attestation)
                    .with_policy(FipsPolicy::fips_strict());
            }
            return Ok(Some(CliKey::Provider(Arc::new(provider))));
        }
        Ok(None)
    }
}

fn cli_key_spec(
    parsed: &BackupCliArgs,
    raw: Option<[u8; 32]>,
    file: Option<String>,
    env: Option<String>,
) -> CliKeySpec {
    CliKeySpec {
        raw,
        file,
        env,
        kms_url: parsed.kms_url.clone(),
        kms_timeout_ms: parsed.kms_timeout_ms,
        kms_token_env: parsed.kms_token_env.clone(),
        cipher: parsed.cipher,
        fips_mode: parsed.fips_mode,
        attestation: parsed.attestation.clone(),
    }
}

fn validate_backup_fips(parsed: &BackupCliArgs, has_data_key: bool) -> Result<(), String> {
    if parsed.fips_mode {
        if parsed.cipher != Some(CryptoAlgorithm::Aes256Gcm) {
            return Err("--fips-mode requires --cipher aes-256-gcm".to_string());
        }
        if parsed.kms_url.is_none() {
            return Err(
                "--fips-mode requires --kms-url with an operator-attested external KMS/HSM provider; built-in software providers and raw keys are not FIPS-attested"
                    .to_string(),
            );
        }
        if has_data_key {
            return Err(
                "--fips-mode rejects raw --data-key-file/--data-key-env at-rest encryption because it is not provider-attested"
                    .to_string(),
            );
        }
        let Some(attestation) = &parsed.attestation else {
            return Err(
                "--fips-mode requires --kms-attestation-provider, --kms-attestation-module, and --kms-attestation-certificate"
                    .to_string(),
            );
        };
        if !attestation.is_complete() {
            return Err(
                "--fips-mode requires complete non-empty KMS attestation fields".to_string(),
            );
        }
    } else if parsed.kms_url.is_none() && parsed.attestation.is_some() {
        return Err("--kms-attestation-* options require --kms-url".to_string());
    }
    Ok(())
}

enum CliKey {
    Raw([u8; 32]),
    Provider(Arc<dyn KeyProvider>),
}

fn backup_create_with_env<E: Environment>(
    data_env: &mut E,
    prefix: &str,
    repo_dir: PathBuf,
    options: &BackupOptions,
) -> Result<axion_backup::BackupResult, String> {
    let mut engine = TableEngine::open(data_env, prefix).map_err(|e| e.to_string())?;
    let mut repo_env = OsEnv::new(repo_dir).map_err(|e| e.to_string())?;
    backup_table_engine(data_env, &mut engine, &mut repo_env, "", options)
        .map_err(|e| e.to_string())
}

fn restore_with_env<E: Environment>(
    data_env: &mut E,
    repo_dir: PathBuf,
    prefix: &str,
    options: &RestoreOptions,
) -> Result<(axion_backup::RestoreReport, Vec<String>), String> {
    let mut repo_env = OsEnv::new(repo_dir).map_err(|e| e.to_string())?;
    let report = restore_backup(&mut repo_env, "", data_env, prefix, options)
        .map_err(|e| e.to_string())?;
    let engine = TableEngine::open(data_env, prefix)
        .map_err(|e| format!("restored files failed to open: {e}"))?;
    let tables = engine.list_tables().map_err(|e| e.to_string())?;
    Ok((report, tables))
}

fn ensure_restore_target_safe(data_dir: &Path, force: bool) -> Result<(), String> {
    if force {
        return Ok(());
    }
    let check_env = OsEnv::new(data_dir.to_path_buf()).map_err(|e| e.to_string())?;
    let existing: Vec<String> = check_env
        .list_files()
        .into_iter()
        .filter(|path| path != LOCK_FILE_NAME)
        .collect();
    if !existing.is_empty() {
        let sample = existing
            .iter()
            .take(3)
            .cloned()
            .collect::<Vec<_>>()
            .join(", ");
        return Err(format!(
            "restore target data directory {} is not empty ({} existing file(s), e.g. {}); pass --force to overwrite/clean target prefix files",
            data_dir.display(),
            existing.len(),
            sample
        ));
    }
    Ok(())
}

fn run_backup_command(args: &[String]) -> Result<(), String> {
    let Some(sub) = args.first() else {
        return Err(
            "missing backup subcommand (create, list, verify, prune, rewrap)".to_string(),
        );
    };
    let parsed = parse_backup_cli_args(&args[1..])?;
    match sub.as_str() {
        "create" => {
            let data_dir = parsed
                .data_dir
                .clone()
                .ok_or_else(|| "backup create requires --data-dir".to_string())?;
            let repo_dir = parsed
                .repo
                .clone()
                .ok_or_else(|| "backup create requires --repo".to_string())?;
            let prefix = parsed.prefix.clone().unwrap_or_else(|| "axion".to_string());
            let data_key = serve::load_data_key_sources(
                parsed.data_key_file.as_deref(),
                parsed.data_key_env.as_deref(),
            )?;
            validate_backup_fips(&parsed, data_key.is_some())?;
            let key_spec = cli_key_spec(
                &parsed,
                parsed.key,
                parsed.key_file.clone(),
                parsed.key_env.clone(),
            );
            let (key, key_provider) = match key_spec.resolve()? {
                Some(CliKey::Raw(key)) => (Some(key), None),
                Some(CliKey::Provider(provider)) => (None, Some(provider)),
                None => (None, None),
            };
            let options = BackupOptions {
                incremental: parsed.incremental,
                key,
                key_provider,
                algorithm: parsed.cipher,
            };
            let data_cipher = parsed
                .data_cipher
                .unwrap_or(CryptoAlgorithm::XChaCha20Poly1305);
            let _lock = DataDirLock::acquire(&data_dir)?;
            let result = match data_key {
                Some(data_key) => {
                    let env = OsEnv::new(data_dir.clone()).map_err(|e| e.to_string())?;
                    let mut data_env = EncryptedEnv::new_with_algorithm(env, data_key, data_cipher);
                    backup_create_with_env(&mut data_env, &prefix, repo_dir, &options)?
                }
                None => {
                    if parsed.data_cipher.is_some() {
                        return Err(
                            "--data-cipher requires --data-key-file or --data-key-env".to_string(),
                        );
                    }
                    let mut data_env = OsEnv::new(data_dir.clone()).map_err(|e| e.to_string())?;
                    backup_create_with_env(&mut data_env, &prefix, repo_dir, &options)?
                }
            };
            println!(
                "Created {} backup {} at LSN {} (checkpoint {}, files {}, blobs written {}, reused {})",
                match result.manifest.kind {
                    axion_backup::BackupKind::Full => "full",
                    axion_backup::BackupKind::Incremental => "incremental",
                },
                result.manifest.backup_id,
                result.manifest.backup_lsn,
                result.manifest.checkpoint_lsn,
                result.manifest.files.len(),
                result.blobs_written,
                result.blobs_reused
            );
        }
        "list" => {
            let repo_dir = parsed
                .repo
                .clone()
                .ok_or_else(|| "backup list requires --repo".to_string())?;
            let mut repo_env = OsEnv::new(repo_dir).map_err(|e| e.to_string())?;
            validate_backup_fips(&parsed, false)?;
            let key_spec = cli_key_spec(
                &parsed,
                parsed.key,
                parsed.key_file.clone(),
                parsed.key_env.clone(),
            );
            let backups = match key_spec.resolve()? {
                Some(CliKey::Raw(key)) => {
                    list_backups(&mut repo_env, "", Some(&key)).map_err(|e| e.to_string())?
                }
                Some(CliKey::Provider(provider)) => {
                    list_backups_with_provider(&mut repo_env, "", provider.as_ref())
                        .map_err(|e| e.to_string())?
                }
                None => list_backups(&mut repo_env, "", None).map_err(|e| e.to_string())?,
            };
            if backups.is_empty() {
                println!("No backups found.");
            }
            for manifest in backups {
                println!(
                    "backup {} kind={:?} parent={:?} chain={} checkpoint_lsn={} backup_lsn={} files={} encrypted={}",
                    manifest.backup_id,
                    manifest.kind,
                    manifest.parent_id,
                    manifest.chain_id,
                    manifest.checkpoint_lsn,
                    manifest.backup_lsn,
                    manifest.files.len(),
                    manifest.files.iter().any(|f| f.encrypted)
                );
            }
        }
        "verify" => {
            let repo_dir = parsed
                .repo
                .clone()
                .ok_or_else(|| "backup verify requires --repo".to_string())?;
            let mut repo_env = OsEnv::new(repo_dir).map_err(|e| e.to_string())?;
            validate_backup_fips(&parsed, false)?;
            let key_spec = cli_key_spec(
                &parsed,
                parsed.key,
                parsed.key_file.clone(),
                parsed.key_env.clone(),
            );
            let report = match key_spec.resolve()? {
                Some(CliKey::Raw(key)) => {
                    verify_backup(&mut repo_env, "", parsed.backup_id, Some(&key))
                        .map_err(|e| e.to_string())?
                }
                Some(CliKey::Provider(provider)) => verify_backup_with_provider(
                    &mut repo_env,
                    "",
                    parsed.backup_id,
                    provider.as_ref(),
                )
                .map_err(|e| e.to_string())?,
                None => verify_backup(&mut repo_env, "", parsed.backup_id, None)
                    .map_err(|e| e.to_string())?,
            };
            println!(
                "Backup {} verified: {} files, {} bytes, encrypted={}",
                report.backup_id, report.files, report.bytes, report.encrypted
            );
        }
        "prune" => {
            let repo_dir = parsed
                .repo
                .clone()
                .ok_or_else(|| "backup prune requires --repo".to_string())?;
            let keep = parsed
                .keep
                .ok_or_else(|| "backup prune requires --keep <n>".to_string())?;
            let mut repo_env = OsEnv::new(repo_dir).map_err(|e| e.to_string())?;
            validate_backup_fips(&parsed, false)?;
            let key_spec = cli_key_spec(
                &parsed,
                parsed.key,
                parsed.key_file.clone(),
                parsed.key_env.clone(),
            );
            let report = match key_spec.resolve()? {
                Some(CliKey::Raw(key)) => {
                    prune_backups(&mut repo_env, "", keep, Some(&key)).map_err(|e| e.to_string())?
                }
                Some(CliKey::Provider(provider)) => prune_backups_with_provider(
                    &mut repo_env,
                    "",
                    keep,
                    provider.as_ref(),
                )
                .map_err(|e| e.to_string())?,
                None => prune_backups(&mut repo_env, "", keep, None).map_err(|e| e.to_string())?,
            };
            println!(
                "Pruned backups {:?}, removed {} blobs and {} temp files",
                report.removed_backups, report.removed_blobs, report.removed_temp_files
            );
        }
        "rewrap" => {
            let repo_dir = parsed
                .repo
                .clone()
                .ok_or_else(|| "backup rewrap requires --repo".to_string())?;
            let mut repo_env = OsEnv::new(repo_dir).map_err(|e| e.to_string())?;
            validate_backup_fips(&parsed, false)?;
            let old_spec = CliKeySpec {
                raw: parsed.old_key,
                file: parsed.old_key_file.clone(),
                env: parsed.old_key_env.clone(),
                ..CliKeySpec::default()
            };
            let new_spec = cli_key_spec(
                &parsed,
                parsed.new_key,
                parsed.new_key_file.clone(),
                parsed.new_key_env.clone(),
            );
            if new_spec.is_empty() {
                return Err(
                    "backup rewrap requires --new-key, --new-key-file, --new-key-env, or --kms-url"
                        .to_string(),
                );
            }
            let old = old_spec.resolve()?;
            let new = new_spec.resolve()?;
            let mut options = RewrapOptions::default();
            options.new_algorithm = parsed.cipher;
            match old {
                Some(CliKey::Raw(key)) => options.old_key = Some(key),
                Some(CliKey::Provider(provider)) => options.old_provider = Some(provider),
                None => {}
            }
            match new {
                Some(CliKey::Raw(key)) => options.new_key = Some(key),
                Some(CliKey::Provider(provider)) => options.new_provider = Some(provider),
                None => unreachable!(),
            }
            let report = rewrap_repository_with_options(&mut repo_env, "", &options)
                .map_err(|e| e.to_string())?;
            println!(
                "Rewrapped repository: rotated {} blobs and {} manifests, skipped {} blobs and {} manifests ({} plaintext, {} already active), failed {}",
                report.rotated_blobs,
                report.rotated_manifests,
                report.skipped_blobs,
                report.skipped_manifests,
                report.plaintext_blobs + report.plaintext_manifests,
                report.already_active_blobs + report.already_active_manifests,
                report.failed()
            );
        }
        other => return Err(format!("unknown backup subcommand: {other}")),
    }
    Ok(())
}

fn run_restore_command(args: &[String]) -> Result<(), String> {
    let parsed = parse_backup_cli_args(args)?;
    let repo_dir = parsed
        .repo
        .clone()
        .ok_or_else(|| "restore requires --repo".to_string())?;
    let data_dir = parsed
        .data_dir
        .clone()
        .ok_or_else(|| "restore requires --data-dir".to_string())?;
    let prefix = parsed.prefix.clone().unwrap_or_else(|| "axion".to_string());
    let data_key = serve::load_data_key_sources(
        parsed.data_key_file.as_deref(),
        parsed.data_key_env.as_deref(),
    )?;
    validate_backup_fips(&parsed, data_key.is_some())?;
    let key_spec = cli_key_spec(
        &parsed,
        parsed.key,
        parsed.key_file.clone(),
        parsed.key_env.clone(),
    );
    let (key, key_provider) = match key_spec.resolve()? {
        Some(CliKey::Raw(key)) => (Some(key), None),
        Some(CliKey::Provider(provider)) => (None, Some(provider)),
        None => (None, None),
    };
    let options = RestoreOptions {
        backup_id: parsed.backup_id,
        target_lsn: parsed.target_lsn,
        key,
        key_provider,
    };
    let data_cipher = parsed
        .data_cipher
        .unwrap_or(CryptoAlgorithm::XChaCha20Poly1305);
    let _lock = DataDirLock::acquire(&data_dir)?;
    ensure_restore_target_safe(&data_dir, parsed.force)?;
    let (report, tables) = match data_key {
        Some(data_key) => {
            let env = OsEnv::new(data_dir.clone()).map_err(|e| e.to_string())?;
            let mut data_env = EncryptedEnv::new_with_algorithm(env, data_key, data_cipher);
            restore_with_env(&mut data_env, repo_dir, &prefix, &options)?
        }
        None => {
            if parsed.data_cipher.is_some() {
                return Err(
                    "--data-cipher requires --data-key-file or --data-key-env".to_string(),
                );
            }
            let mut data_env = OsEnv::new(data_dir.clone()).map_err(|e| e.to_string())?;
            restore_with_env(&mut data_env, repo_dir, &prefix, &options)?
        }
    };
    println!(
        "Restored backup {} to prefix \"{}\" at LSN {} ({} files, {} bytes); validated tables: {}",
        report.backup_id,
        report.target_prefix,
        report.restored_lsn,
        report.files_written,
        report.bytes_written,
        if tables.is_empty() {
            "<none>".to_string()
        } else {
            tables.join(", ")
        }
    );
    Ok(())
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() || matches!(args[0].as_str(), "-h" | "--help") {
        print_usage();
        return;
    }

    match args[0].as_str() {
        "sim" => {
            let (seed, cycles) = match parse_sim_args(&args[1..]) {
                Ok(parsed) => parsed,
                Err(err) => {
                    eprintln!("Error: {err}");
                    process::exit(2);
                }
            };

            let report = run_wal_crash_simulation(seed, cycles);
            println!(
                "AxionDB WAL DST PASSED\n\
                 \tseed:                   {}\n\
                 \tops:                    {}\n\
                 \tepochs:                 {}\n\
                 \tcrashes:                {}\n\
                 \tappended_records:       {}\n\
                 \tsynced_records:         {}\n\
                 \trecovered_records:      {}\n\
                 \ttruncated_bytes:        {}\n\
                 \ttorn_writes_injected:   {}\n\
                 \tcorrupted_tails:        {}\n\
                 \tio_errors_injected:     {}\n\
                 \telapsed_ms:             {}",
                report.seed,
                report.total_ops,
                report.epochs,
                report.crashes,
                report.appended_records,
                report.synced_records,
                report.recovered_records,
                report.truncated_bytes,
                report.torn_writes_injected,
                report.corrupted_tails_injected,
                report.io_errors_injected,
                report.elapsed_ms,
            );
        }
        "cluster" => {
            let result = match args.get(1).map(String::as_str) {
                Some("status") => serve::run_cluster_status(&args[2..]),
                Some("replica") => serve::run_cluster_replica(&args[2..]),
                _ => Err("usage: axion cluster status --addr <host:port> [--addr ...] [--token ...|--token-file ...|--token-env ...] [--tls-ca <pem>] [--tls-server-name <name>] [--timeout-ms <ms>] [--json] | axion cluster replica --shard <n> --addr <host:port> --data-dir <dir> [--token ...] [--tls-cert <pem> --tls-key <pem>]".to_string()),
            };
            if let Err(err) = result {
                eprintln!("Error: {err}");
                process::exit(2);
            }
        }
        "cluster-sim" => {
            let (nodes, ticks, seed) = match parse_cluster_sim_args(&args[1..]) {
                Ok(parsed) => parsed,
                Err(err) => {
                    eprintln!("Error: {err}");
                    process::exit(2);
                }
            };

            let report = run_cluster_simulation(seed, nodes, ticks);
            println!(
                "AxionDB Raft Cluster DST PASSED\n\
                 \tseed:                   {}\n\
                 \tnodes:                  {}\n\
                 \tticks:                  {}\n\
                 \tcommitted_commands:     {}\n\
                 \tmax_term:               {}\n\
                 \tnode_crashes:           {}\n\
                 \tpartitions_injected:    {}\n\
                 \tdropped_packets:        {}\n\
                 \tduplicated_packets:     {}\n\
                 \tsimulated_ticks:        {}\n\
                 \telapsed_ms:             {}\n\
                 \ttime_acceleration:      {:.1}x",
                report.seed,
                report.nodes,
                report.ticks,
                report.committed_commands,
                report.max_term,
                report.node_crashes,
                report.partitions_injected,
                report.dropped_packets,
                report.duplicated_packets,
                report.simulated_ticks,
                report.elapsed_ms,
                report.time_acceleration,
            );
        }
        "bench" => {
            let (ops, batch_size) = match parse_bench_args(&args[1..]) {
                Ok(parsed) => parsed,
                Err(err) => {
                    eprintln!("Error: {err}");
                    process::exit(2);
                }
            };
            run_bench(ops, batch_size);
        }
        "serve" => {
            let cfg = match serve::parse_serve_args(&args[1..]) {
                Ok(parsed) => parsed,
                Err(err) => {
                    eprintln!("Error: {err}");
                    process::exit(2);
                }
            };
            let prepared = match serve::prepare_serve(&cfg) {
                Ok(prepared) => prepared,
                Err(err) => {
                    eprintln!("Error: {err}");
                    process::exit(2);
                }
            };
            if let Err(err) = serve::run_serve(&cfg, prepared) {
                eprintln!("Error: {err}");
                process::exit(1);
            }
        }
        "backup" => {
            if let Err(err) = run_backup_command(&args[1..]) {
                eprintln!("Error: {err}");
                process::exit(1);
            }
        }
        "restore" => {
            if let Err(err) = run_restore_command(&args[1..]) {
                eprintln!("Error: {err}");
                process::exit(1);
            }
        }
        "rekey" => {
            if let Err(err) = rekey::run(&args[1..]) {
                eprintln!("Error: {err}");
                process::exit(1);
            }
        }
        "verify" => {
            let parsed = match parse_verify_args(&args[1..]) {
                Ok(parsed) => parsed,
                Err(err) => {
                    eprintln!("Error: {err}");
                    process::exit(2);
                }
            };
            run_verify(parsed);
        }
        "compile" => {
            let parsed = match parse_compile_args(&args[1..]) {
                Ok(parsed) => parsed,
                Err(err) => {
                    eprintln!("Error: {err}");
                    process::exit(2);
                }
            };
            if let Err(err) = run_compile(parsed) {
                eprintln!("Error: {err}");
                process::exit(1);
            }
        }
        "manifest" => {
            if let Err(err) = run_manifest_command(&args[1..]) {
                eprintln!("Error: {err}");
                process::exit(1);
            }
        }
        "advisor" => {
            if let Err(err) = advisor::run(&args[1..]) {
                eprintln!("Error: {err}");
                process::exit(2);
            }
        }
        "schema" => {
            if let Err(err) = run_schema_command(&args[1..]) {
                eprintln!("Error: {err}");
                process::exit(1);
            }
        }
        "graph" => {
            if let Err(err) = graph::run(&args[1..]) {
                eprintln!("Error: {err}");
                process::exit(2);
            }
        }
        "lakehouse" => {
            #[cfg(feature = "lakehouse")]
            {
                if let Err(err) = lakehouse::run(&args[1..]) {
                    eprintln!("lakehouse error: {err}");
                    process::exit(1);
                }
            }
            #[cfg(not(feature = "lakehouse"))]
            {
                eprintln!(
                    "lakehouse commands require rebuilding axion with --features lakehouse-parquet,lakehouse-datafusion"
                );
                process::exit(1);
            }
        }
        "search" => {
            if let Err(err) = search::run(&args[1..]) {
                eprintln!("Error: {err}");
                process::exit(2);
            }
        }
        other => {
            eprintln!("Unknown subcommand: {other}");
            print_usage();
            process::exit(2);
        }
    }
}

struct VerifyArgs {
    data_dir: PathBuf,
    prefix: String,
    repair: bool,
    salvage: bool,
    data_key_file: Option<PathBuf>,
    data_key_env: Option<String>,
}

fn parse_verify_args(args: &[String]) -> Result<VerifyArgs, String> {
    let mut data_dir = PathBuf::from("./axion_data");
    let mut prefix = "axion".to_string();
    let mut repair = false;
    let mut salvage = false;
    let mut data_key_file = None;
    let mut data_key_env = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => {
                i += 1;
                data_dir = PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| "missing value for --data-dir".to_string())?,
                );
            }
            "--prefix" => {
                i += 1;
                prefix = args
                    .get(i)
                    .ok_or_else(|| "missing value for --prefix".to_string())?
                    .clone();
            }
            "--repair" => repair = true,
            "--salvage" => salvage = true,
            "--data-key-file" => {
                i += 1;
                data_key_file = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| "missing value for --data-key-file".to_string())?,
                ));
            }
            "--data-key-env" => {
                i += 1;
                data_key_env = Some(
                    args.get(i)
                        .ok_or_else(|| "missing value for --data-key-env".to_string())?
                        .clone(),
                );
            }
            "-h" | "--help" => {
                print_usage();
                process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    Ok(VerifyArgs {
        data_dir,
        prefix,
        repair,
        salvage,
        data_key_file,
        data_key_env,
    })
}

fn print_verify_issues(issues: &[axion_storage::VerifyIssue]) {
    for issue in issues {
        println!("  [{}] {}: {}", issue.kind, issue.file, issue.detail);
    }
}

fn run_verify(args: VerifyArgs) {
    let data_key = match serve::load_data_key_sources(
        args.data_key_file.as_deref(),
        args.data_key_env.as_deref(),
    ) {
        Ok(key) => key,
        Err(err) => {
            eprintln!("Invalid data key: {err}");
            process::exit(2);
        }
    };
    let _lock = match DataDirLock::acquire(&args.data_dir) {
        Ok(lock) => lock,
        Err(err) => {
            eprintln!("Failed to lock data directory: {err}");
            process::exit(1);
        }
    };
    let env = OsEnv::new(args.data_dir.clone()).unwrap_or_else(|e| {
        eprintln!("Failed to open data directory {}: {e}", args.data_dir.display());
        process::exit(1);
    });
    match data_key {
        Some(data_key) => {
            let mut env = EncryptedEnv::new(env, data_key);
            verify_store_with_env(&mut env, &args);
        }
        None => {
            let mut env = env;
            verify_store_with_env(&mut env, &args);
        }
    }
}

fn verify_store_with_env<E: Environment>(env: &mut E, args: &VerifyArgs) {
    if args.repair {
        let options = RepairOptions {
            salvage_corrupt_ssts: args.salvage,
            remove_orphans: true,
        };
        match repair_store(env, &args.prefix, options) {
            Ok(report) => {
                println!(
                    "repair prefix={} recovered_from_backup={} removed_tmp={} truncated_wal_bytes={} wal_corruption={} removed_orphans={} dropped_ssts={:?}",
                    args.prefix,
                    report.manifest_recovered_from_backup,
                    report.removed_tmp_files,
                    report.truncated_wal_bytes,
                    report.wal_corruption_detected,
                    report.removed_orphan_files,
                    report.dropped_corrupt_ssts
                );
                print_verify_issues(&report.remaining_issues);
                if report.remaining_issues.is_empty() {
                    println!("verify prefix={}: OK", args.prefix);
                } else {
                    eprintln!(
                        "verify prefix={}: {} remaining issue(s)",
                        args.prefix,
                        report.remaining_issues.len()
                    );
                    process::exit(1);
                }
            }
            Err(err) => {
                eprintln!("repair failed: {err}");
                process::exit(1);
            }
        }
    } else {
        match verify_store(env, &args.prefix) {
            Ok(report) => {
                println!(
                    "verify prefix={} ok={} manifest_ok={} active_ssts={} checked_ssts={} wal_records={} snapshots={}",
                    args.prefix,
                    report.is_ok(),
                    report.manifest_ok,
                    report.active_ssts,
                    report.checked_ssts,
                    report.checked_wal_records,
                    report.checked_snapshots
                );
                print_verify_issues(&report.issues);
                if !report.is_ok() {
                    process::exit(1);
                }
            }
            Err(err) => {
                eprintln!("verify failed: {err}");
                process::exit(1);
            }
        }
    }
}

struct CompileArgs {
    schema_path: PathBuf,
    out_path: Option<PathBuf>,
    manifest_out: Option<PathBuf>,
    manifest_stdout: bool,
    profile: Option<String>,
}

fn parse_compile_args(args: &[String]) -> Result<CompileArgs, String> {
    let mut schema_path: Option<PathBuf> = None;
    let mut out_path: Option<PathBuf> = None;
    let mut manifest_out: Option<PathBuf> = None;
    let mut manifest_stdout = false;
    let mut profile: Option<String> = None;
    let mut i = 0;

    while i < args.len() {
        match args[i].as_str() {
            "--out" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --out".to_string())?;
                out_path = Some(PathBuf::from(val));
            }
            "--manifest-out" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --manifest-out".to_string())?;
                manifest_out = Some(PathBuf::from(val));
            }
            "--manifest-stdout" => manifest_stdout = true,
            "--profile" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --profile".to_string())?;
                profile = Some(val.clone());
            }
            "-h" | "--help" => {
                print_usage();
                process::exit(0);
            }
            other if other.starts_with('-') => {
                return Err(format!("unknown argument: {other}"));
            }
            path => {
                if schema_path.is_some() {
                    return Err(format!("unexpected extra argument: {path}"));
                }
                schema_path = Some(PathBuf::from(path));
            }
        }
        i += 1;
    }

    let schema_path = schema_path.ok_or_else(|| "missing <schema.axion> path".to_string())?;
    Ok(CompileArgs {
        schema_path,
        out_path,
        manifest_out,
        manifest_stdout,
        profile,
    })
}

fn compiled_capability_names() -> Vec<&'static str> {
    CapabilityId::ALL
        .into_iter()
        .filter(|id| id.compiled())
        .map(|id| id.as_str())
        .collect()
}

fn validate_manifest_capabilities(
    manifest: &AxionManifest,
    profile: Option<&str>,
) -> Result<(), String> {
    match profile {
        Some(profile) => {
            let profile = Profile::parse_validated(profile).map_err(|err| err.to_string())?;
            profile
                .capabilities()
                .validate_manifest(manifest)
                .map_err(|err| err.to_string())
        }
        None => {
            let compiled = compiled_capability_names();
            let missing = manifest.missing_capabilities(compiled);
            if missing.is_empty() {
                Ok(())
            } else {
                Err(format!(
                    "manifest requires uncompiled/unknown capabilities: {}",
                    missing.join(", ")
                ))
            }
        }
    }
}

fn write_bytes(path: &Path, bytes: &[u8]) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            let _ = std::fs::create_dir_all(parent);
        }
    }
    std::fs::write(path, bytes)
        .map_err(|err| format!("failed to write {}: {err}", path.display()))
}

fn run_compile(args: CompileArgs) -> Result<(), String> {
    let src = std::fs::read_to_string(&args.schema_path).map_err(|err| {
        format!("failed to read {}: {err}", args.schema_path.display())
    })?;
    let report = compile_schema(&src).map_err(|err| err.to_string())?;
    validate_manifest_capabilities(&report.manifest, args.profile.as_deref())?;
    let manifest_bytes = report
        .manifest
        .encode()
        .map_err(|err| format!("manifest error: {err}"))?;

    let status_to_stderr = args.manifest_stdout || args.out_path.is_none();
    match &args.out_path {
        Some(path) => {
            write_bytes(path, report.generated_rust.as_bytes())?;
            let message = format!(
                "Generated {} ({} models) -> {}",
                args.schema_path.display(),
                report.manifest.tables.len(),
                path.display()
            );
            if args.manifest_stdout {
                eprintln!("{message}");
            } else {
                println!("{message}");
            }
        }
        None if !args.manifest_stdout => print!("{}", report.generated_rust),
        None => {}
    }

    if let Some(path) = &args.manifest_out {
        write_bytes(path, &manifest_bytes)?;
        let message = format!(
            "Generated manifest for {} ({} tables, {} capabilities, fingerprint {:08x}) -> {}",
            args.schema_path.display(),
            report.manifest.tables.len(),
            report.manifest.capabilities.len(),
            report
                .manifest
                .fingerprint()
                .map_err(|err| format!("manifest error: {err}"))?,
            path.display()
        );
        if status_to_stderr {
            eprintln!("{message}");
        } else {
            println!("{message}");
        }
    }

    if args.manifest_stdout {
        use std::io::Write;
        std::io::stdout()
            .write_all(&manifest_bytes)
            .map_err(|err| format!("failed to write manifest to stdout: {err}"))?;
    }
    Ok(())
}

fn parse_manifest_validate_args(args: &[String]) -> Result<(PathBuf, Option<String>), String> {
    let mut path: Option<PathBuf> = None;
    let mut profile: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--profile" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --profile".to_string())?;
                profile = Some(val.clone());
            }
            "-h" | "--help" => {
                print_usage();
                process::exit(0);
            }
            other if other.starts_with('-') => {
                return Err(format!("unknown argument: {other}"));
            }
            arg => {
                if path.is_some() {
                    return Err(format!("unexpected extra argument: {arg}"));
                }
                path = Some(PathBuf::from(arg));
            }
        }
        i += 1;
    }
    let path = path.ok_or_else(|| "missing <manifest> path".to_string())?;
    Ok((path, profile))
}

struct ManifestMigrateArgs {
    path: PathBuf,
    out: Option<PathBuf>,
    json: bool,
}

fn parse_manifest_migrate_args(args: &[String]) -> Result<ManifestMigrateArgs, String> {
    let mut path: Option<PathBuf> = None;
    let mut out: Option<PathBuf> = None;
    let mut json = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--out" => {
                i += 1;
                out = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| "missing value for --out".to_string())?,
                ));
            }
            "--json" => json = true,
            "-h" | "--help" => {
                print_usage();
                process::exit(0);
            }
            other if other.starts_with('-') => {
                return Err(format!("unknown argument: {other}"));
            }
            arg => {
                if path.is_some() {
                    return Err(format!("unexpected extra argument: {arg}"));
                }
                path = Some(PathBuf::from(arg));
            }
        }
        i += 1;
    }
    let path = path.ok_or_else(|| "missing <manifest> path".to_string())?;
    Ok(ManifestMigrateArgs { path, out, json })
}

fn run_manifest_migrate(args: &[String]) -> Result<(), String> {
    let parsed = parse_manifest_migrate_args(args)?;
    let bytes = std::fs::read(&parsed.path)
        .map_err(|err| format!("failed to read {}: {err}", parsed.path.display()))?;
    let (migrated, report) =
        AxionManifest::migrate(&bytes).map_err(|err| format!("manifest error: {err}"))?;
    if let Some(out) = &parsed.out {
        write_bytes(out, &migrated)?;
    }
    let manifest =
        AxionManifest::decode(&migrated).map_err(|err| format!("manifest error: {err}"))?;
    if parsed.json {
        let steps: Vec<String> = report
            .applied
            .iter()
            .map(|step| {
                format!(
                    "{{\"from\":{},\"to\":{},\"description\":\"{}\"}}",
                    step.from_version,
                    step.to_version,
                    step.description.replace('\\', "\\\\").replace('"', "\\\"")
                )
            })
            .collect();
        println!(
            "{{\"manifest\":\"{}\",\"original_version\":{},\"current_version\":{},\"steps\":[{}],\"tables\":{},\"fingerprint\":\"{:08x}\"}}",
            parsed.path.display().to_string().replace('\\', "\\\\").replace('"', "\\\""),
            report.original_version,
            report.current_version,
            steps.join(","),
            manifest.tables.len(),
            manifest
                .fingerprint()
                .map_err(|err| format!("manifest error: {err}"))?
        );
    } else {
        println!(
            "Manifest migrated: {} (format v{} -> v{}, {} step(s), {} tables, fingerprint {:08x}){}",
            parsed.path.display(),
            report.original_version,
            report.current_version,
            report.applied.len(),
            manifest.tables.len(),
            manifest
                .fingerprint()
                .map_err(|err| format!("manifest error: {err}"))?,
            parsed
                .out
                .as_ref()
                .map(|path| format!(" -> {}", path.display()))
                .unwrap_or_default()
        );
    }
    Ok(())
}

fn run_manifest_command(args: &[String]) -> Result<(), String> {
    let Some(action) = args.first() else {
        return Err(
            "usage: axion manifest validate <manifest> [--profile <list>] | migrate <manifest> [--out <file>] [--json]"
                .to_string(),
        );
    };
    if matches!(action.as_str(), "-h" | "--help") {
        print_usage();
        return Ok(());
    }
    match action.as_str() {
        "validate" => run_manifest_validate(&args[1..]),
        "migrate" => run_manifest_migrate(&args[1..]),
        other => Err(format!("unknown manifest subcommand: {other}")),
    }
}

fn run_manifest_validate(args: &[String]) -> Result<(), String> {
    let (path, profile) = parse_manifest_validate_args(args)?;
    let bytes = std::fs::read(&path)
        .map_err(|err| format!("failed to read {}: {err}", path.display()))?;
    let manifest =
        AxionManifest::decode(&bytes).map_err(|err| format!("manifest error: {err}"))?;
    validate_manifest_capabilities(&manifest, profile.as_deref())?;
    println!(
        "Manifest OK: {} ({} tables, {} capabilities, schema_version {}, fingerprint {:08x})",
        path.display(),
        manifest.tables.len(),
        manifest.capabilities.len(),
        manifest.schema_version,
        manifest
            .fingerprint()
            .map_err(|err| format!("manifest error: {err}"))?
    );
    Ok(())
}

fn parse_schema_apply_args(
    args: &[String],
) -> Result<(PathBuf, PathBuf, Option<String>), String> {
    let mut data_dir: Option<PathBuf> = None;
    let mut manifest: Option<PathBuf> = None;
    let mut profile: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --data-dir".to_string())?;
                data_dir = Some(PathBuf::from(val));
            }
            "--manifest" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --manifest".to_string())?;
                manifest = Some(PathBuf::from(val));
            }
            "--profile" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "missing value for --profile".to_string())?;
                profile = Some(val.clone());
            }
            "-h" | "--help" => {
                print_usage();
                process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }
    let manifest = manifest.ok_or_else(|| "missing --manifest <file>".to_string())?;
    // Match `serve`'s default directory when --data-dir is omitted.
    let data_dir = data_dir.unwrap_or_else(|| PathBuf::from("./axion_data"));
    Ok((data_dir, manifest, profile))
}

fn run_schema_command(args: &[String]) -> Result<(), String> {
    let Some(action) = args.first() else {
        return Err(
            "usage: axion schema apply --data-dir <dir> --manifest <file> [--profile <list>]"
                .to_string(),
        );
    };
    if matches!(action.as_str(), "-h" | "--help") {
        print_usage();
        return Ok(());
    }
    if action != "apply" {
        return Err(format!("unknown schema subcommand: {action}"));
    }
    let (data_dir, manifest_path, profile) = parse_schema_apply_args(&args[1..])?;
    let bytes = std::fs::read(&manifest_path)
        .map_err(|err| format!("failed to read {}: {err}", manifest_path.display()))?;
    let manifest =
        AxionManifest::decode(&bytes).map_err(|err| format!("manifest error: {err}"))?;
    let profile = profile.as_deref().unwrap_or("embedded");
    let mut db = Axion::open_with_profile(&data_dir, profile).map_err(|err| err.to_string())?;
    db.apply_manifest(&manifest).map_err(|err| err.to_string())?;
    db.checkpoint().map_err(|err| err.to_string())?;
    println!(
        "Applied manifest {} ({} tables, fingerprint {:08x}) to {} [profile: {}]",
        manifest_path.display(),
        manifest.tables.len(),
        manifest
            .fingerprint()
            .map_err(|err| format!("manifest error: {err}"))?,
        data_dir.display(),
        db.profile().source()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_serve_args_accepts_admin_flags_and_rejects_missing_values() {
        let args: Vec<String> = [
            "--addr",
            "127.0.0.1:6543",
            "--admin-addr",
            "127.0.0.1:9090",
            "--admin-token",
            "secret",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let cfg = serve::parse_serve_args(&args).unwrap();
        assert_eq!(cfg.addr, "127.0.0.1:6543");
        assert_eq!(cfg.admin_addr.as_deref(), Some("127.0.0.1:9090"));
        assert_eq!(cfg.admin_token.as_deref(), Some("secret"));

        let missing = serve::parse_serve_args(&["--admin-addr".to_string()]);
        assert!(missing.unwrap_err().contains("missing value for --admin-addr"));
        let missing = serve::parse_serve_args(&["--admin-token".to_string()]);
        assert!(missing.unwrap_err().contains("missing value for --admin-token"));
        let unknown = serve::parse_serve_args(&["--bogus".to_string()]);
        assert!(unknown.unwrap_err().contains("unknown argument"));
    }
}
