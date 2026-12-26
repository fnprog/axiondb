# Operations, Security & Multi-Tenancy (First Slice)

This slice adds enterprise-style controls to `axion-pgwire`, `axion-metrics`, and `axion-cli`.

## API Keys & Tenant Tokens

- Key format: `axk_<id>_<base64url(32-byte secret)>`; ids are 1..=64 chars of `[A-Za-z0-9.-]`.
- Storage: `ApiKeyStore` keeps only a 16-byte salt and PBKDF2-HMAC-SHA256 hash per key; verification uses constant-time comparison. `list()`/`to_json()` expose metadata only.
- Spec (`ApiKeySpec`): `user`, `role` (`PgRole::ReadOnly`/`ReadWrite`/`Admin`), optional `id` (otherwise deterministic `key-000001` sequence), `tenant`, `claims`, `tables`, `indexes`, `created_at`, `expires_at`.
- Scopes: empty `tables`/`indexes` means unrestricted; otherwise entries match case-insensitively by exact name, `*`, or `prefix*`. DDL/DML/SELECT table refs and CREATE/DROP INDEX names are checked by `check_session_sql_permission`.
- Lifecycle: `ApiKeyStore::revoke(id)` blocks new connections and causes subsequent SQL on existing authenticated sessions to fail with SQLSTATE `42501` (revoked/expired/unknown key); expiry is checked at authentication and on each query; `list()`, `get(id)`.
- PGWire startup: authenticated through `api_key` or `tenant_token` startup parameters (`PgClient::connect_with_api_key`, `PgClient::connect_with_tenant_token`), alongside existing SCRAM-SHA-256 and TLS. If only API keys are configured (no SCRAM users), auth is required.

## RLS & Tenant Isolation

- Existing `with_row_policy(user, table, column, value)` remains.
- `with_claim_row_policy(claim, table, column)` adds `table.column = claims[claim]` when the session has that claim (API-key claims and `tenant`).
- `with_tenant_policy(table, column)` requires the `tenant` claim for that table and injects `table.column = tenant`; sessions without a tenant are denied (`42501`). Tenantless `Admin` sessions bypass tenant filters to manage schema.
- API keys created with `tenant` populate the `tenant` claim and can be used via `tenant_token`; other keys presented as tenant tokens are rejected.

## Quotas

`axion_metrics::QuotaRegistry` tracks deterministic `queries`, `rows`, and `bytes` counters per subject. `PgServerConfig` configures:
- `with_quota(subject, QuotaLimits)` (API-key user, or `tenant:<tenant>` for tenant keys),
- `with_tenant_quota(tenant, QuotaLimits)`,
- `with_role_quota(PgRole, QuotaLimits)`.

Effective limits take the component-wise minimum of matching role, tenant, and subject limits. `consume` atomically checks and charges; rejections leave counters unchanged. PGWire rejects with SQLSTATE `53400` (`configuration_limit_exceeded`), writes an audit failure `53400: quota exceeded ...`, and increments `pgwire_quota_rejections_total{subject,resource}`. Reset via `server.quotas().reset(subject)` / `reset_all()` or admin HTTP.

Persistence: `QuotaRegistry::persist_json(env, path)` / `load_json(env, path)` and `persist_json_file` / `load_json_file` store usage plus subject/tenant/role limits as deterministic JSON (corrupt files fail closed). `PgServerConfig::with_quota_file(path)` loads at startup, persists immediately on admin/API resets, and persists on periodic dirty flush (`state_flush_interval_ms`), `PgServer::flush_ops_state()`, or graceful shutdown. `consume` marks the registry dirty but does not write on every query; periodic flush skips clean quota state so idle servers do not rewrite the file.

## Durable Audit & Metrics State

- `AuditLog`: `load_jsonl`/`load_jsonl_file`/`load_jsonl_str`, `append_jsonl`/`append_jsonl_file`, and `persist_jsonl`/`persist_jsonl_file`; `PgServerConfig::with_audit_file(path)` appends each audit record durably (append + fsync) and rewrites atomically on shutdown/flush. Corrupt JSONL fails startup closed.
- Bounded audit memory: `AuditLog::with_max_entries(n)` / `set_max_entries(Some(n))` and `PgServerConfig::with_audit_max_entries(n)` (`audit_max_entries`) keep only the newest `n` records in memory (a ring with `seq` continuing monotonically; `evicted` counts dropped in-memory records). With an `audit_file`, every record is still appended durably and a bounded flush never truncates historical lines (it only appends any missing retained tail records). The library default is unlimited (existing semantics/tests); `axion serve` defaults `audit_max_entries` to `10000`, and `axion-loadtest` embedded servers use the same production default. Values must be `> 0`.
- `Metrics`: existing `persist_json`/`load_json` over HAL plus `persist_json_file`/`load_json_file` and `PgServerConfig::with_metrics_file(path)`. Metrics track a dirty bit on counter/gauge changes and are flushed periodically when dirty, on `PgServer::flush_ops_state_if_dirty()`, on explicit flush, and on graceful shutdown, not on every counter update.
- `PgServer::flush_ops_state()` persists every configured component (API keys, audit, quota, metrics) atomically; it is also called at the end of `serve_with_shutdown`. `flush_ops_state_if_dirty()` writes only configured dirty components and returns whether any write was attempted; explicit flush/reset semantics are unchanged.
- `PgServerConfig::with_state_flush_interval(Duration)` (or field `state_flush_interval`) enables a polled periodic dirty flush in `serve_loop` while serving; `None` or zero disables it (library default `None`; `axion serve` CLI default `5000` ms, max `86400000`). Periodic flush errors are logged to stderr and counted in `pgwire_ops_state_flush_errors_total` without stopping the server; a dirty component stays dirty so the next interval retries.
- Clean audit/quota/metrics state is not rewritten by periodic flush; audit is already synchronously appended per record (dirty only if an append failed and needs atomic rewrite). `GET /config` exposes `audit_dirty`, `quotas_dirty`, and `metrics_dirty`.
- Performance semantics: API-key create/revoke and per-record audit appends are synchronous fsync writes (audit writes do not rewrite the full file; shutdown flush does). Quota usage and metrics are in memory and are flushed periodically when dirty (bounded by `state_flush_interval_ms`) or at shutdown. A hard crash can lose up to roughly the configured interval plus the in-flight flush for quota/metrics; API keys/audit are synchronous; QoS/session runtime state is never persisted unless noted.

## Server Lifecycle, Limits & Admin Hardening

`PgServerConfig` builders: `with_max_connections(n)` (excess connections receive a PostgreSQL `53300 too many connections` error and close, incrementing `pgwire_connections_rejected_total{reason="max_connections"}`), `with_max_pending_queries(n)` (bound queued/pending queries waiting for the group committer; default `1024`, must be `> 0`), `with_audit_max_entries(n)`, `with_read_timeout(d)`, `with_write_timeout(d)`, `with_idle_timeout(d)` (idle timeout is applied as a read timeout combined with `read_timeout` using the smaller value), `with_shutdown_grace(d)`, `with_state_flush_interval(d)` (periodic dirty-state flush; `0` disables), and state path builders `with_api_keys_file`, `with_audit_file`, `with_quota_file`, `with_metrics_file`.

Backpressure/overload protection: each connection has at most one outstanding query, and the group committer queue plus the in-flight batch is capped by `max_pending_queries` (default `1024`). Excess queries fail fast with SQLSTATE `53300` (`too many pending queries; query queue full ...`), write an audit failure, and increment `pgwire_query_queue_rejections_total{reason="queue_full",class="low|normal|high"}` plus `pgwire_query_errors_total`. Jobs drain in bounded FIFO batches (max 64 per engine lock hold), then execute high service class first within the batch, so every queued connection/session makes progress and no single connection can queue multiple jobs. Slow queries/backups holding the engine lock fill the queue, then reject excess without spawning extra work; once the lock releases the queue drains and recovers. Caps are immutable across SIGHUP (`max_pending_queries`, `audit_max_entries`).

Connection/queue metrics: `pgwire_connections_active` gauge, `pgwire_connections_limit` gauge (`0` means unlimited), `pgwire_connections_total` counter, `pgwire_connections_rejected_total{reason="max_connections"}`, `pgwire_query_queue_depth` gauge (queued + accepted in-flight pending queries), `pgwire_query_queue_limit` gauge, and `pgwire_query_queue_rejections_total{reason,class}`. `GET /config` also exposes `max_pending_queries`, `query_queue_depth`, `audit_max_entries`, `audit_entries`, and `audit_entries_evicted`.

`PgServer::serve_with_shutdown(Arc<AtomicBool>)` polls a nonblocking listener (5 ms sleep when idle), stops accepting when the flag is set, drains active handlers up to `shutdown_grace` (default 5 s; handlers still blocked beyond the grace are detached), flushes operational state, and returns. `serve_forever()` keeps the legacy blocking behavior. `axion serve --sync-addr` runs `axion-sync-server` under the same shutdown flag: its accept loop stops, SSE streams wake within ~100 ms, and `SyncServer::stop()` drains active handlers for up to 2 s before detaching; the sync `RowStore` is separate from `TableEngine` and is not flushed by SQL checkpoints/online backup. The admin HTTP server sets 5 s read/write timeouts, bounds request headers and `Content-Length` bodies to 8 KiB each, and caps concurrent admin connections at 64 (excess return `503`).

## Admin HTTP/JSON & SQL Introspection

`server.spawn_admin_http_server("127.0.0.1:9090")` (plain HTTP by default; configure
`PgServerConfig::with_admin_tls(cert_pem, key_pem)` or CLI `admin_tls_cert`/`admin_tls_key`
to wrap accepted admin streams with rustls and serve HTTPS):

| Method | Path | Purpose |
| --- | --- | --- |
| GET | `/health` | `{"status":"ok"}` (always open) |
| GET | `/metrics` | Structured metrics JSON |
| GET | `/metrics/prometheus` | Prometheus text exposition (`text/plain; version=0.0.4`) |
| GET | `/config` | Safe config summary (no secrets) |
| GET | `/audit` | `{"entries":[...]}` audit trail |
| GET | `/keys` | API-key metadata list (no secrets/hashes) |
| POST | `/keys` | Mint scoped API key from JSON (`201`; secret returned once, never audited) |
| GET | `/quotas` | Quota usage and configured limits JSON |
| GET | `/qos` | QoS policies and active sessions JSON |
| POST | `/keys/{id}/revoke` | Revoke key (404 if missing) |
| POST | `/quotas/reset` | Reset all counters |
| POST | `/quotas/{subject}/reset` | Reset one subject (URL-decoded) |
| GET | `/backups` | Online backup repository manifests (when configured) |
| POST | `/backups` | Create online backup (`{"incremental":true\|false,"async":true\|false}`; 201/202) |
| GET | `/backups/jobs`, `/backups/jobs/{id}` | Background online-backup job list/detail with progress |
| POST | `/backups/jobs/{id}/cancel` | Cooperative cancel of queued/running backup job |
| POST | `/qos/cancel/{id}`, `/qos/clear/{id}`, `/qos/cancel-all` | Cancel/clear QoS sessions |

Authentication is enabled when `with_admin_token(token)` (legacy full-access) or scoped `with_admin_token_scoped`/`with_admin_token_entry` entries are configured. All endpoints except `/health` then require `Authorization: Bearer <token>`; a missing or wrong token returns `401` JSON (`{"error":"unauthorized"}`), and a valid token lacking the route scope returns `403` JSON (`{"error":"forbidden"}`). All configured tokens are compared with constant-time equality in deterministic config order without early exit; duplicate tokens are rejected at bind/reload, and token values are never logged or audited. Malformed request lines/bodies/fields return `400` (duplicate id `409`, oversized body `413`, persistence failure `500`); wrong methods `405`; unknown paths `404`.

Admin scopes (`AdminScopes` std-only bitflags; JSON names additive):

| Scope | Routes |
| --- | --- |
| `read` | `GET /metrics`, `/metrics/prometheus`, `/config`, `/audit`, `/keys`, `/quotas`, `/qos`, `/backups`, `/backups/jobs`, `/backups/jobs/{id}` |
| `keys` | `POST /keys`, `POST /keys/{id}/revoke` |
| `ops` | `POST /quotas/reset`, `POST /quotas/{subject}/reset`, `POST /qos/cancel/{id}`, `POST /qos/clear/{id}`, `POST /qos/cancel-all` |
| `backup` | `POST /backups`, `POST /backups/jobs/{id}/cancel` |
| `full` / `admin` | all of the above (legacy `admin_token` is equivalent to full) |

Scoped tokens can be supplied inline (`admin_tokens` JSON array with `token`, `scopes`, optional `label`), from a file (`admin_tokens_file` JSON array, or per-entry `token_file`), or from the environment (per-entry `token_env`; legacy `admin_token_file`/`admin_token_env` also work). Example:

```json
"admin_tokens": [
  {"token": "READ_TOKEN_FROM_SECRET_MANAGER", "scopes": ["read"], "label": "monitoring"},
  {"token_env": "AXION_KEYS_TOKEN", "scopes": ["keys"], "label": "key-ops"}
]
```

CLI flags: `--admin-token`, `--admin-token-file`, `--admin-token-env`, `--admin-tokens-file`, and repeatable `--admin-readonly-token` (adds a `read`-scoped token). Each admin token entry must resolve to a non-empty token with at least one scope; unknown scopes, duplicates, and conflicting sources fail before bind. Admin tokens are compared by hashing both sides to fixed-length SHA-256 digests before constant-time comparison (timing independent of token length, no early exit across entries). Admin HTTP responses include `X-Content-Type-Options: nosniff`, `Cache-Control: no-store`, `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`, and a restrictive `Content-Security-Policy`; malformed/duplicate headers, conflicting Content-Length, Transfer-Encoding, control characters, and oversized headers/bodies are rejected. Audit records for admin mutations (key create/revoke, backup create/cancel, quota reset, QoS cancel/clear/cancel-all) and denials use `admin:<label>` as the audit user (default labels `legacy`/`token-N`, never the token), mark `success` true/false, and metrics count every admin response in `pgwire_admin_requests_total{route,status}` with normalized route templates and numeric HTTP status.

SQL introspection over PGWire simple query: `SHOW API_KEYS` (admin only, SQLSTATE `42501` otherwise) lists key metadata; `SHOW QUOTAS` lists the caller's subject/limits (admin sees all subjects).

Admin TLS is enabled with `with_admin_tls(cert_pem, key_pem)` or paired `admin_tls_cert`/`admin_tls_key` (`admin_addr` required); plaintext remains default when unset. Online backup jobs hold the engine lock only for snapshot staging (WAL sync, metadata/catalog capture, SST hardlink/copy, mutable manifest/WAL copy); blob copy/encryption/manifest commit runs outside the lock while SQL executes (legacy lock-held copy fallback when staging is unavailable). Job history is bounded by `online_backup_max_jobs` (default 100) and persisted atomically (mode `0600` Unix) when `online_backup_jobs_file` is configured: loaded at bind, corrupt state fails closed, in-progress records restore as terminal failed with an interruption note. Configured via `online_backup_repo`/`_prefix`/`_incremental`/`_async`/`_max_jobs`/`_jobs_file`/`_key_*`; see `docs/backup.md` for body/response details.

CLI: `axion serve --admin-addr 127.0.0.1:9090 --admin-token secret`.

Failed-login protection is enabled by default per username across PGWire connections (`auth_max_failures` default 10 within `auth_failure_window_secs` default 300, then `auth_lockout_secs` default 30; `auth_max_failures=0` disables). Successful login clears the counter; locked-out attempts are rejected with SQLSTATE `28000` before credential verification, audited (`too many failed authentication attempts`), and counted in `pgwire_auth_rate_limited_total{method}` / `pgwire_auth_lockouts_total{method}` alongside `pgwire_auth_failures_total{method}`. CLI flags: `--auth-max-failures`, `--auth-failure-window-secs`, `--auth-lockout-secs`. These limits are immutable across SIGHUP reload (restart required).

Credential/key file permission checks match `user_file`: on Unix, `user_file`, `data_key_file`, `ha_key_file` (and offline `--data-key-file`/`--old-data-key-file`/`--new-data-key-file`/`--old-ha-key-file`/`--new-ha-key-file`/`axion-ha state` key flags), `jwt_hs256_secret_file`, `jwks_file`, `tls_key`, `admin_tls_key`, `admin_token_file`, `admin_tokens_file`/per-entry `token_file`, `ldap_tls_client_key`, `online_backup_key_file`, `api_keys_file` (existing), and backup/DR key files must be regular files with no group/world permission bits (`chmod 600`); failures are reported before bind/read without exposing contents. Secret-bearing Debug implementations (`ServeConfig`, `ServeAdminTokenSpec`, `PgAuthConfig`, `LdapConfig`/`StaticUser`, `SqlHttpConfig`, DR configs) redact passwords/tokens/keys.

`axion serve --config <json>` exposes the builders above plus `admin_token`/
`admin_token_file`/`admin_token_env`/`admin_tokens`/`admin_tokens_file`, `admin_tls_cert`,
`admin_tls_key`, `api_keys_file`, `audit_file`, `audit_max_entries`, `quota_file`,
`metrics_file`, `state_flush_interval_ms`, `max_connections`, `max_pending_queries`,
`read_timeout_ms`, `write_timeout_ms`,
`idle_timeout_ms`, `shutdown_grace_ms`, OIDC transport keys (`oidc_tls_ca_file`,
`oidc_system_roots`, `oidc_http_proxy`, `oidc_https_proxy`,
`oidc_background_refresh_secs`), LDAP (`ldap_*` fields listed above), and `online_backup_*`
keys (including `online_backup_async`/`online_backup_max_jobs`/`online_backup_jobs_file`) as strict JSON keys and
mirroring CLI flags (`--admin-token`, `--admin-token-file`, `--admin-token-env`,
`--admin-tokens-file`, repeatable `--admin-readonly-token`, `--admin-tls-cert`,
`--admin-tls-key`, `--api-keys-file`, `--audit-file`, `--audit-max-entries`,
`--quota-file`, `--metrics-file`, `--state-flush-interval-ms`, `--max-connections`,
`--max-pending-queries`, `--read-timeout-ms`, `--write-timeout-ms`,
`--idle-timeout-ms`, `--shutdown-grace-ms`,
`--auth-max-failures`, `--auth-failure-window-secs`, `--auth-lockout-secs`,
`--online-backup-async`, `--online-backup-max-jobs`, `--online-backup-jobs-file`, the
`--oidc-*` flags, and the `--ldap-*` flags). Types/ranges
are validated before bind; state paths are unique/non-empty/regular and their existing
parents must be directories. On Unix `axion serve` installs a std-only SIGINT/SIGTERM
handler and drives `serve_with_shutdown`, flushing state before exit 0; non-Unix builds
rely on default process termination. On Unix `SIGHUP` re-reads the same config file and
atomically reloads PGWire TLS (`tls_cert`/`tls_key`/`require_tls`), admin TLS
(`admin_tls_cert`/`admin_tls_key`), SCRAM `users`/`user_file`, JWT/OIDC settings, all LDAP
settings/credentials/TLS files, and `admin_token`/`admin_tokens` (including re-reading
`admin_token_file`/`admin_token_env`/`admin_tokens_file` and per-entry token files/env)
for new connections/admin requests (`PgServer::reload_config` now swaps the authenticator
slot); existing connections keep their old snapshot. Invalid reloads or changes to
immutable keys (`addr`, `data_dir`, `admin_addr`, maintenance/state-flush/timeout settings,
`max_connections`, `max_pending_queries`, `audit_max_entries`, auth rate-limit settings,
state/backup paths, online-backup async/max-jobs/jobs-file/key/cipher/KMS settings,
data key/cipher/FIPS mode) log an error and keep the previous configuration active. See `README.md` and
`docs/deployment.md` for the full schema and production runbook.

## Known Limitations

- Persistence is configured per component/path; without a configured path keys/quota/audit/metrics remain in memory. API-key/audit writes are synchronous per mutation (latency/throughput tradeoff); quota/metrics require periodic (`state_flush_interval_ms`)/explicit/shutdown flush for crash durability and can lose up to roughly one interval on a hard crash. `flush_ops_state()` on shutdown rewrites the full audit JSONL atomically when no records were evicted from the ring; with `audit_max_entries` eviction, historical `audit_file` lines are preserved and only missing retained tail records are appended. QoS policy/session runtime state remains in memory; it is not covered by these state files. Unbounded `audit_max_entries` (library default) or a huge value can grow memory with query volume; keep the CLI default `10000` or lower in production.
- Revoking a key blocks new logins and rejects subsequent SQL on existing authenticated API-key sessions with SQLSTATE `42501` (revoked/expired/unknown key); the TCP connection itself remains until closed.
- Shutdown drain is bounded; an active handler still blocked in a long query beyond `shutdown_grace` is detached and may finish after `serve_with_shutdown` returns (configure socket timeouts to bound this). SQL HTTP and analytics listeners drain active connection handlers for up to their 5 s `drain_timeout` before their accept loops return.
- Backpressure bounds queued/in-flight pending queries and in-memory audit entries, but each accepted client connection still uses one thread; pair `max_pending_queries` with `max_connections`, socket timeouts, and QoS limits to bound connection/thread memory. There is no server-side retry queue: clients decide whether to retry transient conflicts (`40001`) or overload (`53300`). SQL execution remains serialized under the single engine mutex; group commit batches WAL syncs and reduces per-query metric/audit overhead, but read parallelism requires an engine-level concurrency refactor (not included).
- OS-file persistence APIs use temp+fsync+rename; HAL `Environment` persistence relies on the environment's rename semantics and does not enforce POSIX file modes. File permissions (`0600`) apply to OS files on Unix.
- SQL table/index scope extraction is lexical and conservative (CTE names are skipped); unusual SQL or schema-qualified/index cases should use `*`/wildcards or be reviewed.
- Rows/bytes quota charges happen after statement execution; a rejected response may follow an already-executed write. Query quota is charged before execution.
- Roles are the static `ReadOnly`/`ReadWrite`/`Admin` model; per-operation grant tables are not implemented.
- Admin HTTP is synchronous std-only with one request per connection, 5 s read/write timeouts, 8 KiB header/body limits, a 64-connection concurrency cap, optional rustls TLS (`with_admin_tls`/`admin_tls_cert`/`admin_tls_key`; plaintext remains the default), and route-level scope authz (`read`/`ops`/`keys`/`backup`/`full`) for admin bearer tokens. There are no per-resource or per-key ACLs, and token labels are operator-supplied or default `token-N`; token comparison hashes both sides before constant-time comparison (independent of length); admin failed-auth attempts are rate-limited/locked out per peer IP using the same `auth_max_failures`/`auth_failure_window_secs`/`auth_lockout_secs` settings (in-memory per process; locked peers get `429` with `retry_after` and an audit record). On TLS admin listeners, over-cap connections are closed instead of receiving a plaintext 503.
- Online backups hold the engine lock only for snapshot staging (WAL flush/sync, metadata/catalog capture, SST hardlink/copy fallback, mutable manifest/WAL copy) and reject active transactions; blob copy/encryption/commit runs outside the lock with a lock-held legacy fallback when staging is unavailable. Job history is bounded by `online_backup_max_jobs` and persisted only when `online_backup_jobs_file` is configured (atomic JSON, corrupt state fails bind closed, in-progress jobs restore as failed with an interruption note); cancel is cooperative between files/blobs, there is no durable job queue or resumable cancel, and scheduling is external (curl/systemd timer).
- The remote DR agent (`axion-dr-agent`) is asynchronous backup-repository replication with optional TLS/mTLS, token file/env sources, epoch/fence metadata, and optional advisory `flock` lease-gated auto-promotion; it is not quorum/consensus HA or synchronous SQL/WAL streaming, RPO is bounded by backup cadence + poll/transfer time, and critical failover needs external fencing and manual promotion.
- Profile-driven HA: `axion serve --profile server,ha` or `--profile cluster` requires complete HA configuration and starts HA via the same validated path as `--ha-*`; missing/partial config fails closed before bind (no implicit single-node HA default), while the legacy `server` profile with explicit `--ha-*` flags is preserved. `--profile cluster` with sharded options (`cluster_http_addr` and/or `cluster_pg_addr`, `cluster_shard_count`/`cluster_shard_dirs`, `cluster_data_dir`, `cluster_coordinator_dirs`, optional `cluster_control_*`/`cluster_shard_replicas`) starts the dedicated sharded frontend(s) over `SqlShardCluster` (SQL HTTP reuses `sql_http_token*`/`sql_http_read_only`/`sql_http_max_*` and is TLS-only when `tls_cert`/`tls_key` are configured; PGWire reuses SCRAM/TLS/JWT/LDAP/RBAC/QoS/timeouts and rejects RLS/tenant policies fail-closed; no HA/admin/sync/encrypted shards/online backup; graceful SIGINT/SIGTERM drain/checkpoint then control-node stop; no SIGHUP reload). Optional networked control plane (`cluster_control_addr`/`cluster_node_id`/`cluster_peers`/`cluster_token*`/`cluster_control_data_dir`) runs the deterministic std-TCP Raft metadata/journal group over `axion-consensus`/`OsEnv`: quorum writes, quorum-confirmed barrier reads, leader election/failover, persisted log/snapshots, snapshot-install metadata catch-up (`InstallSnapshot` materializes the replicated metadata state before suffix entries), and quorum-loss fail-closed; it authenticates frames with an optional constant-time shared token (non-loopback listener/peers need a token) and replicates membership metadata, routing table, 2PC intents/decisions and txn high-water; configuring `tls_cert`/`tls_key` also makes the control-plane listener, peer RPCs and clients TLS-only with certificate verification against `cluster_tls_ca` (or system roots; `--cluster-tls-ca`), and the same TLS config secures shard replication/replica listeners; `axion cluster status --addr ... [--token*] [--tls-ca <pem>] [--tls-server-name <name>] [--json]` prints topology/leader/epoch/journal diagnostics. Without a control plane, coordinator replication remains local mirrored journal dirs (majority quorum/failover API). Optional bounded synchronous shard replication (`cluster_shard_replicas` `shard=addr` entries, `cluster_replica_token*`, `axion cluster replica --shard N --addr ... --data-dir ... [--tls-cert <pem> --tls-key <pem>]`) captures per-shard WAL frames after mutations and requires a majority of configured replicas + primary before success, bootstraps behind replicas from CRC32C snapshots on the next mutation, fails closed on quorum loss (local mutation may remain applied), serves no replica SQL reads, and uses manual promotion by stopping the replica and using its data dir as a primary shard dir; it is not automatic shard election or background replication. Sharded PGWire supports simple+extended queries/params, text/CSV `COPY TO/FROM` (including within buffered transactions), quoted table/column identifiers, and per-connection buffered explicit `BEGIN`/`COMMIT`/`ROLLBACK` committed atomically through shard-local/2PC transactions (committed reads; `SAVEPOINT`/`ROLLBACK TO`/`RELEASE` support buffered DML savepoints including recovering an aborted transaction; DDL-only CREATE/DROP transactions commit atomically across shards; mixing DDL with DML or reading pending DDL is rejected; no mixed DDL+DML/MVCC isolation); unsupported/conflict/permission/aborted errors map to SQLSTATE `0A000`/`40001`/`42501`/`25P02` (common router SQL errors mapped heuristically); sharded PGWire uses `max_connections`/timeouts/QoS but not the group-committer queue or durable ops state files; `PgBackendServer` reuses the same startup/auth/RBAC/extended-query protocol paths as `PgServer`. Online SQL row resharding is exposed through `SqlShardCluster` library APIs (`begin_reshard`/`reshard_copy_snapshot`/`reshard_cutover`/`reshard_cleanup`/`run_reshard`); staging tables require single-PK user tables and one in-flight operation; internal tables are hidden from SQL. Non-loopback `cluster_pg_addr` requires TLS+`require_tls` or `--allow-insecure`; non-loopback replica/control listeners require tokens (with TLS optional via `tls_cert`/`tls_key` + `cluster_tls_ca`, `--tls-cert`/`--tls-key`, and `--tls-ca`). Without sharded options, `cluster` remains a `server`+`ha` composition gate in serve. `axion-cli` compiles `analytics`, so `--profile server,analytics` validates; analytics serving is the facade `analytics_query`/`analytics_table_batch` plus opt-in read-only `analytics_addr`, not a hybrid planner/lakehouse-tier integration.
- Synchronous SQL HA (`axion-ha`, `axion serve --ha-*`) is the RPO-0 path: writes wait for majority/sync-replica durable apply of exact WAL frames; standbys are read-only and crash-resumable; optional TLS/mTLS authenticates/encrypts HA RPCs fail-closed; automatic log compaction checkpoints durable snapshots at the committed index/LSN and lagging standbys stream chunked CRC32C-verified snapshots then resume the tail; promotion uses majority voting and fences an old primary. Opt-in `ha_auto_election` adds heartbeat-driven standby elections with persisted terms/votes/log-up-to-date checks and majority leader leases: primaries renew leases from heartbeat/status quorum, fence on lease/quorum loss, and writes require quorum ACKs plus an active lease. 2-node auto mode is rejected; use explicit `--ha-promote`/`--ha-force-promote` with external fencing. Follower reads are local asynchronous reads; `axion-ha status` exposes `applied_index`/`applied_lsn`, `primary_last_index`/`primary_last_lsn`, `primary_contact_age_ms`, `lag_entries`, lease/election counters, and the library exposes `wait_for_index`/`wait_for_lsn`; optional `ha_read_max_staleness_ms` enforces a bounded-contact/zero-known-lag read guard but is still not linearizable. Encrypted data directories with HA are supported: the SQL engine runs under `EncryptedEnv<OsEnv>`, HA state/log/snapshot files are authenticated/encrypted at rest with domain-separated `AXHE` containers using the data key by default or a separate `ha_key_file`/`ha_key_env`, wrong keys/tampering/truncation fail closed, plaintext HA directories remain backward compatible, and offline `axion rekey` (with optional `--old-ha-key-*`/`--new-ha-key-*`) rotates keys. Dynamic membership (`HaPrimary::add_member/remove_member/drain/promote_other`, delegating `HaStandby` methods, or remote `axion-ha add-member/remove-member/drain/promote-other` over token/TLS) persists state v4 `(membership_version, members, pending_membership)` atomically and uses a single-change quorum-safe prepare/commit sequence: old-new voter majorities must acknowledge, a new/upgraded voter must be running/caught-up and ack prepare, failures/timeouts clear prepared state without activating, commits propagate via RPC plus heartbeats, and primary restart clears uncommitted pending configuration. Both manual and auto promotion checkpoint a base snapshot and a primary with no snapshot creates one on demand for lagging standbys. Packet-level tests use a std TCP link proxy/partition harness (block, delay, drop, duplicate, reorder) for 3/5-node majority/minority splits, healing, fenced old primary, drain/transfer, and membership add/remove; isolated minority standbys use pre-vote so failed campaigns do not inflate epochs and fence a healed majority. Limits: no full joint-consensus log entries, one change at a time, immutable member addresses, removed isolated nodes must be stopped/cleaned before re-add, `promote_other` targets auto-election standbys only, old fenced primaries rejoin read-only (snapshot automatically replaces unacked local frames when leader state is available), snapshots transfer in memory (512MiB cap; missing/corrupt snapshot files fail closed), HA payloads are plaintext on the wire unless TLS/mTLS is enabled, and an incomplete trailing encrypted log record fails closed. See [docs/ha.md](ha.md).
- At-rest/backup encryption supports XChaCha20-Poly1305 (default) and AES-256-GCM v2 envelopes plus an optional HTTP KMS provider with operator-attested provider/module/certificate fields; no built-in FIPS certification/validated module and no HSM client library, FIPS strict mode fails closed over raw keys/software key files. OIDC/LDAP/Kafka connector limits are detailed in `docs/enterprise.md`, `docs/cdc-connectors.md`, and `docs/deployment.md` (OIDC no revocation, LDAP SASL PLAIN over TLS only with bounded recursive referrals but no SASL EXTERNAL, Kafka at-least-once with limited transactions/no lz4-zstd/SASLprep/background heartbeat).
- PGWire failed-login limiting is per username, not per client IP and not shared across processes; it can temporarily lock a targeted account (availability tradeoff). Failed-login counters are in-memory and reset on restart. Secret/key file permission checks are Unix-only; on non-Unix only regular-file checks apply.
- Storage/backup/restore prefixes reject path separators, `.`/`..`, NUL, control characters and overlong values; `axion-sync-server` serves static files only inside the canonical static root. Sync serving production controls: optional bearer token (`sync_token`/`sync_token_file`/`sync_token_env`; every endpoint except `GET /health` requires `Authorization: Bearer`, compared as fixed-length SHA-256 digests without length/timing leaks, redacted from Debug), bounded per-peer failed-auth rate limiting/lockout (`sync_auth_max_failures` default 10 within `sync_auth_failure_window_secs` 300 then `sync_auth_lockout_secs` 30; `0` disables; state capped at 4096 entries, in-memory per process, returning `429` with `Retry-After` while locked), and optional rustls TLS (`sync_tls_cert`/`sync_tls_key`, TLS-only with no plaintext fallback; key files must be 0600). Optional mTLS adds `sync_tls_ca` + `sync_tls_require` (client certificates verified against the CA; require fails closed without CA; wrong/untrusted client cert rejected in handshake). SIGHUP / `SyncServer::reload_tls` atomically swaps sync TLS cert/key/CA/require for new connections (invalid reloads keep the previous TLS); `sync_addr`, `sync_data_dir`, `sync_static_root`, token sources, and sync auth rate-limit settings remain immutable across reload. Non-loopback `sync_addr` fails closed without a sync token or TLS (CLI still allows `--allow-insecure` as an explicit escape hatch). When `data_key_file`/`data_key_env` is configured the sync authority store and search snapshots are encrypted with `axion-crypto::EncryptedEnv` using the engine key/cipher; a mode marker `.axion-sync-encrypted` makes missing-key opens and plaintext/encrypted mix-ups fail closed (no downgrade); `axion rekey` migrates the encrypted `<data_dir>/sync` subtree (marker/authority/search) alongside engine/HA files with source/target locks, preflight marker/key validation, rollback state marker, and new-key verification (unmarked/plaintext or mismatched-key sync trees are rejected). Accepted sync rows+seq and full durable authority state (history, commit dedupe, query/subscription/CVR metadata, policies, schemas/lenses/strategies, views, parked/prepared commits) plus search snapshots are mirrored through typed declarative row writes into SQL tables `axion_sync_rows`/`axion_sync_meta`/`axion_sync_state`/`axion_sync_search`/`axion_sync_bridge_meta` (CRC32C/versioned; never client mutator/SQL replay), so they are covered by SQL checkpoints, online backups, and HA primary WAL replication. Startup verifies checksums/partial states, restores authority/state/missing search snapshots from SQL, and fails closed on corruption/divergence; mirror apply failure after acceptance leaves a durable pending retry marker, fails closed without accepting further divergent commits, and automatically reconciles on the next request/health/startup; HA standby mirrors are read-only. Limits: standalone `axion-sync-server` has no SQL mirror; sync/search endpoint frame/body limits remain 16 MiB, active sync handlers drain up to 2 s on stop then detach, sync failed-auth limiting is per peer IP/in-memory/per-process (not shared across nodes, resets on restart, single shared bearer role), mTLS verifies chains against the configured CA without OCSP/CRL or identity-to-user mapping, existing connections keep their old TLS session across reload, and `axion serve` does not default static serving to the repository root (static files resolve under `sync_data_dir` unless explicit `sync_static_root` is set).

## Second Enterprise Slice

See `docs/enterprise.md` for JWT/OIDC static key or discovery/JWKS authentication,
pluggable/LDAP simple-bind/StartTLS/LDAPS/search authenticators, KMS key providers + envelope
encryption/rotation + FIPS policy hooks, and QoS service classes/concurrency/timeout/cancellation controls.

OIDC transport now supports bounded HTTP redirects (301/302/303/307/308, max hops default 5,
HTTPS->HTTP downgrade rejection, credential stripping across authority, conditional headers
only on the same URL), HTTP(S) proxy env/config (`HTTP_PROXY`/`HTTPS_PROXY` with
`NO_PROXY` for env proxies; absolute-form for HTTP and `CONNECT` for HTTPS; `https://`
proxies use TLS-over-TLS and optional `user:pass@` basic proxy auth), CA-file/system
roots (`with_tls_ca_file`, `with_system_roots` reading `SSL_CERT_FILE` or
`/etc/ssl/certs/ca-certificates.crt`; explicit TLS config wins), mTLS client identity via
`load_client_tls_config_with_identity`/`with_tls_ca_pem_and_client_identity`, and optional
background refresh (`with_background_refresh(interval)` using wall clock, stopped/joined on
drop) plus deterministic `OidcRuntime::refresh_now(now)`. `axion serve` wires these as
`oidc_tls_ca_file`, `oidc_system_roots`, `oidc_http_proxy`/`oidc_https_proxy`, and
`oidc_background_refresh_secs` (all reloadable on SIGHUP). Limits: no HTTP/2 or
certificate revocation checks; in-process cache only.

LDAP now supports SASL PLAIN bind over StartTLS/LDAPS (`with_sasl_plain()`, `ldap_sasl: "plain"`; plaintext transport is refused), RFC 4514 DN escaping for `{user}` in `bind_dn_template`, RFC 2696 paged results (`with_page_size`, cookie following with
`max_search_entries` default 1024 and `max_search_pages` default 64), compound BER filters
(AND/OR/NOT, equality/present/substring/>=/<=/~=, escaped values, depth <= 32, input <= 16 KiB),
and optional `SearchResultReference` referral following (`with_follow_referrals(true)`,
`ldap://`/`ldaps://`, max 8 per response, bounded recursive hops with loop detection,
anonymous bind with credentials stripped, TLS downgrade refused; disabled/ignored by
default). SASL EXTERNAL and password change remain unimplemented. `axion serve` exposes
LDAP through strict JSON/CLI fields (`ldap_url`, `ldap_base_dn`, `ldap_tls_mode`,
`ldap_tls_ca_file`, `ldap_tls_system_roots`, paired `ldap_tls_client_cert`/`ldap_tls_client_key`,
`ldap_tls_server_name`, `ldap_connect_timeout_secs`/`ldap_io_timeout_secs`,
`ldap_bind_dn_template` or `ldap_search_bind_dn`/`ldap_search_bind_password`, optional
`ldap_sasl` (`plain` over TLS only; `external` rejected),
`ldap_user_search_base`/`ldap_user_search_filter`/`ldap_user_groups_attribute`,
`ldap_group_search_base`/`ldap_group_search_filter`/`ldap_group_attribute`,
`ldap_group_roles`/`ldap_group_tenants`, `ldap_tenant_attribute`, `ldap_page_size`,
`ldap_max_search_entries`/`ldap_max_search_pages`, `ldap_follow_referrals`). Configuration
validation is fail-closed before bind (URL scheme/TLS consistency, CA or system roots for
TLS modes, paired client identity, paired search bind, filter syntax, roles/tenants, positive
timeouts/caps). `require_auth` accepts LDAP plus JWT/API keys/SCRAM. Startup auth precedence
is API key/tenant token, JWT startup token, LDAP password (pluggable authenticator), then
SCRAM password; LDAP shadows SCRAM password logins when both are configured. All LDAP fields
reload atomically on SIGHUP for new connections.
