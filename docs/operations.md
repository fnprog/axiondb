# Operations, Security & Multi-Tenancy (First Slice)

This slice adds enterprise-style controls to `axion-pgwire`, `axion-metrics`, and `axion-cli`.

## API Keys & Tenant Tokens

- Key format: `axk_<id>_<base64url(32-byte secret)>`; ids are 1..=64 chars of `[A-Za-z0-9.-]`.
- Storage: `ApiKeyStore` keeps only a 16-byte salt and PBKDF2-HMAC-SHA256 hash per key; verification uses constant-time comparison. `list()`/`to_json()` expose metadata only.
- Spec (`ApiKeySpec`): `user`, `role` (`PgRole::ReadOnly`/`ReadWrite`/`Admin`), optional `id` (otherwise deterministic `key-000001` sequence), `tenant`, `claims`, `tables`, `indexes`, `created_at`, `expires_at`.
- Scopes: empty `tables`/`indexes` means unrestricted; otherwise entries match case-insensitively by exact name, `*`, or `prefix*`. DDL/DML/SELECT table refs and CREATE/DROP INDEX names are checked by `check_session_sql_permission`.
- Lifecycle: `ApiKeyStore::revoke(id)` (revocation is checked on new connections), expiry checked against Unix seconds at authentication; `list()`, `get(id)`.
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

## Admin HTTP/JSON & SQL Introspection

`server.spawn_admin_http_server("127.0.0.1:9090")`:

| Method | Path | Purpose |
| --- | --- | --- |
| GET | `/health` | `{"status":"ok"}` (always open) |
| GET | `/metrics` | Structured metrics JSON (also includes Prometheus via `axion_metrics` exporter) |
| GET | `/config` | Safe config summary (no secrets) |
| GET | `/audit` | `{"entries":[...]}` audit trail |
| GET | `/keys` | API-key metadata list (no secrets/hashes) |
| GET | `/quotas` | Quota usage and configured limits JSON |
| POST | `/keys/{id}/revoke` | Revoke key (404 if missing) |
| POST | `/quotas/reset` | Reset all counters |
| POST | `/quotas/{subject}/reset` | Reset one subject (URL-decoded) |

If `with_admin_token(token)` is set, all endpoints except `/health` require `Authorization: Bearer <token>`; missing/wrong token returns `401`. Malformed request lines return `400`; wrong methods `405`; unknown paths `404`.

SQL introspection over PGWire simple query: `SHOW API_KEYS` (admin only, SQLSTATE `42501` otherwise) lists key metadata; `SHOW QUOTAS` lists the caller's subject/limits (admin sees all subjects).

CLI: `axion serve --admin-addr 127.0.0.1:9090 --admin-token secret`.

## Known Limitations (First Slice)

- API keys, quota counters, and audit/metrics are in memory; only existing audit JSONL and metrics JSON persistence helpers support reopen. Keys must be re-minted after restart. (Revocation/expiry metadata is not persisted.)
- Revoking a key blocks new logins but does not terminate existing authenticated sessions.
- SQL table/index scope extraction is lexical and conservative (CTE names are skipped); unusual SQL or schema-qualified/index cases should use `*`/wildcards or be reviewed.
- Rows/bytes quota charges happen after statement execution; a rejected response may follow an already-executed write. Query quota is charged before execution.
- Roles are the static `ReadOnly`/`ReadWrite`/`Admin` model; per-operation grant tables are not implemented.
- Admin HTTP is synchronous std-only with one request per connection, no TLS termination (terminate TLS in front of it), and no body/authz beyond optional bearer token.

## Second Enterprise Slice

See `docs/enterprise.md` for JWT/OIDC static key or discovery/JWKS authentication,
pluggable/LDAP simple-bind/StartTLS/LDAPS/search authenticators, KMS key providers + envelope
encryption/rotation + FIPS policy hooks, and QoS service classes/concurrency/timeout/cancellation controls.
