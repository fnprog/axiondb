---
title: Server & security
description: Configure axion serve with strict JSON profiles, TLS, SCRAM/JWT/OIDC/LDAP auth, RBAC/RLS, quotas, audit, admin HTTP and encryption.
---

`axion serve` is the unified server entry point. It runs PGWire, an optional SQL HTTP listener,
an optional admin HTTP(S) listener, and optional synthetic capabilities over one shared disk
`TableEngine` (or a dedicated sharded SQL HTTP frontend with profile `cluster`).

For production configuration, read
[`docs/deployment.md`](https://github.com/fnprog/axiondb/blob/main/docs/deployment.md) and
[`docs/operations.md`](https://github.com/fnprog/axiondb/blob/main/docs/operations.md). This
page is the orientation.

## Strict configuration, fail-closed binding

`axion serve --config <json>` validates the whole file **before** binding sockets or opening
the data directory:

- unknown or duplicate keys, wrong types, out-of-range values and bad TLS/credential/key files
  are rejected non-zero;
- non-loopback listeners require authentication/TLS as documented (or fail closed);
- CLI flags override JSON keys; `--allow-insecure` is a CLI-only escape hatch rejected in JSON;
- `SIGHUP` hot-reloads supported fields (TLS, users, JWT/OIDC, LDAP, admin TLS/tokens) for new
  connections; invalid reloads leave the previous config active, and immutable fields reject a
  reload requiring a restart.

Profiles are declared with `--profile` (or `profile` in JSON, or `AXION_PROFILE`). Precedence
is CLI > config > env > default `embedded`; `axion serve` defaults to `server`. Requesting an
unknown or uncompiled capability fails closed before bind.

```sh
# local loopback development (plaintext, unauthenticated)
axion serve --addr 127.0.0.1:5432 --data-dir ./axion_data

# add capability surfaces explicitly
axion serve --profile server,search \
  --addr 127.0.0.1:5432 --data-dir ./axion_data \
  --sql-http-addr 127.0.0.1:8080 --sql-http-read-only
```

The repository's [`deploy/axion.example.json`](https://github.com/fnprog/axiondb/blob/main/deploy/axion.example.json)
is a **template with placeholders** — never run it unchanged.

## Authentication & authorization

| Method | Surface / notes |
| --- | --- |
| SCRAM-SHA-256 | Native PostgreSQL password auth; `user_file` (`user:role:password`, mode 0600) or `users`; roles `read_only`, `read_write`, `admin`. TLS strongly recommended. |
| TLS / mTLS | rustls (fail-closed certificate/key validation); `require_tls`; client cert hooks on supported listeners. |
| JWT / OIDC | HS256/RS256/ES256 static keys, JWKS files or OIDC discovery + JWKS fetch with caching, rotation, bounded redirects, proxies and CA/system roots; claim mapping to role/tenant/RLS/service class. |
| LDAP v3 | Simple bind (with RFC 4514-escaped user injection), StartTLS/LDAPS, search/bind-or-search, paging, optional recursive anonymous referrals with loop/hop limits, SASL PLAIN over TLS only. |
| API keys / tenant tokens | Scoped salted-hash keys (`axk_<id>_<secret>`) with role, table/index scopes, claims, expiry and revocation; startup parameters; admin mint/revoke endpoints. |

Authorization layers:

- **RBAC** with table/index scopes on the wire frontend.
- **Row-level security (RLS)** policies bound to authenticated claims/tenants, enforced across
  SELECT/UPDATE/DELETE/joins/subqueries/INSERT validation, with default-deny behavior for
  protected tables.
- **Quotas** per user/tenant/role (`max_queries`, `max_rows`, `max_bytes`) with deterministic
  rejection and metrics/audit.
- **QoS service classes** (`Low`/`Normal`/`High`) with concurrency, row/byte/timeout/cancellation
  limits.

Limits to know: failed-login lockout is an in-memory per-process map; revoking a key blocks new
logins but does not terminate already-authenticated sessions; admin tokens are route-level
scopes, not per-resource ACLs; LDAP SASL EXTERNAL is unsupported (recursive referrals are loop/hop bounded); OIDC
supports HTTP(S) proxies with optional basic proxy auth but does not implement revocation checks or HTTP/2.

## Encryption at rest & keys

- **XChaCha20-Poly1305** (default) and **AES-256-GCM v2** file/snapshot envelopes plus a
  transparent `EncryptedEnv` for WAL/SST/storage and HA files.
- The server uses one 64-hex data key (`data_key_file` or `data_key_env`); use a **separate**
  backup key ring for backups. Sources must be permission-checked on Unix (mode 0600/0400).
- KMS-style key providers (in-memory, env, file, HTTP KMS) and envelope rewrap/rotation hooks
  exist; HA can use a separate key (`ha_key_file`/`ha_key_env`) with offline `axion rekey`.
- `fips_mode` is a fail-closed policy that requires an operator-attested external KMS provider
  with AES-256-GCM. **It is not FIPS 140 certification or validation** and AxionDB ships no HSM
  client library. See [`docs/fips-kms.md`](https://github.com/fnprog/axiondb/blob/main/docs/fips-kms.md).

## Admin HTTP(S), metrics & audit

The optional admin listener (`--admin-addr`, optional admin TLS) serves JSON operations:

| Endpoint | Purpose |
| --- | --- |
| `GET /health` | Public liveness/readiness probe |
| `GET /metrics`, `/metrics/prometheus` | Deterministic JSON or Prometheus metrics |
| `GET /config`, `/audit`, `/keys`, `/quotas`, `/qos` | Introspection (scopes apply) |
| `POST /keys`, `POST /keys/{id}/revoke` | Mint/revoke scoped API keys (secret shown once) |
| `POST /quotas/{subject}/reset`, `POST /quotas/reset` | Reset quota counters |
| `POST /qos/cancel|clear|...` | Cancel QoS work |
| `GET /backups`, `/backups/jobs`, `/backups/jobs/{id}` | Backup repository/job status |
| `POST /backups`, `POST /backups/jobs/{id}/cancel` | Online backup create/cancel |

Except `/health`, bearer auth is enforced when admin tokens are configured and compared in
constant time (hashed to fixed length). Scopes: `read`, `ops`, `keys`, `backup`, `full`/`admin`.
Admin mutations and denials are audited without token material. There is no web admin UI; bind
admin to loopback/private networks, ideally with admin TLS.

Operational state (API keys, audit JSONL, quotas, metrics, online backup job history) is
persisted only when its `*_file` path is configured. API-key and audit mutations sync-write;
quota/metrics snapshots flush periodically (`state_flush_interval_ms`, default 5000 ms) and on
graceful shutdown, so a hard crash can lose roughly one interval. The in-memory audit ring is
bounded by `audit_max_entries` (CLI default 10000).

## Graceful operations

- Unix `SIGINT`/`SIGTERM` drain connections for up to `shutdown_grace_ms`, flush configured
  state, and exit 0. Handlers still blocked past the grace are detached; shutdown does not force
  a final storage checkpoint (durability relies on committed WAL sync; recovery is tested).
- `SIGHUP` reloads the config file for new connections as noted above.
- `max_connections`, read/write/idle timeouts and `max_pending_queries` (default 1024, overload
  SQLSTATE `53300`) bound resources.
- See [HA, backup & DR](../ha-backup/) for online backups, PITR, rekey and HA failover.

## Quick security checklist

- [ ] Strict JSON config with real TLS cert/key and `require_tls: true`.
- [ ] Real random secrets (tokens, passwords, user file 0600/0640, data key distinct from backup
      key ring); never commit secrets or run example placeholders.
- [ ] Auth + RBAC/RLS verified with a real client over TLS; failed-login and connection limits set.
- [ ] At-rest encryption enabled; backups verified and restorable; restore/PITR drill performed.
- [ ] Admin listener bound privately, authenticated, optionally TLS; metrics/health monitored.
- [ ] Firewall/NetworkPolicy exposes only intended ports; container runs non-root.
- [ ] Read [Status & limitations](../../reference/status/) and the repository security checklist.
