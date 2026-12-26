---
title: CLI & configuration
description: AxionDB CLI commands, axion serve profiles, strict JSON config and deployment artifacts.
---

The `axion` binary is the main CLI (`axion-cli`). Run `axion --help` for the complete flag list,
and see the repository [README](https://github.com/fnprog/axiondb#readme) and
[`docs/deployment.md`](https://github.com/fnprog/axiondb/blob/main/docs/deployment.md) for the
strict JSON schema, defaults and validation rules.

## Command overview

| Command | Purpose |
| --- | --- |
| `axion sim --seed N --cycles N` | Deterministic WAL/storage crash-recovery simulation |
| `axion cluster-sim --nodes N --ticks N --seed N` | Multi-node Raft network simulator |
| `axion bench` | Small embedded storage benchmark |
| `axion serve --config <json> [flags]` | PGWire + optional SQL HTTP, analytics, sync, admin, HA/cluster |
| `axion verify --data-dir <dir>` | Verify/repair/salvage storage (`--repair`, `--salvage`) |
| `axion compile <schema.axion>` | `.axion` → generated Rust and/or `AxionManifest` |
| `axion manifest validate <manifest>` | Validate schema/version/capabilities |
| `axion manifest migrate <manifest> [--out]` | Canonical manifest migration |
| `axion schema apply --data-dir <dir> --manifest <file>` | Apply manifest to a live engine |
| `axion advisor plan\|apply\|status\|step\|cancel` | Durable workload advisor jobs |
| `axion graph query\|exec\|plan` | Graph SQL/PGQ CLI |
| `axion search init\|upsert\|delete\|query\|show\|list` | Standalone search snapshots |
| `axion backup create\|list\|verify\|prune\|rewrap` | Backup repository management |
| `axion restore --repo <dir> --data-dir <dir>` | Restore/PITR (`--target-lsn`, `--backup-id`) |
| `axion rekey --data-dir <src> --out <new>` | Offline encrypted data-dir key rotation |
| `axion lakehouse ...` | Parquet export/import/query (only built with `lakehouse-*` CLI features) |

All commands accept the flags shown in `axion --help`; data keys/secrets can come from files or
environment variables and are permission-checked on Unix.

## `axion serve` profiles

`--profile` (or JSON `profile`, or `AXION_PROFILE`; precedence CLI > config > env > default)
accepts comma/space-separated capability names. `axion serve` requires/uses the `server`
surface unless using the dedicated sharded `cluster` HTTP mode.

| Capability | What it adds / activates |
| --- | --- |
| `embedded` | SQL engine, transactions, WAL/LSM storage, history |
| `sql-http` | JSON-over-HTTP SQL + Arrow IPC frontend |
| `server` | PGWire + SQL HTTP over one shared disk engine (includes `sql-http`) |
| `search` | BM25/vector/hybrid search and SQL `SEARCH` routing |
| `sync` | Local-first sync authority; starts when `sync_addr` is set |
| `analytics` | Read-only analytics HTTP listener when `analytics_addr` is set; lakehouse hooks |
| `hybrid` | Normal-SQL routing across row/columnar/cold tiers for eligible single-table SELECTs |
| `graph` | Property graph + bounded SQL/PGQ over PGWire/SQL HTTP/CLI |
| `ha` | Synchronous HA role; requires complete `--ha-*` config |
| `cluster` | Sharded SQL HTTP cluster mode (dedicated frontend; requires cluster options) |
| `doc`, `lakehouse` | Capability registry entries for document/lakehouse; CLI compiles lakehouse via analytics features |

Unknown or uncompiled capabilities fail closed before the listener binds. Some capabilities are
experimental; see [Status & limitations](../status/).

```sh
# examples
axion serve --addr 127.0.0.1:5432 --data-dir ./axion_data
axion serve --profile server,search --addr 127.0.0.1:5432 \
  --data-dir ./axion_data --sql-http-addr 127.0.0.1:8080 --sql-http-read-only
axion serve --profile server,sync --addr 127.0.0.1:5432 \
  --data-dir ./axion_data --sync-addr 127.0.0.1:8787 --sync-data-dir ./axion_data/sync
axion serve --profile server,analytics,hybrid --analytics-addr 127.0.0.1:8081
```

## Configuration groups

Production config is strict JSON passed with `--config`. CLI flags mirror JSON keys and
override them. Key groups include:

- **Listener/storage:** `addr`, `data_dir`, `profile`, `max_connections`, timeouts,
  `shutdown_grace_ms`, `maintenance_interval_ms`, `state_flush_interval_ms`.
- **TLS/auth:** `tls_cert`, `tls_key`, `require_tls`, `users`/`user_file`,
  `jwt_hs256_secret*`, `jwks_file`, `oidc_*`, `ldap_*`, `auth_max_failures`,
  `auth_failure_window_secs`, `auth_lockout_secs`.
- **Encryption/FIPS:** `data_key_file`/`data_key_env`, `data_cipher`
  (`xchacha20-poly1305`/`aes-256-gcm`), `fips_mode`, KMS provider settings.
- **Admin/state:** `admin_addr`, `admin_token*`, scoped `admin_tokens*`, `admin_tls_*`,
  `api_keys_file`, `audit_file`, `audit_max_entries`, `quota_file`, `metrics_file`,
  `max_pending_queries`.
- **Optional frontends:** `sql_http_*`, `analytics_*`, `sync_*` (TLS/mTLS/auth/static root/
  mirror), `cluster_*` (sharded SQL HTTP + coordinator dirs).
- **HA/backup/DR:** `ha_*` (role, node id, listen/peers, token, TLS, auto-election/leases,
  keys), `online_backup_*` (repo/prefix/cipher/jobs/KMS), `ha_key_file`/`ha_key_env`.

Secrets in JSON are never logged; missing/weak-permission key or token files fail closed.
See [Server & security](../../guides/server/) for behavior and
[`docs/deployment.md`](https://github.com/fnprog/axiondb/blob/main/docs/deployment.md) for a
production walkthrough.

## Deployment files

- [`deploy/axion.example.json`](https://github.com/fnprog/axiondb/blob/main/deploy/axion.example.json)
  — secure-config template (contains placeholders; replace every placeholder).
- [`deploy/systemd/`](https://github.com/fnprog/axiondb/tree/main/deploy/systemd),
  [`deploy/kubernetes/`](https://github.com/fnprog/axiondb/tree/main/deploy/kubernetes),
  [`deploy/helm/axion/`](https://github.com/fnprog/axiondb/tree/main/deploy/helm/axion),
  [`deploy/docker-compose.yml`](https://github.com/fnprog/axiondb/blob/main/deploy/docker-compose.yml).
- [`scripts/package_release.sh`](https://github.com/fnprog/axiondb/blob/main/scripts/package_release.sh)
  — release archive + `SHA256SUMS` + SBOM + optional signing.
- [`scripts/docker_smoke.sh`](https://github.com/fnprog/axiondb/blob/main/scripts/docker_smoke.sh),
  [`scripts/pgwire_smoke.py`](https://github.com/fnprog/axiondb/blob/main/scripts/pgwire_smoke.py),
  [`scripts/sql_diff_sqlite.py`](https://github.com/fnprog/axiondb/blob/main/scripts/sql_diff_sqlite.py),
  [`scripts/long_soak.py`](https://github.com/fnprog/axiondb/blob/main/scripts/long_soak.py).
