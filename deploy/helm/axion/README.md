# AxionDB Helm Chart

Production Helm chart for the supported **single-node** deployment of AxionDB:
one `axion serve --config /etc/axion/axion.json` process, one replica,
`ReadWriteOnce` data PVC, `Recreate` strategy, non-root uid/gid `10001`,
read-only root filesystem, dropped capabilities, and loopback-only admin HTTP.

`axion serve` is single-writer; there is no automatic leader election or rolling
upgrade with mixed versions on one data directory. Synchronous RPO-0 HA
(`axion serve --ha-*`, static voters, operator-initiated or opt-in automatic
election; see `docs/ha.md`) is configured per node outside this single-node
chart (the chart pins one replica and one RWO PVC). For encrypted HA per node,
configure the data key and optionally a separate `ha_key_file`/`ha_key_env` for
`.axion-ha-*` at-rest files; rotate offline with `axion rekey`. Do not scale this chart above one replica.

## Prerequisites

- Kubernetes 1.25+ (PodDisruptionBudget `policy/v1`, NetworkPolicy `networking.k8s.io/v1`).
- Helm 3.
- An image built from this repository's `Dockerfile` (or compatible image) with
  `/usr/local/bin/axion` and `/usr/local/bin/axion-healthcheck`. The chart sets
  `command: /usr/local/bin/axion` and `args: serve --config /etc/axion/axion.json`.
  Set `VERSION`/`REVISION`/`CREATED` build args for OCI labels; pin `RUST_IMAGE`
  and `DEBIAN_IMAGE` to digests for production (see `docs/deployment.md`).
- A block/local SSD-backed StorageClass for the data PVC (NFS is not validated
  for WAL/fsync correctness).
- Secrets created before install (or immediately after, before the Pod starts):
  - `existingSecret` (default `axion-secrets`) with keys:
    - `admin-token` (`secretKeys.adminToken`): single-line full-access bearer token for
      admin HTTP(S) except `/health`; generate with `openssl rand -hex 32`.
    - Optional scoped admin tokens (`adminTokens` values, each from a key in
      `existingSecret`): copied to `/etc/axion/admin-token-<label>` mode `0600` and rendered
      as `admin_tokens` entries with `token_file` and scopes `read`/`ops`/`keys`/`backup`/
      `full`; see the example below.
    - Optional `adminTls.caSecretKey`: CA PEM used by the HTTPS exec probe when
      `adminTls.enabled=true` with a private certificate (copied into the memory
      `/etc/axion` volume as `/etc/axion/admin-ca.pem` and set as
      `AXION_ADMIN_TLS_CA_FILE`). The shared TLS certificate must also include the
      probe host (`127.0.0.1` by default, or the host part of `config.adminAddr`)
      in its SAN list or the exec probe fails certificate verification.
    - `data-key` (`secretKeys.dataKey`): single 64-hex (32-byte)
      XChaCha20-Poly1305 at-rest key, not a backup key ring; generate with
      `openssl rand -hex 32`.
    - `users.txt` (`auth.usersFile.secretKey`): SCRAM users as
      `user:role:password` lines, roles `read_only`, `read_write`, or `admin`;
      blank lines and `#` comments are skipped.
    - Optional, when enabled in values: JWT HS256 secret, JWKS JSON, OIDC CA PEM,
      LDAP CA/client certificate material and search-bind password, or
      online-backup key ring.
  - `tls.existingSecret` (default `axion-tls`, type `kubernetes.io/tls`) with
    `tls.crt` and `tls.key` PEM data (or the keys configured in `tls.certKey` /
    `tls.privateKeyKey`). A real cert is required because the chart listens on
    `0.0.0.0:5432` with `require_tls: true`.

[`examples/secret.example.yaml`](examples/secret.example.yaml) is a placeholder
template; never commit real Secret values. Example:

```sh
kubectl create namespace axion
printf 'app:read_write:%s\n' "$(openssl rand -hex 16)" > ./users.txt
chmod 0600 ./users.txt
kubectl -n axion create secret generic axion-secrets \
  --from-literal=admin-token="$(openssl rand -hex 32)" \
  --from-literal=data-key="$(openssl rand -hex 32)" \
  --from-file=users.txt=./users.txt
kubectl -n axion create secret tls axion-tls \
  --cert=fullchain.pem --key=privkey.pem
```

Use `--from-literal` (or strip trailing newlines with `tr -d '\n'`) for
`admin-token`: it must be a single line and the chart's init container
substitutes it into JSON; a newline would produce an invalid config and fail
startup closed.

## Install and upgrade

```sh
helm upgrade --install axion deploy/helm/axion \
  --namespace axion --create-namespace \
  --set existingSecret=axion-secrets \
  --set tls.existingSecret=axion-tls \
  --set image.repository=your-registry/axiondb \
  --set image.tag=VERSION \
  --set persistence.storageClassName=fast-ssd \
  --set persistence.size=20Gi

kubectl -n axion rollout status deployment/axion
kubectl -n axion logs deployment/axion -f
```

Take and verify an encrypted backup first, then apply upgrades in a maintenance
window. `Recreate` stops the old Pod before starting the new one; keep the old
image digest for rollback. Reloadable TLS/users/JWT/LDAP/admin-token files can be applied
with `SIGHUP` (`kubectl -n axion exec deployment/axion -- kill -HUP 1`) after the
mounted Secret updates; `adminTls.enabled` can be toggled by `helm upgrade` (the
ConfigMap checksum rolls the Pod). Immutable config/secrets and image changes still
require `kubectl -n axion rollout restart deployment/axion` (Secrets do not
auto-restart Pods).

Uninstall keeps the PVC when `persistence.keep=true` (default) via
`helm.sh/resource-policy: keep`; delete the PVC manually only when you truly want
to destroy data.

## What the chart renders

- **Secret handling**: `existingSecret` is referenced with `secretKeyRef` for
  admin token/data key/env-key-ring and mounted read-only for user/JWT/OIDC/backup
  files. The `render-config` init container renders the ConfigMap JSON template
  into a memory-backed `emptyDir` at `/etc/axion/axion.json` (mode `0600`),
  substituting `__AXION_ADMIN_TOKEN__` from the Secret so the admin token never
  appears in the ConfigMap or values. It copies `users.txt` (and optional JWT/OIDC/
  online-backup files) into the same memory volume; `users.txt` is mode `0600`
  owned by uid `10001`, satisfying the server's Unix permission check (`mode &
  0o077 == 0`). TLS cert/key are mounted read-only from `tls.existingSecret`
  (mode `0440`, group-readable via `fsGroup: 10001`).
  - `admin_token` is substituted with `sed`; use a single-line token containing
    no `"` or newline (the documented 64-hex token format is safe).
- **Deployment**: one replica, `Recreate`, `runAsNonRoot`, uid/gid `10001`,
  `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `capabilities:
  drop: [ALL]`, `seccompProfile: RuntimeDefault`, `automountServiceAccountToken:
  false`, `/tmp` in-memory tmpfs, startup/readiness/liveness exec probes using
  `/usr/local/bin/axion-healthcheck` against loopback `/health`, `terminationGracePeriodSeconds: 30`
  (keep above `config.shutdownGraceMs`, default 5000 ms, so SIGTERM can drain and
  flush state). `data_dir` is on the PVC; state files default under
  `/var/lib/axion/state/`.
- **Service**: `ClusterIP` publishing only PGWire (default port 5432). No admin
  port, no Ingress, and no admin Service: admin is loopback/private (plain HTTP
  by default, optional HTTPS via `adminTls.enabled`; use `kubectl exec` probes or
  a temporary debug container in the Pod network namespace). The chart
  intentionally renders no Ingress resource: PGWire is a TCP protocol and admin
  must never be exposed through an Ingress. Probes receive
  `AXION_ADMIN_HOST`/`AXION_ADMIN_PORT` derived from `config.adminAddr`.
- **PersistentVolumeClaim**: created unless `persistence.existingClaim` is set;
  `ReadWriteOnce`, `helm.sh/resource-policy: keep` by default. Adjust
  `storageClassName`/size for your workload (plan for live data + WAL + snapshots/
  compaction headroom; see `docs/deployment.md`). Online backup repository defaults
  to `/var/lib/axion/backups` on this PVC; for production isolation mount a
  separate volume via `extraVolumes`/`extraVolumeMounts` and set
  `onlineBackup.repo` to it.
- **ServiceAccount**: created by default with no token automount; disable with
  `serviceAccount.create=false` and set `serviceAccount.name`.
- **NetworkPolicy**: default ingress allows only TCP on the configured PGWire
  port; `networkPolicy.from` narrows clients by namespace/pod selector. Egress
  is unrestricted unless `networkPolicy.egress` is set (needed for OIDC/LDAP
  unless you restrict it).
- **PodDisruptionBudget**: default `minAvailable: 1`. With one replica this blocks
  voluntary node drains/evictions until disabled for maintenance; set
  `podDisruptionBudget.enabled=false` or adjust during planned operations.

## Values and config schema mapping

The rendered `axion.json` uses the strict `axion serve --config` schema (see
`docs/deployment.md` and the root `README.md`); unknown/duplicate/wrong-typed keys
fail startup before binding or opening `data_dir`. Values map to the current
schema as follows:

| Chart values | `axion.json` key | Notes |
| --- | --- | --- |
| `config.addr` | `addr` | Default `0.0.0.0:5432`; non-loopback requires TLS with `require_tls`. |
| `config.dataDir` | `data_dir` | Default `/var/lib/axion`; must match a writable mounted volume (PVC). |
| `config.maintenanceIntervalMs` | `maintenance_interval_ms` | Default `1000`; `0` disables background maintenance. |
| `config.stateFlushIntervalMs` | `state_flush_interval_ms` | Default `5000`; periodic dirty quota/metrics flush; `0` disables, max `86400000`. |
| `config.adminAddr` | `admin_addr` | Default loopback `127.0.0.1:9090`; required by probes, which parse host/port into `AXION_ADMIN_HOST`/`AXION_ADMIN_PORT`. |
| `existingSecret` / `secretKeys.adminToken` | `admin_token` | Legacy full-access token rendered at pod start from Secret via init container; placeholder never stored in ConfigMap. |
| `adminTokens[]` (`label`, `secretKey`, `scopes`) | `admin_tokens` | Optional scoped tokens: init container copies each Secret key to `/etc/axion/admin-token-<label>` mode `0600`; rendered entries use `token_file`, `scopes`, `label` (values never in ConfigMap; scopes are `read`, `ops`, `keys`, `backup`, or `full`/`admin`). |
| `adminTls.enabled` / `adminTls.caSecretKey` | `admin_tls_cert`, `admin_tls_key` (+ probe env) | Optional HTTPS on loopback admin; reuses `tls.existingSecret` cert/key (requires `tls.enabled=true`); `caSecretKey` is copied to `/etc/axion/admin-ca.pem` and sets `AXION_ADMIN_TLS_CA_FILE` for probes. Cert must cover the probe host SAN. |
| `tls.*` | `tls_cert`, `tls_key`, `require_tls` | Enabled path `/etc/axion-tls/tls.crt` + `tls.key`; `tls.enabled=false` fails validation when `config.requireTls=true`. |
| `auth.usersFile.*` | `user_file` | Secret `users.txt` copied to memory volume mode `0600`. |
| `auth.jwt.*` | `jwt_hs256_secret_file`, `jwks_file`, `oidc_discovery_url`, `oidc_tls_ca_file`, `oidc_system_roots`, `oidc_http_proxy`, `oidc_https_proxy`, `oidc_background_refresh_secs`, `jwt_issuer`, `jwt_audience` | File modes use mounted Secret files; no direct HS256 secret in ConfigMap; OIDC transport keys require `oidcDiscoveryUrl`. |
| `auth.ldap.sasl` | `ldap_sasl` | Optional `plain` (SASL PLAIN over StartTLS/LDAPS only; rejected over plain LDAP). |
| `auth.ldap.*` | `ldap_url`, `ldap_base_dn`, `ldap_tls_mode`, `ldap_tls_ca_file`, `ldap_tls_system_roots`, `ldap_tls_client_cert`/`ldap_tls_client_key`, `ldap_tls_server_name`, `ldap_connect_timeout_secs`, `ldap_io_timeout_secs`, `ldap_bind_dn_template`, `ldap_search_bind_dn`, `ldap_search_bind_password`, `ldap_user_search_base`, `ldap_user_search_filter`, `ldap_user_groups_attribute`, `ldap_group_search_base`, `ldap_group_search_filter`, `ldap_group_attribute`, `ldap_group_roles`, `ldap_group_tenants`, `ldap_tenant_attribute`, `ldap_page_size`, `ldap_max_search_entries`, `ldap_max_search_pages`, `ldap_follow_referrals` | Disabled by default. CA/client cert files come from `existingSecret` Secret keys copied into `/etc/axion/`; `searchBindPasswordSecretKey` is substituted at pod start into `ldap_search_bind_password` via `__AXION_LDAP_SEARCH_BIND_PASSWORD__` (never stored in ConfigMap). Chart validates URL scheme/base DN/TLS mode consistency, TLS trust requirement, paired client cert/key, paired search bind DN/password, and positive timeout/cap values. |
| `config.dataKeyEnv` | `data_key_env` | Default `AXION_DATA_KEY`; env injected from `existingSecret/secretKeys.dataKey`. |
| `config.dataCipher` | `data_cipher` | Default `xchacha20-poly1305`; `aes-256-gcm` opts new data-dir files into AES-256-GCM (existing v1/v2 headers auto-detect). `fips_mode` is intentionally not exposed: raw serve data keys/plaintext fail closed in strict FIPS mode. |
| `config.authMaxFailures` / `authFailureWindowSecs` / `authLockoutSecs` | `auth_max_failures`, `auth_failure_window_secs`, `auth_lockout_secs` | Per-username failed-login lockout; defaults 10/300/30, `authMaxFailures=0` disables, window/lockout must be `> 0`; immutable across SIGHUP. |
| `auth.requireAuth` | `require_auth` | Default true; requires users file, JWT, or LDAP auth (validated by chart). |
| `config.apiKeysFile` | `api_keys_file` | Default `/var/lib/axion/state/api_keys.json`; empty omits. |
| `config.auditFile` | `audit_file` | Default `/var/lib/axion/state/audit.jsonl`; empty omits. |
| `config.auditMaxEntries` | `audit_max_entries` | Default `10000`; in-memory audit ring cap (newest kept; file append retains all); must be `> 0` when set. |
| `config.quotaFile` | `quota_file` | Default `/var/lib/axion/state/quotas.json`; empty omits. |
| `config.metricsFile` | `metrics_file` | Default `/var/lib/axion/state/metrics.json`; empty omits. |
| `config.maxConnections` | `max_connections` | Default `128`; must be `> 0` when set; null omits. |
| `config.maxPendingQueries` | `max_pending_queries` | Default `1024`; queued pending query cap, overflow fails fast `53300`; must be `> 0` when set; null omits. |
| `config.readTimeoutMs` / `writeTimeoutMs` / `idleTimeoutMs` | `read_timeout_ms`, `write_timeout_ms`, `idle_timeout_ms` | Defaults 30000/30000/600000; must be `> 0` when set; null omits. |
| `config.shutdownGraceMs` | `shutdown_grace_ms` | Default `5000`; `0` detaches immediately. Keep `terminationGracePeriodSeconds` above this. |
| `onlineBackup.*` | `online_backup_repo`, `online_backup_prefix`, `online_backup_incremental`, `online_backup_async`, `online_backup_max_jobs`, `online_backup_cipher`, `online_backup_jobs_file`, `online_backup_key_file`/`online_backup_key_env`, `online_backup_kms_url`/`online_backup_kms_timeout_ms`/`online_backup_kms_token_env`, `online_backup_fips_mode`, `online_backup_kms_attestation_provider`/`module`/`certificate` | Disabled by default; repo must exist or be creatable as directory; key ring from `existingSecret` file or env; `maxJobs` must be `> 0`; `jobsFile` defaults to `/var/lib/axion/state/online_backup_jobs.json` on the PVC (empty omits durable history; corrupt state fails startup closed, in-progress jobs restore failed with interruption note); async jobs expose progress/cancel; engine lock is held only for snapshot staging while blob copy/commit runs concurrently with SQL (legacy fallback pauses SQL for the whole copy). |
| `config.extra` | arbitrary keys | Merged into config JSON for forward compatibility; chart rejects overriding chart-managed keys, and the server strict parser still rejects unknown/invalid keys. `allow_insecure` is never rendered (CLI-only). |

Deliberately not in values: `allow_insecure` (CLI-only escape hatch; never
production), direct `users`/`jwt_hs256_secret`/`data_key_file`/`online_backup_key_*`
inline values containing secrets (use Secret files or env modes above). If you
need those schema keys, add them under `config.extra` only when the binary
supports them and understand the secret may land in the ConfigMap.

### Validation notes

- The chart validates: non-empty `existingSecret`; non-empty host:port
  `config.adminAddr` (probes parse it into `AXION_ADMIN_HOST`/`AXION_ADMIN_PORT`);
  `tls.enabled` when `config.requireTls` or `adminTls.enabled` is true and
  `tls.existingSecret` when TLS is enabled; data-key secret key when
  `config.dataKeyEnv` is set; `auth.usersFile.path` under `/etc/axion/`;
  authentication source present when `auth.requireAuth` is true; JWT enabled
  requires `hs256SecretKey`, `jwksSecretKey`, or `oidcDiscoveryUrl`;
  OIDC-only options require `oidcDiscoveryUrl`; LDAP URL/base DN/TLS
  consistency, CA/system-roots requirement, paired client cert/key Secret keys,
  paired search bind DN/password Secret key, search-base requirements for
  search-bind/user/group attributes and filters, and positive LDAP timeout/caps;
  online backup `repo`, key-env Secret key consistency, mutually exclusive
  `keySecretKey` + `keyEnv` + `kmsUrl`, allowed `cipher` values, paired
  `kmsTokenEnv`/`kmsTokenSecretKey`, complete KMS attestation fields, FIPS mode
  requiring `kmsUrl` + `aes-256-gcm` + attestation, positive `maxJobs`/
  `kmsTimeoutMs`, LDAP SASL `plain` requiring TLS, allowed `dataCipher`, and
  auth rate-limit ranges. Values not passing fail
  `helm template`/`install` before resources are applied.
- The server performs the remaining strict validation at startup and fails closed
  before binding or opening `data_dir`: JSON unknown/duplicate keys and types,
  TLS cert/key pairing and PEM load, non-loopback requirements, SCRAM user lines
  and Unix `user_file` permissions (`mode & 0o077 == 0`), mutually exclusive key
  sources, `max_connections > 0`, `max_pending_queries > 0`, `audit_max_entries > 0`, positive timeouts, state path uniqueness and
  parent-file checks, online backup repo/key validation, and `require_auth`
  without configured auth. Check `kubectl logs` for startup errors.
- Admin HTTP is plaintext by default; enable `adminTls.enabled` to reuse the TLS
  Secret for HTTPS on the loopback listener (requires `tls.enabled=true`) and set
  `adminTls.caSecretKey` for private-CA certs so the HTTPS exec probe verifies.
  Keep admin loopback/private and use an authenticating proxy if remote access is
  ever needed; the chart never exposes port 9090 through the Service or Ingress.
  `/health` is unauthenticated; all other routes need a configured bearer token
  (`401` missing/wrong, `403` insufficient scope). Use `adminTokens` for least-privilege
  tokens when the full-access `admin_token` is not needed. Token values are never logged
  or audited; audit records use the configured labels.
- Online backups are opt-in via `onlineBackup.enabled`; sync and async jobs hold the engine
  lock only for snapshot staging (WAL sync, metadata/catalog capture, SST hardlink/copy,
  mutable manifest/WAL copy) and copy/commit blobs outside the lock so SQL continues
  (legacy fallback holds the lock for the whole copy, pausing SQL). Job history is bounded by
  `onlineBackup.maxJobs` and persisted atomically under the PVC at `onlineBackup.jobsFile`
  when non-empty (mode 0600, corrupt state fails startup closed, in-progress jobs restore as
  failed with an interruption note); restore still requires an offline CLI run against a
  fresh target. See `docs/backup.md` for endpoints and the DR agent.
- Pods need the `users.txt` key in `existingSecret` whenever
  `auth.usersFile.enabled=true` (default); otherwise the pod stays Pending with a
  missing secret key error, which is fail-closed. LDAP search-bind passwords and
  CA/client files must use the mapped `existingSecret` keys; values cannot place
  LDAP bind passwords inline. Auth precedence matches the server: API-key/JWT
  startup parameters still work alongside LDAP, while LDAP takes precedence over
  SCRAM password logins when both are configured.
- Values marked null in YAML can be removed from the rendered config (for optional
  numeric/state fields); defaults shown above are production-oriented.
- `ci/feature-values.yaml` is a validation fixture exercising admin TLS, scoped
  admin tokens, JWT/OIDC, LDAP, online backup (file key ring), service/PVC/
  NetworkPolicy/PDB overrides. CI and the deployment runbook render it, parse the
  ConfigMap JSON, validate with kubeconform, and in the recorded runtime
  validation the rendered config was started with the actual release binary.
  `docs/deployment.md` has the exact commands/results and remaining host-only
  limits (Docker full source build, live cluster install, real systemd host).
