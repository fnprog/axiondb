# AxionDB on Kubernetes (single-node)

For Helm, use the production chart in [`../helm/axion/`](../helm/axion/)
(`docs/deployment.md` has the install/schema notes).

Manifest: [`axion.yaml`](axion.yaml). This is a **single-node** deployment: one
replica, `ReadWriteOnce` PVC, and `Recreate` strategy. There is no automatic
leader election. Synchronous HA is available through per-node
`axion serve --ha-*` configuration with static voters, operator promotion or
opt-in automatic election, and optional encrypted HA at-rest files (`data_key_*`
and optional `ha_key_*`; see `docs/ha.md`), outside this single-replica manifest.

## Before applying

1. Build and push an image (or set `image:` to your registry reference).
   Pass OCI metadata build args and pin the base images to digests for a
   production build:
   ```sh
   docker build -t your-registry/axiondb:VERSION \
     --build-arg VERSION=VERSION --build-arg REVISION="$(git rev-parse HEAD)" \
     --build-arg RUST_IMAGE=rust:1.85-bookworm@sha256:<digest> \
     --build-arg DEBIAN_IMAGE=debian:bookworm-slim@sha256:<digest> .
   docker push your-registry/axiondb:VERSION
   ```
   Release tarballs/checksums/SBOM/signatures are built by
   `scripts/package_release.sh` (see `docs/deployment.md` "Release Packaging");
   verify them with independently trusted keys.
2. Replace every `REPLACE_WITH_...` placeholder:
   - `axion-secrets`: `admin-token` (64 hex chars), `data-key` (single 64-hex
     at-rest key, not a key ring), and `users.txt` (line format
     `user:role:password`, roles `read_only`/`read_write`/`admin`).
   - `axion-tls`: real PEM `tls.crt` / `tls.key` (prefer cert-manager or a
     sealed-secret/external-secret flow instead of editing this manifest).
   - PVC `storageClassName` and size; adjust resource requests/limits.
3. Apply:
   ```sh
   kubectl apply -f deploy/kubernetes/axion.yaml
   kubectl -n axion rollout status deployment/axion
   ```

## How the secrets are used

- Non-secret config lives in ConfigMap `axion-config` as `axion.json.tmpl`.
  The `render-config` init container substitutes the admin token from Secret
  `axion-secrets` into an in-memory `emptyDir` at `/etc/axion/axion.json`
  (mode 0600). The admin token is never stored in the ConfigMap.
- `AXION_DATA_KEY` comes from `axion-secrets/data-key`. The `render-config`
  init container copies `axion-secrets/users.txt` into the in-memory config
  volume at `/etc/axion/users.txt` with mode 0600 (owned by uid 10001), so the
  server's Unix `user_file` permission check accepts it without relaxing
  permissions. TLS key/cert are mounted read-only from Secret `axion-tls`.
- Operational state files (`api_keys.json`, `audit.jsonl`, `quotas.json`,
  `metrics.json`) are rooted at `/var/lib/axion/state/` on the PVC. Parent
  directories are created on persistence; existing corrupt/invalid state fails
  startup closed, and a path that is a directory or has a non-directory parent
  fails before binding. Dirty quota/metrics snapshots also flush every
  `state_flush_interval_ms` (5000 in the manifest) while serving.
- Optional `online_backup_repo` / `online_backup_prefix` / `online_backup_incremental`
  / `online_backup_async` / `online_backup_max_jobs` / `online_backup_jobs_file`
  / `online_backup_key_file` (or `_key_env`) enable admin `POST /backups`, job
  progress/cancel, listing, and optional durable job history (atomic JSON, corrupt state
  fails startup closed); mount a
  separate backup volume through an additional PVC/volume and inject key material via
  Secret if you enable them in production.
- Admin listens on `127.0.0.1:9090` only. Probes run
  `/usr/local/bin/axion-healthcheck` inside the container (exec probes), and
  the Service publishes only PGWire port 5432. The NetworkPolicy allows only
  TCP 5432 ingress; add egress restrictions if your cluster does not need
  OIDC/LDAP egress. This raw manifest uses only the legacy `admin_token`; scoped
  `admin_tokens` (route-level `read`/`ops`/`keys`/`backup`/`full`), LDAP, admin TLS,
  and durable online-backup job history are available through the Helm chart
  (`deploy/helm/axion`) or by extending the ConfigMap/Secrets manually.

## Validation notes

`deploy/kubernetes/axion.yaml` is validated offline in CI and docs with:

```sh
kubeconform -strict -summary -kubernetes-version 1.25.0 deploy/kubernetes/axion.yaml
```

The ConfigMap JSON (with placeholders substituted) was also started with an
actual release binary against temp data/TLS/user paths in the 2026-12-25
runtime validation pass; it bound PGWire/admin and exited 0 on SIGTERM. Live
`kubectl apply --dry-run=client`, rollout, PVC binding, Secret projection,
NetworkPolicy enforcement, and exec probes require a Kubernetes API server and
remain cluster-only checks. See `docs/deployment.md` for the full validation
record and Helm chart rendering coverage.

## Operations notes

- **Restarts/upgrades are disruptive**: `Recreate` stops the old pod before
  starting the new one. `axion serve` handles `SIGTERM`/`SIGINT`: it stops
  accepting, drains active connections up to `shutdown_grace_ms` (default 5 s;
  set `terminationGracePeriodSeconds` above it), flushes API-key/audit/quota/
  metrics state, and exits 0; dirty quota/metrics state also flushes every
  `state_flush_interval_ms` (default 5000 ms) while serving; handlers still
  active beyond the grace are detached. Take and verify an encrypted backup before changing images, and
  keep the old image digest for rollback.
- **Backups**: the offline CLI backup commands need an exclusive data directory. Do
  not run a `backup create` Pod/PVC mount concurrently with the running Deployment.
  Scale to 0 (or use a maintenance window) and run a one-off Pod with the PVC
  mounted and the backup key ring (`active=<id>;<id>=<64-hex>`) in a Secret, or
  enable in-process online backups (`online_backup_repo`, sync `POST /backups` or
  async jobs with progress/cancel) through an exec/debug pod against the loopback
  admin listener. Online backups hold the engine lock only for snapshot staging and then
  copy/commit blobs concurrently with SQL (legacy fallback holds the lock for the whole
  copy, pausing SQL), rejecting active transactions; job history is in-memory unless
  `online_backup_jobs_file` is configured. Engine backups cover storage files,
  not the operational state files under `/var/lib/axion/state/`; copy those
  separately if audit/quota/metrics history must survive a restore. For off-host DR,
  run `axion-dr-agent` primary/standby as documented in `docs/backup.md`.
- **PVC**: the data directory is a single writer; use a block/local SSD-backed
  StorageClass with reliable fsync semantics. Do not share the PVC across pods.
- **TLS/user rotation**: update the Secret/config/user files, then send `SIGHUP` to the
  server process to reload TLS/admin TLS/users/JWT/admin token atomically for new
  connections (`kubectl -n axion exec deploy/axion -- kill -HUP 1`), or
  `kubectl -n axion rollout restart deployment/axion` when you also want to drop
  existing sessions (in that case wait for the Secret volume projection first). Invalid
  files are logged and the previous configuration stays active. Immutable settings
  (`addr`, `data_dir`, admin address, state/backup paths, timeouts, data key) require a
  pod restart.
- **Admin access**: use `kubectl -n axion exec deploy/axion -- env AXION_HEALTH_PATH=/metrics AXION_ADMIN_TOKEN=... /usr/local/bin/axion-healthcheck`
  for a probe check, or attach a temporary debug container in the pod network
  namespace. Admin is plaintext HTTP by default; add paired `admin_tls_cert`/
  `admin_tls_key` (for example the existing `axion-tls` Secret cert/key paths) and
  probe with `AXION_ADMIN_SCHEME=https` plus `AXION_ADMIN_TLS_CA_FILE` or system CAs for
  HTTPS. Never expose admin HTTP directly on a public Service.
