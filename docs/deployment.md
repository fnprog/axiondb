# Production Deployment (Single-Node & Synchronous HA)

This runbook covers the supported production shapes: one `axion serve --config <json>`
process writing to one local data directory, and the synchronous HA deployment
(`axion serve --ha-*`, dynamic quorum-approved voter/standby membership with static
bootstrap fallback, operator promotion or opt-in automatic majority election/leases; see
[docs/ha.md](ha.md)) where one primary and read-only standbys replicate exact WAL frames.
Artifacts live in the repository root (`Dockerfile`, `.dockerignore`), `deploy/`, and this
document.

> **Support status:** the default deployment and all packaged Helm/Kubernetes/Compose/
> systemd artifacts are single-node single-writer. Synchronous RPO-0 SQL replication is
> available via `axion serve --ha-*` (see [docs/ha.md](ha.md)): dynamic quorum-approved
> voter/standby membership (static bootstrap fallback), read-only standbys, epoch-fenced
> operator-initiated promotion or opt-in
> `ha_auto_election` heartbeat elections with persisted terms and majority leader
> leases/self-fencing (3+ voters; 2-node auto rejected), bounded HA log compaction with
> durable snapshots and chunked online snapshot bootstrap, optional fail-closed TLS/mTLS HA
> RPCs, backup-restore bootstrap, read-only follower consistency diagnostics/wait_for_index
> and optional bounded-staleness guard (asynchronous, not linearizable), and encrypted data
> dirs with HA. Raft, `axion-db` replicas, and sharding are library/simulator components.
> The local-first sync authority (`axion-sync-server` library/binary) can also run alongside
> PGWire/SQL HTTP via `axion serve --profile server,sync --sync-addr ...`: separate `RowStore`
> (`<data_dir>/sync` or `sync_data_dir`) with optional bearer auth/failed-auth rate limiting,
> rustls TLS/mTLS, TLS SIGHUP hot reload, and encrypted at-rest store/search snapshots
> (`data_key_*`), plus the declarative full SQL mirror (`axion_sync_rows`/`axion_sync_meta` plus
> `axion_sync_state`/`axion_sync_search`/`axion_sync_bridge_meta` for complete durable sync
> state/history/dedupe/query metadata/policies/schemas/search snapshots) covered by online
> backup and HA primary WAL replication; non-loopback requires token or TLS unless
> `--allow-insecure`. Mirror apply failures recover automatically on the next request/startup
> and offline `axion rekey` migrates the encrypted sync subtree; sync relays remain separate crates. Remote
> backup DR is also available as `axion-dr-agent` (asynchronous backup-repository replication over optional
> TLS/mTLS, epoch/fence metadata, optional advisory `flock` lease-gated auto-promotion, and
> offline promotion; not quorum fencing). Do not run two writable `axion serve` processes
> against the same data directory.

Production configuration is the strict JSON `axion serve --config <path>` schema implemented
in this tree: unknown/duplicate keys, wrong types or out-of-range values, bad TLS/credential/
key files, and insecure non-loopback binds fail non-zero before binding or opening `data_dir`.
CLI flags mirror JSON keys and override config values; `--allow-insecure` is a CLI-only escape
hatch and is rejected as an unknown JSON key. See README "Production `axion serve`" or
`axion --help` for the complete schema and flag list.

## Prerequisites and Build

- Linux x86_64/aarch64, stable Rust toolchain (workspace is Rust 2021, `Cargo.lock` v4),
  and a C toolchain/linker for the `ring` build.
- No database server dependency: `axion` is a single statically-linked-to-glibc binary.
  The container runtime image adds `ca-certificates` and `libgcc-s1`.
- Certificates (PEM chain + private key), SCRAM user credentials or JWT/OIDC issuer
  settings, a single 64-hex at-rest data key for `serve`, and a separate backup key ring.
- For containers: Docker/Compose; for VMs/bare metal: systemd and `runuser` (util-linux).

Build and install the CLI binary:

```sh
cargo build --release --locked -p axion-cli --bin axion
sudo install -o root -g root -m 0755 target/release/axion /usr/local/bin/axion
sudo install -o root -g root -m 0755 deploy/healthcheck.sh /usr/local/bin/axion-healthcheck
```

Build the container image (from the repository root):

```sh
docker build -t axiondb:local \
  --build-arg VERSION=0.1.0 --build-arg REVISION="$(git rev-parse HEAD)" \
  --build-arg CREATED="$(date -u +%Y-%m-%dT%H:%M:%SZ)" .
```

The `Dockerfile` exposes `RUST_IMAGE` and `DEBIAN_IMAGE` build args so release
pipelines can pin immutable base-image digests
(`--build-arg RUST_IMAGE=rust:1.85-bookworm@sha256:...`,
`--build-arg DEBIAN_IMAGE=debian:bookworm-slim@sha256:...`) and stamps OCI
image labels (`version`, `revision`, `created`, `licenses=NOASSERTION`).
`RUSTFLAGS=--remap-path-prefix=/src=/axion` strips build-host paths; full image
bytes are still not bit-reproducible because Debian `apt` resolves current
package versions (pin a snapshot or the base digest for stricter replay).

Compose example (provides a non-root, read-only-rootfs service; see
[`deploy/docker-compose.yml`](../deploy/docker-compose.yml)):

```sh
cd deploy
cp axion.example.json axion.json          # edit placeholders and admin token
# provision ./users.txt (user:role:password lines, mode 0600) and
# ./tls/{fullchain.pem,privkey.pem}
export AXION_DATA_KEY='<64-hex-at-rest-key>'  # openssl rand -hex 32
docker compose up -d --build
docker compose ps
```

The image entrypoint is:

```text
axion serve --config /etc/axion/axion.json
```

No secrets are baked into the image. Mount the config, credentials, and TLS files at
runtime. The image runs as uid/gid `10001:10001` with `/var/lib/axion` as the data volume.

Static and Docker smoke validation for the packaged image:

```sh
scripts/docker_smoke.sh --dry-run   # static checks (no Docker daemon required)
scripts/docker_smoke.sh             # build image + full container smoke test
# Package an existing release binary into a runtime image (no Rust Docker build):
cargo build --release --locked -p axion-cli --bin axion
scripts/docker_smoke.sh --prebuilt target/release/axion
```

A full run builds `axiondb:smoke` (override with `--image`/`AXION_SMOKE_IMAGE`,
or use `--skip-build` for an existing image; `--prebuilt BIN` builds only the
runtime stage from `debian:bookworm-slim` using an existing binary), generates
an ephemeral admin token, data key, SCRAM user, and self-signed TLS cert/key
with an IP SAN for `127.0.0.1`, and starts the container with
non-root/read-only-rootfs flags, a tmpfs `/tmp`, and a named data volume. The
generated config enables both PGWire TLS and admin HTTPS. It checks admin HTTPS
`/health` and authenticated `/config` via the in-image `axion-healthcheck`,
runs `SELECT 42` over TLS, writes a table row, sends `SIGTERM`, requires exit
code `0` within the grace period, verifies the operational state files were
flushed to the volume, restarts the same container/volume and reads the row
back, then stops it again. It also verifies image USER is `10001:10001`, no
secret env vars/known config/TLS files are baked into the image, and generated
secrets are absent from image history. It needs a reachable Docker daemon plus
`openssl` and `psql` (`python3` only if the stdlib fallback for older binaries
triggers); if Docker is unavailable it exits with a clear error, so use
`--dry-run` in environments without Docker.

**libpq/psql SCRAM interop:** standard libpq/psql sends a SCRAM client-first
message with an empty username (`n=,r=...`) and relies on the startup-message
user. `axion-pgwire` now uses the startup user when `n=` is empty (still
rejecting a different non-empty SCRAM username), with unit and wire-transcript
regression tests; `psql` is the primary smoke client. `scripts/docker_smoke.sh`
retains its stdlib fallback (`scripts/pgwire_smoke.py`) only for older binaries
that reject empty-`n` client-first messages.

### Runtime validation record (2026-12-25)

Validated in this workspace against a release build from this branch
(`CARGO_TARGET_DIR=/tmp/opencode/axion-target cargo build --release --locked -p
axion-cli --bin axion`):

```sh
docker build --check .                              # Check complete, no warnings found.
scripts/docker_smoke.sh --dry-run
scripts/docker_smoke.sh --prebuilt /tmp/opencode/axion-target/release/axion
# PASS: admin HTTPS health/auth, TLS SQL, SIGTERM exit 0 + state files,
#       volume reopen row read, no baked secrets (prior validation; psql empty-n
#       SCRAM interop fixed in this integration branch with regression tests).
(cd deploy && AXION_DATA_KEY="$(printf 'a%.0s' {1..64})" docker compose config --quiet)
# passes; compose stack itself was not launched from this host.
```

The exact `docker build .` Dockerfile with `rust:1.85-bookworm` was still not
completed (the builder image pull was cancelled under the session's host/disk
constraints), but on 2026-12-26 the release `axion` binary was compiled from
source inside an Ubuntu 24.04 Docker container (host rustup toolchain mounted,
target on tmpfs; static musl build unavailable because `x86_64-linux-musl-gcc`
is not installed), and `scripts/docker_smoke.sh --prebuilt` passed end-to-end
against `AXION_RUNTIME_IMAGE=ubuntu:24.04` (admin HTTPS/auth, real `psql` TLS
SQL, persisted volume reopen, SIGTERM drain, state files, no baked secrets).
`--prebuilt` uses the same runtime user/entrypoint/healthcheck structure as
the Dockerfile runtime stage; run the exact Dockerfile build in CI with ≥5 GB
free Docker storage when registry access is available.

**Integration re-validation after the libpq/psql SCRAM fixes** (`feat/integrate17`,
2026-12-25; debug binary at `/dev/shm/axion-t-integrate17/debug/axion`):
SCRAM now uses the startup user for empty `n=`, accepts libpq's `y,,`/`c=eSws`
channel-binding declaration when `-PLUS` was not offered, and sends
`AuthenticationOk` after `AuthenticationFinal`; unit + wire-transcript tests
cover empty `n=` and `y,,`. `scripts/docker_smoke.sh --prebuilt` passed
end-to-end using real `psql` over TLS (no stdlib fallback): admin HTTPS
health/auth, TLS SQL `SELECT 42`, persisted row create/read, graceful SIGTERM
exit 0 + state files, volume reopen, and no baked secrets. A local `psql`
18.7 TLS `SELECT 42` against `axion serve --config` with `user_file` also
returned `42`.

Helm/Kubernetes/systemd checks run in the same validation pass:

```sh
helm lint deploy/helm/axion
helm lint deploy/helm/axion -f deploy/helm/axion/ci/feature-values.yaml
helm template axion deploy/helm/axion > /tmp/helm-default.yaml
helm template prod deploy/helm/axion \
  -f deploy/helm/axion/ci/feature-values.yaml > /tmp/helm-feature.yaml
helm template prod deploy/helm/axion --set persistence.existingClaim=custom-pvc
kubeconform -strict -summary -kubernetes-version 1.25.0 \
  deploy/kubernetes/axion.yaml /tmp/helm-default.yaml /tmp/helm-feature.yaml
# Summary: Valid, Invalid: 0, Errors: 0, Skipped: 0 (also validated at K8s 1.31.0)
```

Integration chart re-validation additionally rendered default, feature, and a
KMS/FIPS online-backup fixture (29 resources total; kubeconform strict valid),
parsed all three rendered ConfigMap JSONs (`ldap_sasl`, `data_cipher`,
`auth_*`, `online_backup_cipher`/KMS/FIPS keys), and re-ran `helm lint` for
default + feature values, `scripts/docker_smoke.sh --dry-run`, shell `bash -n`,
Python self-checks (`long_soak.py`, `sql_diff_sqlite.py`, `bench_compare.py`),
and `docker compose config --quiet`.

Rendered ConfigMap JSON from default/feature values parses as JSON and the
feature config (admin TLS, scoped admin tokens, JWT/OIDC, LDAP, online backup
key file, state files) was started with the actual release binary using temp
paths/cert/keys; it bound, served, and exited 0 on `SIGTERM`. Raw
`deploy/kubernetes/axion.yaml` config also parsed and started the binary the
same way. `kubectl apply --dry-run=client` could not run without an API server
(discovery connection refused), so live apply/rollout/PVC binding/probes remain
cluster-only checks.

Systemd units: `systemd-analyze verify` exits 0 in a stub root with the
installed paths present; on the host it only reports missing
`/usr/local/bin/axion` and `/usr/local/lib/axion/axion-backup.sh`. The backup
script was exercised with the real binary and a fake `systemctl` state file:
successful incremental create/verify/prune stops and restarts `axion.service`,
and a wrong backup key fails non-zero and still restarts the service. The
root/`runuser` and real PID1 timer/journald paths remain host-only.

## Kubernetes with Helm

The production chart lives in
[`deploy/helm/axion/`](../deploy/helm/axion/) with full values/schema notes in
[`deploy/helm/axion/README.md`](../deploy/helm/axion/README.md); the standalone
raw manifest remains in [`deploy/kubernetes/axion.yaml`](../deploy/kubernetes/axion.yaml).
Chart template rendering/validation is performed with the `helm` CLI (`helm template`/install);
if `helm` is not installed, only static YAML/shell checks are possible and the chart is not
rendered in that environment.
The chart is single-node only (one replica, `Recreate`, `ReadWriteOnce` PVC,
non-root uid/gid `10001`, read-only root filesystem, dropped capabilities,
loopback-only admin HTTP or optional HTTPS via `adminTls.enabled`).

1. Create the required Secrets (never commit real values; see
   [`deploy/helm/axion/examples/secret.example.yaml`](../deploy/helm/axion/examples/secret.example.yaml)):
   - `existingSecret` (default `axion-secrets`): `admin-token` (single-line
     admin bearer token, `openssl rand -hex 32`), `data-key` (single 64-hex
     at-rest data key, `openssl rand -hex 32`), `users.txt` (`user:role:password`
     lines; roles `read_only`, `read_write`, `admin`). Optional keys support JWT
     HS256 secret (`jwt_hs256_secret_file`), JWKS (`jwks_file`), OIDC CA
     (`oidc_tls_ca_file`), and online-backup key ring
     (`online_backup_key_file`/`online_backup_key_env`). The `render-config` init
     container renders `axion.json` and copies `users.txt` into a memory-backed
     `emptyDir` (`/etc/axion`) with mode `0600`, so the server's Unix `user_file`
     permission check passes and the admin token is never in a ConfigMap.
   - `tls.existingSecret` (default `axion-tls`, `kubernetes.io/tls`):
     `tls.crt` + `tls.key` PEM data, mounted read-only at `/etc/axion-tls`.
2. Install or upgrade (set a real image registry/tag/digest, StorageClass, and
   PVC size):

```sh
kubectl create namespace axion
helm upgrade --install axion deploy/helm/axion \
  --namespace axion \
  --set existingSecret=axion-secrets \
  --set tls.existingSecret=axion-tls \
  --set image.repository=registry.example/axiondb \
  --set image.tag=VERSION \
  --set persistence.storageClassName=fast-ssd \
  --set persistence.size=20Gi
kubectl -n axion rollout status deployment/axion
```

The chart renders the current strict `axion serve --config` schema: `addr`,
`data_dir`, `maintenance_interval_ms`, `state_flush_interval_ms`, loopback
`admin_addr`/`admin_token` plus optional scoped `admin_tokens` (`adminTokens` in Helm,
Secret keys copied to memory at mode `0600`), optional admin TLS (`adminTls.enabled` reuses
the TLS Secret cert/key as `admin_tls_cert`/`admin_tls_key` and switches the exec probe to
HTTPS via `AXION_ADMIN_SCHEME`; optional `adminTls.caSecretKey` is copied into the memory
`/etc/axion` volume as `/etc/axion/admin-ca.pem` and supplied to probes via
`AXION_ADMIN_TLS_CA_FILE`; probe host/port env follows `config.adminAddr`), TLS cert/key
+ `require_tls`, `user_file`, optional
JWT/OIDC (`jwt_hs256_secret_file`, `jwks_file`, `oidc_discovery_url`,
`oidc_tls_ca_file`, `jwt_issuer`, `jwt_audience`), LDAP (`auth.ldap.*` mapping the
`ldap_*` schema with Secret-file CA/client cert files, a Secret-substituted
search-bind password, and optional `ldap_sasl: plain` requiring TLS), `data_key_env`,
`data_cipher` (default `xchacha20-poly1305` or `aes-256-gcm`; strict `fips_mode` is not
exposed because serve raw-key paths fail closed), `require_auth`, failed-login lockout
(`auth_max_failures`/`auth_failure_window_secs`/`auth_lockout_secs`), the four durable
operational state files under `/var/lib/axion/state/`, connection cap/timeouts,
`shutdown_grace_ms`, and the `online_backup_*` repository/prefix/incremental/async/
max-jobs/cipher/jobs-file/key/KMS/FIPS/attestation fields. Values marked null/empty
are omitted; `config.extra` merges additional keys only for binaries that actually
support them (the strict parser still rejects unknown keys). `allow_insecure` is
never rendered. Chart validation fails early for missing `existingSecret`/TLS,
TLS-disabled with `require_tls` or `adminTls.enabled`, missing auth source with
`require_auth`, invalid users-file path or cipher, JWT enabled without key/OIDC source or
OIDC-only options without `oidcDiscoveryUrl`, LDAP URL/base DN/TLS/pairing/search-base/
SASL and timeout errors, non-positive `onlineBackup.maxJobs`/`kmsTimeoutMs`, invalid
online backup cipher/attestation/KMS+key exclusivity/FIPS combinations, and auth
rate-limit ranges; the server performs the remaining
fail-closed startup validation (schema types, PEM parsing, credentials, state
paths, online backup repo/key). The chart remains single-node; synchronous HA uses
per-node `axion serve --ha-*` configuration outside this single-replica chart. Admin stays loopback-only; the chart publishes only
PGWire port 5432 through the Service, adds a NetworkPolicy allowing only that port
ingress, a ServiceAccount with no token automount, and a PodDisruptionBudget
(`minAvailable: 1`; disable for planned node drains). The PVC has
`helm.sh/resource-policy: keep` by default.

The chart's probes exec `/usr/local/bin/axion-healthcheck` against loopback
`/health` (or HTTPS when `adminTls.enabled`); keep `terminationGracePeriodSeconds`
(default 30s) above `shutdown_grace_ms` (default 5000ms) so SIGTERM drains and
flushes operational state. `SIGHUP` reloads TLS/admin TLS, SCRAM user files,
JWT/OIDC files/settings, LDAP URL/bind credentials/TLS files, and the admin token
for new connections without a listener restart (`kubectl exec ... -- kill -HUP 1`
after the Secret projection updates); immutable config changes, ConfigMap changes,
and image/TLS-Secret rollouts still require
`kubectl -n axion rollout restart deployment/axion`
(Helm's config checksum only rolls Pods for ConfigMap changes). Admin
`/config`/`/metrics` checks require the bearer token and a debug container or
`kubectl exec` against the loopback listener; never expose admin in a
Service/Ingress. When `adminTls.enabled` is true, the shared TLS certificate must
cover the probe host (default `127.0.0.1`, or override `config.adminAddr` and the
chart passes its host/port to probes), otherwise exec probes fail hostname
verification even with `adminTls.caSecretKey`. Take and verify an encrypted backup
before upgrades; `Recreate` causes brief downtime and there is no rolling upgrade
with mixed versions on one data directory.

## Release Packaging

Build a release tarball, checksums, optional SBOM, and optional detached
signatures (default output `dist/`):

```sh
scripts/package_release.sh
# explicit binary / no rebuild / custom output:
scripts/package_release.sh --binary target/release/axion --out-dir dist --version 0.1.0
scripts/package_release.sh --dry-run

# provenance: deterministic SBOM + GPG signature (key must be in secret keyring)
scripts/package_release.sh --sbom --sign-gpg <key-id>
# OpenSSL fallback signature instead of (or alongside) GPG:
scripts/package_release.sh --sbom --sign-openssl /path/to/release-key.pem
```

It runs `cargo build --release --locked -p axion-cli --bin axion` unless
`--skip-build`/`--binary` is supplied. `--dry-run` validates repository inputs,
tool availability, SBOM generator presence, GPG secret-key presence, and
OpenSSL key readability without building, creating keys, or writing artifacts.
Signing tool/key errors fail before packaging with a clear message.

Outputs in `<out-dir>`:

```text
axion-<version>-linux-<arch>.tar.gz
SHA256SUMS                                  # sha256 for tarball + SBOM (when generated)
axion-<version>-linux-<arch>.tar.gz.sha256  # per-archive checksum (legacy convenience)
axion-<version>-linux-<arch>.sbom.cdx.json  # with --sbom (CycloneDX 1.5 JSON)
<artifact>.asc                              # with --sign-gpg (gpg --detach-sign --armor)
<artifact>.sig                              # with --sign-openssl (openssl dgst -sha256)
```

With `--sign-gpg`, every artifact (tarball, SBOM when present, and
`SHA256SUMS`) gets an armored detached `.asc` signature. With
`--sign-openssl`, every artifact gets a raw detached `.sig` signature using the
supplied private key (default SHA-256 PKCS#1 v1.5 for RSA keys). The archive
contains:

```text
axion-<version>-linux-<arch>/
  bin/axion                 # release CLI binary
  bin/axion-healthcheck     # deploy/healthcheck.sh probe
  etc/axion/axion.example.json
  deploy/systemd/           # hardened units, env examples, backup script/timer
  deploy/kubernetes/        # raw single-node manifest + README
  deploy/helm/axion/        # production Helm chart + examples/README
  deploy/docker-compose.yml
  deploy/axion.example.json
  deploy/healthcheck.sh
  docs/                     # deployment, backup, operations, enterprise, ...
  README.md
```

The SBOM (`scripts/generate_sbom.py`, stdlib Python 3.11+ `tomllib`) lists every
package in `Cargo.lock` sorted by `(name, version, source, checksum)` with
`pkg:cargo/<name>@<version>` purls, SHA-256 hashes from the lockfile checksums,
`cargo.source`/`cargo.checksum` properties (`local`/`none` for workspace
crates), and license `NOASSERTION` (licenses are not resolved from crate
metadata). Timestamp defaults to `1970-01-01T00:00:00Z` and the serial number is
derived from the sorted component set; set `SOURCE_DATE_EPOCH` if a real
timestamp is required, otherwise reruns are byte-identical:

```sh
python3 scripts/generate_sbom.py --lockfile Cargo.lock --name axiondb \
  --version 0.1.0 --output dist/axion-0.1.0.sbom.cdx.json
```

Install on a host (adapt paths to your policy):

```sh
version=0.1.0; arch=x86_64
sha256sum -c SHA256SUMS
tar -xzf "axion-${version}-linux-${arch}.tar.gz"
cd "axion-${version}-linux-${arch}"
sudo install -o root -g root -m 0755 bin/axion /usr/local/bin/axion
sudo install -o root -g root -m 0755 bin/axion-healthcheck /usr/local/bin/axion-healthcheck
sudo install -d -o root -g root -m 0755 /usr/share/doc/axiondb
sudo cp -R docs/. /usr/share/doc/axiondb/
sudo install -m 0644 etc/axion/axion.example.json /etc/axion/axion.example.json
# then follow the systemd or Kubernetes/Helm steps using deploy/ from the archive
```

Verify signatures out of band (import the release public key first):

```sh
gpg --verify SHA256SUMS.asc SHA256SUMS
gpg --verify "axion-${version}-linux-${arch}.tar.gz.asc" \
  "axion-${version}-linux-${arch}.tar.gz"
# or OpenSSL with the release public key:
openssl dgst -sha256 -verify release-key.pub.pem \
  -signature SHA256SUMS.sig SHA256SUMS
```

Checksums detect corruption; authenticity comes only from a signature made with
a key you trust independently (and GPG trust/web-of-trust or OpenSSL public-key
distribution is an operational responsibility, not bundled here). There is no
keyless Sigstore/cosign, SLSA provenance, in-toto attestation, transparency-log
timestamp, or signed container image produced by this repository; treat the
SBOM as dependency inventory derived from `Cargo.lock`, not a vulnerability
scan or license audit.

## Secure Config Generation

Start from [`deploy/axion.example.json`](../deploy/axion.example.json). Production values
must set `require_tls: true` and a non-loopback listener only with TLS cert/key. The JSON
schema is strict: `allow_insecure` is CLI-only and must not appear in the file (it is rejected
as an unknown key). The server's legacy CLI defaults are unauthenticated plaintext
(`PgServer::bind`), so the JSON config — not the old flag-only `axion serve` invocation — is
required for production.

Example config shape:

```json
{
  "addr": "0.0.0.0:5432",
  "data_dir": "/var/lib/axion",
  "profile": "server,search",
  "maintenance_interval_ms": 1000,
  "state_flush_interval_ms": 5000,
  "admin_addr": "127.0.0.1:9090",
  "admin_token": "REPLACE_WITH_ADMIN_TOKEN",
  "admin_tokens_file": "/etc/axion/admin_tokens.json",
  "admin_tls_cert": "/etc/axion/tls/fullchain.pem",
  "admin_tls_key": "/etc/axion/tls/privkey.pem",
  "tls_cert": "/etc/axion/tls/fullchain.pem",
  "tls_key": "/etc/axion/tls/privkey.pem",
  "require_tls": true,
  "user_file": "/etc/axion/users.txt",
  "data_key_env": "AXION_DATA_KEY",
  "data_cipher": "xchacha20-poly1305",
  "api_keys_file": "/var/lib/axion/state/api_keys.json",
  "audit_file": "/var/lib/axion/state/audit.jsonl",
  "audit_max_entries": 10000,
  "quota_file": "/var/lib/axion/state/quotas.json",
  "metrics_file": "/var/lib/axion/state/metrics.json",
  "max_connections": 128,
  "max_pending_queries": 1024,
  "auth_max_failures": 10,
  "auth_failure_window_secs": 300,
  "auth_lockout_secs": 30,
  "read_timeout_ms": 30000,
  "write_timeout_ms": 30000,
  "idle_timeout_ms": 600000,
  "shutdown_grace_ms": 5000
}
```

- `addr` is the PGWire listener; `data_dir` must be dedicated to this process.
- `profile` (JSON) / `--profile` selects compiled capabilities through `axion::Profile`
  (precedence CLI/config > `AXION_PROFILE` > default `server`). The CLI enables `server`,
  `search`, `sync`, and `ha`; uncompiled capabilities (`analytics`) and profiles without
  `server` fail closed before binding/opening `data_dir`. `cluster` resolves only as the
  compiled `server`+`ha` composition gate (no sharded router is started). The default
  remains `server` for compatibility. Profile validation is compile-time capability gating:
  HA still requires `--ha-*` flags, sync starts only when `sync_addr` is configured, and
  analytics/lakehouse serving remain separate crates/features until later phases.
- `sql_http_addr` optionally starts `axion-sql-http` in the same process over the same
  `TableEngine` as PGWire (profile `server` resolves `sql-http`; compiled `sql-http` is
  required). It uses the strict `sql_http_token` / `sql_http_token_file` /
  `sql_http_token_env` auth source (mutually exclusive; files require mode `0600`),
  `sql_http_read_only`, and `sql_http_max_request_bytes` / `sql_http_max_sql_bytes` /
  `sql_http_max_result_rows` / `sql_http_max_response_bytes` / `sql_http_max_statements`
  limits (all `> 0`). Other `sql_http_*` keys require `sql_http_addr`. SQL HTTP is TLS-only
  when the shared `tls_cert`/`tls_key` pair is configured (no plaintext fallback); otherwise it
  is plaintext and non-loopback `sql_http_addr` is refused unless a token is configured (no
  `--allow-insecure` bypass). The analytics listener uses the same TLS pair (TLS-only when
  configured). Both listeners share the SIGINT/SIGTERM shutdown flag, so graceful stop drains/flushes both;
  active SQL HTTP and analytics connection handlers are drained up to 5 s on shutdown
  (still-blocked handlers fall back to socket timeouts), and `http://<sql_http_addr>/health`
  (or `https://` when TLS is enabled) is its readiness endpoint. `profile`, `sql_http_addr`,
  token sources, read-only, and limits are immutable across SIGHUP (restart required).
  Optional shared-engine SQL HTTP example (loopback only; omit `sql_http_token*`; configure
  `tls_cert`/`tls_key` for HTTPS or use `0.0.0.0:8080` only with `sql_http_token_file`/`sql_http_token_env` and TLS):
  `"sql_http_addr": "127.0.0.1:8080", "sql_http_read_only": true,
  "sql_http_max_result_rows": 1000`. See the facade server section of
  [docs/facade.md](facade.md) for the library API and limits.
- `sync_addr` optionally starts `axion-sync-server` (HTTP/WS/SSE authority: `/sync`,
  `/sync/chunked`, `/ws`, `/sync/sse`, `/health`, `/search/*`, static files) in the same
  process with the shared SIGINT/SIGTERM shutdown flag. `profile` must include `sync`,
  and other sync keys require `sync_addr`: `sync_data_dir` (default `<data_dir>/sync`,
  separate `RowStore` prefix `sync_auth`), `sync_static_root` (default `sync_data_dir`;
  no implicit repo-root static serving in `axion serve`, unlike the standalone binary),
  `sync_token`/`sync_token_file`/`sync_token_env` (mutually exclusive bearer auth; all
  endpoints except `GET /health` require `Authorization: Bearer`), and paired
  `sync_tls_cert`/`sync_tls_key` (rustls TLS-only; no plaintext fallback; key mode 0600),
  optional `sync_tls_ca`/`sync_tls_require` (mTLS client-cert verification; require needs CA),
  and bounded failed-auth lockout `sync_auth_max_failures`/`sync_auth_failure_window_secs`/
  `sync_auth_lockout_secs` (defaults 10/300/30; 0 max-failures disables; 429 + Retry-After).
  Non-loopback `sync_addr` is rejected unless a token or TLS is configured or CLI-only
  `--allow-insecure` is passed. With `data_key_*` configured the sync authority and
  search snapshots are encrypted via `EncryptedEnv` (marker file fails closed on missing
  key or plaintext/encrypted mix) and `axion rekey` migrates `<data_dir>/sync` with
  preflight key/marker checks and new-key verification. Accepted sync rows+seq and full
  durable authority state (history, commit dedupe, query/subscription metadata, policies,
  schemas, views) plus search snapshots are mirrored into SQL `axion_sync_rows`/
  `axion_sync_meta`/`axion_sync_state`/`axion_sync_search`/`axion_sync_bridge_meta` tables
  (typed declarative rows, CRC32C/versioned) and covered by checkpoints/online backups/HA
  primary WAL replication; startup verifies/restores and fails closed on corruption/
  divergence/partial states; mirror apply failures leave a durable pending marker and
  auto-reconcile on the next request/startup; HA standby mirror is read-only. `sync_addr`,
  `sync_data_dir`, `sync_static_root`, `sync_token*`, and `sync_auth_*` rate-limit keys are
  immutable across SIGHUP; sync TLS cert/key/CA/require hot-reload on SIGHUP for new
  connections (invalid reload keeps previous TLS); sync `/health` is its readiness endpoint.
  Limits: sync failed-auth lockout is per peer IP/in-memory/per-process (not shared across
  nodes, resets on restart), single shared bearer role, mTLS has no OCSP/CRL/identity mapping,
  standalone `axion-sync-server` has no SQL mirror, sync handlers drain up to 2 s on stop
  then detach, static serving is optional and path-confined.
- `maintenance_interval_ms` drives background WAL checkpoint/maintenance; `0` disables
  it. Keep it enabled in production.
- `state_flush_interval_ms` controls periodic dirty quota/metrics flush while serving
  (default `5000`, `0` disables, max `86400000`). API-key and audit mutations are
  synchronous; a hard crash can lose up to roughly this interval of quota/metrics usage.
  QoS policy/session runtime state remains in memory.
- `admin_addr` should be loopback (`127.0.0.1:9090`) on VMs, or a private pod/container
  address that is never published. `admin_token` is the legacy full-access secret; use
  `admin_token_file` or `admin_token_env` to supply it from a secret file or environment
  instead of inline JSON (mutually exclusive, `openssl rand -hex 32`). For least privilege,
  add scoped `admin_tokens` inline or via `admin_tokens_file`:
  `[{"token":"...","scopes":["read"],"label":"monitoring"}]`. Each entry accepts exactly one
  of `token`, `token_env`, or `token_file`; `scopes` are additive from `read`, `ops`, `keys`,
  `backup`, and `full`/`admin`. Scoped tokens are mutable on `SIGHUP` (files/env are
  re-read); invalid/empty/duplicate/unknown-scope entries fail closed before bind or reload.
  Treat token files/config as secret material (mode `0600`, or in Kubernetes render them
  from a Secret as shown in `deploy/kubernetes/axion.yaml`). Never commit a real config or
  mount it into a public ConfigMap. Tokens are never logged or audited; audit records use
  the entry label (`admin:<label>`) and denials/successes update
  `pgwire_admin_requests_total{route,status}`. To serve admin over HTTPS,
  add paired `admin_tls_cert` and `admin_tls_key` PEM paths (validated with
  `load_tls_config`; both required and `admin_addr` must be set); without them admin is
  plaintext HTTP as before. When enabling admin TLS, update health probes to
  `AXION_ADMIN_SCHEME=https` with `AXION_ADMIN_TLS_CA_FILE` or the system CA store.
- `users` / `user_file`: prefer `user_file` (for example `/etc/axion/users.txt`) outside
  the config JSON. The file is **line-based**, not JSON: `user:role:password` per line,
  with blank lines and `#` comments skipped and roles `read_only`, `read_write`, or
  `admin`. On Unix it must be a regular file with no group/other permission bits
  (`chmod 600`); duplicate users across `users`/`user_file`, invalid lines/roles, empty
  passwords, or newlines in fields fail startup closed. Assign least-privilege roles and
  do not reuse the admin role for applications. SCRAM-SHA-256 verifies passwords with
  PBKDF2-HMAC-SHA256; use long random passwords.
- `jwt_*` / `oidc_*`: optional standalone JWT/OIDC auth. Supported token algorithms are
  HS256, RS256, and ES256 (P-256 only). Configure issuer/audience/expiry checks; OIDC HTTPS
  requires explicit CA trust (`oidc_tls_ca_file`, or `oidc_system_roots: true` reading
  `SSL_CERT_FILE` or `/etc/ssl/certs/ca-certificates.crt`; explicit CA wins), and keys are
  validated with synchronous refresh on the auth path unless
  `oidc_background_refresh_secs` enables the background refresh worker (`0` disables).
  OIDC transport supports bounded HTTP redirects (default 5), rejects HTTPS->HTTP
  downgrades, strips credentials across authority changes, and supports HTTP(S) proxy
  overrides `oidc_http_proxy`/`oidc_https_proxy` (`""` disables env proxy; `CONNECT` for
  HTTPS; `https://` proxies verify with the configured OIDC TLS roots and support optional
  `user:pass@` basic proxy auth). All `oidc_*` transport keys require
  `oidc_discovery_url`. `jwt_hs256_secret` and `jwt_hs256_secret_file` are mutually
  exclusive. Put HMAC secrets in an env/file-backed secret, not in source control.
  `jwt_*` is an alternative or complement to SCRAM and LDAP. Remove fields your build does
  not recognize.
- `ldap_*`: optional LDAP v3 password authentication. `ldap_url` must be `ldap://host[:port]`
  or `ldaps://host[:port]` (defaults 389/636; no path/query/credentials) and requires
  `ldap_base_dn`. `ldap_tls_mode` is `plain`, `start_tls`, or `ldaps` and defaults from the
  URL scheme (must agree with it). StartTLS/LDAPS fail closed unless `ldap_tls_ca_file` or
  `ldap_tls_system_roots: true` is set (explicit CA wins; system roots read `SSL_CERT_FILE` or
  `/etc/ssl/certs/ca-certificates.crt`); optional paired `ldap_tls_client_cert`/
  `ldap_tls_client_key` enable mTLS, and `ldap_tls_server_name` overrides SNI/verification.
  Direct bind uses `ldap_bind_dn_template` (`{user}`/`{base_dn}`, default
  `uid={user},{base_dn}`); search-then-bind uses `ldap_user_search_base`/`filter` with an
  optional paired `ldap_search_bind_dn`/`ldap_search_bind_password` service account.
  Groups come from `ldap_user_groups_attribute` (default `memberOf`) and/or
  `ldap_group_search_base`/`filter`/`attribute`, mapped via `ldap_group_roles`
  (`{group: "read_only"|"read_write"|"admin"}`) and `ldap_group_tenants`; optional
  `ldap_tenant_attribute` overrides group tenant mapping. `ldap_connect_timeout_secs`/
  `ldap_io_timeout_secs` default 5, `ldap_page_size` enables RFC 2696 paging (0 disables),
  `ldap_max_search_entries`/`ldap_max_search_pages` default 1024/64, and
  `ldap_follow_referrals` (default false) follows `ldap://`/`ldaps://` referrals
  anonymously, recursively with loop detection and bounded hops/entries. Keep `ldap_search_bind_password` out of world-readable config files
  (mode `0640 root:axion` or a Secret-rendered config; prefer a read-only service account).
  Invalid URLs/TLS modes/CA/client files/filters/maps/timeouts/caps fail startup before bind.
  Auth precedence: API key/tenant token, JWT startup token, LDAP password (pluggable
  authenticator), then SCRAM password; LDAP shadows SCRAM for password logins when both are
  configured, while JWT/API keys still work. `require_auth` accepts LDAP alone or combined.
  `ldap_sasl: "plain"` enables LDAP SASL PLAIN bind only over StartTLS/LDAPS (rejected over
  plain LDAP; SASL EXTERNAL is unsupported). Direct `ldap_bind_dn_template` `{user}` values
  are RFC 4514-escaped.
- `data_key_file` / `data_key_env`: enables at-rest encryption through `EncryptedEnv`.
  Prefer `data_key_env` (for example `AXION_DATA_KEY`) for containers/systemd
  (systemd `EnvironmentFile` or a container secret env var) or `data_key_file` on VMs.
  `data_cipher` / `--data-cipher` selects `xchacha20-poly1305` (default) or
  `aes-256-gcm` for new files; existing headers are auto-detected. `fips_mode` /
  `--fips-mode` currently fails closed on serve because raw data-dir keys are not
  provider-attested; see `docs/fips-kms.md` for the strict backup/KMS path and the
  explicit external FIPS certification requirement.
  The value is **exactly 64 hex characters = 32 bytes** (surrounding whitespace/newline
  trimmed); file and env are mutually exclusive. This is a single key consumed directly,
  not a key ring: `axion serve` does not do online key-ring rotation for the data
  directory. Generate with `openssl rand -hex 32`. Use a **different** key/ring for
  backups (the backup CLI does accept a key ring as documented below). Changing the data
  key requires the offline `axion rekey` migration documented below (stop the server,
  re-encrypt into a new directory, verify, then swap) and preserving old keys/copies as
  appropriate.
- `api_keys_file`, `audit_file`, `audit_max_entries`, `quota_file`, `metrics_file`: optional durable operational
  state files. `api_keys_file` is loaded if present or created atomically at bind; API-key
  create/revoke writes are synchronous and mode `0600` on Unix. `audit_file` loads/appends
  JSONL durably per record (append + fsync) and is atomically rewritten on flush/shutdown
  unless `audit_max_entries` evicted older in-memory records (in that case the append-only
  file is preserved and only missing retained tail records are appended). `audit_max_entries`
  caps the in-memory audit ring (production default `10000`, must be `> 0`); durable file
  appends are never truncated by the cap.
  `quota_file` loads at bind and is persisted on admin/API resets, periodic dirty flush
  (`state_flush_interval_ms`), and flush/shutdown. `metrics_file` loads at bind and is
  persisted on periodic dirty flush and flush/shutdown; clean state is not rewritten.
  Corrupt existing state fails bind closed. Paths must be non-empty, unique across these keys, and must not be a
  directory; if a parent path exists it must be a directory (missing parent directories
  are created on persistence). Operational state files are outside the engine backup
  manifest; copy them separately if you need them after a restore.
- `max_connections`: optional cap on concurrent PGWire connections; must be `> 0` when
  set (default unlimited). Excess connections receive PostgreSQL `53300`
  (`too many connections`) and close, incrementing
  `pgwire_connections_rejected_total{reason="max_connections"}`.
- `max_pending_queries`: cap on queued plus accepted in-flight pending queries waiting for
  the group committer (default `1024`, must be `> 0`). Excess queries fail fast with
  SQLSTATE `53300` (`too many pending queries; query queue full ...`), audit failure, and
  `pgwire_query_queue_rejections_total{reason="queue_full",class=...}`; queue drain is
  bounded FIFO batches with service-class priority inside each batch, and `GET /config`
  exposes `max_pending_queries`/`query_queue_depth`. Pair with `max_connections` and
  timeouts to bound connection thread memory; see `docs/operations.md`.
- `auth_max_failures` / `auth_failure_window_secs` / `auth_lockout_secs`: per-username
  failed-login lockout (defaults `10`/`300`/`30`; `auth_max_failures: 0` disables). The
  limiter is in-memory per process, bounded, not shared across nodes or keyed by client IP;
  lockout rejection returns SQLSTATE `28000` before credential verification and is audited/
  metered (`pgwire_auth_rate_limited_total`/`pgwire_auth_lockouts_total`). These settings
  are immutable across SIGHUP.
- `read_timeout_ms`, `write_timeout_ms`, `idle_timeout_ms`: optional socket timeouts in
  milliseconds; must be `> 0` when set. Idle timeout is combined with read timeout using
  the smaller value. Set timeouts to bound slow clients and graceful-shutdown drain time.
- `shutdown_grace_ms`: maximum drain time for active handlers on graceful shutdown
  (default `5000`; `0` detaches immediately).
- `online_backup_repo` / `online_backup_prefix` / `online_backup_incremental` /
  `online_backup_async` / `online_backup_max_jobs` / `online_backup_jobs_file` /
  `online_backup_key_file` / `online_backup_key_env`: optional online backup configuration.
  `online_backup_repo` enables the admin `POST /backups`, `GET /backups`, and
  `/backups/jobs` endpoints and points the server at the same repository layout used by the
  offline CLI. `online_backup_prefix` defaults to `axion`. `online_backup_incremental`
  defaults to `false` (the first incremental request still creates a full backup).
  `online_backup_async` defaults to `false` (request body `{"async":true|false}` overrides per
  request); `online_backup_max_jobs` caps retained terminal job records (default `100`, must be
  `> 0`). `online_backup_jobs_file` optionally persists job records atomically (JSON, mode
  `0600` Unix, loaded at bind, missing file initialized empty, corrupt state fails startup
  closed and is left untouched for recovery); queued/running records restore as terminal
  `failed` with an interruption note and monotonic `job_id`s continue. Without that file job
  history is in-memory and resets on restart. The engine mutex is held only for snapshot
  staging (flush/sync, metadata/catalog capture, SST hardlink/copy, mutable manifest/WAL copy);
  repository blob copy/encryption/manifest commit runs outside the lock while SQL executes.
  Legacy fallback (no `source_data_dir` or staging unavailable) holds the engine lock for the
  whole copy, so SQL pauses for the entire backup. Cancellation is cooperative between
  files/blobs and staging boundaries.
  `online_backup_key_file` or `online_backup_key_env` (mutually exclusive with each other
  and with `online_backup_kms_url`) supplies the encrypted backup key ring; the server reuses
  `data_key_file` / `data_key_env` for an encrypted data-directory source environment.
  `online_backup_cipher` selects `xchacha20-poly1305` (default) or `aes-256-gcm`. For an
  external provider set `online_backup_kms_url` (plain HTTP; terminate TLS via a local
  proxy), optional `online_backup_kms_timeout_ms` (default `5000`) and
  `online_backup_kms_token_env`; `online_backup_fips_mode: true` fails closed unless KMS
  URL, `aes-256-gcm`, and all three operator-declared
  `online_backup_kms_attestation_provider/module/certificate` fields are set (attestation
  is metadata, not certification; see `docs/fips-kms.md`). Validate the repository path and
  key source at startup; if using `online_backup_key_env` or KMS token env, ensure the
  variables are present in the server service environment (for example add
  `EnvironmentFile=/etc/axion/backup.env` to `axion.service` or use key files with
  `0640 root:axion`).
- `fips_mode`: strict fail-closed policy gate for serve; currently always rejects startup
  because raw serve data-dir keys/plaintext are not provider-attested (the online-backup
  KMS path above is configured separately with `online_backup_fips_mode`).
- `ha_*`: synchronous HA keys (`ha_role`, `ha_node_id`, `ha_listen`, `ha_peers`,
  `ha_primary_addr`, `ha_sync_replicas`, `ha_promote`, `ha_force_promote`,
  `ha_quorum_timeout_ms`, `ha_io_timeout_ms`, `ha_token`/`ha_token_file`/`ha_token_env`,
  `ha_key_file`/`ha_key_env`, `ha_tls_cert`/`ha_tls_key`/`ha_tls_ca`/`ha_tls_require`,
  `ha_tls_client_cert`/`ha_tls_client_key`/`ha_tls_server_name`,
  `ha_compact_after_entries`/`ha_compact_after_bytes`, `ha_auto_election`,
  `ha_election_timeout_ms`/`ha_heartbeat_interval_ms`/`ha_leader_lease_ms`,
  `ha_read_max_staleness_ms`) mirror the `--ha-*` flags; see [docs/ha.md](ha.md) for
  cluster configuration, TLS/mTLS, compaction/snapshot behavior (automatic promotion-base
  snapshot + on-demand lagging-standby resnapshot), auto-election/lease semantics with
  pre-vote, quorum-approved dynamic membership/drain/transfer via `axion-ha
  add-member|remove-member|drain|promote-other` (state v4 persisted, single change at a
  time), follower read consistency, validation, and limits (2-node auto rejected, 512MiB
  in-memory snapshot transfer cap, no full joint-consensus membership log/immutable member
  addresses, isolated removed nodes must be stopped/cleaned, `promote_other` requires an
  auto target, HA payloads plaintext on the wire unless TLS/mTLS). Encrypted HA (`AXHE` state/log/
  snapshot, data key or separate `ha_key_file`/`ha_key_env`, per-node local keys, fail
  closed on wrong key/tamper/truncation, plaintext legacy compatibility) is supported;
  `axion rekey` re-encrypts `.axion-ha-*` files and accepts `--old-ha-key-file`/
  `--old-ha-key-env`/`--new-ha-key-file`/`--new-ha-key-env` (defaulting to data keys).
- `allow_insecure`: CLI-only (`--allow-insecure`); never include in JSON.

Generate secrets and permissions on a VM/systemd host (create the user first):

```sh
sudo groupadd --system axion
sudo useradd --system --gid axion --no-create-home --shell /usr/sbin/nologin --home-dir /var/lib/axion axion
sudo install -d -o root -g axion -m 0750 /etc/axion
sudo install -d -o root -g axion -m 0750 /etc/axion/tls
sudo install -d -o axion -g axion -m 0750 /var/lib/axion
sudo install -d -o axion -g axion -m 0750 /var/backups/axion
sudo install -d -o root -g root -m 0755 /usr/local/lib/axion

# Secrets: generate, never paste into shell history on shared hosts or git.
openssl rand -hex 32     # admin_token or admin_token_file/env secret
openssl rand -hex 32     # optional scoped admin token (e.g. read-only monitoring)
openssl rand -hex 32     # data_key for /etc/axion/axion.env (single 64-hex key)
openssl rand -hex 32     # backup key id in /etc/axion/backup.env key ring
```

Recommended ownership/modes:

| Path | Owner:Group | Mode | Notes |
| --- | --- | --- | --- |
| `/etc/axion` | `root:axion` | `0750` | Directory |
| `/etc/axion/axion.json` | `root:axion` | `0640` | Contains admin token/secrets; or render at boot |
| `/etc/axion/users.txt` | `axion:axion` | `0600` | SCRAM users (`user:role:password` lines); owner is the server user so the Unix permission check (no group/other bits) passes |
| `/etc/axion/axion.env` | `root:root` | `0600` | `AXION_DATA_KEY=<64-hex>` data key; read by systemd for `axion.service` and `axion-backup.service` |
| `/etc/axion/backup.env` | `root:root` | `0600` | Backup key ring + repo settings |
| `/etc/axion/tls/fullchain.pem` | `root:root` | `0644` | Certificate chain |
| `/etc/axion/tls/privkey.pem` | `root:axion` | `0640` | Private key; readable only by the server group |
| `/var/lib/axion` | `axion:axion` | `0750` | Data directory; single writer |
| `/var/backups/axion` | `axion:axion` | `0750` | Encrypted backup repository |

For Compose, the mounted config/credentials are read as uid `10001`. `axion.json` and
TLS files can be `0440 root:10001` or owned by uid `10001`; `users.txt` must pass the
server's Unix permission check (no group/other bits), so make it `0600` owned by uid
`10001` (`sudo chown 10001:10001 users.txt && chmod 600 users.txt`). For Kubernetes,
the manifest's init container copies the Secret item into `/etc/axion/users.txt` with
mode `0600` before `axion serve` starts. Do not loosen permissions to world-readable
(`0644`) for files containing secrets.

For systemd, install and enable:

```sh
sudo install -o root -g root -m 0644 deploy/systemd/axion.service /etc/systemd/system/
sudo install -o root -g root -m 0644 deploy/systemd/axion-backup.service /etc/systemd/system/
sudo install -o root -g root -m 0644 deploy/systemd/axion-backup.timer /etc/systemd/system/
sudo install -o root -g root -m 0755 deploy/systemd/axion-backup.sh /usr/local/lib/axion/axion-backup.sh
sudo cp deploy/systemd/axion.env.example /etc/axion/axion.env
sudo cp deploy/systemd/axion-backup.env.example /etc/axion/backup.env
# edit axion.env with the single 64-hex data key and backup.env with the backup key ring
sudo chmod 0600 /etc/axion/axion.env /etc/axion/backup.env
# create /etc/axion/axion.json and /etc/axion/users.txt (owner axion, mode 0600), then:
sudo systemctl daemon-reload
sudo systemctl enable --now axion.service axion-backup.timer
sudo systemctl status axion.service axion-backup.timer
sudo journalctl -u axion.service -f
```

`axion.service` runs as the dedicated `axion` user with `ProtectSystem=strict`,
`ReadWritePaths=/var/lib/axion`, `NoNewPrivileges=true`, an empty capability bounding set,
and journald logging. `axion.service` requires `/etc/axion/axion.env` to exist; adapt the
unit if your config uses only `data_key_file`. `axion-backup.service` loads both
`/etc/axion/axion.env` (for `AXION_DATA_KEY`, passed to `backup create --data-key-env`) and
`/etc/axion/backup.env` (backup key ring and repository settings).

Validate JSON before starting:

```sh
python3 -m json.tool /etc/axion/axion.json >/dev/null
sudo test "$(stat -c %a /etc/axion/users.txt)" = 600
sudo awk -F: 'NF==0 || /^#/ {next} NF!=3 {bad=1} END {exit bad}' /etc/axion/users.txt
```

Unit hardening validation (no running systemd required):

```sh
systemd-analyze verify \
  deploy/systemd/axion.service deploy/systemd/axion-backup.service deploy/systemd/axion-backup.timer
# Host output only notes the not-yet-installed /usr/local binaries; verify exits 0
# when those paths exist (or in a stub root with stubs).
```

For a backup-script integration check without a systemd PID1, set
`AXION_BIN`, `AXION_DATA_DIR`, `AXION_BACKUP_REPO`, `AXION_DATA_KEY`,
`AXION_BACKUP_KEY`, and `PATH` to a fake `systemctl` logging stop/start and
tracking active state; run `sh deploy/systemd/axion-backup.sh` and confirm
create/verify/prune plus restart on both success and failure.

## TLS, Auth, ACLs, and Firewall

- **PGWire TLS**: rustls loads the PEM cert chain and private key at startup. Set
  `require_tls: true` so clients cannot use plaintext. Clients connect with
  `sslmode=require`/`verify-full`; distribute the CA certificate out of band. There is
  no client-certificate (mTLS) authentication in the server or OCSP/CRL handling; use
  SCRAM/JWT plus network controls.
- **SCRAM / JWT**: enable at least SCRAM users or JWT/OIDC. With neither, the server's
  legacy behavior is unauthenticated plaintext. Existing authenticated sessions are not
  created/revoked; existing authenticated API-key sessions fail subsequent queries with SQLSTATE `42501` after revocation/expiry.
- **Admin HTTP/HTTPS**: `/health` is intentionally unauthenticated; all other admin routes
  require a bearer token when `admin_token` or scoped `admin_tokens` are configured
  (`401` missing/wrong, `403` insufficient scope; scopes `read`, `ops`, `keys`, `backup`,
  `full`/`admin`). The admin
  server defaults to plaintext HTTP, handles one request per connection, and can be
  switched to TLS by configuring a paired `admin_tls_cert`/`admin_tls_key` PEM (same
  `load_tls_config` validation as PGWire; requires `admin_addr`). Prefer HTTPS for any
  non-loopback admin access, and still restrict it to loopback/private networks or a
  local authenticating proxy. Never publish port 9090 in Docker/Kubernetes.
- **Firewall/ACL**: allow TCP 5432 only from application hosts/subnets (or Kubernetes
  pods via NetworkPolicy/Service). Deny inbound 9090 from everything except the local
  proxy/monitoring host. Restrict outbound egress if OIDC/LDAP is not needed. For
  containers, publish only `127.0.0.1:5432:5432` (or a private interface) and keep admin
  on an internal/unpublished port.
- **Certificate renewal**: replace `fullchain.pem`/`privkey.pem` (or the Kubernetes TLS
  Secret, and `admin_tls_cert`/`admin_tls_key` and `sync_tls_cert`/`sync_tls_key`/
  `sync_tls_ca` files if configured), then send `SIGHUP` (`systemctl reload axion` with
  the provided unit, or `kill -HUP <pid>`; standalone `axion-sync-server` also reloads
  its `--tls-cert`/`--tls-key`/`--tls-ca` files on SIGHUP) to atomically reload
  PGWire/admin/sync TLS for new connections. Existing connections keep their old TLS
  session until closed; restart if you need to force-terminate them. If renewal files
  or CA/require settings are invalid, the reload logs an error and keeps the previous
  certificates/config.

## Data Directory and PVC Sizing

`data_dir` contains the authoritative WAL, LSM manifests/SSTs, catalog, and search
indexes persisted by the SQL engine. It must be a local or block-backed filesystem with
working `fsync` semantics, on a single writer.

- **Capacity**: size for live data + WAL retention + checkpoint/compaction headroom +
  temporary repair/restore space. A practical starting point is `2.5–3x` expected live
  data, with at least 20–30% free space at all times; WAL/checkpoint spikes and SST
  compaction can exceed steady-state usage. Keep the backup repository on separate
  storage sized to `keep` full backups plus incremental growth (content deduplication
  reuses unchanged blobs, but do not assume block-level deltas).
- **Kubernetes PVC**: `ReadWriteOnce`, one replica, `Recreate` deployment strategy. Do
  not use `ReadWriteMany` or mount the same PVC into multiple pods. The example requests
  20Gi; adjust `storageClassName` and size. `fsGroup: 10001` makes the volume writable by
  the non-root container.
- **Memory**: there is no hard process memory cap in `serve`; metadata/indexes, memtable,
  and concurrent queries/connections consume RAM. Set container memory limits with
  headroom and monitor restarts/OOMs; per-request limits are not a substitute for sizing.
- **Filesystem**: NFS/network filesystems are not validated for WAL/fsync correctness;
  prefer local SSD or block storage. Do not manually delete WAL/SST/manifest files.

## Backup, Verify, Restore, Rewrap, and PITR

`axion-backup` writes a content-addressed repository:

```text
<repo>/
  manifests/<backup_id:016>.manifest   # atomic commit marker, optional AEAD envelope
  blobs/<mode>-<size>-<crc32c>-<fnv64> # plaintext or XChaCha20-Poly1305 encrypted blobs
```

The manifest records parent/chain IDs, `checkpoint_lsn`, `backup_lsn`, WAL generation,
catalog/schema versions/fingerprint, encoded schemas, and per-file CRC32C/FNV-64/blob
references. Incremental backups reuse unchanged content-addressed blobs and remain
self-contained manifests. Encrypted backups support XChaCha20-Poly1305 (default) and
AES-256-GCM v2 envelopes plus optional KMS providers; FIPS strict is an operator-attested
fail-closed policy gate, not certification (`docs/fips-kms.md`).

**Online backups (no downtime):** `axion serve` can create backups while running when
`online_backup_repo` is configured. The admin endpoint or background backup worker acquires
the same `TableEngine` mutex as PGWire SQL execution, flushes/syncs the WAL, captures
metadata/catalog, and stages a consistent snapshot: immutable active SSTs are hardlinked (or
copied on cross-device/permission fallback) and mutable manifest/WAL files are copied into a
per-job hidden staging directory beside the data directory (or system temp); encrypted data
directories keep raw `EncryptedEnv` bytes unchanged and are read back with the same key.
The engine lock is then released and repository blob copy/encryption/manifest commit runs in
the background while SQL queries and writes execute; post-stage writes are not part of the
restored snapshot. If staging is unavailable (for example no `source_data_dir` configured or
staging setup fails), the legacy path holds the engine lock for the entire copy/commit, so
SQL pauses for the whole backup. If any session transaction is active at prepare time the
synchronous request is rejected with `409` (an asynchronous job fails with a safe error)
instead of taking an inconsistent snapshot. `POST /backups` defaults to synchronous
(`201` after commit); `{"async":true}` returns `202` immediately with a `job_id` plus the
repository `location` and does not block the HTTP handler. `GET /backups/jobs` /
`GET /backups/jobs/{id}` expose monotonic job ids, states
(`queued|running|succeeded|failed|cancelled`), progress (`phase/files/bytes/blobs_written/
blobs_reused`), timestamps, result, and safe error; `POST /backups/jobs/{id}/cancel`
cooperatively cancels between files/blobs and never commits a new manifest (unreferenced
blobs may remain for pruning). All non-health admin routes require the admin bearer token.
`axion serve` still holds `.axion.lock`, and the in-process online backup does not reacquire
it, so it works while the server runs. Register the required keys before enabling in
production; examples:

```sh
# server config snippet (online_backup_key_file mode, or use online_backup_key_env)
# "online_backup_repo": "/var/backups/axion",
# "online_backup_prefix": "axion",
# "online_backup_incremental": true,
# "online_backup_async": false,
# "online_backup_max_jobs": 100,
# "online_backup_jobs_file": "/var/lib/axion/state/online_backup_jobs.json",
# "online_backup_key_file": "/etc/axion/backup.key"
curl -fsS -X POST http://127.0.0.1:9090/backups \
  -H "Authorization: Bearer $AXION_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"incremental":true}'
# -> 201 {"backup_id":1,"kind":"full","checkpoint_lsn":...,"backup_lsn":...,"files":...,"blobs_written":...,"blobs_reused":...}
curl -fsS -X POST http://127.0.0.1:9090/backups \
  -H "Authorization: Bearer $AXION_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"incremental":true,"async":true}'
# -> 202 {"job_id":1,"state":"queued","location":"/var/backups/axion",...}
curl -fsS http://127.0.0.1:9090/backups/jobs/1 \
  -H "Authorization: Bearer $AXION_ADMIN_TOKEN"
# -> 200 {"job_id":1,"state":"running","progress":{"phase":"copying","files":...},...}
curl -fsS -X POST http://127.0.0.1:9090/backups/jobs/1/cancel \
  -H "Authorization: Bearer $AXION_ADMIN_TOKEN"
# -> 200 {...}; job ends cancelled without committing a manifest
curl -fsS http://127.0.0.1:9090/backups \
  -H "Authorization: Bearer $AXION_ADMIN_TOKEN"
```

Backup job metrics: `pgwire_online_backup_jobs_created_total`,
`pgwire_online_backup_jobs_completed_total{state="succeeded|failed|cancelled"}`,
`pgwire_online_backup_jobs_cancel_requests_total`,
`pgwire_online_backup_jobs_restored_total`, `pgwire_online_backup_jobs_interrupted_total`,
`pgwire_online_backup_jobs_persisted`, plus existing
`pgwire_online_backups_total` / `pgwire_online_backup_failures_total`; job state
transitions are appended to the audit log with secret-free messages. `GET /config`
summarizes `online_backup_configured`, `online_backup_jobs_file_configured`, and
`online_backup_jobs` count.

Online backups write the same repository (`manifests/` + `blobs/`) as the offline CLI, so
`axion backup verify|list|prune`/`restore` operate on them offline (after stopping the server
or while targeting a separate restore directory). Restore still requires a new/empty target;
`axion restore` refuses non-empty targets unless `--force` is passed, and `--force` only
overwrites/cleans files owned by the target `--prefix` (unrelated files are left untouched).

**Important — offline CLI and locking:** `axion backup create/restore/verify` open the
data directory with a fresh `TableEngine` (wrapped in `EncryptedEnv` when
`--data-key-file`/`--data-key-env` is supplied; same single 64-hex key semantics as
`axion serve`). `axion serve` and offline CLI commands hold a non-blocking exclusive
`flock` on `<data_dir>/.axion.lock`, so a server + offline backup/restore/verify or two offline
commands on the same data directory fail fast instead of interleaving. Online backups go
through the server's admin endpoint above (or the library while holding the same engine lock),
so they do not conflict with the lock. Offline CLI backups still require the server stopped
(or a quiesced copy); `deploy/systemd/axion-backup.sh` remains a supported scheduler that
briefly stops `axion.service` (bounded graceful shutdown/drain), runs encrypted incremental
backup/verify/prune, and restarts it, causing brief downtime. The lock is advisory and a no-op
on non-Unix platforms. Engine backups cover the storage engine files, not the separate
operational state files (`api_keys_file`, `audit_file`, `quota_file`, `metrics_file`); copy
those separately if you need them after restore.

Key ring for encrypted backups (`--key-env` reads `active=<id>;<id>=<64-hex>`; keep
retired IDs while referenced):

```sh
export AXION_DATA_KEY='<64-hex-data-key>'      # from /etc/axion/axion.env
export AXION_BACKUP_KEY='active=b1;b1=<64-hex>'
sudo -u axion --preserve-environment \
  /usr/local/bin/axion backup create --data-dir /var/lib/axion \
    --repo /var/backups/axion --prefix axion --incremental \
    --data-key-env AXION_DATA_KEY --key-env AXION_BACKUP_KEY
sudo -u axion --preserve-environment \
  /usr/local/bin/axion backup verify --repo /var/backups/axion --key-env AXION_BACKUP_KEY
sudo -u axion --preserve-environment \
  /usr/local/bin/axion backup list --repo /var/backups/axion --key-env AXION_BACKUP_KEY
sudo -u axion --preserve-environment \
  /usr/local/bin/axion backup prune --repo /var/backups/axion --keep 7 --key-env AXION_BACKUP_KEY
```

The backup repository key (`--key-env AXION_BACKUP_KEY` / `--key-file` / `--key`) is
separate from the data-directory key (`--data-key-env AXION_DATA_KEY` for
`backup create`, `restore`, and `verify`/repair). Backups of an encrypted data directory may
be plaintext or repository-encrypted; never run backups unencrypted in production.

First `--incremental` run creates a full backup; subsequent runs create incrementals.
Keep `--key-env` values out of shell history on shared hosts (use a key file
`--key-file /etc/axion/backup.key` mode `0600 root:root` or the systemd EnvironmentFile).
Never run backups unencrypted in production. Copy the repository off-host; the key ring
must be stored separately from the backup data so a host compromise does not yield both.

**PITR:** restore latest, a specific backup, or a target LSN:

```sh
# stop axion first; target must be new/empty unless --force is intentional
axion restore --repo /var/backups/axion --data-dir /var/lib/axion.restore \
  --prefix axion --data-key-env AXION_DATA_KEY --key-env AXION_BACKUP_KEY
axion restore --repo /var/backups/axion --data-dir /var/lib/axion.restore \
  --prefix axion --backup-id 12 --target-lsn 12345 \
  --data-key-env AXION_DATA_KEY --key-env AXION_BACKUP_KEY
# replacing an existing directory requires explicit --force; only target-prefix files are cleaned
axion restore --repo /var/backups/axion --data-dir /var/lib/axion.restore \
  --prefix axion --force --data-key-env AXION_DATA_KEY --key-env AXION_BACKUP_KEY
```

PITR truncates the restored WAL to `--target-lsn` (if the target predates a backup's
checkpoint, the chain selection picks an older covering backup). It can only roll back
within WAL segments covered by retained backups; a target earlier than every retained
`checkpoint_lsn` returns an error. Manifest schemas reflect backup time, not the
pre-target schema history; restored physical files/catalog are authoritative. Restore
verifies every schema/blob size, CRC32C, FNV-64, and envelope before staging `.tmp` files
and renames the manifest last. It stages verified contents in memory, so very large
databases need sufficient RAM and a retry on crash in the narrow multi-file rename
window. Restore validates the catalog/WAL by reopening the restored engine before
reporting success; for an encrypted data directory it writes encrypted files under the
provided data key. Restore refuses non-empty targets unless `--force` is passed; `--force`
still only cleans target-prefix files. After restore, run `axion verify` with the same
`--data-key-env`/`--data-key-file`, set `axion:axion` ownership, then start the server.

**Offline data-directory key rotation (`axion rekey`):**

`axion serve` still uses one data-directory key at a time; rotation is an offline
migration. `axion rekey` opens the source and target under the existing advisory
`<dir>/.axion.lock`, so it fails fast while `axion serve` or another offline command
holds the source (or target) lock. It validates every source file header under
`--old-data-key-file`/`--old-data-key-env` before creating output, decrypts each regular
engine file through `EncryptedEnv` (skipping `.axion.lock`) and writes it through a new
`EncryptedEnv` under `--new-data-key-file`/`--new-data-key-env` using a synced temporary
file plus atomic rename. Durable `.axion-ha-state`/`.axion-ha-log`/`.axion-ha-snapshot`
files are validated and re-encrypted with the new HA key/cipher (defaults to the data
keys; pass `--old-ha-key-file`/`--old-ha-key-env` and `--new-ha-key-file`/
`--new-ha-key-env` when `ha_key_*` differs, with `--data-cipher` selecting the new HA
cipher). It then reopens the output with the new key, runs structural `verify_store`, and
opens `TableEngine` for `--prefix` (default `axion`) before printing the file/byte
summary. An encrypted `<data_dir>/sync` subtree is migrated too: preflight requires its
`.axion-sync-encrypted` marker (rejecting plaintext/unmarked or mismatched-key sync trees
and encryption downgrades), copies the marker verbatim, re-encrypts `sync_auth.*` and
`search_*.snap` files with the new data key/cipher, and re-verifies the output sync store
and search snapshots with the new key before success. Nested files are recorded in the
rollback `.axion-rekey.state` list for `--force` cleanup. The source files are never
modified. For an encrypted HA node the HA key files
must also be updated to the new key before restart (or kept the same if only rotating the
data key); HA at-rest files are local per node so rotate each node's directory offline.

```sh
# server stopped; new key in a separate file/env, old key still available
export AXION_DATA_KEY='<old-64-hex>'
export AXION_DATA_KEY_NEW='<new-64-hex>'   # openssl rand -hex 32
sudo -u axion --preserve-environment /usr/local/bin/axion rekey \
  --data-dir /var/lib/axion --out /var/lib/axion.rekey --prefix axion \
  --old-data-key-env AXION_DATA_KEY --new-data-key-env AXION_DATA_KEY_NEW
sudo -u axion --preserve-environment /usr/local/bin/axion verify \
  --data-dir /var/lib/axion.rekey --prefix axion --data-key-env AXION_DATA_KEY_NEW
```

The target must be absent or empty (ignoring `.axion.lock`). Without `--force`, any
existing files in the target are refused. With `--force`, only files recorded by a
previous marked rekey run are cleaned; an unmarked/non-empty directory is still refused
so unrelated files are never deleted. On a copy or verification failure the target is
left in place with `.axion-rekey.state` recording `status=failed` and the owned file list
for inspection; fix the cause (for example a corrupt source copy) and retry with
`--force` against that marked target, or choose a fresh output directory. Plaintext,
short, wrong-old-key, corrupt, or non-regular source entries fail closed (an empty
encrypted source with no files is also rejected).

Exact swap and rollback (perform the swap while `axion.service` is stopped; keep the old
directory until the new one is verified in production):

```sh
sudo systemctl stop axion
# run rekey + verify as above into /var/lib/axion.rekey, then swap names on the same filesystem
sudo mv /var/lib/axion /var/lib/axion.pre-rekey
sudo mv /var/lib/axion.rekey /var/lib/axion
# update /etc/axion/axion.env (AXION_DATA_KEY) or the data_key_file config to the NEW key
sudo systemctl start axion
# smoke-query, then keep /var/lib/axion.pre-rekey and the old key offline until retired;
# old backups/copies still need the old key until rewrapped/expired
```

Rollback before retiring the old directory/key: stop `axion`, move the failed/current
directory aside, move `/var/lib/axion.pre-rekey` back to `/var/lib/axion`, restore the old
key configuration, and start `axion`. Because `rekey` never edits the source directory,
the old key and old directory remain valid. This rotates the live data directory key only;
encrypted backup repositories are rotated separately with `axion backup rewrap`, and old
backups still require the old data key unless restored/re-encrypted.

**Backup key rewrap (rotation):**

```sh
export AXION_BACKUP_KEY='active=b1;b1=<old-64-hex>'
export AXION_BACKUP_KEY_NEW='active=b2;b2=<new-64-hex>'
axion backup rewrap --repo /var/backups/axion \
  --old-key-env AXION_BACKUP_KEY --new-key-env AXION_BACKUP_KEY_NEW
axion backup verify --repo /var/backups/axion --key-env AXION_BACKUP_KEY_NEW
```

`rewrap` preflights, skips plaintext/already-active entries, and is idempotent/resumable
after a crash; inspect the printed counts (failed must be `0`) and verify with the new
ring before removing the old key from the ring or retiring the old off-host copy. It
rotates backup repository blobs/manifests only; it is not an online data-directory
re-encryption tool.

**Scheduled systemd backup:** `axion-backup.timer` runs daily at 02:30 with
`RandomizedDelaySec=15m` and `Persistent=true`; it invokes
`deploy/systemd/axion-backup.sh`, which creates an encrypted incremental backup (passing
`--data-key-env AXION_DATA_KEY` for the encrypted data directory), verifies the repository,
and prunes to `AXION_BACKUP_KEEP` (default 7). It stops `axion.service` during the run and
restarts it if it was active; the CLI also holds the data-directory lock so a concurrent
offline operation fails fast. This offline systemd script remains a valid option; alternatively
configure `online_backup_*` in `axion.json` and schedule an authenticated `POST /backups` from
a local timer/script (run verify/prune offline during a maintenance window or via the existing
script); online backups pause SQL only during snapshot staging, then copy/commit outside the
engine lock (legacy fallback pauses SQL for the whole copy), and job history is persisted only
when `online_backup_jobs_file` is configured. Logs go to journald
(`journalctl -u axion-backup.service`). Alert on failed units; periodically run a restore
drill into a fresh scratch directory.

## Network DR Replication Agent (`axion-dr-agent`)

`axion-dr-agent` provides backup-repository DR across hosts without changing the single-node
`axion serve` shape. It is an edge binary with optional blocking TLS/mTLS (rustls) and three
commands: `primary`, `standby`, `promote`.

- **Primary host** (runs beside `axion serve` and its `online_backup_repo`, or beside the
  systemd backup script):
  `axion-dr-agent primary --repo /var/backups/axion --listen 10.0.0.10:7654
  --token-file /etc/axion/dr.token [--max-clients 16] [--io-timeout-secs 30]
  [--tls-cert /etc/axion/dr-cert.pem --tls-key /etc/axion/dr-key.pem
  [--tls-ca /etc/axion/dr-client-ca.pem]] [--fence-file /shared/axion.fence]
  [--lease-file /shared/axion.lease]`.
  It serves the repository read-only over authenticated framed TCP (protocol v2, TLS/mTLS
  optional but no plaintext fallback when TLS flags are set; `--tls-ca` requires client
  certs), never writes backup data or takes the data-dir lock, and exposes only committed
  `manifests/<id>.manifest` and `blobs/*` files. It persists an epoch in
  `<repo>/.axion-fence` (or `--fence-file`), re-reads it per handshake/request, fences itself
  on a promoted/higher-epoch fence, and holds `--lease-file` exclusively while serving.
  `HEALTH` returns the current epoch. Prefer `--token-file` (mode 0600) or `--token-env`;
  legacy `--token` works but is visible in argv.
- **Standby host**: `axion-dr-agent standby --primary 10.0.0.10:7654 --token-file
  /etc/axion/dr.token --repo /var/backups/axion-standby --state /var/lib/axion-dr/state
  --interval-secs 30 [--key-file /etc/axion/backup.key]
  --tls-ca /etc/axion/ca.pem --tls-server-name primary.internal
  [--tls-client-cert /etc/axion/dr-client-cert.pem --tls-client-key
  /etc/axion/dr-client-key.pem] [--fence-file /shared/axion-standby.fence]
  [--lease-file /shared/axion.lease] [--auto-promote --auto-promote-failures 3]`.
  It polls, streams missing manifests/blobs into a local content-addressed repo with
  size/CRC + manifest metadata verification, commits manifests atomically last, persists
  resume/epoch/promoted state, and verifies the backup chain/latest backup locally. TLS
  verification requires `--tls-ca`; `--tls-server-name` defaults to the primary host; bad
  CA/hostname/missing client cert fails closed. `--tls-insecure` is an explicit test-only
  hook (never use in production). Loop mode retries/reconnects with exponential backoff;
  `--once` performs a single poll. `--auto-promote` requires `--lease-file` and, after N
  consecutive unreachable/I/O failed polls (auth/config/protocol errors never promote),
  promotes only if the exclusive advisory lease is free, then
  increments/writes the durable promoted fence marker, holds the lease, and refuses old
  primary replication.
- **Standby data and state**: put the standby repository on separate storage from the
  primary; state is single-writer (one standby process per repo/state). The standby does
  not prune; keep retention on the primary (`axion backup prune`) and periodically verify
  the standby repository and test restores. Token values are never logged and are redacted
  from debug output.

Build/install the agent next to the CLI:

```sh
cargo build --release --locked -p axion-dr-agent --bin axion-dr-agent
sudo install -o root -g root -m 0755 target/release/axion-dr-agent /usr/local/bin/axion-dr-agent
openssl rand -hex 32 > /etc/axion/dr.token && chmod 600 /etc/axion/dr.token  # shared token
```

Example hardened systemd units: prefer `--token-file` (root/axion-only mode 0600) or
`--token-env` from an `EnvironmentFile`, not `--token` in argv. Provision a CA-signed server
cert/key on the primary (plus client CA for mTLS), and the CA/client identity on the standby;
keep keys off world-readable paths. If using `--auto-promote`/leases or shared fence files,
put them on a shared filesystem both hosts can lock/read (single shared domain), or rely on
external fencing.

```ini
# /etc/systemd/system/axion-dr-primary.service (on the primary host)
[Service]
User=axion
ExecStart=/usr/local/bin/axion-dr-agent primary --repo /var/backups/axion \
  --listen 10.0.0.10:7654 --token-file /etc/axion/dr.token --max-clients 16 \
  --tls-cert /etc/axion/dr-cert.pem --tls-key /etc/axion/dr-key.pem \
  --tls-ca /etc/axion/dr-client-ca.pem \
  --lease-file /shared/axion.lease --fence-file /shared/axion.fence
Restart=on-failure
NoNewPrivileges=true
ProtectSystem=strict
ReadOnlyPaths=/var/backups/axion
ReadWritePaths=/shared
```

```ini
# /etc/systemd/system/axion-dr-standby.service (on the standby host)
[Service]
User=axion
EnvironmentFile=/etc/axion/dr.env
ExecStart=/usr/local/bin/axion-dr-agent standby --primary 10.0.0.10:7654 \
  --token-env AXION_DR_TOKEN --repo /var/backups/axion-standby \
  --state /var/lib/axion-dr/state --interval-secs 30 \
  --key-file /etc/axion/backup.key \
  --tls-ca /etc/axion/ca.pem --tls-server-name primary.internal \
  --tls-client-cert /etc/axion/dr-client-cert.pem \
  --tls-client-key /etc/axion/dr-client-key.pem --lease-file /shared/axion.lease \
  --auto-promote --auto-promote-failures 3
Restart=on-failure
NoNewPrivileges=true
ProtectSystem=strict
ReadWritePaths=/var/backups/axion-standby /var/lib/axion-dr /shared
```

Start the primary agent after validating the repository and backup keys (any valid
read-only account can serve it); start the standby agent with the same token/key and TLS
settings. Alert on standby sync failures/backoff messages (stderr/journal) and check that
the standby state file mtime/last backup id advances. **Fencing semantics and limits:**
epochs/fences coordinate active-passive backup repositories; the primary checks its fence
file, a promoted standby announces its higher epoch in `HELLO` (token-authenticated) so an
old primary persists a promoted fence and returns `ERR_FENCED` to all clients/restarts, and
a promoted standby refuses lower/equal-epoch primary replication. Advisory `flock` leases
only coordinate hosts sharing the lease file; there is no quorum/consensus, and a remote
old primary/data writer stays writable until fenced externally (stop service/network/power
or shared fence file). For production failover, use manual promotion with explicit external
fencing; opt-in `--auto-promote` is best-effort and requires the shared lease/fence domain.
Do not expose the port to the internet; use TLS/mTLS and private networks.

### Promotion runbook (manual, offline)

1. Declare the primary unavailable and **fence** it (stop `axion.service` and the primary
   backup/DR process, prevent failback writing; ideally power/network-fence or write a
   promoted fence record at a higher epoch on any shared fence file). Stop
   `axion-dr-standby.service` on the standby host so nothing writes the standby repository
   during promotion.
2. Confirm you have the backup key ring (`--key-file`/`--key-env`) and, if the data
   directory was encrypted at rest, the data key (`--data-key-file`/`--data-key-env`).
3. Promote into a **new empty** directory on the standby host (never point promote at a
   live/old data directory; restore refuses non-empty targets and takes `.axion.lock`):
   ```sh
   sudo -u axion --preserve-environment /usr/local/bin/axion-dr-agent promote \
     --repo /var/backups/axion-standby --data-dir /var/lib/axion.promoted \
     --prefix axion --key-file /etc/axion/backup.key \
     --data-key-file /etc/axion/axion.data.key
   ```
   Add `--backup-id <id>` to select a specific verified backup instead of the latest. The
   command atomically increments the repository epoch and writes a durable promoted fence
   marker (`<repo>/.axion-fence`) and reports the new epoch; the standby's promoted marker
   makes it refuse old primary replication.
4. Validate the promoted directory offline with `axion verify --data-dir
   /var/lib/axion.promoted --prefix axion` (plus data key flags), then swap it into place
   after stopping any old service instance, restore ownership/modes (`axion:axion`), and
   start `axion serve` against the new directory. Keep the old primary directory and standby
   repo/state until the recovered site is verified. Ensure the old primary stays fenced
   (restart/contact while fenced returns `ERR_FENCED`; restarting on a promoted fence file
   fails closed) and use the new epoch when rebuilding replication.
5. Before re-enabling replication, rebuild/repoint the backup repository topology (a stale
   standby repo with re-used backup ids is refused by conflict checks; seed a fresh
   standby or clear state intentionally after operator review).

**RPO/limits (honest):** this is asynchronous backup-based DR. Data after the last
completed backup replicated to the standby is lost; RPO >= backup interval + poll interval +
transfer time. It is not synchronous SQL/WAL streaming or a multi-node cluster, and has no
quorum/consensus: fencing/auto-promotion is active-passive best-effort using persisted
epochs, authenticated protocol notification, and optional advisory leases on shared storage.
Explicit external fencing and manual promotion are recommended. The primary agent must be
able to read the live backup repository while backups atomically create manifests/blobs.
Prune on the primary can remove old objects before a slow standby copies them; run
`verify`/restore drills regularly.

## Verify and Repair

Run these **offline** (stop `axion.service`; never against a live directory):

```sh
axion verify --data-dir /var/lib/axion --prefix axion --data-key-env AXION_DATA_KEY
axion verify --data-dir /var/lib/axion --prefix axion --repair --data-key-env AXION_DATA_KEY
axion verify --data-dir /var/lib/axion --prefix axion --repair --salvage --data-key-env AXION_DATA_KEY
```

`verify` checks manifest CRC/format, active SST header/footer/metadata/block CRCs and
entry counts, WAL headers/frames/torn tails, RowStore snapshot CRCs, and orphan/tmp
files. For an encrypted data directory, always pass the same `--data-key-env AXION_DATA_KEY`
(or `--data-key-file`); without/wrong key verification fails closed. `verify`/`--repair`
acquire the `<data_dir>/.axion.lock` guard and fail fast if the server or another process
is using the directory. `--repair` removes `.tmp` files, truncates torn/corrupt WAL tails, recovers a
corrupt manifest from a valid backup manifest when present, and removes orphans; it
reports remaining issues and exits nonzero if any remain. `--salvage` (with `--repair`)
drops corrupt SSTs and reports lost table IDs — use only as a last resort after taking a
copy/backup. Always keep a copy of the affected directory before repair. If repair cannot
make it clean, restore the latest verified backup and PITR to the best LSN.

## Upgrades

Schema/catalog format changes are not automatically reversible: the current catalog
rejects unknown format versions, and schema encoding v13 decodes v1–v12 but an older
binary may reject data written by a newer schema. Always take a verified backup before
changing the binary or image.

1. Take an encrypted backup (`backup create` offline or via the wrapped systemd backup
   script), run `backup verify`, and copy the repository off-host if it is not already.
2. Stop the service (`systemctl stop axion` / `docker compose stop` / set Kubernetes
   replicas to 0). `axion serve` handles `SIGTERM`: it stops accepting, drains active
   connections up to `shutdown_grace_ms`, flushes configured operational state, then
   exits; sessions still active past the grace are detached.
3. Replace the binary or image tag/digest, keeping the previous version/digest for
   rollback.
4. Start the new version, check `/health` and `/config`, run a smoke query over TLS, and
   watch journal/container logs and metrics.
5. Rollback: stop, restore the pre-upgrade backup into a fresh directory with the old
   binary, and start the old version. Do not point an older binary at a data directory
   already upgraded by a newer version.

For Kubernetes, `Recreate` causes a short outage; for Compose, avoid scaling above one
replica. There is no rolling upgrade with mixed versions on one data directory.

## Monitoring and Admin Endpoints

Admin HTTP is served on `admin_addr` (loopback by default; HTTPS when paired
`admin_tls_cert`/`admin_tls_key` PEM files are configured, otherwise plain HTTP). When
`admin_token` or scoped `admin_tokens` are set, everything except `/health` requires
`Authorization: Bearer <token>`; missing/wrong tokens return `401`, a valid token lacking
the route scope returns `403` JSON. Scope map: `read` = all GET routes below; `keys` =
key create/revoke; `ops` = quota resets and QoS cancel/clear; `backup` = backup create and
job cancel; `full`/`admin` = everything (legacy `admin_token` is full):

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/health` | `{"status":"ok"}`; open, liveness only (does not check disk/query health) |
| `GET` | `/metrics` | Structured metrics JSON (counters/gauges; group-commit, queries, auth, quotas) |
| `GET` | `/config` | Safe config summary (flags/counts, no secrets) |
| `GET` | `/audit` | Audit entries JSON (durably appended to `audit_file` when configured) |
| `GET` | `/keys` | API-key metadata (never secrets/hashes) |
| `POST` | `/keys` | Mint scoped API key from JSON (`201`; secret returned once, never audited) |
| `GET` | `/quotas` | Quota usage/limits |
| `GET` | `/qos` | QoS policies/active sessions |
| `POST` | `/keys/{id}/revoke` | Revoke API key |
| `GET` | `/backups` | List online backup repository manifests (configured key/provider) |
| `POST` | `/backups` | Create an online backup (optional `{"incremental":true\|false,"async":true\|false}`); 201 sync or 202 job; 409 if a transaction is active |
| `GET` | `/backups/jobs` | List retained background online-backup jobs |
| `GET` | `/backups/jobs/{id}` | Fetch one background backup job with progress/result/error |
| `POST` | `/backups/jobs/{id}/cancel` | Cooperatively request cancellation of a queued/running job |
| `POST` | `/quotas/reset`, `/quotas/{subject}/reset` | Reset quota counters |
| `POST` | `/qos/cancel/{id}`, `/qos/clear/{id}`, `/qos/cancel-all` | Cancel/clear sessions |

Use the dependency-free probe script (`deploy/healthcheck.sh`, installed in the image as
`/usr/local/bin/axion-healthcheck`):

```sh
/usr/local/bin/axion-healthcheck
AXION_HEALTH_PATH=/config AXION_ADMIN_TOKEN_FILE=/etc/axion/admin.token \
  /usr/local/bin/axion-healthcheck
# TLS-enabled admin listener (openssl is installed in the runtime image)
AXION_ADMIN_SCHEME=https AXION_ADMIN_TLS_CA_FILE=/etc/axion/tls/ca.pem \
  /usr/local/bin/axion-healthcheck
curl -fsS --cacert /etc/axion/tls/ca.pem https://127.0.0.1:9090/health
```

It defaults to `127.0.0.1:9090` `/health` and uses bash `/dev/tcp` (no curl/wget) for
HTTP; `AXION_ADMIN_SCHEME=https` (or `AXION_ADMIN_TLS=1`) uses `openssl s_client` with
certificate/hostname verification (`AXION_ADMIN_TLS_CA_FILE` for a private CA). Set
`AXION_ADMIN_HOST`, `AXION_ADMIN_PORT`, `AXION_HEALTH_PATH`, `AXION_ADMIN_TOKEN` or
`AXION_ADMIN_TOKEN_FILE`, `AXION_HEALTH_TIMEOUT` as needed. `/health` proves only that
the admin listener responds; monitor a real TLS SQL query and disk space for readiness.
Admin `/metrics` is JSON and `/metrics/prometheus` serves Prometheus text exposition
(protected by the admin bearer token like `/metrics`).

`SIGHUP` hot-reloads the same config file (and files it references) atomically for new
connections/admin requests: PGWire `tls_cert`/`tls_key`/`require_tls`, admin
`admin_tls_cert`/`admin_tls_key`, SCRAM `users`/`user_file`, JWT/OIDC settings, all
`ldap_*` config/credentials/TLS files, and `admin_token`/`admin_tokens` (re-reading token
files/env sources). Existing connections keep their old TLS/auth snapshot. Invalid
config/TLS/credential/LDAP files or changes to immutable keys (`addr`, `data_dir`,
`profile`, `sql_http_*`,
`admin_addr`, maintenance/timeout/shutdown settings, max_connections, max_pending_queries,
audit_max_entries, auth rate-limit settings, state/backup paths,
online-backup cipher/KMS/FIPS/attestation settings, data key/cipher/FIPS mode, HA settings)
log an error and keep the previous configuration active; `PgServer::reload_config`
performs the same atomic swap (including the pluggable authenticator slot) for embedded
callers. API keys, audit, quota, and metrics remain in
memory unless the corresponding `*_file` config key is set; when configured, API-key/
audit writes are synchronous per mutation, quota state persists on resets/explicit flush,
and dirty quota/metrics snapshots flush every `state_flush_interval_ms` (default 5000 ms)
and on explicit `flush_ops_state()` or graceful shutdown (so a hard crash can lose up to
roughly one interval plus the in-flight flush). QoS/session state remains in memory.

## Graceful Restart and Shutdown

On Unix, `axion serve` installs a std-only `SIGINT`/`SIGTERM` handler (no new
dependencies) and drives `PgServer::serve_with_shutdown`: it stops accepting new
connections, drains active handlers for up to `shutdown_grace_ms` (default 5000 ms; `0`
detaches immediately), flushes configured operational state (`api_keys_file`,
`audit_file`, `quota_file`, `metrics_file`; dirty quota/metrics also flush periodically
every `state_flush_interval_ms` while serving), and exits `0`. Active handlers still blocked
in a long query beyond the grace are detached and may be aborted when the process exits;
configure read/write/idle timeouts to bound them. Non-Unix builds have no signal handler
and rely on normal process termination (the accept loop still flushes state if it exits
normally). Shutdown does not force a final storage checkpoint; durability relies on
committed WAL group-commit syncs and WAL recovery/torn-tail truncation on next open, and
uncommitted transactions are discarded. Restart still causes a short outage and clients
must reconnect: there is no zero-downtime restart or rolling deployment. For certificate,
SCRAM user, JWT/OIDC, LDAP, admin TLS/token changes, send `SIGHUP` instead of restarting:
the same config file is re-read and reloadable settings are swapped atomically for new
connections without dropping the listener or data directory. Existing connections keep
their old credentials/TLS session and remain valid; rejected/invalid reloads log an error
and leave the previous config unchanged. Reloadable fields are `tls_cert`/`tls_key`,
`require_tls`, `users`/`user_file`, JWT/OIDC settings, all `ldap_*` settings (including
bind/search credentials and TLS CA/client files), `admin_tls_cert`/`admin_tls_key`, and
`admin_token`/`admin_tokens` (including token file/env sources); immutable fields (`addr`,
`profile`, `sql_http_*`,
`data_dir`, `admin_addr`, timeouts,
`max_connections`, `max_pending_queries`, `audit_max_entries`, auth rate-limit settings,
state/backup paths, online-backup cipher/KMS/FIPS/attestation settings, data key/cipher/FIPS
mode, HA settings, maintenance interval) fail the reload
and require a restart. Online backups are available through the configured admin
endpoint without restarting or stopping the server (the engine lock is held only for
snapshot staging, copy/commit runs outside the lock with a lock-held fallback, and active
transactions are rejected; async job history persists only with `online_backup_jobs_file`
and there is no durable job queue or resumable cancel); upgrades still require a planned
restart window, and test client retry/reconnect behavior.

## Incident Recovery

- **Crash or restart loop**: inspect logs (`journalctl -u axion`, `docker logs`), stop the
  service, snapshot/copy the data directory, run `axion verify` offline, and repair only
  after preserving evidence. Restart and confirm a smoke query.
- **Corruption / failed repair**: restore the latest verified backup into a fresh
  directory, optionally `--target-lsn` for PITR, verify/repair the restored directory,
  then swap it in with correct ownership. Keep the old directory quarantined.
- **Disk full / ENOSPC**: stop the service to halt writes, free space without deleting
  live WAL/SST/manifests, run `verify` offline, and restart. Backups/failed restores may
  need scratch space; clean stale `.tmp` files with repair only while stopped.
- **Lost data key / HA key / backup key**: encrypted data, HA at-rest files, and backups
  cannot be recovered without the referenced keys/IDs. Keep off-host escrow copies of key rings; never store the only
  copy beside the data.
- **Credential compromise**: rotate `admin_token`/scoped admin tokens, SCRAM passwords/user file, JWT keys,
  LDAP service-account bind password, and backup keys; revoke exposed API keys; rewrap backup repository under a new key ring
  and verify; send `SIGHUP` (or `systemctl reload axion`) so new connections use updated
  credentials, and restart when you also need to terminate existing sessions. For a
  compromised data-directory key, stop the server, isolate the host/old copies, perform
  the offline `axion rekey` migration above under a fresh key, verify and swap, then
  rotate/rewrap backup keys and retire old keys only after retained copies are expired.
- **TLS expiry/rotation**: renew cert/key files (or Secret), send `SIGHUP` (or
  `systemctl reload axion`), verify with new connections (`sslmode=verify-full` and
  HTTPS healthcheck when admin TLS is enabled), then restart if existing connections
  must be terminated.
- **Backup timer failure**: check `systemctl status axion-backup.service`,
  `journalctl -u axion-backup`, disk space on repo, key env file, and run the backup
  script/commands manually with the service stopped.

## Security Checklist

- [ ] `axion serve --config /etc/axion/axion.json` is used (not legacy plaintext flags).
- [ ] `require_tls: true` (no `allow_insecure` in JSON); valid PEM cert/key with private
      key `0640 root:axion` or Secret-mounted `0440`.
- [ ] SCRAM users (least-privilege roles, strong passwords, file `0640 root:axion`) and/or
      JWT/OIDC with issuer/audience/expiry validation; no default/shared admin account.
- [ ] `admin_token` or scoped `admin_tokens` are random (≥32 bytes), token config/files
      are not world-readable (prefer `admin_token_file`/`admin_token_env`/`admin_tokens_file`),
      scoped tokens use least-privilege scopes/labels, admin is loopback/private-only, and
      `admin_tls_cert`/`admin_tls_key` (or a TLS proxy) are used for any non-loopback admin
      access.
- [ ] At-rest data key (single 64-hex for `serve`) and backup key ring are distinct,
      stored outside git/images with restricted permissions, and retired backup key IDs
      retained while old backups exist. Operational state files are protected and backed
      up separately if required. Data-directory key rotation uses offline `axion rekey`
      into a fresh directory with verify and a rollback copy retained during the swap.
- [ ] At-rest and backup encryption enabled; encrypted backups verified and copied
      off-host; periodic restore+PITR drill completed; prune timer monitored.
- [ ] Firewall/NetworkPolicy exposes only 5432 from intended clients; egress restricted
      where practical; Service publishes no admin port.
- [ ] Service/container runs non-root with read-only root filesystem (or systemd
      hardening), no extra capabilities, `NoNewPrivileges`, journald/central logs, and
      `LimitNOFILE=65536`/sane memory/disk limits.
- [ ] Monitoring checks admin health/metrics + real TLS SQL query + disk/PVC capacity;
      alerts on backup failures, OOM, auth failures, and disk >80%.
- [ ] Upgrades always take and verify a backup first; previous binary/image retained.
- [ ] Data directory is single-writer on reliable block/local storage; no live CLI
      backup/repair/restore and no second `axion serve` instance.

## Explicit Known Production Limitations

- **HA/cluster limits**: default deployment and packaged Helm/Kubernetes/Compose/systemd
  artifacts are single-node single-writer. Synchronous SQL HA (`axion-ha`, `axion serve
  --ha-*`) provides RPO-0 majority/sync-replica WAL replication, read-only standbys, and
  epoch-fenced operator-initiated promotion or opt-in automatic majority election/leases
  (`ha_auto_election`, 3+ voters; 2-node auto rejected) with pre-vote protection for healed
  minority links, optional fail-closed TLS/mTLS, bounded HA log compaction with durable
  snapshots and chunked online snapshot bootstrap (automatic promotion-base snapshot and
  on-demand lagging-standby resnapshot), quorum-approved dynamic membership and
  drain/targeted transfer via `axion-ha add-member|remove-member|drain|promote-other`
  (state v4 persisted, old+new majority prepare/commit, single change at a time), with
  honest limits: no full joint-consensus membership log, immutable member addresses,
  running/caught-up voter prerequisite, isolated removed nodes must be stopped/cleaned,
  `promote_other` requires an auto-election target, packet-level partitions are tested
  with an in-process TCP proxy harness rather than multi-host netem, old fenced primaries
  rejoin read-only and recover automatically from leader snapshot/log when available
  (missing/corrupt snapshot or lost primary state needs backup), follower reads are
  asynchronous (max-staleness guard is bounded known lag/contact, not linearizable),
  in-memory snapshot transfer capped at 512MiB, HA wire payloads plaintext unless TLS/mTLS
  (at-rest `AXHE` encryption is local and uses the data key or separate `ha_key_*`,
  offline `axion rekey` rotation only, incomplete trailing encrypted log records fail
  closed);
  see [docs/ha.md](ha.md). Remote backup DR (`axion-dr-agent`) replicates backup
  repositories asynchronously (backup-based RPO; optional blocking TLS/mTLS, token file/env,
  epoch/time fencing and opt-in advisory `flock` lease-gated auto-promotion; not quorum
  fencing, no synchronous streaming, and critical failover still needs external fencing/
  manual action). One writer per data dir.
- **Operational state persistence**: API keys, audit, quotas, and metrics persist only
  when the corresponding `api_keys_file`/`audit_file`/`quota_file`/`metrics_file` config
  key is set; without paths they reset on restart. API-key create/revoke and per-record
  audit appends are synchronous fsync writes; quota/metrics snapshots persist on resets,
  explicit flush, periodic dirty flush (`state_flush_interval_ms`, default 5000 ms), or
  graceful shutdown, not on every counter/query update, so a hard crash can lose up to
  roughly one interval of recent quota/metrics changes. QoS/session state is always in
  memory.
  Revoking a key blocks new logins and causes subsequent SQL on existing authenticated
  API-key sessions to fail with SQLSTATE `42501`; the connection itself remains open.
  Corrupt existing state fails startup closed.
- **Graceful shutdown/hot reload/online backup limits**: `SIGINT`/`SIGTERM` drain is
  bounded by `shutdown_grace_ms`; handlers still blocked beyond the grace are detached.
  `SIGHUP` reloads TLS/admin TLS, SCRAM users, JWT/OIDC, LDAP settings/bind credentials/TLS
  files, and admin token for new connections without dropping the listener; existing
  connections keep their old snapshot, immutable fields fail the reload (restart required),
  and invalid files keep the previous config. The offline backup CLI requires the server stopped (the scheduled
  systemd script briefly stops/restarts `axion.service`, causing downtime); online
  backups are available via `POST /backups` when configured and reject active transactions;
  both synchronous and async jobs hold the engine mutex only for snapshot staging and then
  copy/commit outside the lock (legacy fallback holds it for the whole copy, pausing SQL);
  async jobs expose progress/cancellation and bounded job history (`online_backup_max_jobs`,
  in-memory unless `online_backup_jobs_file` persists it atomically across restarts with
  interruption notes for in-progress jobs), and there is no durable job queue/resumable
  cancel or scheduled online-backup trigger beyond external curl/systemd timers.
- **Admin HTTP limits**: TLS is optional (`admin_tls_cert`/`admin_tls_key`) and plaintext
  remains the default when unset; one request per connection, 5 s timeouts, 8 KiB header/
  body limits, a 64-connection concurrency cap, and optional bearer auth via legacy
  `admin_token` or scoped `admin_tokens` (`read`, `ops`, `keys`, `backup`, `full`/`admin`);
  `/health` is open. Scopes are route-level only, not per-resource or per-key ACLs; token
  values are compared in constant time but length differences are not hidden, labels are
  operator-supplied or default `token-N`, and tokens are never logged. On TLS admin
  listeners over-cap connections are closed rather than answered with plaintext `503`.
  Bind it to loopback/private networks even with TLS. `/metrics` serves JSON and Prometheus
  text; there is no admin UI.
- **At-rest/backup crypto limits**: XChaCha20-Poly1305 (default) and AES-256-GCM v2
  envelopes are supported, plus an optional plaintext-HTTP external KMS wrap/unwrap provider
  with operator-declared attestation metadata and strict fail-closed FIPS policy; AxionDB is
  not FIPS 140 certified/validated, has no HSM client library, and KMS is not an in-process
  TLS client (use a local TLS proxy). No bundled root CA store for OIDC HTTPS (use
  `oidc_tls_ca_file` or `oidc_system_roots`; explicit config wins), key providers reload only
  explicitly, serve `fips_mode` fails closed on raw data keys, no automated CLI
  data-directory key rewrap; backup rewrap is manual/resumable. There is no PGWire
  client-certificate (mTLS) auth, OCSP/CRL checking, or hardware-backed key storage (OIDC
  outbound mTLS client identity exists via library config only).
- **JWT/LDAP limits** (see `docs/enterprise.md`): no EdDSA/PS256, no JWE/JTI replay cache;
  OIDC cache is per-process, background refresh uses wall clock and a failed refresh retries
  on the next interval, proxy support covers `http://`/`https://` proxies with `CONNECT`
  and optional basic proxy auth but no HTTP/2 or certificate revocation checking; LDAP supports simple
  bind, StartTLS/LDAPS, search/bind-or-search, compound filters, RFC 2696 paged search, and
  opt-in anonymous recursive referrals (bounded hops, per-response limits, and loop
  detection), and optional SASL PLAIN over StartTLS/LDAPS (`ldap_sasl: "plain"`), but no
  SASL EXTERNAL/other mechanisms, no nested groups, and default role `read_only`. `axion serve` exposes LDAP in the `serve`
  schema (strict fail-closed validation, CA/system-roots/mTLS, SIGHUP reload); library
  callers must still supply an explicit rustls `ClientConfig`. When LDAP and SCRAM are both
  configured, LDAP shadows SCRAM password authentication (JWT/API-key startup params are
  unaffected).
- **CDC/lakehouse limits**: CDC PostgreSQL/Kafka connectors cover the documented subsets
  (PostgreSQL TLS/cleartext/MD5/SCRAM-SHA-256 atomic pgoutput transactions; Kafka TLS with
  SASL PLAIN/SCRAM-SHA-256, gzip/snappy batch compression only (no lz4/zstd), single-topic
  consumer groups with heartbeats sent only during `poll` (no background heartbeat thread),
  and a transaction-v0 producer subset with no TxnOffsetCommit/read_committed offset
  filtering, multi-broker transaction-coordinator lookup, or KIP-890 epoch fencing; no
  SASLprep/NFC credential normalization; delivery remains at-least-once, not exactly-once,
  with no cloud queue source or HTTP chunked/gzip/TLS). Lakehouse HTTP transport/HTTPS/SigV4/
  multipart are behind opt-in features, uploads are sequential from memory (not streaming),
  and remote object-store deployments need atomic CAS/versioning support.
- **Backup/PITR limits** (see `docs/backup.md`): restore stages files in memory; multi-
  file rename/cleanup is not one atomic filesystem transaction; restore refuses non-empty
  targets unless `--force` (which still only cleans target-prefix files); the data-dir
  lock is advisory `flock` (no-op on non-Unix, cannot stop non-cooperating processes); PITR
  can only roll back within surviving WAL segments covered by retained backups; manifest
  schemas are backup-time; no block-level delta/remote object-store transfer; online backups
  hold the engine mutex only for snapshot staging (legacy fallback holds it for the whole copy,
  pausing SQL), reject active transactions, keep job history in memory unless
  `online_backup_jobs_file` is configured (atomic JSON, corrupt fails closed, interrupted jobs
  restore failed with a note), and cancel cooperatively between files/blobs; a hard crash can
  leave a hidden per-job staging directory to clean manually. Pruning keeps the
  last N manifests only.
- **Storage/engine limits**: no automatic background LSM compaction guarantees/limits
  documented for production scale; no proven NFS/network filesystem support; no hard
  process memory cap in `serve` and `max_connections` is optional (unlimited when
  unset); `SERIALIZABLE` lacks predicate/read-write conflict tracking in the SQL engine;
  SQL features/limits remain as documented in `docs/protocols.md`,
  `docs/transactions.md`, and `docs/operations.md`.
- **Packaging/runtime-validation limits**: the Dockerfile builds from source (needs
  registry/cargo network access and several GB free Docker storage at build time); base
  images default to tags and should be pinned to digests via `RUST_IMAGE`/`DEBIAN_IMAGE`
  build args, and image builds are not bit-reproducible across apt updates. On 2026-12-26
  a source release build inside an Ubuntu 24.04 container and the `--prebuilt` runtime
  smoke on `ubuntu:24.04` passed end-to-end; the exact default `docker build .` with
  `rust:1.85-bookworm`/`debian:bookworm-slim` was not completed. `kubectl` client
  dry-run, live cluster rollout/probes/PVC/NetworkPolicy, real systemd
  PID1/runuser/timer/journald, and Compose `up` were also not exercised on this host. `scripts/docker_smoke.sh
  --dry-run` performs static checks only; a full Docker build/smoke needs a reachable
  Docker daemon plus `openssl`/`psql`. Helm chart lint/template/kubeconform validation
  runs in CI and locally; live Helm install needs a cluster. Standard `psql`/libpq
  empty-username (`n=`) SCRAM now authenticates using the startup user; the smoke script
  keeps the stdlib fallback only for older binaries. No signed/published
  image, keyless Sigstore/cosign, SLSA/in-toto attestation, or transparency log is
  produced;
  `scripts/package_release.sh` can generate a deterministic `Cargo.lock` CycloneDX SBOM
  (`--sbom`, licenses `NOASSERTION`) and optional detached GPG (`--sign-gpg`) or OpenSSL
  (`--sign-openssl`) signatures over the tarball, SBOM, and `SHA256SUMS` using
  operator-provided keys (signatures are optional, not keyless). Verify signatures with
  independently trusted keys and scan images in your registry before production.
