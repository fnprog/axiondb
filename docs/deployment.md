# Production Deployment (Single-Node)

This runbook covers the supported production shape: one `axion serve --config <json>`
process writing to one local data directory. Artifacts live in the repository root
(`Dockerfile`, `.dockerignore`), `deploy/`, and this document.

> **Support status:** `axion serve` is single-node only. Raft, `axion-db` replicas,
> sharding, sync authorities/relays, and the backup DR replicator are library/simulator
> components; there is no production cluster, automatic failover, or multi-node service
> today. Do not run two `axion serve` processes against the same data directory.

The `serve --config` JSON loader is added on a sibling branch. The schema below uses its
assumed fields: `addr`, `data_dir`, `maintenance_interval_ms`, `admin_addr`, `admin_token`,
`tls_cert`, `tls_key`, `require_tls`, `users` / `user_file`, `jwt_*`, `data_key_file` /
`data_key_env`, and `allow_insecure`. Confirm the exact JWT and user-file field shapes against
that branch's `--help` or schema tests before generating production files.

## Prerequisites and Build

- Linux x86_64/aarch64, stable Rust toolchain (workspace is Rust 2021, `Cargo.lock` v4),
  and a C toolchain/linker for the `ring` build.
- No database server dependency: `axion` is a single statically-linked-to-glibc binary.
  The container runtime image adds `ca-certificates` and `libgcc-s1`.
- Certificates (PEM chain + private key), SCRAM user credentials or JWT/OIDC issuer
  settings, an at-rest key ring, and a separate backup key ring.
- For containers: Docker/Compose; for VMs/bare metal: systemd and `runuser` (util-linux).

Build and install the CLI binary:

```sh
cargo build --release --locked -p axion-cli --bin axion
sudo install -o root -g root -m 0755 target/release/axion /usr/local/bin/axion
sudo install -o root -g root -m 0755 deploy/healthcheck.sh /usr/local/bin/axion-healthcheck
```

Build the container image (from the repository root):

```sh
docker build -t axiondb:local .
```

Compose example (provides a non-root, read-only-rootfs service; see
[`deploy/docker-compose.yml`](../deploy/docker-compose.yml)):

```sh
cd deploy
cp axion.example.json axion.json          # edit placeholders first
# provision ./users.json and ./tls/{fullchain.pem,privkey.pem}
export AXION_DATA_KEY='active=k1;k1=<64-hex>'
docker compose up -d --build
docker compose ps
```

The image entrypoint is:

```text
axion serve --config /etc/axion/axion.json
```

No secrets are baked into the image. Mount the config, credentials, and TLS files at
runtime. The image runs as uid/gid `10001:10001` with `/var/lib/axion` as the data volume.

## Secure Config Generation

Start from [`deploy/axion.example.json`](../deploy/axion.example.json). Production values
must set `require_tls: true` and `allow_insecure: false`; omit `allow_insecure` or set it
false unless an isolated local test explicitly needs plaintext. The server's legacy CLI
defaults are unauthenticated plaintext (`PgServer::bind`), so the JSON config — not the
old flag-only `axion serve` invocation — is required for production.

Example config shape:

```json
{
  "addr": "0.0.0.0:5432",
  "data_dir": "/var/lib/axion",
  "maintenance_interval_ms": 1000,
  "admin_addr": "127.0.0.1:9090",
  "admin_token": "REPLACE_WITH_ADMIN_TOKEN",
  "tls_cert": "/etc/axion/tls/fullchain.pem",
  "tls_key": "/etc/axion/tls/privkey.pem",
  "require_tls": true,
  "user_file": "/etc/axion/users.json",
  "data_key_env": "AXION_DATA_KEY",
  "allow_insecure": false
}
```

- `addr` is the PGWire listener; `data_dir` must be dedicated to this process.
- `maintenance_interval_ms` drives background WAL checkpoint/maintenance; `0` disables
  it. Keep it enabled in production.
- `admin_addr` should be loopback (`127.0.0.1:9090`) on VMs, or a private pod/container
  address that is never published. `admin_token` must be a long random secret; generate
  with `openssl rand -hex 32`. The current schema has no `admin_token_env` field, so treat
  the config file or a rendered copy as secret material (mode `0640 root:axion`, or in
  Kubernetes render it from a Secret as shown in `deploy/kubernetes/axion.yaml`). Never
  commit a real config or mount it into a public ConfigMap.
- `users` / `user_file`: prefer `user_file` outside the config JSON. Generate credentials
  using the format documented by the `serve --config` branch and assign least-privilege
  roles (`read_only`, `read_write`, `admin`); do not reuse the admin role for applications.
  SCRAM-SHA-256 verifies passwords with PBKDF2-HMAC-SHA256; use long random passwords.
- `jwt_*`: optional standalone JWT/OIDC auth. Supported token algorithms are HS256,
  RS256, and ES256 (P-256 only). Configure issuer/audience/expiry checks; OIDC HTTPS
  requires an explicit CA trust configuration (there is no implicit root store), and
  keys are validated with synchronous refresh on the auth path. Put HMAC secrets in an
  env/file-backed secret, not in source control. `jwt_*` is an alternative or complement
  to SCRAM; remove fields your build does not recognize.
- `data_key_file` / `data_key_env`: enables at-rest encryption through the key-provider
  key ring. Prefer `data_key_env` for containers/systemd (systemd `EnvironmentFile` or a
  container secret env var) or `data_key_file` on VMs. Key ring format:
  ```text
  active=k1
  k1=<64 hex chars = 32 bytes>
  k2=<old key kept while old files exist>
  ```
  Environment variables use the same lines separated by `;`:
  `active=k1;k1=<64-hex>`. The active key id encrypts new data; keep every retired key id
  in the ring while any file still references it. Use a **different** key ring for
  backups.
- `allow_insecure`: must be `false`.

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
openssl rand -hex 32     # admin_token (put in axion.json)
openssl rand -hex 32     # data key for /etc/axion/axion.env key ring
openssl rand -hex 32     # backup key for /etc/axion/backup.env key ring
```

Recommended ownership/modes:

| Path | Owner:Group | Mode | Notes |
| --- | --- | --- | --- |
| `/etc/axion` | `root:axion` | `0750` | Directory |
| `/etc/axion/axion.json` | `root:axion` | `0640` | Contains admin token/secrets; or render at boot |
| `/etc/axion/users.json` | `root:axion` | `0640` | SCRAM users; never world-readable |
| `/etc/axion/axion.env` | `root:root` | `0600` | `AXION_DATA_KEY=...`; read by systemd before dropping privileges |
| `/etc/axion/backup.env` | `root:root` | `0600` | Backup key ring + repo settings |
| `/etc/axion/tls/fullchain.pem` | `root:root` | `0644` | Certificate chain |
| `/etc/axion/tls/privkey.pem` | `root:axion` | `0640` | Private key; readable only by the server group |
| `/var/lib/axion` | `axion:axion` | `0750` | Data directory; single writer |
| `/var/backups/axion` | `axion:axion` | `0750` | Encrypted backup repository |

For Compose, the mounted config/credentials are read as uid `10001`; either make them
`0440 root:10001` on the host or run the container as the matching owner. Do not loosen
permissions to world-readable (`0644`) for files containing secrets.

For systemd, install and enable:

```sh
sudo install -o root -g root -m 0644 deploy/systemd/axion.service /etc/systemd/system/
sudo install -o root -g root -m 0644 deploy/systemd/axion-backup.service /etc/systemd/system/
sudo install -o root -g root -m 0644 deploy/systemd/axion-backup.timer /etc/systemd/system/
sudo install -o root -g root -m 0755 deploy/systemd/axion-backup.sh /usr/local/lib/axion/axion-backup.sh
sudo cp deploy/systemd/axion.env.example /etc/axion/axion.env
sudo cp deploy/systemd/axion-backup.env.example /etc/axion/backup.env
# edit both env files with generated key rings; chmod 0600
sudo chmod 0600 /etc/axion/axion.env /etc/axion/backup.env
# create /etc/axion/axion.json and users.json, then:
sudo systemctl daemon-reload
sudo systemctl enable --now axion.service axion-backup.timer
sudo systemctl status axion.service axion-backup.timer
sudo journalctl -u axion.service -f
```

`axion.service` runs as the dedicated `axion` user with `ProtectSystem=strict`,
`ReadWritePaths=/var/lib/axion`, `NoNewPrivileges=true`, an empty capability bounding set,
and journald logging. `axion.service` requires `/etc/axion/axion.env` to exist; adapt the
unit if your config uses only `data_key_file`.

Validate JSON before starting:

```sh
python3 -m json.tool /etc/axion/axion.json >/dev/null
python3 -m json.tool /etc/axion/users.json >/dev/null
```

## TLS, Auth, ACLs, and Firewall

- **PGWire TLS**: rustls loads the PEM cert chain and private key at startup. Set
  `require_tls: true` so clients cannot use plaintext. Clients connect with
  `sslmode=require`/`verify-full`; distribute the CA certificate out of band. There is
  no client-certificate (mTLS) authentication in the server or OCSP/CRL handling; use
  SCRAM/JWT plus network controls.
- **SCRAM / JWT**: enable at least SCRAM users or JWT/OIDC. With neither, the server's
  legacy behavior is unauthenticated plaintext. Existing authenticated sessions are not
  terminated when a key is revoked; revoke and reconnect.
- **Admin HTTP**: `/health` is intentionally unauthenticated; all other admin routes
  require `Authorization: Bearer <admin_token>` when `admin_token` is set. The admin
  server is plaintext HTTP, handles one request per connection, and has no TLS listener.
  Bind it to loopback or a private network and front it with a local TLS/authenticating
  proxy if remote access is needed. Never publish port 9090 in Docker/Kubernetes.
- **Firewall/ACL**: allow TCP 5432 only from application hosts/subnets (or Kubernetes
  pods via NetworkPolicy/Service). Deny inbound 9090 from everything except the local
  proxy/monitoring host. Restrict outbound egress if OIDC/LDAP is not needed. For
  containers, publish only `127.0.0.1:5432:5432` (or a private interface) and keep admin
  on an internal/unpublished port.
- **Certificate renewal**: replace `fullchain.pem`/`privkey.pem` (or the Kubernetes TLS
  Secret) and restart the process; certificates and config are read at startup only.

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
self-contained manifests. Encrypted backups encrypt blobs and manifests with
XChaCha20-Poly1305 (not FIPS-validated; `fips_strict` fails closed).

**Important — offline CLI:** `axion backup create/restore` open the data directory with
a fresh `TableEngine`. The library API supports online snapshots only when called while
holding the same lock as the PGWire committer; `axion serve` does not expose an online
backup endpoint. Therefore the CLI backup must run with the server stopped (or against
a quiesced copy), and `deploy/systemd/axion-backup.sh` briefly stops `axion.service` and
restarts it afterward. Restores must always target a new/empty directory.

Key ring for encrypted backups (`--key-env` reads `active=<id>;<id>=<64-hex>`; keep
retired IDs while referenced):

```sh
export AXION_BACKUP_KEY='active=b1;b1=<64-hex>'
sudo -u axion --preserve-environment \
  /usr/local/bin/axion backup create --data-dir /var/lib/axion \
    --repo /var/backups/axion --prefix axion --incremental --key-env AXION_BACKUP_KEY
sudo -u axion --preserve-environment \
  /usr/local/bin/axion backup verify --repo /var/backups/axion --key-env AXION_BACKUP_KEY
sudo -u axion --preserve-environment \
  /usr/local/bin/axion backup list --repo /var/backups/axion --key-env AXION_BACKUP_KEY
sudo -u axion --preserve-environment \
  /usr/local/bin/axion backup prune --repo /var/backups/axion --keep 7 --key-env AXION_BACKUP_KEY
```

First `--incremental` run creates a full backup; subsequent runs create incrementals.
Keep `--key-env` values out of shell history on shared hosts (use a key file
`--key-file /etc/axion/backup.key` mode `0600 root:root` or the systemd EnvironmentFile).
Never run backups unencrypted in production. Copy the repository off-host; the key ring
must be stored separately from the backup data so a host compromise does not yield both.

**PITR:** restore latest, a specific backup, or a target LSN:

```sh
# stop axion first
axion restore --repo /var/backups/axion --data-dir /var/lib/axion.restore \
  --prefix axion --key-env AXION_BACKUP_KEY
axion restore --repo /var/backups/axion --data-dir /var/lib/axion.restore \
  --prefix axion --backup-id 12 --target-lsn 12345 --key-env AXION_BACKUP_KEY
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
reporting success. After restore, run `axion verify`, set `axion:axion` ownership, then
start the server.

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
`deploy/systemd/axion-backup.sh`, which creates an encrypted incremental backup, verifies
the repository, and prunes to `AXION_BACKUP_KEEP` (default 7). It stops `axion.service`
during the run and restarts it if it was active. Logs go to journald
(`journalctl -u axion-backup.service`). Alert on failed units; periodically run a restore
drill into a scratch directory.

## Verify and Repair

Run these **offline** (stop `axion.service`; never against a live directory):

```sh
axion verify --data-dir /var/lib/axion --prefix axion
axion verify --data-dir /var/lib/axion --prefix axion --repair
axion verify --data-dir /var/lib/axion --prefix axion --repair --salvage
```

`verify` checks manifest CRC/format, active SST header/footer/metadata/block CRCs and
entry counts, WAL headers/frames/torn tails, RowStore snapshot CRCs, and orphan/tmp
files. `--repair` removes `.tmp` files, truncates torn/corrupt WAL tails, recovers a
corrupt manifest from a valid backup manifest when present, and removes orphans; it
reports remaining issues and exits nonzero if any remain. `--salvage` (with `--repair`)
drops corrupt SSTs and reports lost table IDs — use only as a last resort after taking a
copy/backup. Always keep a copy of the affected directory before repair. If repair cannot
make it clean, restore the latest verified backup and PITR to the best LSN.

## Upgrades

Schema/catalog format changes are not automatically reversible: the current catalog
rejects unknown format versions, and schema encoding v8 decodes v1–v7 but an older
binary may reject data written by a newer schema. Always take a verified backup before
changing the binary or image.

1. Take an encrypted backup (`backup create` offline or via the wrapped systemd backup
   script), run `backup verify`, and copy the repository off-host if it is not already.
2. Stop the service (`systemctl stop axion` / `docker compose stop` / set Kubernetes
   replicas to 0). Existing sessions are terminated; there is no drain.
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

Admin HTTP is served on `admin_addr` (loopback by default). When `admin_token` is set,
everything except `/health` requires `Authorization: Bearer <token>`:

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/health` | `{"status":"ok"}`; open, liveness only (does not check disk/query health) |
| `GET` | `/metrics` | Structured metrics JSON (counters/gauges; group-commit, queries, auth, quotas) |
| `GET` | `/config` | Safe config summary (flags/counts, no secrets) |
| `GET` | `/audit` | In-memory audit entries JSON |
| `GET` | `/keys` | API-key metadata (never secrets/hashes) |
| `GET` | `/quotas` | Quota usage/limits |
| `GET` | `/qos` | QoS policies/active sessions |
| `POST` | `/keys/{id}/revoke` | Revoke API key |
| `POST` | `/quotas/reset`, `/quotas/{subject}/reset` | Reset quota counters |
| `POST` | `/qos/cancel/{id}`, `/qos/clear/{id}`, `/qos/cancel-all` | Cancel/clear sessions |

Use the dependency-free probe script (`deploy/healthcheck.sh`, installed in the image as
`/usr/local/bin/axion-healthcheck`):

```sh
/usr/local/bin/axion-healthcheck
AXION_HEALTH_PATH=/config AXION_ADMIN_TOKEN_FILE=/etc/axion/admin.token \
  /usr/local/bin/axion-healthcheck
```

It defaults to `127.0.0.1:9090` `/health` and uses bash `/dev/tcp` (no curl/wget). Set
`AXION_ADMIN_HOST`, `AXION_ADMIN_PORT`, `AXION_HEALTH_PATH`, `AXION_ADMIN_TOKEN` or
`AXION_ADMIN_TOKEN_FILE`, `AXION_HEALTH_TIMEOUT` as needed. `/health` proves only that
the admin listener responds; monitor a real TLS SQL query and disk space for readiness.
Admin `/metrics` is JSON; `axion-metrics` also has a Prometheus text formatter, but the
current admin server does not expose a `/metrics/prometheus` route — scrape/translate
JSON or use the metrics library/exporter in a sidecar. Dedicated metrics, audit, quota,
and API-key state is held in memory by the server and resets on restart (except for
config-file users/keys).

## Graceful Restart and Shutdown Limitations

`axion serve` does not install a `SIGTERM` handler, drain listener, or graceful shutdown
hook. Stopping the process (systemd `SIGTERM`, container stop, Kubernetes delete) closes
existing sessions and exits; it does not wait for active queries/transactions to finish,
acknowledge in-flight clients, or flush a final checkpoint. Durability relies on WAL
group-commit syncs for acknowledged writes and WAL recovery/torn-tail truncation on next
open; uncommitted transactions are discarded. Restart causes a short outage and clients
must reconnect. There is no zero-downtime restart, rolling deployment, config hot reload,
TLS cert hot reload, or online backup endpoint. Take backups/upgrades during a planned
window, and test client retry/reconnect behavior.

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
- **Lost data key / backup key**: encrypted data and backups cannot be recovered without
  the referenced key IDs. Keep off-host escrow copies of key rings; never store the only
  copy beside the data.
- **Credential compromise**: rotate `admin_token`, SCRAM passwords/user file, JWT keys,
  and backup keys; revoke exposed API keys; rewrap backup repository under a new key ring
  and verify; restart to enforce config changes and terminate existing sessions. Data-at-
  rest key rotation has no online data-directory rewrap CLI — preserve old key IDs,
  isolate the host/backups, and perform offline re-encryption/reload under a new key as a
  planned migration.
- **TLS expiry/rotation**: renew cert/key files (or Secret), restart, and check clients
  with `sslmode=verify-full`.
- **Backup timer failure**: check `systemctl status axion-backup.service`,
  `journalctl -u axion-backup`, disk space on repo, key env file, and run the backup
  script/commands manually with the service stopped.

## Security Checklist

- [ ] `axion serve --config /etc/axion/axion.json` is used (not legacy plaintext flags).
- [ ] `require_tls: true`, `allow_insecure: false`; valid PEM cert/key with private key
      `0640 root:axion` or Secret-mounted `0440`.
- [ ] SCRAM users (least-privilege roles, strong passwords, file `0640 root:axion`) and/or
      JWT/OIDC with issuer/audience/expiry validation; no default/shared admin account.
- [ ] `admin_token` is random (≥32 bytes), config/mounted file is not world-readable, and
      admin HTTP is loopback/private-only behind a TLS proxy if remote.
- [ ] Data and backup key rings are distinct, stored outside git/images, permissions
      restricted, and retired key IDs retained while old data exists.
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

- **Single node only**: no supported HA/cluster/consensus replication for `axion serve`;
  Raft, `axion-db`, sharding, sync-server, and DR replication are library/simulator
  pieces. No automatic failover; DR is restore-from-backup. One writer per data dir.
- **Config branch dependency**: `serve --config` plus TLS/SCRAM/JWT/users/at-rest
  encryption flags are delivered by the sibling branch; the exact `jwt_*`, `users` /
  `user_file` JSON shapes and config validation must match that build. This runbook uses
  the assumed field names above.
- **In-memory operational state**: API keys, quota counters, QoS/session state, audit
  entries, and metrics live in process memory; API-key persistence is pending another
  branch. Restart/redeploy loses minted keys/revocations/counters/audit/metrics; plan to
  re-mint keys after upgrades (and do not rely on in-memory audit as durable compliance
  storage). Revoking a key does not terminate already-authenticated sessions.
- **Admin HTTP is plaintext**: no TLS listener, one request per connection, no body
  parsing/authz beyond bearer token; `/health` is open. Put it behind loopback/private
  network and a TLS proxy if remote. `/metrics` is JSON only; no Prometheus endpoint.
- **No graceful shutdown/hot reload/online backup**: `SIGTERM` drops sessions; config,
  TLS certificates, and user/SCRAM/JWT config changes require restart; the backup CLI
  requires the server stopped; scheduled backups cause brief downtime.
- **At-rest/backup crypto limits**: XChaCha20-Poly1305 only, not FIPS 140 validated
  (`fips_strict` fails closed), no HSM/KMS network client, no bundled root CA for OIDC
  HTTPS (explicit CA required), key providers reload only explicitly, no automated CLI
  data-directory key rewrap; backup rewrap is manual/resumable. There is no mTLS/client
  cert auth, OCSP/CRL, or hardware-backed key storage.
- **JWT/LDAP limits** (see `docs/enterprise.md`): no EdDSA/PS256, no JWE/JTI replay cache,
  OIDC refresh is synchronous on the auth path with per-process cache, no redirects/
  proxies; LDAP has no SASL/referrals/compound filters and StartTLS/LDAPS need explicit
  TLS config. LDAP may not be exposed by the `serve --config` schema.
- **Backup/PITR limits** (see `docs/backup.md`): restore stages files in memory; multi-
  file rename/cleanup is not a single atomic transaction (retry on crash); PITR only
  within surviving WAL segments covered by retained backups; manifest schemas are
  backup-time; no block-level delta/remote object-store transfer; no built-in online
  backup endpoint in `serve`. Pruning keeps the last N manifests only.
- **Storage/engine limits**: no automatic background LSM compaction guarantees/limits
  documented for production scale; no proven NFS/network filesystem support; no hard
  memory cap or connection limit in `serve`; `SERIALIZABLE` lacks predicate/read-write
  conflict tracking in the SQL engine; SQL features/limits remain as documented in
  `docs/protocols.md`, `docs/transactions.md`, and `docs/operations.md`.
- **Packaging limits**: the Dockerfile builds from source (needs registry/cargo network
  access at build time); no signed/published image, SBOM, or supply-chain attestations
  are produced by this repository. Pin/scan images in your registry before production.
