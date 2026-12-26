---
title: Installation & deployment
description: Release archives, containers, systemd, Docker Compose, Kubernetes/Helm, and where to find the production configuration runbook.
---

## Choose a path

| I want to… | Use |
| --- | --- |
| Try the CLI locally | [Prebuilt release archive](#prebuilt-release-archive) or source build below |
| Run a server in a container | `ghcr.io/fnprog/axiondb:<release-tag>` |
| Deploy on a VM / bare metal | `deploy/systemd/` units + runbook |
| Deploy on Kubernetes | `deploy/kubernetes/` manifest or `deploy/helm/axion` chart |
| Develop the engine | [Quickstart](../quickstart/) |

:::caution[Alpha status]
Deployment artifacts are provided so the engine can be exercised in realistic shapes, but
AxionDB is not yet recommended as the only copy of production data. The exhaustive and
regularly updated production runbook — including secure config generation, file permissions,
TLS/firewall setup, backup/restore, upgrades and a security checklist — lives in
[`docs/deployment.md`](https://github.com/fnprog/axiondb/blob/main/docs/deployment.md).
Read [Status & limitations](../../reference/status/) before deploying.
:::

## Prebuilt release archive

Each tagged release attaches a Linux release archive, `SHA256SUMS`, a `.sha256` file and a
CycloneDX SBOM to [GitHub Releases](https://github.com/fnprog/axiondb/releases).

```sh
# pick the current release tag from the Releases page
VERSION=0.1.0-alpha.1
curl -LO "https://github.com/fnprog/axiondb/releases/download/v${VERSION}/axion-${VERSION}-linux-x86_64.tar.gz"
curl -LO "https://github.com/fnprog/axiondb/releases/download/v${VERSION}/SHA256SUMS"

sha256sum -c SHA256SUMS --ignore-missing
tar -xzf "axion-${VERSION}-linux-x86_64.tar.gz"
cd "axion-${VERSION}-linux-x86_64"
ls bin deploy docs etc/axion
```

The archive contains `bin/axion`, `bin/axion-healthcheck`, the example config, deployment
assets (`systemd`, `Kubernetes`, `Helm`, `docker-compose.yml`), `README.md`, `LICENSE` and
the `docs/` directory.

Release artifacts are currently unsigned by default; signing hooks are available in
[`scripts/package_release.sh`](https://github.com/fnprog/axiondb/blob/main/scripts/package_release.sh)
for operators who bring their own GPG/OpenSSL signing key. Always verify checksums.

## Build from source

Requires a stable Rust toolchain and a C compiler/linker.

```sh
git clone https://github.com/fnprog/axiondb.git
cd axiondb
cargo build --release --locked -p axion-cli --bin axion
sudo install -o root -g root -m 0755 target/release/axion /usr/local/bin/axion
sudo install -o root -g root -m 0755 deploy/healthcheck.sh /usr/local/bin/axion-healthcheck
axion --help
```

For local development without installing:

```sh
cargo run -p axion-cli -- serve --addr 127.0.0.1:5432 --data-dir ./axion_data
```

## Container image

Release workflows publish the runtime image to GitHub Container Registry:

```sh
docker pull ghcr.io/fnprog/axiondb:v0.1.0-alpha.1
```

The image runs as non-root user `10001` and expects a strict JSON config mounted at
`/etc/axion/axion.json` (see the [`Dockerfile`](https://github.com/fnprog/axiondb/blob/main/Dockerfile)
and [`deploy/axion.example.json`](https://github.com/fnprog/axiondb/blob/main/deploy/axion.example.json)).
The entrypoint is equivalent to:

```sh
axion serve --config /etc/axion/axion.json
```

Generate a real config from your own secrets — do not run the shipped placeholders. The
repository includes [`deploy/docker-compose.yml`](https://github.com/fnprog/axiondb/blob/main/deploy/docker-compose.yml)
and a runbook in [`docs/deployment.md`](https://github.com/fnprog/axiondb/blob/main/docs/deployment.md).

To build the image locally:

```sh
docker build -t axiondb:local \
  --build-arg VERSION=0.1.0-alpha.1 \
  --build-arg REVISION="$(git rev-parse HEAD)" \
  --build-arg CREATED="$(date -u +%Y-%m-%dT%H:%M:%SZ)" .
```

## systemd / Kubernetes / Helm

Canonical files live in the repository:

- [`deploy/systemd/`](https://github.com/fnprog/axiondb/tree/main/deploy/systemd) —
  hardened `axion.service`, scheduled encrypted backup service/timer and env examples.
- [`deploy/kubernetes/`](https://github.com/fnprog/axiondb/tree/main/deploy/kubernetes) —
  single-node manifest and README.
- [`deploy/helm/axion/`](https://github.com/fnprog/axiondb/tree/main/deploy/helm/axion) —
  production Helm chart with PVC, ServiceAccount, NetworkPolicy, PodDisruptionBudget,
  `existingSecret` support, TLS/admin options and schema validation notes.

These packaged artifacts target a single-node single-writer deployment. Synchronous HA is
configured through `axion serve --ha-*` and the `axion-ha` CLI; see
[HA, backup & DR](../../guides/ha-backup/) and
[`docs/ha.md`](https://github.com/fnprog/axiondb/blob/main/docs/ha.md).

## Production configuration is strict

`axion serve --config <path>` rejects unknown/duplicate keys, wrong types, out-of-range values,
bad TLS/credential/key files and insecure non-loopback binds **before** binding or opening the
data directory. CLI flags override config values; the config schema accepts immutable and
hot-reloadable fields with fail-closed validation.

Typical production setup (see the runbook for exact generation commands):

- TLS certificate/key or a TLS-terminating proxy; `require_tls: true`.
- SCRAM users or JWT/OIDC/LDAP authentication; least-privilege roles and RLS policies.
- A 64-hex at-rest `data_key_file`/`data_key_env` (or KMS provider), and a separate backup key ring.
- Durable operational state paths (`api_keys_file`, `audit_file`, `quota_file`, `metrics_file`,
  `online_backup_jobs_file`) and an admin listener with scoped bearer tokens (ideally admin TLS).
- Online or scheduled backups, verification and restore drills.

Continue with the repository runbook:
[`docs/deployment.md`](https://github.com/fnprog/axiondb/blob/main/docs/deployment.md).
