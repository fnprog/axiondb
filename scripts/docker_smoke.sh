#!/usr/bin/env bash
# Build the AxionDB image and run an end-to-end Docker smoke test:
#   - generated secure config, SCRAM users.txt (0600), single 64-hex at-rest
#     data key, TLS self-signed cert/key
#   - non-root, read-only-rootfs container with tmpfs /tmp and named data volume
#   - admin /health probe, authenticated /config check, psql SELECT over TLS
#   - graceful SIGTERM stop (exit 0 + flushed operational state files)
#
# Usage: scripts/docker_smoke.sh [--image NAME] [--skip-build] [--dry-run]
# Env:   AXION_SMOKE_IMAGE (default: axiondb:smoke)
#
# --dry-run performs static repository checks only and needs no Docker daemon.
# A full run needs docker (with reachable daemon), openssl, and psql on PATH.

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IMAGE="${AXION_SMOKE_IMAGE:-axiondb:smoke}"
DRY_RUN=0
SKIP_BUILD=0
CONTAINER_NAME=""
VOLUME_NAME=""
TMP_DIR=""

usage() {
    sed -n '2,16p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

while (($# > 0)); do
    case "$1" in
        --image)
            [[ $# -ge 2 ]] || { echo "error: --image requires a value" >&2; exit 2; }
            IMAGE="$2"
            shift 2
            ;;
        --skip-build)
            SKIP_BUILD=1
            shift
            ;;
        --dry-run)
            DRY_RUN=1
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "error: unknown argument: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

fail() {
    echo "docker_smoke: error: $*" >&2
    exit 1
}

cleanup() {
    status=$?
    trap - EXIT
    set +e
    if [[ -n "${CONTAINER_NAME:-}" ]]; then
        docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1
    fi
    if [[ -n "${VOLUME_NAME:-}" ]]; then
        docker volume rm "$VOLUME_NAME" >/dev/null 2>&1
    fi
    if [[ -n "${TMP_DIR:-}" && -d "$TMP_DIR" ]]; then
        rm -rf "$TMP_DIR" >/dev/null 2>&1
    fi
    exit "$status"
}
trap cleanup EXIT

static_checks() {
    local f
    for f in \
        Dockerfile \
        deploy/healthcheck.sh \
        deploy/axion.example.json \
        deploy/helm/axion/Chart.yaml \
        deploy/helm/axion/values.yaml; do
        [[ -f "$ROOT_DIR/$f" ]] || fail "missing required file $f"
    done
    bash -n "$ROOT_DIR/deploy/healthcheck.sh"
    if [[ -f "$ROOT_DIR/scripts/package_release.sh" ]]; then
        bash -n "$ROOT_DIR/scripts/package_release.sh"
    fi
    grep -Fq 'ENTRYPOINT ["axion", "serve", "--config"' "$ROOT_DIR/Dockerfile" \
        || fail "Dockerfile entrypoint does not invoke axion serve --config"
    grep -Fq '/usr/local/bin/axion-healthcheck' "$ROOT_DIR/Dockerfile" \
        || fail "Dockerfile does not install axion-healthcheck"
    grep -Fq 'ARG RUST_IMAGE=' "$ROOT_DIR/Dockerfile" \
        || fail "Dockerfile must allow pinning RUST_IMAGE"
    grep -Fq 'ARG DEBIAN_IMAGE=' "$ROOT_DIR/Dockerfile" \
        || fail "Dockerfile must allow pinning DEBIAN_IMAGE"
    grep -Fq 'org.opencontainers.image.version' "$ROOT_DIR/Dockerfile" \
        || fail "Dockerfile is missing OCI image labels"
    [[ -f "$ROOT_DIR/scripts/generate_sbom.py" ]] \
        || fail "missing scripts/generate_sbom.py"
    command -v python3 >/dev/null 2>&1 || fail "python3 is required for static checks"
    python3 "$ROOT_DIR/scripts/generate_sbom.py" --lockfile "$ROOT_DIR/Cargo.lock" \
        --output /dev/null || fail "SBOM generator failed on Cargo.lock"
    command -v python3 >/dev/null 2>&1 \
        || fail "python3 is required for static JSON/config checks"
    python3 - "$ROOT_DIR/deploy/axion.example.json" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as fh:
    cfg = json.load(fh)
required = [
    "addr", "data_dir", "admin_addr", "admin_token", "tls_cert", "tls_key",
    "require_tls", "user_file", "data_key_env", "api_keys_file", "audit_file",
    "audit_max_entries", "quota_file", "metrics_file", "max_connections",
    "max_pending_queries", "shutdown_grace_ms",
]
missing = [key for key in required if key not in cfg]
if missing:
    raise SystemExit(f"deploy/axion.example.json missing keys: {missing}")
if "allow_insecure" in cfg:
    raise SystemExit("deploy/axion.example.json must not contain allow_insecure")
PY
}

static_checks

if [[ "$DRY_RUN" -eq 1 ]]; then
    echo "docker_smoke: dry-run static checks passed"
    if [[ "$SKIP_BUILD" -eq 1 ]]; then
        echo "docker_smoke: would use existing image '$IMAGE' (--skip-build)"
    else
        echo "docker_smoke: would build image '$IMAGE'"
    fi
    echo "docker_smoke: would generate ephemeral secrets/TLS and run the"
    echo "              non-root/read-only container with a named data volume"
    echo "docker_smoke: would check admin /health, authenticated /config,"
    echo "              psql SELECT 42 over TLS, then SIGTERM graceful stop"
    exit 0
fi

for cmd in docker openssl psql; do
    command -v "$cmd" >/dev/null 2>&1 || fail "'$cmd' is required for a full smoke run"
done
if ! docker info >/dev/null 2>&1; then
    fail "Docker daemon is not available; start Docker or use --dry-run for static checks"
fi

if [[ "$SKIP_BUILD" -eq 0 ]]; then
    echo "docker_smoke: building image $IMAGE"
    docker build --tag "$IMAGE" "$ROOT_DIR"
else
    docker image inspect "$IMAGE" >/dev/null 2>&1 \
        || fail "image '$IMAGE' not found and --skip-build was requested"
fi

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/axion-docker-smoke.XXXXXX")"
chmod 0755 "$TMP_DIR"
mkdir -p "$TMP_DIR/tls"
chmod 0755 "$TMP_DIR/tls"

ADMIN_TOKEN="$(openssl rand -hex 32)"
DATA_KEY="$(openssl rand -hex 32)"
USER_PASSWORD="$(openssl rand -hex 16)"

printf 'smoke:admin:%s\n' "$USER_PASSWORD" > "$TMP_DIR/users.txt"
chmod 0600 "$TMP_DIR/users.txt"
openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 1 \
    -subj "/CN=localhost" \
    -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" \
    -keyout "$TMP_DIR/tls/privkey.pem" \
    -out "$TMP_DIR/tls/fullchain.pem" >/dev/null 2>&1
chmod 0600 "$TMP_DIR/tls/privkey.pem" "$TMP_DIR/tls/fullchain.pem"

cat > "$TMP_DIR/axion.json" <<EOF
{
  "addr": "0.0.0.0:5432",
  "data_dir": "/var/lib/axion",
  "maintenance_interval_ms": 1000,
  "admin_addr": "127.0.0.1:9090",
  "admin_token": "${ADMIN_TOKEN}",
  "tls_cert": "/etc/axion/tls/fullchain.pem",
  "tls_key": "/etc/axion/tls/privkey.pem",
  "require_tls": true,
  "user_file": "/etc/axion/users.txt",
  "data_key_env": "AXION_DATA_KEY",
  "require_auth": true,
  "api_keys_file": "/var/lib/axion/state/api_keys.json",
  "audit_file": "/var/lib/axion/state/audit.jsonl",
  "audit_max_entries": 10000,
  "quota_file": "/var/lib/axion/state/quotas.json",
  "metrics_file": "/var/lib/axion/state/metrics.json",
  "max_connections": 16,
  "max_pending_queries": 1024,
  "read_timeout_ms": 30000,
  "write_timeout_ms": 30000,
  "idle_timeout_ms": 600000,
  "shutdown_grace_ms": 5000
}
EOF
chmod 0600 "$TMP_DIR/axion.json"

# Host files are bind-mounted read-only into a container running as uid 10001.
# Use the runtime image's shell as root for a one-shot chown/chmod on the
# files only (directories stay host-owned/traversable for cleanup).
docker run --rm --user 0 --entrypoint /bin/sh \
    --volume "$TMP_DIR:/smoke" "$IMAGE" -c \
    'chown 10001:10001 /smoke/axion.json /smoke/users.txt /smoke/tls/fullchain.pem /smoke/tls/privkey.pem && chmod 0600 /smoke/axion.json /smoke/users.txt /smoke/tls/fullchain.pem /smoke/tls/privkey.pem'

SUFFIX="$$-${RANDOM}"
CONTAINER_NAME="axion-smoke-${SUFFIX}"
VOLUME_NAME="axion-smoke-data-${SUFFIX}"
docker volume create "$VOLUME_NAME" >/dev/null

echo "docker_smoke: starting container $CONTAINER_NAME (image $IMAGE)"
docker run --detach --name "$CONTAINER_NAME" \
    --read-only \
    --cap-drop ALL \
    --security-opt no-new-privileges:true \
    --tmpfs /tmp:rw,noexec,nosuid,size=64m \
    --volume "$VOLUME_NAME:/var/lib/axion" \
    --volume "$TMP_DIR:/etc/axion:ro" \
    --env "AXION_DATA_KEY=$DATA_KEY" \
    --publish "127.0.0.1::5432" \
    "$IMAGE" >/dev/null

ready=0
for _ in $(seq 1 60); do
    if ! docker inspect --format '{{.State.Running}}' "$CONTAINER_NAME" | grep -q '^true$'; then
        echo "docker_smoke: container exited early; logs:" >&2
        docker logs "$CONTAINER_NAME" >&2 || true
        fail "container failed before becoming healthy"
    fi
    if docker exec "$CONTAINER_NAME" /usr/local/bin/axion-healthcheck >/dev/null 2>&1; then
        ready=1
        break
    fi
    sleep 0.5
done
if [[ "$ready" -ne 1 ]]; then
    echo "docker_smoke: container logs:" >&2
    docker logs "$CONTAINER_NAME" >&2 || true
    fail "admin /health did not become ready"
fi

docker exec \
    --env AXION_HEALTH_PATH=/config \
    --env "AXION_ADMIN_TOKEN=$ADMIN_TOKEN" \
    "$CONTAINER_NAME" /usr/local/bin/axion-healthcheck
if docker exec --env AXION_HEALTH_PATH=/config \
    "$CONTAINER_NAME" /usr/local/bin/axion-healthcheck >/dev/null 2>&1; then
    fail "admin /config accepted an unauthenticated request"
fi

HOST_PORT="$(docker port "$CONTAINER_NAME" 5432/tcp | head -n 1 | sed 's/.*://')"
[[ "$HOST_PORT" =~ ^[0-9]+$ ]] || fail "could not determine published PGWire port"

echo "docker_smoke: running psql SELECT 42 over TLS on 127.0.0.1:$HOST_PORT"
query_output=""
query_ok=0
for attempt in $(seq 1 20); do
    if query_output="$(PGPASSWORD="$USER_PASSWORD" PGCONNECT_TIMEOUT=5 \
        psql "host=127.0.0.1 port=${HOST_PORT} user=smoke dbname=axiondb sslmode=require" \
        -X -w -v ON_ERROR_STOP=1 -Atqc 'SELECT 42;' 2>&1)"; then
        query_ok=1
        break
    fi
    if [[ "$attempt" -eq 20 ]]; then
        echo "docker_smoke: psql output: $query_output" >&2
        docker logs "$CONTAINER_NAME" >&2 || true
        fail "psql smoke query failed"
    fi
    sleep 1
done
[[ "$query_ok" -eq 1 ]] || fail "psql smoke query did not succeed"
if [[ "$(printf '%s' "$query_output" | tr -d '[:space:]')" != "42" ]]; then
    fail "unexpected psql result: $query_output"
fi

echo "docker_smoke: stopping container gracefully (SIGTERM)"
docker stop --time 20 "$CONTAINER_NAME" >/dev/null
EXIT_CODE="$(docker inspect --format '{{.State.ExitCode}}' "$CONTAINER_NAME")"
if [[ "$EXIT_CODE" != "0" ]]; then
    docker logs "$CONTAINER_NAME" >&2 || true
    fail "container exit code after SIGTERM was $EXIT_CODE (expected 0)"
fi

docker run --rm --user 10001:10001 --entrypoint /bin/sh \
    --volume "$VOLUME_NAME:/var/lib/axion:ro" "$IMAGE" -c \
    'test -f /var/lib/axion/state/api_keys.json && test -f /var/lib/axion/state/audit.jsonl && test -f /var/lib/axion/state/quotas.json && test -f /var/lib/axion/state/metrics.json' \
    || fail "operational state files were not flushed on graceful shutdown"

echo "docker_smoke: PASS (health, admin auth, TLS psql, graceful stop, state files)"
