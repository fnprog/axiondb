#!/usr/bin/env bash
# Build the AxionDB image and run an end-to-end Docker smoke test:
#   - generated secure config, SCRAM users.txt (0600), single 64-hex at-rest
#     data key, TLS self-signed cert/key
#   - non-root, read-only-rootfs container with tmpfs /tmp and named data volume
#   - admin HTTPS /health probe, authenticated /config check, psql/SQL over TLS
#   - graceful SIGTERM stop (exit 0 + flushed operational state files)
#   - restart on the same volume and read back committed SQL rows
#   - image checks for non-root user and absence of baked-in config/secrets
#
# Usage: scripts/docker_smoke.sh [--image NAME] [--prebuilt BIN] [--skip-build] [--dry-run]
# Env:   AXION_SMOKE_IMAGE (default: axiondb:smoke)
#        AXION_RUNTIME_IMAGE (default: debian:bookworm-slim, used with --prebuilt)
#
# --prebuilt BIN packages an existing release binary into a runtime image
# (matching the Dockerfile runtime stage) without building the Rust workspace.
# --dry-run performs static repository checks only and needs no Docker daemon.
# A full run needs docker (with reachable daemon), openssl, and psql on PATH.
# Standard psql/libpq empty-n SCRAM is supported; the script retains a fallback
# to the stdlib client scripts/pgwire_smoke.py for older binaries.

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IMAGE="${AXION_SMOKE_IMAGE:-axiondb:smoke}"
DRY_RUN=0
SKIP_BUILD=0
PREBUILT=""
RUNTIME_IMAGE="${AXION_RUNTIME_IMAGE:-debian:bookworm-slim}"
CONTAINER_NAME=""
VOLUME_NAME=""
TMP_DIR=""

usage() {
    sed -n '2,22p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

while (($# > 0)); do
    case "$1" in
        --image)
            [[ $# -ge 2 ]] || { echo "error: --image requires a value" >&2; exit 2; }
            IMAGE="$2"
            shift 2
            ;;
        --prebuilt)
            [[ $# -ge 2 ]] || { echo "error: --prebuilt requires a binary path" >&2; exit 2; }
            PREBUILT="$2"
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

if [[ -n "$PREBUILT" && "$SKIP_BUILD" -eq 1 ]]; then
    fail "--prebuilt and --skip-build are mutually exclusive"
fi
if [[ -n "$PREBUILT" && ! -x "$PREBUILT" ]]; then
    fail "prebuilt binary is missing or not executable: $PREBUILT"
fi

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
    [[ -f "$ROOT_DIR/scripts/pgwire_smoke.py" ]] || fail "missing scripts/pgwire_smoke.py"
    python3 - "$ROOT_DIR/scripts/pgwire_smoke.py" <<'PYCHECK'
import sys
with open(sys.argv[1], encoding="utf-8") as fh:
    compile(fh.read(), sys.argv[1], "exec")
PYCHECK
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
    "require_tls", "user_file", "data_key_env", "data_cipher", "api_keys_file",
    "audit_file", "audit_max_entries", "quota_file", "metrics_file",
    "max_connections", "max_pending_queries", "auth_max_failures",
    "auth_failure_window_secs", "auth_lockout_secs", "shutdown_grace_ms",
    "online_backup_cipher",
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
    elif [[ -n "$PREBUILT" ]]; then
        echo "docker_smoke: would package prebuilt binary '$PREBUILT' from $RUNTIME_IMAGE as '$IMAGE'"
    else
        echo "docker_smoke: would build image '$IMAGE'"
    fi
    echo "docker_smoke: would generate ephemeral secrets/TLS and run the"
    echo "              non-root/read-only container with a named data volume"
    echo "docker_smoke: would check admin HTTPS /health, authenticated /config,"
    echo "              psql SELECT 42 over TLS, SIGTERM graceful stop, and"
    echo "              restart on the same volume to read back persisted rows"
    exit 0
fi

for cmd in docker openssl psql; do
    command -v "$cmd" >/dev/null 2>&1 || fail "'$cmd' is required for a full smoke run"
done
if ! docker info >/dev/null 2>&1; then
    fail "Docker daemon is not available; start Docker or use --dry-run for static checks"
fi

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/axion-docker-smoke.XXXXXX")"
chmod 0755 "$TMP_DIR"

if [[ -n "$PREBUILT" ]]; then
    echo "docker_smoke: packaging prebuilt $PREBUILT as $IMAGE (base $RUNTIME_IMAGE)"
    mkdir -p "$TMP_DIR/image-context"
    cp "$PREBUILT" "$TMP_DIR/image-context/axion"
    cp "$ROOT_DIR/deploy/healthcheck.sh" "$TMP_DIR/image-context/axion-healthcheck"
    cat > "$TMP_DIR/image-context/Dockerfile" <<'DOCKERFILE'
ARG RUNTIME_IMAGE=debian:bookworm-slim
FROM ${RUNTIME_IMAGE}
ARG VERSION=0.0.0
ARG REVISION=prebuilt
LABEL org.opencontainers.image.title="AxionDB smoke runtime" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}"
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libgcc-s1 openssl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 axion \
    && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin axion \
    && install -d -o axion -g axion -m 0750 /var/lib/axion /etc/axion
COPY axion /usr/local/bin/axion
COPY axion-healthcheck /usr/local/bin/axion-healthcheck
RUN chmod 0755 /usr/local/bin/axion /usr/local/bin/axion-healthcheck
ENV HOME=/tmp
USER 10001:10001
VOLUME ["/var/lib/axion"]
EXPOSE 5432
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD ["/usr/local/bin/axion-healthcheck"]
ENTRYPOINT ["axion", "serve", "--config", "/etc/axion/axion.json"]
DOCKERFILE
    docker build --tag "$IMAGE" --build-arg "RUNTIME_IMAGE=$RUNTIME_IMAGE" \
        "$TMP_DIR/image-context"
elif [[ "$SKIP_BUILD" -eq 0 ]]; then
    echo "docker_smoke: building image $IMAGE"
    docker build --tag "$IMAGE" "$ROOT_DIR"
else
    docker image inspect "$IMAGE" >/dev/null 2>&1 \
        || fail "image '$IMAGE' not found and --skip-build was requested"
fi

USER_CFG="$(docker image inspect --format '{{.Config.User}}' "$IMAGE")"
[[ "$USER_CFG" == "10001:10001" ]] \
    || fail "image USER must be 10001:10001 (got '$USER_CFG')"
if docker image inspect --format '{{range .Config.Env}}{{println .}}{{end}}' "$IMAGE" \
    | grep -Eq '^(AXION_DATA_KEY|AXION_ADMIN_TOKEN|AXION_ADMIN_TOKEN_FILE|AXION_BACKUP_KEY)='; then
    fail "image config bakes a secret environment variable"
fi
docker run --rm --entrypoint /bin/sh "$IMAGE" -c \
    'test ! -e /etc/axion/axion.json && test ! -e /etc/axion/users.txt && test ! -e /etc/axion/tls && test ! -e /etc/axion/admin-token && test -z "$(ls -A /var/lib/axion)"' \
    || fail "image contains baked-in config, TLS material, secrets, or data"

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
    -addext "basicConstraints=critical,CA:TRUE" \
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
  "admin_tls_cert": "/etc/axion/tls/fullchain.pem",
  "admin_tls_key": "/etc/axion/tls/privkey.pem",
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

if docker history --no-trunc --format '{{.CreatedBy}}' "$IMAGE" \
    | grep -Fq -e "$ADMIN_TOKEN" -e "$DATA_KEY" -e "$USER_PASSWORD"; then
    fail "image history contains generated secret material"
fi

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
    --env "AXION_ADMIN_SCHEME=https" \
    --env "AXION_ADMIN_TLS_CA_FILE=/etc/axion/tls/fullchain.pem" \
    --publish "127.0.0.1::5432" \
    "$IMAGE" >/dev/null

wait_ready() {
    local ready=0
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
        fail "admin HTTPS /health did not become ready"
    fi
}

SQL_CLIENT="psql"
psql_smoke() {
    PGPASSWORD="$USER_PASSWORD" PGCONNECT_TIMEOUT=5 \
        psql "host=127.0.0.1 port=${HOST_PORT} user=smoke dbname=axiondb sslmode=require" \
        -X -w -v ON_ERROR_STOP=1 -Atqc "$1" 2>&1
}
stdlib_smoke() {
    python3 "$ROOT_DIR/scripts/pgwire_smoke.py" \
        127.0.0.1 "$HOST_PORT" smoke "$USER_PASSWORD" axiondb "$1" 2>&1
}
sql_smoke() {
    if [[ "$SQL_CLIENT" == "psql" ]]; then
        psql_smoke "$1"
    else
        stdlib_smoke "$1"
    fi
}

wait_ready

echo "docker_smoke: probing admin HTTPS /health and authenticated /config"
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
    if query_output="$(sql_smoke 'SELECT 42;')"; then
        query_ok=1
        break
    fi
    if [[ "$SQL_CLIENT" == "psql" && "$query_output" == *"password authentication failed"* ]]; then
        echo "docker_smoke: warning: psql SCRAM failed ($query_output);" \
             "using scripts/pgwire_smoke.py for authenticated SQL" >&2
        SQL_CLIENT="stdlib"
        command -v python3 >/dev/null 2>&1 \
            || fail "python3 is required for the stdlib SQL fallback"
        if query_output="$(sql_smoke 'SELECT 42;')"; then
            query_ok=1
            break
        fi
    fi
    if [[ "$attempt" -eq 20 ]]; then
        echo "docker_smoke: SQL output: $query_output" >&2
        docker logs "$CONTAINER_NAME" >&2 || true
        fail "SQL smoke query failed"
    fi
    sleep 1
done
[[ "$query_ok" -eq 1 ]] || fail "SQL smoke query did not succeed"
if [[ "$(printf '%s' "$query_output" | tr -d '[:space:]')" != "42" ]]; then
    fail "unexpected SQL result: $query_output"
fi

echo "docker_smoke: writing persisted SQL row over TLS using $SQL_CLIENT"
sql_smoke 'CREATE TABLE smoke_persist (id INT PRIMARY KEY, note TEXT NOT NULL);' >/dev/null \
    || fail "SQL CREATE TABLE failed"
sql_smoke "INSERT INTO smoke_persist VALUES (7, 'persisted');" >/dev/null \
    || fail "SQL INSERT failed"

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

echo "docker_smoke: reopening container on the same data volume"
docker start "$CONTAINER_NAME" >/dev/null
wait_ready
HOST_PORT="$(docker port "$CONTAINER_NAME" 5432/tcp | head -n 1 | sed 's/.*://')"
[[ "$HOST_PORT" =~ ^[0-9]+$ ]] || fail "could not determine reopened PGWire port"
reopen_output=""
reopen_ok=0
for attempt in $(seq 1 20); do
    if reopen_output="$(sql_smoke 'SELECT note FROM smoke_persist WHERE id = 7;')"; then
        reopen_ok=1
        break
    fi
    sleep 0.5
done
[[ "$reopen_ok" -eq 1 ]] || fail "SQL query after reopen failed: $reopen_output"
[[ "$(printf '%s' "$reopen_output" | tr -d '[:space:]')" == "persisted" ]] \
    || fail "unexpected persisted row after reopen: $reopen_output"
docker stop --time 20 "$CONTAINER_NAME" >/dev/null
EXIT_CODE="$(docker inspect --format '{{.State.ExitCode}}' "$CONTAINER_NAME")"
[[ "$EXIT_CODE" == "0" ]] || fail "container exit code after reopen SIGTERM was $EXIT_CODE"

echo "docker_smoke: PASS (health, admin TLS/auth, TLS SQL via $SQL_CLIENT, graceful stop, state files, volume reopen)"
