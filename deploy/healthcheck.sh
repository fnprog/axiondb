#!/usr/bin/env bash
# Probe the AxionDB admin HTTP endpoint without curl/wget.
# Defaults match a loopback-bound admin listener: 127.0.0.1:9090 /health.
# Set AXION_HEALTH_PATH=/config (or another protected endpoint) and
# AXION_ADMIN_TOKEN / AXION_ADMIN_TOKEN_FILE to also verify admin auth.
set -euo pipefail

host="${AXION_ADMIN_HOST:-127.0.0.1}"
port="${AXION_ADMIN_PORT:-9090}"
path="${AXION_HEALTH_PATH:-/health}"
timeout_secs="${AXION_HEALTH_TIMEOUT:-3}"
token="${AXION_ADMIN_TOKEN:-}"

if [[ -n "${AXION_ADMIN_TOKEN_FILE:-}" ]]; then
    if [[ ! -r "${AXION_ADMIN_TOKEN_FILE}" ]]; then
        echo "axion-healthcheck: cannot read AXION_ADMIN_TOKEN_FILE" >&2
        exit 1
    fi
    IFS= read -r token < "${AXION_ADMIN_TOKEN_FILE}"
fi

# /dev/tcp is a bash builtin; no curl/wget is required in the runtime image.
exec 3<>"/dev/tcp/${host}/${port}" || exit 1
trap 'exec 3<&- 3>&-' EXIT

{
    printf 'GET %s HTTP/1.1\r\n' "${path}"
    printf 'Host: %s:%s\r\n' "${host}" "${port}"
    printf 'Connection: close\r\n'
    printf 'User-Agent: axion-healthcheck\r\n'
    if [[ -n "${token}" ]]; then
        printf 'Authorization: Bearer %s\r\n' "${token}"
    fi
    printf '\r\n'
} >&3

IFS= read -r -t "${timeout_secs}" status <&3 || exit 1
status="${status%$'\r'}"
case "${status}" in
    "HTTP/1.0 200"*|"HTTP/1.1 200"*) exit 0 ;;
    *)
        echo "axion-healthcheck: unexpected response: ${status}" >&2
        exit 1
        ;;
esac
