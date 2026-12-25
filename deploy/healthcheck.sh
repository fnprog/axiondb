#!/usr/bin/env bash
# Probe the AxionDB admin HTTP(S) endpoint without curl/wget.
# Defaults match a loopback-bound admin listener: http://127.0.0.1:9090/health.
# Set AXION_ADMIN_SCHEME=https (or AXION_ADMIN_TLS=1) when admin_tls_cert/key are
# configured; HTTPS uses openssl s_client and verifies the certificate/hostname
# (set AXION_ADMIN_TLS_CA_FILE to trust a private CA PEM).
# Set AXION_HEALTH_PATH=/config (or another protected endpoint) and
# AXION_ADMIN_TOKEN / AXION_ADMIN_TOKEN_FILE to also verify admin auth.
set -euo pipefail

host="${AXION_ADMIN_HOST:-127.0.0.1}"
port="${AXION_ADMIN_PORT:-9090}"
path="${AXION_HEALTH_PATH:-/health}"
timeout_secs="${AXION_HEALTH_TIMEOUT:-3}"
token="${AXION_ADMIN_TOKEN:-}"
scheme="${AXION_ADMIN_SCHEME:-http}"
if [[ -n "${AXION_ADMIN_TLS:-}" && "${AXION_ADMIN_TLS}" != "0" ]]; then
    scheme="https"
fi
ca_file="${AXION_ADMIN_TLS_CA_FILE:-}"

if [[ -n "${AXION_ADMIN_TOKEN_FILE:-}" ]]; then
    if [[ ! -r "${AXION_ADMIN_TOKEN_FILE}" ]]; then
        echo "axion-healthcheck: cannot read AXION_ADMIN_TOKEN_FILE" >&2
        exit 1
    fi
    IFS= read -r token < "${AXION_ADMIN_TOKEN_FILE}"
fi

case "${scheme}" in
    http|https) ;;
    *)
        echo "axion-healthcheck: unsupported AXION_ADMIN_SCHEME: ${scheme}" >&2
        exit 1
        ;;
esac

if [[ "${scheme}" == "https" ]]; then
    if ! command -v openssl >/dev/null 2>&1; then
        echo "axion-healthcheck: https requires openssl" >&2
        exit 1
    fi
    if ! command -v timeout >/dev/null 2>&1; then
        echo "axion-healthcheck: https requires timeout" >&2
        exit 1
    fi
    # OpenSSL treats -verify_hostname as DNS-only; IP literals need -verify_ip.
    if [[ "${host}" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ || "${host}" == *:* ]]; then
        tls_args=(-quiet -servername "${host}" -verify_return_error -verify_ip "${host}")
    else
        tls_args=(-quiet -servername "${host}" -verify_return_error -verify_hostname "${host}")
    fi
    if [[ -n "${ca_file}" ]]; then
        if [[ ! -r "${ca_file}" ]]; then
            echo "axion-healthcheck: cannot read AXION_ADMIN_TLS_CA_FILE" >&2
            exit 1
        fi
        tls_args+=(-CAfile "${ca_file}")
    fi
    response="$({
        printf 'GET %s HTTP/1.1\r\n' "${path}"
        printf 'Host: %s:%s\r\n' "${host}" "${port}"
        printf 'Connection: close\r\n'
        printf 'User-Agent: axion-healthcheck\r\n'
        if [[ -n "${token}" ]]; then
            printf 'Authorization: Bearer %s\r\n' "${token}"
        fi
        printf '\r\n'
    } | timeout "${timeout_secs}" openssl s_client -connect "${host}:${port}" "${tls_args[@]}" 2>/dev/null)" || exit 1
    status="${response%%$'\r\n'*}"
else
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
fi

case "${status}" in
    "HTTP/1.0 200"*|"HTTP/1.1 200"*) exit 0 ;;
    *)
        echo "axion-healthcheck: unexpected response: ${status}" >&2
        exit 1
        ;;
esac
