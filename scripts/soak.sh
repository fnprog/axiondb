#!/usr/bin/env bash
# Repeatable Linux load/soak wrapper around the axion-loadtest binary.
#
# Usage:
#   scripts/soak.sh [--runs N | --loops N] [--report-dir DIR] [--profile release|debug] [-- <axion-loadtest args>]
#
# Env overrides:
#   SOAK_RUNS / SOAK_LOOPS   number of full loadtest invocations (default: 1)
#   SOAK_REPORT_DIR          directory for per-run JSON reports (default: /tmp/axion-loadtest-reports)
#   SOAK_PROFILE             release (default) or debug
#   CARGO_TARGET_DIR         forwarded to cargo and used to locate the binary
#
# Exits non-zero if any invocation exits non-zero, fails an invariant/operation error,
# or (for non-contention workloads) reports any SQLSTATE error.

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

RUNS="${SOAK_RUNS:-${SOAK_LOOPS:-1}}"
REPORT_DIR="${SOAK_REPORT_DIR:-/tmp/axion-loadtest-reports}"
PROFILE="${SOAK_PROFILE:-release}"
EXTRA_ARGS=()

usage() {
    sed -n '2,19p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

while (($# > 0)); do
    case "$1" in
        --runs|--loops)
            [[ $# -ge 2 ]] || { echo "error: $1 requires a value" >&2; exit 2; }
            RUNS="$2"
            shift 2
            ;;
        --report-dir)
            [[ $# -ge 2 ]] || { echo "error: $1 requires a value" >&2; exit 2; }
            REPORT_DIR="$2"
            shift 2
            ;;
        --profile)
            [[ $# -ge 2 ]] || { echo "error: $1 requires a value" >&2; exit 2; }
            PROFILE="$2"
            shift 2
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        --)
            shift
            EXTRA_ARGS=("$@")
            break
            ;;
        *)
            echo "error: unknown soak.sh argument '$1' (pass loadtest args after --)" >&2
            exit 2
            ;;
    esac
done

if ! [[ "$RUNS" =~ ^[1-9][0-9]*$ ]]; then
    echo "error: --runs/--loops must be a positive integer" >&2
    exit 2
fi
case "$PROFILE" in
    release)
        CARGO_PROFILE_ARGS=(--release)
        PROFILE_DIR="release"
        ;;
    debug)
        CARGO_PROFILE_ARGS=()
        PROFILE_DIR="debug"
        ;;
    *)
        echo "error: --profile must be release or debug" >&2
        exit 2
        ;;
esac

if ((${#EXTRA_ARGS[@]} == 0)); then
    EXTRA_ARGS=(
        --clients 4
        --ops-per-client 200
        --workload mixed
        --read-pct 70
        --rows-prewarm 1000
        --seed 42
        --fail-fast
    )
fi

mkdir -p "$REPORT_DIR"
TARGET_DIR="${CARGO_TARGET_DIR:-$ROOT_DIR/target}"
cargo build "${CARGO_PROFILE_ARGS[@]}" -p axion-loadtest
BIN="$TARGET_DIR/$PROFILE_DIR/axion-loadtest"
if [[ ! -x "$BIN" ]]; then
    echo "error: built binary not found at $BIN" >&2
    exit 1
fi

case " ${EXTRA_ARGS[*]} " in
    *" transaction-contention "*) CONTENTION=1 ;;
    *) CONTENTION=0 ;;
esac

for ((i = 1; i <= RUNS; i++)); do
    report="$REPORT_DIR/soak-run-${i}.json"
    echo "==> soak run $i/$RUNS -> $report"
    "$BIN" "${EXTRA_ARGS[@]}" --report-json "$report"
    if ! grep -q '"ok": true' "$report"; then
        echo "error: run $i report is not ok: $report" >&2
        exit 1
    fi
    if ! grep -q '"invariants_ok": true' "$report"; then
        echo "error: run $i invariant check failed: $report" >&2
        exit 1
    fi
    if [[ "$CONTENTION" == 0 ]] && ! grep -q '"errors_by_sqlstate": {}' "$report"; then
        echo "error: run $i reported SQL errors (unexpected for non-contention soak): $report" >&2
        exit 1
    fi
done

echo "soak complete: $RUNS run(s), reports in $REPORT_DIR"
