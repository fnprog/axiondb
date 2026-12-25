#!/usr/bin/env bash
# Kernel-netem validation for the real multi-process HA integration test.
#
# What it does when privileged netem is available:
#   1. Builds `axion` and the `ha_process` integration test *before* touching lo.
#   2. Installs a temporary `tc qdisc netem` on loopback (5ms delay +/- 2ms,
#      1% loss, 1% reorder) and restores the previous qdisc on exit.
#   3. Runs `cargo test -p axion-cli --test ha_process` (3 real `axion serve`
#      processes, kill/failover, SIGSTOP/SIGCONT quorum-loss/fence, restart/heal).
#
# What it does NOT do / skips cleanly:
#   - Skips (exit 0) unless running as root, `tc` is installed, loopback has its
#     default qdisc (so it never disturbs an existing setup), and adding netem
#     to lo succeeds. Unprivileged `cargo test -p axion-cli --test ha_process`
#     still validates real multi-process failover/fencing using OS process control.
#   - It is single-host loopback only (no netns/veth topology). See
#     `scripts/ha_netns_test.sh` for the root-gated multi-host netns/veth
#     validation with per-node netem delay/loss/reorder/duplicate/corruption.
#   - SIGSTOP/SIGCONT approximates a black-holed/partitioned process, not a
#     kernel-dropped packet path.
set -euo pipefail

if [[ "${1:-}" == "--self-check" ]]; then
  bash -n "$0"
  echo "ha_netem_test.sh self-check: OK"
  exit 0
fi

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

skip() {
  echo "ha_netem_test: SKIP: $*"
  exit 0
}

if [[ "$(id -u)" -ne 0 ]]; then
  skip "requires root for tc netem; run unprivileged 'cargo test -p axion-cli --test ha_process' for the process-level HA test"
fi
command -v tc >/dev/null 2>&1 || skip "tc (iproute2) is not installed"
command -v ip >/dev/null 2>&1 || skip "ip (iproute2) is not installed"
command -v cargo >/dev/null 2>&1 || skip "cargo is not installed"

LOOPBACK_WAS_UP=1
if ! ip link show lo 2>/dev/null | grep -q 'state UP'; then
  LOOPBACK_WAS_UP=0
  ip link set lo up 2>/dev/null || skip "cannot bring loopback up"
fi
cleanup() {
  tc qdisc del dev lo root netem >/dev/null 2>&1 || true
  if [[ "$LOOPBACK_WAS_UP" -eq 0 ]]; then
    ip link set lo down >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

current_qdisc="$(tc qdisc show dev lo 2>/dev/null || true)"
if ! grep -Eq 'qdisc (noqueue|pfifo_fast|fq_codel|noop) ' <<<"$current_qdisc"; then
  skip "loopback already has a non-default qdisc; refusing to replace it ($current_qdisc)"
fi

echo "ha_netem_test: building before installing netem on lo"
cargo build -p axion-cli
cargo test -p axion-cli --test ha_process --no-run

if ! tc qdisc add dev lo root netem delay 5ms 2ms loss 1% reorder 1% 2>/dev/null; then
  skip "tc could not add netem on lo (missing CAP_NET_ADMIN or kernel netem support)"
fi

echo "ha_netem_test: netem active on lo: $(tc qdisc show dev lo | head -1)"
cargo test -p axion-cli --test ha_process -- --nocapture
echo "ha_netem_test: PASS (kernel netem loopback + multi-process HA)"
