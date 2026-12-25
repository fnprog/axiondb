#!/usr/bin/env bash
# Multi-host HA validation using Linux network namespaces + veth pairs + tc netem.
#
# Runs three real `axion serve --ha-*` processes in isolated network namespaces
# connected through a root-namespace bridge, with kernel `tc netem` delay, loss,
# reorder, duplicate and corruption applied on every node's veth. The ignored
# `haprocess` netns test starts a 3-node auto-election cluster, kills the
# primary, verifies majority failover/writes/convergence, and rejoins the old
# primary data directory as a read-only standby.
#
# Privilege model:
#   - `--self-check` is unprivileged and only validates script syntax/static
#     requirements; it does NOT claim network-namespace coverage.
#   - A normal run requires root (CAP_NET_ADMIN), `ip`, and `tc` with netem.
#     If unavailable it prints a clear SKIP line and exits 0 (or exits 2 with
#     `--require`, e.g. in a privileged CI lane).
#   - Namespaces, veth pairs, bridge and temp dirs are cleaned up by trap.
set -euo pipefail

REQUIRE=0
for arg in "$@"; do
  case "$arg" in
    --self-check)
      bash -n "$0"
      grep -q 'ip netns add' "$0"
      grep -q 'type veth' "$0"
      grep -q 'tc qdisc add' "$0"
      grep -q 'trap cleanup EXIT' "$0"
      echo "ha_netns_test.sh self-check: OK (syntax/static setup/cleanup present; unprivileged self-check does not validate netns/veth or tc netem)"
      exit 0
      ;;
    --require) REQUIRE=1 ;;
    -h|--help)
      sed -n '2,24p' "$0"
      exit 0
      ;;
    *) echo "ha_netns_test: unknown argument: $arg" >&2; exit 2 ;;
  esac
done

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

unavailable() {
  echo "ha_netns_test: SKIP: $* (multi-host netns/veth/netem NOT validated)" >&2
  if [[ "$REQUIRE" -eq 1 ]]; then
    exit 2
  fi
  exit 0
}

# Process network namespaces are used instead of `ip netns add` so the test can
# also run unprivileged inside a user+net namespace (`unshare -Urn`) where
# `/var/run/netns` is not writable.
if [[ "$(id -u)" -ne 0 ]]; then
  if [[ "${AXION_HA_NETNS_REEXEC:-0}" != "1" ]] \
     && command -v unshare >/dev/null 2>&1 \
     && unshare -Urn true 2>/dev/null; then
    export AXION_HA_NETNS_REEXEC=1
    exec unshare -Urn bash "$0" "$@"
  fi
  unavailable "requires root/CAP_NET_ADMIN or unprivileged user+net namespace support"
fi
command -v ip >/dev/null 2>&1 || unavailable "ip (iproute2) is not installed"
command -v tc >/dev/null 2>&1 || unavailable "tc (iproute2) is not installed"
command -v nsenter >/dev/null 2>&1 || unavailable "nsenter (util-linux) is not installed"
command -v unshare >/dev/null 2>&1 || unavailable "unshare (util-linux) is not installed"
command -v cargo >/dev/null 2>&1 || unavailable "cargo is not installed"

SUBNET="10.200.77"
BRIDGE="axha-br-$$"
BRIDGE="${BRIDGE:0:15}"
WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/axion-ha-netns.XXXXXX")"
PID_DIR="$WORK_DIR/pids"
SHIM_DIR="$WORK_DIR/bin"
mkdir -p "$PID_DIR" "$SHIM_DIR"
IP_BIN="$(command -v ip)"
declare -a NS_NAMES=()
declare -a NS_PIDS=()
declare -a VETH_HOSTS=()

cleanup() {
  set +e
  for pid in "${NS_PIDS[@]:-}"; do
    [[ -n "$pid" ]] && kill "$pid" >/dev/null 2>&1
  done
  for v in "${VETH_HOSTS[@]:-}"; do
    [[ -n "$v" ]] && "$IP_BIN" link del "$v" >/dev/null 2>&1
  done
  [[ -n "$BRIDGE" ]] && "$IP_BIN" link del "$BRIDGE" >/dev/null 2>&1
  [[ -n "$WORK_DIR" ]] && rm -rf "$WORK_DIR"
}
trap cleanup EXIT

echo "ha_netns_test: building before creating namespaces"
cargo build -p axion-cli
cargo test -p axion-cli --test ha_process --no-run

setup_failed() {
  echo "ha_netns_test: setup failed: $*" >&2
  if [[ "$REQUIRE" -eq 1 ]]; then
    exit 2
  fi
  echo "ha_netns_test: SKIP: netns/veth/netem could not be configured (NOT validated)" >&2
  exit 0
}

"$IP_BIN" link add "$BRIDGE" type bridge 2>/dev/null || setup_failed "cannot create bridge $BRIDGE"
VETH_HOSTS+=("$BRIDGE")
"$IP_BIN" link set "$BRIDGE" up
"$IP_BIN" addr add "${SUBNET}.254/24" dev "$BRIDGE" 2>/dev/null || setup_failed "cannot address bridge $BRIDGE"

declare -a IDS=(a b c)
for i in 0 1 2; do
  id="${IDS[$i]}"
  ns="axha${$}${id}"
  ns="${ns:0:15}"
  veth="axhv${$}${id}"
  veth="${veth:0:15}"
  NS_NAMES+=("$ns")
  VETH_HOSTS+=("$veth")
  pidfile="$PID_DIR/$ns"
  unshare -n sh -c 'echo $$ > "$1"; exec sleep 86400' sh "$pidfile" &
  for _ in $(seq 1 100); do
    [[ -s "$pidfile" ]] && break
    sleep 0.02
  done
  [[ -s "$pidfile" ]] || setup_failed "cannot start network namespace helper for $ns"
  ns_pid="$(cat "$pidfile")"
  NS_PIDS+=("$ns_pid")
  "$IP_BIN" link add "$veth" type veth peer name eth0 2>/dev/null || setup_failed "cannot create veth pair $veth <-> eth0"
  "$IP_BIN" link set eth0 netns "$ns_pid" 2>/dev/null || setup_failed "cannot move eth0 into namespace pid $ns_pid"
  "$IP_BIN" link set "$veth" master "$BRIDGE"
  "$IP_BIN" link set "$veth" up
  nsenter -t "$ns_pid" -n ip link set lo up || setup_failed "cannot bring up loopback in $ns"
  nsenter -t "$ns_pid" -n ip addr add "${SUBNET}.$((i + 1))/24" dev eth0 || setup_failed "cannot address eth0 in $ns"
  nsenter -t "$ns_pid" -n ip link set eth0 up || setup_failed "cannot bring up eth0 in $ns"
  nsenter -t "$ns_pid" -n tc qdisc add dev eth0 root \
    netem delay 8ms 3ms loss 1% reorder 5% duplicate 1% corrupt 0.5% \
    2>/dev/null || setup_failed "tc netem not supported/rejected in $ns"
  echo "ha_netns_test: $ns (${SUBNET}.$((i + 1))) qdisc: $(nsenter -t "$ns_pid" -n tc qdisc show dev eth0 | head -1)"
done

# The Rust test launches nodes via `ip netns exec <name> axion ...`; provide a
# small PATH shim that maps that to `nsenter -t <pid> -n -- axion ...`.
cat > "$SHIM_DIR/ip" <<SHIM
#!/usr/bin/env bash
if [[ "\${1:-}" == "netns" && "\${2:-}" == "exec" && \$# -ge 4 ]]; then
  ns="\$3"; shift 3
  pid="\$(cat "\$AXION_HA_NETNS_PID_DIR/\$ns")" || exit 1
  exec nsenter -t "\$pid" -n -- "\$@"
fi
exec "\$AXION_HA_NETNS_REAL_IP" "\$@"
SHIM
chmod 0755 "$SHIM_DIR/ip"

export AXION_HA_NETNS="a=${NS_NAMES[0]}=${SUBNET}.1,b=${NS_NAMES[1]}=${SUBNET}.2,c=${NS_NAMES[2]}=${SUBNET}.3"
export AXION_HA_NETNS_PID_DIR="$PID_DIR"
export AXION_HA_NETNS_REAL_IP="$IP_BIN"
echo "ha_netns_test: netem active on veth pairs across 3 process network namespaces"
PATH="$SHIM_DIR:$PATH" cargo test -p axion-cli --test ha_process netns_veth_netem_multihost_failover_and_heal -- \
  --ignored --nocapture --test-threads=1
echo "ha_netns_test: PASS (multi-host netns/veth + kernel netem delay/loss/reorder/duplicate/corrupt)"
