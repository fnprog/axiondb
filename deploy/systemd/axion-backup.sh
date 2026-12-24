#!/bin/sh
# Scheduled encrypted incremental backup, verification, and retention pruning.
# The CLI backup/restore/verify commands require exclusive access to the data
# directory, so this script briefly stops axion.service and restarts it if it
# was active before the run.
set -eu

AXION_BIN="${AXION_BIN:-/usr/local/bin/axion}"
DATA_DIR="${AXION_DATA_DIR:-/var/lib/axion}"
REPO="${AXION_BACKUP_REPO:-/var/backups/axion}"
PREFIX="${AXION_BACKUP_PREFIX:-axion}"
KEEP="${AXION_BACKUP_KEEP:-7}"
RUN_USER="${AXION_RUN_USER:-axion}"

: "${AXION_BACKUP_KEY:?AXION_BACKUP_KEY key ring is required (active=<id>;<id>=<64-hex>)}"
: "${AXION_DATA_KEY:?AXION_DATA_KEY 64-hex data key is required (load /etc/axion/axion.env)}"

run_axion() {
    if [ "$(id -u)" -eq 0 ]; then
        runuser -u "$RUN_USER" -m -- "$AXION_BIN" "$@"
    else
        "$AXION_BIN" "$@"
    fi
}

was_active=0

restore_axion() {
    status=$?
    trap - EXIT INT TERM
    if [ "$was_active" -eq 1 ] && ! systemctl is-active --quiet axion.service; then
        systemctl start axion.service || echo "axion-backup: failed to restart axion.service" >&2
    fi
    exit "$status"
}

trap restore_axion EXIT INT TERM

if systemctl is-active --quiet axion.service; then
    was_active=1
    systemctl stop axion.service
fi

run_axion backup create \
    --data-dir "$DATA_DIR" \
    --repo "$REPO" \
    --prefix "$PREFIX" \
    --incremental \
    --data-key-env AXION_DATA_KEY \
    --key-env AXION_BACKUP_KEY

run_axion backup verify \
    --repo "$REPO" \
    --key-env AXION_BACKUP_KEY

run_axion backup prune \
    --repo "$REPO" \
    --keep "$KEEP" \
    --key-env AXION_BACKUP_KEY
