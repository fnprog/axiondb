#!/usr/bin/env bash
# Reproducible in-process AxionDB vs system SQLite benchmark matrix.
# Reports are generated artifacts: default output is outside the repo.
#
# Optional env:
#   BENCH_MATRIX_OUT       output dir (default: /tmp/opencode/bench-matrix)
#   BENCH_MATRIX_CASES     "rows:repeat:batch ..." (default: 1000:500:100 10000:100:100)
#   BENCH_MATRIX_SEED      seed (default: 42)
#   BENCH_MATRIX_LOADTEST  1 to also run a short embedded axion-loadtest smoke
#   CARGO_TARGET_DIR       cargo target dir (honored by cargo)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

OUT_DIR="${BENCH_MATRIX_OUT:-/tmp/opencode/bench-matrix}"
CASES="${BENCH_MATRIX_CASES:-1000:500:100 10000:100:100}"
SEED="${BENCH_MATRIX_SEED:-42}"
TARGET_DIR="${CARGO_TARGET_DIR:-$ROOT/target}"
BIN="$TARGET_DIR/release/axion-sql-bench"

mkdir -p "$OUT_DIR"

cargo build --release -p axion-sql-bench
"$BIN" --self-check
python3 scripts/bench_compare.py --self-check

for spec in $CASES; do
  IFS=: read -r rows repeat batch <<<"$spec"
  name="rows${rows}_repeat${repeat}_seed${SEED}_batch${batch}"
  echo "== $name =="
  "$BIN" \
    --rows "$rows" --repeat "$repeat" --seed "$SEED" --batch-size "$batch" \
    --engine both --sqlite-mode both \
    --json-out "$OUT_DIR/$name.json" \
    --markdown-out "$OUT_DIR/$name.md"
done

if [[ "${BENCH_MATRIX_LOADTEST:-0}" == "1" ]]; then
  # Short embedded PGWire loadtest smoke (see docs/benchmarks-and-status.md section 5).
  cargo run --release -p axion-loadtest -- \
    --clients 2 --ops-per-client 50 --workload mixed --read-pct 50 \
    --rows-prewarm 100 --seed "$SEED" \
    --report-json "$OUT_DIR/loadtest-smoke.json"
fi

echo "reports written to $OUT_DIR"
