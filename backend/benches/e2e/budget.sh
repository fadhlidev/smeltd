#!/usr/bin/env bash
# Resource budgets of the release binary (backend/AGENTS.md → Performance):
#   start_ms   `smeltd --version` cold start, median          < BUDGET_START_MS (20)
#   ready_ms   `smeltd serve` until /healthz answers, median  < BUDGET_READY_MS (100)
#   idle_mb    RSS of an idle server                          < BUDGET_IDLE_MB  (30)
#   growth_pct peak RSS of CSV → filter → CSV on BUDGET_BIG_ROWS records over
#              the same pipeline on BUDGET_ROWS records: memory must not grow
#              with the input                                 < BUDGET_GROWTH_PCT (25)
#
# Usage (from backend/):  benches/e2e/budget.sh            measure and check
#                         benches/e2e/budget.sh --check F  check measurements in F
#   SMELTD_BIN       binary to measure     (default target/release/smeltd)
#   BENCH_TMPDIR     folder for data files (default /tmp)
#   BUDGET_ROWS      small input           (default 1000000, ~23 MB)
#   BUDGET_BIG_ROWS  big input             (default 10000000, ~240 MB;
#                                           400000000 writes ~10 GB)
#   BUDGET_PORT      port for the server   (default 18099)
# Measurements are `name value` lines; exits 1 when one is over its budget.
set -euo pipefail

# check FILE: compares each `name value` line of FILE with its budget, prints
# a table, and exits 1 when any value is at or over its limit.
check() {
  awk -v start="${BUDGET_START_MS:-20}" -v ready="${BUDGET_READY_MS:-100}" \
      -v idle="${BUDGET_IDLE_MB:-30}" -v growth="${BUDGET_GROWTH_PCT:-25}" '
    BEGIN { limit["start_ms"] = start; limit["ready_ms"] = ready
            limit["idle_mb"] = idle; limit["growth_pct"] = growth
            printf "%-12s %10s %10s\n", "BUDGET", "VALUE", "LIMIT" }
    NF == 2 && ($1 in limit) {
      seen[$1] = 1
      over = ($2 + 0 >= limit[$1] + 0)
      printf "%-12s %10.1f %10s%s\n", $1, $2, limit[$1], over ? "  OVER" : ""
      if (over) bad = 1
    }
    END { for (k in limit) if (!(k in seen)) { printf "%-12s %10s %10s  MISSING\n", k, "-", limit[k]; bad = 1 }
          exit bad }' "$1"
}

if [ "${1:-}" = "--check" ]; then
  [ -f "${2:-}" ] || { echo "usage: $0 --check FILE" >&2; exit 2; }
  check "$2"
  exit
fi

here=$(cd "$(dirname "$0")" && pwd)
backend=$(cd "$here/../.." && pwd)
bin=$(realpath "${SMELTD_BIN:-$backend/target/release/smeltd}")
work="${BENCH_TMPDIR:-/tmp}/smeltd-budget-$$"
port="${BUDGET_PORT:-18099}"
for tool in hyperfine jq curl; do
  command -v "$tool" >/dev/null || { echo "$tool not found" >&2; exit 2; }
done
[ -x "$bin" ] || { echo "no binary at $bin (cargo build --release -p smeltd)" >&2; exit 2; }
mkdir -p "$work"
server=""
trap '[ -n "$server" ] && kill "$server" 2>/dev/null; rm -rf "$work"' EXIT
out="$work/measured"

# hyper JSON: median wall clock (ms) and peak RSS (bytes) of one hyperfine result.
median_ms() { jq '.results[0].summary.time_wall_clock.median * 1000' "$1"; }
peak_bytes() { jq '.results[0].summary.memory_peak_resident.max' "$1"; }

hyperfine -N --style none --warmup 3 --runs 30 --export-json "$work/start.json" "$bin --version" >/dev/null
echo "start_ms $(median_ms "$work/start.json")" >> "$out"

# Server: start, poll /healthz, record the time to the first answer.
ready=()
for _ in 1 2 3 4 5; do
  t0=$(date +%s%N)
  "$bin" --log-level error serve --bind "127.0.0.1:$port" &
  server=$!
  until curl -sf "http://127.0.0.1:$port/healthz" >/dev/null; do sleep 0.002; done
  ready+=($(( ($(date +%s%N) - t0) / 1000 )))
  sleep 1
  idle_kb=$(awk '/^VmRSS/ { print $2 }' "/proc/$server/status")
  kill "$server"; wait "$server" 2>/dev/null || true
  server=""
done
median_us=$(printf '%s\n' "${ready[@]}" | sort -n | sed -n 3p)
echo "ready_ms $(awk -v us="$median_us" 'BEGIN { print us / 1000 }')" >> "$out"
echo "idle_mb $(awk -v kb="$idle_kb" 'BEGIN { print kb / 1024 }')" >> "$out"

# Memory against input size: same pipeline, small and big input.
run=("$bin" --log-level error run)
for size in small big; do
  rows=$([ $size = small ] && echo "${BUDGET_ROWS:-1000000}" || echo "${BUDGET_BIG_ROWS:-10000000}")
  "${run[@]}" "$here/make_csv.pipeline.yaml" -p "ROWS=$rows" -p "OUT=$work/in.csv" >/dev/null
  hyperfine -N --style none --runs 1 --export-json "$work/$size.json" \
    "$(printf '%q ' "${run[@]}" "$here/csv_filter_csv.pipeline.yaml" -p "IN=$work/in.csv" -p "OUT=$work/out.csv")" >/dev/null
  rm -f "$work/in.csv" "$work/out.csv"
done
echo "growth_pct $(awk -v s="$(peak_bytes "$work/small.json")" -v b="$(peak_bytes "$work/big.json")" \
  'BEGIN { print (b - s) * 100 / s }')" >> "$out"

check "$out"
