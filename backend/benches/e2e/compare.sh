#!/usr/bin/env bash
# Reads hyperfine results written by `run.sh`.
#
#   compare.sh --show DIR        table of one result folder
#   compare.sh BASE HEAD         table of HEAD against BASE; exits 1 when a
#                                bench is slower than E2E_MAX_SLOWDOWN percent
#                                (default 5) beyond the noise of both runs
#
# A bench counts as slower only when its median grew by more than the limit
# AND by more than the two runs' standard deviations together, so one noisy
# run doesn't fail the check. Benches missing on one side are listed, not
# compared.
set -euo pipefail

max="${E2E_MAX_SLOWDOWN:-5}"

# One line per bench: name, median seconds, stddev seconds, peak RSS bytes, records.
summary() {
  local f
  for f in "$1"/*.json; do
    [ -e "$f" ] || continue
    # hyperfine 2 keeps per-metric stats under `summary`; 1.x has them flat.
    jq -r '.results[0] as $r
           | [(.name // $r.command),
              ($r.summary.time_wall_clock.median // $r.median),
              ($r.summary.time_wall_clock.stddev // $r.stddev // 0),
              ($r.summary.memory_peak_resident.max // (($r.memory_usage_byte // [0]) | max)),
              (.records // 0)] | @tsv' "$f"
  done | sort
}

if [ "${1:-}" = "--show" ]; then
  [ -d "${2:-}" ] || { echo "usage: $0 --show DIR" >&2; exit 2; }
  summary "$2" | awk -F'\t' '
    BEGIN { printf "%-20s %12s %10s %14s\n", "BENCH", "MEDIAN", "PEAK RSS", "RECORDS/S" }
    { rate = ($5 > 0) ? sprintf("%.0f", $5 / $2) : "-"
      printf "%-20s %10.2fms %8.1fMB %14s\n", $1, $2 * 1000, $4 / 1048576, rate }'
  exit 0
fi

[ -d "${1:-}" ] && [ -d "${2:-}" ] || { echo "usage: $0 BASE HEAD | --show DIR" >&2; exit 2; }

join -t $'\t' -a 1 -a 2 -e NA -o 0,1.2,1.3,2.2,2.3 <(summary "$1") <(summary "$2") | awk -F'\t' -v max="$max" '
  BEGIN { printf "%-20s %12s %12s %9s  %s\n", "BENCH", "BASE", "HEAD", "CHANGE", "VERDICT"; bad = 0 }
  $2 == "NA" { printf "%-20s %12s %10.2fms %9s  new\n", $1, "-", $4 * 1000, "-"; next }
  $4 == "NA" { printf "%-20s %10.2fms %12s %9s  missing\n", $1, $2 * 1000, "-", "-"; next }
  { change = ($4 - $2) / $2 * 100
    slower = change > max && ($4 - $2) > ($3 + $5)
    faster = change < -max && ($2 - $4) > ($3 + $5)
    verdict = slower ? "REGRESSED" : (faster ? "improved" : "same")
    if (slower) bad = 1
    printf "%-20s %10.2fms %10.2fms %+8.1f%%  %s\n", $1, $2 * 1000, $4 * 1000, change, verdict }
  END { exit bad }'
