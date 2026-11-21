#!/usr/bin/env bash
# The CSV → filter → CSV pipeline against the hand-written `csv` crate
# baseline (`crates/smeltd-engine/examples/csv_baseline.rs`), from one
# `run.sh` result folder:
#
#   ratio.sh DIR
#
# Speed share = baseline median / pipeline median, in percent (100 = as
# fast as the hand-written program). Two baselines:
#   csv_baseline_typed  same work as the pipeline (parse, filter, write the
#                       parsed values); exits 1 when the share is below
#                       E2E_MIN_SHARE percent (default 80)
#   csv_baseline_copy   writes the original bytes back; shown, not checked
# Missing results are reported and skipped, never failed.
set -euo pipefail
export LC_ALL=C

min="${E2E_MIN_SHARE:-80}"
dir="${1:-}"
[ -d "$dir" ] || { echo "usage: $0 DIR" >&2; exit 2; }

# median NAME: median wall clock of NAME in seconds, empty when missing.
median() {
  local f="$dir/$1.json"
  [ -e "$f" ] || return 0
  jq -r '.results[0] | (.summary.time_wall_clock.median // .median)' "$f"
}

pipeline=$(median csv_filter_csv)
if [ -z "$pipeline" ]; then
  echo "csv_filter_csv: no result, share not checked"
  exit 0
fi

status=0
printf '%-20s %12s %12s %8s  %s\n' BASELINE BASELINE PIPELINE SHARE VERDICT
for name in csv_baseline_typed csv_baseline_copy; do
  base=$(median "$name")
  checked=0
  [ "$name" = csv_baseline_typed ] && checked=1
  # awk does the number formatting so the locale can't swap the decimal point.
  line=$(awk -v n="$name" -v b="${base:-NA}" -v p="$pipeline" -v min="$min" -v checked="$checked" '
    BEGIN {
      if (b == "NA") { printf "%-20s %12s %10.2fms %8s  %s\n", n, "-", p * 1000, "-", "missing"; exit }
      s = b / p * 100
      v = !checked ? "info" : (s + 1e-9 < min ? "BELOW" : "ok")
      printf "%-20s %10.2fms %10.2fms %7.1f%%  %s\n", n, b * 1000, p * 1000, s, v
    }')
  echo "$line"
  [[ $line == *BELOW ]] && status=1
done
[ $status -eq 0 ] || echo "csv_filter_csv is below ${min}% of the typed csv baseline" >&2
exit $status
