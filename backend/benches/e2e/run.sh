#!/usr/bin/env bash
# End-to-end benchmarks: the release binary on real pipelines, timed with
# hyperfine (wall clock + peak memory). One JSON file per bench lands in
# $E2E_OUT; `compare.sh` checks two such folders against each other.
#
# Usage (from backend/):  benches/e2e/run.sh
#   SMELTD_BIN    binary to time            (default target/release/smeltd)
#   BENCH_TMPDIR  folder for data files     (default /tmp; keep it on the same disk between runs)
#   E2E_ROWS      records per pipeline run  (default 1000000)
#   E2E_RUNS      timed runs per bench      (default 10)
#   E2E_OUT       result folder             (default target/e2e)
#   E2E_FILTER    only benches whose name matches this regex
#   CSV_BASELINE  hand-written csv crate program timed next to csv_filter_csv
#                 (default target/release/examples/csv_baseline; skipped when
#                 missing). `ratio.sh` turns both into a speed share.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
backend=$(cd "$here/../.." && pwd)
bin=$(realpath "${SMELTD_BIN:-$backend/target/release/smeltd}")
work="${BENCH_TMPDIR:-/tmp}/smeltd-e2e-$$"
rows="${E2E_ROWS:-1000000}"
runs="${E2E_RUNS:-10}"
out="${E2E_OUT:-$backend/target/e2e}"
filter="${E2E_FILTER:-.}"
baseline="${CSV_BASELINE:-$backend/target/release/examples/csv_baseline}"

command -v hyperfine >/dev/null || { echo "hyperfine not found (cargo install hyperfine --locked)" >&2; exit 2; }
[ -x "$bin" ] || { echo "no binary at $bin (cargo build --release -p smeltd)" >&2; exit 2; }
mkdir -p "$work" "$out"
trap 'rm -rf "$work"' EXIT

run=("$bin" --log-level error run)

# bench NAME RECORDS COMMAND...: times COMMAND, writes $out/NAME.json and
# records how many records one run moves (0 = not a throughput bench).
bench() {
  local name=$1 records=$2
  shift 2
  [[ $name =~ $filter ]] || return 0
  hyperfine -N --style basic --warmup 2 --runs "$runs" -n "$name" \
    --export-json "$out/$name.json" "$(printf '%q ' "$@")"
  # hyperfine 2 keeps only the command line; store the short name too.
  jq --arg name "$name" --argjson n "$records" '.name = $name | .records = $n' "$out/$name.json" > "$out/$name.json.tmp"
  mv "$out/$name.json.tmp" "$out/$name.json"
}

"${run[@]}" "$here/make_csv.pipeline.yaml" -p "ROWS=$rows" -p "OUT=$work/input.csv" >/dev/null

bench startup 0 "$bin" --version
bench validate 0 "$bin" validate "$backend/examples/hello.pipeline.yaml"
bench passthrough "$rows" "${run[@]}" "$here/passthrough.pipeline.yaml" -p "ROWS=$rows"
bench csv_filter_csv "$rows" "${run[@]}" "$here/csv_filter_csv.pipeline.yaml" \
  -p "IN=$work/input.csv" -p "OUT=$work/output.csv"
if [ -x "$baseline" ]; then
  bench csv_baseline_typed "$rows" "$baseline" typed "$work/input.csv" "$work/baseline.csv"
  # Same work, so the same bytes: a different file means an unfair baseline.
  if [ -e "$work/output.csv" ] && ! cmp -s "$work/output.csv" "$work/baseline.csv"; then
    echo "csv_baseline typed output differs from csv_filter_csv" >&2
    exit 1
  fi
  bench csv_baseline_copy "$rows" "$baseline" copy "$work/input.csv" "$work/baseline.csv"
else
  echo "no csv baseline at $baseline (cargo build --release -p smeltd-engine --example csv_baseline)" >&2
fi

"$here/compare.sh" --show "$out"
"$here/ratio.sh" "$out"
