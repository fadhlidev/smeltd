#!/usr/bin/env bash
# Self-test of ratio.sh on hand-made hyperfine results: share above, at and
# below the limit, the copy baseline never failing, missing results, custom
# limit, usage error. Run by `make check`.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT

# result NAME MEDIAN: writes one hyperfine-2 style result file.
result() {
  jq -n --arg name "$1" --argjson m "$2" '{
    name: $name, records: 1000,
    results: [{ command: "cmd", summary: { time_wall_clock: { median: $m, stddev: 0.01 } } }] }' \
    > "$dir/$1.json"
}

fail() { echo "ratio_test: $*" >&2; exit 1; }

# check WANT_EXIT: runs ratio.sh, keeps its output in $out.
check() {
  set +e
  out=$("$here/ratio.sh" "$dir" 2>&1)
  code=$?
  set -e
  [ $code -eq "$1" ] || fail "want exit $1, got $code: $out"
}

out=$("$here/ratio.sh" "$dir") || fail "no pipeline result must pass"
grep -q 'no result' <<<"$out" || fail "missing pipeline must be reported: $out"

result csv_filter_csv 0.400
check 0
grep -Eq '^csv_baseline_typed .* missing$' <<<"$out" || fail "missing baseline: $out"

result csv_baseline_typed 0.400; result csv_baseline_copy 0.100
check 0
grep -Eq '^csv_baseline_typed +400\.00ms +400\.00ms +100\.0% +ok$' <<<"$out" || fail "equal speed: $out"
grep -Eq '^csv_baseline_copy +100\.00ms +400\.00ms +25\.0% +info$' <<<"$out" || fail "copy is info only: $out"

result csv_baseline_typed 0.320
check 0
grep -Eq '^csv_baseline_typed .* 80\.0% +ok$' <<<"$out" || fail "exactly 80% passes: $out"

result csv_baseline_typed 0.300
check 1
grep -Eq '^csv_baseline_typed .* 75\.0% +BELOW$' <<<"$out" || fail "75% must be BELOW: $out"
grep -q 'below 80%' <<<"$out" || fail "failure must say why: $out"

E2E_MIN_SHARE=70 "$here/ratio.sh" "$dir" >/dev/null || fail "70% limit must pass 75%"

set +e
"$here/ratio.sh" "$dir/nope" 2>/dev/null
[ $? -eq 2 ] || fail "missing folder must be a usage error"
set -e
echo "ratio_test: ok"
