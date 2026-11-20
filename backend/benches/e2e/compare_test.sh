#!/usr/bin/env bash
# Self-test of compare.sh on hand-made hyperfine results: same, faster,
# slower within noise, slower beyond the limit, new and missing benches.
# Run by `make check`.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
mkdir -p "$dir/base" "$dir/head"

# result SIDE NAME MEDIAN STDDEV: writes one hyperfine-2 style result file.
result() {
  jq -n --arg name "$2" --argjson m "$3" --argjson s "$4" '{
    name: $name, records: 1000,
    results: [{ command: "cmd", summary: {
      time_wall_clock: { median: $m, stddev: $s },
      memory_peak_resident: { max: 1048576 } } }] }' > "$dir/$1/$2.json"
}

fail() { echo "compare_test: $*" >&2; exit 1; }

result base same 1.00 0.01;   result head same 1.02 0.01
result base faster 1.00 0.01; result head faster 0.50 0.01
result base noisy 1.00 0.20;  result head noisy 1.10 0.20
result base gone 1.00 0.01
result head fresh 1.00 0.01

out=$("$here/compare.sh" "$dir/base" "$dir/head") || fail "no regression, but exit $?"
grep -Eq '^same .* same$' <<<"$out" || fail "2% slower must be same: $out"
grep -Eq '^faster .* improved$' <<<"$out" || fail "half the time must be improved: $out"
grep -Eq '^noisy .* same$' <<<"$out" || fail "10% within noise must be same: $out"
grep -Eq '^gone .* missing$' <<<"$out" || fail "bench only in base must be missing: $out"
grep -Eq '^fresh .* new$' <<<"$out" || fail "bench only in head must be new: $out"

result base slow 1.00 0.01; result head slow 1.10 0.01
set +e
out=$("$here/compare.sh" "$dir/base" "$dir/head")
code=$?
set -e
[ $code -eq 1 ] || fail "10% slower must exit 1, got $code"
grep -Eq '^slow .* \+10\.0% +REGRESSED$' <<<"$out" || fail "slow must be REGRESSED: $out"

# hyperfine 1.x layout (stats flat on the result) reads the same.
jq -n '{ name: "old", results: [{ command: "cmd", median: 2.0, stddev: 0.01,
  memory_usage_byte: [1048576, 2097152] }] }' > "$dir/head/old.json"
grep -Eq '^old +2000\.00ms +2\.0MB +-$' <<<"$("$here/compare.sh" --show "$dir/head")" \
  || fail "hyperfine 1.x result not read"
rm "$dir/head/old.json"

E2E_MAX_SLOWDOWN=20 "$here/compare.sh" "$dir/base" "$dir/head" >/dev/null || fail "20% limit must pass a 10% slowdown"

show=$("$here/compare.sh" --show "$dir/head")
grep -Eq '^slow +1100\.00ms +1\.0MB +909$' <<<"$show" || fail "--show line: $show"

set +e
"$here/compare.sh" "$dir/base" 2>/dev/null
[ $? -eq 2 ] || fail "one folder must be a usage error"
set -e
echo "compare_test: ok"
