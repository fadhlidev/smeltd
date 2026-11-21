#!/usr/bin/env bash
# Self-test of `budget.sh --check` on hand-made measurements: all under,
# one over, exactly at the limit, a missing measurement, custom limits.
# Run by `make check`.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT

fail() { echo "budget_test: $*" >&2; exit 1; }

# measured FILE START READY IDLE GROWTH: writes one measurement file.
measured() { printf 'start_ms %s\nready_ms %s\nidle_mb %s\ngrowth_pct %s\n' "$2" "$3" "$4" "$5" > "$dir/$1"; }

measured ok 8.3 17 12.1 2.0
out=$("$here/budget.sh" --check "$dir/ok") || fail "all under, but exit $?: $out"
grep -q OVER <<<"$out" && fail "nothing is over: $out"

measured slow 25 17 12 2
out=$("$here/budget.sh" --check "$dir/slow") && fail "start 25 ms must fail: $out"
grep -Eq '^start_ms .*OVER$' <<<"$out" || fail "start_ms must be marked: $out"

measured edge 8 100 12 2
"$here/budget.sh" --check "$dir/edge" >/dev/null && fail "ready at the limit must fail"

printf 'start_ms 8\nready_ms 17\nidle_mb 12\n' > "$dir/short"
out=$("$here/budget.sh" --check "$dir/short") && fail "missing growth must fail: $out"
grep -Eq '^growth_pct .*MISSING$' <<<"$out" || fail "growth_pct must be marked missing: $out"

measured fat 8 17 40 2
BUDGET_IDLE_MB=50 "$here/budget.sh" --check "$dir/fat" >/dev/null || fail "BUDGET_IDLE_MB=50 must pass 40 MB"

"$here/budget.sh" --check "$dir/none" >/dev/null 2>&1 && fail "no file must fail"

echo "budget_test: ok"
