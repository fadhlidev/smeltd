#!/usr/bin/env bash
# Benchmarks the working tree against another commit (default `main`) on this
# machine, back to back, and fails when anything got more than 5% slower:
#   1. criterion benches (`nodes`, `engine` by default): BASE saves a
#      baseline, HEAD compares against it (`--noise-threshold 0.05`).
#   2. end-to-end benches (`benches/e2e/run.sh`) on both release binaries,
#      checked by `benches/e2e/compare.sh`.
# Both sides run in one go on the same machine, so the numbers are
# comparable; a baseline saved on another day or machine is not.
#
# Usage (from backend/):  benches/against.sh [BASE]
#   CRITERION_BENCHES  bench targets to compare   (default "nodes engine")
#   BENCH_ARGS         criterion name filter      (default: all)
#   BENCH_TMPDIR       data folder for file benches (default /tmp)
#   E2E_*              see benches/e2e/run.sh
set -euo pipefail

base="${1:-main}"
backend=$(cd "$(dirname "$0")/.." && pwd)
repo=$(cd "$backend/.." && pwd)
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$backend/target}"
export TMPDIR="${BENCH_TMPDIR:-/tmp}"
benches=()
for b in ${CRITERION_BENCHES:-nodes engine}; do benches+=(--bench "$b"); done
filter=()
[ -n "${BENCH_ARGS:-}" ] && filter=("$BENCH_ARGS")
results="$CARGO_TARGET_DIR/against"
worktree=$(mktemp -d "$TMPDIR/smeltd-base-XXXXXX")

cleanup() { git -C "$repo" worktree remove --force "$worktree" 2>/dev/null || rm -rf "$worktree"; }
trap cleanup EXIT
rm -rf "$results" && mkdir -p "$results"
git -C "$repo" worktree add --detach "$worktree" "$base" >/dev/null
echo "== base: $base ($(git -C "$worktree" rev-parse --short HEAD)), head: working tree"

# Bench targets that don't exist yet on the base side are skipped there.
base_benches=()
for b in ${CRITERION_BENCHES:-nodes engine}; do
  [ -f "$worktree/backend/crates/smeltd-engine/benches/$b.rs" ] && base_benches+=(--bench "$b")
done

echo "== criterion: base"
if [ ${#base_benches[@]} -gt 0 ]; then
  (cd "$worktree/backend" && cargo bench -p smeltd-engine "${base_benches[@]}" -- \
    --noise-threshold 0.05 --save-baseline against "${filter[@]}") > "$results/criterion-base.log" 2>&1
fi
cargo build -q --release --locked -p smeltd --manifest-path "$worktree/backend/Cargo.toml"
cp "$CARGO_TARGET_DIR/release/smeltd" "$results/smeltd-base"

echo "== criterion: head"
(cd "$backend" && cargo bench -p smeltd-engine "${benches[@]}" -- \
  --noise-threshold 0.05 --baseline-lenient against "${filter[@]}") > "$results/criterion-head.log" 2>&1
cargo build -q --release --locked -p smeltd --manifest-path "$backend/Cargo.toml"
# One csv baseline for both sides, so the share is measured against the same program.
cargo build -q --release --locked -p smeltd-engine --example csv_baseline --manifest-path "$backend/Cargo.toml"
export CSV_BASELINE="$CARGO_TARGET_DIR/release/examples/csv_baseline"

echo "== end-to-end"
SMELTD_BIN="$results/smeltd-base" E2E_OUT="$results/e2e-base" "$backend/benches/e2e/run.sh" > "$results/e2e-base.log" 2>&1
SMELTD_BIN="$CARGO_TARGET_DIR/release/smeltd" E2E_OUT="$results/e2e-head" "$backend/benches/e2e/run.sh" > "$results/e2e-head.log" 2>&1

status=0
echo "== criterion changes (head vs base)"
grep -E '^[a-z_]+/[a-z_0-9x]+|change:|regressed|improved' "$results/criterion-head.log" || true
if grep -q 'regressed' "$results/criterion-head.log"; then
  echo "criterion: slower than $base by more than 5%" >&2
  status=1
fi
echo "== end-to-end (head vs base)"
"$backend/benches/e2e/compare.sh" "$results/e2e-base" "$results/e2e-head" || status=1
echo "== csv_filter_csv against the hand-written csv baseline (head)"
"$backend/benches/e2e/ratio.sh" "$results/e2e-head" || status=1
exit $status
