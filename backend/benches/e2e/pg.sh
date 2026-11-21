#!/usr/bin/env bash
# CSV → filter → PostgreSQL end to end: the release binary reads a generated
# CSV file, keeps records with qty above 4 and copies them into a table of a
# throwaway PostgreSQL container. Next to it, `psql_copy` loads the records
# the filter keeps, already in a CSV file, with psql's own `\copy` over the
# same TCP path: the floor of what loading them into this server costs.
#
# Usage (from backend/):  benches/e2e/pg.sh
#   SMELTD_BIN    binary to time            (default target/release/smeltd)
#   BENCH_TMPDIR  folder for data files     (default /tmp)
#   PG_ROWS       records in the CSV file   (default 10000000)
#   PG_RUNS       timed runs per bench      (default 3)
#   PG_OUT        result folder             (default target/e2e-pg)
#   PG_IMAGE      server image              (default docker.io/library/postgres:17-alpine)
#   ENGINE        container engine          (default podman, else docker)
# Results are hyperfine JSON files like run.sh's (`compare.sh --show` reads
# them); RECORDS/S counts records read for the pipeline, loaded for psql. Exits 1 when the table ends up with a different record count than
# the filter keeps, so a fast but lossy run never counts.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
backend=$(cd "$here/../.." && pwd)
bin=$(realpath "${SMELTD_BIN:-$backend/target/release/smeltd}")
rows="${PG_ROWS:-10000000}"
runs="${PG_RUNS:-3}"
out="${PG_OUT:-$backend/target/e2e-pg}"
image="${PG_IMAGE:-docker.io/library/postgres:17-alpine}"
engine="${ENGINE:-$(command -v podman >/dev/null && echo podman || echo docker)}"
work="${BENCH_TMPDIR:-/tmp}/smeltd-e2e-pg-$$"
name="smeltd-bench-pg-$$"

command -v hyperfine >/dev/null || { echo "hyperfine not found (cargo install hyperfine --locked)" >&2; exit 2; }
command -v "$engine" >/dev/null || { echo "no container engine ($engine)" >&2; exit 2; }
[ -x "$bin" ] || { echo "no binary at $bin (cargo build --release -p smeltd)" >&2; exit 2; }
mkdir -p "$work" "$out"
trap '"$engine" rm -f "$name" >/dev/null 2>&1 || true; rm -rf "$work"' EXIT

# A fresh random password per run; it only lives in this shell's environment.
password=$(od -An -tx1 -N16 /dev/urandom | tr -d ' \n')
export SMELTD_SECRET_BENCH_PG="$password"

"$engine" run -d --rm --name "$name" -p 127.0.0.1::5432 \
  -e POSTGRES_USER=bench -e POSTGRES_DB=bench -e POSTGRES_PASSWORD="$password" \
  "$image" -c fsync=off -c synchronous_commit=off -c full_page_writes=off >/dev/null
port=$("$engine" port "$name" 5432/tcp | head -1 | sed 's/.*://')

# sql TEXT: runs TEXT in the container's psql, unaligned output only.
sql() { "$engine" exec -i "$name" psql -q -At -U bench -d bench -v ON_ERROR_STOP=1 -c "$1"; }

for _ in $(seq 60); do
  sql 'SELECT 1' >/dev/null 2>&1 && break
  sleep 0.5
done
sql 'CREATE TABLE orders (name text, price double precision, id bigint, qty bigint)'

"$bin" --log-level error run "$here/make_csv.pipeline.yaml" -p "ROWS=$rows" -p "OUT=$work/input.csv" >/dev/null
# The make_csv qty is id % 9: ids 1..rows, kept when the remainder is above 4.
kept=$(awk -v n="$rows" 'BEGIN { k = int(n / 9) * 4; r = n % 9; if (r > 4) k += r - 4; print k }')

# bench NAME RECORDS COMMAND...: like run.sh's, plus `name` and `records`.
bench() {
  local bname=$1 records=$2
  shift 2
  hyperfine -N --style basic --warmup 1 --runs "$runs" -n "$bname" \
    --export-json "$out/$bname.json" "$(printf '%q ' "$@")"
  jq --arg name "$bname" --argjson n "$records" '.name = $name | .records = $n' "$out/$bname.json" > "$out/$bname.json.tmp"
  mv "$out/$bname.json.tmp" "$out/$bname.json"
}

bench csv_filter_pg "$rows" "$bin" --log-level error run --project "$here/pg" \
  "$here/pg/csv_filter_pg.pipeline.yaml" \
  -p "IN=$work/input.csv" -p PG_HOST=127.0.0.1 -p "PG_PORT=$port"
got=$(sql 'SELECT count(*) FROM orders')
if [ "$got" != "$kept" ]; then
  echo "orders holds $got records, the filter keeps $kept" >&2
  exit 1
fi
wrong=$(sql 'SELECT count(*) FROM orders WHERE qty <= 4 OR price <> 2.5 OR name <> '"'alpha beta'")
[ "$wrong" = 0 ] || { echo "orders holds $wrong records the filter drops or with changed values" >&2; exit 1; }

# Floor: the records the filter keeps, already in a file, loaded by psql's
# own COPY over the same TCP path. Needs psql on this machine.
if command -v psql >/dev/null; then
  "$bin" --log-level error run "$here/csv_filter_csv.pipeline.yaml" \
    -p "IN=$work/input.csv" -p "OUT=$work/kept.csv" >/dev/null
  cat > "$work/copy.sh" <<EOF
#!/usr/bin/env bash
set -euo pipefail
PGPASSWORD="\$SMELTD_SECRET_BENCH_PG" psql -q -h 127.0.0.1 -p "$port" -U bench -d bench -v ON_ERROR_STOP=1 \\
  -c 'TRUNCATE orders' -c "\\\\copy orders FROM '$work/kept.csv' (FORMAT csv, HEADER true)"
EOF
  chmod +x "$work/copy.sh"
  bench psql_copy "$kept" "$work/copy.sh"
  got=$(sql 'SELECT count(*) FROM orders')
  [ "$got" = "$kept" ] || { echo "psql copy loaded $got records, want $kept" >&2; exit 1; }
else
  echo "no psql: psql_copy floor skipped" >&2
fi

"$here/compare.sh" --show "$out"
