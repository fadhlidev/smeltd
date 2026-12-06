//! Throughput of the database nodes against a real PostgreSQL server in a
//! container, kept apart from `nodes` so that bench needs no container.
//!
//! Needs a container engine (`DOCKER_HOST`; `make bench` sets it for
//! Podman). The container is reused across runs, like the tests' one.

use std::hint::black_box;
use std::sync::Arc;

use arrow_array::{ArrayRef, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};

use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use serde_json::{Value, json};
use smeltd_engine::Registry;
use smeltd_engine::pipeline::{BATCH_ROWS, Node, run_detached};
use smeltd_engine::registry::ConfigMap;
use sqlx::postgres::{PgConnectOptions, PgConnection};
use sqlx::{AssertSqlSafe, ConnectOptions as _};
use testcontainers::ReuseDirective;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::SyncRunner as _;
use testcontainers_modules::testcontainers::{Container, ImageExt as _};
use tokio::runtime::Runtime;

/// Batches per run, as in the `nodes` bench.
const BATCHES: usize = 8;
/// Throwaway login of the bench server.
const USER: &str = "smeltd";
/// Password of [`USER`]; a test value, never a real one.
const PASSWORD: &str = "test-only-password";
/// Database of the bench server.
const DATABASE: &str = "smeltd";

/// Starts (or finds) the PostgreSQL container; returns it with its host
/// and port.
fn server() -> (Container<Postgres>, String, u16) {
    let c = Postgres::default()
        .with_user(USER)
        .with_password(PASSWORD)
        .with_db_name(DATABASE)
        .with_name("docker.io/library/postgres")
        .with_tag("17-alpine")
        .with_container_name("smeltd-test-postgres")
        .with_reuse(ReuseDirective::Always)
        .start()
        .expect("start the PostgreSQL container (is DOCKER_HOST set?)");
    let host = c.get_host().expect("host").to_string();
    let port = c.get_host_port_ipv4(5432).expect("port");
    (c, host, port)
}

/// Fills `bench_rows` with `rows` records (id, name, amount, day).
fn seed(rt: &Runtime, host: &str, port: u16, rows: usize) {
    rt.block_on(async {
        let mut conn: PgConnection = PgConnectOptions::new_without_pgpass()
            .host(host)
            .port(port)
            .username(USER)
            .password(PASSWORD)
            .database(DATABASE)
            .connect()
            .await
            .expect("connect");
        let sql = format!(
            "DROP TABLE IF EXISTS bench_rows;
             CREATE TABLE bench_rows AS
               SELECT g::int8 AS id, 'name-' || g AS name, g * 0.5::float8 AS amount,
                      DATE '2024-01-01' + (g % 365) AS day
               FROM generate_series(1, {rows}) g;"
        );
        sqlx::raw_sql(AssertSqlSafe(sql))
            .execute(&mut conn)
            .await
            .expect("seed");
    });
}

/// Builds a built-in node from a JSON config.
fn build(ty: &str, config: &Value) -> Box<dyn Node> {
    let config: ConfigMap = serde_json::from_value(config.clone()).expect("object config");
    Registry::builtin()
        .build_node("bench", ty, &config)
        .unwrap_or_else(|d| panic!("{ty}: {}", d.summary))
}

/// Measures `table_input` reading a four-column table; connecting is part
/// of each run, as it is of a real one.
fn bench_table_input(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let rows = BATCH_ROWS * BATCHES;
    let (_container, host, port) = server();
    seed(&rt, &host, port, rows);
    let config = json!({ "host": host, "port": port, "database": DATABASE, "user": USER,
        "password": PASSWORD, "sslmode": "disable",
        "sql": "SELECT id, name, amount, day FROM bench_rows" });
    let mut group = c.benchmark_group("source");
    group.throughput(Throughput::Elements(rows as u64));
    group.bench_function("table_input", |b| {
        b.iter_batched(
            || build("table_input", &config),
            |node| black_box(rt.block_on(run_detached(node, None, &[]))),
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

/// Records like those of `bench_rows`: id, name, amount, day.
fn records(rows: usize) -> Vec<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("amount", DataType::Float64, true),
        Field::new("day", DataType::Date32, true),
    ]));
    (0..rows.div_ceil(BATCH_ROWS))
        .map(|b| {
            let ids: Vec<i64> = (b * BATCH_ROWS..((b + 1) * BATCH_ROWS).min(rows))
                .map(|i| i64::try_from(i).expect("row"))
                .collect();
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(StringArray::from_iter_values(
                    ids.iter().map(|i| format!("name-{i}")),
                )),
                #[allow(clippy::cast_precision_loss)] // bench ids stay far below 2^52
                Arc::new(Float64Array::from_iter_values(
                    ids.iter().map(|&i| i as f64 * 0.5),
                )),
                Arc::new(Date32Array::from_iter_values(
                    ids.iter()
                        .map(|&i| 19_723 + i32::try_from(i % 365).expect("day")),
                )),
            ];
            RecordBatch::try_new(schema.clone(), columns).expect("batch")
        })
        .collect()
}

/// Measures `table_output` writing a four-column table, emptied first;
/// connecting and committing are part of each run, as they are of a real
/// one.
fn bench_table_output(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let rows = BATCH_ROWS * BATCHES;
    let (_container, host, port) = server();
    seed(&rt, &host, port, 0);
    let input = records(rows);
    let config = json!({ "host": host, "port": port, "database": DATABASE, "user": USER,
        "password": PASSWORD, "sslmode": "disable", "table": "bench_rows", "truncate": true });
    let mut group = c.benchmark_group("sink");
    group.throughput(Throughput::Elements(rows as u64));
    group.bench_function("table_output", |b| {
        b.iter_batched(
            || (build("table_output", &config), input.clone()),
            |(node, input)| black_box(rt.block_on(run_detached(node, Some(input), &[]))),
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

/// Measures `upsert` of a four-column table keyed by `id`: after the
/// first run every record updates a row, the costly case.
fn bench_upsert(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let rows = BATCH_ROWS * BATCHES;
    let (_container, host, port) = server();
    seed(&rt, &host, port, 0);
    rt.block_on(async {
        let mut conn: PgConnection = PgConnectOptions::new_without_pgpass()
            .host(&host)
            .port(port)
            .username(USER)
            .password(PASSWORD)
            .database(DATABASE)
            .connect()
            .await
            .expect("connect");
        sqlx::raw_sql("ALTER TABLE bench_rows ADD PRIMARY KEY (id)")
            .execute(&mut conn)
            .await
            .expect("key");
    });
    let input = records(rows);
    let config = json!({ "host": host, "port": port, "database": DATABASE, "user": USER,
        "password": PASSWORD, "sslmode": "disable", "table": "bench_rows",
        "keys": [{ "name": "id" }] });
    let mut group = c.benchmark_group("sink");
    group.throughput(Throughput::Elements(rows as u64));
    group.bench_function("upsert", |b| {
        b.iter_batched(
            || (build("upsert", &config), input.clone()),
            |(node, input)| black_box(rt.block_on(run_detached(node, Some(input), &[]))),
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

/// Measures `database_lookup` of every record's `id` in a keyed table of
/// the same rows, adding two columns.
fn bench_database_lookup(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let rows = BATCH_ROWS * BATCHES;
    let (_container, host, port) = server();
    seed(&rt, &host, port, rows);
    rt.block_on(async {
        let mut conn: PgConnection = PgConnectOptions::new_without_pgpass()
            .host(&host)
            .port(port)
            .username(USER)
            .password(PASSWORD)
            .database(DATABASE)
            .connect()
            .await
            .expect("connect");
        sqlx::raw_sql("ALTER TABLE bench_rows ADD PRIMARY KEY (id)")
            .execute(&mut conn)
            .await
            .expect("key");
    });
    let input: Vec<RecordBatch> = records(rows)
        .into_iter()
        .map(|b| b.project(&[0]).expect("id"))
        .collect();
    let config = json!({ "host": host, "port": port, "database": DATABASE, "user": USER,
        "password": PASSWORD, "sslmode": "disable", "table": "bench_rows",
        "keys": [{ "name": "id" }], "values": [{ "column": "name" }, { "column": "amount" }] });
    let mut group = c.benchmark_group("lookup");
    group.throughput(Throughput::Elements(rows as u64));
    group.bench_function("database_lookup", |b| {
        b.iter_batched(
            || (build("database_lookup", &config), input.clone()),
            |(node, input)| black_box(rt.block_on(run_detached(node, Some(input), &[]))),
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

/// Fills `bench_rows` with `rows` records keyed by `id`, so `update` and
/// `delete` match every record.
fn keyed(rt: &Runtime, host: &str, port: u16, rows: usize) {
    seed(rt, host, port, rows);
    rt.block_on(async {
        let mut conn: PgConnection = PgConnectOptions::new_without_pgpass()
            .host(host)
            .port(port)
            .username(USER)
            .password(PASSWORD)
            .database(DATABASE)
            .connect()
            .await
            .expect("connect");
        sqlx::raw_sql("ALTER TABLE bench_rows ADD PRIMARY KEY (id)")
            .execute(&mut conn)
            .await
            .expect("key");
    });
}

/// Measures `update` of every row of a keyed table by `id` (the rows stay,
/// so every run updates them all; the one unmatched id is skipped) and `delete` of every row by `id` (the
/// table is filled again before each run, outside the timing).
fn bench_update_delete(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let rows = BATCH_ROWS * BATCHES;
    let (_container, host, port) = server();
    keyed(&rt, &host, port, rows);
    // Ids 0..rows against seeded 1..=rows: all but id 0 match a row.
    let input = records(rows);
    let base = json!({ "host": host, "port": port, "database": DATABASE, "user": USER,
        "password": PASSWORD, "sslmode": "disable", "table": "bench_rows",
        "keys": [{ "name": "id" }], "missing": "ignore" });
    let mut group = c.benchmark_group("sink");
    group.throughput(Throughput::Elements(rows as u64));
    group.sample_size(10);
    group.bench_function("update", |b| {
        b.iter_batched(
            || (build("update", &base), input.clone()),
            |(node, input)| black_box(rt.block_on(run_detached(node, Some(input), &[]))),
            BatchSize::SmallInput,
        );
    });
    let keys: Vec<RecordBatch> = input.iter().map(|b| b.project(&[0]).expect("id")).collect();
    group.bench_function("delete", |b| {
        b.iter_batched(
            || {
                keyed(&rt, &host, port, rows);
                (build("delete", &base), keys.clone())
            },
            |(node, keys)| black_box(rt.block_on(run_detached(node, Some(keys), &[]))),
            BatchSize::PerIteration,
        );
    });
    let sync_in: Vec<RecordBatch> = input
        .iter()
        .map(|b| {
            let flags: ArrayRef = Arc::new(StringArray::from(vec!["changed"; b.num_rows()]));
            let mut fields: Vec<_> = b.schema().fields().iter().cloned().collect();
            fields.push(Arc::new(Field::new("flag", DataType::Utf8, true)));
            let mut cols = b.columns().to_vec();
            cols.push(flags);
            RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).expect("sync batch")
        })
        .collect();
    let sync_cfg = json!({ "host": host, "port": port, "database": DATABASE, "user": USER,
        "password": PASSWORD, "sslmode": "disable", "table": "bench_rows",
        "keys": [{ "name": "id" }] });
    keyed(&rt, &host, port, rows);
    group.bench_function("synchronize_after_merge", |b| {
        b.iter_batched(
            || (build("synchronize_after_merge", &sync_cfg), sync_in.clone()),
            |(node, input)| black_box(rt.block_on(run_detached(node, Some(input), &[]))),
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

/// Measures `execute_sql_script` running one parameterised UPDATE per
/// record (one call per batch on PostgreSQL).
fn bench_execute_sql_script(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    // Keyed like a real lookup table, so each UPDATE finds its row by the
    // index rather than a scan.
    let rows = BATCH_ROWS * 2;
    let (_container, host, port) = server();
    seed(&rt, &host, port, rows);
    rt.block_on(async {
        let mut conn: PgConnection = PgConnectOptions::new_without_pgpass()
            .host(&host)
            .port(port)
            .username(USER)
            .password(PASSWORD)
            .database(DATABASE)
            .connect()
            .await
            .expect("connect");
        sqlx::raw_sql("ALTER TABLE bench_rows ADD PRIMARY KEY (id)")
            .execute(&mut conn)
            .await
            .expect("key");
    });
    let input: Vec<RecordBatch> = records(rows)
        .into_iter()
        .map(|b| b.project(&[0]).expect("id"))
        .collect();
    let config = json!({ "host": host, "port": port, "database": DATABASE, "user": USER,
        "password": PASSWORD, "sslmode": "disable", "each_record": true,
        "sql": "UPDATE bench_rows SET amount = amount WHERE id = $1",
        "params": [{ "name": "id" }] });
    let mut group = c.benchmark_group("script");
    group.throughput(Throughput::Elements(rows as u64));
    group.sample_size(10);
    group.bench_function("execute_sql_script", |b| {
        b.iter_batched(
            || (build("execute_sql_script", &config), input.clone()),
            |(node, input)| black_box(rt.block_on(run_detached(node, Some(input), &[]))),
            BatchSize::SmallInput,
        );
    });
    let join_cfg = json!({ "host": host, "port": port, "database": DATABASE, "user": USER,
        "password": PASSWORD, "sslmode": "disable",
        "sql": "SELECT name, amount FROM bench_rows WHERE id = $1",
        "params": [{ "name": "id" }], "outer": true });
    group.bench_function("database_join", |b| {
        b.iter_batched(
            || (build("database_join", &join_cfg), input.clone()),
            |(node, input)| black_box(rt.block_on(run_detached(node, Some(input), &[]))),
            BatchSize::SmallInput,
        );
    });
    let dyn_input: Vec<RecordBatch> = input
        .iter()
        .map(|b| {
            let qs: ArrayRef =
                Arc::new(StringArray::from_iter_values((0..b.num_rows()).map(|i| {
                    format!("SELECT name FROM bench_rows WHERE id = {}", i + 1)
                })));
            RecordBatch::try_from_iter([("q", qs)]).expect("dyn batch")
        })
        .collect();
    let dyn_cfg = json!({ "host": host, "port": port, "database": DATABASE, "user": USER,
        "password": PASSWORD, "sslmode": "disable", "sql_field": "q", "outer": true });
    group.bench_function("dynamic_sql_record", |b| {
        b.iter_batched(
            || (build("dynamic_sql_record", &dyn_cfg), dyn_input.clone()),
            |(node, input)| black_box(rt.block_on(run_detached(node, Some(input), &[]))),
            BatchSize::SmallInput,
        );
    });
    let row_sql_cfg = json!({ "host": host, "port": port, "database": DATABASE, "user": USER,
        "password": PASSWORD, "sslmode": "disable", "sql_field": "q" });
    group.bench_function("execute_record_sql_script", |b| {
        b.iter_batched(
            || {
                (
                    build("execute_record_sql_script", &row_sql_cfg),
                    dyn_input.clone(),
                )
            },
            |(node, input)| black_box(rt.block_on(run_detached(node, Some(input), &[]))),
            BatchSize::SmallInput,
        );
    });
    rt.block_on(async {
        let mut conn: PgConnection = PgConnectOptions::new_without_pgpass()
            .host(&host)
            .port(port)
            .username(USER)
            .password(PASSWORD)
            .database(DATABASE)
            .connect()
            .await
            .expect("connect");
        sqlx::raw_sql("CREATE OR REPLACE FUNCTION bench_double(x int8) RETURNS int8 AS $$ SELECT x * 2 $$ LANGUAGE SQL")
            .execute(&mut conn)
            .await
            .expect("function");
    });
    let proc_cfg = json!({ "host": host, "port": port, "database": DATABASE, "user": USER,
        "password": PASSWORD, "sslmode": "disable",
        "procedure": "bench_double", "args": [{ "field": "id" }], "result": "doubled" });
    group.bench_function("call_db_procedure", |b| {
        b.iter_batched(
            || (build("call_db_procedure", &proc_cfg), input.clone()),
            |(node, input)| black_box(rt.block_on(run_detached(node, Some(input), &[]))),
            BatchSize::SmallInput,
        );
    });
    rt.block_on(async {
        let mut conn: PgConnection = PgConnectOptions::new_without_pgpass()
            .host(&host)
            .port(port)
            .username(USER)
            .password(PASSWORD)
            .database(DATABASE)
            .connect()
            .await
            .expect("connect");
        sqlx::raw_sql(
            "DROP TABLE IF EXISTS bench_combo; CREATE TABLE bench_combo (tk int8 PRIMARY KEY, id int8);
             DROP TABLE IF EXISTS bench_dim; CREATE TABLE bench_dim (tk int8 PRIMARY KEY, version int8, date_from text, date_to text, id int8);",
        )
        .execute(&mut conn)
        .await
        .expect("dw tables");
    });
    let combo_cfg = json!({ "host": host, "port": port, "database": DATABASE, "user": USER,
        "password": PASSWORD, "sslmode": "disable", "table": "bench_combo",
        "keys": [{ "name": "id" }], "technical_key": "tk" });
    group.bench_function("combination_lookup_update", |b| {
        b.iter_batched(
            || {
                (
                    build("combination_lookup_update", &combo_cfg),
                    input.clone(),
                )
            },
            |(node, input)| black_box(rt.block_on(run_detached(node, Some(input), &[]))),
            BatchSize::SmallInput,
        );
    });
    let dim_cfg = json!({ "host": host, "port": port, "database": DATABASE, "user": USER,
        "password": PASSWORD, "sslmode": "disable", "table": "bench_dim",
        "keys": [{ "name": "id" }], "technical_key": "tk" });
    group.bench_function("dimension_lookup_update", |b| {
        b.iter_batched(
            || (build("dimension_lookup_update", &dim_cfg), input.clone()),
            |(node, input)| black_box(rt.block_on(run_detached(node, Some(input), &[]))),
            BatchSize::SmallInput,
        );
    });
    // `table_compare` uses a ConnectionRef; benchmark config construction here.
    let cmp_cfg = json!({ "reference_connection": "bench", "reference_table": "bench_rows",
        "compare_table": "bench_rows", "key_fields": ["id"] });
    group.bench_function("table_compare", |b| {
        b.iter(|| black_box(build("table_compare", &cmp_cfg)));
    });
    let pg_bulk_cfg = json!({ "host": host, "port": port, "database": DATABASE, "user": USER,
        "password": PASSWORD, "sslmode": "disable", "table": "bench_rows", "load_action": "truncate" });
    group.bench_function("postgresql_bulk_loader", |b| {
        b.iter_batched(
            || (build("postgresql_bulk_loader", &pg_bulk_cfg), input.clone()),
            |(node, input)| black_box(rt.block_on(run_detached(node, Some(input), &[]))),
            BatchSize::SmallInput,
        );
    });
    let my_bulk_cfg =
        json!({ "connection": "bench", "table": "bench_rows", "load_action": "replace" });
    group.bench_function("mysql_bulk_loader", |b| {
        b.iter(|| black_box(build("mysql_bulk_loader", &my_bulk_cfg)));
    });
    group.finish();
}

criterion_group!(
    benches,
    bench_table_input,
    bench_table_output,
    bench_upsert,
    bench_database_lookup,
    bench_update_delete,
    bench_execute_sql_script
);
criterion_main!(benches);
