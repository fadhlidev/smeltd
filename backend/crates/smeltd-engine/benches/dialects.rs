//! Throughput of the database nodes on SQLite, MySQL and SQL Server
//! through a `connection`, next to the PostgreSQL ones in `database`.
//!
//! SQLite runs on a file in the temp folder; MySQL and SQL Server need a
//! container engine (`DOCKER_HOST`) and reuse the tests' containers. Each
//! group writes, upserts, looks up and runs per-record SQL on a table
//! `bench_rows` of the same four columns.

use std::hint::black_box;
use std::sync::Arc;

use arrow_array::{ArrayRef, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use serde_json::{Value, json};
use smeltd_engine::Registry;
use smeltd_engine::pipeline::{BATCH_ROWS, Node, run_detached};
use smeltd_engine::registry::ConfigMap;
use testcontainers::ReuseDirective;
use testcontainers_modules::mssql_server::MssqlServer;
use testcontainers_modules::mysql::Mysql;
use testcontainers_modules::testcontainers::runners::SyncRunner as _;
use testcontainers_modules::testcontainers::{Container, Image, ImageExt as _};
use tokio::runtime::Runtime;

/// Batches per run of the batch nodes, as in the `nodes` bench.
const BATCHES: usize = 8;
/// Records per run of `execute_sql_script`, one round-trip each.
const SCRIPT_ROWS: usize = 1024;

/// One database to measure on.
struct Target {
    /// Criterion group name.
    group: &'static str,
    /// The connection keys the nodes are given.
    connection: Value,
    /// Creates an empty keyed `bench_rows`.
    create: &'static str,
    /// Updates one row by `id` given as the only parameter.
    update: &'static str,
}

/// Builds a built-in node from a JSON config.
fn build(ty: &str, config: &Value) -> Box<dyn Node> {
    let config: ConfigMap = serde_json::from_value(config.clone()).expect("object config");
    Registry::builtin()
        .build_node("bench", ty, &config)
        .unwrap_or_else(|d| panic!("{ty}: {}", d.summary))
}

/// Runs node `ty` once on `input`, failing the bench on an error.
fn run_once(rt: &Runtime, ty: &str, config: &Value, input: Option<Vec<RecordBatch>>) {
    rt.block_on(run_detached(build(ty, config), input, &[]))
        .unwrap_or_else(|d| panic!("{ty}: {}", d.summary));
}

/// `rows` records of id, name, amount, day.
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

/// The `id` column of `batches`.
fn ids(batches: &[RecordBatch]) -> Vec<RecordBatch> {
    batches
        .iter()
        .map(|b| b.project(&[0]).expect("id"))
        .collect()
}

/// Measures node `ty` with `config` on `input` in `group`.
fn measure(
    c: &mut Criterion,
    rt: &Runtime,
    group: &str,
    ty: &str,
    config: &Value,
    input: &[RecordBatch],
) {
    let rows: usize = input.iter().map(RecordBatch::num_rows).sum();
    let mut g = c.benchmark_group(group);
    g.throughput(Throughput::Elements(rows as u64));
    g.sample_size(10);
    g.bench_function(ty, |b| {
        b.iter_batched(
            || (build(ty, config), input.to_vec()),
            |(node, input)| black_box(rt.block_on(run_detached(node, Some(input), &[]))),
            BatchSize::SmallInput,
        );
    });
    g.finish();
}

/// How long a server may take to answer after its container starts.
const READY_WITHIN: std::time::Duration = std::time::Duration::from_secs(180);

/// Runs `SELECT 1` on `conn` until it answers. A reused container that was
/// stopped (the system's low-memory killer stops them) is started again
/// without waiting for the server to be ready.
///
/// # Panics
/// The server doesn't answer within [`READY_WITHIN`].
fn wait_ready(rt: &Runtime, conn: &Value) {
    let ping = json!({ "connection": conn, "sql": "SELECT 1" });
    let started = std::time::Instant::now();
    loop {
        match rt.block_on(run_detached(build("execute_sql_script", &ping), None, &[])) {
            Ok(_) => return,
            Err(d) if started.elapsed() > READY_WITHIN => {
                panic!("the server did not get ready: {}", d.summary)
            }
            Err(_) => std::thread::sleep(std::time::Duration::from_secs(1)),
        }
    }
}

/// Measures the four nodes on `t`.
fn bench_target(c: &mut Criterion, t: &Target) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let conn = &t.connection;
    let input = records(BATCH_ROWS * BATCHES);
    wait_ready(&rt, conn);
    run_once(
        &rt,
        "execute_sql_script",
        &json!({ "connection": conn, "sql": t.create }),
        None,
    );
    let write = json!({ "connection": conn, "table": "bench_rows" });
    run_once(&rt, "table_output", &write, Some(input.clone()));

    let mut truncate = write.clone();
    truncate["truncate"] = json!(true);
    measure(c, &rt, t.group, "table_output", &truncate, &input);

    let mut upsert = write.clone();
    upsert["keys"] = json!([{ "name": "id" }]);
    run_once(&rt, "upsert", &upsert, Some(input.clone()));
    measure(c, &rt, t.group, "upsert", &upsert, &input);

    let mut lookup = write;
    lookup["keys"] = json!([{ "name": "id" }]);
    lookup["values"] = json!([{ "column": "name" }, { "column": "amount" }]);
    run_once(&rt, "database_lookup", &lookup, Some(ids(&input)));
    measure(c, &rt, t.group, "database_lookup", &lookup, &ids(&input));

    let script = json!({ "connection": conn, "each_record": true, "sql": t.update,
        "params": [{ "name": "id" }] });
    let few = ids(&records(SCRIPT_ROWS));
    run_once(&rt, "execute_sql_script", &script, Some(few.clone()));
    measure(c, &rt, t.group, "execute_sql_script", &script, &few);
}

/// Starts (or finds) the reusable container of `image` and returns its
/// handle, host and the port mapped to `port`.
fn start<I: Image>(
    image: testcontainers::ContainerRequest<I>,
    port: u16,
) -> (Container<I>, String, u16) {
    let c = image
        .with_reuse(ReuseDirective::Always)
        .start()
        .expect("start the container (is DOCKER_HOST set?)");
    let host = c.get_host().expect("host").to_string();
    let p = c.get_host_port_ipv4(port).expect("port");
    (c, host, p)
}

/// Measures on a fresh SQLite file in the temp folder.
fn bench_sqlite(c: &mut Criterion) {
    let dir = std::env::temp_dir().join(format!("smeltd-bench-lite-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("dir");
    let target = Target {
        group: "sqlite",
        connection: json!({ "name": "lite", "type": "sqlite",
            "database": dir.join("bench.sqlite") }),
        create:
            "DROP TABLE IF EXISTS bench_rows;
                 CREATE TABLE bench_rows (id INTEGER PRIMARY KEY, name TEXT, amount REAL, day DATE)",
        update: "UPDATE bench_rows SET amount = amount WHERE id = ?",
    };
    bench_target(c, &target);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Measures on the tests' MySQL 8.4 container.
fn bench_mysql(c: &mut Criterion) {
    let (_container, host, port) = start(
        Mysql::default()
            .with_name("docker.io/library/mysql")
            .with_tag("8.4")
            .with_container_name("smeltd-test-mysql"),
        3306,
    );
    let target = Target {
        group: "mysql",
        connection: json!({ "name": "my", "type": "mysql", "host": host, "port": port,
            "database": "test", "user": "root", "sslmode": "disable" }),
        create: "DROP TABLE IF EXISTS bench_rows;
                 CREATE TABLE bench_rows (id BIGINT PRIMARY KEY, name VARCHAR(40),
                     amount DOUBLE, day DATE)",
        update: "UPDATE bench_rows SET amount = amount WHERE id = ?",
    };
    bench_target(c, &target);
}

/// Measures on the tests' SQL Server 2022 container.
fn bench_sqlserver(c: &mut Criterion) {
    let (_container, host, port) = start(
        MssqlServer::default()
            .with_accept_eula()
            .with_tag("2022-latest")
            .with_container_name("smeltd-test-mssql"),
        1433,
    );
    let target = Target {
        group: "sqlserver",
        connection: json!({ "name": "ms", "type": "sqlserver", "host": host, "port": port,
            "database": "master", "user": "sa",
            "password": MssqlServer::DEFAULT_SA_PASSWORD, "sslmode": "require" }),
        create: "DROP TABLE IF EXISTS bench_rows;
                 CREATE TABLE bench_rows (id BIGINT PRIMARY KEY, name NVARCHAR(40),
                     amount FLOAT, day DATE)",
        update: "UPDATE bench_rows SET amount = amount WHERE id = @P1",
    };
    bench_target(c, &target);
}

criterion_group!(benches, bench_sqlite, bench_mysql, bench_sqlserver);
criterion_main!(benches);
