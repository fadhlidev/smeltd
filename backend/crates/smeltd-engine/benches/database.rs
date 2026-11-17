//! Throughput of the database nodes against a real PostgreSQL server in a
//! container, kept apart from `nodes` so that bench needs no container.
//!
//! Needs a container engine (`DOCKER_HOST`; `make bench` sets it for
//! Podman). The container is reused across runs, like the tests' one.

use std::hint::black_box;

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

criterion_group!(benches, bench_table_input);
criterion_main!(benches);
