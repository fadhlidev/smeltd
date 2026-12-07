# AGENTS.md — smeltd backend (Rust)

Rules for AI agents and humans working in `backend/`. Read the root `../AGENTS.md` and the active phase in `../plan/` first.

## What this is

`smeltd` is **one binary** that is three things:

| Mode | Command |
|---|---|
| CLI runner | `smeltd run <file>` / `validate` / `preview` |
| API server | `smeltd serve` |
| Worker | `smeltd serve --worker` (Phase 2) |

CLI and server **must call the same `smeltd-engine` entrypoints**. Never add run logic in `smeltd-server` or the bin crate; if the server needs it, the CLI needs it too.

Our only formats are `*.pipeline.yaml` and `*.workflow.yaml` (`apiVersion: smeltd/v1`). Importing foreign formats is an optional one-way converter crate (`smeltd-import-pentaho`), behind a cargo feature, never in the engine.

Vocabulary in code, API, and docs: Pipeline (not transformation), Workflow (not job), Node (not step), Task (not job entry), Link/Edge (not hop), Record/Schema (not row), Worker (not slave).

## Layout

```
backend/
├── Cargo.toml              # workspace: shared deps, lints, release profile
├── rust-toolchain.toml     # pinned stable + rustfmt + clippy
├── crates/
│   ├── smeltd-core/        # Value, ValueType, Field, Schema, Error — no I/O, no tokio
│   ├── smeltd-spec/        # Definition model, YAML (de)serialisation, structural validation, JSON Schema
│   ├── smeltd-engine/      # pipeline + workflow executors, node/task registry
│   ├── smeltd-server/      # axum router, handlers, API errors, graceful shutdown
│   ├── smeltd-import-pentaho/ # one-way .ktr/.kjb importer, feature `import` (on by default)
│   └── smeltd/             # bin: clap CLI, tracing init, wiring only
├── examples/               # sample *.pipeline.yaml / *.workflow.yaml (also used as smoke tests)
└── Dockerfile
```

Planned crates (add when the phase needs them, not before): `smeltd-nodes`, `smeltd-tasks`, `smeltd-connectors`, `smeltd-scheduler`, `smeltd-plugin-sdk`.

Dependency direction is strict: `core ← spec ← engine ← server ← smeltd(bin)`. Lower crates never depend on higher ones. `smeltd-core` and `smeltd-spec` stay sync and runtime-free.

## Commands

```bash
cargo build                          # debug build
cargo run -- run examples/hello.pipeline.yaml
cargo run -- serve                   # http://127.0.0.1:8080
cargo fmt --all
cargo clippy --all-targets -- -D warnings
cargo test --workspace
cargo build --release --locked       # production binary: target/release/smeltd
make -C .. images                    # container image (podman build, BUILDAH_FORMAT=docker)
```

Before finishing any task touching a hot path, also run `cargo bench -p <crate>` and compare against `main`. Before finishing any task: `cargo fmt --all && cargo clippy --all-targets -- -D warnings && cargo llvm-cov --workspace --fail-under-lines 80` must pass with **zero warnings** (missing doc comments are warnings, so they fail too). One-time setup: `cargo install cargo-llvm-cov --locked` (the `llvm-tools-preview` component comes from `rust-toolchain.toml`).

## Rust conventions

- Edition 2024, MSRV in `Cargo.toml` (`rust-version`). Toolchain pinned via `rust-toolchain.toml`; do not rely on the system `rustc`.
- Add dependencies to `[workspace.dependencies]` first, then `dep.workspace = true` in crates. Keep features minimal (`default-features = false` when it cuts weight).
- Check crate versions with `cargo search <name>` / `cargo info <name>`; don't guess versions from memory.
- `unsafe_code = "forbid"` workspace-wide. Need unsafe? Stop and ask.
- No `unwrap()` / `expect()` in non-test code except on provably infallible values, with a comment.
- Errors: libraries use `thiserror` enums (`smeltd_core::Error` or crate-local); only the bin crate uses `anyhow`. Add context with `.with_context(...)` at the boundary.
- Logging via `tracing` with structured fields (`tracing::info!(run_id = %id, node = %n, "started")`). Never `println!` except for CLI user output in the bin crate. Never log secrets or full records at `info`.
- Async: `tokio` only. No blocking I/O on async tasks; use `spawn_blocking` for CPU-heavy or sync-driver work.
- Prefer `&str` / slices in signatures, `Arc` over cloning large data, iterators over index loops.
- **Every function gets a `///` doc comment, private ones included.** Say what it does and why, then add `# Errors` when it returns `Result`, `# Panics` if it can panic, and an `# Examples` doctest for public API where it helps. Every crate and module gets a `//!` header that says what it owns. Structs, fields, enums, and variants are documented too. Enforced by `missing_docs` + `clippy::missing_docs_in_private_items`.
- **Modular by feature.** Inside a crate, group code by feature (`src/run/`, `src/validate/`, `src/runs_api/`), not by technical layer. One node or task type = one module (`smeltd-nodes/src/<category>/<node_id>.rs`) with its config struct, implementation, and tests together, registered in a single place. Expose a minimal `pub` surface and keep everything else `pub(crate)` or private.
- **Keep AI Assist knowledge current.** `smeltd-server/src/ai/knowledge.rs` pulls all nodes, tasks, verified YAML examples, and config JSON Schemas from `Registry::builtin()`. New nodes/tasks must have complete `DESCRIPTION`, `EXAMPLE`, and `JsonSchema` so AI Assist learns them automatically; new top-level spec or runtime features must also be reflected in `ai/knowledge.rs` in the same PR.

## Libraries first: never hand-roll what a mature crate does

Before you write a parser, a driver, a codec, a scheduler, crypto, or any other generic machinery, search Google, GitHub, and [lib.rs](https://lib.rs) / crates.io for a mature crate. Then check it:

- **Maintained:** it had a release in the last ~12 months.
- **Adopted:** it has real download numbers on crates.io and a reasonable count of reverse dependencies.
- **Dependency footprint:** prefer pure Rust, and `rustls` over OpenSSL.
- **License:** compatible with Apache-2.0. GPL, AGPL, and SSPL are not allowed. `cargo-deny` enforces this.

Pin the version with `cargo search` or `cargo info`, and read its docs.rs page **for that exact version** before you use it.

Candidates to evaluate first. These are starting points, not final picks: re-check maturity and current API before adopting.

| Need | Look at first |
|---|---|
| DB drivers / pooling | `sqlx` (Postgres, MySQL, SQLite), `tiberius` (SQL Server), `odbc-api`, `deadpool` / `bb8` |
| Files, object storage, SFTP/FTP | `opendal` (one API for local, S3, GCS, Azure, SFTP, FTP, HTTP, …) |
| CSV / Excel / XML / JSON | `csv`, `calamine` (read xlsx/xls/ods), `rust_xlsxwriter` (write), `quick-xml`, `serde_json`, `jsonpath-rust` / `serde_json_path` |
| Columnar / Parquet / SQL engine | `arrow`, `parquet`, `datafusion` |
| Compression / archives | `async-compression`, `flate2`, `zip`, `tar` |
| Graph (DAG, cycles, topo sort) | `petgraph` |
| Dates, decimals, regex, UUID | `jiff` or `chrono` (pick one), `rust_decimal`, `regex`, `uuid` |
| Expressions / formulas | `evalexpr`, or reuse DataFusion expressions. Don't write a new expression language |
| Scripting nodes | `rquickjs` (JS), `rhai`, `pyo3` (optional Python) |
| Plugins | `wasmtime` (component model) |
| Cron / scheduling | `croner` or `cron`, `tokio-cron-scheduler` |
| HTTP client / mail / SSH | `reqwest` (rustls), `lettre`, `russh` |
| Messaging | `rdkafka` or `rskafka`, `rumqttc`, `lapin` (AMQP) |
| Secrets / crypto / auth | `aes-gcm` or `age`, `argon2`, `jsonwebtoken`, `openidconnect` |
| API docs / config schemas | `utoipa` (+ `utoipa-axum`, `utoipa-swagger-ui`), `schemars` |
| Cancellation / concurrency | `tokio-util` (`CancellationToken`), `tokio::sync` bounded channels |
| Observability | `tracing-opentelemetry`, `opentelemetry-otlp`, `metrics` + `metrics-exporter-prometheus` |
| Testing | `testcontainers`, `insta` (snapshots), `proptest` |

What we write ourselves: the `smeltd/v1` spec model, engine scheduling semantics (links, error links, copies, task results), node/task wiring, and API handlers. Wrap a library in a small adapter inside the owning crate; don't leak third-party types through `smeltd-core` or `smeltd-spec` public APIs.

## Priorities: it works, then blazingly fast

Order matters. When the two conflict, correctness wins, and then you make the correct version fast.

1. **It works.** Every record that enters a run leaves through an output link or an error link, or it fails the run loudly. It is never silently dropped, duplicated, truncated, or coerced. Same input + same params = same output, whether it runs from the CLI or the API, natively or in a container, at 1 copy or N copies (ordering differences only where documented). Nulls, empty strings, unicode, timezones, decimal precision, and huge files are first-class cases, not edge cases.
2. **Blazingly fast.** smeltd must beat the tool it replaces by a wide margin on the same hardware: throughput, latency, startup, and memory. Performance is a feature with tests (benchmarks), not a later optimisation pass.

## Performance (mandatory)

### Budgets

The CI perf job enforces these. Tighten them as the engine matures; never loosen one without a written reason in the PR.

| What | Budget |
|---|---|
| CLI cold start (`smeltd --version`, `smeltd validate` on a small file) | < 20 ms |
| `smeltd serve` ready (listening) | < 100 ms |
| Idle server RSS | < 30 MB |
| Pipeline memory | Bounded by `batch size × channel capacity × nodes`, **constant w.r.t. input size**. A 100 GB file runs in the same RAM as a 100 MB file |
| Simple pass-through (generate, filter, select fields) | ≥ 5 M records/s per core |
| CSV → filter → CSV | Limited by disk/CPU parsing, not by the engine. Measure against a raw `csv` crate read+write baseline: target ≥ 80% of baseline |
| Regression gate | > 5% slower on any tracked benchmark fails CI |

### Hot-path rules (the per-record / per-batch code in nodes and the executor)

- **Batch, don't loop per record across tasks.** Records move in batches (~1k, tunable). Channel sends, metrics updates, cancellation checks, and logging happen **per batch**, never per record.
- **No per-record allocation.** Reuse buffers (`Vec::clear`, `String::clear`), prefer borrowing (`&str`, `Cow`, `bytes::Bytes`) over cloning, and pre-size with `with_capacity`. A `clone()` / `to_string()` / `format!` inside a per-record loop needs a comment justifying it.
- **Resolve once, execute many.** Field names → indices, expressions → compiled form, regexes → `Regex`, formats → parsed formatters, SQL → prepared statements. All of this happens in node init, never per record.
- **Static dispatch inside loops.** `dyn Trait` is fine per node or per batch, not per value. Use enums or generics for per-value code paths.
- **No locks on the hot path.** Each node task owns its state. Share read-only data via `Arc`, and use atomics for counters. No `Mutex` in per-batch code.
- **Never block the async runtime.** CPU-heavy or blocking work (compression, big parsing, sync drivers, FFI) goes to `spawn_blocking` / `rayon`, or into a dedicated thread. Async I/O only on tokio workers.
- **Bulk I/O everywhere.** Use buffered readers and writers, batched DB inserts (`COPY` / multi-row `INSERT` / bulk APIs), streaming reads (server-side cursors, `fetch_size`), and pipelining over round-trips.
- **Columnar where it pays.** Evaluate Apache Arrow (`arrow-rs`) / `datafusion` for the internal batch format and for sort/aggregate/join before hand-rolling (Phase 1.2 research item). Libraries-first applies to performance too: `simd-json`, `memchr`, `csv`/`csv-core`, `ahash`/`foldhash`, `smallvec`/`compact_str`, `mimalloc`, but adopt each one only with a benchmark showing the gain.

### Measuring (no optimisation without a number)

- **Micro-benchmarks:** `divan` (or `criterion`) in `crates/<crate>/benches/`. Every node gets a throughput bench (records/s) on a representative batch. Every executor change touches `benches/engine.rs`.
- **Macro-benchmarks:** `benches/e2e/` with real pipelines (CSV 10 M rows → filter → CSV/Postgres, lookup/join, sort larger than RAM). Run with `hyperfine` against the release binary.
- **Profiling:** use `samply` or `cargo flamegraph` before guessing. Attach the flamegraph or numbers to any PR that claims a speed-up.
- Benchmarks run on the `release` profile. Results are compared against `main` in CI. A PR that touches a hot path includes a before/after table in its description.
- Correctness tests must keep passing in the optimised build: the CI runs the test suite with `--release` too, because overflow and UB-adjacent bugs can hide in debug.

### Build profile

- `release`: `lto = "fat"`, `codegen-units = 1`, `panic = "abort"`, `strip = true`. Keep debug symbols in a separate `profiling` profile (inherits `release`, `debug = true`, `strip = false`) for flamegraphs.
- Allocator: switch to `mimalloc` as the global allocator once the first engine benchmark exists and shows a win.
- `target-cpu=native` is allowed for local benchmarking only. Shipped binaries and container images stay portable (x86-64-v2 baseline at most, decided by benchmark).

## Engine model (keep these invariants)

- **Pipeline** = streaming dataflow. Each node runs as its own task; links are **bounded** channels (backpressure is mandatory, never unbounded). Data moves as Apache Arrow `RecordBatch`es of up to `BATCH_ROWS` (8192) records; links hold `LINK_CAPACITY` (8) batches. The schema travels with the batch. Logical types map to Arrow in one place, `smeltd-engine/src/types` (`big_number` = Decimal128(38, scale), `timestamp` = µs `+00:00`, `json` = Utf8 tagged `smeltd.type`); every node converts values through `types::Converter` so masks behave the same everywhere. Cancellation goes through one `CancellationToken` per run; the first failing node cancels the rest, and nodes that end after a cancel are reported `cancelled`.
- **Error links** carry failed records plus error fields (`error_code`, `error_message`, `error_field`); a node without an error link fails the run.
- **Workflow** = control flow. Each task returns a `TaskResult` (success flag, rows, files, counters); edges follow `always | on_success | on_failure`.
- Variables `${NAME}` resolve from: run params → environment file → process env (`SMELTD_*` excluded) → defaults. Secrets via `${secret:NAME}` only, never stored in definition files. Secret lookup: `SMELTD_SECRET_<NAME>`, then the local store (`smeltd-engine/src/secrets`, AES-256-GCM per value, name as associated data, master key outside the project). Secret values are masked as `***` in every problem a run reports.
- Every node/task type exposes a JSON Schema for its config (via `schemars`). Studio renders forms from it, so the schema is the contract — change it deliberately.
- Cancellation: every long-running loop checks a `CancellationToken`; runs must stop within a few seconds of cancel.

## Errors and warnings: human first, detail second

Every error or warning a user can see (CLI output, API response, run log, Studio) reads in two layers:

1. **Summary**: one short plain-language sentence saying what is wrong and where, in the user's terms (step id, file, field). No Rust types, no serde jargon, no stack traces. Say how to fix it when the fix is obvious.
   - Good: `Node "gen": "times" must be a whole number`
   - Bad: `invalid type: string "many", expected u32 at line 1 column 7`
2. **Detail**: the technical cause after it (key path, raw library message, file:line:col, underlying I/O error), for debugging and bug reports.

Rules:

- **Structured, not concatenated.** Domain errors carry the summary and detail as separate fields, plus the location (`step` id, `field` path, `file`/`line`/`col` when known), so the CLI, the API, and Studio each render them their own way. Don't bake the detail into the summary string.
- **CLI:** print the summary on the first line, the detail indented under it (`  cause: ...`), and the location as `file:line:col` when known. `--log-format json` emits the structured fields.
- **API:** `{ "error": { "code", "message", "detail", "location" } }`. `message` is the summary and is safe to show as-is; `detail` and `location` are optional.
- **Warnings** use the same shape with a severity (`error` / `warning`). A warning never blocks a run; it flags something that is probably a mistake (unconnected node, unused param, link into a node that ignores input).
- **Report all problems, not just the first,** wherever checks are independent (validation returns every issue per definition), so users fix everything in one pass.
- **Wording is part of the contract.** Messages are covered by unit tests; change them deliberately.

## API conventions (`smeltd-server`)

- All endpoints under `/api/v1`. Only `/healthz` (and later `/readyz`, `/metrics`) live outside.
- JSON field names: `snake_case`. Definition bodies: YAML (`content-type: application/yaml`) or JSON.
- Errors always `{ "error": { "code": "<snake_case>", "message": "...", "detail"?: "...", "location"?: {...} } }` (see "Errors and warnings" above) with the right status: 400 malformed, 401/403 auth, 404, 409 conflict, 422 invalid definition, 501 not implemented.
- Long operations return a run id immediately; progress goes over WebSocket `/api/v1/runs/{id}/events`. Never block a request on a full run in production paths.
- Document every route with `utoipa` once OpenAPI lands (Phase 2); `GET /api/v1/openapi.json` is what Studio generates its client from — breaking changes need a version bump.
- Graceful shutdown on SIGTERM/SIGINT is required (`podman stop` / `docker stop`).

## Runtime: native and containers (Podman)

Both are first-class; anything that works in one must work in the other.

- Configuration only from CLI flags / `SMELTD_*` env vars (see `.env.example`). No hard-coded paths, hosts, or ports.
- Default bind: native `127.0.0.1:8080`, container `0.0.0.0:8080`.
- Local engine is rootless **Podman**; Docker must also work. Use fully-qualified base images (`docker.io/library/...`). Build with `BUILDAH_FORMAT=docker`, because the OCI format drops `HEALTHCHECK` (compose also defines its own healthcheck).
- Logs: `SMELTD_LOG_FORMAT=pretty` for terminals, `json` in containers. Logs go to stderr; stdout is reserved for CLI results.
- Container runs as non-root UID 10001, workdir `/work`; mount projects there. Do not write outside `/work` or `$TMPDIR`.
- Keep the binary static-friendly: avoid system libs where a pure-Rust crate exists (`rustls` over OpenSSL).

## Testing (mandatory, complete)

- Every function gets unit tests in the same change: happy path, edge cases (empty input, nulls, type boundaries, unicode, very large values), and every error variant it can return. A bug fix starts with a failing regression test.
- Unit tests sit next to the code (`#[cfg(test)] mod tests`). Integration tests go in `crates/<crate>/tests/`. Use doctests for public API examples.
- Every node and task gets at least these tests:
  - config parse, valid and invalid
  - JSON Schema snapshot (`insta`)
  - happy path
  - nulls and type conversion
  - error-link routing
  - cancellation
- Parsers, validation, expressions, and type conversion also get property tests (`proptest`).
- External systems (DB, S3, SFTP, Kafka) are tested with `testcontainers`, run through Podman (`DOCKER_HOST=unix://$XDG_RUNTIME_DIR/podman/podman.sock`).
- End-to-end tests against a real database (PostgreSQL, MySQL/MariaDB, SQL Server, and the others) use [testcontainers](https://testcontainers.com/?language=rust): `testcontainers` plus the ready-made images in `testcontainers-modules` (one feature per system, e.g. `postgres`, `mysql`, `mariadb`, `mssql_server`), as dev-dependencies only. Don't mock the driver or hand-roll `podman run` scripts.
  - Tests start their container and get host and port from it (`get_host()`, `get_host_port_ipv4(..)`); never assume a database on `localhost:5432`.
  - Pin the image to a fully-qualified name and tag (`.with_name("docker.io/library/postgres").with_tag("17-alpine")`), so Podman and Docker pull the same image.
  - Seed schema and rows from the test (`with_init_sql` or SQL after connecting); credentials are throwaway test values, never real ones.
  - Share one container per test binary where tests don't conflict (a `OnceCell`/`OnceLock`), so the suite stays fast on a dev machine.
  - Statics are never dropped, so name the shared container and mark it reusable (`.with_container_name(..)` + `.with_reuse(ReuseDirective::Always)`, feature `reusable-containers`): the next run picks it up instead of leaving another one behind. Tests create their own tables (`DROP TABLE IF EXISTS` first) under names no other test uses.
  - With Podman, testcontainers needs `DOCKER_HOST=unix://$XDG_RUNTIME_DIR/podman/podman.sock`; the root `Makefile` exports it, set it yourself when calling `cargo test` directly.
- Coverage: `cargo llvm-cov --workspace --fail-under-lines 80`. `smeltd-spec`, validation, and expression code aim for 100%.
- Example files in `examples/` must always pass `smeltd validate examples/*.yaml` and `smeltd fmt --check examples/*.yaml`.
- HTTP handlers tested via `tower::ServiceExt::oneshot` on `smeltd_server::router()` — no real sockets.

## Commits

Format from root `AGENTS.md`: `feat(engine): ...`, `fix(server): ...`, scope = crate without `smeltd-` prefix.
