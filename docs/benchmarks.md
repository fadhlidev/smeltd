# Benchmarks

Numbers come from the `release` profile (`lto = "fat"`, `codegen-units = 1`, `panic = "abort"`).
Budgets are in `backend/AGENTS.md` → Performance.

## Baseline — Phase 0 scaffold (2026-11-15)

Host: Arch Linux 7.2.6, native (no container). Python `perf_counter`, wall clock, median of N runs.

| Metric | Result | Budget | Runs |
|---|---|---|---|
| Binary size (stripped) | 2.3 MB | — | 1 |
| `smeltd --version` cold start | 5.1 ms | < 20 ms | 30 |
| `smeltd validate examples/hello.pipeline.yaml` | 5.8 ms | < 20 ms | 30 |
| `smeltd serve` → first `/healthz` 200 | 4.1 ms | < 100 ms | 5 |
| Idle server RSS | 4.9 MB | < 30 MB | 1 |

The engine has no executors yet, so there are no throughput numbers. They arrive with Phase 1.15 (`divan` + `hyperfine`).
