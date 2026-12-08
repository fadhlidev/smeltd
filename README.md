# smeltd

> Smelt raw data into something useful.

Open-source ETL platform: a fast Rust engine + **Smeltd Studio** (visual designer & ops console) packaged together in **one single binary** (`smeltd`) with zero Node.js runtime in production. Pipelines and workflows are plain YAML files, and every feature ships in the open-source build.

## Quick start

### Option 1 — Podman / Docker (single container, fastest)

```bash
make up                       # podman compose (auto-falls back to docker)
make up ENGINE=docker         # force Docker
```

Open **http://localhost:8080** for Smeltd Studio (API Docs at `/api/docs`, health check at `/healthz`).

### Option 2 — Native single binary (no container, no Node.js runtime)

Prerequisites: `rustup` (toolchain pinned by `backend/rust-toolchain.toml`) and `bun >= 1.3` (build-time only).

```bash
cd frontend && bun install && cd ..
make build                    # exports Studio SPA (frontend/out/) and embeds it into `smeltd`
SMELTD_PROJECT=./backend/examples ./backend/target/release/smeltd serve
```

Open **http://localhost:8080**.

### Option 3 — Local development (hot reload)

```bash
make dev                      # Rust API on :8080 + Studio hot-reload dev server on :3000
```

## CLI usage

```bash
smeltd init shop && cd shop                                        # new project with a runnable example
smeltd run pipelines/hello.pipeline.yaml --env dev                 # run it (add --json for the full report)
smeltd preview pipelines/hello.pipeline.yaml --node gen --limit 5  # preview first records of a node
smeltd validate .                                                  # validate every definition under a folder
smeltd list nodes && smeltd describe generate_records              # inspect built-in nodes and tasks
smeltd user add admin --role admin                                 # enable authentication
smeltd secret set DB_PASS                                          # store an encrypted secret (${secret:DB_PASS})
smeltd serve --project .                                           # serve API + embedded Studio UI on :8080
```

## Environment variables

| Variable | Default | Description |
|---|---|---|
| `SMELTD_BIND` | `127.0.0.1:8080` | Bind address and port for API + Studio UI |
| `SMELTD_PROJECT` | `.` | Project directory (`pipelines/`, `workflows/`, `connections/`, `env/`) |
| `SMELTD_LOG` | `info` | Log level (`debug`, `info`, `warn`, `error`) |
| `SMELTD_UI_DIR` | *(embedded)* | Optional path to a `frontend/out/` folder on disk to override embedded UI |
| `SMELTD_USERS_FILE` | user config dir | Path to accounts file (sign-in is off until at least one user exists) |

## Repository layout

- `backend/`: Cargo workspace (`smeltd-core`, `smeltd-spec`, `smeltd-engine`, `smeltd-server`, binary `smeltd`)
- `frontend/`: Smeltd Studio (Next.js 16 static SPA exported to `frontend/out/`)
- `deploy/`: Kubernetes / Helm deployment manifests
- `docs/`: Benchmarks and technical documentation
- `Dockerfile` & `compose.yaml`: Multi-stage single-binary OCI image and compose stack

Conventions for contributors and AI agents are in [AGENTS.md](AGENTS.md); start with [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[Apache License 2.0](LICENSE).
