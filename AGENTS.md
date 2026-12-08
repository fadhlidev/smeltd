# AGENTS.md — smeltd (root)

Smeltd is an open-source ETL platform: a fast Rust engine plus **Smeltd Studio** (static SPA embedded into the same binary), with every feature available in the open-source build.

| Folder | What | Stack | Own rules |
|---|---|---|---|
| `backend/` | Engine + CLI + HTTP/WS server + embedded Studio UI, all in **one binary** `smeltd` | Rust (tokio, axum, DataFusion, Arrow) | [backend/AGENTS.md](backend/AGENTS.md) |
| `frontend/` | **Smeltd Studio**: visual designer + ops console (static SPA exported to `frontend/out/`) | Next.js 16 (`output: "export"`), React 19, Tailwind v4, bun | [frontend/AGENTS.md](frontend/AGENTS.md) |

## Before you code

1. Read the `AGENTS.md` of the app you are touching (`backend/AGENTS.md` or `frontend/AGENTS.md`).
2. Keep changes focused, modular, documented, and tested.

## Don't reinvent: research first (mandatory)

Don't invent your own logic for a problem that a mature library already solves. Before writing any non-trivial helper, parser, algorithm, protocol client, UI widget, or format handler, do this:

1. **Search first.** Run a Google/web search, then search GitHub (and crates.io / lib.rs for Rust, npm for the frontend), e.g. "rust excel reader crate" or "react json schema form shadcn".
2. **Judge maturity.** Look at active maintenance (commits or releases in the last ~12 months), adoption (downloads, dependents, stars), open critical issues, docs quality, and a license compatible with **Apache-2.0** (MIT, Apache-2.0, BSD, ISC, MPL-2.0 are OK; GPL/AGPL/SSPL are not).
3. **Verify the current API.** Read the library's current docs or source for the exact version you install. Don't write the API from memory.
4. **Prefer composition.** Wrap or configure the library. Fork or reimplement only when nothing fits, and if so, write the reason (with the alternatives you rejected) in the PR description and as a short comment at the call site.

Glue code, domain wiring, and Smeltd-specific engine semantics are ours to write. Generic machinery is not. Each app's AGENTS.md lists vetted candidates per domain.

## Code quality (mandatory, both apps)

- **Modular by feature.** Each feature owns its own folder: `crates/<crate>/src/<feature>/` (backend) or `src/features/<feature>/` (frontend). Inside it go the logic, types, API calls, and tests. Features talk only through their public surface (`mod.rs` / `lib.rs` exports, or `features/<f>/index.ts`). Never deep-import another feature's internals. Shared code moves to `smeltd-core` or `src/lib` only when a second feature needs it. Keep functions small and single-purpose; split a file once it grows past roughly 300 lines.
- **Every function has a comment.** Public or private, every function, method, component, and hook gets a doc comment: `///` in Rust, `/** */` TSDoc in TS. Say *what it does and why*, plus any non-obvious inputs, outputs, errors, or side effects. Don't just restate the name. Types, struct fields, and enum variants with non-obvious meaning get one too. Inline `//` comments are for *why*, never *what*.
- **Complete unit tests.** Every new or changed function, hook, component, and module ships with unit tests in the same change, covering the happy path, edge cases (empty, null, boundaries), and error paths. A bug fix starts with a failing test that reproduces the bug. No PR merges with untested logic. CI enforces coverage (target: **≥ 80% lines** per crate or package, and 100% on the engine's spec, validation, and expression code).
- Lints enforce the comment rule (Rust `missing_docs` + clippy `missing_docs_in_private_items`; TS `eslint-plugin-jsdoc` `require-jsdoc`), and a coverage gate enforces the test rule. Don't silence them; write the doc or the test instead.

## Product invariants (both apps)

- **Own vocabulary and formats only.** Never name another ETL product, its file formats, or its tools in code, UI, API, docs, or commits. The only exception is the optional one-way importer crate `smeltd-import-pentaho`, which stays inside that crate.
- **Vocabulary:** Pipeline (`*.pipeline.yaml`), Workflow (`*.workflow.yaml`), Node, Task, Link, Edge, Record, Schema, Worker, Project, Environment, Secret.
- **Definition files are YAML** with `apiVersion: smeltd/v1` and `kind: Pipeline | Workflow`. They are the single source of truth. Canvas positions live only in `layout:`.
- **One engine, one binary.** Studio never executes anything itself. CLI (`smeltd run`) and API (`POST /api/v1/runs`) call the same engine code, so they produce the same result. In production builds (`--features embed-ui`), `smeltd serve` serves both `/api/v1/*` and the embedded Studio SPA from a single binary on one port (`:8080`), with no Node.js runtime.
- **Backend priority: it works, then blazingly fast.** First it must be correct: no lost, duplicated, or silently corrupted record, ever. Speed comes second and is still mandatory: every hot path is benchmarked and a perf regression blocks the merge like a failing test. Details are in `backend/AGENTS.md` under "Performance".
- **Secrets** never appear in definition files. Reference them as `${secret:NAME}`.
- **AI Assist stays in sync with the engine.** AI Assist (`backend/crates/smeltd-server/src/ai/knowledge.rs`) derives its catalog, YAML examples, and JSON Schemas live from `Registry::builtin()`. Whenever you add a new node or task, register it in `Registry::builtin()` with accurate `DESCRIPTION`, `EXAMPLE`, and `schemars::JsonSchema` so AI Assist discovers it automatically. Whenever you add a new top-level YAML/spec feature, link/edge syntax, or execution capability not represented by `NodeSpec`/`TaskSpec`, update `ai/knowledge.rs` in the same change.
- **Native and containers are both first-class.** Local container engine is **Podman** (rootless). Docker must keep working too, so stay OCI-compatible: use fully-qualified image names (`docker.io/library/...`) and nothing Docker-only. All config comes from env vars or flags (`SMELTD_*`). Never hard-code hosts, ports, or paths.

## Run it

```bash
make build        # export Studio SPA (frontend/out/) + build single `smeltd` binary with embedded UI
make dev          # native hot reload: smeltd serve on :8080 + Studio dev server on :3000
make check        # fmt, clippy, cargo-deny, tests + coverage, lint, typecheck for both apps
make up           # podman compose (auto-falls back to docker): single container on :8080
make images       # build the single smeltd OCI image
```

Prerequisites: rustup (the toolchain is pinned by `backend/rust-toolchain.toml`), bun ≥ 1.3 (build/dev only, not needed at runtime). Containers: podman + podman-compose (Docker also works).

## Commit messages

```
{action}({scope}): {message}

- change one
- change two
```

Actions: `feat`, `fix`, `chore`, `refactor`, `docs`, `perf`, `style`, `test`. Scopes: `engine`, `spec`, `core`, `server`, `cli`, `nodes`, `tasks`, `connectors`, `studio`, `canvas`, `container`, `import`.

Rules:

- **Write commits as if the project was designed from scratch.** Never mention another ETL product, its node/step names, its docs, or "port"/"parity"/"clone"/"rewrite of". Describe what Smeltd does, in Smeltd vocabulary.
- **When to commit:** one commit per finished unit of work (one feature, one node/task, or one self-contained fix or refactor), and only after `make check` is green. Never commit a red tree, and never batch unrelated changes.
- Never commit `.env`, secrets, or `target/` / `.next/` / `frontend/out/` / `coverage/`. Don't push or rewrite history unless the user asks.
