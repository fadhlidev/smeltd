# Contributing to smeltd

Thanks for helping. This page is the short version. The full rules are in
[AGENTS.md](AGENTS.md), [backend/AGENTS.md](backend/AGENTS.md) and
[frontend/AGENTS.md](frontend/AGENTS.md), and they apply to people and AI
agents alike.

## Set up

- `rustup` (the toolchain is pinned by `backend/rust-toolchain.toml`)
- `bun >= 1.3` (for frontend dev, tests, and static SPA export)
- `podman` + `podman-compose` for containers and database tests (Docker also works)
- `cargo install cargo-deny cargo-llvm-cov` for `make check`

```bash
make dev      # API on :8080, Studio hot reload on :3000
make build    # single binary `smeltd` with embedded Studio SPA
make check    # everything CI checks; must be green before a commit
make e2e      # Studio in a real browser (Playwright) against the single smeltd image
```

## How a change lands

1. **Look for a library first.** Before writing a parser, protocol client,
   algorithm or UI widget, search for a mature, maintained package with an
   Apache-2.0 compatible license (MIT, Apache-2.0, BSD, ISC, MPL-2.0; no
   GPL/AGPL/SSPL) and wrap it.
2. **Test first.** Every new or changed function ships with unit tests:
   happy path, edge cases, errors. A bug fix starts with a failing test.
   Coverage stays at 80% of lines or more per crate and package.
3. **Document every function** (`///` in Rust, `/** */` in TypeScript):
   what it does and why. The lints enforce it; don't silence them.
4. **Keep it fast.** A change to an engine hot path needs
   `make bench-compare`; more than 5% slower blocks the merge.
5. **Run `make check`**, then commit one finished unit of work.

## Commit messages

```
{action}({scope}): {message}

- change one
- change two
```

Actions: `feat`, `fix`, `chore`, `refactor`, `docs`, `perf`, `style`, `test`.
Scopes: `engine`, `spec`, `core`, `server`, `cli`, `nodes`, `tasks`,
`connectors`, `studio`, `canvas`, `container`, `import`.

Use smeltd's own words (Pipeline, Workflow, Node, Task, Link, Edge, Record,
Schema, Worker, Project, Environment, Secret) and describe what smeltd does.

## Security

Never commit secrets, `.env` files or real credentials. Definitions refer
to secrets as `${secret:NAME}`. Report a vulnerability privately to the
maintainers instead of opening a public issue.

## License

smeltd is licensed under the [Apache License 2.0](LICENSE). By
contributing you agree that your contribution is licensed the same way
(section 5 of the license).
