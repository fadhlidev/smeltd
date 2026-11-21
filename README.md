# smeltd

> Smelt raw data into something useful.

Open-source ETL platform: a Rust engine in a single binary, plus **Smeltd Studio**, a web designer built on Next.js. Pipelines and workflows are plain YAML files, and every feature ships in the open-source build.

```bash
smeltd init shop && cd shop                                        # new project with a runnable example
smeltd run pipelines/hello.pipeline.yaml --env dev                 # run it (add --json for the full report)
smeltd preview pipelines/hello.pipeline.yaml --node gen --limit 5  # first records one node sends
smeltd validate .                                                  # check every definition under a folder
smeltd list nodes && smeltd describe generate_records              # what this build can do
smeltd completion bash > ~/.local/share/bash-completion/completions/smeltd
smeltd serve --project .                                           # API server for Studio, on this project folder
```

## Quick start

**Native**

```bash
make dev                      # API http://127.0.0.1:8080, Studio http://localhost:3000
```

**Containers (Podman, Docker also works)**

```bash
make up                       # podman compose up -d --build: API :8080, Studio :3000
make up ENGINE=docker         # force Docker
```

## Layout

- `backend/`: Cargo workspace (`smeltd-core`, `smeltd-spec`, `smeltd-engine`, `smeltd-server`, bin `smeltd`)
- `frontend/`: Smeltd Studio (Next.js 16)

Conventions for contributors and AI agents are in [AGENTS.md](AGENTS.md); start with [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[Apache License 2.0](LICENSE).
