# Smeltd: native or containers. Both run the same binaries.
#   make dev       native, hot reload (cargo + next dev)
#   make up        container compose (podman by default, docker also works)
#   make check     lint + typecheck + tests + coverage gate (>= 80%) for both apps
#
# Container engine is auto-detected (podman first). Override: make up ENGINE=docker

ENGINE ?= $(shell command -v podman >/dev/null 2>&1 && echo podman || echo docker)
# podman: build with docker format so HEALTHCHECK is kept (OCI format drops it)
export BUILDAH_FORMAT := docker
COMPOSE := $(ENGINE) compose

.PHONY: dev backend-dev frontend-dev check build up down logs ps images

backend-dev:
	cd backend && cargo run -- serve

frontend-dev:
	cd frontend && SMELTD_API_URL=http://127.0.0.1:8080 bun run dev

dev:
	$(MAKE) -j2 backend-dev frontend-dev

check:
	cd backend && cargo fmt --all --check && cargo clippy --all-targets -- -D warnings && cargo llvm-cov --workspace --fail-under-lines 80 --summary-only
	cd frontend && bun run lint && bun run typecheck && bun run test

build:
	cd backend && cargo build --release --locked
	cd frontend && bun run build

images:
	$(ENGINE) build -t localhost/smeltd/backend:dev backend
	$(ENGINE) build -t localhost/smeltd/studio:dev frontend

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f
