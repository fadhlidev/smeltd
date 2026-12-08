# Smeltd: native or containers. Both run the same binaries.
#   make dev       native, hot reload (cargo + next dev)
#   make up        container compose (podman by default, docker also works)
#   make check     lint + typecheck + dependency audit (cargo-deny) + tests + coverage gate (>= 80%) for both apps
#   make e2e       Studio end-to-end tests (Playwright) against both images in compose, fresh project
#   make test-db   backend tests against servers from compose.test.yaml (CI way; locally tests start their own containers)
#   make test-release  backend tests built optimised (release-test profile), property tests with more cases
#   make bench     per-node throughput; bench-save / bench-compare guard the 5% rule
#   make bench-e2e end-to-end runs of the release binary (hyperfine)
#   make bench-budget startup, idle memory and memory-vs-input budgets
#   make bench-pg  CSV (10 M records) → filter → PostgreSQL in a throwaway container
#   make bench-against [BASE=main]  everything, working tree vs BASE (what CI runs)
#   make dist      static smeltd (musl) for this machine's arch, built in a container: backend/target/dist/smeltd [DIST_LTO=thin]
#   make images-multiarch [REGISTRY=ghcr.io/you] [PUSH=1]  both images for linux/amd64 + linux/arm64 (needs qemu binfmt)
#
# Container engine is auto-detected (podman first). Override: make up ENGINE=docker

ENGINE ?= $(shell command -v podman >/dev/null 2>&1 && echo podman || echo docker)
# podman: build with docker format so HEALTHCHECK is kept (OCI format drops it)
export BUILDAH_FORMAT := docker
COMPOSE := $(ENGINE) compose
# Database tests start their servers in containers through the Docker API;
# with Podman that is the rootless socket, unless DOCKER_HOST says otherwise.
ifeq ($(notdir $(ENGINE)),podman)
export DOCKER_HOST ?= unix://$(XDG_RUNTIME_DIR)/podman/podman.sock
endif

.PHONY: dev backend-dev frontend-dev check e2e test-db test-release bench bench-save bench-compare bench-e2e bench-budget bench-pg bench-against build up down logs ps images images-multiarch dist

backend-dev:
	cd backend && cargo run -- serve

frontend-dev:
	cd frontend && SMELTD_API_URL=http://127.0.0.1:8080 NEXT_PUBLIC_API_ORIGIN=http://127.0.0.1:8080 bun run dev

dev:
	$(MAKE) -j2 backend-dev frontend-dev

check:
	cd backend && cargo fmt --all --check && cargo clippy --all-targets -- -D warnings && cargo deny check && cargo llvm-cov --workspace --fail-under-lines 80 --summary-only
	cd backend && benches/e2e/compare_test.sh && benches/e2e/budget_test.sh && benches/e2e/ratio_test.sh
	cd frontend && bun run check:api && bun run lint && bun run typecheck && bun run test

# Studio end-to-end: builds both images (backend with thin LTO), starts them
# from compose.yaml + compose.e2e.yaml on their own ports with a fresh
# project, runs the Playwright tests in frontend/e2e/ and takes the stack
# down after, pass or fail. Runs beside `make up`.
E2E_API_PORT ?= 18080
E2E_STUDIO_PORT ?= 13000
E2E_COMPOSE := SMELTD_API_PORT=$(E2E_API_PORT) SMELTD_STUDIO_PORT=$(E2E_STUDIO_PORT) \
	$(COMPOSE) -f compose.yaml -f compose.e2e.yaml
e2e:
	cd frontend && bunx playwright install chromium
	$(E2E_COMPOSE) up -d --build
	for url in http://127.0.0.1:$(E2E_API_PORT)/healthz http://127.0.0.1:$(E2E_STUDIO_PORT)/healthz; do \
	  timeout 120 sh -c "until curl -fsS $$url >/dev/null 2>&1; do sleep 1; done" \
	    || { echo "$$url not ready"; $(E2E_COMPOSE) logs; $(E2E_COMPOSE) down; exit 1; }; \
	done
	cd frontend && STUDIO_URL=http://localhost:$(E2E_STUDIO_PORT) bun run test:e2e; status=$$?; \
		cd .. && $(E2E_COMPOSE) down; exit $$status

# The backend tests against database and mail servers started once from
# compose.test.yaml instead of by each test binary (what CI does; locally
# `make check` lets the tests start reusable containers themselves). The
# servers are taken down after, pass or fail.
TEST_COMPOSE := $(COMPOSE) -f compose.test.yaml
TEST_SERVERS := SMELTD_TEST_POSTGRES=127.0.0.1:55432 SMELTD_TEST_MYSQL=127.0.0.1:53306 \
	SMELTD_TEST_MARIADB=127.0.0.1:53307 SMELTD_TEST_MSSQL=127.0.0.1:51433 \
	SMELTD_TEST_CLICKHOUSE=127.0.0.1:58123 SMELTD_TEST_SNOWFLAKE=127.0.0.1:54616 \
	SMELTD_TEST_BIGQUERY=127.0.0.1:59050 \
	SMELTD_TEST_MAILPIT_SMTP=127.0.0.1:51025 SMELTD_TEST_MAILPIT_API=127.0.0.1:58025 \
	SMELTD_TEST_RUSTFS=127.0.0.1:59000 SMELTD_TEST_SFTP=127.0.0.1:52222
test-db:
	$(TEST_COMPOSE) up -d
	cd backend && $(TEST_SERVERS) cargo test --workspace --locked; status=$$?; \
		cd .. && $(TEST_COMPOSE) down -v; exit $$status

# The backend test suite built like release (optimised, no debug assertions
# or overflow checks), and the record-conservation property tests run with
# PROPTEST_CASES cases each instead of the default 32. Run before closing a
# phase; CI runs it on every push.
PROPTEST_CASES ?= 256
test-release:
	cd backend && PROPTEST_CASES=$(PROPTEST_CASES) cargo test --workspace --locked --profile release-test

# Per-node benches. A change counts as regressed only when the whole
# confidence interval of the slowdown is above 5%, so noise doesn't fail it.
# File benches write to the temp folder; BENCH_TMPDIR keeps it on the same
# (RAM-backed) disk for every run so disk speed doesn't skew comparisons.
# BENCH_ARGS is a criterion name regex; quote it twice when it has a `|`:
#   make bench-compare BENCH_ARGS="'sink/|lookup/'"
BENCH_TMPDIR ?= /tmp
BENCH := TMPDIR=$(BENCH_TMPDIR) cargo bench -p smeltd-engine --bench nodes --bench engine --bench database --bench dialects -- --noise-threshold 0.05
BASELINE ?= main

bench:
	cd backend && $(BENCH) $(BENCH_ARGS)

# Run on the commit to compare against (e.g. before a hot-path change).
bench-save:
	cd backend && $(BENCH) --save-baseline $(BASELINE) $(BENCH_ARGS)

# Fails when any node is more than 5% slower than the saved baseline.
# Nodes without a baseline yet (new ones) are measured but not compared.
bench-compare:
	cd backend && { $(BENCH) --baseline-lenient $(BASELINE) $(BENCH_ARGS) > target/bench-compare.log 2>&1; s=$$?; cat target/bench-compare.log; exit $$s; }
	@! grep -B3 'regressed' backend/target/bench-compare.log

# End-to-end: the release binary on real pipelines (startup, validate,
# pass-through, CSV -> filter -> CSV), timed by hyperfine.
bench-e2e:
	cd backend && cargo build --release --locked -p smeltd && cargo build --release --locked -p smeltd-engine --example csv_baseline && BENCH_TMPDIR=$(BENCH_TMPDIR) benches/e2e/run.sh

# Fails when the release binary is over a resource budget: cold start,
# serve ready, idle RSS, memory growth with input size (backend/AGENTS.md).
bench-budget:
	cd backend && cargo build --release --locked -p smeltd && BENCH_TMPDIR=$(BENCH_TMPDIR) benches/e2e/budget.sh

bench-pg:
	cd backend && cargo build --release --locked -p smeltd && BENCH_TMPDIR=$(BENCH_TMPDIR) ENGINE=$(ENGINE) benches/e2e/pg.sh

# Benchmarks the working tree against BASE (default main) back to back on
# this machine; fails when anything is more than 5% slower. CI runs the same.
bench-against:
	cd backend && BENCH_TMPDIR=$(BENCH_TMPDIR) BENCH_ARGS=$(BENCH_ARGS) benches/against.sh $(or $(BASE),main)

build:
	cd frontend && bun run build
	cd backend && cargo build --release --locked --bin smeltd --features embed-ui

images:
	$(ENGINE) build -t localhost/smeltd/smeltd:dev -f Dockerfile .

# Multi-arch images. Podman builds a manifest list, Docker needs a buildx builder.
# Releases build on native runners instead (.github/workflows/release.yml).
PLATFORMS ?= linux/amd64,linux/arm64
REGISTRY ?= localhost/smeltd
TAG ?= dev
images-multiarch:
ifeq ($(notdir $(ENGINE)),podman)
	for app in backend:backend studio:frontend; do \
	  img=$(REGISTRY)/$${app%%:*}:$(TAG); \
	  podman manifest rm $$img >/dev/null 2>&1 || true; \
	  podman build --platform $(PLATFORMS) --manifest $$img $${app##*:} || exit 1; \
	  if [ -n "$(PUSH)" ]; then podman manifest push --all $$img docker://$$img || exit 1; fi; \
	done
else
	for app in backend:backend studio:frontend; do \
	  docker buildx build --platform $(PLATFORMS) -t $(REGISTRY)/$${app%%:*}:$(TAG) \
	    $(if $(PUSH),--push,) $${app##*:} || exit 1; \
	done
endif

# Static binary: no glibc needed at runtime, runs on any Linux of the same arch.
# Built in the Alpine Rust image so the host needs no musl toolchain.
DIST_LTO ?= fat
dist:
	$(ENGINE) build --build-arg LTO=$(DIST_LTO) -f backend/Dockerfile.dist -o type=local,dest=backend/target/dist backend
	@file backend/target/dist/smeltd 2>/dev/null || ls -l backend/target/dist/smeltd

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f
