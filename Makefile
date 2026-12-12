.DEFAULT_GOAL := help

help: ## Show this help
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-12s %s\n", $$1, $$2}'

install: ## Install dependencies and git hooks
	uv sync
	uv run pre-commit install

lint: ## Format check, lint and type check
	uv run ruff format --check
	uv run ruff check
	uv run mypy src

fmt: ## Auto-format and fix lint
	uv run ruff format
	uv run ruff check --fix

# Docker Desktop on macOS does not create /var/run/docker.sock; point testcontainers at its socket.
DESKTOP_SOCK := $(HOME)/.docker/run/docker.sock
test: ## Run all tests (integration tests need Docker)
	$(if $(wildcard $(DESKTOP_SOCK)),DOCKER_HOST=unix://$(DESKTOP_SOCK) TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock) uv run pytest -q

migrate: ## Apply migrations (needs MIGRATION_DATABASE_URL, the schema owner)
	uv run alembic upgrade head

up: ## Build and start the local stack, wait until healthy
	docker compose up -d --build --wait

down: ## Stop the stack (keeps data volumes)
	docker compose down

nuke: ## Stop the stack and DELETE its data volumes (Postgres, Kafka)
	docker compose down -v

logs: ## Follow logs of all services
	docker compose logs -f --tail=100

ps: ## Show service status
	docker compose ps -a

psql: ## psql into the primary as the schema owner
	docker compose exec postgres-primary psql -U postgres -d usage

# Seeding and load testing (see README). Owner URL defaults to the compose primary.
seed loadtest-%: export MIGRATION_DATABASE_URL ?= postgresql://postgres:postgres@localhost:5432/usage
EVENTS ?= 50000000
TENANTS ?= 1000
DAYS ?= 90
JOBS ?= 8
seed: ## Bulk-load synthetic data (EVENTS TENANTS DAYS JOBS; SEED_ARGS=--truncate to replace)
	uv run python -m scripts.seed --events $(EVENTS) --tenants $(TENANTS) --days $(DAYS) --jobs $(JOBS) $(SEED_ARGS)

LOADTESTS := reads steady peak whale replay check
$(addprefix loadtest-,$(LOADTESTS)): loadtest-%:
	loadtest/run.sh $*
loadtest-reads: ## k6 reads only (READ_RATE, DURATION=5m)
loadtest-steady: ## 116 ev/s + reads for 30m, then consistency check (DURATION, RATE)
loadtest-peak: ## 1,200 ev/s + reads for 15m, then consistency check (DURATION, RATE)
loadtest-whale: ## Hold tenant 1 for BACKLOG=1h, release, measure catch-up (CATCHUP=30m)
loadtest-replay: ## Rewind consumer group REWIND=PT1H; totals must not change
loadtest-check: ## Raw vs rollup totals per tenant and UTC day; exits 1 on drift
