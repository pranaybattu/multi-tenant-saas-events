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
