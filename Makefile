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

test: ## Run all tests (integration tests need Docker)
	uv run pytest -q
