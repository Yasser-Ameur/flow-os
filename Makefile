# FlowForge development Makefile
# Targets are designed for POSIX environments (CI, macOS, Linux).
# Use `uv` (and npm) for a fully reproducible build.

.PHONY: help install dev-api dev-frontend format lint typecheck test coverage check clean docker-up docker-down

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

install: ## Install backend, SDK, and frontend dependencies
	uv sync --all-packages
	cd frontend && npm install

dev-api: ## Run the API with hot reload
	uv run --package flowforge uvicorn flowforge.presentation.main:app --reload --host 0.0.0.0 --port 8000

dev-frontend: ## Run the frontend dev server
	cd frontend && npm run dev

format: ## Format all Python sources with Ruff
	uv run --package flowforge ruff format .

lint: ## Lint all Python sources with Ruff
	uv run --package flowforge ruff check .

typecheck: ## Type-check the backend and SDK with mypy (strict)
	uv run --package flowforge mypy

test: ## Run the test suite
	uv run --package flowforge pytest

coverage: ## Run tests with coverage enforcement (95%)
	uv run --package flowforge pytest --cov --cov-fail-under=95

check: format lint typecheck test ## Run every quality gate

clean: ## Remove generated artifacts and virtual environments
	rm -rf .venv frontend/node_modules frontend/dist .pytest_cache .mypy_cache .ruff_cache backend/src/*.egg-info sdk/src/*.egg-info

docker-up: ## Start the full stack with Docker Compose
	docker compose up --build -d

docker-down: ## Stop the Docker Compose stack
	docker compose down
