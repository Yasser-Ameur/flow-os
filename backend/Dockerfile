# syntax=docker/dockerfile:1

# ---------------------------------------------------------------------------
# FlowOS backend image
# Builds the `flowforge` package and its `flowforge-sdk` dependency into a
# minimal runtime image using uv.
# ---------------------------------------------------------------------------

FROM ghcr.io/astral-sh/uv:python3.13-bookworm-slim AS builder

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

WORKDIR /app

# Copy workspace manifests first to leverage Docker layer caching.
COPY pyproject.toml uv.lock ./
COPY backend/pyproject.toml backend/pyproject.toml
COPY sdk/pyproject.toml sdk/pyproject.toml
COPY contracts/pyproject.toml contracts/pyproject.toml
COPY examples/minigoogle_nodes/pyproject.toml examples/minigoogle_nodes/pyproject.toml

# Copy sources.
COPY backend/src backend/src
COPY sdk/src sdk/src
COPY contracts/src contracts/src
COPY examples/minigoogle_nodes/src examples/minigoogle_nodes/src

# Copy the Alembic migration environment so the runtime image can run
# `alembic upgrade head` against the configured database at startup.
COPY backend/alembic.ini /app/alembic.ini
COPY backend/migrations /app/migrations

# Install workspace members without development dependencies.
RUN uv sync --frozen --no-dev

FROM ghcr.io/astral-sh/uv:python3.13-bookworm-slim AS runtime

ENV PYTHONUNBUFFERED=1 \
    PATH="/app/.venv/bin:$PATH"

WORKDIR /app

COPY --from=builder /app/.venv /app/.venv

EXPOSE 8000

# Apply pending migrations, then serve the API. `alembic upgrade head` is
# idempotent, so restarts and multi-replica deploys are safe.
CMD ["sh", "-c", "alembic upgrade head && uvicorn flowforge.presentation.main:app --host 0.0.0.0 --port 8000"]
