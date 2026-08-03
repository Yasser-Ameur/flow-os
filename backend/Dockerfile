# syntax=docker/dockerfile:1

# ---------------------------------------------------------------------------
# FlowForge backend image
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

# Copy sources.
COPY backend/src backend/src
COPY sdk/src sdk/src

# Install workspace members without development dependencies.
RUN uv sync --frozen --no-dev

FROM ghcr.io/astral-sh/uv:python3.13-bookworm-slim AS runtime

ENV PYTHONUNBUFFERED=1 \
    PATH="/app/.venv/bin:$PATH"

WORKDIR /app

COPY --from=builder /app/.venv /app/.venv

EXPOSE 8000

CMD ["uvicorn", "flowforge.presentation.main:app", "--host", "0.0.0.0", "--port", "8000"]
