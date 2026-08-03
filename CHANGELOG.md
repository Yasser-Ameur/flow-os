# Changelog

All notable changes to FlowForge are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Repository scaffolding and documentation.
  - MIT license, README, contributing guide, code of conduct, security policy,
    changelog, and roadmap.
  - CI skeleton with GitHub Actions.
- Tooling and quality gates.
  - uv workspace for `backend` and `flowforge-sdk` with a single lockfile.
  - Ruff formatting/linting, mypy strict, pytest with 95%+ coverage.
  - Frontend scaffold: Vite, React, TypeScript, Tailwind.
  - Makefile, docker-compose stack (PostgreSQL, Redis, API), and Dockerfiles.
  - Liveness and readiness endpoints with tests.
- **(Planned)** Domain: workflow aggregate, nodes, edges, graph validation,
  retry/timeout policies, RBAC.
- **(Planned)** Compiler and execution engine with parallel batch planning,
  conditional branches, loops, retries, timeouts, cancellation, checkpointing,
  replay, and resume.
- **(Planned)** `flowforge-sdk` with `BaseNode`, `NodeContext`, `NodeResult`, and
  entry-point-based plugin discovery.
- **(Planned)** Scheduler (manual, cron, webhook) decoupled from execution.
- **(Planned)** Persistence, authentication (JWT/OAuth2/Argon2), observability,
  REST API, WebSockets, and the React frontend.

## [0.1.0] - Planned

First public release. Scope and release date to be finalized on the roadmap.
