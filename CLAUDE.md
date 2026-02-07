# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Tidal is a persistent, distributed job scheduler for Rust. It targets the same problem space as Hangfire (.NET), Quartz (Java), Sidekiq (Ruby), Celery (Python), and BullMQ (Node.js). Built on Tokio and PostgreSQL.

**Current status:** Early stage — workspace crates are scaffolded with core trait definitions and stubs, but implementations have not been written yet. The `Storage` trait, `Execute` trait, error types, and type definitions are in place. An `InMemoryStorage` backend exists for testing.

## Build & Development Commands

```bash
# Start PostgreSQL (required for integration tests and storage backend)
docker compose up -d

# Build all crates
cargo build --workspace

# Run all tests
cargo test --workspace

# Run tests for a specific crate
cargo test -p tidal-core

# Run integration tests (require running PostgreSQL)
cargo test --workspace -- --ignored

# Lint
cargo fmt --check
cargo clippy --workspace

# Run only unit tests (no DB required)
cargo test --workspace --lib

# Run a single test by name
cargo test -p tidal-core -- test_name

# Run tests with logging output
RUST_LOG=tidal=debug cargo test --workspace -- --nocapture

# Run with debug logging
RUST_LOG=tidal=debug cargo run --example basic_scheduler
```

## Architecture

### Workspace Structure (Cargo workspace, resolver v2)

- **`tidal/`** — Main crate. Re-exports from `tidal-core` with feature-gated convenience API. Entry point for users (`use tidal::prelude::*`).
- **`tidal-core/`** — Core engine: traits (`Job`, `Execute`, `Storage`), scheduler loop, worker pool, retry policies, queue management, cancellation, misfire handling, overlap prevention, uniqueness, rate limiting, progress reporting, lifecycle hooks, metrics. Most logic lives here.
- **`tidal-macros/`** — Proc-macro crate providing `#[derive(Job)]` and `#[job(...)]` attribute macros for ergonomic job definition.
- **`tidal-storage-postgres/`** — PostgreSQL `Storage` trait implementation using `sqlx`. Uses `SELECT ... FOR UPDATE SKIP LOCKED` for competing consumers, `pg_advisory_lock` for distributed locking and leader election. Contains SQL migrations.
- **`tidal-api/`** — Optional HTTP management API built on Axum. Routes for job CRUD, queue management, dead letter inspection, health checks, and Prometheus metrics.
- **`tidal-test-support/`** — Test utilities (not published). `InMemoryStorage`, `JobBuilder`, test tracing setup. Used as a dev-dependency by all other crates.

### Key Design Decisions

- **Tokio-specific** — no runtime-agnostic abstractions. Uses `tokio::sync`, `tokio::time`, Tokio task model directly.
- **PostgreSQL first** — leverages `SKIP LOCKED` and advisory locks. Users don't need Redis for scheduling.
- **JSONB for job data** — enables SQL querying of job parameters and human-readable inspection.
- **At-least-once execution** — correctness over performance; never silently drops work.
- **Misfire policies and overlap prevention in v0.1** — these are correctness/safety features, not optional extras.

### Job Lifecycle States

`Scheduled → Enqueued → Running → Completed | Retrying → Failed → DeadLetter | Cancelled | Skipped`

### Core Abstractions

- **`Storage` trait** (`tidal-core/src/storage.rs`) — backend abstraction covering job CRUD, dequeue, locking, heartbeats, uniqueness, rate limiting, progress, maintenance. New backends implement this trait.
- **`Execute` trait** — async job execution with `JobContext` providing cancellation tokens and progress reporting.
- **`JobError` enum** — categorized as `Transient` (retry), `Permanent` (dead letter), `RateLimited` (retry after duration), `Timeout`, or `Cancelled`.

### Scheduler Loop

Adaptive polling: 100ms base → 2x backoff to 5s max when idle, resets on work found, wakes immediately on new enqueue.

## Code Style

- Standard `rustfmt` (default config)
- `clippy` warnings treated as errors
- `thiserror` for library error types, `anyhow` in examples only
- No `.unwrap()` in library code (tests are fine)
- Conventional commits: `feat(core):`, `fix(postgres):`, `docs:`, `test(core):`

## Key Dependencies

- **tokio** (async runtime), **async-trait**
- **sqlx 0.8** (PostgreSQL, with `runtime-tokio`, `postgres`, `uuid`, `chrono`, `json` features)
- **serde/serde_json** (serialization), **chrono** (time), **cron 0.13** (cron parsing)
- **axum 0.8** (management API), **uuid** (job IDs)
- **tracing/tracing-subscriber** (structured logging), **opentelemetry 0.27** (metrics)
- **thiserror 2**, **anyhow 1** (error handling)

## Database & Migrations

Tidal uses `sqlx` with `sqlx-cli` for managing PostgreSQL migrations. All migration files live in `tidal-storage-postgres/migrations/`, not the workspace root.

### Tooling

```bash
cargo install sqlx-cli --no-default-features --features postgres
```

### Starting the database

```bash
docker compose up -d   # PostgreSQL 16 via docker-compose.yml
```

### DATABASE_URL

```
postgres://tidal:tidal@localhost:5432/tidal_test
```

Set this via the `DATABASE_URL` environment variable or a `.env` file (see `.env.example`).

### Common commands

Always pass `--source tidal-storage-postgres/migrations` — migrations are not in the workspace root.

```bash
# Run existing migrations
DATABASE_URL=postgres://tidal:tidal@localhost:5432/tidal_test \
  sqlx migrate run --source tidal-storage-postgres/migrations

# Create a new reversible migration (generates up/down pair)
sqlx migrate add -r <name> --source tidal-storage-postgres/migrations

# Revert the last migration
DATABASE_URL=postgres://tidal:tidal@localhost:5432/tidal_test \
  sqlx migrate revert --source tidal-storage-postgres/migrations

# Check migration status
DATABASE_URL=postgres://tidal:tidal@localhost:5432/tidal_test \
  sqlx migrate info --source tidal-storage-postgres/migrations
```

### Migration naming convention

Files are named `YYYYMMDDHHMMSS_description.sql` (e.g. `20240101000000_initial_schema.sql`). The `sqlx migrate add` command generates the timestamp prefix automatically.

### Resetting the database for testing

```bash
docker compose down -v && docker compose up -d
```

This wipes the PostgreSQL volume. Re-run migrations afterwards.

## Rust Version

MSRV: 1.75, edition 2021.

## Testing Philosophy and Practices

### Test-First Development

Write tests before or alongside implementation. The core traits (`Storage`, `Execute`) define contracts — write tests against the trait first using `InMemoryStorage`, then implement the real logic. Every new feature or bug fix should include a test that would have caught the issue.

### Test Tiers

**Tier 1 — Unit tests** (inline `#[cfg(test)]` modules):
- Use `InMemoryStorage` from `tidal-test-support` as the storage backend.
- Use `#[tokio::test(start_paused = true)]` for any test involving time (delays, intervals, timeouts). This lets you advance time instantly with `tokio::time::advance()`.
- No external dependencies (no database, no network).
- Run with: `cargo test --workspace --lib`

**Tier 2 — Integration tests** (`tests/` directories):
- Use `#[sqlx::test]` with fixtures from `tidal-storage-postgres/fixtures/` for database tests.
- Use the Axum `.oneshot()` pattern for HTTP API tests (no real server needed).
- Require a running PostgreSQL instance (`docker compose up -d`).
- Run with: `cargo test --workspace`

**Tier 3 — End-to-end tests** (`tidal/tests/`, marked `#[ignore]`):
- Full scheduler lifecycle: start scheduler, enqueue jobs, verify completion.
- Require PostgreSQL.
- Run with: `cargo test --workspace -- --ignored`

### Testability Patterns

- **Generic `<S: Storage>` parameters** — all components accept a generic storage type, not trait objects. This allows using `InMemoryStorage` in tests without boxing overhead.
- **`InMemoryStorage`** is the primary test double. It implements the full `Storage` trait with `Arc<RwLock<HashMap>>` internals. Prefer it over mocks for most tests.
- **`mockall`** — use only when you need to verify specific interactions (e.g., "was `heartbeat()` called exactly 3 times?"). Don't use it as a general-purpose storage replacement.
- **`JobBuilder`** — use `tidal_test_support::fixtures::JobBuilder` to construct test jobs with sensible defaults. Only specify the fields your test cares about.
- **Paused time** — use `#[tokio::test(start_paused = true)]` for deterministic time-dependent tests. Avoid `tokio::time::sleep()` in tests without paused time.
