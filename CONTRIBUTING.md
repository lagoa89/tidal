# Contributing to Tidal

Thanks for your interest in contributing to Tidal! This project aims to bring production-grade job scheduling to the Rust ecosystem, and community contributions are essential to making that happen.

## Getting Started

### Prerequisites

- Rust stable (latest)
- Docker and Docker Compose (for running PostgreSQL locally)
- PostgreSQL 15+ (if running natively instead of Docker)

### Setup

```bash
git clone https://github.com/yourorg/tidal.git
cd tidal

# Start PostgreSQL
docker compose up -d

# Install sqlx-cli (needed for managing database migrations)
cargo install sqlx-cli --no-default-features --features postgres

# Run database migrations
DATABASE_URL=postgres://tidal:tidal@localhost:5432/tidal_test \
  sqlx migrate run --source tidal-storage-postgres/migrations

# Run all tests
cargo test --workspace

# Run tests for a specific crate
cargo test -p tidal-core

# Run with logging
RUST_LOG=tidal=debug cargo run --example basic_scheduler
```

You can also set `DATABASE_URL` in a `.env` file (see `.env.example`) instead of passing it inline.

To reset the database: `docker compose down -v && docker compose up -d`, then re-run migrations.

## How to Contribute

### Reporting Bugs

Open an issue with:
- A clear description of the bug
- Steps to reproduce
- Expected vs actual behaviour
- Rust version (`rustc --version`) and OS

### Suggesting Features

Open a discussion thread first. We'd like to understand the use case before committing to an approach. Features that align with the [roadmap](./README.md#roadmap) are most likely to be accepted.

### Pull Requests

1. **Fork and branch** — create a feature branch from `main`.
2. **Keep PRs focused** — one feature or fix per PR. Large refactors should be discussed in an issue first.
3. **Write tests** — all new functionality should have tests. Bug fixes should include a regression test.
4. **Update docs** — if your change affects the public API, update the doc comments and README as needed.
5. **Run CI locally** — `cargo fmt --check`, `cargo clippy --workspace`, and `cargo test --workspace` should all pass.

### Commit Messages

Use conventional commits:

```
feat(core): add exponential backoff with jitter
fix(postgres): handle connection pool exhaustion during dequeue
docs: add distributed deployment example
test(core): add retry policy edge case tests
```

## Architecture Overview

See [ARCHITECTURE.md](./ARCHITECTURE.md) for the full design. Key things to know:

- **`tidal-core`** contains the traits and engine — most logic lives here.
- **Storage backends** are separate crates implementing the `Storage` trait.
- **The macro crate** (`tidal-macros`) is a proc-macro crate and has its own compilation constraints.

## Good First Issues

Look for issues labelled `good-first-issue`. These are:

- Well-scoped with clear acceptance criteria
- Don't require deep knowledge of the codebase
- Have a mentor available to help

Examples of good first contributions:
- Adding a new retry strategy
- Improving error messages
- Adding integration tests for edge cases
- Documentation improvements
- Adding examples

## Code Style

- Follow standard `rustfmt` formatting (default config).
- Use `clippy` — treat warnings as errors.
- Prefer explicit error handling over `.unwrap()` in library code (tests are fine).
- Use `thiserror` for error types in library crates, `anyhow` in examples.
- Doc comments on all public items. Include examples for non-trivial APIs.

## Testing

### Unit Tests

Live alongside the source code in `#[cfg(test)]` modules.

### Integration / E2E Tests

Located in each crate's `tests/` directory. These require a running PostgreSQL instance and applied migrations.

```bash
# 1. Start PostgreSQL (if not already running)
docker compose up -d

# 2. Run migrations
DATABASE_URL=postgres://tidal:tidal@localhost:5432/tidal_test \
  sqlx migrate run --source tidal-storage-postgres/migrations

# 3. Run the E2E tests against PostgreSQL
DATABASE_URL=postgres://tidal:tidal@localhost:5432/tidal_test \
  cargo test -p tidal-storage-postgres --test postgres_integration

# Run a single test with visible output
DATABASE_URL=postgres://tidal:tidal@localhost:5432/tidal_test \
  cargo test -p tidal-storage-postgres --test postgres_integration test_full_job_lifecycle -- --nocapture

# Run all integration tests marked #[ignore] across the workspace
cargo test --workspace -- --ignored
```

Use `--nocapture` to see `println!` output tracing jobs through their lifecycle in the database.

### Testing Storage Backends

A shared test suite in `tidal-core` can be run against any `Storage` implementation:

```rust
#[cfg(test)]
mod tests {
    use tidal_core::storage::test_suite;

    #[tokio::test]
    async fn postgres_passes_storage_suite() {
        let storage = setup_test_postgres().await;
        test_suite::run_all(&storage).await;
    }
}
```

## Release Process

Tidal uses workspace-level versioning. All crates in the workspace share the same version number. Releases are cut from `main` and published to crates.io.

## Code of Conduct

Be kind, be constructive, assume good intent. We're all here to make Rust's ecosystem better.
