# Tidal

**A reliable, persistent job scheduler for Rust.**

Tidal brings production-grade job scheduling to the Rust ecosystem — durable, distributed, and observable. Like the tide, your jobs run on time, every time. If you've used Hangfire (.NET), Quartz (Java/C#), Sidekiq (Ruby), Celery (Python), or BullMQ (Node.js), you'll feel at home.

[![Crates.io](https://img.shields.io/crates/v/tidal-sched.svg)](https://crates.io/crates/tidal-sched)
[![Documentation](https://docs.rs/tidal-sched/badge.svg)](https://docs.rs/tidal-sched)
[![License: MIT/Apache-2.0](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue.svg)]()

---

## Why Tidal?

Rust's async ecosystem is powerful, but scheduling jobs reliably — with persistence, retries, distributed locking, and observability — still requires stitching together multiple crates and writing significant glue code. Tidal provides a single, cohesive solution.

### Key Features

- **Cron, interval, and one-off scheduling** with full timezone support
- **Misfire policies** — configurable behaviour when scheduled jobs are missed (skip, fire immediately, catch up)
- **Persistent job storage** — jobs survive process restarts (PostgreSQL, with pluggable backends)
- **Distributed execution** — run multiple instances safely with competing consumers and leader election
- **Retry policies** — fixed, exponential backoff, and custom strategies with dead-letter handling
- **Job uniqueness and deduplication** — prevent duplicate jobs with configurable uniqueness windows
- **Overlap prevention** — ensure a recurring job doesn't re-trigger while the previous run is still executing
- **Named queues with independent concurrency** — route jobs to separate queues with per-queue priority and worker allocation
- **Job progress reporting** — long-running jobs can report progress back to the scheduler and API
- **Observability** — structured logging via `tracing`, OpenTelemetry metrics, and lifecycle event hooks
- **Management API** — built-in HTTP endpoints to inspect, pause, cancel, and retry jobs
- **Cooperative cancellation** — running jobs receive cancellation signals and can shut down gracefully
- **Ergonomic job definition** — define jobs with minimal boilerplate using derive macros

## Quick Start

Add Tidal to your `Cargo.toml`:

```toml
[dependencies]
tidal-sched = "0.1"
tokio = { version = "1", features = ["full"] }
```

### Define a Job

```rust
use tidal::prelude::*;

#[derive(Job, Serialize, Deserialize)]
#[job(
    name = "send_report",
    retries = 3,
    timeout = "30s",
    overlap = false,        // Don't start a new run if the previous one is still executing
)]
struct SendReport {
    customer_id: String,
    report_type: ReportType,
}

#[async_trait]
impl Execute for SendReport {
    async fn execute(&self, ctx: &JobContext) -> JobResult {
        let customers = load_customers(&self.customer_id).await?;

        for (i, customer) in customers.iter().enumerate() {
            // Check for cancellation
            ctx.check_cancelled()?;

            // Report progress
            ctx.report_progress(Progress::fraction(i, customers.len()))
                .await?;

            let report = generate_report(customer, &self.report_type).await?;
            send_email(report).await?;
        }

        Ok(())
    }
}
```

### Configure and Run the Scheduler

```rust
use tidal::prelude::*;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let scheduler = Scheduler::builder()
        .with_storage(PostgresStorage::new("postgres://localhost/tidal").await?)
        .with_queue(Queue::new("default").concurrency(10))
        .with_queue(Queue::new("critical").concurrency(20))
        .with_queue(Queue::new("low-priority").concurrency(2))
        .with_management_api("0.0.0.0:8080")
        .build()
        .await?;

    // Register job types
    scheduler.register::<SendReport>();

    // Schedule a recurring job — every weekday at 8am UTC
    // If the scheduler was down at 8am, fire immediately on recovery
    scheduler
        .schedule::<SendReport>(
            SendReport {
                customer_id: "acme-corp".into(),
                report_type: ReportType::Daily,
            },
            Schedule::cron("0 8 * * MON-FRI", Tz::UTC)
                .misfire_policy(MisfirePolicy::FireNow)
                .queue("critical"),
        )
        .await?;

    // Schedule with a business calendar — skip public holidays
    let holidays = Calendar::new("US-2025")
        .exclude_date(NaiveDate::from_ymd(2025, 12, 25))
        .exclude_date(NaiveDate::from_ymd(2025, 1, 1))
        .exclude_weekends();

    scheduler
        .schedule::<SendReport>(
            SendReport {
                customer_id: "initech".into(),
                report_type: ReportType::Weekly,
            },
            Schedule::cron("0 9 * * MON-FRI", Tz::UTC)
                .with_calendar(holidays)
                .misfire_policy(MisfirePolicy::Skip),
        )
        .await?;

    // Schedule a one-off job — 30 minutes from now
    scheduler
        .schedule::<SendReport>(
            SendReport {
                customer_id: "globex".into(),
                report_type: ReportType::AdHoc,
            },
            Schedule::once_in(Duration::from_secs(1800)),
        )
        .await?;

    // Run the scheduler (blocks until shutdown signal)
    scheduler.run().await?;

    Ok(())
}
```

### Retry Policies

```rust
#[derive(Job, Serialize, Deserialize)]
#[job(
    name = "webhook_delivery",
    retry = "exponential(base = 2s, max = 5m, jitter = true)",
    max_retries = 10,
    dead_letter = true,
)]
struct DeliverWebhook {
    url: String,
    payload: serde_json::Value,
}
```

### Job Uniqueness and Deduplication

Prevent duplicate jobs from being enqueued. Useful when the same job might be triggered by multiple events (e.g. a user clicking a button repeatedly, or multiple webhook deliveries for the same event).

```rust
#[derive(Job, Serialize, Deserialize)]
#[job(
    name = "sync_account",
    unique_for = "5m",          // Only one job with these args can exist in this window
    unique_key = "account_id",  // Uniqueness is based on this field (default: all fields)
)]
struct SyncAccount {
    account_id: String,
    force: bool,
}
```

### Rate Limiting

Control how fast jobs of a given type are processed, useful for respecting third-party API rate limits.

```rust
let scheduler = Scheduler::builder()
    .with_storage(storage)
    // Concurrent: max 5 running at once
    .with_rate_limit(RateLimit::concurrent("meta-api", 5))
    // Window: max 100 per minute
    .with_rate_limit(RateLimit::window("stripe-api", 100, Duration::from_secs(60)))
    // Leaky bucket: 60 per minute, smooth drip
    .with_rate_limit(RateLimit::leaky_bucket("sendgrid-api", 60, Duration::from_secs(60)))
    .build()
    .await?;
```

```rust
#[derive(Job, Serialize, Deserialize)]
#[job(name = "fetch_instagram_posts", rate_limiter = "meta-api")]
struct FetchInstagramPosts {
    account_id: String,
}
```

### Misfire Policies

When the scheduler is offline (or overloaded) and a scheduled job's fire time passes, misfire policies determine what happens on recovery:

```rust
Schedule::cron("0 2 * * *", Tz::UTC)
    // Skip: Don't run missed executions, wait for the next scheduled time
    .misfire_policy(MisfirePolicy::Skip)

Schedule::cron("0 * * * *", Tz::UTC)
    // FireNow: Run one execution immediately, then resume normal schedule
    .misfire_policy(MisfirePolicy::FireNow)

Schedule::cron("*/5 * * * *", Tz::UTC)
    // CatchUp: Run all missed executions sequentially, then resume
    // Use with caution — can cause a burst of executions after downtime
    .misfire_policy(MisfirePolicy::CatchUp { max: 10 })
```

### Workflow Composition

Build complex workflows from simple primitives — chains run sequentially, groups run in parallel, and chords fan out then aggregate.

```rust
use tidal::workflow::*;

// Chain: sequential execution, each job receives the previous job's output
let pipeline = chain![
    FetchData { source: "api".into() },
    TransformData { format: "csv".into() },
    UploadToS3 { bucket: "reports".into() },
];
scheduler.submit(pipeline).await?;

// Group: parallel fan-out
let parallel = group![
    ResizeImage { size: "thumb".into(), image_id: id.clone() },
    ResizeImage { size: "medium".into(), image_id: id.clone() },
    ResizeImage { size: "large".into(), image_id: id.clone() },
];
scheduler.submit(parallel).await?;

// Chord: fan-out, then aggregate when all complete
let chord = chord(
    group![
        AnalyseSentiment { platform: "twitter".into() },
        AnalyseSentiment { platform: "instagram".into() },
        AnalyseSentiment { platform: "facebook".into() },
    ],
    AggregateResults { report_id: report_id.clone() },
);
scheduler.submit(chord).await?;

// Continuation: run a job after a specific job completes
scheduler
    .schedule::<GenerateInvoice>(invoice_data, Schedule::now())
    .await?
    .then::<SendInvoiceEmail>(email_data)
    .await?;
```

### Management API

When enabled, Tidal exposes HTTP endpoints for operational control:

```
GET    /api/jobs                   # List jobs (with filtering and pagination)
GET    /api/jobs/:id               # Get job details, execution history, and progress
POST   /api/jobs/:id/cancel        # Cancel a scheduled or running job
POST   /api/jobs/:id/retry         # Retry a failed job
POST   /api/jobs/:id/pause         # Pause a recurring job
POST   /api/jobs/:id/resume        # Resume a paused job
GET    /api/queues                 # Queue depth and processing stats per queue
POST   /api/queues/:name/pause     # Pause an entire queue
POST   /api/queues/:name/resume    # Resume a paused queue
POST   /api/queues/:name/drain     # Drain all pending jobs from a queue
GET    /api/dead-letters           # List dead-lettered jobs
POST   /api/dead-letters/:id/retry # Requeue a dead-lettered job
GET    /api/health                 # Health check endpoint
GET    /api/metrics                # Prometheus-compatible metrics endpoint
```

### Admin Dashboard

Tidal ships with a built-in web dashboard for managing jobs, queues, and system health. Built with Axum, Askama templates, HTMX, and TailwindCSS, it supports both dark and light themes.

#### Running the Admin UI

**Prerequisites:**

- Docker and Docker Compose (for PostgreSQL)
- Rust stable toolchain

**1. Start PostgreSQL and run migrations:**

```bash
docker compose up -d

# Install sqlx-cli if you haven't already
cargo install sqlx-cli --no-default-features --features postgres

# Run migrations
DATABASE_URL=postgres://tidal:tidal@localhost:5432/tidal_test \
  sqlx migrate run --source tidal-storage-postgres/migrations
```

**2. Run the admin server:**

```rust
use std::sync::Arc;
use tidal_api::create_admin_router;
use tidal_storage_postgres::PostgresStorage;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let storage = PostgresStorage::from_url(
        "postgres://tidal:tidal@localhost:5432/tidal_test"
    ).await?;
    storage.migrate().await?;

    let app = create_admin_router(Arc::new(storage));

    let listener = tokio::net::TcpListener::bind("0.0.0.0:3000").await?;
    println!("Admin UI running at http://localhost:3000/admin");
    axum::serve(listener, app).await?;

    Ok(())
}
```

**3. Open your browser to [http://localhost:3000/admin](http://localhost:3000/admin)**

#### Dashboard Pages

| Route | Page | Description |
|-------|------|-------------|
| `/admin` | Dashboard | Stats overview with live-updating counters and recent jobs |
| `/admin/jobs` | Jobs | Filterable job list by state (scheduled, running, failed, etc.) with pagination |
| `/admin/jobs/:id` | Job Detail | Full job info, JSON payload, execution history, cancel/retry actions |
| `/admin/queues` | Queues | Per-queue stats (enqueued, running, scheduled, failed counts) |
| `/admin/dead-letter` | Dead Letter | Jobs that exhausted all retries, with retry option |
| `/admin/health` | Health | Database connectivity and system status |

The dashboard auto-refreshes via HTMX polling — stats update every 5 seconds, tables every 10 seconds.

#### Rebuilding Frontend Assets

If you modify templates or styles during development:

```bash
cd tidal-api

# Install Node dependencies (first time only)
npm install

# Build CSS (one-time)
npm run build:css

# Or watch for changes during development
npm run watch:css
```

## Storage Backends

| Backend    | Status     | Crate                      |
| ---------- | ---------- | -------------------------- |
| PostgreSQL | ✅ Stable  | `tidal-storage-postgres`   |
| SQLite     | 🚧 Planned | `tidal-storage-sqlite`     |
| Redis      | 🚧 Planned | `tidal-storage-redis`      |

### Implementing a Custom Backend

```rust
#[async_trait]
impl Storage for MyStorage {
    async fn enqueue(&self, job: &StoredJob) -> StorageResult<()> { /* ... */ }
    async fn dequeue(&self, worker_id: &str, queue: &str, limit: usize) -> StorageResult<Vec<StoredJob>> { /* ... */ }
    async fn complete(&self, job_id: &JobId, result: &JobOutcome) -> StorageResult<()> { /* ... */ }
    async fn heartbeat(&self, job_id: &JobId, worker_id: &str) -> StorageResult<()> { /* ... */ }
    async fn acquire_lock(&self, resource: &str, ttl: Duration) -> StorageResult<bool> { /* ... */ }
    async fn check_uniqueness(&self, key: &str, window: Duration) -> StorageResult<bool> { /* ... */ }
    // ... see docs for full trait
}
```

## Observability

Tidal integrates with the `tracing` ecosystem and optionally exports OpenTelemetry metrics.

```rust
let scheduler = Scheduler::builder()
    .with_storage(storage)
    .with_metrics(OpenTelemetryMetrics::new())
    .with_lifecycle_hooks(|hooks| {
        hooks
            .on_job_started(|job| info!(job.id = %job.id, "Job started"))
            .on_job_completed(|job, duration| {
                info!(job.id = %job.id, ?duration, "Job completed")
            })
            .on_job_failed(|job, err| {
                warn!(job.id = %job.id, ?err, "Job failed")
            })
            .on_job_progress(|job, progress| {
                debug!(job.id = %job.id, %progress, "Job progress")
            })
            .on_retry(|job, attempt| {
                info!(job.id = %job.id, attempt, "Retrying job")
            })
            .on_dead_letter(|job| {
                error!(job.id = %job.id, "Job moved to dead letter queue")
            })
            .on_misfire(|job, policy| {
                warn!(job.id = %job.id, ?policy, "Job misfired")
            });
    })
    .build()
    .await?;
```

### Exported Metrics

| Metric                              | Type      | Description                              |
| ----------------------------------- | --------- | ---------------------------------------- |
| `tidal_jobs_enqueued_total`         | Counter   | Total jobs enqueued                      |
| `tidal_jobs_completed_total`        | Counter   | Total jobs completed successfully        |
| `tidal_jobs_failed_total`           | Counter   | Total jobs that failed                   |
| `tidal_jobs_retried_total`          | Counter   | Total retry attempts                     |
| `tidal_jobs_dead_letter_total`      | Counter   | Jobs moved to dead letter                |
| `tidal_jobs_deduplicated_total`     | Counter   | Jobs rejected by uniqueness constraints  |
| `tidal_jobs_misfired_total`         | Counter   | Scheduled jobs that missed their fire time |
| `tidal_jobs_rate_limited_total`     | Counter   | Jobs delayed due to rate limiting        |
| `tidal_job_duration_seconds`        | Histogram | Job execution duration                   |
| `tidal_job_wait_seconds`            | Histogram | Time from enqueue to execution           |
| `tidal_queue_depth`                 | Gauge     | Current queue depth by queue name        |
| `tidal_active_workers`              | Gauge     | Currently active workers by queue        |

### Data Retention

Tidal automatically cleans up completed job records based on configurable retention policies:

```rust
let scheduler = Scheduler::builder()
    .with_storage(storage)
    .with_retention(RetentionPolicy::new()
        .completed(Duration::from_days(7))    // Keep successful jobs for 7 days
        .failed(Duration::from_days(30))      // Keep failed jobs for 30 days
        .dead_letter(Duration::from_days(90)) // Keep dead-lettered jobs for 90 days
        .cleanup_interval(Duration::from_hours(1))) // Run cleanup every hour
    .build()
    .await?;
```

## Architecture

See [ARCHITECTURE.md](./ARCHITECTURE.md) for a full design overview including the storage schema, distributed locking strategy, and scheduler lifecycle.

## Roadmap

### v0.1 — Foundation
- [ ] Core scheduler loop with Tokio
- [ ] Cron, interval, and one-off scheduling
- [ ] PostgreSQL storage backend
- [ ] Configurable retry policies (fixed, exponential, custom)
- [ ] Dead letter queue
- [ ] Misfire policies (Skip, FireNow, CatchUp)
- [ ] Overlap prevention (`DisallowConcurrentExecution`)
- [ ] Cooperative cancellation via `JobContext`
- [ ] `tracing` integration
- [ ] Job derive macro
- [ ] Graceful shutdown with configurable drain timeout
- [ ] Configurable data retention and automatic cleanup

### v0.2 — Distributed & Observable
- [ ] Distributed locking and leader election
- [ ] Worker heartbeats and stale job recovery
- [ ] OpenTelemetry metrics export
- [ ] Management HTTP API
- [ ] Job execution history and audit log
- [ ] Job progress reporting
- [ ] Named queues with independent concurrency
- [ ] Job uniqueness and deduplication

### v0.3 — Workflows & Rate Limiting
- [ ] Workflow composition: chains, groups, chords
- [ ] Continuations (run job B after job A completes)
- [ ] Job batches (atomic group creation with batch-level callbacks)
- [ ] Rate limiting: concurrent, window, and leaky bucket strategies
- [ ] Queue-level pause/resume

### v0.4 — Ecosystem
- [ ] SQLite storage backend
- [ ] Redis storage backend
- [ ] Business calendars and exclusion schedules
- [ ] Priority queues (within a queue)
- [ ] Web dashboard (optional feature)
- [ ] Comprehensive benchmarks
- [ ] `stable` storage schema with migration tooling

## Comparison

| Feature                        | Tidal       | tokio-cron | apalis  | Hangfire | Quartz.NET | Sidekiq  | Celery  | BullMQ  |
| ------------------------------ | ----------- | ---------- | ------- | -------- | ---------- | -------- | ------- | ------- |
| Persistent storage             | ✅          | ❌         | ✅      | ✅       | ✅         | ✅       | ✅      | ✅      |
| Distributed execution          | ✅          | ❌         | Partial | ✅       | ✅         | ✅       | ✅      | ✅      |
| Retry with backoff             | ✅          | ❌         | ✅      | ✅       | Via code   | ✅       | ✅      | ✅      |
| Dead letter queue              | ✅          | ❌         | ❌      | ✅       | ❌         | ✅       | ❌      | ❌      |
| Misfire policies               | ✅          | ❌         | ❌      | ❌       | ✅         | ❌       | ❌      | ❌      |
| Overlap prevention             | ✅          | ❌         | ❌      | ❌       | ✅         | Ent      | ❌      | ❌      |
| Job uniqueness                 | ✅          | ❌         | ❌      | ❌       | ❌         | Ent      | ❌      | ✅      |
| Workflow composition           | Planned     | ❌         | ❌      | Pro      | ❌         | Pro      | ✅      | ✅      |
| Rate limiting                  | Planned     | ❌         | ❌      | ❌       | ❌         | Ent      | Via ext | ✅      |
| Named queues                   | ✅          | ❌         | ✅      | ✅       | ✅         | ✅       | ✅      | ✅      |
| Progress reporting             | ✅          | ❌         | ❌      | ✅       | ❌         | ❌       | ✅      | ✅      |
| Business calendars             | Planned     | ❌         | ❌      | ❌       | ✅         | ❌       | ❌      | ❌      |
| Management API / Dashboard     | ✅          | ❌         | ❌      | ✅       | Via plugin | ✅       | Flower  | Board   |
| OpenTelemetry                  | ✅          | ❌         | ✅      | Via plugin | ❌      | ❌       | ❌      | ❌      |
| Cron scheduling                | ✅          | ✅         | ✅      | ✅       | ✅         | Ent      | ✅      | ✅      |
| Cooperative cancellation       | ✅          | ❌         | ❌      | ✅       | ❌         | ❌       | ✅      | ❌      |

Key: **Ent** = Enterprise/paid tier, **Pro** = Pro/paid tier, **Via ext** = via third-party extension

## Contributing

Contributions are welcome! Please see [CONTRIBUTING.md](./CONTRIBUTING.md) for guidelines.

**Good first issues** are tagged in the issue tracker — these are ideal starting points for new contributors.

### Development Setup

```bash
# Clone the repo
git clone https://github.com/yourorg/tidal.git
cd tidal

# Start a local PostgreSQL instance
docker compose up -d

# Run the test suite
cargo test --workspace

# Run the example scheduler
cargo run --example basic_scheduler
```

#### Running the Admin UI locally

```bash
# Build the admin CSS
cd tidal-api
npm install
npm run build:css

# Run the admin server (from the repo root)
cd ..
cargo run --example admin_server
```

#### Building and serving the website

```bash
cd website
npm install
npm run build
npx serve dist
```

This builds the TailwindCSS styles, copies assets into `dist/`, and serves the site locally (typically at http://localhost:3000).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT License](LICENSE-MIT) at your option.
