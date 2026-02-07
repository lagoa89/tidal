# Architecture

This document describes the internal architecture of Tidal, including component responsibilities, the storage model, distributed execution strategy, and key design decisions.

## Design Principles

1. **Correctness over performance.** Jobs must execute at-least-once. We never silently drop work.
2. **Batteries included, but swappable.** Ship with sensible defaults (PostgreSQL, Tokio) but allow replacing core components via traits.
3. **Observability is not optional.** Every state transition emits structured events. If something goes wrong in production, you should be able to trace exactly what happened.
4. **Minimal surprise for enterprise developers.** Developers coming from Hangfire, Quartz, Sidekiq, or Celery should recognise the concepts immediately.

## Crate Structure

```
tidal/
├── Cargo.toml                     # Workspace root
├── README.md
├── ARCHITECTURE.md
│
├── tidal/                          # Main crate — re-exports and convenience API
│   ├── Cargo.toml
│   └── src/
│       └── lib.rs                  # pub use tidal_core::*; feature-gated re-exports
│
├── tidal-core/                     # Core traits, types, and scheduler engine
│   ├── Cargo.toml
│   └── src/
│       ├── lib.rs
│       ├── job.rs                  # Job, Execute, and JobContext traits
│       ├── schedule.rs             # Schedule types (cron, interval, once)
│       ├── misfire.rs              # Misfire policy definitions and evaluation
│       ├── calendar.rs             # Business calendar and exclusion schedules
│       ├── scheduler.rs            # Scheduler builder and main run loop
│       ├── worker.rs               # Worker pool and job execution
│       ├── queue.rs                # Named queue configuration and management
│       ├── retry.rs                # Retry policies and backoff strategies
│       ├── uniqueness.rs           # Job deduplication logic
│       ├── rate_limit.rs           # Rate limiting strategies
│       ├── progress.rs             # Job progress reporting
│       ├── cancellation.rs         # Cooperative cancellation tokens
│       ├── retention.rs            # Data retention and cleanup policies
│       ├── storage.rs              # Storage trait definition
│       ├── locking.rs              # Distributed lock trait
│       ├── lifecycle.rs            # Lifecycle hooks and event system
│       ├── metrics.rs              # Metrics trait and OpenTelemetry impl
│       └── error.rs                # Error types
│
├── tidal-workflow/                  # Workflow composition primitives
│   ├── Cargo.toml
│   └── src/
│       ├── lib.rs
│       ├── chain.rs                # Sequential execution
│       ├── group.rs                # Parallel fan-out
│       ├── chord.rs                # Fan-out with aggregation callback
│       ├── batch.rs                # Atomic batch creation with callbacks
│       └── continuation.rs         # Job-to-job continuations
│
├── tidal-macros/                   # Derive macros for job definition
│   ├── Cargo.toml
│   └── src/
│       └── lib.rs                  # #[derive(Job)] and #[job(...)] attribute macro
│
├── tidal-storage-postgres/         # PostgreSQL storage backend
│   ├── Cargo.toml
│   ├── migrations/                 # SQL migration files
│   └── src/
│       ├── lib.rs
│       ├── storage.rs              # Storage trait implementation
│       ├── locking.rs              # pg_advisory_lock-based distributed locks
│       └── queries.rs              # Prepared SQL queries
│
├── tidal-api/                      # Optional HTTP management API
│   ├── Cargo.toml
│   └── src/
│       ├── lib.rs
│       ├── routes.rs               # Axum route handlers
│       └── models.rs               # API request/response types
│
└── examples/
    ├── basic_scheduler.rs          # Minimal working example
    ├── multi_queue.rs              # Named queues with different concurrency
    ├── rate_limited.rs             # Rate limiting for external API calls
    ├── workflow.rs                 # Chain, group, and chord examples
    ├── distributed.rs              # Multi-instance example with Docker Compose
    └── custom_storage.rs           # Implementing a custom storage backend
```

## Core Components

### Job System

A **job** in Tidal has two parts:

1. **Job data** — a serialisable struct containing the parameters needed to execute the work. Must implement `Serialize + Deserialize + Send + Sync + 'static`.
2. **Execute implementation** — the async function that performs the actual work, receiving a `JobContext` that provides cancellation, progress reporting, and metadata access.

```
┌──────────────────────────────────────────────────────┐
│                    Job Lifecycle                      │
│                                                      │
│  Scheduled ──→ Enqueued ──→ Running ──→ Completed    │
│      │             │           │                     │
│      │             │           ├──→ Retrying ──┐     │
│      │             │           │               │     │
│      │             │           │    ┌──────────┘     │
│      │             │           │    ▼                 │
│      │             │           └──→ Failed            │
│      │             │                 │                │
│      │             │                 ▼                │
│      │             │           Dead Letter            │
│      │             │                                  │
│      ├─(misfire)──→│                                  │
│      │             └──────→ Cancelled                 │
│      │                                               │
│      └──(overlap)──→ Skipped                         │
└──────────────────────────────────────────────────────┘
```

**Job States:**

| State        | Description                                                        |
| ------------ | ------------------------------------------------------------------ |
| `Scheduled`  | Job is registered with a future execution time or cron expression  |
| `Enqueued`   | Job is ready to be picked up by a worker                           |
| `Running`    | Job has been claimed by a worker and is executing                  |
| `Completed`  | Job completed successfully                                         |
| `Retrying`   | Job failed but has remaining retry attempts                        |
| `Failed`     | Job exhausted all retries                                          |
| `DeadLetter` | Failed job moved to dead letter queue for manual inspection        |
| `Cancelled`  | Job was cancelled by the user or system                            |
| `Skipped`    | A scheduled occurrence was skipped (overlap prevention or calendar exclusion) |

### JobContext

The `JobContext` is the primary interface between a running job and the scheduler. It provides:

```rust
pub struct JobContext {
    // Identity
    pub job_id: JobId,
    pub job_type: String,
    pub attempt: u32,
    pub queue: String,

    // Cancellation
    cancellation_token: CancellationToken,

    // Progress
    progress_sender: ProgressSender,

    // Metadata (read-only)
    pub scheduled_at: DateTime<Utc>,
    pub started_at: DateTime<Utc>,
    pub worker_id: String,
}

impl JobContext {
    /// Check if cancellation has been requested.
    /// Returns Err(JobError::Cancelled) if so.
    pub fn check_cancelled(&self) -> Result<(), JobError> { /* ... */ }

    /// Get a future that resolves when cancellation is requested.
    /// Useful with tokio::select! for async cancellation.
    pub fn cancelled(&self) -> impl Future<Output = ()> { /* ... */ }

    /// Report progress on this job (0.0 to 1.0, or a custom message).
    pub async fn report_progress(&self, progress: Progress) -> Result<(), JobError> { /* ... */ }
}
```

**Cooperative cancellation pattern:**

```rust
async fn execute(&self, ctx: &JobContext) -> JobResult {
    for batch in self.data.chunks(100) {
        // Option A: Explicit check
        ctx.check_cancelled()?;
        process_batch(batch).await?;

        // Option B: Race with cancellation
        tokio::select! {
            result = long_running_operation() => { result?; }
            _ = ctx.cancelled() => { return Err(JobError::Cancelled); }
        }
    }
    Ok(())
}
```

### Misfire Policies

When a scheduled job's fire time passes without execution (scheduler offline, overloaded, etc.), the misfire policy determines recovery behaviour.

```rust
pub enum MisfirePolicy {
    /// Don't run missed executions. Calculate the next future fire time
    /// and resume from there. Best for: cache warming, non-critical periodic tasks.
    Skip,

    /// Run one execution immediately, then resume the normal schedule.
    /// Best for: daily reports, data syncs where only the latest run matters.
    FireNow,

    /// Run all missed executions sequentially, then resume.
    /// The `max` field caps how many catch-up executions are allowed.
    /// Best for: audit logs, financial reconciliation where every run matters.
    CatchUp { max: u32 },
}
```

**Misfire detection:** On startup, the scheduler queries for all recurring jobs where `next_run_at < now()`. For each, it evaluates the misfire policy and either:
- Updates `next_run_at` to the next future occurrence (Skip)
- Immediately enqueues one job and updates `next_run_at` (FireNow)
- Calculates all missed occurrences up to `max`, enqueues them sequentially, then updates `next_run_at` (CatchUp)

The `misfire_threshold` (default: 60 seconds) determines how late a trigger can be before it's considered misfired vs. simply being picked up slightly late by a busy scheduler.

### Overlap Prevention

When `overlap = false` is set on a job, the scheduler guarantees that at most one instance of that job definition is running at any time across all scheduler instances.

**Implementation:** Before enqueuing a new occurrence of an overlap-protected recurring job, the scheduler checks:
1. Is there an existing job of this type + schedule in `Running` state?
2. If yes, skip this occurrence and set state to `Skipped`, log it, and emit the `on_overlap_skipped` lifecycle hook.

This uses the distributed locking mechanism — an advisory lock keyed on `(job_type, schedule_id)` is held for the duration of execution. The lock is released on completion, failure, or timeout.

### Named Queues

Jobs are routed to named queues, each with independent concurrency limits and optional priority weighting.

```rust
pub struct QueueConfig {
    pub name: String,
    pub concurrency: usize,        // Max concurrent workers for this queue
    pub weight: u32,               // Relative priority vs other queues (default: 1)
    pub paused: bool,              // Whether the queue is accepting new work
    pub rate_limiters: Vec<String>, // Rate limiters applied to jobs in this queue
}
```

**Queue selection:** Workers are assigned to queues. A single scheduler instance can service multiple queues with different concurrency settings. When a worker becomes available, it polls queues in weighted order — a queue with weight 3 is polled 3x as often as weight 1.

**Queue-level pause/resume:** Pausing a queue stops new jobs from being dequeued but allows in-flight jobs to complete. The management API exposes `POST /api/queues/:name/pause` and `POST /api/queues/:name/resume`.

### Job Uniqueness and Deduplication

Uniqueness prevents duplicate jobs from coexisting in the system within a configurable time window.

```rust
pub struct UniquenessConfig {
    pub window: Duration,           // How long the uniqueness constraint is enforced
    pub key_fields: Vec<String>,    // Which job data fields form the uniqueness key
    pub scope: UniquenessScope,     // Queue-scoped or global
}

pub enum UniquenessScope {
    Queue,   // Unique within the same queue
    Global,  // Unique across all queues
}
```

**Implementation:** A uniqueness key is computed as `hash(job_type, key_fields_values)`. On enqueue:
1. Check if a key exists in the `tidal_unique_locks` table with `expires_at > now()`.
2. If yes, reject the job and emit `on_deduplicated` lifecycle hook.
3. If no, insert the key with `expires_at = now() + window` and proceed with enqueue.
4. The lock is automatically cleaned up after expiry.

This is implemented as an atomic `INSERT ... ON CONFLICT DO NOTHING` + check in PostgreSQL.

### Rate Limiting

Rate limiters control execution throughput to protect external services.

```rust
pub enum RateLimitStrategy {
    /// At most N jobs executing concurrently across all scheduler instances.
    /// When limit is reached, excess jobs are re-enqueued with backoff.
    Concurrent { max: u32 },

    /// At most N job completions per time window.
    /// E.g., 100 per minute. Resets at window boundaries.
    Window { max: u32, period: Duration },

    /// Smooth rate limiting. Tokens refill at a steady rate.
    /// E.g., 60 per minute = 1 per second, with a burst capacity of `max`.
    LeakyBucket { max: u32, period: Duration },
}
```

**When a job is rate-limited:**
1. The job is not failed — it is returned to `Enqueued` state.
2. A backoff delay is applied before the next dequeue attempt.
3. After a configurable number of reschedules (default: 20), the job is treated as a failure and enters the retry/dead-letter flow.
4. The `on_rate_limited` lifecycle hook is emitted.

**PostgreSQL implementation:** Rate limit state is tracked in the `tidal_rate_limits` table using atomic `UPDATE ... RETURNING` queries. For the concurrent limiter, `pg_advisory_lock` with a per-limiter key is used.

### Progress Reporting

Long-running jobs can report progress back to the scheduler, which is persisted and exposed via the management API.

```rust
pub enum Progress {
    /// A fraction between 0.0 and 1.0
    Fraction(f64),
    /// Current step out of total steps
    Steps { current: u64, total: u64 },
    /// A free-form status message
    Message(String),
    /// Structured progress data
    Custom(serde_json::Value),
}
```

Progress updates are written to the `tidal_jobs.progress` column. To avoid excessive database writes, progress updates are **debounced** — at most one write per second per job (configurable). The latest progress is always available in memory for the management API to serve with low latency.

### Scheduler

The scheduler is the central orchestrator. It runs a loop that:

1. **Evaluates cron schedules** — computes which recurring jobs are due, respecting calendars and misfire policies.
2. **Checks overlap constraints** — skips jobs that would violate overlap prevention rules.
3. **Checks uniqueness** — deduplicates jobs that would violate uniqueness constraints.
4. **Polls for due jobs** — queries the storage backend for jobs whose `next_run_at` is in the past, respecting queue priority.
5. **Applies rate limits** — checks rate limiters before dispatching.
6. **Dispatches to workers** — sends dequeued jobs to the worker pool for execution.
7. **Manages recurring schedules** — after a recurring job completes, calculates and stores the next execution time.
8. **Monitors health** — tracks worker heartbeats, reclaims stale jobs, emits metrics, runs retention cleanup.

```
┌────────────────────────────────────────────────────────────────┐
│                          Scheduler                             │
│                                                                │
│  ┌──────────────┐   ┌──────────────┐   ┌───────────────────┐  │
│  │  Cron         │   │  Misfire     │   │  Calendar         │  │
│  │  Evaluator    │──▶│  Handler     │──▶│  Filter           │  │
│  └──────┬───────┘   └──────────────┘   └────────┬──────────┘  │
│         │                                        │             │
│         ▼                                        ▼             │
│  ┌──────────────┐   ┌──────────────┐   ┌───────────────────┐  │
│  │  Overlap     │   │  Uniqueness  │   │  Rate Limit       │  │
│  │  Guard       │──▶│  Check       │──▶│  Gate             │  │
│  └──────┬───────┘   └──────────────┘   └────────┬──────────┘  │
│         │                                        │             │
│         ▼                                        ▼             │
│  ┌──────────────┐                       ┌───────────────────┐  │
│  │  Storage     │◀─────────────────────▶│  Worker Pool      │  │
│  │  Backend     │                       │  (per queue)      │  │
│  └──────────────┘                       └────────┬──────────┘  │
│         │                                        │             │
│         ▼                                        ▼             │
│  ┌──────────────┐   ┌──────────────┐   ┌───────────────────┐  │
│  │  Lock Mgr    │   │  Lifecycle   │   │  Progress         │  │
│  │              │   │  Hooks       │   │  Tracker          │  │
│  └──────────────┘   └──────┬───────┘   └───────────────────┘  │
│                            │                                   │
│                            ▼                                   │
│                   ┌──────────────┐                              │
│                   │  Metrics     │                              │
│                   │  Export      │                              │
│                   └──────────────┘                              │
└────────────────────────────────────────────────────────────────┘
```

### Polling Strategy

The scheduler uses an **adaptive polling interval** to balance responsiveness with database load:

```
Base interval:     100ms (configurable)
Max interval:      5s    (configurable)
Backoff factor:    2x

When jobs are found:  → Reset to base interval
When no jobs found:   → Double interval up to max
When new job enqueued:→ Wake immediately via notify
```

This means the scheduler is responsive when busy (checking every 100ms) but backs off when idle (checking every 5s), minimising database polling overhead.

### Worker Pool

Each queue has its own worker pool. Workers are lightweight Tokio tasks that:

1. Dequeue a job from their assigned queue.
2. Deserialise the job data and look up the `Execute` implementation.
3. Spawn the job in a new Tokio task with a `JobContext`.
4. Periodically send heartbeats while the job is running.
5. On completion, update the job state and trigger lifecycle hooks.

**Graceful shutdown:** When the scheduler receives a shutdown signal (SIGTERM/SIGINT), it:
1. Stops accepting new work.
2. Waits for in-flight jobs to complete (up to a configurable drain timeout, default: 30s).
3. For jobs that don't complete in time, cancellation is requested via the `CancellationToken`.
4. After a final grace period, the process exits.

## Storage Trait

The `Storage` trait is the primary abstraction for backend implementations. It covers job CRUD, dequeue semantics, distributed locking, and maintenance operations.

```rust
#[async_trait]
pub trait Storage: Send + Sync + 'static {
    // Job lifecycle
    async fn enqueue(&self, job: &StoredJob) -> StorageResult<()>;
    async fn dequeue(
        &self,
        worker_id: &str,
        queue: &str,
        limit: usize,
    ) -> StorageResult<Vec<StoredJob>>;
    async fn complete(&self, job_id: &JobId, result: &JobOutcome) -> StorageResult<()>;
    async fn fail(&self, job_id: &JobId, error: &str, next_retry_at: Option<DateTime<Utc>>) -> StorageResult<()>;
    async fn dead_letter(&self, job_id: &JobId) -> StorageResult<()>;
    async fn cancel(&self, job_id: &JobId) -> StorageResult<()>;

    // Heartbeat
    async fn heartbeat(&self, job_id: &JobId, worker_id: &str) -> StorageResult<()>;
    async fn reclaim_stale_jobs(&self, timeout: Duration) -> StorageResult<Vec<JobId>>;

    // Scheduling
    async fn schedule_next(&self, job_id: &JobId, next_run_at: DateTime<Utc>) -> StorageResult<()>;
    async fn get_due_recurring(&self, now: DateTime<Utc>) -> StorageResult<Vec<StoredJob>>;

    // Uniqueness
    async fn check_uniqueness(&self, key: &str, window: Duration) -> StorageResult<bool>;
    async fn release_uniqueness(&self, key: &str) -> StorageResult<()>;

    // Rate limiting
    async fn check_rate_limit(&self, limiter: &str, strategy: &RateLimitStrategy) -> StorageResult<bool>;

    // Progress
    async fn update_progress(&self, job_id: &JobId, progress: &Progress) -> StorageResult<()>;

    // Queries
    async fn get_job(&self, job_id: &JobId) -> StorageResult<Option<StoredJob>>;
    async fn list_jobs(&self, filter: &JobFilter, pagination: &Pagination) -> StorageResult<JobPage>;
    async fn get_execution_history(&self, job_id: &JobId) -> StorageResult<Vec<JobExecution>>;

    // Distributed locking
    async fn acquire_lock(&self, resource: &str, holder: &str, ttl: Duration) -> StorageResult<bool>;
    async fn release_lock(&self, resource: &str, holder: &str) -> StorageResult<()>;
    async fn extend_lock(&self, resource: &str, holder: &str, ttl: Duration) -> StorageResult<bool>;

    // Maintenance
    async fn cleanup(&self, retention: &RetentionPolicy) -> StorageResult<CleanupStats>;
}
```

### Distributed Locking

When running multiple scheduler instances, Tidal must ensure:

1. **No double execution** — a job is picked up by exactly one worker across all instances.
2. **Leader election** — only one instance runs the cron evaluation loop (others are hot standbys).
3. **Stale recovery** — if an instance crashes, its in-flight jobs are eventually reclaimed.
4. **Overlap enforcement** — overlap-protected jobs are locked across all instances.

**PostgreSQL implementation:**

- **Job dequeue** uses `SELECT ... FOR UPDATE SKIP LOCKED` — this is the most efficient way to implement competing consumers in PostgreSQL. Multiple instances can poll simultaneously without contention.
- **Leader election** uses `pg_advisory_lock` with a well-known lock ID. The instance that acquires the lock becomes the leader and evaluates cron schedules. Other instances attempt to acquire the lock periodically and take over if the leader drops.
- **Heartbeats** are `UPDATE` statements on a `last_heartbeat_at` column. A background task scans for jobs where `last_heartbeat_at < now() - heartbeat_timeout` and transitions them back to `Enqueued`.
- **Overlap locks** use `pg_advisory_lock` with keys derived from `(job_type, schedule_id)`.

## Database Schema (PostgreSQL)

```sql
-- Core jobs table
CREATE TABLE tidal_jobs (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_type        TEXT NOT NULL,
    job_data        JSONB NOT NULL,
    state           TEXT NOT NULL DEFAULT 'scheduled',
    queue           TEXT NOT NULL DEFAULT 'default',
    priority        INTEGER NOT NULL DEFAULT 0,

    -- Scheduling
    schedule_type   TEXT NOT NULL,          -- 'cron', 'interval', 'once'
    schedule_expr   TEXT,                   -- Cron expression or interval
    schedule_id     TEXT,                   -- Stable ID for recurring schedules
    timezone        TEXT DEFAULT 'UTC',
    calendar_id     TEXT,                   -- Reference to business calendar (nullable)
    next_run_at     TIMESTAMPTZ,
    last_run_at     TIMESTAMPTZ,
    misfire_policy  TEXT DEFAULT 'skip',    -- 'skip', 'fire_now', 'catch_up'
    misfire_max     INTEGER DEFAULT 1,      -- Max catch-up executions
    overlap         BOOLEAN DEFAULT TRUE,   -- Whether concurrent execution is allowed

    -- Retry
    retry_policy    JSONB,
    attempt         INTEGER NOT NULL DEFAULT 0,
    max_retries     INTEGER NOT NULL DEFAULT 0,
    last_error      TEXT,

    -- Execution
    worker_id       TEXT,
    locked_at       TIMESTAMPTZ,
    heartbeat_at    TIMESTAMPTZ,
    started_at      TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ,
    timeout_seconds INTEGER,
    progress        JSONB,                  -- Latest progress report

    -- Uniqueness
    unique_key      TEXT,                   -- Hash of uniqueness fields
    unique_until    TIMESTAMPTZ,            -- When the uniqueness window expires

    -- Rate limiting
    rate_limiter    TEXT,                   -- Name of the rate limiter to apply

    -- Metadata
    idempotency_key TEXT UNIQUE,
    tags            TEXT[] DEFAULT '{}',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Indexes for common query patterns
CREATE INDEX idx_tidal_jobs_dequeue
    ON tidal_jobs (queue, next_run_at, priority DESC)
    WHERE state IN ('scheduled', 'enqueued', 'retrying');

CREATE INDEX idx_tidal_jobs_state ON tidal_jobs (state);
CREATE INDEX idx_tidal_jobs_type ON tidal_jobs (job_type);
CREATE INDEX idx_tidal_jobs_queue_state ON tidal_jobs (queue, state);
CREATE INDEX idx_tidal_jobs_heartbeat
    ON tidal_jobs (heartbeat_at)
    WHERE state = 'running';
CREATE INDEX idx_tidal_jobs_misfired
    ON tidal_jobs (next_run_at)
    WHERE state = 'scheduled' AND schedule_type = 'cron';

-- Execution history for audit and debugging
CREATE TABLE tidal_job_executions (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id          UUID NOT NULL REFERENCES tidal_jobs(id) ON DELETE CASCADE,
    attempt         INTEGER NOT NULL,
    worker_id       TEXT NOT NULL,
    queue           TEXT NOT NULL,
    state           TEXT NOT NULL,           -- 'completed', 'failed', 'timeout', 'cancelled', 'skipped'
    started_at      TIMESTAMPTZ NOT NULL,
    completed_at    TIMESTAMPTZ,
    duration_ms     BIGINT,
    error           TEXT,
    progress        JSONB,                   -- Final progress at completion
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_tidal_executions_job ON tidal_job_executions (job_id, attempt);

-- Dead letter queue
CREATE TABLE tidal_dead_letters (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id          UUID NOT NULL REFERENCES tidal_jobs(id),
    job_type        TEXT NOT NULL,
    job_data        JSONB NOT NULL,
    queue           TEXT NOT NULL,
    last_error      TEXT,
    attempts        INTEGER NOT NULL,
    failed_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    requeued_at     TIMESTAMPTZ             -- Set if manually retried
);

-- Distributed locks (for leader election and overlap prevention)
CREATE TABLE tidal_locks (
    resource        TEXT PRIMARY KEY,
    holder          TEXT NOT NULL,
    acquired_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at      TIMESTAMPTZ NOT NULL
);

-- Job uniqueness locks
CREATE TABLE tidal_unique_locks (
    unique_key      TEXT PRIMARY KEY,
    job_id          UUID NOT NULL,
    expires_at      TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_tidal_unique_locks_expiry ON tidal_unique_locks (expires_at);

-- Rate limiter state
CREATE TABLE tidal_rate_limits (
    limiter_name    TEXT NOT NULL,
    window_start    TIMESTAMPTZ NOT NULL,
    counter         INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (limiter_name, window_start)
);

-- Queue configuration (persisted for pause/resume across restarts)
CREATE TABLE tidal_queues (
    name            TEXT PRIMARY KEY,
    paused          BOOLEAN NOT NULL DEFAULT FALSE,
    paused_at       TIMESTAMPTZ,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Business calendars
CREATE TABLE tidal_calendars (
    id              TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    exclusions      JSONB NOT NULL,         -- Array of excluded dates and rules
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

## Workflow Composition

Tidal provides three workflow primitives inspired by Celery's Canvas and BullMQ's Flows:

### Chain (Sequential)

Jobs execute one after another. Each job can optionally receive the output of the previous job.

```
┌─────────┐    ┌─────────────┐    ┌──────────┐
│ Fetch   │───▶│ Transform   │───▶│ Upload   │
│ Data    │    │ Data        │    │ to S3    │
└─────────┘    └─────────────┘    └──────────┘
```

**Implementation:** A chain is stored as a linked list of jobs in the database. Each job has a `next_job_id` field. When a job completes, the scheduler enqueues the next job in the chain with the previous job's return value merged into its data.

### Group (Parallel Fan-out)

Multiple jobs execute in parallel. The group completes when all jobs finish.

```
              ┌────────────┐
          ┌──▶│ Resize S   │──┐
          │   └────────────┘  │
┌─────┐   │   ┌────────────┐  │   ┌─────────┐
│Start│───┼──▶│ Resize M   │──┼──▶│ Done    │
└─────┘   │   └────────────┘  │   └─────────┘
          │   ┌────────────┐  │
          └──▶│ Resize L   │──┘
              └────────────┘
```

**Implementation:** All jobs in a group share a `batch_id`. A counter in `tidal_batches` tracks how many jobs remain. When the counter reaches zero, the group's `on_complete` callback (if any) is triggered.

### Chord (Fan-out + Aggregate)

Like a group, but with a callback job that executes after all parallel jobs complete, receiving all their results.

```
              ┌────────────┐
          ┌──▶│ Analyse TW │──┐
          │   └────────────┘  │
┌─────┐   │   ┌────────────┐  │   ┌───────────┐
│Start│───┼──▶│ Analyse IG │──┼──▶│ Aggregate │
└─────┘   │   └────────────┘  │   │ Results   │
          │   ┌────────────┐  │   └───────────┘
          └──▶│ Analyse FB │──┘
              └────────────┘
```

**Implementation:** Same as group, but the batch record includes a `callback_job` field. When the counter reaches zero, the callback job is enqueued with a `JSONB` array of all completed job results as input.

### Continuation

A simpler form of chaining — "after job A finishes, run job B."

**Implementation:** The `tidal_jobs` table has a `continuation_of` field. When a job with a continuation completes, the scheduler enqueues the continuation job.

## Retry Strategies

Tidal ships with three retry strategies and supports custom implementations.

### Fixed Delay

```rust
RetryPolicy::fixed(Duration::from_secs(60), max_retries: 3)
// Retries at: +60s, +60s, +60s
```

### Exponential Backoff

```rust
RetryPolicy::exponential(
    base: Duration::from_secs(2),
    max_delay: Duration::from_secs(300),
    jitter: true,
    max_retries: 10,
)
// Retries at: ~2s, ~4s, ~8s, ~16s, ~32s, ~64s, ~128s, ~256s, ~300s, ~300s
```

### Custom

```rust
RetryPolicy::custom(|attempt, last_error| -> Option<Duration> {
    match last_error {
        JobError::Transient(_) => Some(Duration::from_secs(attempt as u64 * 30)),
        JobError::RateLimited(retry_after) => Some(*retry_after),
        JobError::Permanent(_) => None, // Don't retry
    }
})
```

## Error Handling

Job errors are categorised to inform retry behaviour:

```rust
pub enum JobError {
    /// Temporary failure — will be retried according to policy
    Transient(anyhow::Error),

    /// Permanent failure — no retry, move to dead letter
    Permanent(anyhow::Error),

    /// Rate limited — retry after specified duration
    RateLimited {
        error: anyhow::Error,
        retry_after: Duration,
    },

    /// Job exceeded its timeout
    Timeout,

    /// Job was cancelled (cooperatively or via API)
    Cancelled,
}
```

## Data Retention

Tidal automatically cleans up old job records to prevent unbounded storage growth.

```rust
pub struct RetentionPolicy {
    pub completed: Duration,    // Default: 7 days
    pub failed: Duration,       // Default: 30 days
    pub dead_letter: Duration,  // Default: 90 days
    pub skipped: Duration,      // Default: 3 days
    pub cleanup_interval: Duration, // Default: 1 hour
}
```

The cleanup task runs on a configurable interval and deletes jobs (and their execution history) where `completed_at < now() - retention_period`. Dead-lettered jobs are retained longer since they typically require manual review.

## Design Decisions

### Why Tokio-specific?

We chose to build on Tokio directly rather than using runtime-agnostic abstractions. The Rust async ecosystem has largely consolidated around Tokio, and the alternative (`async-std`) has significantly less momentum. Going Tokio-specific lets us use `tokio::sync` primitives, `tokio::time`, and the Tokio task model directly without abstraction overhead.

### Why PostgreSQL first?

PostgreSQL's `SELECT ... FOR UPDATE SKIP LOCKED` provides an efficient competing-consumer pattern without external dependencies. Most Rust web applications already use PostgreSQL via `sqlx`. Starting with PostgreSQL means users don't need to add Redis or another system just for scheduling.

### Why JSONB for job data?

Storing serialised job data as JSONB rather than opaque bytes allows:
- Querying and filtering by job parameters in SQL
- Human-readable inspection in database tooling
- Schema evolution without custom migration logic

### Why UUIDs for job IDs?

UUIDs allow jobs to be created on any instance without coordination. Combined with idempotency keys, this prevents duplicate job creation in distributed scenarios.

### Why misfire policies in v0.1?

Misfire handling is a correctness concern, not a feature. Without explicit misfire policies, users will experience confusing behaviour after scheduler restarts — some jobs silently skipped, others unexpectedly running. Getting this right from the start prevents a class of production incidents that are hard to diagnose.

### Why overlap prevention in v0.1?

Same reasoning as misfires. Without overlap prevention, a slow-running cron job can stack up multiple concurrent instances, causing resource exhaustion or data corruption. This is a safety feature that's difficult to retrofit without schema changes.

### Why not a full workflow engine?

Tidal is deliberately a **job scheduler with workflow primitives**, not a workflow orchestrator. Chains, groups, and chords cover the most common patterns. Complex workflows with branching, compensation, sagas, and human-in-the-loop steps are out of scope. Tools like Temporal exist for that problem. Keeping scope focused means we can do scheduling extremely well.

## Performance Considerations

- **Polling efficiency:** The adaptive polling strategy and `SKIP LOCKED` dequeue pattern mean that even with hundreds of thousands of pending jobs, the scheduler adds minimal database load.
- **Connection pooling:** The PostgreSQL backend uses `sqlx`'s built-in connection pool. The default pool size is `total_concurrency + 5` to ensure workers never wait for connections.
- **Batch dequeue:** Workers dequeue jobs in small batches (default: 5) to reduce round-trips while maintaining fairness.
- **Index-only scans:** The dequeue query is designed to use an index-only scan on `(queue, next_run_at, priority)` for the common case.
- **Progress debouncing:** Progress updates are batched and written at most once per second per job to avoid write amplification.
- **Retention cleanup:** Runs in a background task with `DELETE ... LIMIT` to avoid long-running transactions.

## Security Considerations

- **Job data** may contain sensitive information. Storage backends should support encryption at rest (PostgreSQL's TDE or application-level encryption).
- **The management API** should be deployed behind authentication. Tidal does not impose an auth strategy — this is left to the deployer (reverse proxy, API gateway, etc.).
- **SQL injection** is prevented by using parameterised queries exclusively via `sqlx`.
- **Denial of service** — the concurrency limit, rate limiting features, and per-queue isolation prevent runaway job execution from overwhelming downstream services.
- **Job data in logs** — the lifecycle hooks receive job metadata but not raw job data by default. Sensitive fields should be excluded from tracing spans.
