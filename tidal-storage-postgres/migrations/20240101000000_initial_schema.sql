-- Core jobs table
CREATE TABLE tidal_jobs (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_type        TEXT NOT NULL,
    job_data        JSONB NOT NULL,
    state           TEXT NOT NULL DEFAULT 'scheduled',
    queue           TEXT NOT NULL DEFAULT 'default',
    priority        INTEGER NOT NULL DEFAULT 0,

    -- Scheduling
    schedule_type   TEXT NOT NULL,
    schedule_expr   TEXT,
    schedule_id     TEXT,
    timezone        TEXT DEFAULT 'UTC',
    calendar_id     TEXT,
    next_run_at     TIMESTAMPTZ,
    last_run_at     TIMESTAMPTZ,
    misfire_policy  TEXT DEFAULT 'skip',
    misfire_max     INTEGER DEFAULT 1,
    overlap         BOOLEAN DEFAULT TRUE,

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
    progress        JSONB,

    -- Uniqueness
    unique_key      TEXT,
    unique_until    TIMESTAMPTZ,

    -- Rate limiting
    rate_limiter    TEXT,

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
    state           TEXT NOT NULL,
    started_at      TIMESTAMPTZ NOT NULL,
    completed_at    TIMESTAMPTZ,
    duration_ms     BIGINT,
    error           TEXT,
    progress        JSONB,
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
    requeued_at     TIMESTAMPTZ
);

-- Distributed locks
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

-- Queue configuration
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
    exclusions      JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
