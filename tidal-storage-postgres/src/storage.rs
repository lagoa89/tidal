use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::postgres::PgRow;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use tidal_core::error::{StorageError, StorageResult};
use tidal_core::job::{JobId, JobOutcome, JobState, StoredJob};
use tidal_core::progress::Progress;
use tidal_core::rate_limit::RateLimitStrategy;
use tidal_core::retention::RetentionPolicy;
use tidal_core::storage::{
    CleanupStats, JobExecution, JobFilter, JobPage, JobStateCount, Pagination, QueueStats, Storage,
};

/// PostgreSQL-backed storage implementation for Tidal.
///
/// Uses `SKIP LOCKED` for competing-consumer dequeue, advisory locks for
/// distributed coordination, and JSONB columns for job data and progress.
#[derive(Debug, Clone)]
pub struct PostgresStorage {
    pool: PgPool,
}

impl PostgresStorage {
    /// Create a new `PostgresStorage` from an existing connection pool.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Create a new `PostgresStorage` by connecting to the given database URL.
    pub async fn from_url(url: &str) -> Result<Self, StorageError> {
        let pool = PgPool::connect(url).await.map_err(map_sqlx_error)?;
        Ok(Self { pool })
    }

    /// Return a reference to the underlying connection pool.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Run the embedded migrations against the database.
    pub async fn migrate(&self) -> Result<(), StorageError> {
        sqlx::migrate!("./migrations")
            .run(&self.pool)
            .await
            .map_err(|e| StorageError::Other(Box::new(e)))
    }
}

/// Map a `sqlx::Error` to a `StorageError`.
fn map_sqlx_error(e: sqlx::Error) -> StorageError {
    match &e {
        sqlx::Error::RowNotFound => StorageError::NotFound("row not found".into()),
        sqlx::Error::Database(db_err) => {
            // Unique violation = conflict
            if db_err.code().as_deref() == Some("23505") {
                StorageError::Conflict(db_err.message().to_string())
            } else {
                StorageError::Query(Box::new(e))
            }
        }
        sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed => {
            StorageError::Connection(Box::new(e))
        }
        _ => StorageError::Query(Box::new(e)),
    }
}

/// Parse a `JobState` from its snake_case database text representation.
fn parse_job_state(s: &str) -> StorageResult<JobState> {
    match s {
        "scheduled" => Ok(JobState::Scheduled),
        "enqueued" => Ok(JobState::Enqueued),
        "running" => Ok(JobState::Running),
        "completed" => Ok(JobState::Completed),
        "retrying" => Ok(JobState::Retrying),
        "failed" => Ok(JobState::Failed),
        "dead_letter" => Ok(JobState::DeadLetter),
        "cancelled" => Ok(JobState::Cancelled),
        "skipped" => Ok(JobState::Skipped),
        other => Err(StorageError::Serialization(
            format!("unknown job state: {other}").into(),
        )),
    }
}

/// Serialize a `JobState` to its snake_case database text representation.
fn job_state_to_str(state: &JobState) -> &'static str {
    match state {
        JobState::Scheduled => "scheduled",
        JobState::Enqueued => "enqueued",
        JobState::Running => "running",
        JobState::Completed => "completed",
        JobState::Retrying => "retrying",
        JobState::Failed => "failed",
        JobState::DeadLetter => "dead_letter",
        JobState::Cancelled => "cancelled",
        JobState::Skipped => "skipped",
    }
}

/// Convert a `PgRow` into a `StoredJob`.
fn row_to_stored_job(row: &PgRow) -> StorageResult<StoredJob> {
    let state_str: String = row.try_get("state").map_err(map_sqlx_error)?;
    let state = parse_job_state(&state_str)?;
    let attempt: i32 = row.try_get("attempt").map_err(map_sqlx_error)?;
    let max_retries: i32 = row.try_get("max_retries").map_err(map_sqlx_error)?;

    Ok(StoredJob {
        id: row.try_get("id").map_err(map_sqlx_error)?,
        job_type: row.try_get("job_type").map_err(map_sqlx_error)?,
        job_data: row.try_get("job_data").map_err(map_sqlx_error)?,
        state,
        queue: row.try_get("queue").map_err(map_sqlx_error)?,
        priority: row.try_get("priority").map_err(map_sqlx_error)?,
        schedule_type: row.try_get("schedule_type").map_err(map_sqlx_error)?,
        schedule_expr: row.try_get("schedule_expr").map_err(map_sqlx_error)?,
        schedule_id: row.try_get("schedule_id").map_err(map_sqlx_error)?,
        next_run_at: row.try_get("next_run_at").map_err(map_sqlx_error)?,
        last_run_at: row.try_get("last_run_at").map_err(map_sqlx_error)?,
        attempt: attempt as u32,
        max_retries: max_retries as u32,
        last_error: row.try_get("last_error").map_err(map_sqlx_error)?,
        worker_id: row.try_get("worker_id").map_err(map_sqlx_error)?,
        started_at: row.try_get("started_at").map_err(map_sqlx_error)?,
        completed_at: row.try_get("completed_at").map_err(map_sqlx_error)?,
        created_at: row.try_get("created_at").map_err(map_sqlx_error)?,
        updated_at: row.try_get("updated_at").map_err(map_sqlx_error)?,
    })
}

#[async_trait]
impl Storage for PostgresStorage {
    // -- Job lifecycle --

    async fn enqueue(&self, job: &StoredJob) -> StorageResult<()> {
        sqlx::query(
            r#"
            INSERT INTO tidal_jobs (
                id, job_type, job_data, state, queue, priority,
                schedule_type, schedule_expr, schedule_id,
                next_run_at, last_run_at,
                attempt, max_retries, last_error,
                worker_id, started_at, completed_at,
                created_at, updated_at
            ) VALUES (
                $1, $2, $3, $4, $5, $6,
                $7, $8, $9,
                $10, $11,
                $12, $13, $14,
                $15, $16, $17,
                $18, $19
            )
            "#,
        )
        .bind(job.id)
        .bind(&job.job_type)
        .bind(&job.job_data)
        .bind(job_state_to_str(&job.state))
        .bind(&job.queue)
        .bind(job.priority)
        .bind(&job.schedule_type)
        .bind(&job.schedule_expr)
        .bind(&job.schedule_id)
        .bind(job.next_run_at)
        .bind(job.last_run_at)
        .bind(job.attempt as i32)
        .bind(job.max_retries as i32)
        .bind(&job.last_error)
        .bind(&job.worker_id)
        .bind(job.started_at)
        .bind(job.completed_at)
        .bind(job.created_at)
        .bind(job.updated_at)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        tracing::debug!(job_id = %job.id, queue = %job.queue, "enqueued job");
        Ok(())
    }

    async fn dequeue(
        &self,
        worker_id: &str,
        queue: &str,
        limit: usize,
    ) -> StorageResult<Vec<StoredJob>> {
        // Use a CTE: select candidate rows with FOR UPDATE SKIP LOCKED,
        // then UPDATE them to 'running' in the same statement.
        let rows = sqlx::query(
            r#"
            WITH candidates AS (
                SELECT id
                FROM tidal_jobs
                WHERE queue = $1
                  AND state IN ('scheduled', 'enqueued', 'retrying')
                  AND (next_run_at IS NULL OR next_run_at <= now())
                ORDER BY priority DESC, next_run_at ASC
                FOR UPDATE SKIP LOCKED
                LIMIT $2
            )
            UPDATE tidal_jobs j
            SET state = 'running',
                worker_id = $3,
                started_at = now(),
                heartbeat_at = now(),
                locked_at = now(),
                updated_at = now(),
                attempt = attempt + 1
            FROM candidates c
            WHERE j.id = c.id
            RETURNING j.id, j.job_type, j.job_data, j.state, j.queue, j.priority,
                      j.schedule_type, j.schedule_expr, j.schedule_id,
                      j.next_run_at, j.last_run_at,
                      j.attempt, j.max_retries, j.last_error,
                      j.worker_id, j.started_at, j.completed_at,
                      j.created_at, j.updated_at
            "#,
        )
        .bind(queue)
        .bind(limit as i64)
        .bind(worker_id)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        let mut jobs = Vec::with_capacity(rows.len());
        for row in &rows {
            jobs.push(row_to_stored_job(row)?);
        }

        if !jobs.is_empty() {
            tracing::debug!(count = jobs.len(), queue, worker_id, "dequeued jobs");
        }

        Ok(jobs)
    }

    async fn complete(&self, job_id: &JobId, result: &JobOutcome) -> StorageResult<()> {
        let now = Utc::now();

        // Record an execution history entry
        let job = self
            .get_job(job_id)
            .await?
            .ok_or_else(|| StorageError::NotFound(format!("job {job_id} not found")))?;

        let error_msg = match result {
            JobOutcome::Error(msg) => Some(msg.clone()),
            JobOutcome::Success => None,
        };

        let result_state = match result {
            JobOutcome::Success => "completed",
            JobOutcome::Error(_) => "completed",
        };

        // Insert execution record
        let duration_ms = job.started_at.map(|s| (now - s).num_milliseconds());

        sqlx::query(
            r#"
            INSERT INTO tidal_job_executions (
                job_id, attempt, worker_id, queue, state,
                started_at, completed_at, duration_ms, error
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            "#,
        )
        .bind(job_id)
        .bind(job.attempt as i32)
        .bind(job.worker_id.as_deref().unwrap_or("unknown"))
        .bind(&job.queue)
        .bind(result_state)
        .bind(job.started_at.unwrap_or(now))
        .bind(now)
        .bind(duration_ms)
        .bind(&error_msg)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        // Update the job itself
        let rows_affected = sqlx::query(
            r#"
            UPDATE tidal_jobs
            SET state = 'completed',
                completed_at = $2,
                last_error = $3,
                updated_at = $2
            WHERE id = $1
            "#,
        )
        .bind(job_id)
        .bind(now)
        .bind(&error_msg)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?
        .rows_affected();

        if rows_affected == 0 {
            return Err(StorageError::NotFound(format!("job {job_id} not found")));
        }

        tracing::debug!(job_id = %job_id, "completed job");
        Ok(())
    }

    async fn fail(
        &self,
        job_id: &JobId,
        error: &str,
        next_retry_at: Option<DateTime<Utc>>,
    ) -> StorageResult<()> {
        let now = Utc::now();

        // If next_retry_at is Some, transition to 'retrying'; otherwise 'failed'.
        let new_state = if next_retry_at.is_some() {
            "retrying"
        } else {
            "failed"
        };

        let rows_affected = sqlx::query(
            r#"
            UPDATE tidal_jobs
            SET state = $2,
                last_error = $3,
                next_run_at = $4,
                completed_at = CASE WHEN $2 = 'failed' THEN $5 ELSE completed_at END,
                updated_at = $5
            WHERE id = $1
            "#,
        )
        .bind(job_id)
        .bind(new_state)
        .bind(error)
        .bind(next_retry_at)
        .bind(now)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?
        .rows_affected();

        if rows_affected == 0 {
            return Err(StorageError::NotFound(format!("job {job_id} not found")));
        }

        tracing::debug!(job_id = %job_id, new_state, "failed job");
        Ok(())
    }

    async fn dead_letter(&self, job_id: &JobId) -> StorageResult<()> {
        let now = Utc::now();

        // Fetch the job to get its details for the dead letter entry
        let job = self
            .get_job(job_id)
            .await?
            .ok_or_else(|| StorageError::NotFound(format!("job {job_id} not found")))?;

        // Insert into dead letters table
        sqlx::query(
            r#"
            INSERT INTO tidal_dead_letters (
                job_id, job_type, job_data, queue, last_error, attempts, failed_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7)
            "#,
        )
        .bind(job_id)
        .bind(&job.job_type)
        .bind(&job.job_data)
        .bind(&job.queue)
        .bind(&job.last_error)
        .bind(job.attempt as i32)
        .bind(now)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        // Update job state to dead_letter
        sqlx::query(
            r#"
            UPDATE tidal_jobs
            SET state = 'dead_letter',
                updated_at = $2
            WHERE id = $1
            "#,
        )
        .bind(job_id)
        .bind(now)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        tracing::debug!(job_id = %job_id, "moved job to dead letter queue");
        Ok(())
    }

    async fn cancel(&self, job_id: &JobId) -> StorageResult<()> {
        let now = Utc::now();

        let rows_affected = sqlx::query(
            r#"
            UPDATE tidal_jobs
            SET state = 'cancelled',
                updated_at = $2
            WHERE id = $1
            "#,
        )
        .bind(job_id)
        .bind(now)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?
        .rows_affected();

        if rows_affected == 0 {
            return Err(StorageError::NotFound(format!("job {job_id} not found")));
        }

        tracing::debug!(job_id = %job_id, "cancelled job");
        Ok(())
    }

    // -- Heartbeat --

    async fn heartbeat(&self, job_id: &JobId, worker_id: &str) -> StorageResult<()> {
        let now = Utc::now();

        let rows_affected = sqlx::query(
            r#"
            UPDATE tidal_jobs
            SET heartbeat_at = $2,
                updated_at = $2
            WHERE id = $1
              AND worker_id = $3
              AND state = 'running'
            "#,
        )
        .bind(job_id)
        .bind(now)
        .bind(worker_id)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?
        .rows_affected();

        if rows_affected == 0 {
            return Err(StorageError::NotFound(format!(
                "running job {job_id} with worker {worker_id} not found"
            )));
        }

        Ok(())
    }

    async fn reclaim_stale_jobs(&self, timeout: Duration) -> StorageResult<Vec<JobId>> {
        let threshold = Utc::now() - chrono::Duration::milliseconds(timeout.as_millis() as i64);

        let rows = sqlx::query(
            r#"
            UPDATE tidal_jobs
            SET state = 'enqueued',
                worker_id = NULL,
                locked_at = NULL,
                heartbeat_at = NULL,
                started_at = NULL,
                updated_at = now()
            WHERE state = 'running'
              AND heartbeat_at < $1
            RETURNING id
            "#,
        )
        .bind(threshold)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        let ids: Vec<JobId> = rows.iter().map(|r| r.get("id")).collect();

        if !ids.is_empty() {
            tracing::warn!(count = ids.len(), "reclaimed stale jobs");
        }

        Ok(ids)
    }

    // -- Scheduling --

    async fn schedule_next(&self, job_id: &JobId, next_run_at: DateTime<Utc>) -> StorageResult<()> {
        let now = Utc::now();

        let rows_affected = sqlx::query(
            r#"
            UPDATE tidal_jobs
            SET state = 'scheduled',
                next_run_at = $2,
                last_run_at = completed_at,
                completed_at = NULL,
                started_at = NULL,
                worker_id = NULL,
                locked_at = NULL,
                heartbeat_at = NULL,
                progress = NULL,
                updated_at = $3
            WHERE id = $1
            "#,
        )
        .bind(job_id)
        .bind(next_run_at)
        .bind(now)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?
        .rows_affected();

        if rows_affected == 0 {
            return Err(StorageError::NotFound(format!("job {job_id} not found")));
        }

        tracing::debug!(job_id = %job_id, next_run_at = %next_run_at, "scheduled next run");
        Ok(())
    }

    async fn get_due_recurring(&self, now: DateTime<Utc>) -> StorageResult<Vec<StoredJob>> {
        let rows = sqlx::query(
            r#"
            SELECT id, job_type, job_data, state, queue, priority,
                   schedule_type, schedule_expr, schedule_id,
                   next_run_at, last_run_at,
                   attempt, max_retries, last_error,
                   worker_id, started_at, completed_at,
                   created_at, updated_at
            FROM tidal_jobs
            WHERE schedule_type = 'cron'
              AND state = 'scheduled'
              AND next_run_at <= $1
            ORDER BY next_run_at ASC
            "#,
        )
        .bind(now)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        let mut jobs = Vec::with_capacity(rows.len());
        for row in &rows {
            jobs.push(row_to_stored_job(row)?);
        }

        Ok(jobs)
    }

    // -- Uniqueness --

    async fn check_uniqueness(&self, key: &str, window: Duration) -> StorageResult<bool> {
        let expires_at = Utc::now() + chrono::Duration::milliseconds(window.as_millis() as i64);

        // First, clean up expired unique locks
        sqlx::query(
            r#"
            DELETE FROM tidal_unique_locks
            WHERE expires_at < now()
            "#,
        )
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        // Attempt insert; ON CONFLICT DO NOTHING means the key already exists.
        let result = sqlx::query(
            r#"
            INSERT INTO tidal_unique_locks (unique_key, job_id, expires_at)
            VALUES ($1, $2, $3)
            ON CONFLICT (unique_key) DO NOTHING
            "#,
        )
        .bind(key)
        .bind(Uuid::new_v4())
        .bind(expires_at)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        // If a row was inserted, the key was unique (not taken).
        Ok(result.rows_affected() > 0)
    }

    async fn release_uniqueness(&self, key: &str) -> StorageResult<()> {
        sqlx::query(
            r#"
            DELETE FROM tidal_unique_locks
            WHERE unique_key = $1
            "#,
        )
        .bind(key)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        Ok(())
    }

    // -- Rate limiting --

    async fn check_rate_limit(
        &self,
        _limiter: &str,
        _strategy: &RateLimitStrategy,
    ) -> StorageResult<bool> {
        // Simple stub: always allow.
        // A full implementation would check/increment counters in tidal_rate_limits.
        Ok(true)
    }

    // -- Progress --

    async fn update_progress(&self, job_id: &JobId, progress: &Progress) -> StorageResult<()> {
        let progress_json =
            serde_json::to_value(progress).map_err(|e| StorageError::Serialization(Box::new(e)))?;

        let rows_affected = sqlx::query(
            r#"
            UPDATE tidal_jobs
            SET progress = $2,
                updated_at = now()
            WHERE id = $1
            "#,
        )
        .bind(job_id)
        .bind(&progress_json)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?
        .rows_affected();

        if rows_affected == 0 {
            return Err(StorageError::NotFound(format!("job {job_id} not found")));
        }

        Ok(())
    }

    // -- Queries --

    async fn get_job(&self, job_id: &JobId) -> StorageResult<Option<StoredJob>> {
        let maybe_row = sqlx::query(
            r#"
            SELECT id, job_type, job_data, state, queue, priority,
                   schedule_type, schedule_expr, schedule_id,
                   next_run_at, last_run_at,
                   attempt, max_retries, last_error,
                   worker_id, started_at, completed_at,
                   created_at, updated_at
            FROM tidal_jobs
            WHERE id = $1
            "#,
        )
        .bind(job_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        match maybe_row {
            Some(ref row) => Ok(Some(row_to_stored_job(row)?)),
            None => Ok(None),
        }
    }

    async fn list_jobs(
        &self,
        filter: &JobFilter,
        pagination: &Pagination,
    ) -> StorageResult<JobPage> {
        // Build the query dynamically based on filters.
        // We use a parameterized approach with optional conditions.
        let mut where_clauses = Vec::new();
        let mut param_index: usize = 0;

        // We'll build conditions and bind values separately.
        // Since sqlx doesn't have a dynamic query builder, we use optional matching.

        if filter.job_type.is_some() {
            param_index += 1;
            where_clauses.push(format!("job_type = ${param_index}"));
        }
        if filter.queue.is_some() {
            param_index += 1;
            where_clauses.push(format!("queue = ${param_index}"));
        }
        if filter.state.is_some() {
            param_index += 1;
            where_clauses.push(format!("state = ${param_index}"));
        }

        let where_sql = if where_clauses.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", where_clauses.join(" AND "))
        };

        let offset_param = param_index + 1;
        let limit_param = param_index + 2;

        let count_sql = format!("SELECT COUNT(*) as total FROM tidal_jobs {where_sql}");

        let list_sql = format!(
            r#"
            SELECT id, job_type, job_data, state, queue, priority,
                   schedule_type, schedule_expr, schedule_id,
                   next_run_at, last_run_at,
                   attempt, max_retries, last_error,
                   worker_id, started_at, completed_at,
                   created_at, updated_at
            FROM tidal_jobs
            {where_sql}
            ORDER BY created_at DESC
            OFFSET ${offset_param} LIMIT ${limit_param}
            "#
        );

        // Build count query with bindings
        let mut count_query = sqlx::query(&count_sql);
        if let Some(ref jt) = filter.job_type {
            count_query = count_query.bind(jt);
        }
        if let Some(ref q) = filter.queue {
            count_query = count_query.bind(q);
        }
        if let Some(ref s) = filter.state {
            count_query = count_query.bind(s);
        }

        let count_row = count_query
            .fetch_one(&self.pool)
            .await
            .map_err(map_sqlx_error)?;
        let total: i64 = count_row.get("total");

        // Build list query with bindings
        let mut list_query = sqlx::query(&list_sql);
        if let Some(ref jt) = filter.job_type {
            list_query = list_query.bind(jt);
        }
        if let Some(ref q) = filter.queue {
            list_query = list_query.bind(q);
        }
        if let Some(ref s) = filter.state {
            list_query = list_query.bind(s);
        }
        list_query = list_query
            .bind(pagination.offset as i64)
            .bind(pagination.limit as i64);

        let rows = list_query
            .fetch_all(&self.pool)
            .await
            .map_err(map_sqlx_error)?;

        let mut jobs = Vec::with_capacity(rows.len());
        for row in &rows {
            jobs.push(row_to_stored_job(row)?);
        }

        Ok(JobPage {
            jobs,
            total: total as u64,
        })
    }

    async fn get_execution_history(&self, job_id: &JobId) -> StorageResult<Vec<JobExecution>> {
        let rows = sqlx::query(
            r#"
            SELECT job_id, attempt, worker_id, queue, state,
                   started_at, completed_at, duration_ms, error
            FROM tidal_job_executions
            WHERE job_id = $1
            ORDER BY attempt ASC
            "#,
        )
        .bind(job_id)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        let mut executions = Vec::with_capacity(rows.len());
        for row in &rows {
            let attempt: i32 = row.try_get("attempt").map_err(map_sqlx_error)?;
            executions.push(JobExecution {
                job_id: row.try_get("job_id").map_err(map_sqlx_error)?,
                attempt: attempt as u32,
                worker_id: row.try_get("worker_id").map_err(map_sqlx_error)?,
                queue: row.try_get("queue").map_err(map_sqlx_error)?,
                state: row.try_get("state").map_err(map_sqlx_error)?,
                started_at: row.try_get("started_at").map_err(map_sqlx_error)?,
                completed_at: row.try_get("completed_at").map_err(map_sqlx_error)?,
                duration_ms: row.try_get("duration_ms").map_err(map_sqlx_error)?,
                error: row.try_get("error").map_err(map_sqlx_error)?,
            });
        }

        Ok(executions)
    }

    // -- Distributed locking --

    async fn acquire_lock(
        &self,
        resource: &str,
        holder: &str,
        ttl: Duration,
    ) -> StorageResult<bool> {
        let now = Utc::now();
        let expires_at = now + chrono::Duration::milliseconds(ttl.as_millis() as i64);

        // First delete any expired locks for this resource
        sqlx::query(
            r#"
            DELETE FROM tidal_locks
            WHERE resource = $1 AND expires_at < $2
            "#,
        )
        .bind(resource)
        .bind(now)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        // Try to insert a new lock
        let result = sqlx::query(
            r#"
            INSERT INTO tidal_locks (resource, holder, acquired_at, expires_at)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (resource) DO NOTHING
            "#,
        )
        .bind(resource)
        .bind(holder)
        .bind(now)
        .bind(expires_at)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        let acquired = result.rows_affected() > 0;

        if acquired {
            tracing::debug!(resource, holder, "acquired lock");
        }

        Ok(acquired)
    }

    async fn release_lock(&self, resource: &str, holder: &str) -> StorageResult<()> {
        let rows_affected = sqlx::query(
            r#"
            DELETE FROM tidal_locks
            WHERE resource = $1 AND holder = $2
            "#,
        )
        .bind(resource)
        .bind(holder)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?
        .rows_affected();

        if rows_affected == 0 {
            return Err(StorageError::Lock(format!(
                "lock on '{resource}' not held by '{holder}'"
            )));
        }

        tracing::debug!(resource, holder, "released lock");
        Ok(())
    }

    async fn extend_lock(
        &self,
        resource: &str,
        holder: &str,
        ttl: Duration,
    ) -> StorageResult<bool> {
        let new_expires_at = Utc::now() + chrono::Duration::milliseconds(ttl.as_millis() as i64);

        let rows_affected = sqlx::query(
            r#"
            UPDATE tidal_locks
            SET expires_at = $3
            WHERE resource = $1
              AND holder = $2
              AND expires_at >= now()
            "#,
        )
        .bind(resource)
        .bind(holder)
        .bind(new_expires_at)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?
        .rows_affected();

        Ok(rows_affected > 0)
    }

    // -- Maintenance --

    async fn cleanup(&self, retention: &RetentionPolicy) -> StorageResult<CleanupStats> {
        let now = Utc::now();

        let completed_cutoff =
            now - chrono::Duration::milliseconds(retention.completed.as_millis() as i64);
        let failed_cutoff =
            now - chrono::Duration::milliseconds(retention.failed.as_millis() as i64);
        let dead_letter_cutoff =
            now - chrono::Duration::milliseconds(retention.dead_letter.as_millis() as i64);
        let skipped_cutoff =
            now - chrono::Duration::milliseconds(retention.skipped.as_millis() as i64);

        let deleted_completed = sqlx::query(
            r#"
            DELETE FROM tidal_jobs
            WHERE state = 'completed' AND updated_at < $1
            "#,
        )
        .bind(completed_cutoff)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?
        .rows_affected();

        let deleted_failed = sqlx::query(
            r#"
            DELETE FROM tidal_jobs
            WHERE state = 'failed' AND updated_at < $1
            "#,
        )
        .bind(failed_cutoff)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?
        .rows_affected();

        let deleted_dead_letter = sqlx::query(
            r#"
            DELETE FROM tidal_jobs
            WHERE state = 'dead_letter' AND updated_at < $1
            "#,
        )
        .bind(dead_letter_cutoff)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?
        .rows_affected();

        let deleted_skipped = sqlx::query(
            r#"
            DELETE FROM tidal_jobs
            WHERE state = 'skipped' AND updated_at < $1
            "#,
        )
        .bind(skipped_cutoff)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?
        .rows_affected();

        // Also clean up expired unique locks
        sqlx::query(
            r#"
            DELETE FROM tidal_unique_locks
            WHERE expires_at < now()
            "#,
        )
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        // Clean up expired distributed locks
        sqlx::query(
            r#"
            DELETE FROM tidal_locks
            WHERE expires_at < now()
            "#,
        )
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        let stats = CleanupStats {
            deleted_completed,
            deleted_failed,
            deleted_dead_letter,
            deleted_skipped,
        };

        tracing::info!(
            completed = stats.deleted_completed,
            failed = stats.deleted_failed,
            dead_letter = stats.deleted_dead_letter,
            skipped = stats.deleted_skipped,
            "cleanup completed"
        );

        Ok(stats)
    }

    // -- Dashboard statistics --

    async fn get_job_state_counts(&self) -> StorageResult<Vec<JobStateCount>> {
        let rows = sqlx::query(
            r#"
            SELECT state, COUNT(*) as count
            FROM tidal_jobs
            GROUP BY state
            ORDER BY count DESC
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        let mut counts = Vec::with_capacity(rows.len());
        for row in &rows {
            counts.push(JobStateCount {
                state: row.try_get("state").map_err(map_sqlx_error)?,
                count: row.try_get("count").map_err(map_sqlx_error)?,
            });
        }

        Ok(counts)
    }

    async fn get_queue_stats(&self) -> StorageResult<Vec<QueueStats>> {
        let rows = sqlx::query(
            r#"
            SELECT
                queue,
                COUNT(*) FILTER (WHERE state = 'enqueued') as enqueued,
                COUNT(*) FILTER (WHERE state = 'running') as running,
                COUNT(*) FILTER (WHERE state = 'scheduled') as scheduled,
                COUNT(*) FILTER (WHERE state = 'failed') as failed
            FROM tidal_jobs
            GROUP BY queue
            ORDER BY queue
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        let mut stats = Vec::with_capacity(rows.len());
        for row in &rows {
            stats.push(QueueStats {
                queue: row.try_get("queue").map_err(map_sqlx_error)?,
                enqueued: row.try_get("enqueued").map_err(map_sqlx_error)?,
                running: row.try_get("running").map_err(map_sqlx_error)?,
                scheduled: row.try_get("scheduled").map_err(map_sqlx_error)?,
                failed: row.try_get("failed").map_err(map_sqlx_error)?,
            });
        }

        Ok(stats)
    }
}
