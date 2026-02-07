use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use crate::error::StorageResult;
use crate::job::{JobId, JobOutcome, StoredJob};
use crate::progress::Progress;
use crate::rate_limit::RateLimitStrategy;
use crate::retention::RetentionPolicy;

/// Filter criteria for listing jobs.
#[derive(Debug, Clone, Default)]
pub struct JobFilter {
    pub job_type: Option<String>,
    pub queue: Option<String>,
    pub state: Option<String>,
}

/// Pagination parameters.
#[derive(Debug, Clone)]
pub struct Pagination {
    pub offset: u64,
    pub limit: u64,
}

/// A page of job results.
#[derive(Debug, Clone)]
pub struct JobPage {
    pub jobs: Vec<StoredJob>,
    pub total: u64,
}

/// A record of a single job execution attempt.
#[derive(Debug, Clone)]
pub struct JobExecution {
    pub job_id: JobId,
    pub attempt: u32,
    pub worker_id: String,
    pub queue: String,
    pub state: String,
    pub started_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
    pub duration_ms: Option<i64>,
    pub error: Option<String>,
}

/// Statistics returned after a cleanup operation.
#[derive(Debug, Clone, Default)]
pub struct CleanupStats {
    pub deleted_completed: u64,
    pub deleted_failed: u64,
    pub deleted_dead_letter: u64,
    pub deleted_skipped: u64,
}

/// Per-state job count for dashboard overview.
#[derive(Debug, Clone, Default)]
pub struct JobStateCount {
    pub state: String,
    pub count: i64,
}

/// Per-queue statistics.
#[derive(Debug, Clone, Default)]
pub struct QueueStats {
    pub queue: String,
    pub enqueued: i64,
    pub running: i64,
    pub scheduled: i64,
    pub failed: i64,
}

/// The primary storage abstraction for Tidal backends.
///
/// Implementations must be safe for concurrent use across multiple
/// scheduler instances. All methods use `&self` with interior mutability.
#[async_trait]
pub trait Storage: Send + Sync + 'static {
    // -- Job lifecycle --

    async fn enqueue(&self, job: &StoredJob) -> StorageResult<()>;

    async fn dequeue(
        &self,
        worker_id: &str,
        queue: &str,
        limit: usize,
    ) -> StorageResult<Vec<StoredJob>>;

    async fn complete(&self, job_id: &JobId, result: &JobOutcome) -> StorageResult<()>;

    async fn fail(
        &self,
        job_id: &JobId,
        error: &str,
        next_retry_at: Option<DateTime<Utc>>,
    ) -> StorageResult<()>;

    async fn dead_letter(&self, job_id: &JobId) -> StorageResult<()>;

    async fn cancel(&self, job_id: &JobId) -> StorageResult<()>;

    // -- Heartbeat --

    async fn heartbeat(&self, job_id: &JobId, worker_id: &str) -> StorageResult<()>;

    async fn reclaim_stale_jobs(&self, timeout: Duration) -> StorageResult<Vec<JobId>>;

    // -- Scheduling --

    async fn schedule_next(&self, job_id: &JobId, next_run_at: DateTime<Utc>) -> StorageResult<()>;

    async fn get_due_recurring(&self, now: DateTime<Utc>) -> StorageResult<Vec<StoredJob>>;

    // -- Uniqueness --

    async fn check_uniqueness(&self, key: &str, window: Duration) -> StorageResult<bool>;

    async fn release_uniqueness(&self, key: &str) -> StorageResult<()>;

    // -- Rate limiting --

    async fn check_rate_limit(
        &self,
        limiter: &str,
        strategy: &RateLimitStrategy,
    ) -> StorageResult<bool>;

    // -- Progress --

    async fn update_progress(&self, job_id: &JobId, progress: &Progress) -> StorageResult<()>;

    // -- Queries --

    async fn get_job(&self, job_id: &JobId) -> StorageResult<Option<StoredJob>>;

    async fn list_jobs(
        &self,
        filter: &JobFilter,
        pagination: &Pagination,
    ) -> StorageResult<JobPage>;

    async fn get_execution_history(&self, job_id: &JobId) -> StorageResult<Vec<JobExecution>>;

    // -- Distributed locking --

    async fn acquire_lock(
        &self,
        resource: &str,
        holder: &str,
        ttl: Duration,
    ) -> StorageResult<bool>;

    async fn release_lock(&self, resource: &str, holder: &str) -> StorageResult<()>;

    async fn extend_lock(&self, resource: &str, holder: &str, ttl: Duration)
        -> StorageResult<bool>;

    // -- Maintenance --

    async fn cleanup(&self, retention: &RetentionPolicy) -> StorageResult<CleanupStats>;

    // -- Dashboard statistics --

    async fn get_job_state_counts(&self) -> StorageResult<Vec<JobStateCount>>;

    async fn get_queue_stats(&self) -> StorageResult<Vec<QueueStats>>;
}
