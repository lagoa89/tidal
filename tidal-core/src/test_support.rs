use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::sync::RwLock;

use crate::error::{StorageError, StorageResult};
use crate::job::{JobId, JobOutcome, JobState, StoredJob};
use crate::progress::Progress;
use crate::rate_limit::RateLimitStrategy;
use crate::retention::RetentionPolicy;
use crate::storage::{
    CleanupStats, JobExecution, JobFilter, JobPage, JobStateCount, Pagination, QueueStats, Storage,
};

/// Create a test job with the given type and state.
pub fn make_test_job(job_type: &str, state: JobState) -> StoredJob {
    let now = Utc::now();
    StoredJob {
        id: uuid::Uuid::new_v4(),
        job_type: job_type.to_string(),
        job_data: serde_json::json!({}),
        state,
        queue: "default".to_string(),
        priority: 0,
        schedule_type: "once".to_string(),
        schedule_expr: None,
        schedule_id: None,
        next_run_at: Some(now),
        last_run_at: None,
        attempt: 0,
        max_retries: 0,
        last_error: None,
        worker_id: None,
        started_at: None,
        completed_at: None,
        created_at: now,
        updated_at: now,
    }
}

/// Minimal in-memory Storage implementation for unit tests within tidal-core.
#[derive(Debug, Clone, Default)]
pub struct InMemoryStorage {
    jobs: Arc<RwLock<HashMap<JobId, StoredJob>>>,
}

impl InMemoryStorage {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl Storage for InMemoryStorage {
    async fn enqueue(&self, job: &StoredJob) -> StorageResult<()> {
        self.jobs.write().await.insert(job.id, job.clone());
        Ok(())
    }

    async fn dequeue(
        &self,
        worker_id: &str,
        queue: &str,
        limit: usize,
    ) -> StorageResult<Vec<StoredJob>> {
        let mut jobs = self.jobs.write().await;
        let now = Utc::now();
        let mut result = Vec::new();

        let candidates: Vec<JobId> = jobs
            .values()
            .filter(|j| {
                j.queue == queue
                    && matches!(
                        j.state,
                        JobState::Enqueued | JobState::Scheduled | JobState::Retrying
                    )
                    && j.next_run_at.map_or(true, |t| t <= now)
            })
            .take(limit)
            .map(|j| j.id)
            .collect();

        for id in candidates {
            if let Some(job) = jobs.get_mut(&id) {
                job.state = JobState::Running;
                job.worker_id = Some(worker_id.to_string());
                job.started_at = Some(now);
                job.attempt += 1;
                result.push(job.clone());
            }
        }

        Ok(result)
    }

    async fn complete(&self, job_id: &JobId, _result: &JobOutcome) -> StorageResult<()> {
        let mut jobs = self.jobs.write().await;
        let job = jobs
            .get_mut(job_id)
            .ok_or_else(|| StorageError::NotFound(format!("job {job_id}")))?;
        job.state = JobState::Completed;
        job.completed_at = Some(Utc::now());
        Ok(())
    }

    async fn fail(
        &self,
        job_id: &JobId,
        error: &str,
        next_retry_at: Option<DateTime<Utc>>,
    ) -> StorageResult<()> {
        let mut jobs = self.jobs.write().await;
        let job = jobs
            .get_mut(job_id)
            .ok_or_else(|| StorageError::NotFound(format!("job {job_id}")))?;
        job.last_error = Some(error.to_string());
        if next_retry_at.is_some() {
            job.state = JobState::Retrying;
            job.next_run_at = next_retry_at;
        } else {
            job.state = JobState::Failed;
        }
        Ok(())
    }

    async fn dead_letter(&self, job_id: &JobId) -> StorageResult<()> {
        let mut jobs = self.jobs.write().await;
        let job = jobs
            .get_mut(job_id)
            .ok_or_else(|| StorageError::NotFound(format!("job {job_id}")))?;
        job.state = JobState::DeadLetter;
        Ok(())
    }

    async fn cancel(&self, job_id: &JobId) -> StorageResult<()> {
        let mut jobs = self.jobs.write().await;
        let job = jobs
            .get_mut(job_id)
            .ok_or_else(|| StorageError::NotFound(format!("job {job_id}")))?;
        job.state = JobState::Cancelled;
        Ok(())
    }

    async fn heartbeat(&self, _job_id: &JobId, _worker_id: &str) -> StorageResult<()> {
        Ok(())
    }

    async fn reclaim_stale_jobs(&self, _timeout: Duration) -> StorageResult<Vec<JobId>> {
        Ok(Vec::new())
    }

    async fn schedule_next(&self, job_id: &JobId, next_run_at: DateTime<Utc>) -> StorageResult<()> {
        let mut jobs = self.jobs.write().await;
        let job = jobs
            .get_mut(job_id)
            .ok_or_else(|| StorageError::NotFound(format!("job {job_id}")))?;
        job.next_run_at = Some(next_run_at);
        job.state = JobState::Scheduled;
        Ok(())
    }

    async fn get_due_recurring(&self, now: DateTime<Utc>) -> StorageResult<Vec<StoredJob>> {
        let jobs = self.jobs.read().await;
        let due = jobs
            .values()
            .filter(|j| {
                j.state == JobState::Scheduled
                    && j.schedule_type != "once"
                    && j.next_run_at.is_some_and(|t| t <= now)
            })
            .cloned()
            .collect();
        Ok(due)
    }

    async fn check_uniqueness(&self, _key: &str, _window: Duration) -> StorageResult<bool> {
        Ok(true)
    }

    async fn release_uniqueness(&self, _key: &str) -> StorageResult<()> {
        Ok(())
    }

    async fn check_rate_limit(
        &self,
        _limiter: &str,
        _strategy: &RateLimitStrategy,
    ) -> StorageResult<bool> {
        Ok(true)
    }

    async fn update_progress(&self, _job_id: &JobId, _progress: &Progress) -> StorageResult<()> {
        Ok(())
    }

    async fn get_job(&self, job_id: &JobId) -> StorageResult<Option<StoredJob>> {
        Ok(self.jobs.read().await.get(job_id).cloned())
    }

    async fn list_jobs(
        &self,
        _filter: &JobFilter,
        _pagination: &Pagination,
    ) -> StorageResult<JobPage> {
        Ok(JobPage {
            jobs: Vec::new(),
            total: 0,
        })
    }

    async fn get_execution_history(&self, _job_id: &JobId) -> StorageResult<Vec<JobExecution>> {
        Ok(Vec::new())
    }

    async fn acquire_lock(
        &self,
        _resource: &str,
        _holder: &str,
        _ttl: Duration,
    ) -> StorageResult<bool> {
        Ok(true)
    }

    async fn release_lock(&self, _resource: &str, _holder: &str) -> StorageResult<()> {
        Ok(())
    }

    async fn extend_lock(
        &self,
        _resource: &str,
        _holder: &str,
        _ttl: Duration,
    ) -> StorageResult<bool> {
        Ok(true)
    }

    async fn cleanup(&self, _retention: &RetentionPolicy) -> StorageResult<CleanupStats> {
        Ok(CleanupStats::default())
    }

    async fn get_job_state_counts(&self) -> StorageResult<Vec<JobStateCount>> {
        Ok(Vec::new())
    }

    async fn get_queue_stats(&self) -> StorageResult<Vec<QueueStats>> {
        Ok(Vec::new())
    }
}
