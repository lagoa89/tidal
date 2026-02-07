use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::sync::RwLock;

use tidal_core::error::{StorageError, StorageResult};
use tidal_core::job::{JobId, JobOutcome, JobState, StoredJob};
use tidal_core::progress::Progress;
use tidal_core::rate_limit::RateLimitStrategy;
use tidal_core::retention::RetentionPolicy;
use tidal_core::storage::{
    CleanupStats, JobExecution, JobFilter, JobPage, JobStateCount, Pagination, QueueStats, Storage,
};

type LockEntry = (String, DateTime<Utc>);

/// An in-memory implementation of the `Storage` trait for unit testing.
///
/// Backed by `Arc<RwLock<HashMap>>` so it can be shared across async tasks.
/// Not suitable for production use — no persistence, no distributed locking.
#[derive(Debug, Clone, Default)]
pub struct InMemoryStorage {
    jobs: Arc<RwLock<HashMap<JobId, StoredJob>>>,
    locks: Arc<RwLock<HashMap<String, LockEntry>>>,
    unique_keys: Arc<RwLock<HashMap<String, DateTime<Utc>>>>,
}

impl InMemoryStorage {
    pub fn new() -> Self {
        Self::default()
    }

    /// Return all jobs currently stored. Test-only helper.
    pub async fn all_jobs(&self) -> Vec<StoredJob> {
        self.jobs.read().await.values().cloned().collect()
    }

    /// Get a job by ID, panicking if not found. Test-only helper.
    pub async fn get_job_unwrap(&self, id: &JobId) -> StoredJob {
        self.jobs
            .read()
            .await
            .get(id)
            .cloned()
            .unwrap_or_else(|| panic!("job {id} not found in InMemoryStorage"))
    }

    /// Return the number of stored jobs. Test-only helper.
    pub async fn job_count(&self) -> usize {
        self.jobs.read().await.len()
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
                    && matches!(j.state, JobState::Enqueued | JobState::Scheduled)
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
            job.attempt += 1;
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

    async fn check_uniqueness(&self, key: &str, window: Duration) -> StorageResult<bool> {
        let mut keys = self.unique_keys.write().await;
        let now = Utc::now();

        // Clean expired keys
        keys.retain(|_, expires| *expires > now);

        if keys.contains_key(key) {
            return Ok(false); // not unique
        }

        let expires_at =
            now + chrono::Duration::from_std(window).unwrap_or(chrono::Duration::hours(1));
        keys.insert(key.to_string(), expires_at);
        Ok(true) // unique — lock acquired
    }

    async fn release_uniqueness(&self, key: &str) -> StorageResult<()> {
        self.unique_keys.write().await.remove(key);
        Ok(())
    }

    async fn check_rate_limit(
        &self,
        _limiter: &str,
        _strategy: &RateLimitStrategy,
    ) -> StorageResult<bool> {
        Ok(true) // always allow in tests by default
    }

    async fn update_progress(&self, _job_id: &JobId, _progress: &Progress) -> StorageResult<()> {
        Ok(())
    }

    async fn get_job(&self, job_id: &JobId) -> StorageResult<Option<StoredJob>> {
        Ok(self.jobs.read().await.get(job_id).cloned())
    }

    async fn list_jobs(
        &self,
        filter: &JobFilter,
        pagination: &Pagination,
    ) -> StorageResult<JobPage> {
        let jobs = self.jobs.read().await;
        let filtered: Vec<StoredJob> = jobs
            .values()
            .filter(|j| {
                filter.job_type.as_ref().map_or(true, |t| &j.job_type == t)
                    && filter.queue.as_ref().map_or(true, |q| &j.queue == q)
                    && filter.state.as_ref().map_or(true, |s| {
                        serde_json::to_string(&j.state).ok().as_ref() == Some(s)
                    })
            })
            .cloned()
            .collect();
        let total = filtered.len() as u64;
        let page = filtered
            .into_iter()
            .skip(pagination.offset as usize)
            .take(pagination.limit as usize)
            .collect();
        Ok(JobPage { jobs: page, total })
    }

    async fn get_execution_history(&self, _job_id: &JobId) -> StorageResult<Vec<JobExecution>> {
        Ok(Vec::new())
    }

    async fn acquire_lock(
        &self,
        resource: &str,
        holder: &str,
        ttl: Duration,
    ) -> StorageResult<bool> {
        let mut locks = self.locks.write().await;
        let now = Utc::now();

        // Clean expired locks
        locks.retain(|_, (_, expires)| *expires > now);

        if locks.contains_key(resource) {
            return Ok(false);
        }

        let expires_at =
            now + chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::minutes(5));
        locks.insert(resource.to_string(), (holder.to_string(), expires_at));
        Ok(true)
    }

    async fn release_lock(&self, resource: &str, holder: &str) -> StorageResult<()> {
        let mut locks = self.locks.write().await;
        if let Some((h, _)) = locks.get(resource) {
            if h == holder {
                locks.remove(resource);
            }
        }
        Ok(())
    }

    async fn extend_lock(
        &self,
        resource: &str,
        holder: &str,
        ttl: Duration,
    ) -> StorageResult<bool> {
        let mut locks = self.locks.write().await;
        if let Some((h, expires)) = locks.get_mut(resource) {
            if h == holder {
                *expires = Utc::now()
                    + chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::minutes(5));
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn cleanup(&self, _retention: &RetentionPolicy) -> StorageResult<CleanupStats> {
        Ok(CleanupStats::default())
    }

    async fn get_job_state_counts(&self) -> StorageResult<Vec<JobStateCount>> {
        let jobs = self.jobs.read().await;
        let mut counts: HashMap<String, i64> = HashMap::new();
        for job in jobs.values() {
            *counts.entry(job.state.as_str().to_string()).or_insert(0) += 1;
        }
        let mut result: Vec<JobStateCount> = counts
            .into_iter()
            .map(|(state, count)| JobStateCount { state, count })
            .collect();
        result.sort_by(|a, b| b.count.cmp(&a.count));
        Ok(result)
    }

    async fn get_queue_stats(&self) -> StorageResult<Vec<QueueStats>> {
        let jobs = self.jobs.read().await;
        let mut queues: HashMap<String, QueueStats> = HashMap::new();
        for job in jobs.values() {
            let entry = queues
                .entry(job.queue.clone())
                .or_insert_with(|| QueueStats {
                    queue: job.queue.clone(),
                    ..Default::default()
                });
            match job.state {
                JobState::Enqueued => entry.enqueued += 1,
                JobState::Running => entry.running += 1,
                JobState::Scheduled => entry.scheduled += 1,
                JobState::Failed => entry.failed += 1,
                _ => {}
            }
        }
        let mut result: Vec<QueueStats> = queues.into_values().collect();
        result.sort_by(|a, b| a.queue.cmp(&b.queue));
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::JobBuilder;

    #[tokio::test]
    async fn enqueue_and_get() {
        let storage = InMemoryStorage::new();
        let job = JobBuilder::new("test_job").build();
        storage.enqueue(&job).await.unwrap();

        let fetched = storage.get_job(&job.id).await.unwrap();
        assert!(fetched.is_some());
        assert_eq!(fetched.unwrap().job_type, "test_job");
    }

    #[tokio::test]
    async fn dequeue_returns_enqueued_jobs() {
        let storage = InMemoryStorage::new();
        let job = JobBuilder::new("test_job")
            .state(JobState::Enqueued)
            .build();
        storage.enqueue(&job).await.unwrap();

        let dequeued = storage.dequeue("worker-1", "default", 10).await.unwrap();
        assert_eq!(dequeued.len(), 1);
        assert_eq!(dequeued[0].state, JobState::Running);
    }

    #[tokio::test]
    async fn complete_transitions_state() {
        let storage = InMemoryStorage::new();
        let job = JobBuilder::new("test_job").state(JobState::Running).build();
        storage.enqueue(&job).await.unwrap();

        storage
            .complete(&job.id, &JobOutcome::Success)
            .await
            .unwrap();

        let fetched = storage.get_job_unwrap(&job.id).await;
        assert_eq!(fetched.state, JobState::Completed);
    }

    #[tokio::test]
    async fn cancel_transitions_state() {
        let storage = InMemoryStorage::new();
        let job = JobBuilder::new("test_job")
            .state(JobState::Enqueued)
            .build();
        storage.enqueue(&job).await.unwrap();

        storage.cancel(&job.id).await.unwrap();

        let fetched = storage.get_job_unwrap(&job.id).await;
        assert_eq!(fetched.state, JobState::Cancelled);
    }
}
