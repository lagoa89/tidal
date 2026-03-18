use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use tokio::sync::Semaphore;
use tracing::{debug, error, info, warn};

use crate::cancellation::CancellationToken;
use crate::job::Execute;
use crate::queue::QueueConfig;
use crate::retention::RetentionPolicy;
use crate::retry::RetryPolicy;
use crate::storage::Storage;
use crate::worker;

/// Registry mapping job type names to their handler implementations.
pub struct JobRegistry {
    handlers: HashMap<String, Arc<dyn Execute>>,
}

impl JobRegistry {
    pub fn new() -> Self {
        Self {
            handlers: HashMap::new(),
        }
    }

    /// Register a handler for a job type.
    pub fn register<E: Execute>(&mut self, name: &str, handler: E) {
        self.handlers.insert(name.to_string(), Arc::new(handler));
    }

    /// Look up a handler by job type name.
    pub fn get(&self, name: &str) -> Option<Arc<dyn Execute>> {
        self.handlers.get(name).cloned()
    }
}

impl Default for JobRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// Configuration for the scheduler engine.
#[derive(Debug, Clone)]
pub struct SchedulerConfig {
    /// Base polling interval (default: 100ms).
    pub poll_interval_base: Duration,
    /// Maximum polling interval after backoff (default: 5s).
    pub poll_interval_max: Duration,
    /// Interval between heartbeat updates for running jobs (default: 30s).
    pub heartbeat_interval: Duration,
    /// How long a job can go without a heartbeat before being reclaimed (default: 5min).
    pub stale_job_timeout: Duration,
    /// Maximum time to wait for in-flight jobs during shutdown (default: 30s).
    pub shutdown_timeout: Duration,
    /// Maximum number of jobs to dequeue per poll (default: 10).
    pub batch_size: usize,
    /// Queue configurations. Defaults to a single "default" queue.
    pub queues: Vec<QueueConfig>,
    /// Retry policy applied to jobs without their own policy (default: None).
    pub default_retry_policy: RetryPolicy,
    /// Retention policy for cleanup (default: RetentionPolicy::default()).
    pub retention_policy: RetentionPolicy,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            poll_interval_base: Duration::from_millis(100),
            poll_interval_max: Duration::from_secs(5),
            heartbeat_interval: Duration::from_secs(30),
            stale_job_timeout: Duration::from_secs(300),
            shutdown_timeout: Duration::from_secs(30),
            batch_size: 10,
            queues: vec![QueueConfig::default()],
            default_retry_policy: RetryPolicy::default(),
            retention_policy: RetentionPolicy::default(),
        }
    }
}

/// Builder for constructing a `Scheduler` with its configuration and handlers.
pub struct SchedulerBuilder<S: Storage> {
    storage: Arc<S>,
    config: SchedulerConfig,
    registry: JobRegistry,
}

impl<S: Storage> SchedulerBuilder<S> {
    pub fn new(storage: S) -> Self {
        Self {
            storage: Arc::new(storage),
            config: SchedulerConfig::default(),
            registry: JobRegistry::new(),
        }
    }

    /// Set the full scheduler configuration.
    pub fn config(mut self, config: SchedulerConfig) -> Self {
        self.config = config;
        self
    }

    /// Register a job handler by name.
    pub fn register<E: Execute>(mut self, name: &str, handler: E) -> Self {
        self.registry.register(name, handler);
        self
    }

    /// Add a queue configuration.
    pub fn queue(mut self, queue: QueueConfig) -> Self {
        self.config.queues.push(queue);
        self
    }

    /// Set the default retry policy.
    pub fn default_retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.config.default_retry_policy = policy;
        self
    }

    /// Build the scheduler.
    pub fn build(self) -> Scheduler<S> {
        Scheduler {
            storage: self.storage,
            config: self.config,
            registry: Arc::new(self.registry),
        }
    }
}

/// The core scheduler engine. Polls for due jobs, dispatches them to workers,
/// and manages background maintenance tasks.
pub struct Scheduler<S: Storage> {
    storage: Arc<S>,
    config: SchedulerConfig,
    registry: Arc<JobRegistry>,
}

impl<S: Storage + 'static> Scheduler<S> {
    /// Run the scheduler until shutdown is requested (ctrl+c or token cancellation).
    pub async fn run(self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.run_with_token(CancellationToken::new(), true).await
    }

    /// Run the scheduler with an externally-provided cancellation token.
    /// If `listen_ctrl_c` is true, ctrl+c will also trigger shutdown.
    pub async fn run_with_token(
        self,
        shutdown_token: CancellationToken,
        listen_ctrl_c: bool,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        info!("starting tidal scheduler");
        info!(
            queues = ?self.config.queues.iter().map(|q| &q.name).collect::<Vec<_>>(),
            handlers = ?self.registry.handlers.keys().collect::<Vec<_>>(),
            "scheduler configuration"
        );

        let mut task_handles = Vec::new();

        // Spawn one poll loop per queue
        for queue_config in &self.config.queues {
            if queue_config.paused {
                info!(queue = %queue_config.name, "queue is paused, skipping");
                continue;
            }

            let handle = tokio::spawn(Self::queue_poll_loop(
                Arc::clone(&self.storage),
                Arc::clone(&self.registry),
                queue_config.clone(),
                self.config.clone(),
                shutdown_token.clone(),
            ));
            task_handles.push(handle);
        }

        // Spawn stale job reclaim loop
        {
            let storage = Arc::clone(&self.storage);
            let timeout = self.config.stale_job_timeout;
            let token = shutdown_token.clone();
            let handle = tokio::spawn(async move {
                Self::stale_job_reclaim_loop(storage, timeout, token).await;
            });
            task_handles.push(handle);
        }

        // Spawn recurring schedule loop
        {
            let storage = Arc::clone(&self.storage);
            let token = shutdown_token.clone();
            let handle = tokio::spawn(async move {
                Self::recurring_schedule_loop(storage, token).await;
            });
            task_handles.push(handle);
        }

        // Spawn cleanup loop
        {
            let storage = Arc::clone(&self.storage);
            let retention = self.config.retention_policy.clone();
            let token = shutdown_token.clone();
            let handle = tokio::spawn(async move {
                Self::cleanup_loop(storage, retention, token).await;
            });
            task_handles.push(handle);
        }

        // Wait for shutdown signal
        if listen_ctrl_c {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    info!("received ctrl+c, initiating graceful shutdown");
                }
                _ = shutdown_token.cancelled() => {
                    info!("shutdown token cancelled");
                }
            }
        } else {
            shutdown_token.cancelled().await;
            info!("shutdown token cancelled");
        }

        // Signal all tasks to stop
        shutdown_token.cancel();

        // Wait for in-flight tasks with a timeout
        info!(
            timeout_secs = self.config.shutdown_timeout.as_secs(),
            "waiting for in-flight jobs to complete"
        );

        let shutdown_deadline = tokio::time::timeout(
            self.config.shutdown_timeout,
            futures::future::join_all(task_handles),
        );

        match shutdown_deadline.await {
            Ok(_) => info!("all tasks completed, shutdown complete"),
            Err(_) => warn!("shutdown timeout reached, forcing exit"),
        }

        Ok(())
    }

    /// Poll a single queue for work using adaptive backoff.
    async fn queue_poll_loop(
        storage: Arc<S>,
        registry: Arc<JobRegistry>,
        queue_config: QueueConfig,
        config: SchedulerConfig,
        shutdown_token: CancellationToken,
    ) {
        let queue_name = &queue_config.name;
        let semaphore = Arc::new(Semaphore::new(queue_config.concurrency));
        let worker_id = format!("worker-{}-{}", queue_name, uuid::Uuid::new_v4());
        let mut current_interval = config.poll_interval_base;

        info!(queue = %queue_name, concurrency = queue_config.concurrency, "starting queue poll loop");

        loop {
            tokio::select! {
                _ = tokio::time::sleep(current_interval) => {}
                _ = shutdown_token.cancelled() => {
                    debug!(queue = %queue_name, "queue poll loop shutting down");
                    break;
                }
            }

            if shutdown_token.is_cancelled() {
                break;
            }

            // Check available permits to avoid dequeuing more than we can run
            let available = semaphore.available_permits();
            if available == 0 {
                continue;
            }

            let batch_size = std::cmp::min(available, config.batch_size);

            match storage.dequeue(&worker_id, queue_name, batch_size).await {
                Ok(jobs) if jobs.is_empty() => {
                    // No work found — back off
                    current_interval =
                        std::cmp::min(current_interval * 2, config.poll_interval_max);
                }
                Ok(jobs) => {
                    // Work found — reset interval
                    current_interval = config.poll_interval_base;

                    for job in jobs {
                        let handler = match registry.get(&job.job_type) {
                            Some(h) => h,
                            None => {
                                error!(
                                    job_id = %job.id,
                                    job_type = %job.job_type,
                                    "no handler registered for job type"
                                );
                                // Mark as permanent failure — no handler
                                if let Err(e) = storage.dead_letter(&job.id).await {
                                    error!(
                                        job_id = %job.id,
                                        error = %e,
                                        "failed to dead-letter unhandled job"
                                    );
                                }
                                continue;
                            }
                        };

                        let permit = match semaphore.clone().acquire_owned().await {
                            Ok(p) => p,
                            Err(_) => break, // semaphore closed
                        };

                        let storage = Arc::clone(&storage);
                        let shutdown = shutdown_token.clone();
                        let heartbeat_interval = config.heartbeat_interval;
                        let retry_policy = config.default_retry_policy.clone();

                        tokio::spawn(async move {
                            worker::execute_job(
                                storage,
                                job,
                                handler,
                                shutdown,
                                heartbeat_interval,
                                retry_policy,
                            )
                            .await;
                            drop(permit);
                        });
                    }
                }
                Err(e) => {
                    error!(queue = %queue_name, error = %e, "failed to dequeue jobs");
                    // Back off on error
                    current_interval =
                        std::cmp::min(current_interval * 2, config.poll_interval_max);
                }
            }
        }
    }

    /// Periodically reclaim stale jobs whose workers have stopped heartbeating.
    async fn stale_job_reclaim_loop(
        storage: Arc<S>,
        stale_timeout: Duration,
        shutdown_token: CancellationToken,
    ) {
        // Check at half the timeout interval
        let check_interval = stale_timeout / 2;
        let mut interval = tokio::time::interval(check_interval);
        interval.tick().await; // skip immediate tick

        loop {
            tokio::select! {
                _ = interval.tick() => {
                    match storage.reclaim_stale_jobs(stale_timeout).await {
                        Ok(ids) if !ids.is_empty() => {
                            info!(count = ids.len(), "reclaimed stale jobs");
                        }
                        Ok(_) => {}
                        Err(e) => {
                            error!(error = %e, "failed to reclaim stale jobs");
                        }
                    }
                }
                _ = shutdown_token.cancelled() => break,
            }
        }
    }

    /// Periodically check for recurring jobs that are due and enqueue them.
    async fn recurring_schedule_loop(storage: Arc<S>, shutdown_token: CancellationToken) {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.tick().await; // skip immediate tick

        loop {
            tokio::select! {
                _ = interval.tick() => {
                    let now = Utc::now();
                    match storage.get_due_recurring(now).await {
                        Ok(jobs) if !jobs.is_empty() => {
                            debug!(count = jobs.len(), "found due recurring jobs");
                            for job in &jobs {
                                // Transition from Scheduled to Enqueued so the poll loop picks it up
                                let mut enqueued = job.clone();
                                enqueued.state = crate::job::JobState::Enqueued;
                                enqueued.updated_at = now;
                                if let Err(e) = storage.enqueue(&enqueued).await {
                                    error!(
                                        job_id = %job.id,
                                        error = %e,
                                        "failed to enqueue due recurring job"
                                    );
                                }
                            }
                        }
                        Ok(_) => {}
                        Err(e) => {
                            error!(error = %e, "failed to check due recurring jobs");
                        }
                    }
                }
                _ = shutdown_token.cancelled() => break,
            }
        }
    }

    /// Periodically clean up old completed/failed jobs.
    async fn cleanup_loop(
        storage: Arc<S>,
        retention: RetentionPolicy,
        shutdown_token: CancellationToken,
    ) {
        let mut interval = tokio::time::interval(retention.cleanup_interval);
        interval.tick().await; // skip immediate tick

        loop {
            tokio::select! {
                _ = interval.tick() => {
                    match storage.cleanup(&retention).await {
                        Ok(stats) => {
                            let total = stats.deleted_completed
                                + stats.deleted_failed
                                + stats.deleted_dead_letter
                                + stats.deleted_skipped;
                            if total > 0 {
                                info!(
                                    completed = stats.deleted_completed,
                                    failed = stats.deleted_failed,
                                    dead_letter = stats.deleted_dead_letter,
                                    skipped = stats.deleted_skipped,
                                    "cleanup completed"
                                );
                            }
                        }
                        Err(e) => {
                            error!(error = %e, "cleanup failed");
                        }
                    }
                }
                _ = shutdown_token.cancelled() => break,
            }
        }
    }
}

// We use futures::future::join_all for graceful shutdown
mod futures {
    pub mod future {
        pub async fn join_all<I>(iter: I)
        where
            I: IntoIterator,
            I::Item: std::future::Future,
        {
            let futs: Vec<_> = iter.into_iter().collect();
            for fut in futs {
                let _ = fut.await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::JobResult;
    use crate::job::{Execute, JobContext, JobState};
    use crate::test_support::{make_test_job, InMemoryStorage};

    struct TestHandler;

    #[async_trait::async_trait]
    impl Execute for TestHandler {
        async fn execute(&self, _ctx: &JobContext) -> JobResult {
            Ok(())
        }
    }

    #[test]
    fn job_registry_register_and_get() {
        let mut registry = JobRegistry::new();
        registry.register("test_job", TestHandler);
        assert!(registry.get("test_job").is_some());
        assert!(registry.get("nonexistent").is_none());
    }

    #[test]
    fn scheduler_config_defaults() {
        let config = SchedulerConfig::default();
        assert_eq!(config.poll_interval_base, Duration::from_millis(100));
        assert_eq!(config.poll_interval_max, Duration::from_secs(5));
        assert_eq!(config.heartbeat_interval, Duration::from_secs(30));
        assert_eq!(config.stale_job_timeout, Duration::from_secs(300));
        assert_eq!(config.shutdown_timeout, Duration::from_secs(30));
        assert_eq!(config.batch_size, 10);
        assert_eq!(config.queues.len(), 1);
        assert_eq!(config.queues[0].name, "default");
    }

    #[test]
    fn scheduler_builder_registers_handlers() {
        let storage = InMemoryStorage::new();
        let scheduler = SchedulerBuilder::new(storage)
            .register("job_a", TestHandler)
            .register("job_b", TestHandler)
            .build();

        assert!(scheduler.registry.get("job_a").is_some());
        assert!(scheduler.registry.get("job_b").is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn scheduler_processes_enqueued_job() {
        let storage = Arc::new(InMemoryStorage::new());

        let job = make_test_job("test_job", JobState::Enqueued);
        storage.enqueue(&job).await.unwrap();

        let shutdown = CancellationToken::new();
        let registry = {
            let mut r = JobRegistry::new();
            r.register("test_job", TestHandler);
            Arc::new(r)
        };

        let config = SchedulerConfig::default();
        let queue_config = QueueConfig::default();

        let poll_storage = Arc::clone(&storage);
        let poll_shutdown = shutdown.clone();
        let poll_handle = tokio::spawn(Scheduler::<InMemoryStorage>::queue_poll_loop(
            poll_storage,
            registry,
            queue_config,
            config,
            poll_shutdown,
        ));

        // Advance time enough for the poll loop to pick up and process the job
        tokio::time::advance(Duration::from_millis(200)).await;
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(200)).await;
        tokio::task::yield_now().await;

        shutdown.cancel();
        let _ = poll_handle.await;

        let stored = storage.get_job(&job.id).await.unwrap().unwrap();
        assert_eq!(stored.state, JobState::Completed);
    }

    #[tokio::test(start_paused = true)]
    async fn scheduler_dead_letters_job_without_handler() {
        let storage = Arc::new(InMemoryStorage::new());

        let job = make_test_job("unknown_job", JobState::Enqueued);
        storage.enqueue(&job).await.unwrap();

        let shutdown = CancellationToken::new();
        let registry = Arc::new(JobRegistry::new()); // no handlers registered

        let config = SchedulerConfig::default();
        let queue_config = QueueConfig::default();

        let poll_storage = Arc::clone(&storage);
        let poll_shutdown = shutdown.clone();
        let poll_handle = tokio::spawn(Scheduler::<InMemoryStorage>::queue_poll_loop(
            poll_storage,
            registry,
            queue_config,
            config,
            poll_shutdown,
        ));

        tokio::time::advance(Duration::from_millis(200)).await;
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(200)).await;
        tokio::task::yield_now().await;

        shutdown.cancel();
        let _ = poll_handle.await;

        let stored = storage.get_job(&job.id).await.unwrap().unwrap();
        assert_eq!(stored.state, JobState::DeadLetter);
    }
}
