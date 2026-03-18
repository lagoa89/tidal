use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use tracing::{debug, error, info, warn};

use crate::cancellation::CancellationToken;
use crate::error::JobError;
use crate::job::{Execute, JobContext, JobOutcome, StoredJob};
use crate::retry::RetryPolicy;
use crate::schedule::Schedule;
use crate::storage::Storage;

/// Execute a single job: build context, run the handler, handle the outcome.
///
/// This function is spawned as a Tokio task per dequeued job. It manages
/// the heartbeat background loop, runs the handler, and routes the result
/// through completion or failure handling.
pub async fn execute_job<S: Storage>(
    storage: Arc<S>,
    job: StoredJob,
    handler: Arc<dyn Execute>,
    shutdown_token: CancellationToken,
    heartbeat_interval: Duration,
    retry_policy: RetryPolicy,
) {
    let job_id = job.id;
    let job_type = job.job_type.clone();
    let worker_id = job.worker_id.clone().unwrap_or_default();

    info!(
        job_id = %job_id,
        job_type = %job_type,
        attempt = job.attempt,
        "executing job"
    );

    // Create a child cancellation token for this specific job
    let job_token = shutdown_token.child_token();

    let ctx = JobContext::new(
        job_id,
        job_type.clone(),
        job.attempt,
        job.queue.clone(),
        job.next_run_at.unwrap_or_else(Utc::now),
        Utc::now(),
        worker_id.clone(),
        job_token.clone(),
    );

    // Spawn heartbeat background task
    let hb_storage = Arc::clone(&storage);
    let hb_job_id = job_id;
    let hb_worker_id = worker_id.clone();
    let hb_token = job_token.clone();
    let heartbeat_handle = tokio::spawn(async move {
        let mut interval = tokio::time::interval(heartbeat_interval);
        interval.tick().await; // skip immediate first tick
        loop {
            tokio::select! {
                _ = interval.tick() => {
                    if let Err(e) = hb_storage.heartbeat(&hb_job_id, &hb_worker_id).await {
                        warn!(job_id = %hb_job_id, error = %e, "heartbeat failed");
                    }
                }
                _ = hb_token.cancelled() => break,
            }
        }
    });

    // Run the job handler, racing against shutdown
    let result = tokio::select! {
        res = handler.execute(&ctx) => res,
        _ = shutdown_token.cancelled() => Err(JobError::Cancelled),
    };

    // Cancel the heartbeat task
    job_token.cancel();
    let _ = heartbeat_handle.await;

    match result {
        Ok(()) => {
            info!(job_id = %job_id, job_type = %job_type, "job completed successfully");
            if let Err(e) = storage.complete(&job_id, &JobOutcome::Success).await {
                error!(job_id = %job_id, error = %e, "failed to mark job as completed");
            }
            handle_recurring_reschedule(storage.as_ref(), &job).await;
        }
        Err(err) => {
            warn!(job_id = %job_id, job_type = %job_type, error = %err, "job failed");
            handle_job_failure(storage.as_ref(), &job, err, &retry_policy).await;
        }
    }
}

/// Route a job failure to the appropriate storage action based on error type
/// and retry policy.
async fn handle_job_failure<S: Storage>(
    storage: &S,
    job: &StoredJob,
    error: JobError,
    retry_policy: &RetryPolicy,
) {
    let job_id = &job.id;

    match error {
        JobError::Permanent(ref e) => {
            info!(job_id = %job_id, error = %e, "permanent failure, moving to dead letter");
            if let Err(se) = storage.dead_letter(job_id).await {
                error!(job_id = %job_id, error = %se, "failed to dead-letter job");
            }
        }
        JobError::Cancelled => {
            info!(job_id = %job_id, "job cancelled");
            if let Err(se) = storage.cancel(job_id).await {
                error!(job_id = %job_id, error = %se, "failed to cancel job");
            }
        }
        JobError::RateLimited {
            ref error,
            retry_after,
        } => {
            let next_retry = Utc::now()
                + chrono::Duration::from_std(retry_after).unwrap_or(chrono::Duration::seconds(60));
            info!(
                job_id = %job_id,
                error = %error,
                retry_after_secs = retry_after.as_secs(),
                "rate limited, scheduling retry"
            );
            if let Err(se) = storage
                .fail(job_id, &format!("rate limited: {error}"), Some(next_retry))
                .await
            {
                error!(job_id = %job_id, error = %se, "failed to record rate-limited failure");
            }
        }
        JobError::Transient(_) => {
            handle_retryable_failure(storage, job, &error.to_string(), retry_policy).await;
        }
        JobError::Timeout => {
            handle_retryable_failure(storage, job, "timeout", retry_policy).await;
        }
    }
}

/// Handle a retryable failure (Transient or Timeout): check retry budget,
/// compute delay, and either schedule a retry or dead-letter the job.
async fn handle_retryable_failure<S: Storage>(
    storage: &S,
    job: &StoredJob,
    error_msg: &str,
    retry_policy: &RetryPolicy,
) {
    let job_id = &job.id;
    let attempt = job.attempt;

    match calculate_retry_delay(retry_policy, attempt) {
        Some(delay) => {
            let next_retry = Utc::now()
                + chrono::Duration::from_std(delay).unwrap_or(chrono::Duration::seconds(60));
            debug!(
                job_id = %job_id,
                attempt = attempt,
                delay_secs = delay.as_secs(),
                "scheduling retry"
            );
            if let Err(se) = storage.fail(job_id, error_msg, Some(next_retry)).await {
                error!(job_id = %job_id, error = %se, "failed to record failure for retry");
            }
        }
        None => {
            info!(
                job_id = %job_id,
                attempt = attempt,
                "retry budget exhausted, moving to dead letter"
            );
            if let Err(se) = storage.fail(job_id, error_msg, None).await {
                error!(job_id = %job_id, error = %se, "failed to record final failure");
            }
            if let Err(se) = storage.dead_letter(job_id).await {
                error!(job_id = %job_id, error = %se, "failed to dead-letter job");
            }
        }
    }
}

/// Calculate the delay before the next retry attempt, or `None` if the
/// retry budget is exhausted.
pub fn calculate_retry_delay(policy: &RetryPolicy, attempt: u32) -> Option<Duration> {
    match policy {
        RetryPolicy::None => None,
        RetryPolicy::Fixed { delay, max_retries } => {
            if attempt < *max_retries {
                Some(*delay)
            } else {
                None
            }
        }
        RetryPolicy::Exponential {
            base,
            max_delay,
            jitter,
            max_retries,
        } => {
            if attempt < *max_retries {
                let exp = base.as_millis() as u64 * 2u64.saturating_pow(attempt);
                let capped = std::cmp::min(exp, max_delay.as_millis() as u64);
                let with_jitter = if *jitter {
                    // Simple deterministic jitter: add up to 10% of the delay
                    let jitter_amount = capped / 10;
                    // Use attempt as a simple source of variation
                    let jitter_offset = (attempt as u64 * 7 + 3) % (jitter_amount.max(1));
                    capped + jitter_offset
                } else {
                    capped
                };
                Some(Duration::from_millis(with_jitter))
            } else {
                None
            }
        }
    }
}

/// After a successful job completion, reschedule recurring jobs for their
/// next execution.
async fn handle_recurring_reschedule<S: Storage>(storage: &S, job: &StoredJob) {
    let schedule = match job.schedule_type.as_str() {
        "cron" => {
            if let Some(ref expr) = job.schedule_expr {
                Schedule::Cron(expr.clone())
            } else {
                return;
            }
        }
        "interval" => {
            if let Some(ref expr) = job.schedule_expr {
                // Parse interval from seconds stored as string
                if let Ok(secs) = expr.parse::<u64>() {
                    Schedule::Interval(Duration::from_secs(secs))
                } else {
                    return;
                }
            } else {
                return;
            }
        }
        _ => return, // "once" or unknown — no reschedule
    };

    let job_id = &job.id;
    let now = Utc::now();

    match schedule {
        Schedule::Cron(ref expr) => match cron::Schedule::from_str(expr) {
            Ok(cron_schedule) => {
                if let Some(next) = cron_schedule.upcoming(Utc).next() {
                    debug!(job_id = %job_id, next = %next, "scheduling next cron occurrence");
                    if let Err(e) = storage.schedule_next(job_id, next).await {
                        error!(job_id = %job_id, error = %e, "failed to schedule next cron run");
                    }
                }
            }
            Err(e) => {
                error!(job_id = %job_id, cron_expr = %expr, error = %e, "invalid cron expression");
            }
        },
        Schedule::Interval(dur) => {
            let next =
                now + chrono::Duration::from_std(dur).unwrap_or(chrono::Duration::seconds(60));
            debug!(job_id = %job_id, next = %next, "scheduling next interval occurrence");
            if let Err(e) = storage.schedule_next(job_id, next).await {
                error!(job_id = %job_id, error = %e, "failed to schedule next interval run");
            }
        }
        Schedule::Once => {} // no-op
    }
}

// Need this for cron parsing
use std::str::FromStr;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::JobResult;
    use crate::job::{Execute, JobContext, JobState};
    use crate::test_support::{make_test_job, InMemoryStorage};

    struct SuccessHandler;

    #[async_trait::async_trait]
    impl Execute for SuccessHandler {
        async fn execute(&self, _ctx: &JobContext) -> JobResult {
            Ok(())
        }
    }

    struct FailHandler;

    #[async_trait::async_trait]
    impl Execute for FailHandler {
        async fn execute(&self, _ctx: &JobContext) -> JobResult {
            Err(JobError::Transient("test failure".into()))
        }
    }

    struct PermanentFailHandler;

    #[async_trait::async_trait]
    impl Execute for PermanentFailHandler {
        async fn execute(&self, _ctx: &JobContext) -> JobResult {
            Err(JobError::Permanent("fatal".into()))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn execute_job_success() {
        let storage = Arc::new(InMemoryStorage::new());
        let job = make_test_job("test", JobState::Running);
        storage.enqueue(&job).await.unwrap();

        let token = CancellationToken::new();
        execute_job(
            Arc::clone(&storage),
            job.clone(),
            Arc::new(SuccessHandler),
            token,
            Duration::from_secs(30),
            RetryPolicy::None,
        )
        .await;

        let stored = storage.get_job(&job.id).await.unwrap().unwrap();
        assert_eq!(stored.state, JobState::Completed);
    }

    #[tokio::test(start_paused = true)]
    async fn execute_job_transient_failure_with_retry() {
        let storage = Arc::new(InMemoryStorage::new());
        let mut job = make_test_job("test", JobState::Running);
        job.max_retries = 3;
        storage.enqueue(&job).await.unwrap();

        let token = CancellationToken::new();
        execute_job(
            Arc::clone(&storage),
            job.clone(),
            Arc::new(FailHandler),
            token,
            Duration::from_secs(30),
            RetryPolicy::Fixed {
                delay: Duration::from_secs(10),
                max_retries: 3,
            },
        )
        .await;

        let stored = storage.get_job(&job.id).await.unwrap().unwrap();
        assert_eq!(stored.state, JobState::Retrying);
        assert!(stored.next_run_at.is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn execute_job_permanent_failure_dead_letters() {
        let storage = Arc::new(InMemoryStorage::new());
        let job = make_test_job("test", JobState::Running);
        storage.enqueue(&job).await.unwrap();

        let token = CancellationToken::new();
        execute_job(
            Arc::clone(&storage),
            job.clone(),
            Arc::new(PermanentFailHandler),
            token,
            Duration::from_secs(30),
            RetryPolicy::None,
        )
        .await;

        let stored = storage.get_job(&job.id).await.unwrap().unwrap();
        assert_eq!(stored.state, JobState::DeadLetter);
    }

    #[test]
    fn calculate_retry_delay_none_policy() {
        assert!(calculate_retry_delay(&RetryPolicy::None, 0).is_none());
    }

    #[test]
    fn calculate_retry_delay_fixed_within_budget() {
        let delay = calculate_retry_delay(
            &RetryPolicy::Fixed {
                delay: Duration::from_secs(5),
                max_retries: 3,
            },
            1,
        );
        assert_eq!(delay, Some(Duration::from_secs(5)));
    }

    #[test]
    fn calculate_retry_delay_fixed_exhausted() {
        let delay = calculate_retry_delay(
            &RetryPolicy::Fixed {
                delay: Duration::from_secs(5),
                max_retries: 3,
            },
            3,
        );
        assert!(delay.is_none());
    }

    #[test]
    fn calculate_retry_delay_exponential() {
        let policy = RetryPolicy::Exponential {
            base: Duration::from_secs(1),
            max_delay: Duration::from_secs(60),
            jitter: false,
            max_retries: 5,
        };

        let d0 = calculate_retry_delay(&policy, 0).unwrap();
        let d1 = calculate_retry_delay(&policy, 1).unwrap();
        let d2 = calculate_retry_delay(&policy, 2).unwrap();

        assert_eq!(d0, Duration::from_millis(1000));
        assert_eq!(d1, Duration::from_millis(2000));
        assert_eq!(d2, Duration::from_millis(4000));
    }

    #[test]
    fn calculate_retry_delay_exponential_capped() {
        let policy = RetryPolicy::Exponential {
            base: Duration::from_secs(1),
            max_delay: Duration::from_secs(3),
            jitter: false,
            max_retries: 10,
        };

        let d5 = calculate_retry_delay(&policy, 5).unwrap();
        assert_eq!(d5, Duration::from_secs(3));
    }

    #[test]
    fn calculate_retry_delay_exponential_exhausted() {
        let policy = RetryPolicy::Exponential {
            base: Duration::from_secs(1),
            max_delay: Duration::from_secs(60),
            jitter: false,
            max_retries: 3,
        };

        assert!(calculate_retry_delay(&policy, 3).is_none());
    }
}
