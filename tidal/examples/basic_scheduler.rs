use std::time::Duration;

use anyhow::Result;
use serde_json::json;
use tracing::info;

use tidal::prelude::*;
use tidal::storage::Storage;
use tidal_test_support::InMemoryStorage;

// ---------------------------------------------------------------------------
// Demo job handlers
// ---------------------------------------------------------------------------

/// A simple job that always succeeds.
struct GreetJob;

#[async_trait::async_trait]
impl Execute for GreetJob {
    async fn execute(&self, ctx: &JobContext) -> JobResult {
        let name = ctx.job_id.to_string().chars().take(8).collect::<String>();
        info!(job_id = %ctx.job_id, "Hello from GreetJob! id prefix = {name}");
        Ok(())
    }
}

/// A flaky job that fails ~50% of the time, demonstrating retry behaviour.
struct FlakyJob;

#[async_trait::async_trait]
impl Execute for FlakyJob {
    async fn execute(&self, ctx: &JobContext) -> JobResult {
        // Use attempt number to deterministically alternate success/failure
        if ctx.attempt % 2 == 0 {
            info!(job_id = %ctx.job_id, attempt = ctx.attempt, "FlakyJob succeeded on this attempt");
            Ok(())
        } else {
            info!(job_id = %ctx.job_id, attempt = ctx.attempt, "FlakyJob failing on this attempt");
            Err(JobError::Transient(
                format!("flaky failure on attempt {}", ctx.attempt).into(),
            ))
        }
    }
}

/// A slow job that periodically checks for cancellation.
struct SlowJob;

#[async_trait::async_trait]
impl Execute for SlowJob {
    async fn execute(&self, ctx: &JobContext) -> JobResult {
        for step in 1..=5 {
            ctx.check_cancelled()?;
            info!(job_id = %ctx.job_id, step, "SlowJob working...");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        info!(job_id = %ctx.job_id, "SlowJob completed all steps");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() -> Result<()> {
    // Initialise tracing
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "tidal=info,basic_scheduler=info".into()),
        )
        .init();

    info!("starting basic_scheduler example");

    // Use InMemoryStorage for this example (no database required).
    // In production you'd use tidal_storage_postgres::PostgresStorage.
    let storage = InMemoryStorage::new();

    // Pre-seed some jobs
    let now = chrono::Utc::now();

    let greet_job = StoredJob {
        id: uuid::Uuid::new_v4(),
        job_type: "greet".to_string(),
        job_data: json!({"message": "hello world"}),
        state: JobState::Enqueued,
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
    };

    let flaky_job = StoredJob {
        id: uuid::Uuid::new_v4(),
        job_type: "flaky".to_string(),
        job_data: json!({}),
        state: JobState::Enqueued,
        queue: "default".to_string(),
        priority: 0,
        schedule_type: "once".to_string(),
        schedule_expr: None,
        schedule_id: None,
        next_run_at: Some(now),
        last_run_at: None,
        attempt: 0,
        max_retries: 3,
        last_error: None,
        worker_id: None,
        started_at: None,
        completed_at: None,
        created_at: now,
        updated_at: now,
    };

    let slow_job = StoredJob {
        id: uuid::Uuid::new_v4(),
        job_type: "slow".to_string(),
        job_data: json!({}),
        state: JobState::Enqueued,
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
    };

    // Enqueue via storage before starting the scheduler
    storage.enqueue(&greet_job).await?;
    storage.enqueue(&flaky_job).await?;
    storage.enqueue(&slow_job).await?;

    info!("enqueued 3 demo jobs");

    // Build and run the scheduler
    let scheduler = SchedulerBuilder::new(storage)
        .register("greet", GreetJob)
        .register("flaky", FlakyJob)
        .register("slow", SlowJob)
        .default_retry_policy(RetryPolicy::Fixed {
            delay: Duration::from_secs(2),
            max_retries: 3,
        })
        .build();

    info!("scheduler built, starting run loop (press Ctrl+C to stop)");
    scheduler.run().await.map_err(|e| anyhow::anyhow!("{e}"))?;

    Ok(())
}
