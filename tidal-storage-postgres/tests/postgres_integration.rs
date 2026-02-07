//! End-to-end integration tests for PostgresStorage.
//!
//! These tests exercise real job lifecycle operations against a live PostgreSQL
//! database. They verify behaviour both through the Storage trait API and by
//! querying the underlying database tables directly with raw SQL.
//!
//! Each test uses a unique queue name (derived from a UUID) so that tests
//! running in parallel never interfere with each other.
//!
//! Requirements:
//!   - PostgreSQL running at the URL returned by `tidal_test_support::database_url()`
//!   - Migrations already applied (tables exist)

use std::collections::HashSet;
use std::time::Duration;

use chrono::Utc;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use tidal_core::job::{JobOutcome, JobState};
use tidal_core::progress::Progress;
use tidal_core::retention::RetentionPolicy;
use tidal_core::storage::Storage;
use tidal_storage_postgres::PostgresStorage;
use tidal_test_support::fixtures::JobBuilder;
use tidal_test_support::helpers::{database_url, init_test_tracing};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Delete all rows from every Tidal table so each test starts from a clean slate.
/// Called once at the top of each test. Because tests run in parallel, we scope
/// most assertions to the unique queue rather than relying on global counts.
async fn clean_db(pool: &PgPool) {
    sqlx::query("DELETE FROM tidal_job_executions")
        .execute(pool)
        .await
        .expect("failed to clean tidal_job_executions");
    sqlx::query("DELETE FROM tidal_dead_letters")
        .execute(pool)
        .await
        .expect("failed to clean tidal_dead_letters");
    sqlx::query("DELETE FROM tidal_unique_locks")
        .execute(pool)
        .await
        .expect("failed to clean tidal_unique_locks");
    sqlx::query("DELETE FROM tidal_locks")
        .execute(pool)
        .await
        .expect("failed to clean tidal_locks");
    sqlx::query("DELETE FROM tidal_rate_limits")
        .execute(pool)
        .await
        .expect("failed to clean tidal_rate_limits");
    sqlx::query("DELETE FROM tidal_jobs")
        .execute(pool)
        .await
        .expect("failed to clean tidal_jobs");
}

/// Generate a unique queue name for test isolation.
fn unique_queue(prefix: &str) -> String {
    format!("{}-{}", prefix, Uuid::new_v4())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Full job lifecycle: enqueue -> dequeue -> complete.
///
/// Walks a single job through every state transition and verifies each one
/// both through the Storage API and via direct SQL queries against the
/// tidal_jobs and tidal_job_executions tables.
#[tokio::test]
async fn test_full_job_lifecycle() {
    init_test_tracing();
    let pool = PgPool::connect(&database_url())
        .await
        .expect("failed to connect");
    let storage = PostgresStorage::new(pool.clone());
    clean_db(&pool).await;

    let queue = unique_queue("lifecycle");

    // -- Step 1: Enqueue a job -------------------------------------------------
    let job = JobBuilder::new("send_email")
        .queue(&queue)
        .job_data(serde_json::json!({"to": "user@example.com", "subject": "Hello"}))
        .build();
    let job_id = job.id;

    storage.enqueue(&job).await.expect("enqueue failed");
    println!("[lifecycle] Enqueued job {job_id}");

    // Verify via direct SQL: the row exists with state = 'scheduled'
    let row = sqlx::query("SELECT state, worker_id, completed_at FROM tidal_jobs WHERE id = $1")
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .expect("job not found in DB after enqueue");

    let state: String = row.get("state");
    let worker_id: Option<String> = row.get("worker_id");
    let completed_at: Option<chrono::DateTime<Utc>> = row.get("completed_at");

    assert_eq!(
        state, "scheduled",
        "job should be 'scheduled' after enqueue"
    );
    assert!(
        worker_id.is_none(),
        "worker_id should be NULL before dequeue"
    );
    assert!(
        completed_at.is_none(),
        "completed_at should be NULL before completion"
    );
    println!("[lifecycle] DB confirms: state=scheduled, worker_id=NULL, completed_at=NULL");
    tracing::info!(job_id = %job_id, "verified scheduled state in DB");

    // -- Step 2: Dequeue the job -----------------------------------------------
    let dequeued = storage
        .dequeue("worker-alpha", &queue, 10)
        .await
        .expect("dequeue failed");
    assert_eq!(dequeued.len(), 1, "should dequeue exactly 1 job");
    assert_eq!(dequeued[0].id, job_id);
    println!("[lifecycle] Dequeued job {job_id} by worker-alpha");

    // Verify via direct SQL: state = 'running', worker_id set, attempt incremented
    let row = sqlx::query("SELECT state, worker_id, attempt FROM tidal_jobs WHERE id = $1")
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .expect("job not found in DB after dequeue");

    let state: String = row.get("state");
    let worker_id: Option<String> = row.get("worker_id");
    let attempt: i32 = row.get("attempt");

    assert_eq!(state, "running", "job should be 'running' after dequeue");
    assert_eq!(
        worker_id.as_deref(),
        Some("worker-alpha"),
        "worker_id should be set to the dequeueing worker"
    );
    assert_eq!(attempt, 1, "attempt should be 1 after first dequeue");
    println!("[lifecycle] DB confirms: state=running, worker_id=worker-alpha, attempt=1");
    tracing::info!(job_id = %job_id, "verified running state in DB");

    // -- Step 3: Complete the job ----------------------------------------------
    storage
        .complete(&job_id, &JobOutcome::Success)
        .await
        .expect("complete failed");
    println!("[lifecycle] Completed job {job_id}");

    // Verify via direct SQL: state = 'completed', completed_at set
    let row = sqlx::query("SELECT state, completed_at, last_error FROM tidal_jobs WHERE id = $1")
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .expect("job not found in DB after complete");

    let state: String = row.get("state");
    let completed_at: Option<chrono::DateTime<Utc>> = row.get("completed_at");
    let last_error: Option<String> = row.get("last_error");

    assert_eq!(
        state, "completed",
        "job should be 'completed' after complete()"
    );
    assert!(
        completed_at.is_some(),
        "completed_at should be set after completion"
    );
    assert!(last_error.is_none(), "last_error should be NULL on success");
    println!(
        "[lifecycle] DB confirms: state=completed, completed_at={:?}",
        completed_at.unwrap()
    );

    // -- Step 4: Verify execution history in tidal_job_executions ---------------
    let exec_row = sqlx::query(
        "SELECT job_id, attempt, worker_id, state, duration_ms, error FROM tidal_job_executions WHERE job_id = $1",
    )
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .expect("execution record not found in DB");

    let exec_job_id: Uuid = exec_row.get("job_id");
    let exec_attempt: i32 = exec_row.get("attempt");
    let exec_worker: String = exec_row.get("worker_id");
    let exec_state: String = exec_row.get("state");
    let exec_error: Option<String> = exec_row.get("error");

    assert_eq!(exec_job_id, job_id);
    assert_eq!(exec_attempt, 1);
    assert_eq!(exec_worker, "worker-alpha");
    assert_eq!(exec_state, "completed");
    assert!(exec_error.is_none());
    println!(
        "[lifecycle] DB confirms execution record: attempt=1, worker=worker-alpha, state=completed"
    );

    // Also verify through the Storage trait API
    let history = storage
        .get_execution_history(&job_id)
        .await
        .expect("get_execution_history failed");
    assert_eq!(history.len(), 1, "should have exactly 1 execution record");
    assert_eq!(history[0].attempt, 1);
    assert_eq!(history[0].worker_id, "worker-alpha");
    println!("[lifecycle] get_execution_history() confirms 1 record");

    tracing::info!(job_id = %job_id, "full lifecycle test passed");
    println!("[lifecycle] PASSED: full job lifecycle verified end-to-end");
}

/// Failure and retry lifecycle.
///
/// Enqueues a job with retries allowed, fails it with a retry time, verifies
/// the 'retrying' state, dequeues the retry, then fails it permanently.
#[tokio::test]
async fn test_job_failure_and_retry() {
    init_test_tracing();
    let pool = PgPool::connect(&database_url())
        .await
        .expect("failed to connect");
    let storage = PostgresStorage::new(pool.clone());
    clean_db(&pool).await;

    let queue = unique_queue("retry");

    // -- Step 1: Enqueue a job with max_retries = 3 ----------------------------
    let job = JobBuilder::new("flaky_import")
        .queue(&queue)
        .max_retries(3)
        .job_data(serde_json::json!({"file": "data.csv"}))
        .build();
    let job_id = job.id;

    storage.enqueue(&job).await.expect("enqueue failed");
    println!("[retry] Enqueued job {job_id} with max_retries=3");

    // -- Step 2: Dequeue it (first attempt) ------------------------------------
    let dequeued = storage
        .dequeue("worker-1", &queue, 10)
        .await
        .expect("dequeue failed");
    assert_eq!(dequeued.len(), 1);
    assert_eq!(dequeued[0].id, job_id);
    println!("[retry] Dequeued job {job_id} (attempt 1)");

    // -- Step 3: Fail with a next_retry_at to trigger 'retrying' ---------------
    let retry_at = Utc::now() - chrono::Duration::seconds(1); // in the past so it's immediately eligible
    storage
        .fail(&job_id, "connection timeout", Some(retry_at))
        .await
        .expect("fail with retry failed");
    println!("[retry] Failed job with next_retry_at={retry_at}");

    // Verify via direct SQL: state = 'retrying', last_error set
    let row = sqlx::query("SELECT state, last_error, next_run_at FROM tidal_jobs WHERE id = $1")
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .expect("job not found in DB after fail");

    let state: String = row.get("state");
    let last_error: Option<String> = row.get("last_error");
    let next_run_at: Option<chrono::DateTime<Utc>> = row.get("next_run_at");

    assert_eq!(
        state, "retrying",
        "job should be 'retrying' after fail with retry_at"
    );
    assert_eq!(
        last_error.as_deref(),
        Some("connection timeout"),
        "last_error should be set"
    );
    assert!(next_run_at.is_some(), "next_run_at should be set for retry");
    println!("[retry] DB confirms: state=retrying, last_error='connection timeout'");
    tracing::info!(job_id = %job_id, "verified retrying state in DB");

    // -- Step 4: Dequeue again (simulating the retry) --------------------------
    let dequeued = storage
        .dequeue("worker-2", &queue, 10)
        .await
        .expect("retry dequeue failed");
    assert_eq!(dequeued.len(), 1, "retrying job should be dequeued again");
    assert_eq!(dequeued[0].id, job_id);
    println!("[retry] Dequeued job {job_id} again (retry attempt)");

    // Verify attempt incremented
    let row = sqlx::query("SELECT attempt, state FROM tidal_jobs WHERE id = $1")
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    let attempt: i32 = row.get("attempt");
    let state: String = row.get("state");
    assert_eq!(state, "running");
    assert_eq!(attempt, 2, "attempt should be 2 after second dequeue");
    println!("[retry] DB confirms: state=running, attempt=2");

    // -- Step 5: Fail permanently (no next_retry_at) ---------------------------
    storage
        .fail(&job_id, "permanent parse error", None)
        .await
        .expect("permanent fail failed");
    println!("[retry] Failed job permanently (no retry)");

    // Verify via direct SQL: state = 'failed'
    let row = sqlx::query("SELECT state, last_error, completed_at FROM tidal_jobs WHERE id = $1")
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .unwrap();

    let state: String = row.get("state");
    let last_error: Option<String> = row.get("last_error");

    assert_eq!(
        state, "failed",
        "job should be 'failed' after permanent failure"
    );
    assert_eq!(last_error.as_deref(), Some("permanent parse error"));
    println!("[retry] DB confirms: state=failed, last_error='permanent parse error'");

    tracing::info!(job_id = %job_id, "retry lifecycle test passed");
    println!("[retry] PASSED: failure and retry lifecycle verified end-to-end");
}

/// Dead letter flow.
///
/// Enqueues a job, fails it, moves it to the dead letter queue, and verifies
/// that entries appear in both tidal_jobs (state = 'dead_letter') and the
/// tidal_dead_letters table.
#[tokio::test]
async fn test_dead_letter_flow() {
    init_test_tracing();
    let pool = PgPool::connect(&database_url())
        .await
        .expect("failed to connect");
    let storage = PostgresStorage::new(pool.clone());
    clean_db(&pool).await;

    let queue = unique_queue("deadletter");

    // -- Step 1: Enqueue and dequeue to get it running -------------------------
    let job = JobBuilder::new("risky_job")
        .queue(&queue)
        .job_data(serde_json::json!({"payload": "important_data"}))
        .build();
    let job_id = job.id;

    storage.enqueue(&job).await.expect("enqueue failed");
    let dequeued = storage
        .dequeue("worker-1", &queue, 10)
        .await
        .expect("dequeue failed");
    assert_eq!(dequeued.len(), 1);
    assert_eq!(dequeued[0].id, job_id);
    println!("[dead-letter] Enqueued and dequeued job {job_id}");

    // -- Step 2: Fail the job (no retry) to set last_error ---------------------
    storage
        .fail(&job_id, "fatal: out of memory", None)
        .await
        .expect("fail failed");
    println!("[dead-letter] Failed job with 'fatal: out of memory'");

    // -- Step 3: Move to dead letter -------------------------------------------
    storage
        .dead_letter(&job_id)
        .await
        .expect("dead_letter failed");
    println!("[dead-letter] Moved job {job_id} to dead letter queue");

    // -- Step 4: Verify tidal_jobs.state = 'dead_letter' -----------------------
    let row = sqlx::query("SELECT state FROM tidal_jobs WHERE id = $1")
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .expect("job not found in tidal_jobs");

    let state: String = row.get("state");
    assert_eq!(
        state, "dead_letter",
        "tidal_jobs.state should be 'dead_letter'"
    );
    println!("[dead-letter] tidal_jobs confirms: state=dead_letter");

    // -- Step 5: Verify the tidal_dead_letters table has a corresponding entry -
    let dl_row = sqlx::query(
        "SELECT job_id, job_type, queue, last_error, attempts, job_data FROM tidal_dead_letters WHERE job_id = $1",
    )
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .expect("entry not found in tidal_dead_letters");

    let dl_job_id: Uuid = dl_row.get("job_id");
    let dl_job_type: String = dl_row.get("job_type");
    let dl_queue: String = dl_row.get("queue");
    let dl_last_error: Option<String> = dl_row.get("last_error");
    let dl_attempts: i32 = dl_row.get("attempts");
    let dl_job_data: serde_json::Value = dl_row.get("job_data");

    assert_eq!(dl_job_id, job_id);
    assert_eq!(dl_job_type, "risky_job");
    assert_eq!(dl_queue, queue);
    assert_eq!(dl_last_error.as_deref(), Some("fatal: out of memory"));
    assert_eq!(dl_attempts, 1, "attempts should reflect the attempt count");
    assert_eq!(dl_job_data["payload"], "important_data");
    println!(
        "[dead-letter] tidal_dead_letters confirms: job_type=risky_job, queue={queue}, error='fatal: out of memory', attempts=1"
    );

    tracing::info!(job_id = %job_id, "dead letter flow test passed");
    println!("[dead-letter] PASSED: dead letter flow verified in both tables");
}

/// Competing consumers with SKIP LOCKED.
///
/// Enqueues 5 jobs into an isolated queue, has two workers each request 3.
/// Because of SKIP LOCKED the first worker gets 3 and the second gets the
/// remaining 2. No job is handed to both workers.
#[tokio::test]
async fn test_competing_consumers_skip_locked() {
    init_test_tracing();
    let pool = PgPool::connect(&database_url())
        .await
        .expect("failed to connect");
    let storage = PostgresStorage::new(pool.clone());
    clean_db(&pool).await;

    let queue = unique_queue("skip-locked");

    // -- Step 1: Enqueue 5 jobs ------------------------------------------------
    let mut job_ids = Vec::new();
    for i in 0..5 {
        let job = JobBuilder::new("batch_task")
            .queue(&queue)
            .job_data(serde_json::json!({"index": i}))
            .build();
        job_ids.push(job.id);
        storage.enqueue(&job).await.expect("enqueue failed");
    }
    println!("[skip-locked] Enqueued 5 jobs: {:?}", job_ids);

    // Verify 5 jobs in this queue
    let total = sqlx::query("SELECT COUNT(*) as cnt FROM tidal_jobs WHERE queue = $1")
        .bind(&queue)
        .fetch_one(&pool)
        .await
        .unwrap()
        .get::<i64, _>("cnt");
    assert_eq!(total, 5, "should have 5 jobs in this queue");

    // -- Step 2: Worker-1 dequeues up to 3 -------------------------------------
    let batch_1 = storage
        .dequeue("worker-1", &queue, 3)
        .await
        .expect("worker-1 dequeue failed");
    println!(
        "[skip-locked] worker-1 got {} jobs: {:?}",
        batch_1.len(),
        batch_1.iter().map(|j| j.id).collect::<Vec<_>>()
    );
    assert_eq!(batch_1.len(), 3, "worker-1 should get exactly 3 jobs");

    // -- Step 3: Worker-2 dequeues up to 3 (should only get 2) -----------------
    let batch_2 = storage
        .dequeue("worker-2", &queue, 3)
        .await
        .expect("worker-2 dequeue failed");
    println!(
        "[skip-locked] worker-2 got {} jobs: {:?}",
        batch_2.len(),
        batch_2.iter().map(|j| j.id).collect::<Vec<_>>()
    );
    assert_eq!(batch_2.len(), 2, "worker-2 should get the remaining 2 jobs");

    // -- Step 4: Verify no overlap in assigned jobs ----------------------------
    let ids_1: HashSet<Uuid> = batch_1.iter().map(|j| j.id).collect();
    let ids_2: HashSet<Uuid> = batch_2.iter().map(|j| j.id).collect();
    let overlap: HashSet<_> = ids_1.intersection(&ids_2).collect();

    assert!(
        overlap.is_empty(),
        "SKIP LOCKED violation: jobs assigned to both workers: {:?}",
        overlap
    );
    println!("[skip-locked] No overlap between worker-1 and worker-2 -- SKIP LOCKED works!");

    // -- Step 5: Verify all 5 are now 'running' in the DB ----------------------
    let running_count = sqlx::query(
        "SELECT COUNT(*) as cnt FROM tidal_jobs WHERE state = 'running' AND queue = $1",
    )
    .bind(&queue)
    .fetch_one(&pool)
    .await
    .unwrap()
    .get::<i64, _>("cnt");

    assert_eq!(running_count, 5, "all 5 jobs should be 'running'");

    // Verify worker assignments via direct SQL
    let w1_count = sqlx::query(
        "SELECT COUNT(*) as cnt FROM tidal_jobs WHERE worker_id = 'worker-1' AND queue = $1",
    )
    .bind(&queue)
    .fetch_one(&pool)
    .await
    .unwrap()
    .get::<i64, _>("cnt");

    let w2_count = sqlx::query(
        "SELECT COUNT(*) as cnt FROM tidal_jobs WHERE worker_id = 'worker-2' AND queue = $1",
    )
    .bind(&queue)
    .fetch_one(&pool)
    .await
    .unwrap()
    .get::<i64, _>("cnt");

    assert_eq!(w1_count, 3, "worker-1 should own 3 jobs in DB");
    assert_eq!(w2_count, 2, "worker-2 should own 2 jobs in DB");
    println!("[skip-locked] DB confirms: worker-1 owns 3, worker-2 owns 2");

    tracing::info!("competing consumers test passed");
    println!("[skip-locked] PASSED: SKIP LOCKED competing consumers verified");
}

/// Cancel removes a job from the dequeue pool.
///
/// Enqueues 3 jobs, cancels one, then dequeues all. Only the 2 non-cancelled
/// jobs should be returned.
#[tokio::test]
async fn test_cancel_removes_from_dequeue_pool() {
    init_test_tracing();
    let pool = PgPool::connect(&database_url())
        .await
        .expect("failed to connect");
    let storage = PostgresStorage::new(pool.clone());
    clean_db(&pool).await;

    let queue = unique_queue("cancel");

    // -- Step 1: Enqueue 3 jobs ------------------------------------------------
    let mut jobs = Vec::new();
    for i in 0..3 {
        let job = JobBuilder::new("cancellable_task")
            .queue(&queue)
            .job_data(serde_json::json!({"index": i}))
            .build();
        jobs.push(job.clone());
        storage.enqueue(&job).await.expect("enqueue failed");
    }
    let cancel_id = jobs[1].id;
    println!("[cancel] Enqueued 3 jobs. Will cancel job[1] = {cancel_id}");

    // -- Step 2: Cancel the middle job -----------------------------------------
    storage.cancel(&cancel_id).await.expect("cancel failed");
    println!("[cancel] Cancelled job {cancel_id}");

    // Verify via direct SQL: state = 'cancelled'
    let row = sqlx::query("SELECT state FROM tidal_jobs WHERE id = $1")
        .bind(cancel_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    let state: String = row.get("state");
    assert_eq!(state, "cancelled");
    println!("[cancel] DB confirms: job {cancel_id} state=cancelled");

    // -- Step 3: Dequeue all remaining jobs ------------------------------------
    let dequeued = storage
        .dequeue("worker-1", &queue, 10)
        .await
        .expect("dequeue failed");

    assert_eq!(
        dequeued.len(),
        2,
        "should only dequeue 2 jobs (cancelled job excluded)"
    );
    let dequeued_ids: HashSet<Uuid> = dequeued.iter().map(|j| j.id).collect();
    assert!(
        !dequeued_ids.contains(&cancel_id),
        "cancelled job should NOT appear in dequeue results"
    );
    println!(
        "[cancel] Dequeued 2 jobs (cancelled job {cancel_id} correctly skipped): {:?}",
        dequeued_ids
    );

    // -- Step 4: Verify final DB state -----------------------------------------
    let running_count = sqlx::query(
        "SELECT COUNT(*) as cnt FROM tidal_jobs WHERE state = 'running' AND queue = $1",
    )
    .bind(&queue)
    .fetch_one(&pool)
    .await
    .unwrap()
    .get::<i64, _>("cnt");
    let cancelled_count = sqlx::query(
        "SELECT COUNT(*) as cnt FROM tidal_jobs WHERE state = 'cancelled' AND queue = $1",
    )
    .bind(&queue)
    .fetch_one(&pool)
    .await
    .unwrap()
    .get::<i64, _>("cnt");

    assert_eq!(running_count, 2);
    assert_eq!(cancelled_count, 1);
    println!("[cancel] DB confirms: 2 running, 1 cancelled");

    tracing::info!("cancel test passed");
    println!("[cancel] PASSED: cancel removes job from dequeue pool");
}

/// Progress updates are visible in the database.
///
/// Enqueues a job, dequeues it, reports progress with Steps { current: 50,
/// total: 100 }, then reads the tidal_jobs.progress JSONB column directly
/// via SQL to verify the data.
#[tokio::test]
async fn test_progress_updates_visible_in_db() {
    init_test_tracing();
    let pool = PgPool::connect(&database_url())
        .await
        .expect("failed to connect");
    let storage = PostgresStorage::new(pool.clone());
    clean_db(&pool).await;

    let queue = unique_queue("progress");

    // -- Step 1: Enqueue and dequeue -------------------------------------------
    let job = JobBuilder::new("long_running_export")
        .queue(&queue)
        .job_data(serde_json::json!({"format": "csv", "rows": 10000}))
        .build();
    let job_id = job.id;

    storage.enqueue(&job).await.expect("enqueue failed");
    let dequeued = storage
        .dequeue("worker-1", &queue, 10)
        .await
        .expect("dequeue failed");
    assert_eq!(dequeued.len(), 1);
    assert_eq!(dequeued[0].id, job_id);
    println!("[progress] Enqueued and dequeued job {job_id}");

    // -- Step 2: Report progress -----------------------------------------------
    let progress = Progress::Steps {
        current: 50,
        total: 100,
    };
    storage
        .update_progress(&job_id, &progress)
        .await
        .expect("update_progress failed");
    println!("[progress] Reported progress: Steps {{ current: 50, total: 100 }}");

    // -- Step 3: Read the progress column directly via SQL ---------------------
    let row = sqlx::query("SELECT progress FROM tidal_jobs WHERE id = $1")
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .expect("job not found");

    let progress_json: serde_json::Value = row.get("progress");
    println!(
        "[progress] Raw JSONB from tidal_jobs.progress = {}",
        progress_json
    );

    // The Progress::Steps variant serialises as {"Steps": {"current": 50, "total": 100}}
    assert!(
        progress_json.get("Steps").is_some(),
        "progress JSONB should contain a 'Steps' key, got: {progress_json}"
    );
    let steps = &progress_json["Steps"];
    assert_eq!(steps["current"], 50, "current step should be 50");
    assert_eq!(steps["total"], 100, "total steps should be 100");
    println!("[progress] DB confirms: Steps.current=50, Steps.total=100");

    tracing::info!(job_id = %job_id, "progress test passed");
    println!("[progress] PASSED: progress updates visible in DB JSONB column");
}

/// Distributed locking via tidal_locks.
///
/// Demonstrates acquire / contention / release / re-acquire flow and verifies
/// the tidal_locks table directly.
#[tokio::test]
async fn test_distributed_locking() {
    init_test_tracing();
    let pool = PgPool::connect(&database_url())
        .await
        .expect("failed to connect");
    let storage = PostgresStorage::new(pool.clone());
    clean_db(&pool).await;

    let ttl = Duration::from_secs(10);

    // Use a unique resource name so parallel tests don't collide on lock names
    let resource = format!("leader-{}", Uuid::new_v4());

    // -- Step 1: instance-1 acquires the lock ----------------------------------
    let acquired = storage
        .acquire_lock(&resource, "instance-1", ttl)
        .await
        .expect("acquire_lock failed");
    assert!(acquired, "instance-1 should acquire the lock");
    println!("[locking] instance-1 acquired '{resource}' lock");

    // Verify the tidal_locks table
    let row = sqlx::query(
        "SELECT resource, holder, acquired_at, expires_at FROM tidal_locks WHERE resource = $1",
    )
    .bind(&resource)
    .fetch_one(&pool)
    .await
    .expect("lock row not found in tidal_locks");

    let holder: String = row.get("holder");
    let expires_at: chrono::DateTime<Utc> = row.get("expires_at");
    assert_eq!(holder, "instance-1");
    assert!(expires_at > Utc::now(), "lock should not be expired yet");
    println!("[locking] tidal_locks confirms: holder=instance-1, expires_at={expires_at}");

    // -- Step 2: instance-2 tries to acquire the same lock (should fail) -------
    let acquired = storage
        .acquire_lock(&resource, "instance-2", ttl)
        .await
        .expect("acquire_lock failed");
    assert!(
        !acquired,
        "instance-2 should NOT acquire the lock while instance-1 holds it"
    );
    println!("[locking] instance-2 correctly denied the '{resource}' lock");

    // -- Step 3: instance-1 releases the lock ----------------------------------
    storage
        .release_lock(&resource, "instance-1")
        .await
        .expect("release_lock failed");
    println!("[locking] instance-1 released the '{resource}' lock");

    // Verify the row is gone
    let lock_count = sqlx::query("SELECT COUNT(*) as cnt FROM tidal_locks WHERE resource = $1")
        .bind(&resource)
        .fetch_one(&pool)
        .await
        .unwrap()
        .get::<i64, _>("cnt");
    assert_eq!(lock_count, 0, "lock row should be deleted after release");
    println!("[locking] tidal_locks confirms: no row for '{resource}'");

    // -- Step 4: instance-2 now acquires the lock successfully -----------------
    let acquired = storage
        .acquire_lock(&resource, "instance-2", ttl)
        .await
        .expect("acquire_lock failed");
    assert!(
        acquired,
        "instance-2 should acquire the lock after instance-1 released it"
    );
    println!("[locking] instance-2 acquired the '{resource}' lock");

    // Verify the updated holder
    let row = sqlx::query("SELECT holder FROM tidal_locks WHERE resource = $1")
        .bind(&resource)
        .fetch_one(&pool)
        .await
        .expect("lock row not found");
    let holder: String = row.get("holder");
    assert_eq!(holder, "instance-2");
    println!("[locking] tidal_locks confirms: holder=instance-2");

    tracing::info!("distributed locking test passed");
    println!("[locking] PASSED: distributed locking verified end-to-end");
}

/// Cleanup removes old jobs based on retention policy.
///
/// Inserts jobs in completed and failed states, backdates their updated_at
/// timestamps using direct SQL, then runs cleanup with a short retention
/// policy and verifies the jobs are gone.
#[tokio::test]
async fn test_cleanup_removes_old_jobs() {
    init_test_tracing();
    let pool = PgPool::connect(&database_url())
        .await
        .expect("failed to connect");
    let storage = PostgresStorage::new(pool.clone());
    clean_db(&pool).await;

    let queue = unique_queue("cleanup");

    // -- Step 1: Insert some completed and failed jobs -------------------------
    let completed_job = JobBuilder::new("old_completed")
        .queue(&queue)
        .state(JobState::Completed)
        .build();
    let failed_job = JobBuilder::new("old_failed")
        .queue(&queue)
        .state(JobState::Failed)
        .build();
    let fresh_job = JobBuilder::new("fresh_completed")
        .queue(&queue)
        .state(JobState::Completed)
        .build();

    let old_completed_id = completed_job.id;
    let old_failed_id = failed_job.id;
    let fresh_id = fresh_job.id;

    storage
        .enqueue(&completed_job)
        .await
        .expect("enqueue completed failed");
    storage
        .enqueue(&failed_job)
        .await
        .expect("enqueue failed job failed");
    storage
        .enqueue(&fresh_job)
        .await
        .expect("enqueue fresh failed");

    println!(
        "[cleanup] Enqueued 3 jobs: old_completed={old_completed_id}, old_failed={old_failed_id}, fresh={fresh_id}"
    );

    // -- Step 2: Backdate the old jobs via direct SQL --------------------------
    // Set updated_at to 60 days ago so they exceed the retention window
    let old_timestamp = Utc::now() - chrono::Duration::days(60);

    sqlx::query("UPDATE tidal_jobs SET updated_at = $1 WHERE id = $2")
        .bind(old_timestamp)
        .bind(old_completed_id)
        .execute(&pool)
        .await
        .expect("backdate completed failed");

    sqlx::query("UPDATE tidal_jobs SET updated_at = $1 WHERE id = $2")
        .bind(old_timestamp)
        .bind(old_failed_id)
        .execute(&pool)
        .await
        .expect("backdate failed failed");

    println!("[cleanup] Backdated old_completed and old_failed to {old_timestamp}");

    // Verify we have 3 jobs in this queue
    let pre_count = sqlx::query("SELECT COUNT(*) as cnt FROM tidal_jobs WHERE queue = $1")
        .bind(&queue)
        .fetch_one(&pool)
        .await
        .unwrap()
        .get::<i64, _>("cnt");
    assert_eq!(pre_count, 3, "should have 3 jobs before cleanup");
    println!("[cleanup] Pre-cleanup job count: {pre_count}");

    // -- Step 3: Run cleanup with a short retention policy ----------------------
    // 1-day retention for completed and failed means the 60-day-old jobs will be removed.
    let policy = RetentionPolicy {
        completed: Duration::from_secs(86400),       // 1 day
        failed: Duration::from_secs(86400),          // 1 day
        dead_letter: Duration::from_secs(86400 * 7), // 7 days
        skipped: Duration::from_secs(86400),         // 1 day
        cleanup_interval: Duration::from_secs(3600),
    };

    let stats = storage.cleanup(&policy).await.expect("cleanup failed");
    println!(
        "[cleanup] Cleanup stats: completed={}, failed={}, dead_letter={}, skipped={}",
        stats.deleted_completed,
        stats.deleted_failed,
        stats.deleted_dead_letter,
        stats.deleted_skipped
    );

    // Stats may include jobs from other parallel tests, so just verify our specific
    // jobs are cleaned up correctly.
    assert!(
        stats.deleted_completed >= 1,
        "should delete at least 1 old completed job"
    );
    assert!(
        stats.deleted_failed >= 1,
        "should delete at least 1 old failed job"
    );

    // -- Step 4: Verify the old jobs are gone, fresh one remains ---------------
    let remaining_in_queue = sqlx::query("SELECT COUNT(*) as cnt FROM tidal_jobs WHERE queue = $1")
        .bind(&queue)
        .fetch_one(&pool)
        .await
        .unwrap()
        .get::<i64, _>("cnt");
    assert_eq!(
        remaining_in_queue, 1,
        "should have 1 job remaining in this queue after cleanup"
    );

    let remaining = sqlx::query("SELECT id, job_type FROM tidal_jobs WHERE queue = $1")
        .bind(&queue)
        .fetch_one(&pool)
        .await
        .expect("no remaining job");
    let remaining_id: Uuid = remaining.get("id");
    let remaining_type: String = remaining.get("job_type");

    assert_eq!(
        remaining_id, fresh_id,
        "the fresh job should survive cleanup"
    );
    assert_eq!(remaining_type, "fresh_completed");
    println!("[cleanup] DB confirms: only fresh_completed ({fresh_id}) remains");

    // Verify old jobs are truly gone
    let old_completed_exists = sqlx::query("SELECT COUNT(*) as cnt FROM tidal_jobs WHERE id = $1")
        .bind(old_completed_id)
        .fetch_one(&pool)
        .await
        .unwrap()
        .get::<i64, _>("cnt");
    let old_failed_exists = sqlx::query("SELECT COUNT(*) as cnt FROM tidal_jobs WHERE id = $1")
        .bind(old_failed_id)
        .fetch_one(&pool)
        .await
        .unwrap()
        .get::<i64, _>("cnt");

    assert_eq!(
        old_completed_exists, 0,
        "old completed job should be deleted"
    );
    assert_eq!(old_failed_exists, 0, "old failed job should be deleted");
    println!("[cleanup] Verified: old jobs no longer exist in tidal_jobs");

    tracing::info!("cleanup test passed");
    println!("[cleanup] PASSED: cleanup removes old jobs based on retention policy");
}
