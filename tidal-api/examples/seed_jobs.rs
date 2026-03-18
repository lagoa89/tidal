//! Seed the database with example jobs covering all states and schedule types.
//!
//! Creates a realistic set of jobs across multiple queues demonstrating every
//! job state and a variety of cron/interval/one-shot schedules.
//!
//! Prerequisites:
//!   docker compose up -d
//!   DATABASE_URL=postgres://tidal:tidal@localhost:5432/tidal_test \
//!     sqlx migrate run --source tidal-storage-postgres/migrations
//!
//! Run:
//!   cargo run -p tidal-api --example seed_jobs
//!   cargo run -p tidal-api --example seed_jobs -- --clean   # wipe existing jobs first

use chrono::{Duration, Utc};
use serde_json::json;
use tidal_core::job::{JobState, StoredJob};
use tidal_core::storage::Storage;
use tidal_storage_postgres::PostgresStorage;
use uuid::Uuid;

// ---------------------------------------------------------------------------
// Tiny builder so each seed definition stays readable
// ---------------------------------------------------------------------------

struct Seed {
    job_type: String,
    queue: String,
    state: JobState,
    priority: i32,
    schedule_type: String,
    schedule_expr: Option<String>,
    schedule_id: Option<String>,
    max_retries: u32,
    attempt: u32,
    last_error: Option<String>,
    worker_id: Option<String>,
    job_data: serde_json::Value,
    created_ago: Duration,
    started_ago: Option<Duration>,
    completed_ago: Option<Duration>,
    next_run_in: Option<Duration>,
    last_run_ago: Option<Duration>,
}

impl Seed {
    fn new(job_type: &str, queue: &str, state: JobState) -> Self {
        Self {
            job_type: job_type.into(),
            queue: queue.into(),
            state,
            priority: 0,
            schedule_type: "once".into(),
            schedule_expr: None,
            schedule_id: None,
            max_retries: 0,
            attempt: 0,
            last_error: None,
            worker_id: None,
            job_data: json!({}),
            created_ago: Duration::zero(),
            started_ago: None,
            completed_ago: None,
            next_run_in: None,
            last_run_ago: None,
        }
    }

    fn priority(mut self, p: i32) -> Self {
        self.priority = p;
        self
    }

    fn cron(mut self, expr: &str, id: &str) -> Self {
        self.schedule_type = "cron".into();
        self.schedule_expr = Some(expr.into());
        self.schedule_id = Some(id.into());
        self
    }

    fn interval_secs(mut self, secs: u64, id: &str) -> Self {
        self.schedule_type = "interval".into();
        self.schedule_expr = Some(secs.to_string());
        self.schedule_id = Some(id.into());
        self
    }

    fn retries(mut self, max: u32) -> Self {
        self.max_retries = max;
        self
    }

    fn attempt(mut self, n: u32) -> Self {
        self.attempt = n;
        self
    }

    fn error(mut self, msg: &str) -> Self {
        self.last_error = Some(msg.into());
        self
    }

    fn worker(mut self, id: &str) -> Self {
        self.worker_id = Some(id.into());
        self
    }

    fn data(mut self, d: serde_json::Value) -> Self {
        self.job_data = d;
        self
    }

    fn created_ago(mut self, d: Duration) -> Self {
        self.created_ago = d;
        self
    }

    fn started_ago(mut self, d: Duration) -> Self {
        self.started_ago = Some(d);
        self
    }

    fn completed_ago(mut self, d: Duration) -> Self {
        self.completed_ago = Some(d);
        self
    }

    fn next_run_in(mut self, d: Duration) -> Self {
        self.next_run_in = Some(d);
        self
    }

    fn last_run_ago(mut self, d: Duration) -> Self {
        self.last_run_ago = Some(d);
        self
    }

    fn build(self) -> StoredJob {
        let now = Utc::now();
        StoredJob {
            id: Uuid::new_v4(),
            job_type: self.job_type,
            job_data: self.job_data,
            state: self.state,
            queue: self.queue,
            priority: self.priority,
            schedule_type: self.schedule_type,
            schedule_expr: self.schedule_expr,
            schedule_id: self.schedule_id,
            next_run_at: self.next_run_in.map(|d| now + d),
            last_run_at: self.last_run_ago.map(|d| now - d),
            attempt: self.attempt,
            max_retries: self.max_retries,
            last_error: self.last_error,
            worker_id: self.worker_id,
            started_at: self.started_ago.map(|d| now - d),
            completed_at: self.completed_ago.map(|d| now - d),
            created_at: now - self.created_ago,
            updated_at: now,
        }
    }
}

// ---------------------------------------------------------------------------
// Job definitions
// ---------------------------------------------------------------------------

fn email_jobs() -> Vec<StoredJob> {
    vec![
        // Completed welcome email — ran once, finished quickly
        Seed::new("send_welcome_email", "emails", JobState::Completed)
            .priority(5)
            .data(json!({"user_id": 1042, "template": "welcome_v2"}))
            .created_ago(Duration::hours(2))
            .started_ago(Duration::hours(2))
            .completed_ago(Duration::hours(2) - Duration::seconds(3))
            .build(),
        // Recurring newsletter — next blast in ~3 hours
        Seed::new("send_newsletter", "emails", JobState::Scheduled)
            .priority(3)
            .cron("0 */6 * * *", "newsletter-blast")
            .data(json!({"list": "subscribers", "campaign": "feb-2025"}))
            .created_ago(Duration::days(14))
            .last_run_ago(Duration::hours(3))
            .next_run_in(Duration::hours(3))
            .build(),
        // Password reset in progress
        Seed::new("send_password_reset", "emails", JobState::Running)
            .priority(8)
            .retries(3)
            .attempt(1)
            .worker("worker-01")
            .data(json!({"user_id": 887, "token_hash": "a1b2c3d4"}))
            .created_ago(Duration::seconds(30))
            .started_ago(Duration::seconds(25))
            .build(),
        // Digest email being retried after SMTP failure
        Seed::new("send_digest_email", "emails", JobState::Retrying)
            .priority(2)
            .retries(5)
            .attempt(2)
            .error("SMTP connection timeout after 30s")
            .data(json!({"user_id": 314, "period": "weekly"}))
            .created_ago(Duration::hours(1))
            .started_ago(Duration::minutes(55))
            .next_run_in(Duration::minutes(5))
            .build(),
        // Overdue payment reminders — weekdays at 9am
        Seed::new("send_overdue_reminders", "emails", JobState::Scheduled)
            .priority(4)
            .cron("0 9 * * 1-5", "overdue-reminders")
            .data(json!({"batch_size": 200, "template": "payment_overdue"}))
            .created_ago(Duration::days(30))
            .last_run_ago(Duration::hours(20))
            .next_run_in(Duration::hours(4))
            .build(),
    ]
}

fn report_jobs() -> Vec<StoredJob> {
    vec![
        // Daily report — cron at midnight
        Seed::new("generate_daily_report", "reports", JobState::Scheduled)
            .priority(5)
            .cron("0 0 * * *", "daily-report")
            .data(json!({"format": "pdf", "recipients": ["ops@example.com"]}))
            .created_ago(Duration::days(90))
            .last_run_ago(Duration::hours(18))
            .next_run_in(Duration::hours(6))
            .build(),
        // Weekly summary — Sunday 2am
        Seed::new("generate_weekly_summary", "reports", JobState::Scheduled)
            .priority(3)
            .cron("0 2 * * 0", "weekly-summary")
            .data(json!({"sections": ["revenue", "signups", "churn"]}))
            .created_ago(Duration::days(60))
            .last_run_ago(Duration::days(5))
            .next_run_in(Duration::days(2))
            .build(),
        // Monthly billing report — first of month at 6am
        Seed::new("generate_billing_report", "reports", JobState::Scheduled)
            .priority(7)
            .cron("0 6 1 * *", "monthly-billing")
            .data(json!({"include_tax": true, "currency": "USD"}))
            .created_ago(Duration::days(120))
            .last_run_ago(Duration::days(20))
            .next_run_in(Duration::days(10))
            .build(),
        // Analytics export — failed after exhausting retries
        Seed::new("export_analytics", "reports", JobState::Failed)
            .priority(4)
            .retries(3)
            .attempt(3)
            .error("Out of memory: dataset exceeded 4GB limit")
            .data(json!({"date_range": "2024-Q4", "granularity": "hourly"}))
            .created_ago(Duration::hours(3))
            .started_ago(Duration::hours(3))
            .build(),
        // Invoice PDF — enqueued and waiting
        Seed::new("generate_invoice_pdf", "reports", JobState::Enqueued)
            .priority(7)
            .data(json!({"invoice_id": "INV-2025-0042", "customer": "Acme Corp"}))
            .created_ago(Duration::seconds(45))
            .build(),
    ]
}

fn image_jobs() -> Vec<StoredJob> {
    vec![
        // Avatar resize — completed quickly
        Seed::new("resize_avatar", "images", JobState::Completed)
            .priority(5)
            .data(json!({"user_id": 42, "width": 200, "height": 200, "format": "webp"}))
            .created_ago(Duration::minutes(45))
            .started_ago(Duration::minutes(44))
            .completed_ago(Duration::minutes(44) - Duration::seconds(2))
            .build(),
        // Thumbnail generation — currently running
        Seed::new("generate_thumbnails", "images", JobState::Running)
            .priority(6)
            .retries(2)
            .attempt(1)
            .worker("worker-02")
            .data(json!({"gallery_id": 7, "sizes": [64, 128, 256, 512]}))
            .created_ago(Duration::minutes(3))
            .started_ago(Duration::minutes(2))
            .build(),
        // Gallery optimisation — enqueued, waiting for a worker
        Seed::new("optimize_gallery", "images", JobState::Enqueued)
            .priority(3)
            .data(json!({"gallery_id": 12, "format": "webp", "quality": 85}))
            .created_ago(Duration::minutes(10))
            .build(),
    ]
}

fn payment_jobs() -> Vec<StoredJob> {
    vec![
        // Refund in progress — high priority
        Seed::new("process_refund", "payments", JobState::Running)
            .priority(10)
            .retries(5)
            .attempt(1)
            .worker("worker-01")
            .data(json!({
                "order_id": "ORD-2025-7891",
                "amount_cents": 4999,
                "reason": "duplicate_charge"
            }))
            .created_ago(Duration::minutes(1))
            .started_ago(Duration::seconds(45))
            .build(),
        // Transaction reconciliation — every 30 minutes
        Seed::new("reconcile_transactions", "payments", JobState::Scheduled)
            .priority(7)
            .cron("*/30 * * * *", "txn-reconcile")
            .data(json!({"provider": "stripe", "window_minutes": 35}))
            .created_ago(Duration::days(14))
            .last_run_ago(Duration::minutes(20))
            .next_run_in(Duration::minutes(10))
            .build(),
        // Subscription charge — dead-lettered after permanent failure
        Seed::new("charge_subscription", "payments", JobState::DeadLetter)
            .priority(9)
            .retries(5)
            .attempt(5)
            .error("Card declined: insufficient funds (do not retry)")
            .data(json!({
                "customer_id": "cust_abc123",
                "plan": "pro_monthly",
                "amount_cents": 2999
            }))
            .created_ago(Duration::hours(6))
            .started_ago(Duration::hours(6))
            .build(),
        // Payout batch — dead-lettered, different failure mode
        Seed::new("process_payout_batch", "payments", JobState::DeadLetter)
            .priority(8)
            .retries(3)
            .attempt(3)
            .error("Bank API returned 503: service unavailable for 3 consecutive attempts")
            .data(json!({
                "batch_id": "PAY-20250207-001",
                "total_cents": 1_250_000,
                "recipient_count": 47
            }))
            .created_ago(Duration::hours(12))
            .started_ago(Duration::hours(12))
            .build(),
    ]
}

fn maintenance_jobs() -> Vec<StoredJob> {
    vec![
        // Session cleanup — every 15 minutes
        Seed::new(
            "cleanup_expired_sessions",
            "maintenance",
            JobState::Scheduled,
        )
        .priority(1)
        .cron("*/15 * * * *", "session-cleanup")
        .data(json!({"max_age_hours": 24}))
        .created_ago(Duration::days(90))
        .last_run_ago(Duration::minutes(8))
        .next_run_in(Duration::minutes(7))
        .build(),
        // Data vacuum — daily at 3am
        Seed::new("vacuum_old_data", "maintenance", JobState::Scheduled)
            .priority(2)
            .cron("0 3 * * *", "vacuum-old-data")
            .data(json!({"tables": ["audit_log", "event_stream"], "retain_days": 90}))
            .created_ago(Duration::days(60))
            .last_run_ago(Duration::hours(21))
            .next_run_in(Duration::hours(3))
            .build(),
        // Log rotation — skipped (missed its Monday 4am window)
        Seed::new("rotate_logs", "maintenance", JobState::Skipped)
            .priority(1)
            .cron("0 4 * * 1", "log-rotation")
            .data(json!({"max_size_mb": 500, "compress": true}))
            .created_ago(Duration::days(30))
            .last_run_ago(Duration::days(7))
            .build(),
        // Healthcheck ping — every minute
        Seed::new("healthcheck_ping", "maintenance", JobState::Scheduled)
            .priority(1)
            .cron("* * * * *", "healthcheck")
            .data(json!({"endpoints": ["/health", "/ready"]}))
            .created_ago(Duration::days(180))
            .last_run_ago(Duration::seconds(35))
            .next_run_in(Duration::seconds(25))
            .build(),
        // Database backup — daily at 1am, high priority
        Seed::new("backup_database", "maintenance", JobState::Scheduled)
            .priority(8)
            .cron("0 1 * * *", "db-backup")
            .data(json!({"target": "s3://backups/tidal/", "compression": "zstd"}))
            .created_ago(Duration::days(120))
            .last_run_ago(Duration::hours(23))
            .next_run_in(Duration::hours(1))
            .build(),
        // Temp file cleanup — completed earlier today
        Seed::new("purge_temp_files", "maintenance", JobState::Completed)
            .priority(1)
            .data(json!({"directory": "/tmp/uploads", "older_than_hours": 48}))
            .created_ago(Duration::hours(12))
            .started_ago(Duration::hours(12))
            .completed_ago(Duration::hours(12) - Duration::seconds(8))
            .build(),
    ]
}

fn default_queue_jobs() -> Vec<StoredJob> {
    vec![
        // Inventory sync — fixed interval, every 5 minutes
        Seed::new("sync_inventory", "default", JobState::Scheduled)
            .priority(4)
            .interval_secs(300, "inventory-sync")
            .data(json!({"warehouse": "us-east-1", "sku_prefix": "ELEC"}))
            .created_ago(Duration::days(7))
            .last_run_ago(Duration::minutes(3))
            .next_run_in(Duration::minutes(2))
            .build(),
        // Webhook delivery — retrying after connection failure
        Seed::new("send_webhook", "default", JobState::Retrying)
            .priority(6)
            .retries(10)
            .attempt(1)
            .error("Connection refused: https://api.partner.example/hooks/order-created")
            .data(json!({
                "url": "https://api.partner.example/hooks/order-created",
                "event": "order.created",
                "payload_bytes": 2048
            }))
            .created_ago(Duration::minutes(20))
            .started_ago(Duration::minutes(18))
            .next_run_in(Duration::minutes(2))
            .build(),
        // CSV import — cancelled by user mid-run
        Seed::new("import_csv", "default", JobState::Cancelled)
            .priority(3)
            .data(json!({
                "filename": "products_q4.csv",
                "total_rows": 50_000,
                "rows_processed": 12_847
            }))
            .created_ago(Duration::hours(4))
            .started_ago(Duration::hours(4) - Duration::minutes(5))
            .build(),
        // Metrics calculation — enqueued, ready to go
        Seed::new("calculate_metrics", "default", JobState::Enqueued)
            .priority(5)
            .data(json!({
                "period": "2025-01",
                "metrics": ["revenue", "churn", "arpu", "ltv"]
            }))
            .created_ago(Duration::minutes(5))
            .build(),
        // Cache warm — every 10 minutes interval
        Seed::new("warm_cache", "default", JobState::Scheduled)
            .priority(2)
            .interval_secs(600, "cache-warm")
            .data(json!({"keys": ["homepage", "product_catalog", "pricing"]}))
            .created_ago(Duration::days(30))
            .last_run_ago(Duration::minutes(6))
            .next_run_in(Duration::minutes(4))
            .build(),
        // Stale webhook — failed with rate limiting, waiting for retry window
        Seed::new("send_webhook", "default", JobState::Retrying)
            .priority(4)
            .retries(5)
            .attempt(3)
            .error("429 Too Many Requests — retry after 120s")
            .data(json!({
                "url": "https://hooks.slack.example/T01/B02/xyz",
                "event": "deploy.completed",
                "payload_bytes": 512
            }))
            .created_ago(Duration::hours(1))
            .started_ago(Duration::minutes(50))
            .next_run_in(Duration::minutes(2))
            .build(),
        // Search index rebuild — every hour
        Seed::new("rebuild_search_index", "default", JobState::Scheduled)
            .priority(6)
            .cron("0 * * * *", "search-reindex")
            .data(json!({"index": "products", "strategy": "incremental"}))
            .created_ago(Duration::days(45))
            .last_run_ago(Duration::minutes(40))
            .next_run_in(Duration::minutes(20))
            .build(),
        // Certificate renewal check — daily at 6am
        Seed::new("check_cert_expiry", "default", JobState::Scheduled)
            .priority(9)
            .cron("0 6 * * *", "cert-check")
            .data(json!({
                "domains": ["api.example.com", "app.example.com", "cdn.example.com"]
            }))
            .created_ago(Duration::days(60))
            .last_run_ago(Duration::hours(18))
            .next_run_in(Duration::hours(6))
            .build(),
    ]
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let clean = std::env::args().any(|a| a == "--clean");

    let db_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://tidal:tidal@localhost:5432/tidal_test".to_string());

    println!("Connecting to {db_url} ...");
    let storage = PostgresStorage::from_url(&db_url).await?;
    storage.migrate().await?;

    if clean {
        println!("Cleaning existing jobs ...");
        sqlx::query("DELETE FROM tidal_dead_letters")
            .execute(storage.pool())
            .await?;
        sqlx::query("DELETE FROM tidal_jobs")
            .execute(storage.pool())
            .await?;
        println!("  done.");
    }

    let all_jobs: Vec<StoredJob> = [
        email_jobs(),
        report_jobs(),
        image_jobs(),
        payment_jobs(),
        maintenance_jobs(),
        default_queue_jobs(),
    ]
    .into_iter()
    .flatten()
    .collect();

    let total = all_jobs.len();
    println!("Seeding {total} example jobs ...\n");

    // Track counts per queue and per state for the summary
    let mut queue_counts: std::collections::BTreeMap<String, usize> =
        std::collections::BTreeMap::new();
    let mut state_counts: std::collections::BTreeMap<String, usize> =
        std::collections::BTreeMap::new();

    for job in &all_jobs {
        storage.enqueue(job).await?;
        *queue_counts.entry(job.queue.clone()).or_default() += 1;
        *state_counts
            .entry(job.state.label().to_string())
            .or_default() += 1;
        println!(
            "  {:>12} | {:<32} | {:<10} | pri {:>2} | {}",
            job.queue,
            job.job_type,
            job.state.label(),
            job.priority,
            job.schedule_type,
        );
    }

    println!("\n--- Summary ---");
    println!("By queue:");
    for (q, n) in &queue_counts {
        println!("  {q:<16} {n}");
    }
    println!("By state:");
    for (s, n) in &state_counts {
        println!("  {s:<16} {n}");
    }
    println!("\nSeeded {total} jobs. View them at http://localhost:3000/admin");

    Ok(())
}
