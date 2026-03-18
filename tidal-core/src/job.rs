use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::cancellation::CancellationToken;
use crate::error::{JobError, JobResult};

/// Unique identifier for a job.
pub type JobId = Uuid;

/// The outcome recorded after a job completes or fails.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum JobOutcome {
    Success,
    Error(String),
}

/// The state a job can be in throughout its lifecycle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Scheduled,
    Enqueued,
    Running,
    Completed,
    Retrying,
    Failed,
    DeadLetter,
    Cancelled,
    Skipped,
}

impl std::fmt::Display for JobState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JobState::Scheduled => write!(f, "Scheduled"),
            JobState::Enqueued => write!(f, "Enqueued"),
            JobState::Running => write!(f, "Running"),
            JobState::Completed => write!(f, "Completed"),
            JobState::Retrying => write!(f, "Retrying"),
            JobState::Failed => write!(f, "Failed"),
            JobState::DeadLetter => write!(f, "Dead Letter"),
            JobState::Cancelled => write!(f, "Cancelled"),
            JobState::Skipped => write!(f, "Skipped"),
        }
    }
}

impl JobState {
    /// CSS class for badge styling in the admin UI.
    pub fn badge_class(&self) -> &'static str {
        match self {
            JobState::Scheduled => "badge-blue",
            JobState::Enqueued => "badge-sky",
            JobState::Running => "badge-amber",
            JobState::Completed => "badge-emerald",
            JobState::Retrying => "badge-orange",
            JobState::Failed => "badge-red",
            JobState::DeadLetter => "badge-rose",
            JobState::Cancelled => "badge-slate",
            JobState::Skipped => "badge-purple",
        }
    }

    /// Human-readable label.
    pub fn label(&self) -> &'static str {
        match self {
            JobState::Scheduled => "Scheduled",
            JobState::Enqueued => "Enqueued",
            JobState::Running => "Running",
            JobState::Completed => "Completed",
            JobState::Retrying => "Retrying",
            JobState::Failed => "Failed",
            JobState::DeadLetter => "Dead Letter",
            JobState::Cancelled => "Cancelled",
            JobState::Skipped => "Skipped",
        }
    }

    /// Serde string key (snake_case) for use in query params and filters.
    pub fn as_str(&self) -> &'static str {
        match self {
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
}

/// A persisted job record as stored in the backend.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredJob {
    pub id: JobId,
    pub job_type: String,
    pub job_data: serde_json::Value,
    pub state: JobState,
    pub queue: String,
    pub priority: i32,

    // Scheduling
    pub schedule_type: String,
    pub schedule_expr: Option<String>,
    pub schedule_id: Option<String>,
    pub next_run_at: Option<DateTime<Utc>>,
    pub last_run_at: Option<DateTime<Utc>>,

    // Retry
    pub attempt: u32,
    pub max_retries: u32,
    pub last_error: Option<String>,

    // Execution
    pub worker_id: Option<String>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,

    // Metadata
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Context provided to a running job, giving access to cancellation,
/// progress reporting, and job metadata.
pub struct JobContext {
    pub job_id: JobId,
    pub job_type: String,
    pub attempt: u32,
    pub queue: String,
    pub scheduled_at: DateTime<Utc>,
    pub started_at: DateTime<Utc>,
    pub worker_id: String,
    pub cancellation_token: CancellationToken,
}

impl JobContext {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        job_id: JobId,
        job_type: String,
        attempt: u32,
        queue: String,
        scheduled_at: DateTime<Utc>,
        started_at: DateTime<Utc>,
        worker_id: String,
        cancellation_token: CancellationToken,
    ) -> Self {
        Self {
            job_id,
            job_type,
            attempt,
            queue,
            scheduled_at,
            started_at,
            worker_id,
            cancellation_token,
        }
    }

    /// Check if this job has been cancelled. Returns `Err(JobError::Cancelled)`
    /// if the cancellation token has been triggered.
    pub fn check_cancelled(&self) -> Result<(), JobError> {
        if self.cancellation_token.is_cancelled() {
            Err(JobError::Cancelled)
        } else {
            Ok(())
        }
    }

    /// Returns a future that completes when this job is cancelled.
    pub async fn cancelled(&self) {
        self.cancellation_token.cancelled().await;
    }
}

/// Trait for types that can be executed as jobs.
#[async_trait::async_trait]
pub trait Execute: Send + Sync + 'static {
    async fn execute(&self, ctx: &JobContext) -> JobResult;
}
