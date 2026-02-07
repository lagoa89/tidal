use chrono::Utc;
use uuid::Uuid;

use tidal_core::job::{JobId, JobState, StoredJob};

/// Builder for constructing `StoredJob` instances in tests.
///
/// Provides sensible defaults so tests only need to specify the fields
/// they care about.
///
/// # Example
///
/// ```
/// use tidal_test_support::fixtures::JobBuilder;
/// use tidal_core::job::JobState;
///
/// let job = JobBuilder::new("send_email")
///     .queue("emails")
///     .state(JobState::Enqueued)
///     .priority(5)
///     .build();
///
/// assert_eq!(job.job_type, "send_email");
/// assert_eq!(job.queue, "emails");
/// ```
pub struct JobBuilder {
    id: JobId,
    job_type: String,
    job_data: serde_json::Value,
    state: JobState,
    queue: String,
    priority: i32,
    schedule_type: String,
    schedule_expr: Option<String>,
    schedule_id: Option<String>,
    max_retries: u32,
}

impl JobBuilder {
    pub fn new(job_type: &str) -> Self {
        Self {
            id: Uuid::new_v4(),
            job_type: job_type.to_string(),
            job_data: serde_json::json!({}),
            state: JobState::Scheduled,
            queue: "default".to_string(),
            priority: 0,
            schedule_type: "once".to_string(),
            schedule_expr: None,
            schedule_id: None,
            max_retries: 0,
        }
    }

    pub fn id(mut self, id: JobId) -> Self {
        self.id = id;
        self
    }

    pub fn job_data(mut self, data: serde_json::Value) -> Self {
        self.job_data = data;
        self
    }

    pub fn state(mut self, state: JobState) -> Self {
        self.state = state;
        self
    }

    pub fn queue(mut self, queue: &str) -> Self {
        self.queue = queue.to_string();
        self
    }

    pub fn priority(mut self, priority: i32) -> Self {
        self.priority = priority;
        self
    }

    pub fn schedule_type(mut self, schedule_type: &str) -> Self {
        self.schedule_type = schedule_type.to_string();
        self
    }

    pub fn schedule_expr(mut self, expr: &str) -> Self {
        self.schedule_expr = Some(expr.to_string());
        self
    }

    pub fn schedule_id(mut self, id: &str) -> Self {
        self.schedule_id = Some(id.to_string());
        self
    }

    pub fn max_retries(mut self, max: u32) -> Self {
        self.max_retries = max;
        self
    }

    pub fn build(self) -> StoredJob {
        let now = Utc::now();
        StoredJob {
            id: self.id,
            job_type: self.job_type,
            job_data: self.job_data,
            state: self.state,
            queue: self.queue,
            priority: self.priority,
            schedule_type: self.schedule_type,
            schedule_expr: self.schedule_expr,
            schedule_id: self.schedule_id,
            next_run_at: Some(now),
            last_run_at: None,
            attempt: 0,
            max_retries: self.max_retries,
            last_error: None,
            worker_id: None,
            started_at: None,
            completed_at: None,
            created_at: now,
            updated_at: now,
        }
    }
}
