use askama::Template;
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Response};

use tidal_core::job::StoredJob;
use tidal_core::storage::{JobExecution, QueueStats};

// ---------------------------------------------------------------------------
// Askama -> Axum response wrapper
// ---------------------------------------------------------------------------

/// Wrapper to convert Askama templates to Axum responses.
///
/// Askama 0.12 does not ship with native Axum 0.8 integration, so we render
/// manually and wrap the result in `Html`.
pub struct HtmlTemplate<T: Template>(pub T);

impl<T: Template> IntoResponse for HtmlTemplate<T> {
    fn into_response(self) -> Response {
        match self.0.render() {
            Ok(html) => Html(html).into_response(),
            Err(err) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Template error: {err}"),
            )
                .into_response(),
        }
    }
}

// ---------------------------------------------------------------------------
// Dashboard statistics view model
// ---------------------------------------------------------------------------

/// Aggregated job counts by state, used on the dashboard overview.
#[derive(Debug, Clone, Default)]
pub struct DashboardStats {
    pub scheduled: i64,
    pub enqueued: i64,
    pub running: i64,
    pub completed: i64,
    pub retrying: i64,
    pub failed: i64,
    pub dead_letter: i64,
    pub cancelled: i64,
    pub skipped: i64,
    pub total: i64,
}

impl DashboardStats {
    /// Build from a list of `(state_name, count)` pairs returned by the
    /// `Storage::get_job_state_counts` method.
    pub fn from_counts(counts: &[(String, i64)]) -> Self {
        let mut stats = Self::default();
        for (state, count) in counts {
            match state.as_str() {
                "scheduled" => stats.scheduled = *count,
                "enqueued" => stats.enqueued = *count,
                "running" => stats.running = *count,
                "completed" => stats.completed = *count,
                "retrying" => stats.retrying = *count,
                "failed" => stats.failed = *count,
                "dead_letter" => stats.dead_letter = *count,
                "cancelled" => stats.cancelled = *count,
                "skipped" => stats.skipped = *count,
                _ => {}
            }
            stats.total += *count;
        }
        stats
    }
}

// ---------------------------------------------------------------------------
// Full-page templates (rendered by page handlers)
// ---------------------------------------------------------------------------

#[derive(Template)]
#[template(path = "pages/dashboard.html")]
pub struct DashboardTemplate {
    pub stats: DashboardStats,
    pub recent_jobs: Vec<StoredJob>,
    pub active_page: String,
}

#[derive(Template)]
#[template(path = "pages/jobs.html")]
pub struct JobListTemplate {
    pub jobs: Vec<StoredJob>,
    pub total: u64,
    pub page: u64,
    pub per_page: u64,
    pub total_pages: u64,
    pub state_filter: String,
    pub active_page: String,
}

#[derive(Template)]
#[template(path = "pages/job_detail.html")]
pub struct JobDetailTemplate {
    pub job: StoredJob,
    pub executions: Vec<JobExecution>,
    pub active_page: String,
}

#[derive(Template)]
#[template(path = "pages/queues.html")]
pub struct QueueListTemplate {
    pub queues: Vec<QueueStats>,
    pub active_page: String,
}

#[derive(Template)]
#[template(path = "pages/dead_letter.html")]
pub struct DeadLetterTemplate {
    pub jobs: Vec<StoredJob>,
    pub total: u64,
    pub page: u64,
    pub per_page: u64,
    pub total_pages: u64,
    pub active_page: String,
}

#[derive(Template)]
#[template(path = "pages/health.html")]
pub struct HealthTemplate {
    pub db_ok: bool,
    pub job_count: i64,
    pub version: String,
    pub active_page: String,
}

// ---------------------------------------------------------------------------
// HTMX partial templates (returned for in-page updates)
// ---------------------------------------------------------------------------

#[derive(Template)]
#[template(path = "partials/stats_cards.html")]
pub struct StatsCardsPartial {
    pub stats: DashboardStats,
}

#[derive(Template)]
#[template(path = "partials/job_table.html")]
pub struct JobTablePartial {
    pub jobs: Vec<StoredJob>,
}

#[derive(Template)]
#[template(path = "partials/queue_table.html")]
pub struct QueueTablePartial {
    pub queues: Vec<QueueStats>,
}

// ---------------------------------------------------------------------------
// Custom Askama filters
// ---------------------------------------------------------------------------

/// Custom Askama filters available in all templates defined in this module.
///
/// Usage in templates: `{{ some_datetime|format_time }}`, `{{ id|short_id }}`, etc.
pub mod filters {
    use chrono::{DateTime, Utc};

    /// Format a `DateTime<Utc>` as `"2024-01-15 10:30:45"`.
    pub fn format_time(dt: &DateTime<Utc>) -> askama::Result<String> {
        Ok(dt.format("%Y-%m-%d %H:%M:%S").to_string())
    }

    /// Format a `DateTime<Utc>` as a human-friendly relative string such as
    /// `"5s ago"`, `"12m ago"`, `"3h ago"`, or `"7d ago"`.
    pub fn time_ago(dt: &DateTime<Utc>) -> askama::Result<String> {
        let now = Utc::now();
        let diff = now - *dt;
        if diff.num_seconds() < 60 {
            Ok(format!("{}s ago", diff.num_seconds()))
        } else if diff.num_minutes() < 60 {
            Ok(format!("{}m ago", diff.num_minutes()))
        } else if diff.num_hours() < 24 {
            Ok(format!("{}h ago", diff.num_hours()))
        } else {
            Ok(format!("{}d ago", diff.num_days()))
        }
    }

    /// Truncate a UUID to its first 8 hex characters for compact display.
    pub fn short_id(id: &uuid::Uuid) -> askama::Result<String> {
        Ok(id.to_string()[..8].to_string())
    }

    /// Pretty-print a `serde_json::Value` with indentation.
    pub fn pretty_json(val: &serde_json::Value) -> askama::Result<String> {
        Ok(serde_json::to_string_pretty(val).unwrap_or_default())
    }
}
