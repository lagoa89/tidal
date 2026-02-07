use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Redirect, Response};
use chrono::Utc;
use serde::Deserialize;
use tracing;
use uuid::Uuid;

use tidal_core::storage::{JobFilter, Pagination, Storage};

use crate::models::{
    DashboardStats, DashboardTemplate, DeadLetterTemplate, HealthTemplate, HtmlTemplate,
    JobDetailTemplate, JobListTemplate, JobTablePartial, QueueListTemplate, QueueTablePartial,
    StatsCardsPartial,
};

// ---------------------------------------------------------------------------
// Shared application state
// ---------------------------------------------------------------------------

/// Shared state passed to all route handlers via Axum's `State` extractor.
///
/// We implement `Clone` manually rather than deriving it so that `S` itself
/// does not need to be `Clone` — only `Arc<S>` does (which is always true).
pub struct AppState<S: Storage> {
    pub storage: Arc<S>,
}

impl<S: Storage> Clone for AppState<S> {
    fn clone(&self) -> Self {
        Self {
            storage: Arc::clone(&self.storage),
        }
    }
}

// ---------------------------------------------------------------------------
// Query parameter structs
// ---------------------------------------------------------------------------

/// Query parameters accepted by the job list endpoint.
#[derive(Debug, Deserialize)]
pub struct JobListParams {
    pub state: Option<String>,
    pub queue: Option<String>,
    pub page: Option<u64>,
    pub per_page: Option<u64>,
}

/// Query parameters accepted by the dead-letter list endpoint.
#[derive(Debug, Deserialize)]
pub struct DeadLetterParams {
    pub page: Option<u64>,
    pub per_page: Option<u64>,
}

/// Query parameters accepted by the HTMX jobs partial endpoint.
#[derive(Debug, Deserialize)]
pub struct JobsPartialParams {
    pub state: Option<String>,
    pub queue: Option<String>,
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Convert `JobStateCount` records into `(state, count)` tuples that
/// `DashboardStats::from_counts` expects.
fn state_counts_to_tuples(counts: &[tidal_core::storage::JobStateCount]) -> Vec<(String, i64)> {
    counts.iter().map(|c| (c.state.clone(), c.count)).collect()
}

/// Render a simple plain-text error page.
fn error_response(status: StatusCode, message: &str) -> Response {
    (status, message.to_string()).into_response()
}

// ---------------------------------------------------------------------------
// Page handlers
// ---------------------------------------------------------------------------

/// `GET /admin` — Dashboard overview page.
pub async fn dashboard<S: Storage + 'static>(
    State(state): State<AppState<S>>,
) -> impl IntoResponse {
    let counts = match state.storage.get_job_state_counts().await {
        Ok(c) => c,
        Err(err) => {
            tracing::error!(%err, "failed to fetch job state counts");
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to load dashboard data",
            );
        }
    };

    let tuples = state_counts_to_tuples(&counts);
    let stats = DashboardStats::from_counts(&tuples);

    let filter = JobFilter::default();
    let pagination = Pagination {
        offset: 0,
        limit: 10,
    };

    let recent_jobs = match state.storage.list_jobs(&filter, &pagination).await {
        Ok(page) => page.jobs,
        Err(err) => {
            tracing::error!(%err, "failed to fetch recent jobs");
            Vec::new()
        }
    };

    HtmlTemplate(DashboardTemplate {
        stats,
        recent_jobs,
        active_page: "dashboard".to_string(),
    })
    .into_response()
}

/// `GET /admin/jobs` — Paginated job list with optional state/queue filters.
pub async fn job_list<S: Storage + 'static>(
    State(state): State<AppState<S>>,
    Query(params): Query<JobListParams>,
) -> impl IntoResponse {
    let per_page = params.per_page.unwrap_or(25).clamp(1, 100);
    let page = params.page.unwrap_or(1).max(1);
    let offset = (page - 1) * per_page;

    let filter = JobFilter {
        state: params.state.clone(),
        queue: params.queue.clone(),
        ..Default::default()
    };

    let pagination = Pagination {
        offset,
        limit: per_page,
    };

    let job_page = match state.storage.list_jobs(&filter, &pagination).await {
        Ok(p) => p,
        Err(err) => {
            tracing::error!(%err, "failed to list jobs");
            return error_response(StatusCode::INTERNAL_SERVER_ERROR, "Failed to load jobs");
        }
    };

    let total_pages = if job_page.total == 0 {
        1
    } else {
        job_page.total.div_ceil(per_page)
    };

    HtmlTemplate(JobListTemplate {
        jobs: job_page.jobs,
        total: job_page.total,
        page,
        per_page,
        total_pages,
        state_filter: params.state.unwrap_or_default(),
        active_page: "jobs".to_string(),
    })
    .into_response()
}

/// `GET /admin/jobs/{id}` — Job detail page with execution history.
pub async fn job_detail<S: Storage + 'static>(
    State(state): State<AppState<S>>,
    Path(id): Path<Uuid>,
) -> impl IntoResponse {
    let job = match state.storage.get_job(&id).await {
        Ok(Some(j)) => j,
        Ok(None) => {
            return error_response(StatusCode::NOT_FOUND, "Job not found");
        }
        Err(err) => {
            tracing::error!(%err, %id, "failed to fetch job");
            return error_response(StatusCode::INTERNAL_SERVER_ERROR, "Failed to load job");
        }
    };

    let executions = match state.storage.get_execution_history(&id).await {
        Ok(execs) => execs,
        Err(err) => {
            tracing::error!(%err, %id, "failed to fetch execution history");
            Vec::new()
        }
    };

    HtmlTemplate(JobDetailTemplate {
        job,
        executions,
        active_page: "jobs".to_string(),
    })
    .into_response()
}

/// `POST /admin/jobs/{id}/cancel` — Cancel a job, then redirect to its detail page.
pub async fn cancel_job<S: Storage + 'static>(
    State(state): State<AppState<S>>,
    Path(id): Path<Uuid>,
) -> impl IntoResponse {
    if let Err(err) = state.storage.cancel(&id).await {
        tracing::error!(%err, %id, "failed to cancel job");
        return error_response(StatusCode::INTERNAL_SERVER_ERROR, "Failed to cancel job");
    }

    Redirect::to(&format!("/admin/jobs/{id}")).into_response()
}

/// `POST /admin/jobs/{id}/retry` — Retry a failed/dead-lettered job by marking
/// it as retrying with an immediate next run, then redirect to its detail page.
pub async fn retry_job<S: Storage + 'static>(
    State(state): State<AppState<S>>,
    Path(id): Path<Uuid>,
) -> impl IntoResponse {
    // Mark the job as retrying with an immediate next_run_at so it gets
    // picked up on the next scheduler tick.
    if let Err(err) = state
        .storage
        .fail(&id, "manual retry", Some(Utc::now()))
        .await
    {
        tracing::error!(%err, %id, "failed to retry job");
        return error_response(StatusCode::INTERNAL_SERVER_ERROR, "Failed to retry job");
    }

    Redirect::to(&format!("/admin/jobs/{id}")).into_response()
}

/// `GET /admin/queues` — Queue overview page.
pub async fn queue_list<S: Storage + 'static>(
    State(state): State<AppState<S>>,
) -> impl IntoResponse {
    let queues = match state.storage.get_queue_stats().await {
        Ok(q) => q,
        Err(err) => {
            tracing::error!(%err, "failed to fetch queue stats");
            return error_response(StatusCode::INTERNAL_SERVER_ERROR, "Failed to load queues");
        }
    };

    HtmlTemplate(QueueListTemplate {
        queues,
        active_page: "queues".to_string(),
    })
    .into_response()
}

/// `GET /admin/dead-letter` — Dead-letter queue listing (paginated).
pub async fn dead_letter<S: Storage + 'static>(
    State(state): State<AppState<S>>,
    Query(params): Query<DeadLetterParams>,
) -> impl IntoResponse {
    let per_page = params.per_page.unwrap_or(25).clamp(1, 100);
    let page = params.page.unwrap_or(1).max(1);
    let offset = (page - 1) * per_page;

    let filter = JobFilter {
        state: Some("dead_letter".to_string()),
        ..Default::default()
    };

    let pagination = Pagination {
        offset,
        limit: per_page,
    };

    let job_page = match state.storage.list_jobs(&filter, &pagination).await {
        Ok(p) => p,
        Err(err) => {
            tracing::error!(%err, "failed to list dead-letter jobs");
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to load dead-letter queue",
            );
        }
    };

    let total_pages = if job_page.total == 0 {
        1
    } else {
        job_page.total.div_ceil(per_page)
    };

    HtmlTemplate(DeadLetterTemplate {
        jobs: job_page.jobs,
        total: job_page.total,
        page,
        per_page,
        total_pages,
        active_page: "dead_letter".to_string(),
    })
    .into_response()
}

/// `GET /admin/health` — Health check page (verifies storage connectivity).
pub async fn health<S: Storage + 'static>(State(state): State<AppState<S>>) -> impl IntoResponse {
    let (db_ok, job_count) = match state.storage.get_job_state_counts().await {
        Ok(counts) => {
            let total: i64 = counts.iter().map(|c| c.count).sum();
            (true, total)
        }
        Err(err) => {
            tracing::warn!(%err, "health check: storage unavailable");
            (false, 0)
        }
    };

    HtmlTemplate(HealthTemplate {
        db_ok,
        job_count,
        version: env!("CARGO_PKG_VERSION").to_string(),
        active_page: "health".to_string(),
    })
    .into_response()
}

// ---------------------------------------------------------------------------
// HTMX partial handlers
// ---------------------------------------------------------------------------

/// `GET /admin/partials/stats` — Stats cards partial for HTMX polling.
pub async fn stats_partial<S: Storage + 'static>(
    State(state): State<AppState<S>>,
) -> impl IntoResponse {
    let counts = match state.storage.get_job_state_counts().await {
        Ok(c) => c,
        Err(err) => {
            tracing::error!(%err, "failed to fetch job state counts for partial");
            return error_response(StatusCode::INTERNAL_SERVER_ERROR, "Failed to load stats");
        }
    };

    let tuples = state_counts_to_tuples(&counts);
    let stats = DashboardStats::from_counts(&tuples);

    HtmlTemplate(StatsCardsPartial { stats }).into_response()
}

/// `GET /admin/partials/jobs` — Job table partial for HTMX updates.
pub async fn jobs_partial<S: Storage + 'static>(
    State(state): State<AppState<S>>,
    Query(params): Query<JobsPartialParams>,
) -> impl IntoResponse {
    let filter = JobFilter {
        state: params.state,
        queue: params.queue,
        ..Default::default()
    };

    let pagination = Pagination {
        offset: 0,
        limit: 50,
    };

    let jobs = match state.storage.list_jobs(&filter, &pagination).await {
        Ok(page) => page.jobs,
        Err(err) => {
            tracing::error!(%err, "failed to list jobs for partial");
            return error_response(StatusCode::INTERNAL_SERVER_ERROR, "Failed to load jobs");
        }
    };

    HtmlTemplate(JobTablePartial { jobs }).into_response()
}

/// `GET /admin/partials/queues` — Queue table partial for HTMX updates.
pub async fn queues_partial<S: Storage + 'static>(
    State(state): State<AppState<S>>,
) -> impl IntoResponse {
    let queues = match state.storage.get_queue_stats().await {
        Ok(q) => q,
        Err(err) => {
            tracing::error!(%err, "failed to fetch queue stats for partial");
            return error_response(StatusCode::INTERNAL_SERVER_ERROR, "Failed to load queues");
        }
    };

    HtmlTemplate(QueueTablePartial { queues }).into_response()
}
