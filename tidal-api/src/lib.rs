pub mod models;
pub mod routes;

use std::sync::Arc;

use axum::routing::{get, post};
use axum::Router;
use tower_http::services::ServeDir;

use tidal_core::storage::Storage;

use routes::AppState;

/// Create the admin dashboard router.
///
/// Mount this at your desired path prefix. Example:
/// ```ignore
/// let app = create_admin_router(storage);
/// let listener = tokio::net::TcpListener::bind("0.0.0.0:3000").await?;
/// axum::serve(listener, app).await?;
/// ```
pub fn create_admin_router<S: Storage + 'static>(storage: Arc<S>) -> Router {
    let state = AppState { storage };
    let static_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/static");

    Router::new()
        // Full-page routes
        .route("/admin", get(routes::dashboard::<S>))
        .route("/admin/jobs", get(routes::job_list::<S>))
        .route("/admin/jobs/{id}", get(routes::job_detail::<S>))
        .route("/admin/jobs/{id}/cancel", post(routes::cancel_job::<S>))
        .route("/admin/jobs/{id}/retry", post(routes::retry_job::<S>))
        .route("/admin/queues", get(routes::queue_list::<S>))
        .route("/admin/dead-letter", get(routes::dead_letter::<S>))
        .route("/admin/health", get(routes::health::<S>))
        // HTMX partial routes
        .route("/admin/partials/stats", get(routes::stats_partial::<S>))
        .route("/admin/partials/jobs", get(routes::jobs_partial::<S>))
        .route("/admin/partials/queues", get(routes::queues_partial::<S>))
        // Static assets (CSS, JS, images)
        .nest_service("/admin/assets", ServeDir::new(static_dir))
        .with_state(state)
}
