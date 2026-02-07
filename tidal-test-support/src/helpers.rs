use tracing_subscriber::EnvFilter;

/// Initialize tracing for tests with `RUST_LOG` support and test-writer output.
///
/// Uses `try_init` so it won't panic if called multiple times (common in tests).
pub fn init_test_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
}

/// Return the database URL from the `DATABASE_URL` environment variable.
///
/// Falls back to the default local development URL if not set.
pub fn database_url() -> String {
    std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://tidal:tidal@localhost:5432/tidal_test".to_string())
}
