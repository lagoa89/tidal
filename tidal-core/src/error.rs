use std::time::Duration;

/// Errors returned by `Storage` trait implementations.
#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("not found: {0}")]
    NotFound(String),

    #[error("conflict: {0}")]
    Conflict(String),

    #[error("connection error: {0}")]
    Connection(#[source] Box<dyn std::error::Error + Send + Sync>),

    #[error("query error: {0}")]
    Query(#[source] Box<dyn std::error::Error + Send + Sync>),

    #[error("serialization error: {0}")]
    Serialization(#[source] Box<dyn std::error::Error + Send + Sync>),

    #[error("lock error: {0}")]
    Lock(String),

    #[error("{0}")]
    Other(#[source] Box<dyn std::error::Error + Send + Sync>),
}

/// Convenience alias for Storage operations.
pub type StorageResult<T> = Result<T, StorageError>;

/// Errors returned by job execution.
#[derive(Debug, thiserror::Error)]
pub enum JobError {
    /// Temporary failure — will be retried according to policy.
    #[error("transient error: {0}")]
    Transient(#[source] Box<dyn std::error::Error + Send + Sync>),

    /// Permanent failure — no retry, move to dead letter.
    #[error("permanent error: {0}")]
    Permanent(#[source] Box<dyn std::error::Error + Send + Sync>),

    /// Rate limited — retry after the specified duration.
    #[error("rate limited: {error}")]
    RateLimited {
        #[source]
        error: Box<dyn std::error::Error + Send + Sync>,
        retry_after: Duration,
    },

    /// Job exceeded its timeout.
    #[error("timeout")]
    Timeout,

    /// Job was cancelled (cooperatively or via API).
    #[error("cancelled")]
    Cancelled,
}

/// Convenience alias for job execution results.
pub type JobResult = Result<(), JobError>;
