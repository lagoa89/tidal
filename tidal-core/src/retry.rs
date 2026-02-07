use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Retry policy for failed jobs.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RetryPolicy {
    /// No retries.
    None,
    /// Retry with a fixed delay between attempts.
    Fixed { delay: Duration, max_retries: u32 },
    /// Retry with exponential backoff.
    Exponential {
        base: Duration,
        max_delay: Duration,
        jitter: bool,
        max_retries: u32,
    },
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self::None
    }
}
