use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Strategy for rate-limiting job execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RateLimitStrategy {
    /// At most `max` jobs executing concurrently across all instances.
    Concurrent { max: u32 },
    /// At most `max` completions per time window.
    Window { max: u32, period: Duration },
    /// Smooth token-bucket rate limiting.
    LeakyBucket { max: u32, period: Duration },
}
