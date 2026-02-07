use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Policy controlling how long completed/failed jobs are retained.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetentionPolicy {
    pub completed: Duration,
    pub failed: Duration,
    pub dead_letter: Duration,
    pub skipped: Duration,
    pub cleanup_interval: Duration,
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            completed: Duration::from_secs(7 * 24 * 3600),
            failed: Duration::from_secs(30 * 24 * 3600),
            dead_letter: Duration::from_secs(90 * 24 * 3600),
            skipped: Duration::from_secs(3 * 24 * 3600),
            cleanup_interval: Duration::from_secs(3600),
        }
    }
}
