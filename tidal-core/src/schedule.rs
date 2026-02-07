use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Defines when a job should execute.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Schedule {
    /// Run once at a specific time (or immediately if in the past).
    Once,
    /// Repeat on a cron expression.
    Cron(String),
    /// Repeat at a fixed interval.
    Interval(Duration),
}
