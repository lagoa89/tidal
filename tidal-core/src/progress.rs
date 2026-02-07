use serde::{Deserialize, Serialize};

/// Progress information reported by a running job.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Progress {
    /// A fraction between 0.0 and 1.0.
    Fraction(f64),
    /// Current step out of total steps.
    Steps { current: u64, total: u64 },
    /// A free-form status message.
    Message(String),
    /// Structured progress data.
    Custom(serde_json::Value),
}
