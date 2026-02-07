use serde::{Deserialize, Serialize};

/// Configuration for a named queue.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueConfig {
    pub name: String,
    pub concurrency: usize,
    pub weight: u32,
    pub paused: bool,
    pub rate_limiters: Vec<String>,
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            name: "default".to_string(),
            concurrency: 10,
            weight: 1,
            paused: false,
            rate_limiters: Vec::new(),
        }
    }
}
