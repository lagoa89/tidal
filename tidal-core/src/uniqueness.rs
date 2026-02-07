use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Scope for job uniqueness checks.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum UniquenessScope {
    Queue,
    Global,
}

/// Configuration for job deduplication.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UniquenessConfig {
    pub window: Duration,
    pub key_fields: Vec<String>,
    pub scope: UniquenessScope,
}
