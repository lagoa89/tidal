use serde::{Deserialize, Serialize};

/// A business calendar defining exclusion dates and rules.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Calendar {
    pub id: String,
    pub name: String,
    pub exclusions: serde_json::Value,
}
