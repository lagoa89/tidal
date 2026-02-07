use serde::{Deserialize, Serialize};

/// Policy for handling missed scheduled executions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MisfirePolicy {
    /// Skip missed executions and resume from the next future fire time.
    Skip,
    /// Run one execution immediately, then resume the normal schedule.
    FireNow,
    /// Run missed executions sequentially up to `max`, then resume.
    CatchUp { max: u32 },
}

impl Default for MisfirePolicy {
    fn default() -> Self {
        Self::Skip
    }
}
