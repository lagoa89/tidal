//! Tidal — a persistent, distributed job scheduler for Rust.
//!
//! This is the main entry-point crate. It re-exports core types and provides
//! a convenience prelude. Feature flags gate optional components.

pub use tidal_core::*;
pub use tidal_macros::Job;

#[cfg(feature = "postgres")]
pub use tidal_storage_postgres;

#[cfg(feature = "api")]
pub use tidal_api;

/// Convenience prelude for common imports.
pub mod prelude {
    pub use tidal_core::cancellation::CancellationToken;
    pub use tidal_core::error::{JobError, JobResult, StorageError, StorageResult};
    pub use tidal_core::job::{Execute, JobContext, JobId, JobOutcome, JobState, StoredJob};
    pub use tidal_core::queue::QueueConfig;
    pub use tidal_core::retry::RetryPolicy;
    pub use tidal_core::schedule::Schedule;
    pub use tidal_core::scheduler::{JobRegistry, Scheduler, SchedulerBuilder, SchedulerConfig};
    pub use tidal_core::storage::Storage;
    pub use tidal_macros::Job;
}
