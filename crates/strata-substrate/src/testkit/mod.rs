//! Executable substrate conformance suite (`OS1`–`OS11`, `LD1`–`LD4`, `CK1`–`CK3`).
//!
//! Every production and simulated adapter must pass this suite before it is trusted
//! by StrataDB.

mod log_and_clock;
mod object_store;
mod object_store_large;
mod object_store_paging;

use std::fmt;

use thiserror::Error;

use crate::types::ObjectPath;

pub use log_and_clock::{run_clock_suite, run_log_device_suite};
pub use object_store::run_object_store_suite;

/// Conformance check failure.
#[derive(Debug, Error)]
#[error("[{check}] {message}")]
pub struct ConformanceError {
    pub check: &'static str,
    pub message: String,
}

impl ConformanceError {
    pub(crate) fn fail(check: &'static str, message: impl Into<String>) -> Self {
        Self {
            check,
            message: message.into(),
        }
    }
}

/// Report summarizing a completed conformance suite run.
#[derive(Debug, Clone)]
pub struct SuiteReport {
    pub passed: Vec<&'static str>,
}

impl fmt::Display for SuiteReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Passed {} checks: {}",
            self.passed.len(),
            self.passed.join(", ")
        )
    }
}

/// Tuning knobs for [`run_object_store_suite`].
#[derive(Debug, Clone)]
pub struct ObjectStoreSuiteConfig {
    /// Prefix under which all test objects are created and cleaned up.
    pub prefix: ObjectPath,
    /// Number of concurrent tasks in racing `Create` / `Update` tests (`OS1`, `OS2`).
    pub concurrency: usize,
    /// Payload size in bytes for the large create-only object test (`OS11`).
    pub large_object_bytes: usize,
}

impl ObjectStoreSuiteConfig {
    /// Fast configuration for unit tests (1 MiB large-object check, 16 racers).
    #[must_use]
    pub fn fast() -> Self {
        Self {
            prefix: ObjectPath::parse("testkit/fast").expect("static path"),
            concurrency: 16,
            large_object_bytes: 1024 * 1024,
        }
    }

    /// Production certification configuration (64 MiB SST-sized `OS11` check, 16 racers).
    #[must_use]
    pub fn full(run_id: &str) -> Self {
        Self {
            prefix: ObjectPath::parse(format!("testkit/{run_id}"))
                .unwrap_or_else(|_| ObjectPath::parse("testkit/run").expect("static path")),
            concurrency: 16,
            large_object_bytes: 64 * 1024 * 1024,
        }
    }
}
