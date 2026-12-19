//! Simulated journal fault configuration and durability counters.

use serde::{Deserialize, Serialize};

/// Fault-injection parameters for [`SimLogDevice`](super::SimLogDevice).
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct LogFaults {
    /// Virtual `fdatasync` stall duration injected on durable write calls (`append`, `reset`, `save_meta`).
    #[serde(default)]
    pub sync_delay_ms: u64,
    /// Probability (`0.0..=1.0`) that a durable write fails with `LogError::Io` before committing.
    #[serde(default)]
    pub io_error_prob: f64,
    /// When true, marks the durable log as corrupted (`LogError::Corrupt` until wiped/reset).
    #[serde(default)]
    pub corrupt: bool,
}

/// Statistics tracked by a [`SimLogDevice`](super::SimLogDevice) for assertions and trace inspection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SimLogStats {
    /// Total process crashes injected on this device.
    pub crashes: u64,
    /// Total disk wipes injected on this device.
    pub wipes: u64,
    /// Total in-flight unsynced appends discarded as torn tails during crashes.
    pub torn_tails_discarded: u64,
    /// Total `fdatasync` operations completed durably.
    pub fsyncs_completed: u64,
}
