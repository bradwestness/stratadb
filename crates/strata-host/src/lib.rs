//! Host-local substrate adapters (`filesystem` object store, `local-file`/`volume-file`
//! `FormattedJournal`, and `system` clock).
//!
//! Only `strata-server` and `strata-cli` depend on this crate; engine crates
//! and `strata-sim` never link it.

pub mod clock;
pub mod filesystem;
pub mod journal;

pub use clock::SystemClock;
pub use filesystem::FilesystemObjectStore;
pub use journal::{
    FormattedJournal, JournalConfig, JournalDurability, JournalMetricsSnapshot, RecoveryStats,
};
