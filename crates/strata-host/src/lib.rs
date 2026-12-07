//! Host-local substrate adapters (`filesystem` object store, `system` clock).
//!
//! Only `strata-server` and `strata-cli` depend on this crate; engine crates
//! and `strata-sim` never link it.

pub mod clock;
pub mod filesystem;

pub use clock::SystemClock;
pub use filesystem::FilesystemObjectStore;
