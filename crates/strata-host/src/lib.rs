//! Host-local substrate adapters (`filesystem` object store, `local-file`/`volume-file`
//! `FormattedJournal`, `system` clock, and optional `tonic` HTTP/2 peer replication transport).
//!
//! Only `strata-server` and `strata-cli` depend on this crate; engine crates
//! and `strata-sim` never link it.

pub mod clock;
#[cfg(unix)]
mod directory_ancestry;
pub mod filesystem;
pub mod journal;
#[cfg(feature = "grpc")]
pub mod peer_bridge;
#[cfg(feature = "grpc")]
pub mod transport;
#[cfg(feature = "grpc")]
mod transport_tls;

pub use clock::SystemClock;
pub use filesystem::FilesystemObjectStore;
pub use journal::{
    FormattedJournal, JournalConfig, JournalDurability, JournalMetricsSnapshot, RecoveryStats,
};
#[cfg(feature = "shared-journal")]
pub use journal::{NodeJournal, PartitionJournal, PartitionJournals};
#[cfg(feature = "grpc")]
pub use transport::{TonicPeerTransport, TonicTransportConfig, normalize_peer_uri};
#[cfg(feature = "grpc")]
pub use transport_tls::PeerClientTlsConfig;
