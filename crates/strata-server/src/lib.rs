//! StrataDB server composition root library: configuration, host environment wiring,
//! live gRPC services (`strata.peer.v1.PeerReplication`, `strata.v1.StrataData`,
//! `strata.v1.StrataAdmin`), and single-partition node runtime.

mod archive_runtime;
pub mod config;
pub mod env;
pub mod grpc;
pub mod healthcheck;
pub mod http_gateway;
pub mod observability;
mod protected_takeover;
pub mod runtime;
#[cfg(test)]
mod runtime_tests;
pub mod security;

pub use config::{
    CliLogAdapter, CliTierProfile, DrConfig, DrRole, DrWitnessConfig, HistoricalArchiveConfig,
    LogAdapterKind, LogDeviceConfig, NetworkConfig, PrimaryStoreConfig, ProtectedArchiveConfig,
    ServerConfig, SubstrateSection, WebUiMode, dev_config, parse_peer_arg, parse_store_url,
};
pub use env::{ConfiguredLogDevice, ConfiguredObjectStore, ServerEnv, boot_node};
pub use observability::{LogFormat, OtlpConfig, OtlpHandle, ServerMetrics};
pub use runtime::RunningNode;
