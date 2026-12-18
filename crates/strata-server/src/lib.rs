//! StrataDB server composition root library: configuration, host environment wiring,
//! live gRPC services (`strata.peer.v1.PeerReplication`, `strata.v1.StrataData`,
//! `strata.v1.StrataAdmin`), and single-partition node runtime.

mod archive_runtime;
pub mod config;
pub mod env;
pub mod grpc;
pub mod runtime;
#[cfg(test)]
mod runtime_tests;

pub use config::{
    CliLogAdapter, CliTierProfile, LogAdapterKind, LogDeviceConfig, NetworkConfig,
    PrimaryStoreConfig, ServerConfig, SubstrateSection, dev_config, parse_peer_arg,
    parse_store_url,
};
pub use env::{ConfiguredLogDevice, ConfiguredObjectStore, ServerEnv, boot_node};
pub use runtime::RunningNode;
