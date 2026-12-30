//! Cloud-agnostic, deterministic StrataDB engine library.
//!
//! Generic over [`strata_substrate::Env`] with zero direct filesystem, network,
//! or cloud SDK dependencies so the entire engine runs identically inside
//! `strata-sim`.

pub mod advice;
pub mod archive;
pub mod backpressure;
pub mod catalog;
pub mod cel;
pub mod coord;
pub mod doc;
pub mod dr;
pub mod feed;
pub mod hlc;
pub mod index;
mod object_io;
pub mod oblog;
pub mod ops;
pub mod query;
pub mod repl;
pub mod security;
pub mod split;
pub mod sst;

pub use hlc::{BoundedHlc, DEFAULT_HLC_DRIFT_BOUND_US};

use serde::{Deserialize, Serialize};
use strata_substrate::{DurabilityClass, Env, LogDevice, ObjectStore, Redundancy};
use thiserror::Error;

/// Storage tier profile selected per keyspace.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TierProfile {
    /// Stateless compute over object storage only.
    Object,
    /// Stateless compute with in-memory read cache and warm followers.
    MemoryObject,
    /// L1 RAM + L2 two-zone replicated log + L3 object storage.
    #[default]
    Full,
}

/// Core configuration for a [`StrataNode`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeConfig {
    pub node_id: String,
    pub zone: String,
    /// Whether this cluster spans multiple availability zones (enforces `OS12`).
    #[serde(default)]
    pub multi_zone: bool,
    /// Allow `DurabilityClass::Process` log devices (tests/simulation only; `LD5`).
    #[serde(skip)]
    pub allow_volatile_log: bool,
    #[serde(default)]
    pub default_profile: TierProfile,
}

/// Startup and runtime engine errors.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum NodeError {
    #[error(
        "OS12 violation: multi-zone cluster requires a multi-zone primary object store, got single-zone"
    )]
    SingleZonePrimaryInMultiZoneCluster,
    #[error("LD5 violation: production node refuses volatile process-memory log device")]
    VolatileLogDeviceRefused,
    #[error("full tier profile requires a configured log device")]
    MissingLogDevice,
}

/// Deterministic StrataDB node engine parameterized over [`Env`].
pub struct StrataNode<E: Env> {
    config: NodeConfig,
    env: E,
}

impl<E: Env> StrataNode<E> {
    /// Validates substrate capability invariants (`OS12`, `LD5`) and initializes the node.
    pub fn start(config: NodeConfig, env: E) -> Result<Self, NodeError> {
        if config.multi_zone && env.primary_store().redundancy() != Redundancy::MultiZone {
            return Err(NodeError::SingleZonePrimaryInMultiZoneCluster);
        }
        if let Some(log) = env.log_device() {
            if !config.allow_volatile_log && log.durability() == DurabilityClass::Process {
                return Err(NodeError::VolatileLogDeviceRefused);
            }
        } else if config.default_profile == TierProfile::Full {
            return Err(NodeError::MissingLogDevice);
        }
        Ok(Self { config, env })
    }

    /// Returns the node's immutable configuration.
    #[must_use]
    pub fn config(&self) -> &NodeConfig {
        &self.config
    }

    /// Returns the injected [`Env`].
    #[must_use]
    pub fn env(&self) -> &E {
        &self.env
    }

    /// Consumes this node and returns its validated `(NodeConfig, Env)` pair.
    #[must_use]
    pub fn into_parts(self) -> (NodeConfig, E) {
        (self.config, self.env)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use rand::SeedableRng;
    use rand::rngs::SmallRng;
    use strata_substrate::memory::{
        ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport,
    };
    use strata_substrate::{Env, Redundancy};

    use super::*;

    struct TestEnv {
        store: MemoryObjectStore,
        log: Option<MemoryLogDevice>,
        transport: NoopTransport,
        clock: ManualClock,
        rng: Mutex<SmallRng>,
    }

    impl Env for TestEnv {
        type PrimaryStore = MemoryObjectStore;
        type Log = MemoryLogDevice;
        type PeerTransport = NoopTransport;
        type EnvClock = ManualClock;
        type Rng = SmallRng;

        fn primary_store(&self) -> &Self::PrimaryStore {
            &self.store
        }

        fn log_device(&self) -> Option<&Self::Log> {
            self.log.as_ref()
        }

        fn transport(&self) -> &Self::PeerTransport {
            &self.transport
        }

        fn clock(&self) -> &Self::EnvClock {
            &self.clock
        }

        fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
            let mut guard = self.rng.lock().expect("rng mutex");
            f(&mut guard)
        }
    }

    #[test]
    fn refuses_single_zone_primary_in_multi_zone_cluster() {
        let env = TestEnv {
            store: MemoryObjectStore::new(Redundancy::SingleZone),
            log: None,
            transport: NoopTransport,
            clock: ManualClock::default(),
            rng: Mutex::new(SmallRng::seed_from_u64(1)),
        };
        let cfg = NodeConfig {
            node_id: "node-a".to_owned(),
            zone: "zone-1".to_owned(),
            multi_zone: true,
            allow_volatile_log: true,
            default_profile: TierProfile::Object,
        };
        assert_eq!(
            StrataNode::start(cfg, env).err(),
            Some(NodeError::SingleZonePrimaryInMultiZoneCluster)
        );
    }

    #[test]
    fn refuses_volatile_log_in_production_mode() {
        let env = TestEnv {
            store: MemoryObjectStore::new(Redundancy::MultiZone),
            log: Some(MemoryLogDevice::new()),
            transport: NoopTransport,
            clock: ManualClock::default(),
            rng: Mutex::new(SmallRng::seed_from_u64(2)),
        };
        let cfg = NodeConfig {
            node_id: "node-a".to_owned(),
            zone: "zone-1".to_owned(),
            multi_zone: true,
            allow_volatile_log: false,
            default_profile: TierProfile::Full,
        };
        assert_eq!(
            StrataNode::start(cfg, env).err(),
            Some(NodeError::VolatileLogDeviceRefused)
        );
    }

    #[test]
    fn node_config_rejects_unknown_fields_and_volatile_log_override_in_toml() {
        // Kebab-case typo for `multi_zone` must fail instead of silently disabling OS12.
        let typo_toml = r#"
node_id = "node-a"
zone = "zone-1"
multi-zone = true
"#;
        assert!(toml::from_str::<NodeConfig>(typo_toml).is_err());

        // Test-only `allow_volatile_log` must not be deserializable from config files (LD5).
        let volatile_toml = r#"
node_id = "node-a"
zone = "zone-1"
allow_volatile_log = true
"#;
        assert!(toml::from_str::<NodeConfig>(volatile_toml).is_err());

        // Valid config parses cleanly with `allow_volatile_log` always false.
        let valid_toml = r#"
node_id = "node-a"
zone = "zone-1"
multi_zone = true
default_profile = "memory-object"
"#;
        let parsed: NodeConfig = toml::from_str(valid_toml).expect("valid NodeConfig toml");
        assert!(parsed.multi_zone);
        assert!(!parsed.allow_volatile_log);
        assert_eq!(parsed.default_profile, TierProfile::MemoryObject);

        // Serialization never emits `allow_volatile_log`.
        let serialized = toml::to_string(&parsed).expect("serialize NodeConfig");
        assert!(!serialized.contains("allow_volatile_log"));
    }
}
