//! Per-partition [`Env`] adapter wrapping a shared [`ServerEnv`] with an isolated
//! [`ConfiguredLogDevice`] for dynamically mounted keyspaces and split children.

use std::num::NonZeroU64;
use std::sync::Arc;

use anyhow::{Context, Result};
use strata_host::{SystemClock, TonicPeerTransport};
use strata_proto::peer_codec::validate_identifier;
use strata_substrate::{Env, SharedPrimaryStore};

use super::{ConfiguredLogDevice, ConfiguredObjectStore, ServerEnv};

impl ServerEnv {
    /// Opens an isolated [`ConfiguredLogDevice`] for dynamically mounted partition `partition_id`.
    /// Uses a persistent [`strata_host::FormattedJournal`] under `<journal_dir>/partitions/<pid>`
    /// when a disk journal directory is configured, or an in-memory log for `--in-memory` nodes.
    pub(crate) fn open_dynamic_partition_log(
        &self,
        partition_id: &str,
    ) -> Result<ConfiguredLogDevice> {
        validate_identifier("partition_id", partition_id)
            .context("invalid dynamic partition_id")?;
        if let Some(base_dir) = self.journal_dir() {
            let part_dir = base_dir.join("partitions").join(partition_id);
            let journal = strata_host::FormattedJournal::open(
                part_dir,
                strata_host::JournalConfig::default(),
            )?;
            Ok(ConfiguredLogDevice::Formatted(journal))
        } else {
            Ok(ConfiguredLogDevice::Memory(
                strata_substrate::memory::MemoryLogDevice::new(),
            ))
        }
    }

    /// Removes the local `<journal_dir>/partitions/<partition_id>` directory for a physically
    /// purged dynamic partition so stale WAL files cannot be replayed or leak disk space.
    pub(crate) fn remove_dynamic_partition_log(&self, partition_id: &str) {
        if validate_identifier("partition_id", partition_id).is_err() {
            return;
        }
        let Some(base_dir) = self.journal_dir() else {
            return;
        };
        let part_dir = base_dir.join("partitions").join(partition_id);
        match std::fs::remove_dir_all(&part_dir) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                tracing::warn!(
                    partition_id,
                    path = %part_dir.display(),
                    error = %err,
                    "failed to remove purged dynamic partition journal directory"
                );
            }
        }
    }
}

/// [`Env`] + [`SharedPrimaryStore`] bound to a specific dynamically mounted partition's log.
pub struct PartitionEnv {
    base: Arc<ServerEnv>,
    partition_id: String,
    log: ConfiguredLogDevice,
}

impl PartitionEnv {
    /// Constructs a [`PartitionEnv`] delegating object storage, transport, clock, and RNG to
    /// `base` while binding `log` to `partition_id`.
    #[must_use]
    pub const fn new(base: Arc<ServerEnv>, partition_id: String, log: ConfiguredLogDevice) -> Self {
        Self {
            base,
            partition_id,
            log,
        }
    }
}

impl Env for PartitionEnv {
    type PrimaryStore = ConfiguredObjectStore;
    type Log = ConfiguredLogDevice;
    type PeerTransport = TonicPeerTransport;
    type EnvClock = SystemClock;
    type Rng = rand::rngs::SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        self.base.primary_store()
    }

    fn log_device(&self) -> Option<&Self::Log> {
        Some(&self.log)
    }

    fn log_device_for_partition(&self, partition_id: &str) -> Option<&Self::Log> {
        (self.partition_id == partition_id).then_some(&self.log)
    }

    fn transport(&self) -> &Self::PeerTransport {
        self.base.transport()
    }

    fn clock(&self) -> &Self::EnvClock {
        self.base.clock()
    }

    fn local_node_epoch(&self, node_id: &str) -> Option<NonZeroU64> {
        self.base.local_node_epoch(node_id)
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        self.base.with_rng(f)
    }
}

impl SharedPrimaryStore for PartitionEnv {
    fn shared_primary_store(&self) -> Arc<Self::PrimaryStore> {
        self.base.shared_primary_store()
    }

    fn shared_clock(&self) -> Arc<Self::EnvClock> {
        self.base.shared_clock()
    }
}
