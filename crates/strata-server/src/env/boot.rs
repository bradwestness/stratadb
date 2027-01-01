//! Host [`ServerEnv`] bootstrap from [`ServerConfig`].

use std::sync::Arc;

use anyhow::{Result, ensure};
use strata_host::{TonicPeerTransport, TonicTransportConfig};
use strata_node::{StrataNode, TierProfile};

use crate::config::{LogAdapterKind, PrimaryStoreConfig, SecurityConfig, ServerConfig};

use super::{
    ConfiguredObjectStore, DrMirrorNotifier, EncryptedObjectStore, MirrorObservedStore,
    PlainObjectStore, ServerEnv, UnobservedObjectStore,
};

/// Instantiates an object store adapter wrapped with optional KMS envelope encryption.
pub fn build_primary_store(
    store_cfg: &PrimaryStoreConfig,
    security: Option<&SecurityConfig>,
) -> Result<ConfiguredObjectStore> {
    let store = ConfiguredObjectStore::from_config(store_cfg)?;
    wrap_store_with_kms(store, security)
}

/// Instantiates substrate adapters and validates node startup invariants for `cfg`.
pub fn boot_node(cfg: &ServerConfig) -> Result<StrataNode<ServerEnv>> {
    ensure!(
        cfg.node.default_profile == TierProfile::Full
            || cfg
                .substrate
                .log
                .as_ref()
                .is_none_or(|log| !log.adapter.shared()),
        "the shared journal requires the full tier profile"
    );
    if let Some(sec) = &cfg.network.security {
        sec.validate()?;
    }
    let primary = build_primary_store(&cfg.substrate.primary, cfg.network.security.as_deref())?;
    let secondary = cfg
        .substrate
        .secondary
        .as_ref()
        .map(|s| build_primary_store(s, cfg.network.security.as_deref()))
        .transpose()?;
    let (primary, dr_notifier) = if secondary.is_some() {
        let notifier = Arc::new(DrMirrorNotifier::new());
        let inner = to_unobserved(primary);
        let observed = ConfiguredObjectStore::Observed(Box::new(MirrorObservedStore::new(
            inner,
            Arc::clone(&notifier),
        )));
        (observed, Some(notifier))
    } else {
        (primary, None)
    };
    let log = cfg
        .substrate
        .log
        .as_ref()
        .map(|log| log.open_for_partition(&cfg.network.partition_id))
        .transpose()?;
    let peer_tls = cfg
        .network
        .security
        .as_ref()
        .map(|sec| crate::security::build_peer_client_tls(&sec.peer_tls, &sec.tls))
        .transpose()?
        .flatten();
    let transport = TonicPeerTransport::with_peers(
        TonicTransportConfig {
            tls: peer_tls,
            ..TonicTransportConfig::default()
        },
        cfg.network
            .peers
            .iter()
            .map(|(k, v)| (k.clone(), v.as_str())),
    )?;
    let journal_dir = cfg
        .substrate
        .log
        .as_ref()
        .filter(|l| l.adapter != LogAdapterKind::Memory && !l.path.as_os_str().is_empty())
        .map(|l| l.path.clone());
    let env = ServerEnv::new(primary, log, transport)
        .with_secondary(secondary)
        .with_dr_notifier(dr_notifier)
        .with_log_partition(cfg.network.partition_id.clone())
        .with_journal_dir(journal_dir);
    Ok(StrataNode::start(cfg.node.clone(), env)?)
}

fn wrap_store_with_kms(
    primary: ConfiguredObjectStore,
    security: Option<&SecurityConfig>,
) -> Result<ConfiguredObjectStore> {
    let Some(sec) = security else {
        return Ok(primary);
    };
    let Some((key_id, kms)) = sec.kms.build_kms()? else {
        return Ok(primary);
    };
    let plain = match primary {
        ConfiguredObjectStore::Filesystem(s) => PlainObjectStore::Filesystem(s),
        ConfiguredObjectStore::Memory(s) => PlainObjectStore::Memory(s),
        ConfiguredObjectStore::Cloud(s) => PlainObjectStore::Cloud(s),
        ConfiguredObjectStore::Encrypted(_) | ConfiguredObjectStore::Observed(_) => {
            unreachable!("from_config only produces Filesystem/Memory/Cloud")
        }
        #[cfg(all(test, target_os = "linux"))]
        ConfiguredObjectStore::PausedMemory(_) => {
            unreachable!("from_config only produces Filesystem/Memory/Cloud")
        }
    };
    let allowed = sec.kms.effective_allowed_decrypt_key_ids();
    Ok(ConfiguredObjectStore::Encrypted(Box::new(
        EncryptedObjectStore::from_arc_with_allowed_key_ids(plain, key_id, kms, allowed),
    )))
}

fn to_unobserved(store: ConfiguredObjectStore) -> UnobservedObjectStore {
    match store {
        ConfiguredObjectStore::Filesystem(s) => {
            UnobservedObjectStore::Plain(PlainObjectStore::Filesystem(s))
        }
        ConfiguredObjectStore::Memory(s) => {
            UnobservedObjectStore::Plain(PlainObjectStore::Memory(s))
        }
        ConfiguredObjectStore::Cloud(s) => UnobservedObjectStore::Plain(PlainObjectStore::Cloud(s)),
        ConfiguredObjectStore::Encrypted(s) => UnobservedObjectStore::Encrypted(s),
        ConfiguredObjectStore::Observed(_) => {
            unreachable!("build_primary_store never returns Observed")
        }
        #[cfg(all(test, target_os = "linux"))]
        ConfiguredObjectStore::PausedMemory(_) => {
            unreachable!("build_primary_store never returns PausedMemory")
        }
    }
}
