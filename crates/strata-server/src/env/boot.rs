//! Host [`ServerEnv`] bootstrap from [`ServerConfig`].

use anyhow::{Result, ensure};
use strata_host::{TonicPeerTransport, TonicTransportConfig};
use strata_node::{StrataNode, TierProfile};

use crate::config::{LogAdapterKind, SecurityConfig, ServerConfig};

use super::{ConfiguredObjectStore, EncryptedObjectStore, PlainObjectStore, ServerEnv};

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
    let primary = ConfiguredObjectStore::from_config(&cfg.substrate.primary)?;
    let primary = wrap_store_with_kms(primary, cfg.network.security.as_deref())?;
    let secondary = cfg
        .substrate
        .secondary
        .as_ref()
        .map(ConfiguredObjectStore::from_config)
        .transpose()?
        .map(|s| wrap_store_with_kms(s, cfg.network.security.as_deref()))
        .transpose()?;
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
    let Some((key_id, kms)) = sec.kms.load_local_kms()? else {
        return Ok(primary);
    };
    let plain = match primary {
        ConfiguredObjectStore::Filesystem(s) => PlainObjectStore::Filesystem(s),
        ConfiguredObjectStore::Memory(s) => PlainObjectStore::Memory(s),
        ConfiguredObjectStore::Cloud(s) => PlainObjectStore::Cloud(s),
        ConfiguredObjectStore::Encrypted(_) => {
            unreachable!("from_config only produces Filesystem/Memory/Cloud")
        }
        #[cfg(all(test, target_os = "linux"))]
        ConfiguredObjectStore::PausedMemory(_) => {
            unreachable!("from_config only produces Filesystem/Memory/Cloud")
        }
    };
    Ok(ConfiguredObjectStore::Encrypted(Box::new(
        EncryptedObjectStore::new(plain, key_id, kms),
    )))
}
