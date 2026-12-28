//! Client configuration, routing table cache, zone-aware replica selection, redirect caps,
//! and full-jitter retry backoff (`specs/client-behavior.md` §1–§2).

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use uuid::Uuid;

use crate::auth::TokenProvider;
use crate::types::{FieldNamingPolicy, KeyspaceRef, ReadMode};

/// Maximum immediate redirects before falling back to backoff (`specs/client-behavior.md` §1).
pub const MAX_IMMEDIATE_REDIRECTS: u32 = 3;

/// Consecutive transport failures on one node before refreshing routing (`specs/client-behavior.md` §1).
pub const NODE_FAILURES_BEFORE_REFRESH: u32 = 2;

/// Configuration for [`crate::StrataClient`].
#[derive(Clone)]
pub struct ClientConfig {
    pub endpoint: String,
    pub additional_endpoints: Vec<String>,
    pub default_namespace: String,
    pub zone: Option<String>,
    pub validate_on_start: bool,
    pub pre_registered_keyspaces: Vec<String>,
    pub operation_timeout: Duration,
    pub attempt_timeout: Duration,
    pub max_attempts: u32,
    pub write_retry_window: Duration,
    pub bearer_token: Option<String>,
    pub token_provider: Option<Arc<dyn TokenProvider>>,
    pub token_refresh_ahead: Duration,
    pub field_naming: FieldNamingPolicy,
}

impl fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientConfig")
            .field("endpoint", &self.endpoint)
            .field("default_namespace", &self.default_namespace)
            .field("zone", &self.zone)
            .field("validate_on_start", &self.validate_on_start)
            .field("operation_timeout", &self.operation_timeout)
            .field("attempt_timeout", &self.attempt_timeout)
            .field("max_attempts", &self.max_attempts)
            .field("has_bearer_token", &self.bearer_token.is_some())
            .field("has_token_provider", &self.token_provider.is_some())
            .field("token_refresh_ahead", &self.token_refresh_ahead)
            .field("field_naming", &self.field_naming)
            .finish_non_exhaustive()
    }
}

impl ClientConfig {
    /// Creates a [`ClientConfig`] pointing at `endpoint` with canonical spec defaults.
    #[must_use]
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            additional_endpoints: Vec::new(),
            default_namespace: "default".to_owned(),
            zone: None,
            validate_on_start: true,
            pre_registered_keyspaces: Vec::new(),
            operation_timeout: Duration::from_secs(30),
            attempt_timeout: Duration::from_secs(5),
            max_attempts: 50,
            write_retry_window: Duration::from_secs(240),
            bearer_token: None,
            token_provider: None,
            token_refresh_ahead: Duration::from_secs(60),
            field_naming: FieldNamingPolicy::CamelCase,
        }
    }
}

/// Cached route entry for a single partition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionRouteEntry {
    pub partition_id: String,
    pub min_key: Bytes,
    pub max_key: Bytes,
    pub owner_addr: String,
    pub owner_zone: String,
    pub replica_addrs: Vec<(String, String)>,
}

/// Cached keyspace routing table snapshot.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CachedRoutingTable {
    pub routing_version: u64,
    pub partitions: Vec<PartitionRouteEntry>,
}

impl CachedRoutingTable {
    /// Binary-searches the partition covering `key` (or returns the first partition if unbounded).
    #[must_use]
    pub fn partition_for_key(&self, key: &[u8]) -> Option<&PartitionRouteEntry> {
        if self.partitions.is_empty() {
            return None;
        }
        let idx = self
            .partitions
            .partition_point(|p| p.min_key.as_ref() <= key)
            .saturating_sub(1);
        let candidate = self.partitions.get(idx)?;
        if !candidate.max_key.is_empty() && key >= candidate.max_key.as_ref() {
            return None;
        }
        Some(candidate)
    }

    /// Selects the preferred node address for `read_mode` and optional client `zone`.
    #[must_use]
    pub fn select_endpoint(
        &self,
        key: &[u8],
        read_mode: Option<ReadMode>,
        client_zone: Option<&str>,
    ) -> Option<&str> {
        let part = self.partition_for_key(key)?;
        if read_mode == Some(ReadMode::Eventual) {
            if let Some(zone) = client_zone
                && let Some((addr, _)) = part
                    .replica_addrs
                    .iter()
                    .find(|(addr, z)| z == zone && !addr.is_empty())
            {
                return Some(addr.as_str());
            }
            if let Some((addr, _)) = part.replica_addrs.iter().find(|(addr, _)| !addr.is_empty()) {
                return Some(addr.as_str());
            }
        }
        (!part.owner_addr.is_empty()).then_some(part.owner_addr.as_str())
    }
}

/// In-memory routing cache + consecutive node failure tracker.
#[derive(Clone, Debug, Default)]
pub struct RoutingCache {
    tables: BTreeMap<KeyspaceRef, CachedRoutingTable>,
    node_failures: BTreeMap<String, u32>,
}

impl RoutingCache {
    /// Stores a routing snapshot if its version is `>=` the cached version.
    pub fn update(&mut self, ks: KeyspaceRef, table: CachedRoutingTable) {
        let should_replace = self
            .tables
            .get(&ks)
            .is_none_or(|existing| table.routing_version >= existing.routing_version);
        if should_replace {
            self.tables.insert(ks, table);
        }
    }

    /// Looks up the cached routing table for `ks`.
    #[must_use]
    pub fn get(&self, ks: &KeyspaceRef) -> Option<&CachedRoutingTable> {
        self.tables.get(ks)
    }

    /// Records a transport failure to `addr`; returns `true` when threshold reached.
    pub fn record_node_failure(&mut self, addr: &str) -> bool {
        let count = self.node_failures.entry(addr.to_owned()).or_insert(0);
        *count = count.saturating_add(1);
        *count >= NODE_FAILURES_BEFORE_REFRESH
    }

    /// Resets the consecutive failure count for `addr` after a successful RPC.
    pub fn record_node_success(&mut self, addr: &str) {
        self.node_failures.remove(addr);
    }
}

/// Computes full-jitter retry delay (`50 ms` -> `2 s`), scaling server `retry_after_ms`
/// hints by `uniform(1.0, 1.2)` so retries never fire earlier than requested.
#[must_use]
pub fn compute_backoff(attempt: u32, retry_after_ms: Option<u64>) -> Duration {
    let raw = *Uuid::new_v4().as_bytes();
    let rand_u64 = u64::from_be_bytes([
        raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
    ]);
    if let Some(hint_ms) = retry_after_ms {
        let extra = (hint_ms / 5).max(1);
        let jitter = rand_u64 % extra;
        return Duration::from_millis(hint_ms.saturating_add(jitter));
    }
    let exp = attempt.min(6);
    let cap_ms = (50_u64.saturating_mul(1_u64 << exp)).min(2_000);
    let delay_ms = if cap_ms <= 50 {
        50
    } else {
        50 + (rand_u64 % (cap_ms - 50))
    };
    Duration::from_millis(delay_ms)
}
