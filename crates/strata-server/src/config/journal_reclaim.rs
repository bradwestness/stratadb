use std::collections::BTreeSet;
use std::num::{NonZeroU32, NonZeroU64};

use serde::{Deserialize, Serialize};
use strata_node::coord::RetentionClass;

/// Opt-in for removing verified archived segments from the shared local journal.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JournalReclaim {
    #[default]
    Disabled,
    Enabled,
}

/// Operator-verified protection for full-profile archives in one generation.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProtectedArchiveConfig {
    pub generation: NonZeroU64,
    pub retention_classes: BTreeSet<RetentionClass>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub historical: Vec<HistoricalArchiveConfig>,
}

/// An explicit retention class assignment for a historical activation.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalArchiveConfig {
    pub epoch: NonZeroU64,
    pub retention_classes: BTreeSet<RetentionClass>,
}

pub(crate) const fn default_cloud_journal_reclaim_authority_timeout_secs() -> NonZeroU32 {
    NonZeroU32::new(15).unwrap()
}
