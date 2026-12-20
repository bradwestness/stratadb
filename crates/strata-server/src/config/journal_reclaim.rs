use std::num::NonZeroU32;

use serde::{Deserialize, Serialize};

/// Opt-in for removing verified archived segments from the shared local journal.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JournalReclaim {
    #[default]
    Disabled,
    Enabled,
}

pub(crate) const fn default_cloud_journal_reclaim_authority_timeout_secs() -> NonZeroU32 {
    NonZeroU32::new(15).unwrap()
}
