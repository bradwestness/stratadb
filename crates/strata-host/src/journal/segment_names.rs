//! Names shared by legacy discovery and the shared segment namespace.

#[cfg(feature = "shared-journal")]
use std::num::NonZeroU64;

pub(super) const BASES_FILE: &str = "bases.bin";
pub(super) const TRIM_MARKER_FILE: &str = "trimmed";

pub(super) fn parse_segment_id(name: &str) -> Option<u64> {
    let id = name.strip_prefix("seg-")?.strip_suffix(".log")?;
    id.parse().ok()
}

pub(super) fn parse_active_sequence(name: &str) -> Option<u64> {
    let name = name.strip_prefix("seg-")?;
    let id = name
        .strip_suffix(".open")
        .or_else(|| name.strip_suffix(".end"))?;
    id.parse().ok()
}

pub(super) fn is_partition_binding_name(name: &str) -> bool {
    name.strip_prefix("partition-")
        .and_then(|slot| slot.strip_suffix(".id"))
        .is_some_and(|slot| slot.len() == 20 && slot.bytes().all(|byte| byte.is_ascii_digit()))
}

pub(super) fn is_shared_journal_artifact_name(name: &str) -> bool {
    matches!(name, BASES_FILE | TRIM_MARKER_FILE)
        || parse_active_sequence(name).is_some()
        || is_partition_binding_name(name)
}

#[cfg(feature = "shared-journal")]
pub(super) fn partition_binding_name(partition_id: u64) -> String {
    format!("partition-{partition_id:020}.id")
}

#[cfg(feature = "shared-journal")]
pub(super) fn active_name(sequence: NonZeroU64) -> String {
    format!("seg-{sequence:012}.open")
}

#[cfg(feature = "shared-journal")]
pub(super) fn confirmed_end_name(sequence: NonZeroU64) -> String {
    format!("seg-{sequence:012}.end")
}
