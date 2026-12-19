//! Names shared by legacy discovery and the shared segment namespace.

#[cfg(feature = "shared-journal")]
use std::num::NonZeroU64;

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

#[cfg(feature = "shared-journal")]
pub(super) fn active_name(sequence: NonZeroU64) -> String {
    format!("seg-{sequence:012}.open")
}

#[cfg(feature = "shared-journal")]
pub(super) fn confirmed_end_name(sequence: NonZeroU64) -> String {
    format!("seg-{sequence:012}.end")
}
