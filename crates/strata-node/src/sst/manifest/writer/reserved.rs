//! Reserved manifest version handle carrying base pointer and inherited split lineage.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;

use crate::coord::KeyRangeHex;
use crate::sst::manifest::SstManifest;
use crate::sst::manifest::attempts::PublicationAttempts;
use crate::sst::manifest::io::ObservedCurrent;

#[derive(Clone)]
pub(crate) struct ReservedManifest {
    pub(super) base: Arc<ObservedCurrent>,
    pub(super) version: NonZeroU64,
    pub(super) attempts: Arc<PublicationAttempts>,
    pub(super) inherited_partitions: BTreeSet<String>,
    pub(super) key_range: Option<KeyRangeHex>,
}

impl ReservedManifest {
    pub(super) fn new(base: ObservedCurrent, version: NonZeroU64) -> Self {
        Self {
            base: Arc::new(base),
            version,
            attempts: Arc::default(),
            inherited_partitions: BTreeSet::new(),
            key_range: None,
        }
    }

    pub(crate) fn with_lineage_from(mut self, previous: Option<&SstManifest>) -> Self {
        if let Some(prev) = previous {
            self.inherited_partitions
                .clone_from(&prev.inherited_partitions);
            self.key_range.clone_from(&prev.key_range);
        }
        self
    }

    pub(crate) fn with_lineage_parts(
        mut self,
        inherited: &BTreeSet<String>,
        key_range: Option<&KeyRangeHex>,
    ) -> Self {
        self.inherited_partitions.clone_from(inherited);
        self.key_range = key_range.cloned();
        self
    }
}
