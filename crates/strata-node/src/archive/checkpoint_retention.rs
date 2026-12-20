//! Retention policy for proving a reclaimed cut before shared A5 publication.

use std::collections::{BTreeMap, BTreeSet};

use strata_substrate::Epoch;

use crate::coord::RetentionClass;

/// Archive classes protected from lifecycle expiry, with optional requirements per upload epoch.
pub struct CheckpointRetentionPolicy {
    protected: BTreeSet<RetentionClass>,
    historical: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
}

impl CheckpointRetentionPolicy {
    /// Restricts checkpoint evidence to protected classes and explicit historical assignments.
    #[must_use]
    pub const fn new(
        protected: BTreeSet<RetentionClass>,
        historical: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
    ) -> Self {
        Self {
            protected,
            historical,
        }
    }

    /// Returns whether the class is continuously protected.
    #[must_use]
    pub fn protects(&self, class: RetentionClass) -> bool {
        self.protected.contains(&class)
    }

    pub(super) fn protected_classes(&self) -> impl Iterator<Item = RetentionClass> + '_ {
        self.protected.iter().copied()
    }

    /// Returns the configured historical assignments.
    #[must_use]
    pub const fn historical_classes(&self) -> &BTreeMap<Epoch, BTreeSet<RetentionClass>> {
        &self.historical
    }

    pub(super) fn allows(&self, epoch: Epoch, class: RetentionClass) -> bool {
        self.protects(class)
            && self
                .historical
                .get(&epoch)
                .is_none_or(|classes| classes.contains(&class))
    }
}
