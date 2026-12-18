//! Bounded pages of immediate object children.

use std::collections::BinaryHeap;
use std::num::NonZeroUsize;

use crate::{ObjectPath, StoreError};

/// One page of immediate object paths with its store-specific continuation.
#[derive(Debug)]
pub struct ChildObjectPage {
    pub paths: Vec<ObjectPath>,
    pub continuation: Option<String>,
}

impl ChildObjectPage {
    /// Builds a page from ordered direct children, using the final path as the cursor.
    pub fn from_ordered(paths: impl IntoIterator<Item = ObjectPath>, limit: NonZeroUsize) -> Self {
        let paths: Vec<_> = paths.into_iter().take(limit.get()).collect();
        let continuation = paths
            .last()
            .filter(|_| paths.len() == limit.get())
            .map(ToString::to_string);
        Self {
            paths,
            continuation,
        }
    }

    /// Parses a continuation produced by [`Self::from_ordered`].
    pub fn path_cursor(
        prefix: &ObjectPath,
        continuation: Option<&str>,
    ) -> Result<Option<ObjectPath>, StoreError> {
        let Some(raw) = continuation else {
            return Ok(None);
        };
        let path = ObjectPath::parse(raw).map_err(|err| StoreError::Invalid(err.to_string()))?;
        if !path.is_direct_child_of(prefix) {
            return Err(StoreError::Invalid(
                "object page continuation belongs to another directory".into(),
            ));
        }
        Ok(Some(path))
    }
}

/// Selects a bounded, ordered page from an unordered directory scan.
pub struct ChildObjectPageBuilder<'a> {
    prefix: &'a ObjectPath,
    after: Option<ObjectPath>,
    limit: NonZeroUsize,
    paths: BinaryHeap<ObjectPath>,
}

impl<'a> ChildObjectPageBuilder<'a> {
    /// Opens an empty page, accepting a cursor from a preceding ordered page.
    pub fn new(
        prefix: &'a ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<Self, StoreError> {
        Ok(Self {
            prefix,
            after: ChildObjectPage::path_cursor(prefix, continuation)?,
            limit,
            paths: BinaryHeap::new(),
        })
    }

    /// Considers a path while retaining only the first `limit` eligible children.
    pub fn push(&mut self, path: ObjectPath) {
        if !path.is_direct_child_of(self.prefix)
            || self.after.as_ref().is_some_and(|after| path <= *after)
        {
            return;
        }
        if self.paths.len() < self.limit.get() {
            self.paths.push(path);
        } else if let Some(mut last) = self.paths.peek_mut()
            && path < *last
        {
            *last = path;
        }
    }

    /// Finishes the page in ascending path order.
    #[must_use]
    pub fn finish(self) -> ChildObjectPage {
        ChildObjectPage::from_ordered(self.paths.into_sorted_vec(), self.limit)
    }
}
