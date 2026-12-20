use std::collections::BTreeSet;
use std::num::NonZeroUsize;

use strata_substrate::{ChildObjectListing, ObjectPath, ObjectStore, StoreError};

use super::ReplError;

const PAGE_SIZE: NonZeroUsize = NonZeroUsize::new(64).unwrap();
const MAX_PAGES: usize = 65_536;
const MAX_PATHS: usize = 262_144;
const MAX_METADATA_BYTES: usize = 64 * 1024 * 1024;

/// One traversal bounds both transport work and the number of bodies selected by its callers.
pub(in crate::repl) struct DegradedListing<'a> {
    listing: Box<dyn ChildObjectListing + 'a>,
    pub(in crate::repl) prefix_slash: String,
    continuations: BTreeSet<String>,
    paths: usize,
    metadata_bytes: usize,
    more: bool,
}

impl<'a> DegradedListing<'a> {
    pub(in crate::repl) fn new(
        store: &'a impl ObjectStore,
        partition: &str,
    ) -> Result<Self, ReplError> {
        let prefix = ObjectPath::parse(format!("partitions/{partition}/degraded"))
            .map_err(|err| ReplError::Codec(format!("invalid degraded prefix: {err}")))?;
        Ok(Self {
            listing: store.child_object_listing(&prefix, PAGE_SIZE, false),
            prefix_slash: format!("{prefix}/"),
            continuations: BTreeSet::new(),
            paths: 0,
            metadata_bytes: 0,
            more: true,
        })
    }

    pub(in crate::repl) async fn next(
        &mut self,
        store_error: impl FnOnce(StoreError) -> ReplError,
    ) -> Result<Option<Vec<ObjectPath>>, ReplError> {
        if !self.more {
            return Ok(None);
        }
        // Every nonterminal page contributes exactly one new continuation.
        if self.continuations.len() == MAX_PAGES {
            return Err(Self::limit());
        }
        let page = self.listing.next_page().await.map_err(store_error)?;
        if page.paths.len() > PAGE_SIZE.get() {
            return Err(ReplError::DegradedListingPageSize);
        }
        self.paths += page.paths.len();
        let bytes = page.paths.iter().fold(
            page.continuation.as_ref().map_or(0, String::len),
            |sum, path| sum.saturating_add(path.as_str().len()),
        );
        self.metadata_bytes = self.metadata_bytes.saturating_add(bytes);
        if self.paths > MAX_PATHS || self.metadata_bytes > MAX_METADATA_BYTES {
            return Err(Self::limit());
        }
        self.more = page.continuation.is_some();
        if let Some(token) = page.continuation
            && !self.continuations.insert(token)
        {
            return Err(ReplError::DegradedListingCycle);
        }
        Ok(Some(page.paths))
    }

    const fn limit() -> ReplError {
        ReplError::DegradedListingLimit {
            max_pages: MAX_PAGES,
            max_paths: MAX_PATHS,
            max_bytes: MAX_METADATA_BYTES,
        }
    }
}

#[cfg(test)]
mod tests {
    use strata_substrate::{ChildObjectPage, ChildObjectPageFuture};

    use super::*;

    struct AdvancingPages(usize);

    impl ChildObjectListing for AdvancingPages {
        fn next_page(&mut self) -> ChildObjectPageFuture<'_> {
            self.0 += 1;
            assert!(self.0 <= MAX_PAGES);
            Box::pin(std::future::ready(Ok(ChildObjectPage {
                paths: Vec::new(),
                continuation: Some(self.0.to_string()),
            })))
        }
    }

    #[tokio::test]
    async fn advancing_empty_pages_still_hit_the_traversal_limit() {
        let mut listing = DegradedListing {
            listing: Box::new(AdvancingPages(0)),
            prefix_slash: String::new(),
            continuations: BTreeSet::new(),
            paths: 0,
            metadata_bytes: 0,
            more: true,
        };
        for _ in 0..MAX_PAGES {
            assert_eq!(
                listing.next(ReplError::from).await.unwrap(),
                Some(Vec::new())
            );
        }
        assert!(matches!(
            listing.next(ReplError::from).await,
            Err(ReplError::DegradedListingLimit {
                max_pages: MAX_PAGES,
                ..
            })
        ));
    }
}
