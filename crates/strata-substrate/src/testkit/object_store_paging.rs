use std::collections::BTreeSet;
use std::num::NonZeroUsize;

use bytes::Bytes;

use crate::testkit::ConformanceError;
use crate::{ObjectPath, ObjectStore, PutMode};

pub(super) async fn check_child_object_pages<S: ObjectStore>(
    store: &S,
    prefix: &ObjectPath,
    expected: Vec<ObjectPath>,
) -> Result<(), ConformanceError> {
    // Keep a grandchild lexically ahead of the direct objects to exercise empty
    // provider pages that contain only a child directory.
    let nested = prefix
        .child("0000")
        .and_then(|path| path.child("nested"))
        .map_err(|err| ConformanceError::fail("OS6", err.to_string()))?;
    store
        .put(&nested, Bytes::new(), PutMode::Create)
        .await
        .map_err(|err| ConformanceError::fail("OS6", format!("put grandchild failed: {err}")))?;

    let mut observed = BTreeSet::new();
    let mut continuations = BTreeSet::new();
    let mut cursor = None;
    loop {
        let page = store
            .list_child_objects_page(prefix, cursor.as_deref(), NonZeroUsize::MIN)
            .await
            .map_err(|err| {
                ConformanceError::fail("OS6", format!("list child page failed: {err}"))
            })?;
        if page.paths.len() > 1 {
            return Err(ConformanceError::fail(
                "OS6",
                "child page exceeded the requested limit",
            ));
        }
        for path in page.paths {
            if !observed.insert(path) {
                return Err(ConformanceError::fail(
                    "OS6",
                    "child object repeated across pages",
                ));
            }
        }
        let Some(next) = page.continuation else { break };
        if !continuations.insert(next.clone()) {
            return Err(ConformanceError::fail(
                "OS6",
                "child page continuation repeated",
            ));
        }
        cursor = Some(next);
    }
    let expected = BTreeSet::from_iter(expected);
    if observed != expected {
        return Err(ConformanceError::fail(
            "OS6",
            format!("expected child objects {expected:?}, got {observed:?}"),
        ));
    }
    Ok(())
}
