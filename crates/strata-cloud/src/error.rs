//! Semantic `OS10` error translation from Apache Arrow's [`object_store::Error`]
//! into [`strata_substrate::StoreError`].

use object_store::Error as OsError;
use strata_substrate::{ObjectPath, StoreError};

pub(crate) fn map_readback_error(path: &ObjectPath, err: OsError) -> StoreError {
    match err {
        OsError::PermissionDenied { .. } | OsError::Unauthenticated { .. } => {
            StoreError::Unreadable {
                path: path.clone(),
                reason: err.to_string(),
            }
        }
        other => map_error(path, other),
    }
}

/// Maps errors from read/head/delete operations (`OS10`).
pub(crate) fn map_error(path: &ObjectPath, err: OsError) -> StoreError {
    #[cfg(feature = "gcs")]
    if has_source::<crate::gcs_range::TranscodedRange>(&err) {
        return StoreError::Unreadable {
            path: path.clone(),
            reason: crate::gcs_range::TranscodedRange.to_string(),
        };
    }
    #[cfg(feature = "s3")]
    if has_source::<crate::s3_read::OfflineObject>(&err) {
        return StoreError::Unreadable {
            path: path.clone(),
            reason: crate::s3_read::OfflineObject.to_string(),
        };
    }
    match err {
        OsError::AlreadyExists { .. } => StoreError::AlreadyExists(path.clone()),
        OsError::Precondition { .. } => StoreError::Precondition(path.clone()),
        OsError::NotFound { .. } => StoreError::NotFound(path.clone()),
        OsError::InvalidPath { source } => StoreError::Invalid(source.to_string()),
        OsError::NotSupported { source } => {
            StoreError::Invalid(format!("operation not supported: {source}"))
        }
        OsError::NotImplemented {
            operation,
            implementer,
        } => StoreError::Invalid(format!(
            "operation {operation} not implemented by {implementer}"
        )),
        OsError::UnknownConfigurationKey { store, key } => StoreError::Invalid(format!(
            "unknown configuration key {key:?} for store {store}"
        )),
        other => StoreError::Unavailable(other.to_string()),
    }
}

#[cfg(any(feature = "s3", feature = "gcs"))]
fn has_source<T: std::error::Error + 'static>(error: &OsError) -> bool {
    let mut source: &dyn std::error::Error = error;
    while let Some(next) = source.source() {
        if next.is::<T>() {
            return true;
        }
        source = next;
    }
    false
}

/// Maps errors from prefix-listing streams (`OS10`).
pub(crate) fn map_list_error(err: OsError) -> StoreError {
    match err {
        OsError::InvalidPath { source } => StoreError::Invalid(source.to_string()),
        OsError::NotSupported { source } => {
            StoreError::Invalid(format!("operation not supported: {source}"))
        }
        OsError::NotImplemented {
            operation,
            implementer,
        } => StoreError::Invalid(format!(
            "operation {operation} not implemented by {implementer}"
        )),
        OsError::UnknownConfigurationKey { store, key } => StoreError::Invalid(format!(
            "unknown configuration key {key:?} for store {store}"
        )),
        other => StoreError::Unavailable(other.to_string()),
    }
}

/// Maps errors from conditional `put` operations (`OS1`, `OS2`, `OS10`).
///
/// Transport, timeout, and generic write errors after dispatch are conservatively
/// mapped to [`StoreError::Indeterminate`] because the remote store may already
/// have committed the conditional write.
pub(crate) fn map_put_error(path: &ObjectPath, is_update: bool, err: OsError) -> StoreError {
    match err {
        OsError::AlreadyExists { .. } | OsError::Precondition { .. } | OsError::NotFound { .. }
            if is_update =>
        {
            StoreError::Precondition(path.clone())
        }
        OsError::AlreadyExists { .. }
        | OsError::Precondition { .. }
        | OsError::NotModified { .. }
            if !is_update =>
        {
            StoreError::AlreadyExists(path.clone())
        }
        OsError::NotFound { .. } => StoreError::NotFound(path.clone()),
        OsError::InvalidPath { source } => StoreError::Invalid(source.to_string()),
        OsError::NotSupported { source } => {
            StoreError::Invalid(format!("operation not supported: {source}"))
        }
        OsError::NotImplemented {
            operation,
            implementer,
        } => StoreError::Invalid(format!(
            "operation {operation} not implemented by {implementer}"
        )),
        OsError::UnknownConfigurationKey { store, key } => StoreError::Invalid(format!(
            "unknown configuration key {key:?} for store {store}"
        )),
        OsError::PermissionDenied { .. } | OsError::Unauthenticated { .. } => {
            StoreError::Unavailable(err.to_string())
        }
        other => StoreError::Indeterminate(other.to_string()),
    }
}

#[cfg(feature = "s3")]
pub(crate) fn map_s3_put_error(path: &ObjectPath, is_update: bool, err: OsError) -> StoreError {
    if !is_update && let OsError::AlreadyExists { source, .. } = &err {
        // Arrow's S3 ETagMatch wraps a 304 or 412 in an additional object_store
        // error. A 409 has the underlying HTTP retry error as its direct source.
        if !matches!(
            source.downcast_ref::<OsError>(),
            Some(OsError::NotModified { .. } | OsError::Precondition { .. })
        ) {
            return StoreError::Indeterminate(format!(
                "S3 conditional create conflicted for {path}"
            ));
        }
    }
    map_put_error(path, is_update, err)
}

#[cfg(test)]
mod tests {
    use object_store::Error as OsError;
    use strata_substrate::{ObjectPath, StoreError};

    use super::{map_error, map_list_error, map_put_error, map_readback_error};

    #[test]
    fn readback_access_errors_preserve_path_and_cause() {
        let path = ObjectPath::parse("p/CURRENT").expect("path");
        for error in [
            OsError::PermissionDenied {
                path: path.to_string(),
                source: "403".into(),
            },
            OsError::Unauthenticated {
                path: path.to_string(),
                source: "401".into(),
            },
        ] {
            let expected_reason = error.to_string();
            assert!(matches!(
                map_readback_error(&path, error),
                StoreError::Unreadable { path: found, reason }
                    if found == path && reason == expected_reason
            ));
        }
    }

    #[test]
    fn os10_error_mapping_distinguishes_indeterminate_invalid_and_unavailable() {
        let path = ObjectPath::parse("p/head").expect("path");

        let generic = OsError::Generic {
            store: "S3",
            source: "connection reset after send".into(),
        };
        assert!(matches!(
            map_put_error(&path, false, generic),
            StoreError::Indeterminate(_)
        ));

        let perm = OsError::PermissionDenied {
            path: "p/head".to_owned(),
            source: "403".into(),
        };
        assert!(matches!(
            map_put_error(&path, true, perm),
            StoreError::Unavailable(_)
        ));

        let unauth = OsError::Unauthenticated {
            path: "p/head".to_owned(),
            source: "401".into(),
        };
        assert!(matches!(
            map_put_error(&path, false, unauth),
            StoreError::Unavailable(_)
        ));

        let missing_on_update = OsError::NotFound {
            path: "p/head".to_owned(),
            source: "404".into(),
        };
        assert!(matches!(
            map_put_error(&path, true, missing_on_update),
            StoreError::Precondition(_)
        ));

        let not_impl = OsError::NotImplemented {
            operation: "put_opts".to_owned(),
            implementer: "test".to_owned(),
        };
        assert!(matches!(
            map_put_error(&path, false, not_impl),
            StoreError::Invalid(_)
        ));

        let not_supported = OsError::NotSupported {
            source: "conditional put disabled".into(),
        };
        assert!(matches!(
            map_error(&path, not_supported),
            StoreError::Invalid(_)
        ));

        let bad_cfg = OsError::UnknownConfigurationKey {
            store: "S3",
            key: "bogus".to_owned(),
        };
        assert!(matches!(map_list_error(bad_cfg), StoreError::Invalid(_)));
    }

    #[test]
    fn map_put_error_is_mode_aware_for_conflict_precondition_and_not_modified() {
        let path = ObjectPath::parse("p/head").expect("path");

        // S3 409 ConditionalRequestConflict (AlreadyExists) on Update -> Precondition.
        let s3_409_update = OsError::AlreadyExists {
            path: "p/head".to_owned(),
            source: "409 ConditionalRequestConflict".into(),
        };
        assert!(matches!(
            map_put_error(&path, true, s3_409_update),
            StoreError::Precondition(_)
        ));

        // AlreadyExists on Create -> AlreadyExists.
        let create_exists = OsError::AlreadyExists {
            path: "p/head".to_owned(),
            source: "object already exists".into(),
        };
        assert!(matches!(
            map_put_error(&path, false, create_exists),
            StoreError::AlreadyExists(_)
        ));

        // Precondition (412) and NotModified (304) on Create -> AlreadyExists.
        let create_precond = OsError::Precondition {
            path: "p/head".to_owned(),
            source: "412".into(),
        };
        assert!(matches!(
            map_put_error(&path, false, create_precond),
            StoreError::AlreadyExists(_)
        ));
        let create_not_mod = OsError::NotModified {
            path: "p/head".to_owned(),
            source: "304".into(),
        };
        assert!(matches!(
            map_put_error(&path, false, create_not_mod),
            StoreError::AlreadyExists(_)
        ));

        // Precondition (412) on Update -> Precondition; unexpected NotModified on Update -> Indeterminate.
        let update_precond = OsError::Precondition {
            path: "p/head".to_owned(),
            source: "412".into(),
        };
        assert!(matches!(
            map_put_error(&path, true, update_precond),
            StoreError::Precondition(_)
        ));
        let update_not_mod = OsError::NotModified {
            path: "p/head".to_owned(),
            source: "304".into(),
        };
        assert!(matches!(
            map_put_error(&path, true, update_not_mod),
            StoreError::Indeterminate(_)
        ));

        // NotFound on Create -> NotFound (e.g. missing bucket).
        let create_not_found = OsError::NotFound {
            path: "p/head".to_owned(),
            source: "404".into(),
        };
        assert!(matches!(
            map_put_error(&path, false, create_not_found),
            StoreError::NotFound(_)
        ));
    }
}
