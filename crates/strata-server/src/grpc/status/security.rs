//! Structured gRPC status helpers for authentication and namespace RBAC (`docs/security.md`).

use std::collections::HashMap;

use strata_node::security::{AccessLevel, SecurityError};
use strata_proto::{encode_error_detail, v1};
use tonic::{Code, Status};

use super::{ERROR_DOMAIN, status_with_detail};

/// Builds a canonical `UNAUTHENTICATED` status with `ErrorInfo.reason = "UNAUTHENTICATED"`.
#[must_use]
pub fn unauthenticated_status(message: impl Into<String>) -> Status {
    status_with_detail(Code::Unauthenticated, message, "UNAUTHENTICATED", None)
}

/// Builds a canonical `PERMISSION_DENIED` status carrying `namespace` and `required_level`
/// in `ErrorInfo.metadata` (`docs/security.md`).
#[must_use]
pub fn permission_denied_status(namespace: &str, required: AccessLevel) -> Status {
    let mut metadata = HashMap::new();
    metadata.insert("namespace".to_owned(), namespace.to_owned());
    metadata.insert("required_level".to_owned(), required.as_str().to_owned());
    let envelope = v1::ErrorDetail {
        info: Some(v1::ErrorInfo {
            reason: "PERMISSION_DENIED".to_owned(),
            domain: ERROR_DOMAIN.to_owned(),
            metadata,
        }),
        detail: None,
    };
    Status::with_details(
        Code::PermissionDenied,
        format!(
            "permission denied on namespace {namespace:?} (requires {} access)",
            required.as_str()
        ),
        encode_error_detail(&envelope),
    )
}

/// Maps a [`SecurityError`] into a canonical structured gRPC [`Status`].
#[must_use]
pub fn map_security_error(err: &SecurityError) -> Status {
    match err {
        SecurityError::Unauthenticated(msg) => unauthenticated_status(msg.clone()),
        SecurityError::UnknownKid(kid) => {
            unauthenticated_status(format!("unknown JWT kid {kid:?}"))
        }
        SecurityError::PermissionDenied {
            namespace,
            required,
        } => permission_denied_status(namespace, *required),
        SecurityError::SelfLockout { .. } => status_with_detail(
            Code::FailedPrecondition,
            err.to_string(),
            "SELF_LOCKOUT",
            None,
        ),
        SecurityError::InvalidConfig(_) => {
            status_with_detail(Code::InvalidArgument, err.to_string(), "BAD_REQUEST", None)
        }
        SecurityError::Transient(_) => {
            status_with_detail(Code::Unavailable, err.to_string(), "UNAVAILABLE", None)
        }
        SecurityError::UnknownKeyId(_) | SecurityError::Crypto(_) => {
            status_with_detail(Code::Internal, err.to_string(), "INTERNAL", None)
        }
    }
}
