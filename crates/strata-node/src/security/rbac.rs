//! Namespace-scoped RBAC authorization and anti-self-lockout checks (`docs/security.md`).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};

use super::SecurityError;

/// Built-in cluster-wide super-admin role admitted to every namespace and operator RPC.
pub const DEFAULT_CLUSTER_ADMIN_ROLE: &str = "Strata.Cluster.Admin";

/// Authentication mode configured for a StrataDB cluster.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AuthMode {
    /// Local development mode with authentication disabled.
    #[default]
    Disabled,
    /// Mutual TLS client-certificate authentication.
    Mtls,
    /// OIDC/JWT bearer token authentication (works with Entra ID, Okta, Auth0, Keycloak, etc.).
    Oidc,
}

/// Ordered namespace permission levels (`Admin` implies `Write`, which implies `Read`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AccessLevel {
    Read,
    Write,
    Admin,
}

impl AccessLevel {
    /// Canonical lowercase label attached to `PERMISSION_DENIED` gRPC `ErrorInfo.metadata`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::Admin => "admin",
        }
    }
}

impl fmt::Display for AccessLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Declarative namespace RBAC grant sets (`docs/security.md`).
///
/// Each set lists OIDC `roles` or `scopes` granted that level. Hierarchy is implied:
/// `admin` grants `write` and `read`, and `write` grants `read`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamespaceAccess {
    #[serde(default)]
    pub read: BTreeSet<String>,
    #[serde(default)]
    pub write: BTreeSet<String>,
    #[serde(default)]
    pub admin: BTreeSet<String>,
}

impl NamespaceAccess {
    /// Returns `true` when `caller` matches any role or scope satisfying `required`.
    #[must_use]
    pub fn permits(&self, caller: &CallerIdentity, required: AccessLevel) -> bool {
        let has_admin = caller.matches_any(&self.admin);
        let has_write = has_admin || caller.matches_any(&self.write);
        let has_read = has_write || caller.matches_any(&self.read);
        match required {
            AccessLevel::Read => has_read,
            AccessLevel::Write => has_write,
            AccessLevel::Admin => has_admin,
        }
    }
}

/// Verified caller identity extracted from an OIDC JWT or mTLS client certificate.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallerIdentity {
    pub sub: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    #[serde(default)]
    pub roles: BTreeSet<String>,
    #[serde(default)]
    pub scopes: BTreeSet<String>,
}

impl CallerIdentity {
    /// Returns `true` when any of the caller's roles or scopes is present in `allowed`.
    #[must_use]
    pub fn matches_any(&self, allowed: &BTreeSet<String>) -> bool {
        self.roles.iter().any(|r| allowed.contains(r))
            || self.scopes.iter().any(|s| allowed.contains(s))
    }
}

/// Cluster-wide RBAC authorization policy mapping namespaces to [`NamespaceAccess`] grants.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RbacPolicy {
    #[serde(default)]
    pub mode: AuthMode,
    #[serde(default = "default_cluster_admin_role")]
    pub cluster_admin_role: String,
    #[serde(default)]
    pub namespaces: BTreeMap<String, NamespaceAccess>,
}

impl Default for RbacPolicy {
    fn default() -> Self {
        Self {
            mode: AuthMode::Disabled,
            cluster_admin_role: default_cluster_admin_role(),
            namespaces: BTreeMap::new(),
        }
    }
}

fn default_cluster_admin_role() -> String {
    DEFAULT_CLUSTER_ADMIN_ROLE.to_owned()
}

impl RbacPolicy {
    /// Returns `true` if `caller` holds the configured cluster super-admin role.
    #[must_use]
    pub fn is_cluster_admin(&self, caller: &CallerIdentity) -> bool {
        caller.roles.contains(&self.cluster_admin_role)
    }

    /// Authorizes `caller` for `required` access on `namespace`.
    ///
    /// - Under [`AuthMode::Disabled`], all requests succeed.
    /// - Under [`AuthMode::Mtls`] / [`AuthMode::Oidc`], missing credentials fail with
    ///   [`SecurityError::Unauthenticated`].
    /// - Cluster admins (`Strata.Cluster.Admin`) are always permitted.
    /// - Unconfigured namespaces fail closed (`PermissionDenied`) for non-cluster-admins.
    pub fn authorize(
        &self,
        caller: Option<&CallerIdentity>,
        namespace: &str,
        required: AccessLevel,
    ) -> Result<(), SecurityError> {
        if self.mode == AuthMode::Disabled {
            return Ok(());
        }
        let caller = caller.ok_or_else(|| {
            SecurityError::Unauthenticated("missing caller credentials".to_owned())
        })?;
        if self.is_cluster_admin(caller) {
            return Ok(());
        }
        let Some(access) = self.namespaces.get(namespace) else {
            return Err(SecurityError::PermissionDenied {
                namespace: namespace.to_owned(),
                required,
            });
        };
        if access.permits(caller, required) {
            Ok(())
        } else {
            Err(SecurityError::PermissionDenied {
                namespace: namespace.to_owned(),
                required,
            })
        }
    }

    /// Prevents a non-cluster-admin from submitting an `ApplySchema` update that strips
    /// their own `Admin` permission on `namespace`.
    pub fn check_no_self_lockout(
        &self,
        caller: &CallerIdentity,
        namespace: &str,
        proposed: &NamespaceAccess,
    ) -> Result<(), SecurityError> {
        if self.mode == AuthMode::Disabled || self.is_cluster_admin(caller) {
            return Ok(());
        }
        if !proposed.permits(caller, AccessLevel::Admin) {
            return Err(SecurityError::SelfLockout {
                namespace: namespace.to_owned(),
            });
        }
        Ok(())
    }
}
