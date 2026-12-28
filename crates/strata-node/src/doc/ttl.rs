//! Per-document TTL modes, expiration arithmetic, and delete reason codes (`specs/formats.md`
//! §3.1 & §4.1, `specs/proto.md` §2.4, `T1`).

use super::record::CommittedMutation;

/// Stored TTL inheritance mode recorded per document in v2 log records and SST v2 tables.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum TtlMode {
    /// Inherits the keyspace's `default_ttl_s` at write time (`0` when unset).
    #[default]
    Default = 0,
    /// Explicitly disables expiration for this document regardless of keyspace default.
    Never = 1,
    /// Explicitly overrides TTL with a per-document duration (`ttl_s >= 1`).
    Duration = 2,
}

impl TtlMode {
    /// Decodes a wire byte into [`TtlMode`].
    pub const fn from_byte(byte: u8) -> Result<Self, u8> {
        match byte {
            0 => Ok(Self::Default),
            1 => Ok(Self::Never),
            2 => Ok(Self::Duration),
            other => Err(other),
        }
    }
}

/// Logical reason a committed document deletion tombstone was emitted (`specs/formats.md` §3.1).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum DeleteReason {
    /// Explicit client `Delete` or `Batch` deletion.
    #[default]
    Write = 1,
    /// Background TTL expiry sweeper tombstone carrying full before-image (`I8`/`I14`/`T1`).
    Expired = 2,
    /// Reserved eviction reason (`3`).
    Evicted = 3,
}

impl DeleteReason {
    /// Decodes a wire byte into [`DeleteReason`].
    pub const fn from_byte(byte: u8) -> Result<Self, u8> {
        match byte {
            1 => Ok(Self::Write),
            2 => Ok(Self::Expired),
            3 => Ok(Self::Evicted),
            other => Err(other),
        }
    }
}

/// Per-write TTL option supplied on `Put` or `Patch` (`specs/proto.md` §2.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WriteExpiry {
    /// Explicitly clears any per-document override and uses the keyspace's `default_ttl_s`.
    Default,
    /// Disables expiration for this document regardless of keyspace `default_ttl_s`.
    NeverExpire,
    /// Overrides expiration with a whole-second duration (`>= 1` second).
    TtlSeconds(u32),
}

/// Resolved per-document TTL state persisted in v2 log records and SST v2 rows.
///
/// `expires_at_us == 0` means the document never expires.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct DocumentExpiry {
    pub ttl_mode: TtlMode,
    pub ttl_s: u32,
    pub expires_at_us: u64,
}

impl DocumentExpiry {
    /// No expiration, explicitly overriding any keyspace default.
    pub const NEVER: Self = Self {
        ttl_mode: TtlMode::Never,
        ttl_s: 0,
        expires_at_us: 0,
    };

    pub(crate) fn stamp_put_expiry(
        mutation: &mut CommittedMutation,
        req_expiry: Option<WriteExpiry>,
        default_ttl_s: Option<u32>,
        updated_at_micros: i64,
    ) {
        let hlc_us = u64::try_from(updated_at_micros).unwrap_or(0);
        if let CommittedMutation::Put { expiry, .. } = mutation {
            *expiry = DocumentExpiry::resolve_put(req_expiry, default_ttl_s, hlc_us);
        }
    }

    pub(crate) fn stamp_patch_expiry(
        mutation: &mut CommittedMutation,
        req_expiry: Option<WriteExpiry>,
        default_ttl_s: Option<u32>,
        updated_at_micros: i64,
    ) {
        let hlc_us = u64::try_from(updated_at_micros).unwrap_or(0);
        if let CommittedMutation::Patch {
            previous, expiry, ..
        } = mutation
        {
            *expiry =
                DocumentExpiry::resolve_patch(req_expiry, previous.expiry, default_ttl_s, hlc_us);
        }
    }

    /// Fixed encoded wire length of `(ttl_mode: u8, ttl_s: u32, expires_at_us: u64)`.
    pub const WIRE_BYTES: usize = 1 + 4 + 8;

    /// Returns whether this document has expired at effective timestamp `now_us` (`>= expires_at_us`).
    #[must_use]
    pub const fn is_expired(self, now_us: u64) -> bool {
        self.expires_at_us != 0 && now_us >= self.expires_at_us
    }

    /// Returns `Some(expires_at_micros)` when the document has an expiration timestamp,
    /// or `None` when it never expires (`expires_at_us == 0`).
    #[must_use]
    pub const fn expires_at_micros(self) -> Option<i64> {
        if self.expires_at_us == 0 {
            return None;
        }
        if self.expires_at_us > i64::MAX as u64 {
            Some(i64::MAX)
        } else {
            Some(self.expires_at_us.cast_signed())
        }
    }

    /// Validates internal invariants between `ttl_mode`, `ttl_s`, and `expires_at_us`.
    pub const fn validate(self) -> Result<(), &'static str> {
        match self.ttl_mode {
            TtlMode::Never => {
                if self.ttl_s != 0 || self.expires_at_us != 0 {
                    return Err("never-expire document must have zero ttl_s and expires_at_us");
                }
            }
            TtlMode::Duration => {
                if self.ttl_s == 0 || self.expires_at_us == 0 {
                    return Err("duration TTL mode requires nonzero ttl_s and expires_at_us");
                }
            }
            TtlMode::Default => {
                if (self.ttl_s == 0) != (self.expires_at_us == 0) {
                    return Err(
                        "default TTL mode must set both ttl_s and expires_at_us or neither",
                    );
                }
            }
        }
        Ok(())
    }

    /// Resolves effective document expiry for a `Put` committed at `commit_hlc_us`.
    #[must_use]
    pub const fn resolve_put(
        expiry: Option<WriteExpiry>,
        default_ttl_s: Option<u32>,
        commit_hlc_us: u64,
    ) -> Self {
        match expiry {
            None | Some(WriteExpiry::Default) => match default_ttl_s {
                Some(secs) if secs > 0 => Self {
                    ttl_mode: TtlMode::Default,
                    ttl_s: secs,
                    expires_at_us: compute_expires_at(commit_hlc_us, secs),
                },
                _ => Self {
                    ttl_mode: TtlMode::Default,
                    ttl_s: 0,
                    expires_at_us: 0,
                },
            },
            Some(WriteExpiry::NeverExpire) => Self::NEVER,
            Some(WriteExpiry::TtlSeconds(secs)) => {
                if secs == 0 {
                    Self {
                        ttl_mode: TtlMode::Default,
                        ttl_s: 0,
                        expires_at_us: 0,
                    }
                } else {
                    Self {
                        ttl_mode: TtlMode::Duration,
                        ttl_s: secs,
                        expires_at_us: compute_expires_at(commit_hlc_us, secs),
                    }
                }
            }
        }
    }

    /// Resolves effective document expiry for a `Patch` committed at `commit_hlc_us`.
    ///
    /// When `expiry` is `None`, preserves the existing document's TTL mode and duration,
    /// restarting the TTL clock from `commit_hlc_us` whenever a duration is active (`specs/proto.md` §2.4).
    #[must_use]
    pub const fn resolve_patch(
        expiry: Option<WriteExpiry>,
        existing: Self,
        default_ttl_s: Option<u32>,
        commit_hlc_us: u64,
    ) -> Self {
        match expiry {
            None => match existing.ttl_mode {
                TtlMode::Never => Self::NEVER,
                TtlMode::Duration | TtlMode::Default => {
                    if existing.ttl_s > 0 {
                        Self {
                            ttl_mode: existing.ttl_mode,
                            ttl_s: existing.ttl_s,
                            expires_at_us: compute_expires_at(commit_hlc_us, existing.ttl_s),
                        }
                    } else {
                        Self {
                            ttl_mode: existing.ttl_mode,
                            ttl_s: 0,
                            expires_at_us: existing.expires_at_us,
                        }
                    }
                }
            },
            Some(explicit) => Self::resolve_put(Some(explicit), default_ttl_s, commit_hlc_us),
        }
    }
}

/// Computes `commit_hlc_us + ttl_s * 1_000_000` with saturation, guaranteeing a nonzero timestamp.
#[must_use]
pub const fn compute_expires_at(commit_hlc_us: u64, ttl_s: u32) -> u64 {
    let delta = (ttl_s as u64).saturating_mul(1_000_000);
    let expires = commit_hlc_us.saturating_add(delta);
    if expires == 0 { 1 } else { expires }
}

/// Combines two optional/zero-sentinel minimum expiry timestamps (`0` = none).
#[must_use]
pub const fn combine_min_expires_at(current: u64, candidate: u64) -> u64 {
    if candidate == 0 {
        current
    } else if current == 0 || candidate < current {
        candidate
    } else {
        current
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_put_and_patch_follow_proto_ttl_contract() {
        let base = 10_000_000_u64;
        let put_default = DocumentExpiry::resolve_put(None, Some(60), base);
        assert_eq!(put_default.ttl_mode, TtlMode::Default);
        assert_eq!(put_default.ttl_s, 60);
        assert_eq!(put_default.expires_at_us, base + 60_000_000);
        assert!(!put_default.is_expired(base + 59_999_999));
        assert!(put_default.is_expired(base + 60_000_000));

        // Patch with unset expiry preserves duration and restarts clock from new HLC.
        let patched =
            DocumentExpiry::resolve_patch(None, put_default, Some(300), base + 20_000_000);
        assert_eq!(patched.ttl_mode, TtlMode::Default);
        assert_eq!(patched.ttl_s, 60);
        assert_eq!(patched.expires_at_us, base + 80_000_000);

        // Explicit never_expire disables expiration even with a keyspace default.
        let never = DocumentExpiry::resolve_put(Some(WriteExpiry::NeverExpire), Some(60), base);
        assert_eq!(never, DocumentExpiry::NEVER);
        assert!(!never.is_expired(u64::MAX));

        // Patch preserves never_expire across updates.
        let patched_never = DocumentExpiry::resolve_patch(None, never, Some(60), base + 50_000_000);
        assert_eq!(patched_never, DocumentExpiry::NEVER);

        // Explicit override on Patch switches to Duration mode.
        let override_patch = DocumentExpiry::resolve_patch(
            Some(WriteExpiry::TtlSeconds(15)),
            never,
            Some(60),
            base + 50_000_000,
        );
        assert_eq!(override_patch.ttl_mode, TtlMode::Duration);
        assert_eq!(override_patch.ttl_s, 15);
        assert_eq!(override_patch.expires_at_us, base + 65_000_000);
    }

    #[test]
    fn expiry_validation_rejects_inconsistent_combinations() {
        assert!(DocumentExpiry::default().validate().is_ok());
        assert!(DocumentExpiry::NEVER.validate().is_ok());
        assert!(
            DocumentExpiry {
                ttl_mode: TtlMode::Never,
                ttl_s: 10,
                expires_at_us: 0,
            }
            .validate()
            .is_err()
        );
        assert!(
            DocumentExpiry {
                ttl_mode: TtlMode::Duration,
                ttl_s: 0,
                expires_at_us: 10,
            }
            .validate()
            .is_err()
        );
        assert!(
            DocumentExpiry {
                ttl_mode: TtlMode::Default,
                ttl_s: 10,
                expires_at_us: 0,
            }
            .validate()
            .is_err()
        );
    }
}
