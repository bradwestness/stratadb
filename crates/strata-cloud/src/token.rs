//! Unambiguous encoding and validation for cloud [`VersionToken`] values.

use object_store::UpdateVersion;
use strata_substrate::{StoreError, VersionToken};

/// Provider-specific component required in `UpdateVersion` for `PutMode::Update`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TokenRequirement {
    /// Any non-empty `e_tag` or `version` (used for arbitrary `from_inner` adapters).
    Any,
    /// Requires `e_tag` (S3, S3-compatible, Azure Blob).
    #[allow(dead_code)]
    ETag,
    /// Requires `version` / generation (Google Cloud Storage).
    #[allow(dead_code)]
    Version,
}

impl TokenRequirement {
    pub(super) fn for_wrapped_store(store: &dyn object_store::ObjectStore) -> Self {
        // Arrow's erased ObjectStore has no downcast or provider identifier.
        // Its GoogleCloudStorage implementation displays as GoogleCloudStorage(bucket).
        let name = store.to_string();
        if name.starts_with("GoogleCloudStorage(") && name.ends_with(')') {
            Self::Version
        } else {
            Self::Any
        }
    }

    pub(super) fn validate(self, tag: &str, version: &str) -> Result<(), StoreError> {
        let message = match self {
            Self::Any if tag.is_empty() && version.is_empty() => {
                "version token is empty (missing both e_tag and version)"
            }
            Self::ETag if tag.is_empty() => {
                "version token missing required e_tag for conditional update"
            }
            Self::Version if version.is_empty() => {
                "version token missing required generation/version for conditional update"
            }
            // GCS reserves generation-match zero for writes that require an absent object.
            Self::Version if !is_gcs_generation(version) => {
                "GCS generation must be a positive decimal 64-bit integer"
            }
            _ => return Ok(()),
        };
        Err(StoreError::Invalid(message.to_owned()))
    }
}

fn is_gcs_generation(version: &str) -> bool {
    version.bytes().all(|byte| byte.is_ascii_digit())
        && version.parse::<i64>().is_ok_and(|value| value > 0)
}

/// Encodes `(e_tag, version)` using a length-prefixed framing (`{e_tag_bytes}:{e_tag}:{version}`)
/// so arbitrary RFC 7232 `ETag` values (including `|` or `:`) round-trip unambiguously.
pub(crate) fn encode_token(e_tag: Option<String>, version: Option<String>) -> VersionToken {
    let tag = e_tag.unwrap_or_default();
    let ver = version.unwrap_or_default();
    VersionToken::new(format!("{}:{tag}:{ver}", tag.len()))
}

/// Decodes and validates a [`VersionToken`] before dispatching a conditional `Update`.
pub(crate) fn decode_token(
    token: &VersionToken,
    req: TokenRequirement,
) -> Result<UpdateVersion, StoreError> {
    let raw = token.as_str();
    let (len_str, rest) = raw
        .split_once(':')
        .ok_or_else(|| StoreError::Invalid("malformed version token".to_owned()))?;
    if len_str.is_empty() || !len_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err(StoreError::Invalid(
            "malformed version token length".to_owned(),
        ));
    }
    let tag_len: usize = len_str
        .parse()
        .map_err(|_| StoreError::Invalid("malformed version token length".to_owned()))?;
    if !rest.is_char_boundary(tag_len) || rest.as_bytes().get(tag_len) != Some(&b':') {
        return Err(StoreError::Invalid(
            "malformed version token framing".to_owned(),
        ));
    }
    let tag = &rest[..tag_len];
    let ver = &rest[tag_len + 1..];
    req.validate(tag, ver)?;
    Ok(UpdateVersion {
        e_tag: (!tag.is_empty()).then(|| tag.to_owned()),
        version: (!ver.is_empty()).then(|| ver.to_owned()),
    })
}

#[cfg(test)]
mod tests {
    use strata_substrate::{StoreError, VersionToken};

    use super::{TokenRequirement, decode_token, encode_token};

    #[test]
    fn round_trips_etags_containing_pipes_colons_quotes_and_utf8() {
        let cases = [
            (Some("\"abc|def\"".to_owned()), None),
            (Some("\"a:b|c:é\"".to_owned()), Some("gen|1:2".to_owned())),
            (None, Some("0".to_owned())),
            (None, Some("1700000000000000".to_owned())),
        ];
        for (e_tag, version) in cases {
            let tok = encode_token(e_tag.clone(), version.clone());
            let decoded = decode_token(&tok, TokenRequirement::Any).expect("decode valid token");
            assert_eq!(decoded.e_tag, e_tag);
            assert_eq!(decoded.version, version);
        }
    }

    #[test]
    fn rejects_empty_malformed_and_provider_incomplete_tokens() {
        let bad_tokens = [
            VersionToken::new(""),
            VersionToken::new("bogus"),
            VersionToken::new("0::"),
            VersionToken::new("+1:a:"),
            VersionToken::new("99:short:"),
            VersionToken::new("2:abc"),
            VersionToken::new("1:é:"),
            encode_token(None, None),
        ];
        for tok in bad_tokens {
            assert!(
                matches!(
                    decode_token(&tok, TokenRequirement::Any),
                    Err(StoreError::Invalid(_))
                ),
                "expected StoreError::Invalid for {tok:?}"
            );
        }

        let etag_only = encode_token(Some("\"e1\"".to_owned()), None);
        assert!(decode_token(&etag_only, TokenRequirement::ETag).is_ok());
        assert!(matches!(
            decode_token(&etag_only, TokenRequirement::Version),
            Err(StoreError::Invalid(_))
        ));

        let ver_only = encode_token(None, Some("42".to_owned()));
        assert!(decode_token(&ver_only, TokenRequirement::Version).is_ok());
        assert!(matches!(
            decode_token(&ver_only, TokenRequirement::ETag),
            Err(StoreError::Invalid(_))
        ));
    }
}
