//! Internal retry state, target descriptors, and redirect backoff helpers for [`super::StrataClient`].

use std::time::Duration;

use crate::routing::{MAX_IMMEDIATE_REDIRECTS, compute_backoff};
use crate::types::{KeyspaceRef, ReadMode};

#[derive(Default)]
pub(crate) enum PendingToken {
    #[default]
    Fetch,
    Refreshed(Option<String>),
}

impl PendingToken {
    pub(crate) const fn is_refreshed(&self) -> bool {
        matches!(self, Self::Refreshed(_))
    }
}

#[derive(Default)]
pub(super) struct RetryState {
    pub(super) attempts: u32,
    pub(super) immediate_redirects: u32,
    pub(super) auth_refreshed: bool,
    pub(super) ambiguous_write: bool,
    pub(super) pending_token: PendingToken,
    pub(super) target_endpoint: String,
    pub(super) last_error: String,
}

pub(super) struct RetryTarget<'a> {
    pub(super) ks: &'a KeyspaceRef,
    pub(super) key_hint: Option<&'a [u8]>,
    pub(super) partition_hint: Option<&'a str>,
    pub(super) read_mode: Option<ReadMode>,
    pub(super) is_write: bool,
    pub(super) idempotent: bool,
}

pub(super) async fn delay_or_redirect(
    attempts: u32,
    immediate_redirects: &mut u32,
    remaining: Duration,
) {
    if *immediate_redirects < MAX_IMMEDIATE_REDIRECTS {
        *immediate_redirects += 1;
    } else {
        let delay = compute_backoff(attempts, None).min(remaining);
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
    }
}
