//! In-flight immutable creates and the evidence retained until they are joined.

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use strata_substrate::Env;
use tokio::task::JoinSet;

use super::{ReceiptSender, UploadError, UploadedSegment};
use crate::archive::upload_store::{create_segment, matching_object, retry_delay};

pub(super) struct Landed {
    pub(super) segment: Arc<UploadedSegment>,
    pub(super) receipts: Vec<ReceiptSender>,
}

struct PendingUpload {
    upload: Landed,
    bytes: Bytes,
}

#[derive(Default)]
pub(super) struct UploadTasks {
    running: JoinSet<(u64, Result<(), UploadError>)>,
    pending: BTreeMap<u64, PendingUpload>,
}

impl UploadTasks {
    pub(super) fn len(&self) -> usize {
        self.running.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.running.is_empty()
    }

    pub(super) fn start(&mut self, env: Arc<impl Env>, upload: Landed, bytes: Bytes) {
        let sequence = upload.segment.header.sequence;
        let segment = Arc::clone(&upload.segment);
        let body = bytes.clone();
        self.pending
            .insert(sequence, PendingUpload { upload, bytes });
        self.running
            .spawn(async move { (sequence, create_segment(&*env, &segment.path, &body).await) });
    }

    pub(super) fn abort_all(&mut self) {
        self.running.abort_all();
    }

    pub(super) async fn join_next(&mut self) -> Option<Result<Landed, UploadError>> {
        let result = self.running.join_next().await?;
        Some(
            result
                .map_err(UploadError::from)
                .and_then(|(sequence, result)| {
                    let pending = self.pending.remove(&sequence);
                    result?;
                    pending
                        .map(|pending| pending.upload)
                        .ok_or(UploadError::Stopped)
                }),
        )
    }

    /// Checks the next canceled create until it lands or the caller's deadline expires.
    /// A fence or other nonmatching bytes fail closed.
    pub(super) async fn reconcile(
        &mut self,
        env: &impl Env,
        last_published: u64,
    ) -> Result<Option<Landed>, UploadError> {
        let Some(sequence) = last_published.checked_add(1) else {
            return Ok(None);
        };
        let Some(pending) = self.pending.get(&sequence) else {
            return Ok(None);
        };
        while !matching_object(env, &pending.upload.segment.path, &pending.bytes).await? {
            retry_delay(env.clock()).await?;
        }
        Ok(self.pending.remove(&sequence).map(|pending| pending.upload))
    }
}
