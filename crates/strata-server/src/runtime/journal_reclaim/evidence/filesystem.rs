//! Rechecks recorded versions under the same filesystem reservation.

use std::future::ready;
use std::time::Duration;

use futures::{StreamExt, TryStreamExt, stream};
use strata_host::filesystem::FilesystemWriteReservation;
use strata_substrate::{ObjectPath, StoreError, VersionToken};

use super::CutEvidence;

const BATCH_SIZE: usize = 16;
const CONCURRENT_BATCHES: usize = 8;
const BATCH_TIMEOUT: Duration = Duration::from_secs(2);

type Versions = Vec<(ObjectPath, Option<VersionToken>)>;

impl CutEvidence {
    pub(in crate::runtime::journal_reclaim) async fn verify_filesystem(
        self,
        reservation: &FilesystemWriteReservation,
    ) -> Result<(), StoreError> {
        self.verify_filesystem_batches(|batch| reservation.verify_versions(batch))
            .await
    }

    async fn verify_filesystem_batches<F>(
        self,
        mut verify: impl FnMut(Versions) -> F,
    ) -> Result<(), StoreError>
    where
        F: Future<Output = Result<(), StoreError>>,
    {
        let mut versions = self.0.into_iter().peekable();
        // Bound the time spent on any batch, including waiting for a readback
        // worker. The number of waves depends on how many objects backed the cut.
        stream::iter(std::iter::from_fn(|| {
            versions.peek()?;
            Some(versions.by_ref().take(BATCH_SIZE).collect())
        }))
        .map(|batch| {
            let check = verify(batch);
            async move {
                tokio::time::timeout(BATCH_TIMEOUT, check)
                    .await
                    .map_err(|_| {
                        StoreError::Unavailable(
                            "filesystem journal cut evidence batch timed out".into(),
                        )
                    })?
            }
        })
        .buffer_unordered(CONCURRENT_BATCHES)
        .try_for_each(|()| ready(Ok(())))
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::journal_reclaim::authority::{
        FILESYSTEM_CUT_AUTHORITY_TIMEOUT, LOCAL_AUTHORITY_TIMEOUT, authority_error,
        with_filesystem_deadline,
    };
    use tokio::time::{Instant, sleep};

    #[tokio::test(start_paused = true)]
    async fn filesystem_evidence_can_span_multiple_waves_beyond_the_authority_timeout() {
        let evidence = CutEvidence(
            (0..BATCH_SIZE * CONCURRENT_BATCHES * 2)
                .map(|i| (ObjectPath::parse(format!("segments/p0/{i}")).unwrap(), None))
                .collect(),
        );
        let start = Instant::now();
        with_filesystem_deadline(start + FILESYSTEM_CUT_AUTHORITY_TIMEOUT, async {
            evidence
                .verify_filesystem_batches(|_| async {
                    sleep(Duration::from_millis(1100)).await;
                    Ok(())
                })
                .await
                .map_err(authority_error)
        })
        .await
        .unwrap();
        assert!(start.elapsed() > LOCAL_AUTHORITY_TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn filesystem_evidence_batches_share_the_publication_deadline() {
        let evidence = CutEvidence(
            (0..BATCH_SIZE * CONCURRENT_BATCHES * 6)
                .map(|i| (ObjectPath::parse(format!("segments/p0/{i}")).unwrap(), None))
                .collect(),
        );
        let start = Instant::now();
        let result = with_filesystem_deadline(start + FILESYSTEM_CUT_AUTHORITY_TIMEOUT, async {
            evidence
                .verify_filesystem_batches(|_| async {
                    sleep(Duration::from_millis(1100)).await;
                    Ok(())
                })
                .await
                .map_err(authority_error)
        })
        .await;
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("authority check timed out")
        );
        assert_eq!(start.elapsed(), FILESYSTEM_CUT_AUTHORITY_TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn filesystem_evidence_times_out_a_stalled_batch() {
        let evidence =
            CutEvidence([(ObjectPath::parse("segments/p0/stalled").unwrap(), None)].into());
        let start = Instant::now();
        let result = evidence
            .verify_filesystem_batches(|_| std::future::pending())
            .await;
        assert!(result.unwrap_err().to_string().contains("timed out"));
        assert_eq!(start.elapsed(), BATCH_TIMEOUT);
    }
}
