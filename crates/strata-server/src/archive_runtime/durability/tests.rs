use std::num::NonZeroU64;
use std::sync::Arc;

use futures::poll;
use strata_substrate::{Epoch, LogPoint};
use tonic::Code;

use super::super::{slot::SlotStream, tests::test_context};
use super::*;

#[cfg(any(feature = "s3-compatible", feature = "all-clouds"))]
impl ArchiveDurability {
    pub(crate) fn install_verified_replay_point(&self, point: LogPoint) {
        self.coverage.send_modify(|coverage| {
            coverage.resumed = Some(resume::ResumePlan::from_verified_base(point));
        });
    }
}

const TARGET: DocumentVersion = DocumentVersion {
    epoch: Epoch(1),
    position: LogPosition(2),
};

#[tokio::test(start_paused = true)]
async fn a_stalled_upload_times_out_ten_seconds_after_commit() {
    let ctx = test_context();
    let _reporter = ctx.archive_durability.reporter();
    let wait = ctx.archive_durability.wait(&ctx, TARGET);
    tokio::pin!(wait);
    assert!(poll!(&mut wait).is_pending());
    tokio::time::advance(Duration::from_millis(9_999)).await;
    assert!(poll!(&mut wait).is_pending());
    tokio::time::advance(Duration::from_millis(1)).await;
    let status = wait.await.unwrap_err();
    assert_eq!(status.code(), Code::DeadlineExceeded);
    let detail = strata_proto::decode_error_detail(status.details()).unwrap();
    assert_eq!(detail.info.unwrap().reason, "ARCHIVE_TIMEOUT");
}

#[tokio::test(start_paused = true)]
async fn cancelled_degraded_wait_still_stalls_admission_until_its_entry_lands() {
    use strata_node::archive::ArchiveIncarnation;
    use strata_node::coord::RetentionClass;

    let ctx = test_context();
    let reporter = ctx.archive_durability.reporter();
    let started = Instant::now();
    ctx.archive_durability
        .record_degraded_commit(TARGET.position, Instant::now() + DEGRADED_WAIT_LIMIT);
    let mut wait = Box::pin(
        ctx.archive_durability
            .wait_from(&ctx, TARGET, started, true),
    );
    assert!(poll!(&mut wait).is_pending());
    drop(wait);

    tokio::time::advance(Duration::from_millis(1_999)).await;
    assert!(ctx.archive_durability.accepts_degraded_writes());
    let newer = LogPosition(3);
    ctx.archive_durability
        .record_degraded_commit(newer, Instant::now() + DEGRADED_WAIT_LIMIT);
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(!ctx.archive_durability.accepts_degraded_writes());
    assert!(ctx.archive_durability.accepts_new_writes());

    let stream = Arc::new(SlotStream {
        generation: 1,
        retention_class: RetentionClass::Standard,
        incarnation: ArchiveIncarnation {
            node_id: "node-a".into(),
            node_epoch: 1,
        },
    });
    let first = LogPoint {
        position: LogPosition(1),
        epoch: Epoch(1),
    };
    reporter.land(
        &stream,
        NonZeroU64::MIN,
        LogPoint::default(),
        first.position,
    );
    assert!(!ctx.archive_durability.accepts_degraded_writes());
    reporter.land(&stream, NonZeroU64::new(2).unwrap(), first, TARGET.position);
    assert!(ctx.archive_durability.accepts_degraded_writes());
    tokio::time::advance(Duration::from_millis(1_999)).await;
    assert!(!ctx.archive_durability.accepts_degraded_writes());
    reporter.land(&stream, NonZeroU64::new(2).unwrap(), first, newer);
    assert!(ctx.archive_durability.accepts_degraded_writes());
}

#[tokio::test]
async fn staged_receipts_clear_pending_commits_only_on_successful_attachment() {
    use strata_node::archive::ArchiveIncarnation;
    use strata_node::coord::RetentionClass;

    let ctx = test_context();
    let (reporter, pending) = ctx.archive_durability.stage_reporter();
    ctx.archive_durability
        .record_degraded_commit(TARGET.position, Instant::now());
    let stream = Arc::new(SlotStream {
        generation: 1,
        retention_class: RetentionClass::Standard,
        incarnation: ArchiveIncarnation {
            node_id: ctx.node_id.clone(),
            node_epoch: 1,
        },
    });
    reporter.land(
        &stream,
        NonZeroU64::MIN,
        LogPoint::default(),
        TARGET.position,
    );
    assert!(
        pending
            .publish(|| anyhow::bail!("attachment failed"))
            .is_err()
    );
    assert!(!ctx.archive_durability.accepts_degraded_writes());
    assert!(!ctx.archive_durability.has_slot(TARGET.position));

    pending.publish(|| Ok(())).unwrap();
    assert!(ctx.archive_durability.accepts_degraded_writes());
    assert!(ctx.archive_durability.has_slot(TARGET.position));
}

#[tokio::test]
async fn force_shutdown_interrupts_an_archive_wait() {
    let ctx = test_context();
    let _reporter = ctx.archive_durability.reporter();
    let wait = ctx.archive_durability.wait(&ctx, TARGET);
    tokio::pin!(wait);
    assert!(poll!(&mut wait).is_pending());
    ctx.trigger_force_cancel();
    assert_eq!(wait.await.unwrap_err().code(), Code::Unavailable);
}

#[tokio::test]
async fn archive_admission_is_partition_wide_and_released_on_cancellation() {
    let ctx = Arc::new(test_context());
    let mut permits = Vec::new();
    for _ in 1..MAX_ARCHIVED_REQUESTS {
        permits.push(ctx.archive_durability.admit().unwrap());
    }
    let (admitted, ready) = tokio::sync::oneshot::channel();
    let request = tokio::spawn({
        let ctx = Arc::clone(&ctx);
        async move {
            let _admission = ctx.archive_durability.admit().unwrap();
            admitted.send(()).unwrap();
            ctx.archive_durability.wait(&ctx, TARGET).await
        }
    });
    ready.await.unwrap();
    let status = ctx.archive_durability.admit().unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted);
    let detail = strata_proto::decode_error_detail(status.details()).unwrap();
    assert_eq!(detail.info.unwrap().reason, "BACKPRESSURE");
    assert!(matches!(
        detail.detail,
        Some(strata_proto::v1::error_detail::Detail::RetryAfter(hint))
            if hint.signal() == strata_proto::v1::BackpressureSignal::UploadLag
                && hint.delay_ms > 0
    ));
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    assert!(ctx.archive_durability.admit().is_ok());
}

#[tokio::test]
async fn dropped_reporter_wakes_an_uncovered_commit() {
    let ctx = test_context();
    let reporter = ctx.archive_durability.reporter();
    let wait = ctx.archive_durability.wait(&ctx, TARGET);
    tokio::pin!(wait);
    assert!(poll!(&mut wait).is_pending());
    drop(reporter);
    assert_eq!(wait.await.unwrap_err().code(), Code::Unavailable);
}
