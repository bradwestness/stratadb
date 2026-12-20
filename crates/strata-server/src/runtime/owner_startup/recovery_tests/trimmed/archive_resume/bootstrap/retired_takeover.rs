//! Exercises protected takeover after a superseded startup uploader has retired.

use strata_node::archive::{ArchiveFenceCursor, ArchiveIncarnation, FenceRetention, FenceStep};

use crate::protected_takeover;

use super::*;

pub(super) async fn catalog_reclaimed_prefix(fixture: &Fixture) {
    let store = fixture.env.primary_store();
    let (head, _) = load_head(store, PARTITION).await.unwrap();
    let boot = head.owner_history[&fixture.cut.epoch.0].node_epoch;
    catalog_stream(store, &head, boot).await;
    for boot in [boot, head.owner_node_epoch] {
        let mut cursor = ArchiveFenceCursor::new(
            PARTITION,
            head.generation,
            head.retention_class,
            ArchiveIncarnation {
                node_id: OWNER.into(),
                node_epoch: boot,
            },
            Epoch(head.epoch.0 + 1),
            0,
            &FenceRetention::Protected(store),
        )
        .unwrap();
        assert!(matches!(
            cursor.next().await.unwrap(),
            FenceStep::Occupied { sequence: 1 }
        ));
        assert!(matches!(
            cursor.next().await.unwrap(),
            FenceStep::Sealed { .. }
        ));
    }
}

pub(super) async fn seed_slot(startup: &StartupArchive) {
    let ctx = &startup.ctx;
    let boot = ctx.env.local_node_epoch(OWNER).unwrap();
    let config = UploaderConfig {
        generation: startup.head.generation,
        retention_class: startup.head.retention_class,
        node_id: OWNER.into(),
        node_epoch: boot.get(),
        flush_tick: Duration::from_millis(100),
        max_in_flight: 1,
    };
    // Model a segment that landed under this boot before startup was superseded.
    let (handle, uploader) =
        SegmentUploader::new_for_partition(Arc::clone(&ctx.env), config, ArchivePartition::P0)
            .unwrap();
    let base = startup.anchor.base.point;
    let entry = &ctx
        .env
        .log_device()
        .unwrap()
        .read(LogPosition(base.position.0 + 1), 1)
        .await
        .unwrap()[0];
    let header = journal_frame_header(entry, 0, base.epoch).unwrap();
    handle
        .try_queue(
            startup.head.epoch,
            encode_stle(&header, &entry.payload).unwrap(),
        )
        .unwrap();
    drop(handle);
    uploader.run().await.unwrap();
}

pub(super) async fn assert_takeover(ctx: &Arc<ServerContext>) {
    let store = ctx.env.primary_store();
    let (peer, _) = load_head(store, PARTITION).await.unwrap();
    let replica = ctx.replica.as_ref().unwrap();
    let base = replica.replay_base().await;
    assert!(
        replica
            .verified_reclaimed_checkpoint(ctx.env.log_device().unwrap(), &peer, base)
            .await
            .unwrap()
            .is_some()
    );
    let uploader = tokio::time::timeout(
        Duration::from_secs(10),
        protected_takeover::run_until_owner(ctx, policy(&peer), None),
    )
    .await
    .expect("the retired startup uploader must not block protected recovery")
    .unwrap()
    .unwrap();
    let (head, _) = load_head(store, PARTITION).await.unwrap();
    assert_eq!(head.owner, OWNER);
    assert_eq!(head.epoch, Epoch(peer.epoch.0 + 1));
    assert!(head.activated);
    assert!(ctx.owner_store().await.is_some());
    let mut reader = ArchiveReader::open(
        store,
        PARTITION,
        head.retention_class,
        OWNER,
        head.owner_node_epoch,
    )
    .await
    .unwrap();
    let ArchiveStep::Segment(old) = reader.next().await.unwrap() else {
        panic!("expected the slot from superseded startup");
    };
    assert_eq!(old.header.sequence, 1);
    assert!(old.runs().is_empty());
    let ArchiveStep::Segment(new) = reader.next().await.unwrap() else {
        panic!("expected the replacement uploader to append a slot");
    };
    assert_eq!(new.header.sequence, 2);
    assert_eq!(new.runs()[0].index().upload_epoch, head.epoch);
    assert_eq!(
        new.runs()[0].index().first_pos,
        LogPosition(base.position.0 + 1)
    );
    ctx.trigger_shutdown();
    uploader.join(ctx).await.unwrap();
}
