use std::collections::BTreeSet;
use std::future::{pending, poll_fn};
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;

use bytes::Bytes;
use strata_node::archive::{
    ArchivePartition, SegmentBuilder, SegmentHeader, SegmentUploader, UploadError, UploadReceipt,
    load_catalog,
};
use strata_node::coord::{
    ArchiveFenceRef, HeadCasOutcome, OwnerHistoryEntry, PartitionHead, RetentionClass,
    cas_update_head, create_head,
};
use strata_node::doc::{CommittedMutation, DocLogRecord, DocRecordKind};
use strata_node::repl::{
    LogRecord, STLE_FLAG_STAGED_A5, STLE_VERSION_JOURNAL, StleHeader, StleKind, encode_stle,
};
use strata_substrate::{LogPosition, ObjectPath, PutMode, VersionToken, memory::ManualClock};
use tokio::sync::oneshot;

use super::*;
use crate::archive_runtime::tests::ArchiveEnv;

const FIRST_MINUTE: u64 = 60_000;
const NEXT_MINUTE: u64 = FIRST_MINUTE + MINUTE_MS;

fn config() -> UploaderConfig {
    UploaderConfig {
        generation: 1,
        retention_class: RetentionClass::Standard,
        node_id: "Node-A".into(),
        node_epoch: 9,
        flush_tick: Duration::from_millis(100),
        max_in_flight: 1,
    }
}

async fn activated_store(store: &impl ObjectStore, config: &UploaderConfig) {
    create_head(store, &activated_head(config)).await.unwrap();
}

fn activated_head(config: &UploaderConfig) -> PartitionHead {
    let mut head = PartitionHead::initial(
        "p0",
        &config.node_id,
        BTreeSet::from([config.node_id.clone()]),
        1,
    )
    .unwrap();
    head.owner_node_epoch = config.node_epoch;
    head.owner_history.insert(
        1,
        OwnerHistoryEntry::with_node_epoch(Epoch(1), &config.node_id, config.node_epoch),
    );
    head.next_activate_at(2, Some(LogPosition(1))).unwrap()
}

fn frame(position: u64) -> Bytes {
    let kind = if position == 1 {
        StleKind::Barrier
    } else {
        StleKind::Write
    };
    encode_stle(
        &StleHeader {
            version: 1,
            kind,
            flags: 0,
            partition_id: 0,
            epoch: Epoch(1),
            position: LogPosition(position),
            hlc_us: 0,
            prev_epoch: Epoch(0),
        },
        b"",
    )
    .unwrap()
}

async fn land(
    env: &ArchiveEnv<impl ObjectStore + 'static>,
    config: &UploaderConfig,
    sequence: u64,
) {
    land_frames(env, config, sequence, &[frame(sequence)]).await;
}

async fn land_frames(
    env: &ArchiveEnv<impl ObjectStore + 'static>,
    config: &UploaderConfig,
    sequence: u64,
    frames: &[Bytes],
) {
    let header = SegmentHeader {
        sequence,
        node_epoch: config.node_epoch,
        created_at_ms: FIRST_MINUTE,
    };
    let mut segment = SegmentBuilder::new(header).unwrap();
    for frame in frames {
        segment.push(Epoch(1), frame).unwrap();
    }
    let path = ObjectPath::parse(format!(
        "gen-1/segments/p0/standard/_4e6f64652d41/9/{sequence:012}.stsg"
    ))
    .unwrap();
    env.primary_store()
        .put(&path, segment.finish(), PutMode::Create)
        .await
        .unwrap();
}

fn staged_frame(position: u64) -> Bytes {
    let payload = LogRecord::Data {
        payload: DocLogRecord {
            kind: DocRecordKind::Delete,
            updated_at_micros: 0,
            request_fingerprint: 0,
            idempotency_key: None,
            mutations: vec![CommittedMutation::NoopDelete {
                key: Bytes::from_static(b"document"),
            }],
        }
        .encode()
        .unwrap(),
    }
    .encode()
    .unwrap();
    encode_stle(
        &StleHeader {
            version: STLE_VERSION_JOURNAL,
            kind: StleKind::Write,
            flags: STLE_FLAG_STAGED_A5,
            partition_id: 0,
            epoch: Epoch(1),
            position: LogPosition(position),
            hlc_us: 0,
            prev_epoch: Epoch(1),
        },
        &payload,
    )
    .unwrap()
}

fn set_watermark(head: &mut PartitionHead, position: u64) {
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(position));
}

fn a5_head(config: &UploaderConfig) -> PartitionHead {
    let mut head = activated_head(config);
    head.degraded = true;
    set_watermark(&mut head, 1);
    head
}

async fn publish_head(
    store: &impl ObjectStore,
    token: &VersionToken,
    head: &PartitionHead,
) -> VersionToken {
    match cas_update_head(store, token, head).await.unwrap() {
        HeadCasOutcome::Committed { token, .. } => token,
        outcome @ HeadCasOutcome::Conflict { .. } => panic!("head update failed: {outcome:?}"),
    }
}

#[tokio::test]
async fn catalog_retries_landed_slot_after_same_epoch_a5_publication() {
    let env = ArchiveEnv::default();
    let config = config();
    let store = env.primary_store();
    let mut head = a5_head(&config);
    let token = create_head(store, &head).await.unwrap();
    land(&env, &config, 1).await;
    land_frames(&env, &config, 2, &[staged_frame(2)]).await;
    env.clock().set_wall(FIRST_MINUTE * 1000);

    let (tx, rx) = watch::channel(LandedPrefix {
        sequence: 2,
        upload_epoch: Epoch(1),
    });
    let mut publisher = Publisher::new(&config);
    let mut follow = std::pin::pin!(publisher.follow(store, env.clock(), "p0", rx, pending()));
    poll_pending(follow.as_mut()).await;
    env.clock().set_wall(NEXT_MINUTE * 1000);
    env.clock().advance(WALL_CHECK);
    poll_pending(follow.as_mut()).await;
    assert_catalog_slot(store, &config, FIRST_MINUTE, 1, 1).await;

    set_watermark(&mut head, 2);
    head.revision += 1;
    head.write_nonce += 1;
    publish_head(store, &token, &head).await;
    env.clock().advance(RETRY_DELAY);
    poll_pending(follow.as_mut()).await;
    drop(tx);
    tokio::time::timeout(Duration::from_secs(2), follow)
        .await
        .unwrap()
        .unwrap();
    assert_catalog_slot(store, &config, NEXT_MINUTE, 2, 2).await;
}

#[tokio::test]
async fn retired_upload_epoch_releases_only_published_spans_of_pending_slot() {
    let env = ArchiveEnv::default();
    let config = config();
    let store = env.primary_store();
    let mut head = a5_head(&config);
    let token = create_head(store, &head).await.unwrap();
    land_frames(
        &env,
        &config,
        1,
        &[frame(1), staged_frame(2), staged_frame(3)],
    )
    .await;
    let mut source = SegmentSource {
        config: &config,
        partition: "p0",
        store,
        reader: None,
    };
    assert!(source.next(Epoch(1)).await.unwrap().is_none());

    set_watermark(&mut head, 2);
    head.revision += 1;
    head.write_nonce += 1;
    let token = publish_head(store, &token, &head).await;
    assert!(source.next(Epoch(1)).await.unwrap().is_none());

    let successor = head
        .next_takeover(
            "Node-B",
            head.write_nonce + 1,
            Some(ArchiveFenceRef {
                survivor_node: config.node_id.clone(),
                next_seq: 3,
            }),
        )
        .unwrap();
    publish_head(store, &token, &successor).await;
    let segment = source.next(Epoch(1)).await.unwrap().unwrap();
    assert_eq!(segment.header.sequence, 1);
    assert_eq!(segment.runs().len(), 1);
    assert_eq!(segment.runs()[0].index().first_pos, LogPosition(1));
    assert_eq!(segment.runs()[0].index().last_pos, LogPosition(2));
}

async fn assert_catalog_slot(
    store: &impl ObjectStore,
    config: &UploaderConfig,
    minute: u64,
    sequence: u64,
    high_watermark: u64,
) {
    let catalog = load_catalog(store, 1, &config.node_id, config.node_epoch, minute)
        .await
        .unwrap()
        .expect("catalog for minute");
    assert_eq!(catalog.archived_hwm["p0"], LogPosition(high_watermark));
    assert_eq!(catalog.segments.len(), 1);
    assert_eq!(catalog.segments[0].seq, sequence);
}

async fn flush_receipt(
    clock: &ManualClock,
    tick: Duration,
    mut worker: Pin<&mut impl Future<Output = Result<(), UploadError>>>,
    receipt: UploadReceipt,
) -> u64 {
    // Poll the worker to start the batch timer before advancing the manual clock.
    poll_pending(worker.as_mut()).await;
    clock.advance(tick);
    tokio::select! {
        result = &mut worker => panic!("uploader stopped before receipt: {result:?}"),
        result = receipt.wait() => result.unwrap().header.sequence,
    }
}

async fn poll_pending(mut future: Pin<&mut impl Future>) {
    poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
}

#[tokio::test]
async fn shutdown_catalog_includes_landed_tail_with_unconsumed_receipt() {
    tokio::time::timeout(Duration::from_secs(2), async {
        let env = Arc::new(ArchiveEnv::default());
        let config = config();
        activated_store(env.primary_store(), &config).await;
        env.clock().set_wall(FIRST_MINUTE * 1000);
        let (handle, uploader) = SegmentUploader::new_for_partition(
            Arc::clone(&env),
            config.clone(),
            ArchivePartition::P0,
        )
        .unwrap();
        let landed = uploader.subscribe_landed();
        let (stop, stopped) = oneshot::channel();
        let mut worker = std::pin::pin!(uploader.run_until(async { stopped.await.unwrap() }));

        let first = handle.try_queue(Epoch(1), frame(1)).unwrap();
        assert_eq!(
            flush_receipt(env.clock(), config.flush_tick, worker.as_mut(), first).await,
            1
        );

        let tail = handle.try_queue(Epoch(1), frame(2)).unwrap();
        // A second receipt from the same segment confirms it landed before the tail receipt was consumed.
        let witness = handle.try_queue(Epoch(1), frame(3)).unwrap();
        assert_eq!(
            flush_receipt(env.clock(), config.flush_tick, worker.as_mut(), witness).await,
            2
        );
        drop(tail);
        drop(handle);
        stop.send(()).unwrap();
        worker.await.unwrap();

        Publisher::new(&config)
            .follow(env.primary_store(), env.clock(), "p0", landed, pending())
            .await
            .unwrap();
        let catalog = load_catalog(
            env.primary_store(),
            1,
            &config.node_id,
            config.node_epoch,
            FIRST_MINUTE,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(catalog.archived_hwm["p0"], LogPosition(3));
        assert_eq!(
            catalog
                .segments
                .iter()
                .map(|segment| segment.seq)
                .collect::<Vec<_>>(),
            [1, 2]
        );
    })
    .await
    .expect("shutdown publishes the uploader's final landed prefix");
}

#[tokio::test]
async fn follows_coalesced_receipts_and_flushes_a_verified_textual_catalog() {
    let env = ArchiveEnv::default();
    let config = config();
    activated_store(env.primary_store(), &config).await;
    land(&env, &config, 1).await;
    land(&env, &config, 2).await;
    env.clock().set_wall(FIRST_MINUTE * 1000);

    let (tx, rx) = watch::channel(LandedPrefix {
        sequence: 2,
        upload_epoch: Epoch(1),
    });
    drop(tx);
    tokio::time::timeout(
        Duration::from_secs(2),
        Publisher::new(&config).follow(env.primary_store(), env.clock(), "p0", rx, pending()),
    )
    .await
    .unwrap()
    .unwrap();
    let catalog = load_catalog(
        env.primary_store(),
        1,
        &config.node_id,
        config.node_epoch,
        FIRST_MINUTE,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(catalog.archived_hwm["p0"], LogPosition(2));
    assert_eq!(
        catalog
            .segments
            .iter()
            .map(|segment| segment.seq)
            .collect::<Vec<_>>(),
        [1, 2]
    );
    assert_eq!(catalog.segments[0].partitions[0].partition_id, "p0");
}

#[tokio::test]
async fn rollover_freezes_the_previous_watermark_and_clock_regression_keeps_the_new_minute() {
    let env = ArchiveEnv::default();
    let config = config();
    activated_store(env.primary_store(), &config).await;
    land(&env, &config, 1).await;
    land(&env, &config, 2).await;
    let mut source = SegmentSource {
        config: &config,
        partition: "p0",
        store: env.primary_store(),
        reader: None,
    };
    let mut publisher = Publisher::new(&config);
    publisher
        .capture(FIRST_MINUTE, &source.next(Epoch(1)).await.unwrap().unwrap())
        .unwrap();
    publisher.roll_minute(NEXT_MINUTE).unwrap();
    publisher
        .capture(FIRST_MINUTE, &source.next(Epoch(1)).await.unwrap().unwrap())
        .unwrap();
    let (_start_shutdown, read_deadline) = watch::channel(None);
    publisher
        .flush(
            env.primary_store(),
            env.clock(),
            &Shutdown { read_deadline },
        )
        .await
        .unwrap();

    for (at, sequence) in [(FIRST_MINUTE, 1), (NEXT_MINUTE, 2)] {
        let catalog = load_catalog(
            env.primary_store(),
            1,
            &config.node_id,
            config.node_epoch,
            at,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(catalog.created_at_ms, at);
        assert_eq!(catalog.segments.len(), 1);
        assert_eq!(catalog.segments[0].seq, sequence);
        assert_eq!(catalog.archived_hwm["p0"], LogPosition(sequence));
    }
}

#[tokio::test]
async fn idle_publisher_emits_nothing_on_shutdown() {
    let env = ArchiveEnv::default();
    let (tx, rx) = watch::channel(LandedPrefix::default());
    drop(tx);
    Publisher::new(&config())
        .follow(env.primary_store(), env.clock(), "p0", rx, pending())
        .await
        .unwrap();
    assert_eq!(env.primary_store().list(None, None).await.unwrap(), []);
}

mod failures;
#[cfg(target_os = "linux")]
mod filesystem;
