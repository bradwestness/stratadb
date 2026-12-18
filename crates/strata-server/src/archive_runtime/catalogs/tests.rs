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
use strata_node::coord::{OwnerHistoryEntry, PartitionHead, RetentionClass, create_head};
use strata_node::repl::{StleHeader, StleKind, encode_stle};
use strata_substrate::{LogPosition, ObjectPath, PutMode, memory::ManualClock};
use tokio::sync::oneshot;

use super::*;
use crate::archive_runtime::ArchiveCursor;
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
    let activated = head.next_activate_at(2, Some(LogPosition(1))).unwrap();
    create_head(store, &activated).await.unwrap();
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
    let header = SegmentHeader {
        sequence,
        node_epoch: config.node_epoch,
        created_at_ms: FIRST_MINUTE,
    };
    let mut segment = SegmentBuilder::new(header).unwrap();
    segment.push(Epoch(1), &frame(sequence)).unwrap();
    let path = ObjectPath::parse(format!(
        "gen-1/segments/p0/standard/_4e6f64652d41/9/{sequence:012}.stsg"
    ))
    .unwrap();
    env.primary_store()
        .put(&path, segment.finish(), PutMode::Create)
        .await
        .unwrap();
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
async fn shutdown_catalog_includes_landed_tail_with_unconsumed_cursor_receipt() {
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

        let mut cursor = ArchiveCursor {
            landed: LogPosition(1),
            ..ArchiveCursor::default()
        };
        let tail = handle.try_queue(Epoch(1), frame(2)).unwrap();
        cursor.pending.push_back((LogPosition(2), tail));
        // A second receipt from the same segment confirms it landed while the cursor was paused.
        let witness = handle.try_queue(Epoch(1), frame(3)).unwrap();
        assert_eq!(
            flush_receipt(env.clock(), config.flush_tick, worker.as_mut(), witness).await,
            2
        );
        assert_eq!(cursor.landed, LogPosition(1));
        drop(cursor);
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
