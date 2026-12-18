use std::collections::BTreeSet;

use bytes::Bytes;
use strata_node::archive::{
    ArchiveProgress, ArchiveReader, ArchiveStep, ArchivedSegment, CatalogBuilder, CatalogError,
    SegmentBuilder, SegmentHeader, UploadedSegment, catalog_path, load_catalog, publish_catalog,
    segment_path,
};
use strata_node::coord::{OwnerHistoryEntry, PartitionHead, RetentionClass, create_head};
use strata_node::repl::{StleHeader, StleKind, encode_stle};
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{Epoch, LogPosition, ObjectStore, PutMode};

const PARTITION: &str = "0000000000000001";
const GENERATION: u64 = 3;
const NODE: &str = "node-a";
const INCARNATION: u64 = 15;
const CLASS: RetentionClass = RetentionClass::Archive;
const LEAP_DAY: u64 = 951_782_400_000;

fn frame(epoch: Epoch, position: u64, kind: StleKind) -> Bytes {
    encode_stle(
        &StleHeader {
            version: 1,
            kind,
            flags: 0,
            partition_id: 1,
            epoch,
            position: LogPosition(position),
            hlc_us: position,
            prev_epoch: Epoch(0),
        },
        b"",
    )
    .unwrap()
}

async fn uploaded(
    store: &MemoryObjectStore,
    sequence: u64,
    frames: &[(Epoch, Bytes)],
) -> UploadedSegment {
    let header = SegmentHeader {
        node_epoch: INCARNATION,
        sequence,
        created_at_ms: LEAP_DAY,
    };
    let mut writer = SegmentBuilder::new(header).unwrap();
    for (epoch, frame) in frames {
        writer.push(*epoch, frame).unwrap();
    }
    let path = segment_path(GENERATION, CLASS, NODE, INCARNATION, sequence).unwrap();
    let receipt = UploadedSegment {
        header,
        retention_class: CLASS,
        path,
        runs: writer.index().to_vec(),
    };
    store
        .put(&receipt.path, writer.finish(), PutMode::Create)
        .await
        .unwrap();
    receipt
}

async fn create_partition(store: &MemoryObjectStore) {
    let mut head =
        PartitionHead::initial(PARTITION, NODE, BTreeSet::from([NODE.into()]), 1).unwrap();
    head.generation = GENERATION;
    head.owner_node_epoch = INCARNATION;
    head.owner_history.insert(
        1,
        OwnerHistoryEntry::with_node_epoch(Epoch(1), NODE, INCARNATION),
    );
    let head = head.next_activate_at(2, Some(LogPosition(1))).unwrap();
    create_head(store, &head).await.unwrap();
}

async fn archived(reader: &mut ArchiveReader<'_, MemoryObjectStore>) -> ArchivedSegment {
    let ArchiveStep::Segment(segment) = reader.next().await.unwrap() else {
        panic!("expected archived segment");
    };
    segment
}

#[test]
fn catalog_keys_use_utc_calendar_minutes() {
    let path = catalog_path(GENERATION, NODE, INCARNATION, LEAP_DAY + 59_999).unwrap();
    assert_eq!(path.as_str(), "gen-3/catalogs/node-a/15/20000229T0000.json");
    let next = catalog_path(GENERATION, NODE, INCARNATION, LEAP_DAY + 60_000).unwrap();
    assert_eq!(next.as_str(), "gen-3/catalogs/node-a/15/20000229T0001.json");
    assert!(catalog_path(GENERATION, NODE, INCARNATION, u64::MAX).is_err());
}

#[tokio::test]
async fn idle_minute_does_not_publish_an_object() {
    let store = MemoryObjectStore::default();
    let draft = CatalogBuilder::new(GENERATION, NODE, INCARNATION, LEAP_DAY)
        .unwrap()
        .finish(&ArchiveProgress::new(GENERATION))
        .unwrap();
    assert!(
        publish_catalog(&store, GENERATION, &draft)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(store.list(None, None).await.unwrap(), []);
}

#[tokio::test]
async fn catalog_keeps_staged_runs_but_advances_only_the_verified_prefix() {
    let store = MemoryObjectStore::default();
    create_partition(&store).await;
    let receipt = uploaded(
        &store,
        1,
        &[
            (Epoch(1), frame(Epoch(1), 1, StleKind::Barrier)),
            (Epoch(1), frame(Epoch(1), 2, StleKind::Write)),
            (Epoch(2), frame(Epoch(2), 3, StleKind::Barrier)),
        ],
    )
    .await;
    let mut builder = CatalogBuilder::new(GENERATION, NODE, INCARNATION, LEAP_DAY).unwrap();
    builder.record(&receipt).unwrap();
    builder.record(&receipt).unwrap();

    let mut progress = ArchiveProgress::new(GENERATION);
    let mut reader = ArchiveReader::open(&store, PARTITION, CLASS, NODE, INCARNATION)
        .await
        .unwrap();
    progress.observe(&archived(&mut reader).await).unwrap();
    let draft = builder.finish(&progress).unwrap();
    let path = publish_catalog(&store, GENERATION, &draft)
        .await
        .unwrap()
        .unwrap();
    let first_token = store.head(&path).await.unwrap().token;
    assert_eq!(
        publish_catalog(&store, GENERATION, &draft).await.unwrap(),
        Some(path.clone())
    );
    assert_eq!(store.head(&path).await.unwrap().token, first_token);

    let catalog = load_catalog(&store, GENERATION, NODE, INCARNATION, LEAP_DAY + 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&catalog, draft.catalog());
    assert_eq!(catalog.segments.len(), 1);
    assert_eq!(catalog.segments[0].partitions.len(), 2);
    assert_eq!(catalog.segments[0].partitions[1].upload_epoch, Epoch(2));
    assert_eq!(catalog.archived_hwm[PARTITION], LogPosition(2));

    let mut builder = CatalogBuilder::new(GENERATION, NODE, INCARNATION, LEAP_DAY).unwrap();
    builder.record(&receipt).unwrap();
    let conflicting = builder.finish(&ArchiveProgress::new(GENERATION)).unwrap();
    assert!(matches!(
        publish_catalog(&store, GENERATION, &conflicting).await,
        Err(CatalogError::Conflict(occupied)) if occupied == path
    ));
    assert_eq!(store.head(&path).await.unwrap().token, first_token);
}

#[tokio::test]
async fn catalog_load_ignores_unknown_fields_but_create_retry_requires_identical_bytes() {
    let store = MemoryObjectStore::default();
    let receipt = uploaded(
        &store,
        1,
        &[(Epoch(1), frame(Epoch(1), 1, StleKind::Barrier))],
    )
    .await;
    let mut builder = CatalogBuilder::new(GENERATION, NODE, INCARNATION, LEAP_DAY).unwrap();
    builder.record(&receipt).unwrap();
    let draft = builder.finish(&ArchiveProgress::new(GENERATION)).unwrap();
    let mut extended = serde_json::to_value(draft.catalog()).unwrap();
    extended["future_field"] = serde_json::json!(true);
    let path = catalog_path(GENERATION, NODE, INCARNATION, LEAP_DAY).unwrap();
    let token = store
        .put(&path, Bytes::from(extended.to_string()), PutMode::Create)
        .await
        .unwrap()
        .token;

    let loaded = load_catalog(&store, GENERATION, NODE, INCARNATION, LEAP_DAY)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&loaded, draft.catalog());
    assert!(matches!(
        publish_catalog(&store, GENERATION, &draft).await,
        Err(CatalogError::Conflict(occupied)) if occupied == path
    ));
    assert_eq!(store.head(&path).await.unwrap().token, token);
}

#[tokio::test]
async fn verified_progress_stays_at_the_gap_and_can_retry_after_earlier_frames_arrive() {
    let store = MemoryObjectStore::default();
    create_partition(&store).await;
    uploaded(
        &store,
        1,
        &[(Epoch(1), frame(Epoch(1), 3, StleKind::Write))],
    )
    .await;
    uploaded(
        &store,
        2,
        &[
            (Epoch(1), frame(Epoch(1), 1, StleKind::Barrier)),
            (Epoch(1), frame(Epoch(1), 2, StleKind::Write)),
        ],
    )
    .await;
    let mut reader = ArchiveReader::open(&store, PARTITION, CLASS, NODE, INCARNATION)
        .await
        .unwrap();
    let after_gap = archived(&mut reader).await;
    let mut progress = ArchiveProgress::new(GENERATION);
    assert!(matches!(
        progress.observe(&after_gap),
        Err(CatalogError::PositionGap { .. })
    ));
    assert_eq!(progress.watermark(1), LogPosition(0));

    progress.observe(&archived(&mut reader).await).unwrap();
    progress.observe(&after_gap).unwrap();
    assert_eq!(progress.watermark(1), LogPosition(3));
}

#[tokio::test]
async fn interleaved_segments_advance_to_the_gap_and_then_complete_the_prefix() {
    let store = MemoryObjectStore::default();
    create_partition(&store).await;
    uploaded(
        &store,
        1,
        &[
            (Epoch(1), frame(Epoch(1), 1, StleKind::Barrier)),
            (Epoch(2), frame(Epoch(2), 2, StleKind::Barrier)),
            (Epoch(1), frame(Epoch(1), 3, StleKind::Write)),
        ],
    )
    .await;
    uploaded(
        &store,
        2,
        &[(Epoch(1), frame(Epoch(1), 2, StleKind::Write))],
    )
    .await;
    let mut reader = ArchiveReader::open(&store, PARTITION, CLASS, NODE, INCARNATION)
        .await
        .unwrap();
    let interleaved = archived(&mut reader).await;
    let mut progress = ArchiveProgress::new(GENERATION);
    assert!(matches!(
        progress.observe(&interleaved),
        Err(CatalogError::PositionGap {
            partition_id: 1,
            verified: LogPosition(1),
            first: LogPosition(3),
        })
    ));
    assert_eq!(progress.watermark(1), LogPosition(1));

    progress.observe(&archived(&mut reader).await).unwrap();
    assert_eq!(progress.watermark(1), LogPosition(2));
    progress.observe(&interleaved).unwrap();
    assert_eq!(progress.watermark(1), LogPosition(3));
}

#[tokio::test]
async fn rejects_catalog_entries_pointing_at_another_incarnation_or_generation() {
    let store = MemoryObjectStore::default();
    let receipt = uploaded(
        &store,
        1,
        &[(Epoch(1), frame(Epoch(1), 1, StleKind::Barrier))],
    )
    .await;
    let mut wrong = CatalogBuilder::new(GENERATION, NODE, INCARNATION + 1, LEAP_DAY).unwrap();
    assert!(wrong.record(&receipt).is_err());
    let mut wrong = CatalogBuilder::new(GENERATION + 1, NODE, INCARNATION, LEAP_DAY).unwrap();
    assert!(wrong.record(&receipt).is_err());

    let mut builder = CatalogBuilder::new(GENERATION, NODE, INCARNATION, LEAP_DAY).unwrap();
    builder.record(&receipt).unwrap();
    let draft = builder.finish(&ArchiveProgress::new(GENERATION)).unwrap();
    let mut invalid = serde_json::to_value(draft.catalog()).unwrap();
    invalid["segments"][0]["path"] =
        serde_json::json!("gen-4/segments/archive/node-a/15/000000000001.stsg");
    let path = catalog_path(GENERATION, NODE, INCARNATION, LEAP_DAY).unwrap();
    store
        .put(&path, Bytes::from(invalid.to_string()), PutMode::Create)
        .await
        .unwrap();
    assert!(matches!(
        load_catalog(&store, GENERATION, NODE, INCARNATION, LEAP_DAY).await,
        Err(CatalogError::Format(_))
    ));
}
