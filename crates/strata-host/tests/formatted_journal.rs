//! Integration tests for [`FormattedJournal`] covering `LD1`–`LD4`, restart durability,
//! group-commit `fdatasync` coalescing, torn-tail recovery, mid-log corruption detection,
//! and segment rotation/compaction.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use bytes::Bytes;
use futures::stream::{FuturesOrdered, TryStreamExt};
use strata_host::{FormattedJournal, JournalConfig, JournalDurability};
use strata_substrate::testkit::run_log_device_suite;
use strata_substrate::{
    DurabilityClass, Epoch, LogDevice, LogEntry, LogError, LogPoint, LogPosition, ReplicaMeta,
};
use tempfile::TempDir;

fn make_entry(pos: u64, epoch: u64, payload: impl Into<Bytes>) -> LogEntry {
    LogEntry {
        position: LogPosition(pos),
        epoch: Epoch(epoch),
        payload: payload.into(),
    }
}

fn sorted_segment_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .expect("read dir")
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| {
            let is_seg = p
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("seg-"));
            let is_log = p
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("log"));
            is_seg && is_log
        })
        .collect();
    files.sort();
    files
}

#[tokio::test]
async fn formatted_journal_passes_ld1_to_ld4_conformance_suite() {
    let local_dir = TempDir::new().expect("tempdir");
    let local = FormattedJournal::open_local(local_dir.path()).expect("open local journal");
    assert_eq!(local.durability(), DurabilityClass::Node);
    run_log_device_suite(&local)
        .await
        .expect("local-file FormattedJournal must satisfy LD1-LD4");

    let volume_dir = TempDir::new().expect("tempdir");
    let volume = FormattedJournal::open_volume(volume_dir.path()).expect("open volume journal");
    assert_eq!(volume.durability(), DurabilityClass::Volume);
    run_log_device_suite(&volume)
        .await
        .expect("volume-file FormattedJournal must satisfy LD1-LD4");
}

#[tokio::test]
async fn persists_entries_truncation_trim_meta_and_reset_across_reopens() {
    let dir = TempDir::new().expect("tempdir");

    {
        let journal = FormattedJournal::open_local(dir.path()).expect("open");
        journal
            .append(
                None,
                &[
                    make_entry(1, 1, "one"),
                    make_entry(2, 1, "two"),
                    make_entry(3, 1, "three"),
                ],
            )
            .await
            .expect("append");
        journal
            .append(Some(LogPosition(1)), &[make_entry(2, 2, "two-e2")])
            .await
            .expect("truncating append");
        journal
            .save_meta(&ReplicaMeta {
                promised_epoch: Epoch(12),
                ..ReplicaMeta::default()
            })
            .await
            .expect("save meta");
        journal.trim_before(LogPosition(2)).await.expect("trim");
    }

    // Reopen and verify every mutation survived.
    {
        let journal = FormattedJournal::open_local(dir.path()).expect("reopen 1");
        assert_eq!(
            journal.load_meta().await.expect("meta"),
            Some(ReplicaMeta {
                promised_epoch: Epoch(12),
                ..ReplicaMeta::default()
            })
        );
        assert_eq!(
            journal.read(LogPosition(1), 10).await.expect("read"),
            vec![make_entry(2, 2, "two-e2")]
        );
        // Append next position after reopen.
        journal
            .append(None, &[make_entry(3, 2, "three-e2")])
            .await
            .expect("append after reopen");
        // Reset preserves meta and updates base.
        journal
            .reset(LogPoint {
                position: LogPosition(50),
                epoch: Epoch(12),
            })
            .await
            .expect("reset");
        journal
            .append(None, &[make_entry(51, 12, "fifty-one")])
            .await
            .expect("append after reset");
    }

    // Reopen after reset.
    {
        let journal = FormattedJournal::open_local(dir.path()).expect("reopen 2");
        assert_eq!(
            journal.load_meta().await.expect("meta"),
            Some(ReplicaMeta {
                promised_epoch: Epoch(12),
                ..ReplicaMeta::default()
            })
        );
        assert_eq!(
            journal.read(LogPosition(1), 10).await.expect("read"),
            vec![make_entry(51, 12, "fifty-one")]
        );
        assert_eq!(sorted_segment_files(dir.path()).len(), 1);
    }
}

#[tokio::test]
async fn group_commit_coalesces_concurrent_writes_into_single_fdatasync() {
    let dir = TempDir::new().expect("tempdir");
    let cfg = JournalConfig {
        durability: JournalDurability::LocalNode,
        group_commit_delay: Duration::from_millis(250),
        max_batch_ops: 8,
        ..JournalConfig::default()
    };
    let journal = FormattedJournal::open(dir.path(), cfg).expect("open");

    // Enqueue 8 ordered appends concurrently; batch hits max_batch_ops immediately without sleeping 250ms.
    let mut futs = FuturesOrdered::new();
    for pos in 1..=8_u64 {
        let entry = make_entry(pos, 1, format!("batched-{pos}"));
        let j = &journal;
        futs.push_back(async move { j.append(None, &[entry]).await });
    }
    let _: Vec<()> = futs.try_collect().await.expect("all 8 appends succeed");

    let metrics = journal.metrics();
    assert_eq!(metrics.commits, 8);
    assert_eq!(metrics.batched_ops, 8);
    assert!(
        metrics.fsyncs < 8,
        "expected group-commit coalescing (fsyncs={} should be < 8)",
        metrics.fsyncs
    );

    drop(journal);

    let reopened = FormattedJournal::open_local(dir.path()).expect("reopen");
    let all = reopened.read(LogPosition(1), 20).await.expect("read");
    assert_eq!(all.len(), 8);
    assert_eq!(all[0].position, LogPosition(1));
    assert_eq!(all[7].position, LogPosition(8));
}

#[tokio::test]
async fn invalid_op_inside_coalesced_batch_does_not_poison_sibling_writes() {
    let dir = TempDir::new().expect("tempdir");
    let cfg = JournalConfig {
        group_commit_delay: Duration::from_millis(250),
        max_batch_ops: 3,
        ..JournalConfig::default()
    };
    let journal = FormattedJournal::open(dir.path(), cfg).expect("open");

    let e1 = make_entry(1, 1, "valid-1");
    let bad = make_entry(99, 1, "out-of-order");
    let e2 = make_entry(2, 1, "valid-2");
    let s1 = [e1.clone()];
    let s_bad = [bad];
    let s2 = [e2.clone()];

    let (r1, r_bad, r2) = tokio::join!(
        journal.append(None, &s1),
        journal.append(None, &s_bad),
        journal.append(None, &s2),
    );
    assert!(r1.is_ok());
    assert!(matches!(
        r_bad,
        Err(LogError::OutOfOrder {
            expected: 2,
            actual: 99
        })
    ));
    assert!(r2.is_ok());

    drop(journal);
    let reopened = FormattedJournal::open_local(dir.path()).expect("reopen");
    assert_eq!(
        reopened.read(LogPosition(1), 10).await.expect("read"),
        vec![e1, e2]
    );
}

#[tokio::test]
async fn recovers_cleanly_from_truncated_and_corrupted_torn_tails() {
    let dir = TempDir::new().expect("tempdir");
    let e1 = make_entry(1, 1, "synced-1");
    let e2 = make_entry(2, 1, "synced-2");
    let e3 = make_entry(3, 1, "unsynced-tail-victim");

    // Case 1: Truncated final frame body at EOF.
    {
        let journal = FormattedJournal::open_local(dir.path()).expect("open");
        journal
            .append(None, std::slice::from_ref(&e1))
            .await
            .expect("append 1");
        journal
            .append(None, std::slice::from_ref(&e2))
            .await
            .expect("append 2");
        journal
            .append(None, std::slice::from_ref(&e3))
            .await
            .expect("append 3");
    }
    let seg_path = sorted_segment_files(dir.path()).pop().expect("segment");
    let orig_len = fs::metadata(&seg_path).expect("meta").len();
    // Lop off 7 bytes from the end of frame 3 (simulated torn write).
    let file = OpenOptions::new()
        .write(true)
        .open(&seg_path)
        .expect("open seg");
    file.set_len(orig_len - 7).expect("truncate");
    drop(file);

    {
        let recovered = FormattedJournal::open_local(dir.path()).expect("recover truncated tail");
        assert!(recovered.recovery_stats().torn_tail_bytes_truncated > 0);
        assert_eq!(
            recovered.read(LogPosition(1), 10).await.expect("read"),
            vec![e1.clone(), e2.clone()]
        );
        // Journal must remain writable after truncating the torn tail.
        recovered
            .append(None, &[make_entry(3, 2, "recovered-3")])
            .await
            .expect("append after recovery");
    }

    // Case 2: Trailing zero-filled preallocation / random garbage bytes after valid frames.
    {
        let mut file = OpenOptions::new()
            .append(true)
            .open(&seg_path)
            .expect("open seg");
        file.write_all(&[0_u8; 31]).expect("write zeros");
        file.write_all(b"partial-garbage").expect("write garbage");
        file.sync_data().expect("sync");
    }
    {
        let recovered = FormattedJournal::open_local(dir.path()).expect("recover trailing garbage");
        assert_eq!(recovered.recovery_stats().torn_tail_bytes_truncated, 46);
        assert_eq!(
            recovered.read(LogPosition(1), 10).await.expect("read"),
            vec![e1.clone(), e2.clone(), make_entry(3, 2, "recovered-3")]
        );
    }

    // Case 3: Corrupted final frame body CRC at EOF (single frame at tail).
    {
        let journal = FormattedJournal::open_local(dir.path()).expect("open");
        journal
            .append(None, &[make_entry(4, 2, "final-frame-to-corrupt")])
            .await
            .expect("append 4");
    }
    let mut raw = fs::read(&seg_path).expect("read seg");
    let last_idx = raw.len() - 6;
    raw[last_idx] ^= 0xAA;
    fs::write(&seg_path, &raw).expect("corrupt last frame");

    let recovered = FormattedJournal::open_local(dir.path()).expect("recover corrupt tail frame");
    assert!(recovered.recovery_stats().torn_tail_bytes_truncated > 0);
    assert_eq!(
        recovered.read(LogPosition(1), 10).await.expect("read"),
        vec![e1, e2, make_entry(3, 2, "recovered-3")]
    );
}

#[tokio::test]
async fn detects_mid_log_and_header_corruption_as_corrupt_error() {
    // Subcase A: Bit-rot inside an earlier frame body when valid frames follow it.
    let dir_a = TempDir::new().expect("tempdir");
    {
        let journal = FormattedJournal::open_local(dir_a.path()).expect("open");
        journal
            .append(None, &[make_entry(1, 1, "frame-one-payload")])
            .await
            .expect("append 1");
        journal
            .append(None, &[make_entry(2, 1, "frame-two-payload")])
            .await
            .expect("append 2");
    }
    let seg_a = sorted_segment_files(dir_a.path()).pop().expect("seg");
    let mut raw_a = fs::read(&seg_a).expect("read");
    // Corrupt inside frame 1's payload (header is 68 bytes + 16-byte frame header = offset 84+).
    let pos_in_frame_1 = raw_a
        .windows(b"frame-one-payload".len())
        .position(|w| w == b"frame-one-payload")
        .expect("find frame 1 payload");
    raw_a[pos_in_frame_1] ^= 0xFF;
    fs::write(&seg_a, &raw_a).expect("write corrupt mid-log");

    let err = FormattedJournal::open_local(dir_a.path()).expect_err("must detect mid-log corrupt");
    assert!(matches!(err, LogError::Corrupt(_)), "got {err:?}");

    // Subcase B: Bit-rot inside an earlier frame header when valid frames follow it.
    let dir_hdr = TempDir::new().expect("tempdir");
    {
        let journal = FormattedJournal::open_local(dir_hdr.path()).expect("open");
        journal
            .append(None, &[make_entry(1, 1, "first-frame")])
            .await
            .expect("append 1");
        journal
            .append(None, &[make_entry(2, 1, "second-frame")])
            .await
            .expect("append 2");
    }
    let seg_hdr = sorted_segment_files(dir_hdr.path()).pop().expect("seg");
    let mut raw_hdr = fs::read(&seg_hdr).expect("read");
    let first_frame_pos = raw_hdr
        .windows(4)
        .position(|w| w == b"STFR")
        .expect("find frame 1 magic");
    raw_hdr[first_frame_pos] ^= 0xFF;
    fs::write(&seg_hdr, &raw_hdr).expect("write corrupt frame 1 header");
    let err_hdr =
        FormattedJournal::open_local(dir_hdr.path()).expect_err("must detect mid-log header error");
    assert!(matches!(err_hdr, LogError::Corrupt(_)), "got {err_hdr:?}");

    // Subcase C: Bit-rot in segment header.
    let dir_b = TempDir::new().expect("tempdir");
    {
        let journal = FormattedJournal::open_local(dir_b.path()).expect("open");
        journal
            .append(None, &[make_entry(1, 1, "ok")])
            .await
            .expect("append");
    }
    let seg_b = sorted_segment_files(dir_b.path()).pop().expect("seg");
    let mut raw_b = fs::read(&seg_b).expect("read");
    raw_b[15] ^= 0x01;
    fs::write(&seg_b, &raw_b).expect("write corrupt header");

    let err_b = FormattedJournal::open_local(dir_b.path()).expect_err("must detect corrupt header");
    assert!(matches!(err_b, LogError::Corrupt(_)), "got {err_b:?}");
}

#[tokio::test]
async fn detects_missing_intermediate_segment_and_handles_coalesced_reset_batch() {
    let dir = TempDir::new().expect("tempdir");
    let cfg = JournalConfig {
        max_segment_bytes: 160,
        ..JournalConfig::default()
    };
    {
        let journal = FormattedJournal::open(dir.path(), cfg).expect("open");
        for pos in 1..=10_u64 {
            journal
                .append(None, &[make_entry(pos, 1, vec![b'z'; 64])])
                .await
                .expect("append");
        }
    }
    let segments = sorted_segment_files(dir.path());
    assert!(segments.len() >= 3, "need at least 3 segments");
    fs::remove_file(&segments[1]).expect("remove middle segment");
    let err = FormattedJournal::open(dir.path(), cfg).expect_err("must detect segment gap");
    assert!(matches!(err, LogError::Corrupt(_)), "got {err:?}");

    // Coalesced batch containing SaveMeta + Reset + Append commits atomically via snapshot.
    let dir_reset = TempDir::new().expect("tempdir");
    let reset_cfg = JournalConfig {
        group_commit_delay: Duration::from_millis(250),
        max_batch_ops: 3,
        ..JournalConfig::default()
    };
    {
        let journal = FormattedJournal::open(dir_reset.path(), reset_cfg).expect("open");
        let meta = ReplicaMeta {
            promised_epoch: Epoch(42),
            ..ReplicaMeta::default()
        };
        let post_entry = [make_entry(101, 42, "post-reset-entry")];
        let (r1, r2, r3) = tokio::join!(
            journal.save_meta(&meta),
            journal.reset(LogPoint {
                position: LogPosition(100),
                epoch: Epoch(42),
            }),
            journal.append(None, &post_entry),
        );
        assert!(r1.is_ok());
        assert!(r2.is_ok());
        assert!(r3.is_ok());
    }
    let reopened = FormattedJournal::open_local(dir_reset.path()).expect("reopen");
    assert_eq!(
        reopened.load_meta().await.expect("meta"),
        Some(ReplicaMeta {
            promised_epoch: Epoch(42),
            ..ReplicaMeta::default()
        })
    );
    assert_eq!(
        reopened.read(LogPosition(1), 10).await.expect("read"),
        vec![make_entry(101, 42, "post-reset-entry")]
    );
}

#[tokio::test]
async fn rotates_segments_and_compacts_disk_space_on_trim_before() {
    let dir = TempDir::new().expect("tempdir");
    let cfg = JournalConfig {
        max_segment_bytes: 256,
        compact_threshold_bytes: 256,
        ..JournalConfig::default()
    };

    {
        let journal = FormattedJournal::open(dir.path(), cfg).expect("open");
        for pos in 1..=12_u64 {
            journal
                .append(None, &[make_entry(pos, 1, vec![b'x'; 80])])
                .await
                .expect("append");
        }
        assert!(
            sorted_segment_files(dir.path()).len() > 1,
            "expected multiple segments after exceeding max_segment_bytes"
        );
        assert!(journal.metrics().rotations >= 1);

        // Trim entries 1..10, triggering snapshot compaction and reclaiming older segments.
        journal
            .trim_before(LogPosition(11))
            .await
            .expect("trim_before");
        assert_eq!(sorted_segment_files(dir.path()).len(), 1);
        assert!(journal.metrics().compactions >= 1);
    }

    // Reopen and verify post-compaction state and writability.
    let reopened = FormattedJournal::open(dir.path(), cfg).expect("reopen compacted");
    let live = reopened.read(LogPosition(1), 20).await.expect("read");
    assert_eq!(live.len(), 2);
    assert_eq!(live[0].position, LogPosition(11));
    assert_eq!(live[1].position, LogPosition(12));

    reopened
        .append(None, &[make_entry(13, 2, "after-compaction")])
        .await
        .expect("append 13");
    assert_eq!(
        reopened
            .read(LogPosition(13), 5)
            .await
            .expect("read 13")
            .len(),
        1
    );
}

#[tokio::test]
async fn detects_corrupt_sealed_segment_and_cleans_stale_tmp_files() {
    let dir = TempDir::new().expect("tempdir");
    let cfg = JournalConfig {
        max_segment_bytes: 180,
        ..JournalConfig::default()
    };
    {
        let journal = FormattedJournal::open(dir.path(), cfg).expect("open");
        for pos in 1..=6_u64 {
            journal
                .append(None, &[make_entry(pos, 1, vec![b'a'; 64])])
                .await
                .expect("append");
        }
    }

    // Drop a stale .tmp file into the directory; reopening must clean it up.
    let stale_tmp = dir.path().join("seg-00000000000000000099.log.tmp");
    fs::write(&stale_tmp, b"incomplete-snapshot").expect("write tmp");
    {
        let reopened = FormattedJournal::open(dir.path(), cfg).expect("reopen with stale tmp");
        assert!(!stale_tmp.exists());
        assert!(reopened.recovery_stats().obsolete_files_removed >= 1);
    }

    // Corrupt a sealed (non-latest) segment; reopening must fail with LogError::Corrupt.
    let segments = sorted_segment_files(dir.path());
    assert!(segments.len() >= 2, "need at least 2 segments");
    let mut sealed = fs::read(&segments[0]).expect("read sealed");
    let last = sealed.len() - 2;
    sealed[last] ^= 0x55;
    fs::write(&segments[0], &sealed).expect("corrupt sealed segment");

    let err = FormattedJournal::open(dir.path(), cfg).expect_err("must reject corrupt sealed seg");
    assert!(matches!(err, LogError::Corrupt(_)), "got {err:?}");
}

#[tokio::test]
async fn corrupted_snapshot_payload_is_rejected_not_truncated_and_post_snapshot_torn_tail_recovers()
{
    let dir = TempDir::new().expect("tempdir");
    let cfg = JournalConfig {
        max_segment_bytes: 256,
        compact_threshold_bytes: 256,
        ..JournalConfig::default()
    };
    {
        let journal = FormattedJournal::open(dir.path(), cfg).expect("open");
        for pos in 1..=10_u64 {
            journal
                .append(
                    None,
                    &[make_entry(pos, 1, format!("snap-entry-{pos:02}-pad"))],
                )
                .await
                .expect("append");
        }
        journal
            .trim_before(LogPosition(5))
            .await
            .expect("trim triggers snapshot compaction");
        assert_eq!(sorted_segment_files(dir.path()).len(), 1);
    }

    let snap_path = sorted_segment_files(dir.path())
        .pop()
        .expect("snapshot seg");
    let intact = fs::read(&snap_path).expect("read intact snapshot");

    // Subcase A: Flip a byte inside the snapshot frame body -> must return Corrupt, NOT truncate.
    let mut corrupt_body = intact.clone();
    let victim = corrupt_body.len() - 8;
    corrupt_body[victim] ^= 0xFF;
    fs::write(&snap_path, &corrupt_body).expect("write corrupt snapshot body");
    let err = FormattedJournal::open(dir.path(), cfg).expect_err("must reject corrupt snapshot");
    assert!(matches!(err, LogError::Corrupt(_)), "got {err:?}");
    assert_eq!(
        fs::metadata(&snap_path).expect("meta").len(),
        intact.len() as u64,
        "corrupt snapshot must never be truncated"
    );

    // Subcase B: Truncate inside snapshot_bytes -> must return Corrupt.
    fs::write(&snap_path, &intact[..intact.len() - 5]).expect("write truncated snapshot");
    let err = FormattedJournal::open(dir.path(), cfg).expect_err("must reject truncated snapshot");
    assert!(matches!(err, LogError::Corrupt(_)), "got {err:?}");

    // Subcase C: Restore intact snapshot, append a post-snapshot frame (without rotating),
    // tear that trailing frame -> recovery must cleanly truncate only the post-snapshot
    // torn tail and preserve entries 5..=10.
    fs::write(&snap_path, &intact).expect("restore intact snapshot");
    {
        let journal = FormattedJournal::open_local(dir.path()).expect("reopen intact snapshot");
        journal
            .append(None, &[make_entry(11, 2, "post-snapshot-victim")])
            .await
            .expect("append 11");
    }
    assert_eq!(sorted_segment_files(dir.path()).len(), 1);
    let with_extra = fs::read(&snap_path).expect("read with extra");
    assert!(with_extra.len() > intact.len());
    fs::write(&snap_path, &with_extra[..with_extra.len() - 4]).expect("tear post-snapshot frame");

    let recovered = FormattedJournal::open_local(dir.path()).expect("recover post-snapshot tail");
    assert!(recovered.recovery_stats().torn_tail_bytes_truncated > 0);
    let live = recovered.read(LogPosition(1), 20).await.expect("read");
    assert_eq!(live.len(), 6);
    assert_eq!(live[0].position, LogPosition(5));
    assert_eq!(live[5].position, LogPosition(10));
}

#[tokio::test]
async fn coalesced_duplicate_append_error_is_linearizable_with_committed_visibility() {
    let dir = TempDir::new().expect("tempdir");
    let cfg = JournalConfig {
        group_commit_delay: Duration::from_millis(250),
        max_batch_ops: 2,
        ..JournalConfig::default()
    };
    let journal = FormattedJournal::open(dir.path(), cfg).expect("open");

    let e1 = [make_entry(1, 1, "first-commit")];
    let dup = [make_entry(1, 1, "duplicate-pos-1")];

    let (r1, (r_dup, visible_after_err)) = tokio::join!(journal.append(None, &e1), async {
        let err = journal.append(None, &dup).await;
        let visible = journal.read(LogPosition(1), 10).await.expect("read");
        (err, visible)
    });
    assert!(r1.is_ok(), "got {r1:?}");
    assert!(
        matches!(
            r_dup,
            Err(LogError::OutOfOrder {
                expected: 2,
                actual: 1
            })
        ),
        "got {r_dup:?}"
    );
    // Because dependent errors are only delivered AFTER fdatasync and shared_state update,
    // an immediate read upon receiving OutOfOrder(expected=2) MUST already observe entry 1.
    assert_eq!(visible_after_err, e1);
}

#[tokio::test]
async fn crc_verified_oversized_tail_frame_is_rejected_without_truncation() {
    let dir = TempDir::new().expect("tempdir");
    let big_entry = make_entry(1, 1, vec![b'b'; 2048]);
    {
        let journal = FormattedJournal::open_local(dir.path()).expect("open");
        journal
            .append(None, std::slice::from_ref(&big_entry))
            .await
            .expect("append 2 KiB entry");
    }

    let seg_path = sorted_segment_files(dir.path()).pop().expect("seg");
    let orig_len = fs::metadata(&seg_path).expect("meta").len();

    let tighter_cfg = JournalConfig {
        max_frame_bytes: 512,
        ..JournalConfig::default()
    };
    let err = FormattedJournal::open(dir.path(), tighter_cfg)
        .expect_err("must reject CRC-verified frame exceeding max_frame_bytes");
    assert!(matches!(err, LogError::Corrupt(_)), "got {err:?}");
    assert_eq!(
        fs::metadata(&seg_path).expect("meta after err").len(),
        orig_len,
        "oversized CRC-verified frame must not be truncated"
    );

    // Reopening with default max_frame_bytes recovers the entry completely intact.
    let reopened = FormattedJournal::open_local(dir.path()).expect("reopen default");
    assert_eq!(
        reopened.read(LogPosition(1), 10).await.expect("read"),
        vec![big_entry]
    );
}

#[tokio::test]
async fn snapshot_compaction_chunks_live_entries_exceeding_max_frame_bytes() {
    let dir = TempDir::new().expect("tempdir");
    let cfg = JournalConfig {
        max_frame_bytes: 512,
        max_batch_bytes: 256,
        max_segment_bytes: 256,
        compact_threshold_bytes: 256,
        ..JournalConfig::default()
    };
    {
        let journal = FormattedJournal::open(dir.path(), cfg).expect("open");
        for pos in 1..=12_u64 {
            journal
                .append(None, &[make_entry(pos, 1, vec![b'm'; 100])])
                .await
                .expect("append");
        }
        assert!(sorted_segment_files(dir.path()).len() > 1);
        // Live entries 3..=12 total ~1200 bytes > max_frame_bytes (512).
        journal
            .trim_before(LogPosition(3))
            .await
            .expect("trim triggers multi-frame snapshot compaction");
        assert!(journal.metrics().compactions >= 1);
        assert_eq!(sorted_segment_files(dir.path()).len(), 1);
    }

    let reopened = FormattedJournal::open(dir.path(), cfg).expect("reopen multi-frame snapshot");
    let live = reopened.read(LogPosition(1), 20).await.expect("read");
    assert_eq!(live.len(), 10);
    assert_eq!(live[0].position, LogPosition(3));
    assert_eq!(live[9].position, LogPosition(12));
}

#[tokio::test]
async fn concurrent_open_is_rejected_by_exclusive_directory_lock() {
    let dir = TempDir::new().expect("tempdir");
    let first = FormattedJournal::open_local(dir.path()).expect("first open");
    let err = FormattedJournal::open_local(dir.path())
        .expect_err("second concurrent open must fail lock");
    assert!(matches!(err, LogError::Io(_)), "got {err:?}");
    assert!(
        err.to_string().contains("locked"),
        "expected lock error, got {err}"
    );
    drop(first);

    let reopened = FormattedJournal::open_local(dir.path()).expect("open after drop");
    reopened
        .append(None, &[make_entry(1, 1, "after-unlock")])
        .await
        .expect("writable after unlock");
}

#[tokio::test]
async fn failed_open_preserves_pre_snapshot_segments_and_validates_continuation_headers() {
    // Subcase A: Pre-snapshot segment is NOT unlinked if the latest snapshot fails replay.
    let dir_a = TempDir::new().expect("tempdir");
    let cfg = JournalConfig {
        max_segment_bytes: 256,
        compact_threshold_bytes: 256,
        ..JournalConfig::default()
    };
    let saved_seg1_bytes;
    let saved_seg1_path;
    {
        let journal = FormattedJournal::open(dir_a.path(), cfg).expect("open");
        for pos in 1..=6_u64 {
            journal
                .append(None, &[make_entry(pos, 1, vec![b'p'; 60])])
                .await
                .expect("append");
        }
        let segs = sorted_segment_files(dir_a.path());
        assert!(segs.len() >= 2);
        saved_seg1_path = segs[0].clone();
        saved_seg1_bytes = fs::read(&saved_seg1_path).expect("read seg 1");

        journal
            .trim_before(LogPosition(3))
            .await
            .expect("compact into snapshot");
    }
    // Simulate a crash right after snapshot rename before old seg-1 was unlinked, then corrupt snapshot.
    fs::write(&saved_seg1_path, &saved_seg1_bytes).expect("restore pre-snapshot seg-1");
    let snap_path = sorted_segment_files(dir_a.path()).pop().expect("snapshot");
    let mut snap_raw = fs::read(&snap_path).expect("read snapshot");
    let idx = snap_raw.len() - 6;
    snap_raw[idx] ^= 0xFF;
    fs::write(&snap_path, &snap_raw).expect("corrupt snapshot");

    let err = FormattedJournal::open(dir_a.path(), cfg).expect_err("corrupt snapshot must fail");
    assert!(matches!(err, LogError::Corrupt(_)), "got {err:?}");
    assert!(
        saved_seg1_path.exists(),
        "obsolete pre-snapshot segment must NOT be deleted when recovery fails"
    );

    // Subcase B: Truncating a sealed segment cleanly on a frame boundary is caught by
    // continuation segment header validation.
    let dir_b = TempDir::new().expect("tempdir");
    {
        let journal = FormattedJournal::open(dir_b.path(), cfg).expect("open");
        for pos in 1..=8_u64 {
            journal
                .append(None, &[make_entry(pos, 1, vec![b'q'; 70])])
                .await
                .expect("append");
        }
    }
    let segs_b = sorted_segment_files(dir_b.path());
    assert!(segs_b.len() >= 2);
    let seg1_raw = fs::read(&segs_b[0]).expect("read seg 1");
    let last_frame_start = seg1_raw
        .windows(4)
        .rposition(|w| w == b"STFR")
        .expect("find last frame in sealed seg 1");
    // Drop the final frame of seg-1 cleanly on its frame boundary.
    fs::write(&segs_b[0], &seg1_raw[..last_frame_start]).expect("drop last frame cleanly");

    let err_b = FormattedJournal::open(dir_b.path(), cfg)
        .expect_err("continuation header mismatch must return Corrupt");
    assert!(matches!(err_b, LogError::Corrupt(_)), "got {err_b:?}");
}

#[tokio::test]
async fn streaming_recovery_scans_across_chunk_boundary_for_mid_log_corruption() {
    let dir = TempDir::new().expect("tempdir");
    {
        let journal = FormattedJournal::open_local(dir.path()).expect("open");
        journal
            .append(None, &[make_entry(1, 1, "first-small")])
            .await
            .expect("append 1");
        // Exceeds the 64 KiB streaming scan chunk size so frame 3 sits in a later chunk.
        journal
            .append(None, &[make_entry(2, 1, vec![b's'; 70 * 1024])])
            .await
            .expect("append 2");
        journal
            .append(None, &[make_entry(3, 1, "third-after-chunk-boundary")])
            .await
            .expect("append 3");
    }
    let seg = sorted_segment_files(dir.path()).pop().expect("seg");
    let mut raw = fs::read(&seg).expect("read seg");
    let first_frame = raw
        .windows(4)
        .position(|w| w == b"STFR")
        .expect("find frame 1");
    raw[first_frame] ^= 0xFF;
    fs::write(&seg, &raw).expect("corrupt frame 1 header");

    let err = FormattedJournal::open_local(dir.path())
        .expect_err("streaming scanner must detect frame 3 past 64 KiB boundary");
    assert!(matches!(err, LogError::Corrupt(_)), "got {err:?}");
}

#[tokio::test]
async fn corrupt_body_before_torn_or_damaged_next_frame_is_rejected_without_truncating() {
    // Subcase A: Bit-rot inside Frame 1 body followed by a torn (truncated) Frame 2 at EOF.
    let dir_a = TempDir::new().expect("tempdir a");
    {
        let journal = FormattedJournal::open_local(dir_a.path()).expect("open a");
        journal
            .append(None, &[make_entry(1, 1, "committed-frame-1-payload")])
            .await
            .expect("append 1");
        journal
            .append(None, &[make_entry(2, 1, "torn-frame-2-payload")])
            .await
            .expect("append 2");
    }
    let seg_a = sorted_segment_files(dir_a.path()).pop().expect("seg a");
    let mut raw_a = fs::read(&seg_a).expect("read a");
    let p1 = raw_a
        .windows(b"committed-frame-1-payload".len())
        .position(|w| w == b"committed-frame-1-payload")
        .expect("find frame 1");
    raw_a[p1] ^= 0xFF;
    // Tear Frame 2 by truncating 8 bytes from EOF so no intact frame follows Frame 1.
    raw_a.truncate(raw_a.len() - 8);
    fs::write(&seg_a, &raw_a).expect("write subcase a");

    let err_a = FormattedJournal::open_local(dir_a.path())
        .expect_err("corrupt Frame 1 before torn Frame 2 must return Corrupt");
    assert!(matches!(err_a, LogError::Corrupt(_)), "got {err_a:?}");
    assert_eq!(
        fs::metadata(&seg_a).expect("meta a").len(),
        raw_a.len() as u64,
        "committed Frame 1 must not be silently truncated"
    );

    // Subcase B: Contiguous sector corruption spanning Frame 1's trailer and Frame 2's header.
    let dir_b = TempDir::new().expect("tempdir b");
    {
        let journal = FormattedJournal::open_local(dir_b.path()).expect("open b");
        journal
            .append(None, &[make_entry(1, 1, "sector-victim-frame-1")])
            .await
            .expect("append 1");
        journal
            .append(None, &[make_entry(2, 1, "sector-victim-frame-2")])
            .await
            .expect("append 2");
    }
    let seg_b = sorted_segment_files(dir_b.path()).pop().expect("seg b");
    let mut raw_b = fs::read(&seg_b).expect("read b");
    let frame2_start = raw_b
        .windows(4)
        .rposition(|w| w == b"STFR")
        .expect("find frame 2 magic");
    // Corrupt 16 bytes straddling Frame 1's body/trailer and Frame 2's header.
    for byte in &mut raw_b[frame2_start - 8..frame2_start + 8] {
        *byte ^= 0xFF;
    }
    fs::write(&seg_b, &raw_b).expect("write subcase b");

    let err_b = FormattedJournal::open_local(dir_b.path())
        .expect_err("corruption spanning Frame 1 body and Frame 2 header must return Corrupt");
    assert!(matches!(err_b, LogError::Corrupt(_)), "got {err_b:?}");
    assert_eq!(
        fs::metadata(&seg_b).expect("meta b").len(),
        raw_b.len() as u64,
        "contiguous corruption must not truncate Frame 1"
    );
}

#[tokio::test]
async fn save_meta_is_monotonic_and_never_regresses_promised_epoch() {
    let dir = TempDir::new().expect("tempdir");
    {
        let journal = FormattedJournal::open_local(dir.path()).expect("open");
        journal
            .save_meta(&ReplicaMeta {
                promised_epoch: Epoch(7),
                ..ReplicaMeta::default()
            })
            .await
            .expect("save 7");
        journal
            .save_meta(&ReplicaMeta {
                promised_epoch: Epoch(3),
                ..ReplicaMeta::default()
            })
            .await
            .expect("lower epoch must be monotonic no-op");
        assert_eq!(
            journal.load_meta().await.expect("load"),
            Some(ReplicaMeta {
                promised_epoch: Epoch(7),
                ..ReplicaMeta::default()
            })
        );
    }
    let reopened = FormattedJournal::open_local(dir.path()).expect("reopen");
    assert_eq!(
        reopened.load_meta().await.expect("load reopened"),
        Some(ReplicaMeta {
            promised_epoch: Epoch(7),
            ..ReplicaMeta::default()
        })
    );
}

#[tokio::test]
async fn save_meta_merges_min_witness_point_monotonically_across_reopen_and_reset() {
    let dir = TempDir::new().expect("tempdir");
    let expected = ReplicaMeta {
        promised_epoch: Epoch(9),
        min_witness_point: LogPoint {
            position: LogPosition(5001),
            epoch: Epoch(8),
        },
    };
    {
        let journal = FormattedJournal::open_local(dir.path()).expect("open");
        journal
            .save_meta(&ReplicaMeta {
                promised_epoch: Epoch(8),
                min_witness_point: LogPoint {
                    position: LogPosition(5001),
                    epoch: Epoch(8),
                },
            })
            .await
            .expect("save witness floor");
        // Advancing promised_epoch with default min_witness_point must preserve witness floor.
        journal
            .save_meta(&ReplicaMeta {
                promised_epoch: Epoch(9),
                min_witness_point: LogPoint::default(),
            })
            .await
            .expect("save higher epoch");
        // Lower witness point in same epoch must never regress min_witness_point.
        journal
            .save_meta(&ReplicaMeta {
                promised_epoch: Epoch(7),
                min_witness_point: LogPoint {
                    position: LogPosition(100),
                    epoch: Epoch(8),
                },
            })
            .await
            .expect("lower witness no-op");
        assert_eq!(
            journal.load_meta().await.expect("load"),
            Some(expected.clone())
        );
        journal
            .reset(LogPoint {
                position: LogPosition(10),
                epoch: Epoch(9),
            })
            .await
            .expect("reset preserves merged meta");
    }
    let reopened = FormattedJournal::open_local(dir.path()).expect("reopen");
    assert_eq!(
        reopened.load_meta().await.expect("load reopened"),
        Some(expected)
    );
}
