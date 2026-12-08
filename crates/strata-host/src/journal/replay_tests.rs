//! White-box regression tests for streaming segment replay, fatal dual-CRC32C frame handling,
//! and bounded mid-log corruption scanning.

use std::fs::{self, OpenOptions};
use std::io::Write;

use strata_substrate::{Epoch, LogError, ReplicaMeta};
use tempfile::TempDir;

use crate::journal::codec::{FRAME_HEADER_LEN, FRAME_MAGIC, JournalOp, encode_batch_frame};
use crate::journal::crc32c::crc32c;
use crate::journal::recovery::open_and_recover;
use crate::journal::segment_io::segment_path;
use crate::journal::{FormattedJournal, JournalConfig};

#[test]
fn adversarial_fake_stfr_headers_cannot_cause_quadratic_recovery_scan() {
    let dir = TempDir::new().expect("tempdir");
    let cfg = JournalConfig::default();
    let (recovered, lock) = open_and_recover(dir.path(), cfg.max_frame_bytes).expect("init");
    drop(recovered);
    drop(lock);

    let seg_path = segment_path(dir.path(), 1);
    let orig_len = fs::metadata(&seg_path).expect("meta").len();

    // Build a 16-byte header with valid FRAME_MAGIC and header CRC32C claiming a 256 KiB body.
    let fake_body_len: u32 = 256 * 1024;
    let mut fake_hdr = [0_u8; FRAME_HEADER_LEN];
    fake_hdr[0..4].copy_from_slice(&FRAME_MAGIC);
    fake_hdr[4..8].copy_from_slice(&fake_body_len.to_le_bytes());
    fake_hdr[8] = 1; // RECORD_TYPE_COMMIT_BATCH
    let hdr_crc = crc32c(&fake_hdr[0..12]);
    fake_hdr[12..16].copy_from_slice(&hdr_crc.to_le_bytes());

    // Append an invalid outer header followed by 512 KiB packed with 32,768 crafted fake STFR
    // headers. Without the verification byte budget, scanning would read/CRC ~4 GiB; with the
    // budget it terminates in a few candidate checks and fails safe with LogError::Corrupt.
    let mut blob = Vec::with_capacity(4 + 512 * 1024);
    blob.extend_from_slice(b"BAD!");
    for _ in 0..(512 * 1024 / FRAME_HEADER_LEN) {
        blob.extend_from_slice(&fake_hdr);
    }
    let mut f = OpenOptions::new()
        .append(true)
        .open(&seg_path)
        .expect("open seg");
    f.write_all(&blob).expect("write adversarial tail");
    f.sync_data().expect("sync");
    drop(f);

    let expected_len = orig_len + blob.len() as u64;
    let err = FormattedJournal::open(dir.path(), cfg)
        .expect_err("ambiguous adversarial tail must fail safe with Corrupt");
    assert!(matches!(err, LogError::Corrupt(_)), "got {err:?}");
    assert_eq!(
        fs::metadata(&seg_path).expect("meta after err").len(),
        expected_len,
        "budget-aborted scan must not silently truncate"
    );
}

#[test]
fn dual_crc_verified_unknown_op_frame_is_fatal_at_tail_and_after_corrupt_header() {
    let dir = TempDir::new().expect("tempdir");
    let cfg = JournalConfig::default();
    let (recovered, lock) = open_and_recover(dir.path(), cfg.max_frame_bytes).expect("init");
    drop(recovered);
    drop(lock);

    // Craft a frame with valid header CRC32C and valid body CRC32C, but unknown JournalOp tag 99.
    let mut unknown_op_frame = encode_batch_frame(
        &[JournalOp::SaveMeta(ReplicaMeta {
            promised_epoch: Epoch(1),
            ..ReplicaMeta::default()
        })],
        cfg.max_frame_bytes,
    )
    .expect("encode base frame");
    let body_end = unknown_op_frame.len() - 4;
    unknown_op_frame[FRAME_HEADER_LEN + 4] = 99;
    let body_crc = crc32c(&unknown_op_frame[..body_end]);
    unknown_op_frame[body_end..].copy_from_slice(&body_crc.to_le_bytes());

    let seg_path = segment_path(dir.path(), 1);
    let mut f = OpenOptions::new()
        .append(true)
        .open(&seg_path)
        .expect("open seg");
    f.write_all(&unknown_op_frame).expect("append unknown op");
    f.sync_data().expect("sync");
    drop(f);

    let len_tail = fs::metadata(&seg_path).expect("meta").len();
    let err = FormattedJournal::open(dir.path(), cfg)
        .expect_err("dual-CRC unknown-op tail frame must return Corrupt");
    assert!(matches!(err, LogError::Corrupt(_)), "got {err:?}");
    assert_eq!(
        fs::metadata(&seg_path).expect("meta after err").len(),
        len_tail,
        "dual-CRC unknown-op tail frame must never be truncated"
    );

    // Also verify scanner detects an intact dual-CRC unknown-op frame following a corrupt header.
    let dir2 = TempDir::new().expect("tempdir 2");
    let (recovered2, lock2) = open_and_recover(dir2.path(), cfg.max_frame_bytes).expect("init 2");
    drop(recovered2);
    drop(lock2);
    let seg_path2 = segment_path(dir2.path(), 1);
    let mut f2 = OpenOptions::new()
        .append(true)
        .open(&seg_path2)
        .expect("open seg 2");
    f2.write_all(b"XXXXcorrupt-prefix").expect("write prefix");
    f2.write_all(&unknown_op_frame).expect("write unknown op");
    f2.sync_data().expect("sync");
    drop(f2);

    let len2 = fs::metadata(&seg_path2).expect("meta 2").len();
    let err2 = FormattedJournal::open(dir2.path(), cfg)
        .expect_err("corrupt prefix before dual-CRC unknown-op frame must return Corrupt");
    assert!(matches!(err2, LogError::Corrupt(_)), "got {err2:?}");
    assert_eq!(
        fs::metadata(&seg_path2).expect("meta 2 after err").len(),
        len2,
        "segment must not be truncated when fatal frame follows corrupt prefix"
    );
}
