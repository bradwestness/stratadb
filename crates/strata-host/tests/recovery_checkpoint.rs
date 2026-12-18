#![cfg(unix)]

use bytes::Bytes;
use strata_host::{FormattedJournal, JournalConfig};
use strata_substrate::{Epoch, LogDevice, LogEntry, LogPoint, LogPosition, LogRecoveryCheckpoint};
use tempfile::TempDir;

#[tokio::test]
async fn recovery_checkpoint_survives_reopen_and_compaction_until_reset() {
    let dir = TempDir::new().expect("tempdir");
    let config = JournalConfig {
        max_segment_bytes: 256,
        compact_threshold_bytes: 256,
        ..JournalConfig::default()
    };
    let checkpoint = LogRecoveryCheckpoint {
        point: LogPoint {
            position: LogPosition(12),
            epoch: Epoch(1),
        },
        digest: [0x42; 32],
    };

    {
        let journal = FormattedJournal::open(dir.path(), config).expect("open");
        for position in 1..=12 {
            journal
                .append(
                    None,
                    &[LogEntry {
                        position: LogPosition(position),
                        epoch: Epoch(1),
                        payload: Bytes::from(vec![b'x'; 80]),
                    }],
                )
                .await
                .expect("append");
        }
        journal
            .save_recovery_checkpoint(checkpoint)
            .await
            .expect("save checkpoint");
    }
    {
        let journal = FormattedJournal::open(dir.path(), config).expect("reopen");
        assert_eq!(
            journal.load_recovery_checkpoint().await.unwrap(),
            Some(checkpoint)
        );
        journal.trim_before(LogPosition(11)).await.expect("compact");
        assert!(journal.metrics().compactions >= 1);
    }
    {
        let journal = FormattedJournal::open(dir.path(), config).expect("reopen snapshot");
        assert_eq!(
            journal.load_recovery_checkpoint().await.unwrap(),
            Some(checkpoint)
        );
        journal.reset(LogPoint::default()).await.expect("reset");
    }
    let journal = FormattedJournal::open(dir.path(), config).expect("reopen after reset");
    assert_eq!(journal.load_recovery_checkpoint().await.unwrap(), None);
}
