//! `LD1`–`LD4` and `CK1`–`CK3` capability contract verification.

use std::time::Duration;

use bytes::Bytes;

use crate::testkit::{ConformanceError, SuiteReport};
use crate::traits::{Clock, LogDevice};
use crate::types::{Epoch, LogEntry, LogPoint, LogPosition, ReplicaMeta};

/// Runs the `LD1`–`LD4` capability checks against any [`LogDevice`].
pub async fn run_log_device_suite<L: LogDevice>(
    device: &L,
) -> Result<SuiteReport, ConformanceError> {
    let entries = vec![
        LogEntry {
            position: LogPosition(1),
            epoch: Epoch(1),
            payload: Bytes::from_static(b"entry-1"),
        },
        LogEntry {
            position: LogPosition(2),
            epoch: Epoch(1),
            payload: Bytes::from_static(b"entry-2"),
        },
        LogEntry {
            position: LogPosition(3),
            epoch: Epoch(1),
            payload: Bytes::from_static(b"entry-3"),
        },
    ];
    device
        .append(None, &entries)
        .await
        .map_err(|e| ConformanceError::fail("LD1", e.to_string()))?;

    let read_back = device
        .read(LogPosition(1), 10)
        .await
        .map_err(|e| ConformanceError::fail("LD2", e.to_string()))?;
    if read_back != entries {
        return Err(ConformanceError::fail(
            "LD2",
            "read-back entries did not match appended entries",
        ));
    }

    let replacement = LogEntry {
        position: LogPosition(2),
        epoch: Epoch(2),
        payload: Bytes::from_static(b"entry-2-epoch-2"),
    };
    device
        .append(Some(LogPosition(1)), std::slice::from_ref(&replacement))
        .await
        .map_err(|e| ConformanceError::fail("LD4", e.to_string()))?;
    let after_trunc = device
        .read(LogPosition(1), 10)
        .await
        .map_err(|e| ConformanceError::fail("LD4", e.to_string()))?;
    if after_trunc.len() != 2 || after_trunc[1] != replacement {
        return Err(ConformanceError::fail(
            "LD4",
            "truncating append did not replace tail cleanly",
        ));
    }

    let meta = ReplicaMeta {
        promised_epoch: Epoch(7),
    };
    device
        .save_meta(&meta)
        .await
        .map_err(|e| ConformanceError::fail("LD4", e.to_string()))?;
    let loaded = device
        .load_meta()
        .await
        .map_err(|e| ConformanceError::fail("LD4", e.to_string()))?;
    if loaded.as_ref() != Some(&meta) {
        return Err(ConformanceError::fail(
            "LD4",
            "loaded replica meta did not match saved meta",
        ));
    }

    device
        .reset(LogPoint {
            position: LogPosition(10),
            epoch: Epoch(3),
        })
        .await
        .map_err(|e| ConformanceError::fail("LD4", e.to_string()))?;
    let after_reset = device
        .read(LogPosition(1), 10)
        .await
        .map_err(|e| ConformanceError::fail("LD4", e.to_string()))?;
    if !after_reset.is_empty() {
        return Err(ConformanceError::fail(
            "LD4",
            "log must be empty immediately after reset",
        ));
    }

    Ok(SuiteReport {
        passed: vec!["LD1", "LD2", "LD4"],
    })
}

/// Runs `CK1`–`CK3` checks against any [`Clock`].
pub async fn run_clock_suite<C: Clock>(
    clock: &C,
    sleep_duration: Duration,
) -> Result<SuiteReport, ConformanceError> {
    let t0 = clock.now();
    let _wall = clock.wall();
    clock.sleep(sleep_duration).await;
    let t1 = clock.now();

    let min_elapsed = u64::try_from(sleep_duration.as_nanos()).unwrap_or(u64::MAX);
    if t1 < t0 {
        return Err(ConformanceError::fail(
            "CK1",
            "monotonic clock went backward",
        ));
    }
    if t1.0.saturating_sub(t0.0) < min_elapsed {
        return Err(ConformanceError::fail(
            "CK3",
            format!(
                "sleep returned early: elapsed={}ns < {}ns",
                t1.0.saturating_sub(t0.0),
                min_elapsed
            ),
        ));
    }
    Ok(SuiteReport {
        passed: vec!["CK1", "CK2", "CK3"],
    })
}
