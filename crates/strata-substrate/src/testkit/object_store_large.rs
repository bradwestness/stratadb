//! `OS11` large create-only put verification for [`ObjectStore`] adapters.
//!
//! Verifies that SST-sized (up to 64 MiB) `PutMode::Create` uploads remain
//! atomic under concurrent races, reject subsequent duplicates, report the
//! exact byte length via `head`, and preserve head/middle/tail byte ranges
//! without truncation or corruption.

use std::sync::Arc;

use bytes::Bytes;

use crate::testkit::{ConformanceError, ObjectStoreSuiteConfig};
use crate::traits::ObjectStore;
use crate::types::{PutMode, StoreError};

const SENTINEL_LEN: usize = 64;

fn build_large_payload(len: usize) -> Bytes {
    let mut buf = vec![0x5A_u8; len];
    if len >= SENTINEL_LEN {
        for (i, b) in buf[..SENTINEL_LEN].iter_mut().enumerate() {
            *b = u8::try_from((i * 7 + 0x11) & 0xFF).unwrap_or(0x11);
        }
        let mid = len / 2;
        if mid + SENTINEL_LEN <= len {
            for (i, b) in buf[mid..mid + SENTINEL_LEN].iter_mut().enumerate() {
                *b = u8::try_from((i * 13 + 0x42) & 0xFF).unwrap_or(0x42);
            }
        }
        let tail = len - SENTINEL_LEN;
        for (i, b) in buf[tail..].iter_mut().enumerate() {
            *b = u8::try_from((i * 19 + 0x99) & 0xFF).unwrap_or(0x99);
        }
    }
    Bytes::from(buf)
}

async fn race_large_create<S: ObjectStore + 'static>(
    store: &Arc<S>,
    path: &crate::types::ObjectPath,
    payload: &Bytes,
) -> Result<crate::types::VersionToken, ConformanceError> {
    // 2-way concurrent racing large `Create` sharing a single zero-copy `Bytes`
    // buffer to verify create-only atomicity at SST scale without doubling RAM.
    let mut handles = Vec::with_capacity(2);
    for _ in 0..2 {
        let s = Arc::clone(store);
        let p = path.clone();
        let body = payload.clone();
        handles.push(tokio::spawn(async move {
            s.put(&p, body, PutMode::Create).await
        }));
    }

    let mut winner_token = None;
    let mut already_exists = 0usize;
    let mut first_err: Option<ConformanceError> = None;
    for handle in handles {
        match handle.await {
            Ok(Ok(stored)) => {
                if winner_token.is_some() {
                    first_err.get_or_insert_with(|| {
                        ConformanceError::fail(
                            "OS11",
                            "more than one concurrent large Create succeeded",
                        )
                    });
                } else {
                    winner_token = Some(stored.token);
                }
            }
            Ok(Err(StoreError::AlreadyExists(_))) => already_exists += 1,
            Ok(Err(other)) => {
                first_err.get_or_insert_with(|| {
                    ConformanceError::fail(
                        "OS11",
                        format!("unexpected error on racing large Create: {other}"),
                    )
                });
            }
            Err(e) => {
                first_err.get_or_insert_with(|| {
                    ConformanceError::fail("OS11", format!("task join error: {e}"))
                });
            }
        }
    }
    if let Some(err) = first_err {
        return Err(err);
    }

    let winner_token = winner_token
        .ok_or_else(|| ConformanceError::fail("OS11", "no concurrent large Create succeeded"))?;
    if already_exists != 1 {
        return Err(ConformanceError::fail(
            "OS11",
            format!("expected 1 AlreadyExists on racing large Create, got {already_exists}"),
        ));
    }
    Ok(winner_token)
}

async fn verify_large_ranges<S: ObjectStore>(
    store: &Arc<S>,
    path: &crate::types::ObjectPath,
    payload: &Bytes,
) -> Result<(), ConformanceError> {
    if payload.len() < SENTINEL_LEN {
        return Ok(());
    }
    let len = payload.len();
    let mid = len / 2;
    let mut ranges = vec![0..SENTINEL_LEN, (len - SENTINEL_LEN)..len];
    if mid + SENTINEL_LEN <= len {
        ranges.insert(1, mid..mid + SENTINEL_LEN);
    }
    for r in ranges {
        let fetched = store
            .get(path, Some(r.start as u64..r.end as u64))
            .await
            .map_err(|e| {
                ConformanceError::fail(
                    "OS11",
                    format!("ranged read {r:?} after large put failed: {e}"),
                )
            })?;
        if fetched.bytes.as_ref() != &payload[r.clone()] {
            return Err(ConformanceError::fail(
                "OS11",
                format!("payload mismatch in large object slice {r:?}"),
            ));
        }
    }
    Ok(())
}

pub(crate) async fn check_os11_large_create<S: ObjectStore + 'static>(
    store: &Arc<S>,
    cfg: &ObjectStoreSuiteConfig,
) -> Result<(), ConformanceError> {
    let path = cfg
        .prefix
        .child("os11-large")
        .map_err(|e| ConformanceError::fail("OS11", e.to_string()))?;
    let _ = store.delete(&path).await;

    let payload = build_large_payload(cfg.large_object_bytes);
    let winner_token = race_large_create(store, &path, &payload).await?;

    match store
        .put(&path, Bytes::from_static(b"dup"), PutMode::Create)
        .await
    {
        Err(StoreError::AlreadyExists(_)) => {}
        other => {
            return Err(ConformanceError::fail(
                "OS11",
                format!("duplicate Create after large put expected AlreadyExists, got {other:?}"),
            ));
        }
    }

    let meta = store
        .head(&path)
        .await
        .map_err(|e| ConformanceError::fail("OS11", format!("head after large put failed: {e}")))?;
    if meta.size != payload.len() as u64 || meta.token != winner_token {
        return Err(ConformanceError::fail(
            "OS11",
            format!(
                "head mismatch after large put: expected size={}, got size={} (token match={})",
                payload.len(),
                meta.size,
                meta.token == winner_token
            ),
        ));
    }

    verify_large_ranges(store, &path, &payload).await
}
