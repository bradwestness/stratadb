//! `OS1`–`OS11` capability contract verification for [`ObjectStore`] adapters.

use std::sync::Arc;

use bytes::Bytes;

use crate::testkit::object_store_large::check_os11_large_create;
use crate::testkit::object_store_paging::check_child_object_pages;
use crate::testkit::{ConformanceError, ObjectStoreSuiteConfig, SuiteReport};
use crate::traits::ObjectStore;
use crate::types::{ObjectPath, PutMode, StoreError};

/// Runs the `OS1`–`OS11` capability contract against any [`ObjectStore`].
pub async fn run_object_store_suite<S: ObjectStore + 'static>(
    store: Arc<S>,
    cfg: ObjectStoreSuiteConfig,
) -> Result<SuiteReport, ConformanceError> {
    let res = run_object_store_checks(&store, &cfg).await;
    cleanup_prefix(&store, &cfg.prefix).await;
    res.map(|passed| SuiteReport { passed })
}

async fn run_object_store_checks<S: ObjectStore + 'static>(
    store: &Arc<S>,
    cfg: &ObjectStoreSuiteConfig,
) -> Result<Vec<&'static str>, ConformanceError> {
    let mut passed = Vec::new();

    check_os1_create(store, cfg).await?;
    passed.push("OS1");

    check_os2_os3_conditional_update(store, cfg).await?;
    passed.push("OS2");
    passed.push("OS3");

    check_os4_os5_os7_os8(store, cfg).await?;
    passed.push("OS4");
    passed.push("OS5");
    passed.push("OS7");
    passed.push("OS8");

    let (dir, direct) = check_os6_ordered_list(store, cfg).await?;
    check_child_object_pages(store.as_ref(), &dir, direct).await?;
    passed.push("OS6");

    check_os11_large_create(store, cfg).await?;
    passed.push("OS11");

    Ok(passed)
}

async fn check_os1_create<S: ObjectStore + 'static>(
    store: &Arc<S>,
    cfg: &ObjectStoreSuiteConfig,
) -> Result<(), ConformanceError> {
    let path = cfg
        .prefix
        .child("os1-race")
        .map_err(|e| ConformanceError::fail("OS1", e.to_string()))?;
    let _ = store.delete(&path).await;

    let mut handles = Vec::with_capacity(cfg.concurrency);
    for idx in 0..cfg.concurrency {
        let s = Arc::clone(store);
        let p = path.clone();
        handles.push(tokio::spawn(async move {
            let body = Bytes::from(format!("winner-{idx}"));
            s.put(&p, body, PutMode::Create).await
        }));
    }

    let mut winners = 0usize;
    let mut already_exists = 0usize;
    let mut first_err: Option<ConformanceError> = None;
    for handle in handles {
        match handle.await {
            Ok(Ok(_)) => winners += 1,
            Ok(Err(StoreError::AlreadyExists(_))) => already_exists += 1,
            Ok(Err(other)) => {
                first_err.get_or_insert_with(|| {
                    ConformanceError::fail(
                        "OS1",
                        format!("unexpected error on racing Create: {other}"),
                    )
                });
            }
            Err(e) => {
                first_err.get_or_insert_with(|| {
                    ConformanceError::fail("OS1", format!("task join error: {e}"))
                });
            }
        }
    }
    if let Some(err) = first_err {
        return Err(err);
    }

    if winners != 1 || already_exists + winners != cfg.concurrency {
        return Err(ConformanceError::fail(
            "OS1",
            format!(
                "expected 1 winner and {} AlreadyExists, got winners={winners}, already_exists={already_exists}",
                cfg.concurrency - 1
            ),
        ));
    }
    Ok(())
}

async fn race_conditional_updates<S: ObjectStore + 'static>(
    store: &Arc<S>,
    path: &ObjectPath,
    initial_token: &crate::types::VersionToken,
    concurrency: usize,
) -> Result<crate::types::VersionToken, ConformanceError> {
    let mut handles = Vec::with_capacity(concurrency);
    for idx in 0..concurrency {
        let s = Arc::clone(store);
        let p = path.clone();
        let tok = initial_token.clone();
        handles.push(tokio::spawn(async move {
            let body = Bytes::from(format!("v1-{idx}"));
            s.put(&p, body, PutMode::Update(tok)).await
        }));
    }

    let mut winner_token = None;
    let mut preconditions = 0usize;
    let mut first_err: Option<ConformanceError> = None;
    for handle in handles {
        match handle.await {
            Ok(Ok(stored)) => {
                if winner_token.is_some() {
                    first_err.get_or_insert_with(|| {
                        ConformanceError::fail(
                            "OS2",
                            "more than one concurrent conditional update succeeded",
                        )
                    });
                } else {
                    winner_token = Some(stored.token);
                }
            }
            Ok(Err(StoreError::Precondition(_))) => preconditions += 1,
            Ok(Err(other)) => {
                first_err.get_or_insert_with(|| {
                    ConformanceError::fail(
                        "OS2",
                        format!("unexpected error on racing Update: {other}"),
                    )
                });
            }
            Err(e) => {
                first_err.get_or_insert_with(|| {
                    ConformanceError::fail("OS2", format!("task join error: {e}"))
                });
            }
        }
    }
    if let Some(err) = first_err {
        return Err(err);
    }

    let new_token = winner_token
        .ok_or_else(|| ConformanceError::fail("OS2", "no concurrent update succeeded"))?;
    if preconditions + 1 != concurrency {
        return Err(ConformanceError::fail(
            "OS2",
            format!(
                "expected {} Precondition errors, got {preconditions}",
                concurrency - 1
            ),
        ));
    }
    Ok(new_token)
}

async fn check_os2_os3_conditional_update<S: ObjectStore + 'static>(
    store: &Arc<S>,
    cfg: &ObjectStoreSuiteConfig,
) -> Result<(), ConformanceError> {
    let path = cfg
        .prefix
        .child("os2-cas")
        .map_err(|e| ConformanceError::fail("OS2", e.to_string()))?;
    let _ = store.delete(&path).await;

    let initial = store
        .put(&path, Bytes::from_static(b"v0"), PutMode::Create)
        .await
        .map_err(|e| ConformanceError::fail("OS2", format!("initial create failed: {e}")))?;

    let new_token = race_conditional_updates(store, &path, &initial.token, cfg.concurrency).await?;
    if new_token == initial.token {
        return Err(ConformanceError::fail(
            "OS3",
            "version token did not change after updating bytes",
        ));
    }

    match store
        .put(
            &path,
            Bytes::from_static(b"v2-stale"),
            PutMode::Update(initial.token),
        )
        .await
    {
        Err(StoreError::Precondition(_)) => {}
        other => {
            return Err(ConformanceError::fail(
                "OS2",
                format!("stale Update expected Precondition, got {other:?}"),
            ));
        }
    }

    let v2 = store
        .put(
            &path,
            Bytes::from_static(b"v2-ok"),
            PutMode::Update(new_token.clone()),
        )
        .await
        .map_err(|e| ConformanceError::fail("OS2", format!("valid update failed: {e}")))?;
    if v2.token == new_token {
        return Err(ConformanceError::fail(
            "OS3",
            "version token did not change on second distinct update",
        ));
    }
    Ok(())
}

async fn check_os4_os5_os7_os8<S: ObjectStore>(
    store: &Arc<S>,
    cfg: &ObjectStoreSuiteConfig,
) -> Result<(), ConformanceError> {
    let path = cfg
        .prefix
        .child("os4-range")
        .map_err(|e| ConformanceError::fail("OS4", e.to_string()))?;
    let _ = store.delete(&path).await;

    let payload = Bytes::from_static(b"0123456789abcdef");
    let stored = store
        .put(&path, payload.clone(), PutMode::Create)
        .await
        .map_err(|e| ConformanceError::fail("OS4", format!("create failed: {e}")))?;

    let full = store
        .get(&path, None)
        .await
        .map_err(|e| ConformanceError::fail("OS4", format!("get failed: {e}")))?;
    if full.bytes != payload || full.token != stored.token {
        return Err(ConformanceError::fail(
            "OS4",
            "read-after-write bytes or token mismatch",
        ));
    }

    let mid = store
        .get(&path, Some(4..10))
        .await
        .map_err(|e| ConformanceError::fail("OS5", format!("ranged get failed: {e}")))?;
    if mid.bytes.as_ref() != b"456789" {
        return Err(ConformanceError::fail(
            "OS5",
            format!("unexpected slice {:?}", mid.bytes),
        ));
    }
    let clipped = store
        .get(&path, Some(12..99))
        .await
        .map_err(|e| ConformanceError::fail("OS5", format!("clipped get failed: {e}")))?;
    if clipped.bytes.as_ref() != b"cdef" {
        return Err(ConformanceError::fail(
            "OS5",
            format!("unexpected clipped slice {:?}", clipped.bytes),
        ));
    }

    check_os5_edge_ranges(store, cfg, &path, &stored.token, payload.len() as u64).await?;

    let meta = store
        .head(&path)
        .await
        .map_err(|e| ConformanceError::fail("OS7", format!("head failed: {e}")))?;
    if meta.size != payload.len() as u64 || meta.token != stored.token {
        return Err(ConformanceError::fail(
            "OS7",
            "head size or token did not match stored object",
        ));
    }

    store
        .delete(&path)
        .await
        .map_err(|e| ConformanceError::fail("OS8", format!("delete failed: {e}")))?;
    store
        .delete(&path)
        .await
        .map_err(|e| ConformanceError::fail("OS8", format!("second delete must succeed: {e}")))?;
    match store.get(&path, Some(0..0)).await {
        Err(StoreError::NotFound(_)) => {}
        other => {
            return Err(ConformanceError::fail(
                "OS5",
                format!("empty range on missing object expected NotFound, got {other:?}"),
            ));
        }
    }
    match store.head(&path).await {
        Err(StoreError::NotFound(_)) => Ok(()),
        other => Err(ConformanceError::fail(
            "OS4",
            format!("expected NotFound after delete, got {other:?}"),
        )),
    }
}

async fn check_os5_edge_ranges<S: ObjectStore>(
    store: &Arc<S>,
    cfg: &ObjectStoreSuiteConfig,
    path: &ObjectPath,
    expected_token: &crate::types::VersionToken,
    payload_len: u64,
) -> Result<(), ConformanceError> {
    let empty_ranges = [
        4..4,
        std::ops::Range { start: 10, end: 4 },
        payload_len..payload_len + 16,
        payload_len + 64..payload_len + 128,
    ];
    for range in empty_ranges {
        let obj = store.get(path, Some(range.clone())).await.map_err(|e| {
            ConformanceError::fail("OS5", format!("edge range {range:?} failed: {e}"))
        })?;
        if !obj.bytes.is_empty() || &obj.token != expected_token {
            return Err(ConformanceError::fail(
                "OS5",
                format!(
                    "edge range {range:?} expected empty bytes and matching token, got {} bytes",
                    obj.bytes.len()
                ),
            ));
        }
    }

    let empty_path = cfg
        .prefix
        .child("os5-zero-byte")
        .map_err(|e| ConformanceError::fail("OS5", e.to_string()))?;
    let _ = store.delete(&empty_path).await;
    let empty_stored = store
        .put(&empty_path, Bytes::new(), PutMode::Create)
        .await
        .map_err(|e| ConformanceError::fail("OS5", format!("0-byte create failed: {e}")))?;
    let zero_range = store
        .get(&empty_path, Some(0..16))
        .await
        .map_err(|e| ConformanceError::fail("OS5", format!("0-byte ranged get failed: {e}")))?;
    if !zero_range.bytes.is_empty() || zero_range.token != empty_stored.token {
        return Err(ConformanceError::fail(
            "OS5",
            "ranged read on 0-byte object must return empty bytes with matching token",
        ));
    }
    let _ = store.delete(&empty_path).await;
    Ok(())
}

async fn check_os6_ordered_list<S: ObjectStore>(
    store: &Arc<S>,
    cfg: &ObjectStoreSuiteConfig,
) -> Result<(ObjectPath, Vec<ObjectPath>), ConformanceError> {
    let dir = cfg
        .prefix
        .child("os6-list")
        .map_err(|e| ConformanceError::fail("OS6", e.to_string()))?;

    let names = ["0003", "0001", "0004", "0002"];
    let mut created = Vec::new();
    for name in names {
        let p = dir
            .child(name)
            .map_err(|e| ConformanceError::fail("OS6", e.to_string()))?;
        let _ = store.delete(&p).await;
        store
            .put(&p, Bytes::from(name), PutMode::Create)
            .await
            .map_err(|e| ConformanceError::fail("OS6", format!("put {p} failed: {e}")))?;
        created.push(p);
    }

    let sibling = cfg
        .prefix
        .child("os6-list-sibling")
        .and_then(|p| p.child("0001"))
        .map_err(|e| ConformanceError::fail("OS6", e.to_string()))?;
    let _ = store.delete(&sibling).await;
    store
        .put(&sibling, Bytes::from_static(b"sib"), PutMode::Create)
        .await
        .map_err(|e| ConformanceError::fail("OS6", format!("put {sibling} failed: {e}")))?;

    let exact = cfg
        .prefix
        .child("os6-exact")
        .map_err(|e| ConformanceError::fail("OS6", e.to_string()))?;
    let _ = store.delete(&exact).await;
    store
        .put(&exact, Bytes::from_static(b"exact"), PutMode::Create)
        .await
        .map_err(|e| ConformanceError::fail("OS6", format!("put {exact} failed: {e}")))?;

    let all = store
        .list(Some(&dir), None)
        .await
        .map_err(|e| ConformanceError::fail("OS6", format!("list failed: {e}")))?;
    let got_paths: Vec<String> = all.iter().map(|m| m.path.as_str().to_owned()).collect();
    let mut expected: Vec<String> = created.iter().map(|p| p.as_str().to_owned()).collect();
    expected.sort();
    if got_paths != expected {
        return Err(ConformanceError::fail(
            "OS6",
            format!("expected sorted {expected:?}, got {got_paths:?}"),
        ));
    }

    let exact_list = store
        .list(Some(&exact), None)
        .await
        .map_err(|e| ConformanceError::fail("OS6", format!("list exact prefix failed: {e}")))?;
    if !exact_list.is_empty() {
        return Err(ConformanceError::fail(
            "OS6",
            format!("list on exact object path must exclude exact match, got {exact_list:?}"),
        ));
    }
    let _ = store.delete(&sibling).await;
    let _ = store.delete(&exact).await;

    let start_after = dir
        .child("0002")
        .map_err(|e| ConformanceError::fail("OS6", e.to_string()))?;
    let tail = store
        .list(Some(&dir), Some(&start_after))
        .await
        .map_err(|e| ConformanceError::fail("OS6", format!("list start_after failed: {e}")))?;
    let tail_paths: Vec<String> = tail.iter().map(|m| m.path.as_str().to_owned()).collect();
    if tail_paths != expected[2..] {
        return Err(ConformanceError::fail(
            "OS6",
            format!(
                "start_after mismatch: expected {:?}, got {tail_paths:?}",
                &expected[2..]
            ),
        ));
    }
    Ok((dir, created))
}

async fn cleanup_prefix<S: ObjectStore>(store: &Arc<S>, prefix: &ObjectPath) {
    if let Ok(entries) = store.list(Some(prefix), None).await {
        for meta in entries {
            let _ = store.delete(&meta.path).await;
        }
    }
}

#[cfg(test)]
#[path = "object_store_tests.rs"]
mod tests;
