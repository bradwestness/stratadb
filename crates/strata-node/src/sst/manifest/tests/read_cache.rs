use std::{
    future::{Future, poll_fn},
    pin::pin,
    sync::Arc,
    task::{Context, Poll, Waker},
};

use crate::sst::{BaseSnapshot, SstRecord, SstStore, SstStoreError};

use super::persisted::publish_base;
use super::table_lifecycle::{record, write_table};
use super::*;

#[tokio::test]
async fn cached_snapshot_coalesces_reader_fills_and_reuses_decoded_blocks() {
    let (env, scope, head) = fixture().await;
    let env = Arc::new(env);
    let store = TestManifestStore::new(&env, scope.clone()).unwrap();
    let published = publish_base(&env, &store, &scope, &head).await;
    let path = &published.manifest.unwrap().levels[0][0].path;
    let pinned = BaseSnapshot::load_cached(
        Arc::clone(&env.objects),
        scope.clone(),
        Arc::clone(&env.clock),
    )
    .await
    .unwrap();
    let mut reads = env.objects.pause_table_reads();
    let mut first = pin!(pinned.get(b"a"));
    let mut second = pin!(pinned.get(b"a"));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert!(second.as_mut().poll(&mut cx).is_pending());
    let (started, resume) = tokio::time::timeout(Duration::from_secs(5), reads.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(started, *path);
    resume.send(()).unwrap();
    drop(reads);
    let filled = first.await.unwrap().unwrap();
    assert_eq!(second.await.unwrap(), Some(filled.clone()));
    env.objects.delete(path).await.unwrap();

    let warm = pinned.get(b"a").await.unwrap().unwrap();
    let hit = pinned.get(b"a").await.unwrap().unwrap();
    assert_eq!(hit, filled);
    assert_eq!(hit.key.as_ptr(), warm.key.as_ptr());
    assert!(matches!(
        pinned.visit_records(|_| std::ops::ControlFlow::Continue(())).await,
        Err(SstStoreError::Store(StoreError::NotFound(missing))) if missing == *path
    ));
    let cold = BaseSnapshot::load_cached(Arc::clone(&env.objects), scope, Arc::clone(&env.clock))
        .await
        .unwrap();
    assert!(matches!(
        cold.get(b"a").await,
        Err(SstStoreError::Store(StoreError::NotFound(missing))) if missing == *path
    ));
}

async fn cached_pair() -> (
    Arc<TestEnv>,
    BaseSnapshot<'static, super::store::FaultedStore>,
    ObjectPath,
    ObjectPath,
) {
    let (env, scope, head) = fixture().await;
    let env = Arc::new(env);
    let tables = SstStore::new(env.as_ref(), scope.clone());
    let a = write_table(
        &tables,
        &[record(b"a", 3, Some(b"42")), record(b"az", 3, None)],
    )
    .await;
    let b = write_table(&tables, &[record(b"b", 4, None)]).await;
    let (a_path, b_path) = (a.path.clone(), b.path.clone());
    TestManifestStore::new(&env, scope.clone())
        .unwrap()
        .fence(&head)
        .await
        .unwrap()
        .reserve()
        .await
        .unwrap()
        .publish(LogPosition(10), 900, vec![vec![b, a]])
        .await
        .unwrap();
    let snapshot =
        BaseSnapshot::load_cached(Arc::clone(&env.objects), scope, Arc::clone(&env.clock))
            .await
            .unwrap();
    (env, snapshot, a_path, b_path)
}

#[test]
fn cached_point_lookups_reject_a_foreign_runtime_while_a_fill_is_suspended() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (snapshot, reads, resume) = runtime.block_on(async {
        let (env, snapshot, path, _) = cached_pair().await;
        let mut reads = env.objects.pause_table_reads();
        let mut lookup = Box::pin(snapshot.get(b"a"));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(lookup.as_mut().poll(&mut cx).is_pending());
        let (started, resume) = tokio::time::timeout(Duration::from_secs(5), reads.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(started, path);
        drop(lookup);
        (snapshot, reads, resume)
    });

    let mut migrated = pin!(snapshot.get(b"a"));
    let mut cx = Context::from_waker(Waker::noop());
    runtime.block_on(async {
        assert!(migrated.as_mut().poll(&mut cx).is_pending());
    });
    let other = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    other.block_on(async {
        assert!(matches!(
            migrated.as_mut().poll(&mut cx),
            Poll::Ready(Err(SstStoreError::CacheRuntimeMismatch))
        ));
        for key in [b"a", b"b"] {
            let mut lookup = pin!(snapshot.get(key));
            assert!(matches!(
                lookup.as_mut().poll(&mut cx),
                Poll::Ready(Err(SstStoreError::CacheRuntimeMismatch))
            ));
        }
    });

    resume.send(()).unwrap();
    drop(reads);
    runtime.block_on(async {
        assert_eq!(
            snapshot.get(b"a").await.unwrap(),
            Some(record(b"a", 3, Some(b"42")))
        );
        assert_eq!(
            snapshot.get(b"b").await.unwrap(),
            Some(record(b"b", 4, None))
        );
    });
}

#[tokio::test]
async fn paused_fill_bounds_distinct_keys_and_preserves_existing_joiners() {
    let (env, snapshot, path, _) = cached_pair().await;
    let mut reads = env.objects.pause_table_reads();
    let mut cx = Context::from_waker(Waker::noop());
    let mut first = pin!(snapshot.get(b"a"));
    assert!(first.as_mut().poll(&mut cx).is_pending());
    let (started, resume) = tokio::time::timeout(Duration::from_secs(5), reads.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(started, path);

    let keys: Vec<_> = (0..127).map(|index| format!("am{index:03}")).collect();
    let mut waiting: Vec<_> = keys
        .iter()
        .map(|key| Box::pin(snapshot.get(key.as_bytes())))
        .collect();
    for lookup in &mut waiting {
        assert!(lookup.as_mut().poll(&mut cx).is_pending());
    }
    let mut duplicate = pin!(snapshot.get(b"a"));
    assert!(duplicate.as_mut().poll(&mut cx).is_pending());
    let mut excess = pin!(snapshot.get(b"az"));
    assert!(matches!(
        excess.as_mut().poll(&mut cx),
        Poll::Ready(Err(SstStoreError::ReaderFillBusy))
    ));

    // Cancelling a distinct lookup releases its registration before the fill completes.
    drop(waiting.pop().unwrap());
    let mut retry = pin!(snapshot.get(b"az"));
    assert!(retry.as_mut().poll(&mut cx).is_pending());
    resume.send(()).unwrap();
    drop(reads);
    assert_eq!(first.await.unwrap(), duplicate.await.unwrap());
    assert_eq!(retry.await.unwrap(), Some(record(b"az", 3, None)));
    for lookup in waiting {
        assert!(lookup.await.unwrap().is_none());
    }
}

#[tokio::test]
async fn joined_lookup_finishes_while_an_unrelated_fill_is_paused() {
    let (env, snapshot, a, b) = cached_pair().await;
    let mut reads = env.objects.pause_table_reads();
    let mut first = pin!(snapshot.get(b"a"));
    let mut other = pin!(snapshot.get(b"b"));
    let mut joined = pin!(snapshot.get(b"a"));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(first.as_mut().poll(&mut cx).is_pending());
    let (started, resume_a) = tokio::time::timeout(Duration::from_secs(5), reads.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(started, a);
    assert!(other.as_mut().poll(&mut cx).is_pending());
    assert!(joined.as_mut().poll(&mut cx).is_pending());

    resume_a.send(()).unwrap();
    assert_eq!(first.await.unwrap(), Some(record(b"a", 3, Some(b"42"))));
    let (started, resume_b) = tokio::time::timeout(
        Duration::from_secs(5),
        poll_fn(|cx| {
            assert!(other.as_mut().poll(cx).is_pending());
            reads.poll_recv(cx)
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(started, b);
    assert!(matches!(
        joined.as_mut().poll(&mut cx),
        Poll::Ready(Ok(Some(record))) if record.key.as_ref() == b"a"
    ));
    resume_b.send(()).unwrap();
    assert_eq!(other.await.unwrap(), Some(record(b"b", 4, None)));
}

#[tokio::test]
async fn cancelled_lookup_leaves_its_reader_fill_running_and_joinable() {
    let (env, snapshot, a, b) = cached_pair().await;
    let mut reads = env.objects.pause_table_reads();
    let mut cx = Context::from_waker(Waker::noop());
    let mut first = Box::pin(snapshot.get(b"a"));
    assert!(first.as_mut().poll(&mut cx).is_pending());
    let (started, resume_a) = tokio::time::timeout(Duration::from_secs(5), reads.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(started, a);
    drop(first);

    let mut other = pin!(snapshot.get(b"b"));
    let mut retry = pin!(snapshot.get(b"a"));
    assert!(other.as_mut().poll(&mut cx).is_pending());
    assert!(retry.as_mut().poll(&mut cx).is_pending());
    // The read still has a receiver after its initiating lookup is dropped.
    resume_a.send(()).unwrap();
    let result = tokio::time::timeout(Duration::from_secs(5), retry)
        .await
        .unwrap();
    assert_eq!(result.unwrap(), Some(record(b"a", 3, Some(b"42"))));

    let (started, resume_b) = tokio::time::timeout(
        Duration::from_secs(5),
        poll_fn(|cx| {
            assert!(other.as_mut().poll(cx).is_pending());
            reads.poll_recv(cx)
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(started, b);
    resume_b.send(()).unwrap();
    assert_eq!(other.await.unwrap(), Some(record(b"b", 4, None)));
}

#[tokio::test]
async fn abandoned_fill_times_out_and_admits_an_unrelated_table() {
    let (env, snapshot, a, b) = cached_pair().await;
    let mut reads = env.objects.pause_table_reads();
    let mut first = Box::pin(snapshot.get(b"a"));
    let mut joined = pin!(snapshot.get(b"a"));
    let mut other = pin!(snapshot.get(b"b"));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(first.as_mut().poll(&mut cx).is_pending());
    let limit = Duration::from_secs(5);
    let (started, resume_a) = tokio::time::timeout(limit, reads.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(started, a);
    drop(first);
    assert!(joined.as_mut().poll(&mut cx).is_pending());
    assert!(other.as_mut().poll(&mut cx).is_pending());

    env.clock.advance(Duration::from_secs(10));
    let joined = tokio::time::timeout(limit, joined).await.unwrap();
    assert!(matches!(
        joined,
        Err(SstStoreError::Store(StoreError::Unavailable(message)))
            if message.contains("SST reader fill timed out")
    ));
    let (started, resume_b) = tokio::time::timeout(
        limit,
        poll_fn(|cx| {
            assert!(other.as_mut().poll(cx).is_pending());
            reads.poll_recv(cx)
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(started, b);
    assert!(resume_a.is_closed());
    resume_b.send(()).unwrap();
    assert_eq!(other.await.unwrap(), Some(record(b"b", 4, None)));
}

#[tokio::test]
async fn joined_lookups_share_one_failed_fill_and_later_lookup_can_retry() {
    let (env, snapshot, a, _) = cached_pair().await;
    let object = env.objects.get(&a, None).await.unwrap();
    let mut reads = env.objects.pause_table_reads();
    let mut first = pin!(snapshot.get(b"a"));
    let mut joined = pin!(snapshot.get(b"a"));
    let mut other_key = pin!(snapshot.get(b"az"));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(first.as_mut().poll(&mut cx).is_pending());
    let (started, resume) = tokio::time::timeout(Duration::from_secs(5), reads.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(started, a);
    assert!(joined.as_mut().poll(&mut cx).is_pending());
    assert!(other_key.as_mut().poll(&mut cx).is_pending());
    env.objects.delete(&a).await.unwrap();
    resume.send(()).unwrap();
    assert!(matches!(
        first.await,
        Err(SstStoreError::Store(StoreError::NotFound(path))) if path == a
    ));

    env.objects
        .put(&a, object.bytes, PutMode::Create)
        .await
        .unwrap();
    drop(reads);
    assert!(matches!(
        joined.await,
        Err(SstStoreError::Store(StoreError::NotFound(path))) if path == a
    ));
    assert!(matches!(
        other_key.await,
        Err(SstStoreError::Store(StoreError::NotFound(path))) if path == a
    ));
    assert_eq!(
        snapshot.get(b"a").await.unwrap(),
        Some(record(b"a", 3, Some(b"42")))
    );
}

async fn publish_disjoint_tables(
    env: &TestEnv,
    scope: &ManifestScope,
    head: &PartitionHead,
) -> ObjectPath {
    let tables = SstStore::new(env, scope.clone());
    let mut entries = vec![write_table(&tables, &[record(b"a", 3, Some(b"42"))]).await];
    for entry in eviction_records() {
        entries.push(write_table(&tables, &[entry]).await);
    }
    let path = entries[0].path.clone();
    TestManifestStore::new(env, scope.clone())
        .unwrap()
        .fence(head)
        .await
        .unwrap()
        .reserve()
        .await
        .unwrap()
        .publish(LogPosition(10), 900, vec![entries])
        .await
        .unwrap();
    path
}

fn eviction_records() -> impl Iterator<Item = SstRecord> {
    (0..128).map(|suffix| SstRecord {
        key: Bytes::copy_from_slice(&[b'b', suffix]),
        ..record(b"b", 4, None)
    })
}

#[tokio::test]
async fn fill_delivers_to_initiator_and_joiner_after_reader_eviction() {
    let (env, scope, head) = fixture().await;
    let env = Arc::new(env);
    let path = publish_disjoint_tables(&env, &scope, &head).await;
    let snapshot =
        BaseSnapshot::load_cached(Arc::clone(&env.objects), scope, Arc::clone(&env.clock))
            .await
            .unwrap();
    let mut reads = env.objects.pause_table_reads();
    let mut first = pin!(snapshot.get(b"a"));
    let mut joined = pin!(snapshot.get(b"a"));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(first.as_mut().poll(&mut cx).is_pending());
    let (started, resume) = tokio::time::timeout(Duration::from_secs(5), reads.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(started, path);
    assert!(joined.as_mut().poll(&mut cx).is_pending());
    resume.send(()).unwrap();
    drop(reads);

    // Later fills use all 128 reader entries while both callers stay paused.
    for entry in eviction_records() {
        assert_eq!(snapshot.get(&entry.key).await.unwrap(), Some(entry));
    }
    env.objects.delete(&path).await.unwrap();
    assert!(matches!(
        snapshot.get(b"a").await,
        Err(SstStoreError::Store(StoreError::NotFound(missing))) if missing == path
    ));
    assert_eq!(first.await.unwrap(), Some(record(b"a", 3, Some(b"42"))));
    assert_eq!(joined.await.unwrap(), Some(record(b"a", 3, Some(b"42"))));
}
