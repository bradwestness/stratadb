use std::fs::{self, OpenOptions};
use std::io::ErrorKind;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use strata_substrate::testkit::{ObjectStoreSuiteConfig, run_object_store_suite};
use strata_substrate::{ObjectPath, ObjectStore, PutMode, StoreError};
use tempfile::TempDir;

use super::io::{publish_create_with, stage_temp_file};
use super::{LOCK_FILE_NAME, RawFilesystemExportStore};

#[tokio::test]
async fn raw_fs_store_passes_full_os1_to_os11_conformance_suite() {
    let dir = TempDir::new().expect("tempdir");
    let store = Arc::new(RawFilesystemExportStore::open(dir.path()).expect("open store"));
    let cfg = ObjectStoreSuiteConfig::fast();
    let report = run_object_store_suite(store, cfg)
        .await
        .expect("raw fs export store must pass OS1-OS11");
    assert!(report.passed.contains(&"OS1"));
    assert!(report.passed.contains(&"OS2"));
    assert!(report.passed.contains(&"OS5"));
    assert!(report.passed.contains(&"OS6"));
    assert!(report.passed.contains(&"OS11"));
}

#[tokio::test]
async fn put_and_delete_futures_are_lazy_until_polled() {
    let dir = TempDir::new().expect("tempdir");
    let store = RawFilesystemExportStore::open(dir.path()).expect("open store");
    let p = ObjectPath::parse("lazy/obj.json").expect("path");

    let put_fut = store.put(&p, Bytes::from_static(b"hello"), PutMode::Create);
    assert!(
        !dir.path().join("lazy/obj.json").exists(),
        "unpolled put future must not mutate disk"
    );
    put_fut.await.expect("polled put succeeds");
    assert!(dir.path().join("lazy/obj.json").exists());

    let del_fut = store.delete(&p);
    assert!(
        dir.path().join("lazy/obj.json").exists(),
        "unpolled delete future must not remove file"
    );
    del_fut.await.expect("polled delete succeeds");
    assert!(!dir.path().join("lazy/obj.json").exists());
}

#[tokio::test]
async fn independent_store_handles_serialize_cas_updates_via_os_file_lock() {
    let dir = TempDir::new().expect("tempdir");
    let seed = RawFilesystemExportStore::open(dir.path()).expect("open seed");
    let path = ObjectPath::parse("table/_strata_export_state.json").expect("path");
    let initial = seed
        .put(&path, Bytes::from_static(b"v0"), PutMode::Create)
        .await
        .expect("create initial");

    // Open distinct store instances so process-local RwLocks are independent;
    // only the OS advisory file lock serializes them across handles/processes.
    let mut tasks = Vec::new();
    for idx in 0..8 {
        let store = RawFilesystemExportStore::open(dir.path()).expect("open worker");
        let p = path.clone();
        let tok = initial.token.clone();
        tasks.push(tokio::spawn(async move {
            store
                .put(
                    &p,
                    Bytes::from(format!("winner-{idx}")),
                    PutMode::Update(tok),
                )
                .await
        }));
    }

    let mut winners = 0usize;
    let mut preconditions = 0usize;
    for task in tasks {
        match task.await.expect("join") {
            Ok(_) => winners += 1,
            Err(StoreError::Precondition(_)) => preconditions += 1,
            Err(other) => panic!("unexpected CAS error: {other}"),
        }
    }
    assert_eq!(winners, 1, "exactly one independent handle must win CAS");
    assert_eq!(preconditions, 7, "all losing handles must get Precondition");
}

#[tokio::test]
async fn external_os_exclusive_lock_blocks_store_until_released() {
    let dir = TempDir::new().expect("tempdir");
    let store = Arc::new(RawFilesystemExportStore::open(dir.path()).expect("open store"));
    let lock_file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.path().join(LOCK_FILE_NAME))
        .expect("open lock file");
    lock_file.lock().expect("acquire external exclusive lock");

    let p = ObjectPath::parse("locked/file.txt").expect("path");
    let s = Arc::clone(&store);
    let p_clone = p.clone();
    let put_task = tokio::spawn(async move {
        s.put(
            &p_clone,
            Bytes::from_static(b"after-unlock"),
            PutMode::Create,
        )
        .await
    });

    // While the external OS lock is held, the file must not appear.
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(
        !dir.path().join("locked/file.txt").exists(),
        "put must wait for external OS lock release"
    );

    drop(lock_file);
    tokio::time::timeout(Duration::from_secs(5), put_task)
        .await
        .expect("put completes after unlock")
        .expect("join")
        .expect("put succeeds");
    assert_eq!(
        fs::read(dir.path().join("locked/file.txt")).expect("read file"),
        b"after-unlock"
    );
}

#[test]
fn publish_create_stages_temp_file_and_supports_hardlink_fallback_without_partial_files() {
    let dir = TempDir::new().expect("tempdir");
    let dest = dir.path().join("v1.metadata.json");
    let path = ObjectPath::parse("v1.metadata.json").expect("path");

    // 1. Simulate Unsupported hard_link when dest does not exist: falls back to atomic rename.
    let tmp = stage_temp_file(dir.path(), br#"{"format-version":2}"#).expect("stage");
    assert!(!dest.exists(), "staging must not create dest prematurely");
    publish_create_with(&tmp, &dest, &path, |_, _| {
        Err(std::io::Error::from(ErrorKind::Unsupported))
    })
    .expect("fallback publish succeeds");
    assert!(!tmp.exists(), "temp file must be moved away");
    assert_eq!(fs::read(&dest).expect("read"), br#"{"format-version":2}"#);

    // 2. Simulate Unsupported hard_link when dest already exists: returns AlreadyExists, preserves dest.
    let tmp2 = stage_temp_file(dir.path(), b"corrupt-overwrite").expect("stage2");
    let err = publish_create_with(&tmp2, &dest, &path, |_, _| {
        Err(std::io::Error::from(ErrorKind::Unsupported))
    })
    .expect_err("must reject existing dest");
    assert!(matches!(err, StoreError::AlreadyExists(_)));
    assert!(!tmp2.exists(), "temp file must be cleaned up on rejection");
    assert_eq!(fs::read(&dest).expect("read"), br#"{"format-version":2}"#);

    // 3. Simulate I/O failure during publish: leaves neither dest nor temp file behind.
    let dest2 = dir.path().join("v2.metadata.json");
    let path2 = ObjectPath::parse("v2.metadata.json").expect("path2");
    let tmp3 = stage_temp_file(dir.path(), b"partial-candidate").expect("stage3");
    let err = publish_create_with(&tmp3, &dest2, &path2, |_, _| {
        Err(std::io::Error::other("injected link failure"))
    })
    .expect_err("must propagate failure");
    assert!(matches!(err, StoreError::Unavailable(_)));
    assert!(!dest2.exists(), "failed publish must leave no file at dest");
    assert!(!tmp3.exists(), "failed publish must clean up temp file");
}

#[tokio::test]
async fn dir_sync_failure_after_publish_returns_indeterminate() {
    let dir = TempDir::new().expect("tempdir");
    let store = RawFilesystemExportStore::open(dir.path()).expect("open store");
    store.inner.fail_dir_sync.store(true, Ordering::Relaxed);
    let path = ObjectPath::parse("metadata/v1.metadata.json").expect("path");

    let err = store
        .put(&path, Bytes::from_static(b"{}"), PutMode::Create)
        .await
        .expect_err("dir sync failure after publish must return Indeterminate");
    assert!(matches!(err, StoreError::Indeterminate(_)));

    // While ancestor dir sync still fails, head/get must NOT confirm durability.
    assert!(matches!(
        store.head(&path).await,
        Err(StoreError::Unavailable(_))
    ));
    assert!(matches!(
        store.get(&path, None).await,
        Err(StoreError::Unavailable(_))
    ));

    // Once dir sync succeeds again, head/get flush ancestor dirs and confirm the object.
    store.inner.fail_dir_sync.store(false, Ordering::Relaxed);
    let meta = store.head(&path).await.expect("published object readable");
    assert_eq!(meta.size, 2);
    let obj = store
        .get(&path, None)
        .await
        .expect("published object body readable");
    assert_eq!(obj.bytes, Bytes::from_static(b"{}"));
    assert_eq!(obj.token, meta.token);
}

#[tokio::test]
async fn list_child_objects_page_and_list_are_prefix_scoped_and_hide_internal_files() {
    let dir = TempDir::new().expect("tempdir");
    let store = RawFilesystemExportStore::open(dir.path()).expect("open store");

    let p_a1 = ObjectPath::parse("table_a/metadata/v1.metadata.json").expect("p");
    let p_a2 = ObjectPath::parse("table_a/metadata/v2.metadata.json").expect("p");
    let p_nested = ObjectPath::parse("table_a/metadata/sub/extra.json").expect("p");
    let p_b = ObjectPath::parse("table_b/data/big.parquet").expect("p");
    for (p, body) in [
        (&p_a1, b"1".as_slice()),
        (&p_a2, b"2".as_slice()),
        (&p_nested, b"3".as_slice()),
        (&p_b, b"4".as_slice()),
    ] {
        store
            .put(p, Bytes::copy_from_slice(body), PutMode::Create)
            .await
            .expect("put");
    }

    // Plant an abandoned temp file inside metadata/ to verify it is hidden.
    fs::write(
        dir.path()
            .join("table_a/metadata/.strata-export-abandoned.tmp"),
        b"junk",
    )
    .expect("plant temp file");

    let meta_prefix = ObjectPath::parse("table_a/metadata").expect("prefix");
    let page = store
        .list_child_objects_page(&meta_prefix, None, NonZeroUsize::new(10).expect("nz"))
        .await
        .expect("shallow page");
    assert_eq!(page.paths, vec![p_a1.clone(), p_a2.clone()]);
    assert!(page.continuation.is_none());

    // Exact object path returns empty for both list and list_child_objects_page (OS6).
    let exact = store.list(Some(&p_a1), None).await.expect("list");
    assert_eq!(exact, Vec::new());
    let all = store.list(None, None).await.expect("list all");
    assert!(
        all.iter()
            .all(|m| !m.path.as_str().contains(".strata-export")),
        "internal lock/temp files must never appear in list"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn symlinks_are_rejected_on_direct_ops_and_not_followed_in_list() {
    use std::os::unix::fs::symlink;

    let outside = TempDir::new().expect("outside tempdir");
    fs::write(outside.path().join("secret.txt"), b"outside-secret").expect("write secret");

    let dir = TempDir::new().expect("store tempdir");
    let store = RawFilesystemExportStore::open(dir.path()).expect("open store");
    let legit = ObjectPath::parse("table/metadata/v1.json").expect("path");
    store
        .put(&legit, Bytes::from_static(b"{}"), PutMode::Create)
        .await
        .expect("put legit");

    // Symlink cycle and symlink escape under root.
    symlink(dir.path(), dir.path().join("loop_dir")).expect("loop symlink");
    symlink(outside.path(), dir.path().join("escape_dir")).expect("escape symlink");
    symlink(
        outside.path().join("secret.txt"),
        dir.path().join("table/metadata/escape.json"),
    )
    .expect("file symlink");

    // Recursive list and shallow page must terminate cleanly without escaping or looping.
    let listed = store.list(None, None).await.expect("list with symlinks");
    let paths: Vec<&str> = listed.iter().map(|m| m.path.as_str()).collect();
    assert_eq!(paths, vec!["table/metadata/v1.json"]);

    let meta_prefix = ObjectPath::parse("table/metadata").expect("prefix");
    let page = store
        .list_child_objects_page(&meta_prefix, None, NonZeroUsize::new(10).expect("nz"))
        .await
        .expect("shallow page with symlinks");
    assert_eq!(page.paths, vec![legit]);

    // Direct access through symlinks must be rejected with StoreError::Invalid.
    let escaped_file = ObjectPath::parse("table/metadata/escape.json").expect("p");
    let escaped_dir_file = ObjectPath::parse("escape_dir/secret.txt").expect("p");
    assert!(matches!(
        store.get(&escaped_file, None).await,
        Err(StoreError::Invalid(_))
    ));
    assert!(matches!(
        store.head(&escaped_dir_file).await,
        Err(StoreError::Invalid(_))
    ));
    assert!(matches!(
        store
            .put(&escaped_dir_file, Bytes::from_static(b"x"), PutMode::Create)
            .await,
        Err(StoreError::Invalid(_))
    ));
    assert!(matches!(
        store.delete(&escaped_file).await,
        Err(StoreError::Invalid(_))
    ));
    assert!(matches!(
        store
            .list(Some(&ObjectPath::parse("escape_dir").expect("p")), None)
            .await,
        Err(StoreError::Invalid(_))
    ));
    assert_eq!(
        fs::read(outside.path().join("secret.txt")).expect("secret intact"),
        b"outside-secret"
    );

    // Symlink lock file must be rejected by open.
    let bad_dir = TempDir::new().expect("bad tempdir");
    symlink(
        outside.path().join("secret.txt"),
        bad_dir.path().join(LOCK_FILE_NAME),
    )
    .expect("symlink lock");
    assert!(RawFilesystemExportStore::open(bad_dir.path()).is_err());
}

#[cfg(unix)]
#[tokio::test]
async fn symlink_store_root_canonicalizes_for_list_and_resists_retargeting() {
    use std::os::unix::fs::symlink;

    let base = TempDir::new().expect("base tempdir");
    let real_root = base.path().join("real-root");
    let other_root = base.path().join("other-root");
    fs::create_dir_all(&real_root).expect("create real_root");
    fs::create_dir_all(&other_root).expect("create other_root");

    let link_root = base.path().join("lake-current");
    symlink(&real_root, &link_root).expect("create symlink root");

    let store = RawFilesystemExportStore::open(&link_root).expect("open via symlink root");
    let p1 = ObjectPath::parse("table/metadata/v1.json").expect("p1");
    store
        .put(&p1, Bytes::from_static(b"{\"v\":1}"), PutMode::Create)
        .await
        .expect("put via symlink root");

    assert_eq!(
        store.get(&p1, None).await.expect("get").bytes,
        Bytes::from_static(b"{\"v\":1}")
    );
    let all = store.list(None, None).await.expect("list(None, None)");
    let listed: Vec<&str> = all.iter().map(|m| m.path.as_str()).collect();
    assert_eq!(listed, vec!["table/metadata/v1.json"]);

    // Repointing the external symlink mid-run must not retarget the open store or lock file.
    fs::remove_file(&link_root).expect("remove symlink");
    symlink(&other_root, &link_root).expect("repoint symlink");

    let p2 = ObjectPath::parse("table/metadata/v2.json").expect("p2");
    store
        .put(&p2, Bytes::from_static(b"{\"v\":2}"), PutMode::Create)
        .await
        .expect("put after symlink repoint");
    assert!(real_root.join("table/metadata/v2.json").is_file());
    assert!(!other_root.join("table/metadata/v2.json").exists());
    assert!(!other_root.join(LOCK_FILE_NAME).exists());
}
