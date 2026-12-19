use std::io::{ErrorKind, Read};

use strata_host::FilesystemObjectStore;
use strata_node::sst::{SstStoreError, manifest::ManifestError};
use strata_substrate::Clock;

use super::*;

#[tokio::test]
async fn reclaimed_startup_reports_a_file_in_the_manifest_directory_path() {
    assert_corrupt_manifest_layout(false).await;
}

#[tokio::test]
async fn reclaimed_startup_reports_a_directory_at_the_manifest_object_path() {
    assert_corrupt_manifest_layout(true).await;
}

async fn assert_corrupt_manifest_layout(directory_at_object: bool) {
    let dir = tempfile::tempdir().unwrap();
    let fixture = Fixture::new(Duration::from_secs(301), false).await;
    let env = fixture
        .reopen_without_activation(dir.path(), &fixture.context.encode())
        .await;
    let root = dir.path().join("store");
    let store = FilesystemObjectStore::open(&root).unwrap();
    let head = head_path(PARTITION).unwrap();
    let object = env.primary_store().get(&head, None).await.unwrap();
    store
        .put(&head, object.bytes, PutMode::Create)
        .await
        .unwrap();
    let path = ManifestScope::new(NonZeroU64::MIN, PARTITION)
        .unwrap()
        .manifest_path(NonZeroU64::MIN)
        .unwrap();
    let file = root.join("objects").join(format!("{path}@obj"));
    let os_error = if directory_at_object {
        std::fs::create_dir_all(&file).unwrap();
        let error = std::fs::File::open(&file)
            .unwrap()
            .read_exact(&mut [0])
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::IsADirectory);
        error
    } else {
        let parent = file.parent().unwrap();
        std::fs::create_dir_all(parent.parent().unwrap()).unwrap();
        std::fs::write(parent, b"expected to be a directory").unwrap();
        let error = std::fs::File::open(&file).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotADirectory);
        error
    };
    let env = env.with_store(store);
    let replica = ReplicaState::open(PARTITION, &env.log).await.unwrap();
    let start = env.clock.now();
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        ReclaimedJournalStartup::prepare(&env, &replica),
    )
    .await
    .expect("startup retried a permanent error with the metadata clock stopped");
    assert!(matches!(
        result,
        Err(DocError::BaseStore(SstStoreError::Metadata(ManifestError::Store(
            StoreError::Corrupt { path: failed, reason }
        )))) if failed == path && reason.contains(&os_error.to_string())
    ));
    assert_eq!(env.clock.now(), start);
    assert_eq!(replica.commit_index().await, LogPosition(0));
}
