#![cfg(target_os = "linux")]

use std::fs::{self, DirBuilder};
use std::os::unix::fs::{DirBuilderExt, symlink};
use std::path::Path;

use bytes::Bytes;
use strata_host::NodeJournal;
use strata_node::TierProfile;
use strata_proto::v1;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::{LogAdapterKind, RunningNode, ServerConfig, boot_node, dev_config};
use strata_substrate::{DurabilityClass, Env, LogDevice, LogError};
use tempfile::TempDir;

fn config(dir: &Path, adapter: LogAdapterKind, partition: &str) -> ServerConfig {
    let mut cfg = dev_config("shared-journal-node".into(), "local".into(), dir, false);
    let journal = cfg.substrate.log.as_mut().unwrap();
    journal.adapter = adapter;
    journal.path = dir.join("node-data").join("journal");
    cfg.network.listen_addr = "127.0.0.1:0".into();
    cfg.network.partition_id = partition.into();
    cfg
}

fn keyspace() -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: "default".into(),
        keyspace: "default".into(),
    }
}

fn key() -> v1::TupleKey {
    v1::TupleKey {
        components: vec![v1::KeyValue {
            value: Some(v1::key_value::Value::StringValue(
                "shared-journal-key".into(),
            )),
        }],
    }
}

fn put() -> v1::PutRequest {
    v1::PutRequest {
        keyspace: Some(keyspace()),
        key: Some(key()),
        json: Bytes::from_static(br#"{"count":4}"#),
        idempotency_key: "shared-journal-put".into(),
        ..v1::PutRequest::default()
    }
}

#[tokio::test]
async fn full_profile_serves_durable_data_from_the_shared_journal() {
    for (adapter, partition) in [
        (LogAdapterKind::SharedLocalFile, "p0"),
        (LogAdapterKind::SharedVolumeFile, "00000000000000ff"),
    ] {
        let dir = TempDir::new().unwrap();
        let node = RunningNode::start(config(dir.path(), adapter, partition))
            .await
            .unwrap();
        let mut client = StrataDataClient::connect(node.endpoint_uri())
            .await
            .unwrap();
        let written = client.put(put()).await.unwrap().into_inner();
        assert!(!written.deduplicated);
        let version = written.version.unwrap();
        node.shutdown().await.unwrap();

        let journal_dir = dir.path().join("node-data").join("journal");
        assert!(journal_dir.join("seg-000000000001.open").is_file());
        let alias = dir.path().join("journal-alias");
        symlink(journal_dir, &alias).unwrap();
        let mut restart = config(dir.path(), adapter, partition);
        restart.substrate.log.as_mut().unwrap().path = alias;
        let node = RunningNode::start(restart).await.unwrap();
        let mut client = StrataDataClient::connect(node.endpoint_uri())
            .await
            .unwrap();
        let document = client
            .get(v1::GetRequest {
                keyspace: Some(keyspace()),
                key: Some(key()),
                consistency: v1::ReadConsistency::Linearizable as i32,
            })
            .await
            .unwrap()
            .into_inner()
            .document
            .unwrap();
        assert_eq!(document.json.as_ref(), br#"{"count":4}"#);
        assert_eq!(document.version, Some(version));
        let duplicate = client.put(put()).await.unwrap().into_inner();
        assert!(duplicate.deduplicated);
        assert_eq!(duplicate.version, Some(version));
        node.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn bound_shared_adapter_rejects_missing_promises_on_restart() {
    let dir = TempDir::new().unwrap();
    let node = RunningNode::start(config(dir.path(), LogAdapterKind::SharedVolumeFile, "p0"))
        .await
        .unwrap();
    let mut client = StrataDataClient::connect(node.endpoint_uri())
        .await
        .unwrap();
    assert!(
        client
            .put(put())
            .await
            .unwrap()
            .into_inner()
            .version
            .is_some()
    );
    node.shutdown().await.unwrap();

    let mut cfg = config(dir.path(), LogAdapterKind::SharedVolumeFile, "p0");
    let log = cfg.substrate.log.as_mut().unwrap();
    let promises = log.path.join("promises");
    assert!(promises.join("00000000000000000000.bin").is_file());
    let saved = dir.path().join("saved-promises");
    fs::rename(&promises, &saved).unwrap();
    let alias = dir.path().join("journal-alias");
    symlink(&log.path, &alias).unwrap();
    let configured_promises = alias.join("promises");
    log.path = alias;

    let error = boot_node(&cfg)
        .err()
        .expect("missing promises must fail startup");
    assert!(
        matches!(error.downcast_ref::<LogError>(), Some(LogError::Corrupt(message))
        if message.contains(configured_promises.to_str().unwrap()))
    );
    assert!(!promises.exists());
    let unused_slot = config(
        dir.path(),
        LogAdapterKind::SharedVolumeFile,
        "0000000000000001",
    );
    assert!(matches!(
        boot_node(&unused_slot).err().unwrap().downcast_ref::<LogError>(),
        Some(LogError::Corrupt(message)) if message.contains(promises.to_str().unwrap())
    ));
    assert!(matches!(
        NodeJournal::open(promises.parent().unwrap(), 1024),
        Err(LogError::Corrupt(message)) if message.contains(promises.to_str().unwrap())
    ));
    assert!(!promises.exists());
    assert!(
        !promises
            .parent()
            .unwrap()
            .join("partition-00000000000000000001.id")
            .exists()
    );
    fs::rename(saved, promises).unwrap();
    assert!(boot_node(&cfg).is_ok());
}

#[tokio::test]
async fn bound_shared_adapter_rejects_a_missing_slot_promise_after_a_confirmed_write() {
    let dir = TempDir::new().unwrap();
    let adapter = LogAdapterKind::SharedVolumeFile;
    let node = RunningNode::start(config(dir.path(), adapter, "p0"))
        .await
        .unwrap();
    let mut client = StrataDataClient::connect(node.endpoint_uri())
        .await
        .unwrap();
    let version = client
        .put(put())
        .await
        .unwrap()
        .into_inner()
        .version
        .unwrap();
    node.shutdown().await.unwrap();

    let cfg = config(dir.path(), adapter, "p0");
    let journal = &cfg.substrate.log.as_ref().unwrap().path;
    let promise = journal.join("promises/00000000000000000000.bin");
    let saved = dir.path().join("saved-promise");
    fs::rename(&promise, &saved).unwrap();
    assert!(matches!(
        boot_node(&cfg).err().unwrap().downcast_ref::<LogError>(),
        Some(LogError::Corrupt(message)) if message.contains("missing replica promise")
    ));
    assert!(!promise.exists());

    fs::rename(saved, promise).unwrap();
    let node = RunningNode::start(cfg).await.unwrap();
    let mut client = StrataDataClient::connect(node.endpoint_uri())
        .await
        .unwrap();
    let duplicate = client.put(put()).await.unwrap().into_inner();
    assert!(duplicate.deduplicated);
    assert_eq!(duplicate.version, Some(version));
    node.shutdown().await.unwrap();
}

#[test]
fn bound_journal_without_segment_files_is_rejected_by_both_adapters() {
    let dir = TempDir::new().unwrap();
    let shared = config(dir.path(), LogAdapterKind::SharedVolumeFile, "p0");
    let journal = &shared.substrate.log.as_ref().unwrap().path;
    drop(boot_node(&shared).unwrap());

    let active = journal.join("seg-000000000001.open");
    let marker = journal.join("seg-000000000001.end");
    fs::remove_file(&active).unwrap();
    for remove_marker in [false, true] {
        if remove_marker {
            fs::remove_file(&marker).unwrap();
        }
        assert!(matches!(
            boot_node(&shared).err().unwrap().downcast_ref::<LogError>(),
            Some(LogError::Corrupt(message)) if message.contains(journal.to_str().unwrap())
        ));
        assert!(!active.exists());
    }
    assert!(!marker.exists());

    let legacy = config(dir.path(), LogAdapterKind::LocalFile, "p0");
    assert!(matches!(
        boot_node(&legacy).err().unwrap().downcast_ref::<LogError>(),
        Some(LogError::Corrupt(message)) if message.contains("partition-00000000000000000000.id")
    ));
    assert!(!journal.join("seg-000000000001.log").exists());
}

#[test]
fn shared_adapter_rejects_a_distinct_partition_name_at_the_same_slot() {
    let dir = TempDir::new().unwrap();
    let node = boot_node(&config(dir.path(), LogAdapterKind::SharedLocalFile, "p0")).unwrap();
    assert_eq!(
        node.env().log_device().unwrap().durability(),
        DurabilityClass::Node
    );
    drop(node);

    let conflicting = config(
        dir.path(),
        LogAdapterKind::SharedVolumeFile,
        "0000000000000000",
    );
    assert!(matches!(
        boot_node(&conflicting),
        Err(error) if format!("{error:#}").contains("partition binding does not match")
    ));

    let matching = config(dir.path(), LogAdapterKind::SharedVolumeFile, "p0");
    let node = boot_node(&matching).unwrap();
    assert_eq!(
        node.env().log_device().unwrap().durability(),
        DurabilityClass::Volume
    );
}

#[test]
fn shared_adapter_refuses_to_open_legacy_segments() {
    let dir = TempDir::new().unwrap();
    drop(boot_node(&config(dir.path(), LogAdapterKind::LocalFile, "p0")).unwrap());
    let mixed = config(dir.path(), LogAdapterKind::SharedLocalFile, "p0");
    assert!(boot_node(&mixed).is_err());
    assert!(
        !mixed
            .substrate
            .log
            .unwrap()
            .path
            .join("partition-00000000000000000000.id")
            .exists()
    );
}

#[test]
fn shared_adapter_rejects_a_symlink_at_the_lock_name() {
    let dir = TempDir::new().unwrap();
    let cfg = config(dir.path(), LogAdapterKind::SharedLocalFile, "p0");
    let journal = &cfg.substrate.log.as_ref().unwrap().path;
    fs::create_dir_all(journal).unwrap();
    let staging = journal.join(".shared-journal-staging");
    DirBuilder::new().mode(0o700).create(&staging).unwrap();
    let staged = staging.join("segment");
    let lock = journal.join(".journal.lock");
    symlink(&staged, &lock).unwrap();

    let error = boot_node(&cfg)
        .err()
        .expect("lock symlink must be rejected");
    assert!(
        matches!(error.downcast_ref::<LogError>(), Some(LogError::Corrupt(message))
        if message.contains(lock.to_str().unwrap()))
    );
    assert!(!staged.exists());
    assert_eq!(fs::read_link(lock).unwrap(), staged);
}

#[test]
fn shared_adapter_reports_a_directory_at_the_staging_name_as_corrupt() {
    let dir = TempDir::new().unwrap();
    let mut cfg = config(dir.path(), LogAdapterKind::SharedVolumeFile, "p0");
    let journal = &mut cfg.substrate.log.as_mut().unwrap().path;
    fs::create_dir_all(&*journal).unwrap();
    let staging = journal.join(".shared-journal-staging");
    DirBuilder::new().mode(0o700).create(&staging).unwrap();
    let staged = staging.join("segment");
    fs::create_dir(&staged).unwrap();
    let alias = dir.path().join("journal-alias");
    symlink(&*journal, &alias).unwrap();
    let configured_staged = alias.join(".shared-journal-staging/segment");
    *journal = alias;

    let error = boot_node(&cfg)
        .err()
        .expect("staging directory must be rejected");
    assert!(
        matches!(error.downcast_ref::<LogError>(), Some(LogError::Corrupt(message))
        if message.contains(configured_staged.to_str().unwrap()))
    );
    assert!(staged.is_dir());

    fs::remove_dir(staged).unwrap();
    assert!(boot_node(&cfg).is_ok());
}

#[test]
fn shared_adapter_requires_the_full_profile() {
    let dir = TempDir::new().unwrap();
    let mut cfg = config(dir.path(), LogAdapterKind::SharedLocalFile, "p0");
    cfg.node.default_profile = TierProfile::Object;
    assert!(matches!(
        boot_node(&cfg),
        Err(error) if error.to_string().contains("requires the full tier profile")
    ));
    assert!(!cfg.substrate.log.unwrap().path.exists());
}
