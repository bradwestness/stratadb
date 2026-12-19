use strata_node::doc::PutRequest;
use strata_server::env::{ConfiguredLogDevice, ServerEnv};
use strata_substrate::{DurabilityClass, LogDevice, LogEntry, LogError, ReplicaMeta};

use super::*;

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn heartbeat_advertises_acknowledged_put_during_the_next_local_append() {
    let dir = TempDir::new().unwrap();
    let (owner, follower) = start_rf2_pair(&dir).await;
    let parked = park_heartbeat(&owner, &follower).await;
    let key = str_key(&["tenant", "heartbeat"]);
    let put = v1::PutRequest {
        keyspace: Some(ks_ref("default", "orders")),
        key: Some(key.clone()),
        json: Bytes::from_static(br#"{"value":1}"#),
        ..Default::default()
    };
    let mut writer = StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap();
    let first = writer.put(put).await.unwrap().into_inner().version.unwrap();
    let follower_replica = follower.context().replica.as_ref().unwrap();
    assert!(follower_replica.commit_index().await < LogPosition(first.position));

    let gated = GateAppend {
        env: Arc::clone(owner.env()),
        log: HeldAppend {
            env: Arc::clone(owner.env()),
            started: Notify::new(),
            release: Notify::new(),
        },
    };
    let handle = owner.context().owner_store().await.unwrap();
    let mut store = handle.lock().await;
    let mut reader = StrataDataClient::connect(follower.endpoint_uri())
        .await
        .unwrap();
    {
        let append = store.put(
            &gated,
            PutRequest {
                key: strata_keys::encode_tuple(&[
                    strata_keys::KeyElement::str("tenant"),
                    strata_keys::KeyElement::str("heartbeat"),
                ])
                .unwrap(),
                json: Bytes::from_static(br#"{"value":2}"#),
                if_version: None,
                if_not_exists: false,
                idempotency_key: None,
            },
        );
        tokio::pin!(append);
        tokio::select! {
            biased;
            result = &mut append => panic!("second append reached completion: {result:?}"),
            result = tokio::time::timeout(Duration::from_secs(2), gated.log.started.notified()) => result.unwrap(),
        }
        drop(parked);
        let read = get_at(&mut reader, &key, first.position).await;
        assert_eq!(read.document.unwrap().version, Some(first));
        gated.log.release.notify_one();
        append.await.unwrap();
    }
    drop(store);
    drop(handle);
    drop(gated);
    owner.shutdown().await.unwrap();
    follower.shutdown().await.unwrap();
}

async fn park_heartbeat(owner: &RunningNode, follower: &RunningNode) -> tokio::net::TcpStream {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let transport = owner.env().transport();
    transport
        .set_peer_addr("node-2".into(), &listener.local_addr().unwrap().to_string())
        .unwrap();
    let (connection, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    transport
        .set_peer_addr("node-2".into(), &follower.endpoint_uri())
        .unwrap();
    connection
}

struct GateAppend {
    env: Arc<ServerEnv>,
    log: HeldAppend,
}

impl Env for GateAppend {
    type PrimaryStore = <ServerEnv as Env>::PrimaryStore;
    type Log = HeldAppend;
    type PeerTransport = <ServerEnv as Env>::PeerTransport;
    type EnvClock = <ServerEnv as Env>::EnvClock;
    type Rng = <ServerEnv as Env>::Rng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        self.env.primary_store()
    }

    fn log_device(&self) -> Option<&Self::Log> {
        Some(&self.log)
    }

    fn transport(&self) -> &Self::PeerTransport {
        self.env.transport()
    }

    fn clock(&self) -> &Self::EnvClock {
        self.env.clock()
    }

    fn local_node_epoch(&self, node_id: &str) -> Option<std::num::NonZeroU64> {
        self.env.local_node_epoch(node_id)
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        self.env.with_rng(f)
    }
}

struct HeldAppend {
    env: Arc<ServerEnv>,
    started: Notify,
    release: Notify,
}

impl HeldAppend {
    fn underlying(&self) -> &ConfiguredLogDevice {
        self.env.log_device().unwrap()
    }
}

impl LogDevice for HeldAppend {
    fn durability(&self) -> DurabilityClass {
        self.underlying().durability()
    }

    async fn append(
        &self,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        if !entries.is_empty() {
            self.started.notify_one();
            self.release.notified().await;
        }
        self.underlying().append(truncate_after, entries).await
    }

    async fn reset(&self, base: LogPoint) -> Result<(), LogError> {
        self.underlying().reset(base).await
    }

    async fn read(&self, from: LogPosition, max: usize) -> Result<Vec<LogEntry>, LogError> {
        self.underlying().read(from, max).await
    }

    async fn trim_before(&self, position: LogPosition) -> Result<(), LogError> {
        self.underlying().trim_before(position).await
    }

    async fn save_meta(&self, meta: &ReplicaMeta) -> Result<(), LogError> {
        self.underlying().save_meta(meta).await
    }

    async fn load_meta(&self) -> Result<Option<ReplicaMeta>, LogError> {
        self.underlying().load_meta().await
    }
}
