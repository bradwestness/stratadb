//! Live HTTP/2 gRPC test for `StrataFeed::{Checkpoint, GetCheckpoints}` and
//! `Subscribe(from_checkpoint = true)` resuming strictly after persisted checkpoints.

use bytes::Bytes;
use strata_proto::v1;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::strata_feed_client::StrataFeedClient;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use tempfile::TempDir;
use tokio_stream::StreamExt;

fn ks_ref() -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: "default".to_owned(),
        keyspace: "default".to_owned(),
    }
}

fn str_key(parts: &[&str]) -> v1::TupleKey {
    v1::TupleKey {
        components: parts
            .iter()
            .map(|p| v1::KeyValue {
                value: Some(v1::key_value::Value::StringValue((*p).to_owned())),
            })
            .collect(),
    }
}

#[tokio::test]
async fn live_feed_checkpoint_and_subscribe_from_checkpoint_resumes_cleanly() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("cp-1".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect data");
    let mut feed = StrataFeedClient::connect(node.endpoint_uri())
        .await
        .expect("connect feed");

    let mut versions = Vec::new();
    for i in 1..=4 {
        let resp = data
            .put(v1::PutRequest {
                keyspace: Some(ks_ref()),
                key: Some(str_key(&[&format!("k{i}")])),
                json: Bytes::from(format!(r#"{{"i":{i}}}"#)),
                ..v1::PutRequest::default()
            })
            .await
            .expect("put")
            .into_inner();
        versions.push(resp.version.expect("version"));
    }

    // Persist checkpoint at the 2nd document's version.
    let cp_resp = feed
        .checkpoint(v1::CheckpointRequest {
            keyspace: Some(ks_ref()),
            consumer_group: "cg_cp".to_owned(),
            cursors: vec![v1::FeedCursor {
                partition_id: "p0".to_owned(),
                epoch: versions[1].epoch,
                position: versions[1].position,
            }],
        })
        .await
        .expect("checkpoint")
        .into_inner();
    assert_eq!(cp_resp.updated_count, 1);

    let fetched = feed
        .get_checkpoints(v1::GetCheckpointsRequest {
            keyspace: Some(ks_ref()),
            consumer_group: "cg_cp".to_owned(),
        })
        .await
        .expect("get_checkpoints")
        .into_inner();
    assert_eq!(fetched.cursors.len(), 1);
    assert_eq!(fetched.cursors[0].position, versions[1].position);

    // Subscribe with from_checkpoint = true -> receives strictly docs 3 and 4!
    let mut stream = feed
        .subscribe(v1::SubscribeRequest {
            keyspace: Some(ks_ref()),
            consumer_group: "cg_cp".to_owned(),
            partition_id: "p0".to_owned(),
            start_from: Some(v1::subscribe_request::StartFrom::FromCheckpoint(true)),
            max_batch_size: 32,
        })
        .await
        .expect("subscribe from checkpoint")
        .into_inner();

    let mut payloads = Vec::new();
    while payloads.len() < 2 {
        let item = stream.next().await.expect("item").expect("ok");
        if let Some(v1::subscribe_item::Item::Change(ch)) = item.item
            && let Some(v1::change_event::Kind::Upsert(u)) = ch.kind
        {
            payloads.push(u.new_json);
        }
    }
    assert_eq!(
        payloads,
        vec![
            Bytes::from_static(br#"{"i":3}"#),
            Bytes::from_static(br#"{"i":4}"#),
        ]
    );

    node.shutdown().await.expect("shutdown");
}
