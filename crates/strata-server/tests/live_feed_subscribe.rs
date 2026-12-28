//! Live HTTP/2 gRPC end-to-end test for `StrataFeed::Subscribe` covering historical replay,
//! exact delete before-images (`I14`), live tailing, and `PartitionSealed` lineage events (`I8`).

use bytes::Bytes;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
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

async fn seed_history(
    admin: &mut StrataAdminClient<tonic::transport::Channel>,
    data: &mut StrataDataClient<tonic::transport::Channel>,
) {
    let _ = admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(v1::KeyspaceSpec {
                keyspace: Some(ks_ref()),
                tier_profile: v1::TierProfile::Full as i32,
                key_levels: vec![
                    v1::KeyLevelSpec {
                        name: "tenant".to_owned(),
                        level_type: v1::KeyLevelType::String as i32,
                    },
                    v1::KeyLevelSpec {
                        name: "id".to_owned(),
                        level_type: v1::KeyLevelType::String as i32,
                    },
                ],
                group_depth: 1,
                feed_images: v1::FeedImageMode::NewAndOld as i32,
                ..v1::KeyspaceSpec::default()
            }),
            if_not_exists: true,
        })
        .await
        .expect("create catalog");

    for t in ["t1", "t2", "t3"] {
        data.put(v1::PutRequest {
            keyspace: Some(ks_ref()),
            key: Some(str_key(&[t, "d1"])),
            json: Bytes::from(format!(r#"{{"t":"{t}","v":1}}"#)),
            ..v1::PutRequest::default()
        })
        .await
        .expect("put");
    }
    data.put(v1::PutRequest {
        keyspace: Some(ks_ref()),
        key: Some(str_key(&["t1", "d1"])),
        json: Bytes::from_static(br#"{"t":"t1","v":2}"#),
        ..v1::PutRequest::default()
    })
    .await
    .expect("overwrite");
    data.delete(v1::DeleteRequest {
        keyspace: Some(ks_ref()),
        key: Some(str_key(&["t1", "d1"])),
        ..v1::DeleteRequest::default()
    })
    .await
    .expect("delete");
}

async fn verify_history_stream(feed: &mut StrataFeedClient<tonic::transport::Channel>) {
    let mut hist_stream = feed
        .subscribe(v1::SubscribeRequest {
            keyspace: Some(ks_ref()),
            consumer_group: "cg-hist".to_owned(),
            partition_id: "p0".to_owned(),
            start_from: Some(v1::subscribe_request::StartFrom::FromBeginning(true)),
            max_batch_size: 32,
        })
        .await
        .expect("subscribe history")
        .into_inner();

    let mut received = Vec::new();
    while received.len() < 5 {
        let item = hist_stream
            .next()
            .await
            .expect("stream item")
            .expect("ok item");
        if let Some(v1::subscribe_item::Item::Change(ch)) = item.item {
            received.push(ch);
        }
    }
    assert!(matches!(
        received[3].kind.as_ref(),
        Some(v1::change_event::Kind::Upsert(u))
        if u.old_json.as_deref() == Some(br#"{"t":"t1","v":1}"#.as_slice())
            && u.new_json.as_ref() == br#"{"t":"t1","v":2}"#
    ));
    assert!(matches!(
        received[4].kind.as_ref(),
        Some(v1::change_event::Kind::Delete(d))
        if d.old_json.as_ref() == br#"{"t":"t1","v":2}"#
            && d.reason == v1::DeleteReason::Explicit as i32
    ));
}

#[tokio::test]
async fn live_feed_subscribe_streams_history_before_images_live_updates_and_split_seal() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("feed-1".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .expect("connect admin");
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect data");
    let mut feed = StrataFeedClient::connect(node.endpoint_uri())
        .await
        .expect("connect feed");

    seed_history(&mut admin, &mut data).await;
    verify_history_stream(&mut feed).await;

    // 3. Subscribe from_latest, commit one live write, then split p0 -> p1/p2 and verify the
    //    live stream delivers the write strictly followed by PartitionSealed (I8) and closes!
    let mut live_stream = feed
        .subscribe(v1::SubscribeRequest {
            keyspace: Some(ks_ref()),
            consumer_group: "cg-live".to_owned(),
            partition_id: "p0".to_owned(),
            start_from: Some(v1::subscribe_request::StartFrom::FromLatest(true)),
            max_batch_size: 32,
        })
        .await
        .expect("subscribe live")
        .into_inner();

    data.put(v1::PutRequest {
        keyspace: Some(ks_ref()),
        key: Some(str_key(&["t4", "d1"])),
        json: Bytes::from_static(br#"{"t":"t4","v":1}"#),
        ..v1::PutRequest::default()
    })
    .await
    .expect("live put");

    let split_resp = admin
        .split_partition(v1::SplitPartitionRequest {
            keyspace: Some(ks_ref()),
            partition_id: "p0".to_owned(),
            left_child_id: "p1".to_owned(),
            right_child_id: "p2".to_owned(),
            split_key: None,
        })
        .await
        .expect("split")
        .into_inner();

    let mut saw_live_put = false;
    let mut saw_sealed = None;
    while let Some(item) = live_stream.next().await {
        let item = item.expect("live item");
        match item.item {
            Some(v1::subscribe_item::Item::Change(ch)) => {
                assert!(
                    saw_sealed.is_none(),
                    "change delivered after PartitionSealed"
                );
                if let Some(v1::change_event::Kind::Upsert(u)) = ch.kind
                    && u.new_json.as_ref() == br#"{"t":"t4","v":1}"#
                {
                    saw_live_put = true;
                }
            }
            Some(v1::subscribe_item::Item::Sealed(sealed)) => {
                saw_sealed = Some(sealed);
            }
            Some(v1::subscribe_item::Item::Heartbeat(_)) | None => {}
        }
    }
    assert!(saw_live_put);
    let sealed = saw_sealed.expect("expected PartitionSealed lineage marker");
    assert_eq!(sealed.partition_id, "p0");
    assert_eq!(sealed.split_at_position, split_resp.seal_position);
    assert_eq!(sealed.child_partition_ids, vec!["p1", "p2"]);

    node.shutdown().await.expect("shutdown");
}
