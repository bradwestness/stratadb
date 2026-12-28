//! Live HTTP/2 gRPC test verifying gap-free, zero-duplicate `Snapshot -> Subscribe` handoff
//! with portable `CursorSet` tokens while concurrent mutations interleave mid-snapshot.

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_node::feed::{CursorSet, SnapshotHandoffBuilder};
use strata_proto::v1;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::strata_feed_client::StrataFeedClient;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use strata_substrate::LogPosition;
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

async fn apply_interleaved_writes(data: &mut StrataDataClient<tonic::transport::Channel>) {
    // Mutate an already-snapshotted key (k00), an un-snapshotted key (k05), and delete k01!
    data.put(v1::PutRequest {
        keyspace: Some(ks_ref()),
        key: Some(str_key(&["k00"])),
        json: Bytes::from_static(br#"{"v":"updated-during-snapshot"}"#),
        ..v1::PutRequest::default()
    })
    .await
    .expect("update k00");
    data.put(v1::PutRequest {
        keyspace: Some(ks_ref()),
        key: Some(str_key(&["k05"])),
        json: Bytes::from_static(br#"{"v":"updated-ahead-of-snapshot"}"#),
        ..v1::PutRequest::default()
    })
    .await
    .expect("update k05");
    data.delete(v1::DeleteRequest {
        keyspace: Some(ks_ref()),
        key: Some(str_key(&["k01"])),
        ..v1::DeleteRequest::default()
    })
    .await
    .expect("delete k01");
}

async fn drain_handoff_feed(
    feed: &mut StrataFeedClient<tonic::transport::Channel>,
    cursor: &mut CursorSet,
    view: &mut BTreeMap<Bytes, Bytes>,
    sentinel_pos: u64,
) {
    let start_pos = cursor.partitions["p0"];
    let mut feed_stream = feed
        .subscribe(v1::SubscribeRequest {
            keyspace: Some(ks_ref()),
            consumer_group: "cg-handoff".to_owned(),
            partition_id: "p0".to_owned(),
            start_from: Some(v1::subscribe_request::StartFrom::Cursor(v1::FeedCursor {
                partition_id: "p0".to_owned(),
                epoch: 1,
                position: start_pos.0,
            })),
            max_batch_size: 32,
        })
        .await
        .expect("subscribe")
        .into_inner();

    while let Some(item) = feed_stream.next().await {
        let item = item.expect("feed item");
        if let Some(v1::subscribe_item::Item::Change(ch)) = item.item {
            let pos = LogPosition(ch.cursor.as_ref().map_or(0, |c| c.position));
            if cursor.should_deliver("p0", &ch.encoded_key, pos) {
                match ch.kind {
                    Some(v1::change_event::Kind::Upsert(u)) => {
                        view.insert(ch.encoded_key, u.new_json);
                    }
                    Some(v1::change_event::Kind::Delete(_)) => {
                        view.remove(&ch.encoded_key);
                    }
                    None => {}
                }
            }
            cursor.advance("p0", pos);
            if pos.0 >= sentinel_pos {
                break;
            }
        }
    }
}

#[tokio::test]
async fn live_snapshot_to_subscribe_handoff_is_gap_free_under_interleaved_mutations() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("snap-1".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect data");
    let mut feed = StrataFeedClient::connect(node.endpoint_uri())
        .await
        .expect("connect feed");

    for i in 0..6 {
        data.put(v1::PutRequest {
            keyspace: Some(ks_ref()),
            key: Some(str_key(&[&format!("k{i:02}")])),
            json: Bytes::from(format!(r#"{{"v":"init-{i}"}}"#)),
            ..v1::PutRequest::default()
        })
        .await
        .expect("seed put");
    }

    // Stream Snapshot in small batches (2 docs per batch), interleaving mutations after batch 1!
    let mut snap_stream = data
        .snapshot(v1::SnapshotRequest {
            keyspace: Some(ks_ref()),
            partition_id: "p0".to_owned(),
            resume_after: Bytes::new(),
            batch_size: 2,
        })
        .await
        .expect("snapshot")
        .into_inner();

    let mut view: BTreeMap<Bytes, Bytes> = BTreeMap::new();
    let mut handoff = SnapshotHandoffBuilder::new();
    let mut prev_resume: Option<Bytes> = None;
    let mut batch_num = 0;

    while let Some(batch) = snap_stream.next().await {
        let batch = batch.expect("snapshot batch");
        batch_num += 1;
        let snap_pos = LogPosition(batch.snapshot_position.as_ref().map_or(0, |v| v.position));
        for doc in &batch.documents {
            view.insert(doc.encoded_key.clone(), doc.json.clone());
        }
        let last_key = (!batch.resume_after.is_empty()).then_some(batch.resume_after.as_ref());
        handoff.record_batch("p0", prev_resume.as_deref(), last_key, snap_pos, batch.done);
        prev_resume = last_key.map(Bytes::copy_from_slice);

        if batch_num == 1 {
            apply_interleaved_writes(&mut data).await;
        }
    }

    let token = handoff.finish().encode_token().expect("encode token");
    let mut cursor = CursorSet::decode_token(&token).expect("decode token");

    let sentinel = data
        .put(v1::PutRequest {
            keyspace: Some(ks_ref()),
            key: Some(str_key(&["k99"])),
            json: Bytes::from_static(br#"{"v":"sentinel"}"#),
            ..v1::PutRequest::default()
        })
        .await
        .expect("sentinel put")
        .into_inner()
        .version
        .expect("version");

    drain_handoff_feed(&mut feed, &mut cursor, &mut view, sentinel.position).await;

    // Compare reconstructed view against authoritative full Scan of the live partition!
    let scan = data
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref()),
            pattern: Some(v1::KeyPattern {
                components: vec![v1::KeyComponentMatcher {
                    matcher: Some(v1::key_component_matcher::Matcher::Any(true)),
                }],
            }),
            limit: 100,
            consistency: v1::ReadConsistency::Linearizable as i32,
            ..v1::ScanRequest::default()
        })
        .await
        .expect("scan")
        .into_inner();
    let expected: BTreeMap<Bytes, Bytes> = scan
        .documents
        .into_iter()
        .map(|d| (d.encoded_key, d.json))
        .collect();
    assert_eq!(view, expected);
    assert!(!cursor.handoff.contains_key("p0"));

    node.shutdown().await.expect("shutdown");
}
