//! Shared mock gRPC server harness helpers for `strata-client` regression tests.

#![allow(dead_code)]

pub mod feed_mock;
pub mod query_mock;

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use futures::Stream;
use strata_keys::KeyElement;
use strata_proto::{encode_error_detail, v1};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::Status;

pub type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

pub fn make_doc(key: &str, json: &str, pos: u64) -> v1::Document {
    let encoded = strata_keys::encode_tuple(&[KeyElement::str(key)]).expect("encode key");
    v1::Document {
        key: Some(v1::TupleKey {
            components: vec![v1::KeyValue {
                value: Some(v1::key_value::Value::StringValue(key.to_owned())),
            }],
        }),
        encoded_key: encoded,
        json: Bytes::from(json.to_owned()),
        version: Some(v1::DocumentVersion {
            epoch: 1,
            position: pos,
        }),
        updated_at_micros: 1_000,
        expires_at_micros: None,
    }
}

pub fn make_change(pid: &str, epoch: u64, pos: u64, key: &str) -> v1::SubscribeItem {
    let encoded = strata_keys::encode_tuple(&[KeyElement::str(key)]).expect("encode key");
    v1::SubscribeItem {
        item: Some(v1::subscribe_item::Item::Change(v1::ChangeEvent {
            cursor: Some(v1::FeedCursor {
                partition_id: pid.to_owned(),
                epoch,
                position: pos,
            }),
            key: Some(v1::TupleKey {
                components: vec![v1::KeyValue {
                    value: Some(v1::key_value::Value::StringValue(key.to_owned())),
                }],
            }),
            encoded_key: encoded,
            committed_at_micros: 1_000,
            kind: Some(v1::change_event::Kind::Upsert(v1::UpsertEvent {
                old_json: None,
                new_json: Bytes::from(format!(r#"{{"k":"{key}"}}"#)),
                version: Some(v1::DocumentVersion {
                    epoch,
                    position: pos,
                }),
            })),
        })),
    }
}

pub fn make_sealed(pid: &str, pos: u64, children: &[&str]) -> v1::SubscribeItem {
    v1::SubscribeItem {
        item: Some(v1::subscribe_item::Item::Sealed(v1::PartitionSealed {
            partition_id: pid.to_owned(),
            split_at_position: pos,
            child_partition_ids: children.iter().map(|s| (*s).to_owned()).collect(),
        })),
    }
}

pub fn make_heartbeat(pid: &str, epoch: u64, pos: u64) -> v1::SubscribeItem {
    v1::SubscribeItem {
        item: Some(v1::subscribe_item::Item::Heartbeat(v1::FeedCursor {
            partition_id: pid.to_owned(),
            epoch,
            position: pos,
        })),
    }
}

pub fn moved_status(version: u64, partitions: Vec<v1::PartitionRoute>) -> Status {
    let detail = encode_error_detail(&v1::ErrorDetail {
        info: Some(v1::ErrorInfo {
            reason: "MOVED".to_owned(),
            domain: "strata.v1".to_owned(),
            metadata: std::collections::HashMap::new(),
        }),
        detail: Some(v1::error_detail::Detail::Moved(v1::Moved {
            routing_version: version,
            partitions,
        })),
    });
    Status::with_details(tonic::Code::FailedPrecondition, "partition moved", detail)
}

pub fn not_owner_status(owner_node: &str) -> Status {
    let detail = encode_error_detail(&v1::ErrorDetail {
        info: Some(v1::ErrorInfo {
            reason: "NOT_OWNER".to_owned(),
            domain: "strata.v1".to_owned(),
            metadata: std::collections::HashMap::new(),
        }),
        detail: Some(v1::error_detail::Detail::NotOwner(v1::NotOwner {
            owner_node: owner_node.to_owned(),
            replica_hints: Vec::new(),
        })),
    });
    Status::with_details(tonic::Code::FailedPrecondition, "not owner", detail)
}

pub fn position_expired_status(earliest: u64) -> Status {
    let detail = encode_error_detail(&v1::ErrorDetail {
        info: Some(v1::ErrorInfo {
            reason: "POSITION_EXPIRED".to_owned(),
            domain: "strata.v1".to_owned(),
            metadata: std::collections::HashMap::new(),
        }),
        detail: Some(v1::error_detail::Detail::PositionExpired(
            v1::PositionExpired {
                earliest_available: earliest,
            },
        )),
    });
    Status::with_details(tonic::Code::OutOfRange, "position expired", detail)
}

pub fn encoded_str(s: &str) -> Bytes {
    if s.is_empty() {
        Bytes::new()
    } else {
        strata_keys::encode_tuple(&[KeyElement::str(s)]).expect("encode str")
    }
}

pub fn route(pid: &str, start: &str, end: &str, owner: &str) -> v1::PartitionRoute {
    v1::PartitionRoute {
        partition_id: pid.to_owned(),
        start_key: encoded_str(start),
        end_key: encoded_str(end),
        epoch: 1,
        owner_node_id: String::new(),
        owner_addr: owner.to_owned(),
        owner_zone: String::new(),
        replica_addrs: Vec::new(),
        replica_zones: Vec::new(),
        sealed: false,
        child_partition_ids: Vec::new(),
    }
}

pub async fn spawn_counting_server<A, D, F>(
    admin: A,
    data: D,
    feed: F,
) -> (String, Arc<AtomicUsize>, oneshot::Sender<()>)
where
    A: v1::strata_admin_server::StrataAdmin,
    D: v1::strata_data_server::StrataData,
    F: v1::strata_feed_server::StrataFeed,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let accepts = Arc::new(AtomicUsize::new(0));
    let accepts_cl = Arc::clone(&accepts);
    let incoming = futures::stream::unfold(listener, move |l| {
        let cnt = Arc::clone(&accepts_cl);
        async move {
            let res = l.accept().await.map(|(s, _)| {
                cnt.fetch_add(1, Ordering::SeqCst);
                s
            });
            Some((res, l))
        }
    });
    let (tx, rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(v1::strata_admin_server::StrataAdminServer::new(admin))
            .add_service(v1::strata_data_server::StrataDataServer::new(data))
            .add_service(v1::strata_feed_server::StrataFeedServer::new(feed))
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = rx.await;
            })
            .await;
    });
    (format!("http://{addr}"), accepts, tx)
}
