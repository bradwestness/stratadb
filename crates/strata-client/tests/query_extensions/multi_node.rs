//! Multi-node partitioned `StrataClient::aggregate` scatter-merge and live split rebuild tests.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use strata_proto::v1;
use strata_proto::v1::strata_data_server::{StrataData, StrataDataServer};
use stratadb_client::{
    AggregateOp, AggregateOptions, AggregateScalar, AggregateSpec, ClientConfig, KeyPattern,
    KeyspaceRef, StrataClient,
};
use tokio::net::TcpListener;
use tokio::sync::{RwLock, oneshot};
use tonic::{Request, Response, Status};

use super::common::{BoxStream, moved_status, route};

type RouteList = Arc<RwLock<(u64, Vec<v1::PartitionRoute>)>>;

struct MultiNodeAggMock {
    hosted: Vec<String>,
    routes: RouteList,
    unscoped_hits: Arc<AtomicUsize>,
    scoped_hits: Arc<AtomicUsize>,
    split_once_on_p1: Arc<AtomicBool>,
    split_routes: RouteList,
}

fn int_val(i: i64, sample_count: u64) -> v1::AggregateValue {
    v1::AggregateValue {
        value: Some(v1::aggregate_value::Value::IntValue(i)),
        sample_count,
    }
}

fn float_val(f: f64, sample_count: u64) -> v1::AggregateValue {
    v1::AggregateValue {
        value: Some(v1::aggregate_value::Value::FloatValue(f)),
        sample_count,
    }
}

fn make_bucket(
    group: &str,
    matched_docs: u64,
    sum: i64,
    min_v: v1::AggregateValue,
    max_v: v1::AggregateValue,
    avg: (f64, u64),
) -> v1::AggregateBucket {
    let mut values = HashMap::new();
    values.insert(
        "n".to_owned(),
        int_val(matched_docs.cast_signed(), matched_docs),
    );
    values.insert("sum_p".to_owned(), int_val(sum, avg.1));
    values.insert("min_p".to_owned(), min_v);
    values.insert("max_p".to_owned(), max_v);
    values.insert("avg_p".to_owned(), float_val(avg.0, avg.1));
    v1::AggregateBucket {
        group_values: vec![group.to_owned()],
        values,
        matched_docs,
    }
}

fn partition_response(pid: &str) -> v1::AggregateResponse {
    match pid {
        "p0" => v1::AggregateResponse {
            buckets: vec![make_bucket(
                "electronics",
                2,
                100,
                int_val(100, 1),
                int_val(100, 1),
                (100.0, 1),
            )],
            total_matched_docs: 2,
            filter_errors: 1,
            metrics: Some(v1::QueryMetrics {
                keys_examined: 10,
                docs_returned: 2,
                seeks: 1,
                ..v1::QueryMetrics::default()
            }),
        },
        "p1" => v1::AggregateResponse {
            buckets: vec![
                make_bucket(
                    "electronics",
                    3,
                    600,
                    float_val(50.5, 1),
                    int_val(350, 1),
                    (200.0, 3),
                ),
                make_bucket("home", 1, 40, int_val(40, 1), int_val(40, 1), (40.0, 1)),
            ],
            total_matched_docs: 4,
            filter_errors: 0,
            metrics: Some(v1::QueryMetrics {
                keys_examined: 20,
                docs_returned: 4,
                seeks: 2,
                ..v1::QueryMetrics::default()
            }),
        },
        "p1a" => v1::AggregateResponse {
            buckets: vec![make_bucket(
                "electronics",
                2,
                400,
                float_val(50.5, 1),
                int_val(250, 1),
                (200.0, 2),
            )],
            total_matched_docs: 2,
            filter_errors: 0,
            metrics: None,
        },
        "p1b" => v1::AggregateResponse {
            buckets: vec![
                make_bucket(
                    "electronics",
                    1,
                    200,
                    int_val(200, 1),
                    int_val(350, 1),
                    (200.0, 1),
                ),
                make_bucket("home", 1, 40, int_val(40, 1), int_val(40, 1), (40.0, 1)),
            ],
            total_matched_docs: 2,
            filter_errors: 0,
            metrics: None,
        },
        _ => v1::AggregateResponse::default(),
    }
}

#[tonic::async_trait]
impl StrataData for MultiNodeAggMock {
    type GetManyStream = BoxStream<v1::GetManyItem>;
    type SnapshotStream = BoxStream<v1::SnapshotBatch>;

    async fn get(&self, _: Request<v1::GetRequest>) -> Result<Response<v1::GetResponse>, Status> {
        Err(Status::unimplemented("get"))
    }
    async fn put(&self, _: Request<v1::PutRequest>) -> Result<Response<v1::PutResponse>, Status> {
        Err(Status::unimplemented("put"))
    }
    async fn patch(
        &self,
        _: Request<v1::PatchRequest>,
    ) -> Result<Response<v1::PatchResponse>, Status> {
        Err(Status::unimplemented("patch"))
    }
    async fn delete(
        &self,
        _: Request<v1::DeleteRequest>,
    ) -> Result<Response<v1::DeleteResponse>, Status> {
        Err(Status::unimplemented("delete"))
    }
    async fn delete_range(
        &self,
        _: Request<v1::DeleteRangeRequest>,
    ) -> Result<Response<v1::DeleteRangeResponse>, Status> {
        Err(Status::unimplemented("delete_range"))
    }
    async fn batch(
        &self,
        _: Request<v1::BatchRequest>,
    ) -> Result<Response<v1::BatchResponse>, Status> {
        Err(Status::unimplemented("batch"))
    }
    async fn scan(
        &self,
        _: Request<v1::ScanRequest>,
    ) -> Result<Response<v1::ScanResponse>, Status> {
        Err(Status::unimplemented("scan"))
    }
    async fn get_many(
        &self,
        _: Request<v1::GetManyRequest>,
    ) -> Result<Response<Self::GetManyStream>, Status> {
        Err(Status::unimplemented("get_many"))
    }
    async fn explain(
        &self,
        _: Request<v1::ExplainRequest>,
    ) -> Result<Response<v1::ExplainResponse>, Status> {
        Err(Status::unimplemented("explain"))
    }
    async fn snapshot(
        &self,
        _: Request<v1::SnapshotRequest>,
    ) -> Result<Response<Self::SnapshotStream>, Status> {
        Err(Status::unimplemented("snapshot"))
    }
    async fn history(
        &self,
        _: Request<v1::HistoryRequest>,
    ) -> Result<Response<v1::HistoryResponse>, Status> {
        Err(Status::unimplemented("history"))
    }
    async fn aggregate(
        &self,
        req: Request<v1::AggregateRequest>,
    ) -> Result<Response<v1::AggregateResponse>, Status> {
        let inner = req.into_inner();
        let Some(pid) = inner.partition_id.filter(|s| !s.is_empty()) else {
            self.unscoped_hits.fetch_add(1, Ordering::SeqCst);
            let (ver, routes) = self.routes.read().await.clone();
            return Err(moved_status(ver, routes));
        };
        self.scoped_hits.fetch_add(1, Ordering::SeqCst);
        if pid == "p1" && self.split_once_on_p1.swap(false, Ordering::SeqCst) {
            let (ver, routes) = self.split_routes.read().await.clone();
            return Err(moved_status(ver, routes));
        }
        if !self.hosted.iter().any(|h| h == &pid) {
            let (ver, routes) = self.routes.read().await.clone();
            return Err(moved_status(ver, routes));
        }
        Ok(Response::new(partition_response(&pid)))
    }
}

struct MockHandle {
    endpoint: String,
    unscoped_hits: Arc<AtomicUsize>,
    scoped_hits: Arc<AtomicUsize>,
    split_once_on_p1: Arc<AtomicBool>,
    stop: oneshot::Sender<()>,
}

async fn spawn_agg_mock(hosted: &[&str], routes: RouteList, split_routes: RouteList) -> MockHandle {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let unscoped_hits = Arc::new(AtomicUsize::new(0));
    let scoped_hits = Arc::new(AtomicUsize::new(0));
    let split_once_on_p1 = Arc::new(AtomicBool::new(false));
    let (tx, rx) = oneshot::channel::<()>();
    let svc = MultiNodeAggMock {
        hosted: hosted.iter().map(|s| (*s).to_owned()).collect(),
        routes,
        unscoped_hits: Arc::clone(&unscoped_hits),
        scoped_hits: Arc::clone(&scoped_hits),
        split_once_on_p1: Arc::clone(&split_once_on_p1),
        split_routes,
    };
    tokio::spawn(async move {
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let _ = tonic::transport::Server::builder()
            .add_service(StrataDataServer::new(svc))
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = rx.await;
            })
            .await;
    });
    MockHandle {
        endpoint: format!("http://{addr}"),
        unscoped_hits,
        scoped_hits,
        split_once_on_p1,
        stop: tx,
    }
}

fn agg_options() -> AggregateOptions {
    AggregateOptions {
        filter_cel: None,
        group_by: vec!["key[0]".to_owned()],
        metrics: vec![
            AggregateSpec {
                alias: "n".to_owned(),
                op: AggregateOp::Count,
                field_path: String::new(),
            },
            AggregateSpec {
                alias: "sum_p".to_owned(),
                op: AggregateOp::Sum,
                field_path: "/price".to_owned(),
            },
            AggregateSpec {
                alias: "min_p".to_owned(),
                op: AggregateOp::Min,
                field_path: "/price".to_owned(),
            },
            AggregateSpec {
                alias: "max_p".to_owned(),
                op: AggregateOp::Max,
                field_path: "/price".to_owned(),
            },
            AggregateSpec {
                alias: "avg_p".to_owned(),
                op: AggregateOp::Avg,
                field_path: "/price".to_owned(),
            },
        ],
        consistency: None,
        include_metrics: true,
    }
}

#[tokio::test]
async fn rust_sdk_aggregate_scatters_and_merges_across_multi_node_partitions_and_splits() {
    let routes: RouteList = Arc::new(RwLock::new((2, Vec::new())));
    let split_routes: RouteList = Arc::new(RwLock::new((3, Vec::new())));

    let node_a = spawn_agg_mock(&["p0"], Arc::clone(&routes), Arc::clone(&split_routes)).await;
    let node_b = spawn_agg_mock(
        &["p1", "p1a", "p1b"],
        Arc::clone(&routes),
        Arc::clone(&split_routes),
    )
    .await;

    *routes.write().await = (
        2,
        vec![
            route("p0", "", "m", &node_a.endpoint),
            route("p1", "m", "", &node_b.endpoint),
        ],
    );
    let mut sealed_p1 = route("p1", "m", "", &node_b.endpoint);
    sealed_p1.sealed = true;
    *split_routes.write().await = (
        3,
        vec![
            route("p0", "", "m", &node_a.endpoint),
            sealed_p1,
            route("p1a", "m", "t", &node_b.endpoint),
            route("p1b", "t", "", &node_b.endpoint),
        ],
    );

    let mut cfg = ClientConfig::new(node_a.endpoint.clone());
    cfg.validate_on_start = false;
    cfg.operation_timeout = Duration::from_secs(3);
    cfg.max_attempts = 8;
    let client = StrataClient::connect(cfg).await.expect("connect");
    let ks = KeyspaceRef::new("app", "orders");
    let full = KeyPattern::new();

    // 1. Cold routing cache hits node_a unscoped -> MOVED -> immediately scatters p0 + p1.
    let res = client
        .aggregate(&ks, &full, agg_options())
        .await
        .expect("multi-node aggregate must succeed without MOVED timeout loop");
    assert_eq!(res.total_matched_docs, 6);
    assert_eq!(res.filter_errors, 1);
    assert_eq!(res.buckets.len(), 2);
    assert_eq!(res.buckets[0].group_values, vec!["electronics"]);
    assert_eq!(res.buckets[0].values["n"], AggregateScalar::Int(5));
    assert_eq!(res.buckets[0].values["sum_p"], AggregateScalar::Int(700));
    assert_eq!(res.buckets[0].values["min_p"], AggregateScalar::Float(50.5));
    assert_eq!(res.buckets[0].values["max_p"], AggregateScalar::Int(350));
    assert_eq!(
        res.buckets[0].values["avg_p"],
        AggregateScalar::Float(175.0)
    );
    assert_eq!(res.buckets[1].group_values, vec!["home"]);
    assert_eq!(res.buckets[1].values["sum_p"], AggregateScalar::Int(40));
    let m = res.metrics.expect("merged metrics");
    assert_eq!(m.keys_examined, 30);
    assert_eq!(m.documents_returned, 6);
    assert_eq!(m.skip_seeks, 3);
    assert_eq!(node_a.unscoped_hits.load(Ordering::SeqCst), 1);
    assert_eq!(node_a.scoped_hits.load(Ordering::SeqCst), 1);
    assert_eq!(node_b.scoped_hits.load(Ordering::SeqCst), 1);

    // 2. Warm routing cache skips unscoped MOVED completely and scatters directly.
    let res2 = client
        .aggregate(&ks, &full, agg_options())
        .await
        .expect("warm multi-node aggregate");
    assert_eq!(res2.total_matched_docs, 6);
    assert_eq!(node_a.unscoped_hits.load(Ordering::SeqCst), 1);
    assert_eq!(node_a.scoped_hits.load(Ordering::SeqCst), 2);
    assert_eq!(node_b.scoped_hits.load(Ordering::SeqCst), 2);

    // 3. Live split mid-fanout (p1 returns MOVED -> [p0, p1a, p1b]) rebuilds cleanly with zero double count.
    node_b.split_once_on_p1.store(true, Ordering::SeqCst);
    let res3 = client
        .aggregate(&ks, &full, agg_options())
        .await
        .expect("split-rebuilt multi-node aggregate");
    assert_eq!(res3.total_matched_docs, 6);
    assert_eq!(res3.buckets[0].values["n"], AggregateScalar::Int(5));
    assert_eq!(res3.buckets[0].values["sum_p"], AggregateScalar::Int(700));
    assert_eq!(
        res3.buckets[0].values["avg_p"],
        AggregateScalar::Float(175.0)
    );

    let _ = node_a.stop.send(());
    let _ = node_b.stop.send(());
}
