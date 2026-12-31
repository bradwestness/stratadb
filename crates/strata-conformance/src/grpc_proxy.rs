//! Fault-injecting gRPC (HTTP/2) reverse proxy for native Rust [`stratadb_client::StrataClient`]
//! conformance scenarios (`specs/conformance.md`).
//!
//! Forwards `StrataAdmin`, `StrataData`, and `StrataFeed` RPCs to an upstream `strata-node`,
//! rewrites `GetRouting` responses to route back through the proxy, preserves authorization and
//! custom `strata-*` metadata headers, and injects queued one-shot [`ProxyFault`]s.

mod admin;
mod data;
mod feed;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use strata_proto::v1::strata_admin_server::StrataAdminServer;
use strata_proto::v1::strata_data_server::StrataDataServer;
use strata_proto::v1::strata_feed_server::StrataFeedServer;
use strata_proto::{encode_error_detail, v1};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Code, Request, Response, Status};

use crate::proxy::{FaultController, ProxyFault, ProxyStats, SharedFaultState};

#[derive(Clone)]
pub(super) struct GrpcProxyInner {
    pub(super) channel: Channel,
    pub(super) proxy_addr: SocketAddr,
    pub(super) shared: Arc<SharedFaultState>,
}

/// Running fault-injecting gRPC reverse proxy handle.
pub struct GrpcFaultProxy {
    inner: GrpcProxyInner,
    shutdown_tx: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
}

impl GrpcFaultProxy {
    /// Starts a gRPC reverse proxy on `127.0.0.1:0` forwarding to `upstream`.
    pub async fn start(upstream: SocketAddr) -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .context("bind gRPC fault proxy listener")?;
        let proxy_addr = listener
            .local_addr()
            .context("query gRPC proxy local_addr")?;
        let channel = Endpoint::from_shared(format!("http://{upstream}"))
            .context("build upstream gRPC endpoint")?
            .connect_lazy();
        let inner = GrpcProxyInner {
            channel,
            proxy_addr,
            shared: Arc::new(SharedFaultState::default()),
        };
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let svc_inner = inner.clone();

        let task = tokio::spawn(async move {
            let incoming = TcpListenerStream::new(listener);
            let _ = Server::builder()
                .add_service(StrataAdminServer::new(admin::ProxyAdmin(svc_inner.clone())))
                .add_service(StrataDataServer::new(data::ProxyData(svc_inner.clone())))
                .add_service(StrataFeedServer::new(feed::ProxyFeed(svc_inner)))
                .serve_with_incoming_shutdown(incoming, async move {
                    let _ = shutdown_rx.changed().await;
                })
                .await;
        });

        Ok(Self {
            inner,
            shutdown_tx,
            task: Some(task),
        })
    }

    /// Returns the bound gRPC proxy socket address.
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.inner.proxy_addr
    }

    /// Returns the `http://<addr>` base URL of the gRPC proxy.
    #[must_use]
    pub fn base_url(&self) -> String {
        format!("http://{}", self.inner.proxy_addr)
    }

    /// Queues a one-shot fault for the next intercepted gRPC RPC.
    pub fn push_fault(&self, fault: ProxyFault) {
        self.inner.shared.push_fault(fault);
    }

    /// Clears all queued faults.
    pub fn clear_faults(&self) {
        self.inner.shared.clear_faults();
    }

    /// Returns a snapshot of observed gRPC proxy request and fault counts.
    #[must_use]
    pub fn stats(&self) -> ProxyStats {
        self.inner.shared.stats()
    }

    /// Stops accepting connections and waits for the gRPC proxy task to exit.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl FaultController for GrpcFaultProxy {
    fn push_fault(&self, fault: ProxyFault) {
        Self::push_fault(self, fault);
    }

    fn clear_faults(&self) {
        Self::clear_faults(self);
    }

    fn stats(&self) -> ProxyStats {
        Self::stats(self)
    }
}

impl GrpcProxyInner {
    /// Records the RPC hit and applies any queued one-shot fault, returning an optional
    /// post-response `RewriteUnspecifiedEnum` field name if armed.
    pub(super) async fn before_rpc(&self, path: &str) -> Result<Option<String>, Status> {
        self.shared.record_request(path);
        let Some(fault) = self.shared.pop_fault_for(path) else {
            return Ok(None);
        };
        self.shared.record_fault();
        match fault {
            ProxyFault::DropConnection => Err(Status::unavailable("proxy dropped connection")),
            ProxyFault::DelayMs(ms) => {
                tokio::time::sleep(Duration::from_millis(ms)).await;
                Ok(None)
            }
            ProxyFault::InjectStatus {
                http_status,
                code,
                reason,
                retry_after_ms,
            } => Err(build_injected_status(
                http_status,
                &code,
                &reason,
                retry_after_ms,
            )),
            ProxyFault::RewriteUnspecifiedEnum { field } => Ok(Some(field)),
            ProxyFault::ForPath { .. } => Ok(None),
        }
    }
}

pub(super) fn copy_strata_metadata(
    src: &tonic::metadata::MetadataMap,
    dst: &mut tonic::metadata::MetadataMap,
) {
    for kv in src.iter() {
        if let tonic::metadata::KeyAndValueRef::Ascii(key, val) = kv {
            let name = key.as_str();
            if name == "authorization" || name.starts_with("strata-") {
                dst.insert(key, val.clone());
            }
        }
    }
}

pub(super) fn forward_req<T>(incoming: Request<T>) -> Request<T> {
    let (meta, _ext, body) = incoming.into_parts();
    let mut out = Request::new(body);
    copy_strata_metadata(&meta, out.metadata_mut());
    out
}

pub(super) fn forward_resp<T>(upstream: Response<T>) -> Response<T> {
    let (meta, body, _ext) = upstream.into_parts();
    let mut out = Response::new(body);
    copy_strata_metadata(&meta, out.metadata_mut());
    out
}

fn build_injected_status(
    http_status: u16,
    code: &str,
    reason: &str,
    retry_after_ms: Option<u64>,
) -> Status {
    let grpc_code = match http_status {
        400 => Code::InvalidArgument,
        401 => Code::Unauthenticated,
        403 => Code::PermissionDenied,
        404 => Code::NotFound,
        409 => Code::Aborted,
        410 => Code::OutOfRange,
        412 => Code::FailedPrecondition,
        429 => Code::ResourceExhausted,
        503 => Code::Unavailable,
        504 => Code::DeadlineExceeded,
        _ => Code::Internal,
    };
    let detail = v1::ErrorDetail {
        info: Some(v1::ErrorInfo {
            reason: reason.to_owned(),
            domain: "stratadb.io".to_owned(),
            metadata: std::collections::HashMap::new(),
        }),
        detail: retry_after_ms.map(|delay_ms| {
            v1::error_detail::Detail::RetryAfter(v1::RetryAfter {
                delay_ms,
                signal: 0,
            })
        }),
    };
    Status::with_details(
        grpc_code,
        format!("proxy injected {code}/{reason}"),
        encode_error_detail(&detail),
    )
}
