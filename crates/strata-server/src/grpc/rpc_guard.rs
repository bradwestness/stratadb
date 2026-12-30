//! In-flight RPC tracking guards and graceful-shutdown await helpers for [`ServerContext`].

use std::sync::{Arc, Weak};

use tokio::sync::{mpsc, watch};
use tonic::Status;

use super::ServerContext;

/// RAII handle binding an in-flight unary or streaming RPC to [`ServerContext`].
///
/// Field declaration order guarantees `ctx` (`Arc<ServerContext>` -> `ServerEnv` ->
/// `FormattedJournal`) is dropped *before* `_guard`, so [`ServerContext::drain_rpcs`]
/// only resolves once every in-flight RPC has released its context handle.
pub(crate) struct TrackedRpcContext {
    pub(crate) ctx: Arc<ServerContext>,
    _guard: mpsc::Sender<()>,
}

impl TrackedRpcContext {
    pub(crate) fn new(ctx: Arc<ServerContext>, guard: mpsc::Sender<()>) -> Self {
        ctx.metrics.inc_in_flight_rpcs();
        Self { ctx, _guard: guard }
    }
}

impl Drop for TrackedRpcContext {
    fn drop(&mut self) {
        self.ctx.metrics.dec_in_flight_rpcs();
    }
}

/// Upgrades a weak service context handle and registers an in-flight RPC guard,
/// failing closed with `Status::unavailable` once graceful shutdown begins.
pub(crate) fn upgrade_active_ctx(weak: &Weak<ServerContext>) -> Result<TrackedRpcContext, Status> {
    let ctx = weak
        .upgrade()
        .ok_or_else(|| Status::unavailable("server shutting down"))?;
    ctx.track_rpc()
        .ok_or_else(|| Status::unavailable("server shutting down"))
}

/// Waits until graceful shutdown is signaled on `shutdown_rx` (or its sender is dropped).
pub(crate) async fn wait_for_shutdown(shutdown_rx: &mut watch::Receiver<bool>) {
    while !*shutdown_rx.borrow() {
        if shutdown_rx.changed().await.is_err() {
            break;
        }
    }
}
