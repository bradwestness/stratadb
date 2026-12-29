//! Conformance `strata.testing.v1.TestControl` gRPC service and injectable test-hook state.
//!
//! Mounted ONLY via [`build_grpc_router_with_test_control`] in isolated conformance harness
//! clusters (`specs/conformance.md` §1); never exposed by [`super::build_grpc_router`].

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, Weak};

use strata_proto::testing::v1 as tv1;
use strata_proto::testing::v1::test_control_server::{TestControl, TestControlServer};
use tonic::transport::server::Router;
use tonic::{Request, Response, Status};

use super::{ServerContext, build_grpc_router};

/// Snapshot of currently armed server-side conformance test hooks.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TestHooksSnapshot {
    pub paused_commits: BTreeMap<String, u64>,
    pub expire_before: BTreeMap<String, u64>,
    pub held_splits: BTreeSet<String>,
    pub held_indexes: BTreeSet<String>,
    pub held_profile_changes: BTreeSet<String>,
    pub cut_peers: BTreeSet<String>,
    pub expiry_sweeps_run: u64,
    pub consumer_cleanups_run: u64,
}

/// Thread-safe holder for conformance test hooks on a test-harness node.
#[derive(Clone, Debug, Default)]
pub struct TestHooksState {
    inner: Arc<Mutex<TestHooksSnapshot>>,
}

impl TestHooksState {
    /// Returns a point-in-time snapshot of all active hooks.
    #[must_use]
    pub fn snapshot(&self) -> TestHooksSnapshot {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Resets all hooks to their default clean state.
    pub fn reset(&self) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = TestHooksSnapshot::default();
    }

    fn mutate(&self, f: impl FnOnce(&mut TestHooksSnapshot)) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f(&mut guard);
    }
}

/// gRPC service implementing `strata.testing.v1.TestControl`.
#[derive(Clone, Debug)]
pub struct TestControlService {
    hooks: TestHooksState,
    ctx: Option<Weak<ServerContext>>,
}

impl TestControlService {
    /// Creates a new standalone `TestControl` service backed by `hooks`.
    #[must_use]
    pub const fn new(hooks: TestHooksState) -> Self {
        Self { hooks, ctx: None }
    }

    /// Creates a `TestControl` service attached to a live [`ServerContext`].
    #[must_use]
    pub fn with_context(ctx: &Arc<ServerContext>, hooks: TestHooksState) -> Self {
        ctx.attach_test_hooks(hooks.clone());
        Self {
            hooks,
            ctx: Some(Arc::downgrade(ctx)),
        }
    }
}

#[tonic::async_trait]
impl TestControl for TestControlService {
    async fn pause_commit(
        &self,
        request: Request<tv1::PauseCommitRequest>,
    ) -> Result<Response<tv1::TestControlAck>, Status> {
        let req = request.into_inner();
        self.hooks.mutate(|h| {
            if req.clear {
                h.paused_commits.remove(&req.idempotency_key);
            } else {
                h.paused_commits.insert(req.idempotency_key, req.delay_ms);
            }
        });
        Ok(Response::new(tv1::TestControlAck {
            ok: true,
            active_hook: "pause_commit".to_owned(),
        }))
    }

    async fn expire_before(
        &self,
        request: Request<tv1::ExpireBeforeRequest>,
    ) -> Result<Response<tv1::TestControlAck>, Status> {
        let req = request.into_inner();
        self.hooks.mutate(|h| {
            h.expire_before.insert(req.partition_id, req.min_position);
        });
        Ok(Response::new(tv1::TestControlAck {
            ok: true,
            active_hook: "expire_before".to_owned(),
        }))
    }

    async fn hold_split(
        &self,
        request: Request<tv1::HoldSplitRequest>,
    ) -> Result<Response<tv1::TestControlAck>, Status> {
        let req = request.into_inner();
        self.hooks.mutate(|h| {
            if req.hold {
                h.held_splits.insert(req.partition_id);
            } else {
                h.held_splits.remove(&req.partition_id);
            }
        });
        Ok(Response::new(tv1::TestControlAck {
            ok: true,
            active_hook: "hold_split".to_owned(),
        }))
    }

    async fn hold_index(
        &self,
        request: Request<tv1::HoldIndexRequest>,
    ) -> Result<Response<tv1::TestControlAck>, Status> {
        let req = request.into_inner();
        self.hooks.mutate(|h| {
            if req.hold {
                h.held_indexes.insert(req.index_name);
            } else {
                h.held_indexes.remove(&req.index_name);
            }
        });
        Ok(Response::new(tv1::TestControlAck {
            ok: true,
            active_hook: "hold_index".to_owned(),
        }))
    }

    async fn hold_profile_change(
        &self,
        request: Request<tv1::HoldProfileChangeRequest>,
    ) -> Result<Response<tv1::TestControlAck>, Status> {
        let req = request.into_inner();
        self.hooks.mutate(|h| {
            if req.hold {
                h.held_profile_changes.insert(req.partition_id);
            } else {
                h.held_profile_changes.remove(&req.partition_id);
            }
        });
        Ok(Response::new(tv1::TestControlAck {
            ok: true,
            active_hook: "hold_profile_change".to_owned(),
        }))
    }

    async fn run_expiry_sweep(
        &self,
        _request: Request<tv1::RunExpirySweepRequest>,
    ) -> Result<Response<tv1::RunExpirySweepResponse>, Status> {
        let mut sweep_runs = 0_u64;
        self.hooks.mutate(|h| {
            h.expiry_sweeps_run = h.expiry_sweeps_run.saturating_add(1);
            sweep_runs = h.expiry_sweeps_run;
        });
        let expired_count = if let Some(ctx) = self.ctx.as_ref().and_then(Weak::upgrade) {
            ctx.run_expiry_sweep_all_once()
                .await
                .map_err(|e| Status::internal(format!("expiry sweep failed: {e}")))?
        } else {
            sweep_runs
        };
        Ok(Response::new(tv1::RunExpirySweepResponse { expired_count }))
    }

    async fn run_consumer_cleanup(
        &self,
        _request: Request<tv1::RunConsumerCleanupRequest>,
    ) -> Result<Response<tv1::RunConsumerCleanupResponse>, Status> {
        let mut cleanup_runs = 0_u64;
        self.hooks.mutate(|h| {
            h.consumer_cleanups_run = h.consumer_cleanups_run.saturating_add(1);
            cleanup_runs = h.consumer_cleanups_run;
        });
        let dropped_groups = if let Some(ctx) = self.ctx.as_ref().and_then(Weak::upgrade) {
            ctx.run_consumer_cleanup_once()
                .await
                .map_err(|e| Status::internal(format!("consumer cleanup failed: {e}")))?
        } else {
            cleanup_runs
        };
        Ok(Response::new(tv1::RunConsumerCleanupResponse {
            dropped_groups,
        }))
    }

    async fn cut_peer_link(
        &self,
        request: Request<tv1::CutPeerLinkRequest>,
    ) -> Result<Response<tv1::TestControlAck>, Status> {
        let req = request.into_inner();
        let peer_id = req.peer_node_id.clone();
        self.hooks.mutate(|h| {
            if req.cut {
                h.cut_peers.insert(req.peer_node_id);
            } else {
                h.cut_peers.remove(&req.peer_node_id);
            }
        });
        if let Some(ctx) = self.ctx.as_ref().and_then(Weak::upgrade) {
            if req.cut {
                let _ = ctx.env.remove_peer(&peer_id);
            } else {
                let _ = ctx.refresh_discovered_peers_once().await;
            }
        }
        Ok(Response::new(tv1::TestControlAck {
            ok: true,
            active_hook: "cut_peer_link".to_owned(),
        }))
    }

    async fn reset_hooks(
        &self,
        _request: Request<tv1::ResetHooksRequest>,
    ) -> Result<Response<tv1::TestControlAck>, Status> {
        self.hooks.reset();
        if let Some(ctx) = self.ctx.as_ref().and_then(Weak::upgrade) {
            let _ = ctx.refresh_discovered_peers_once().await;
        }
        Ok(Response::new(tv1::TestControlAck {
            ok: true,
            active_hook: "reset_hooks".to_owned(),
        }))
    }
}

/// Builds the standard gRPC router plus `strata.testing.v1.TestControl` for conformance clusters.
#[must_use]
pub fn build_grpc_router_with_test_control(
    ctx: &Arc<ServerContext>,
    hooks: TestHooksState,
) -> Router {
    build_grpc_router(ctx).add_service(TestControlServer::new(TestControlService::with_context(
        ctx, hooks,
    )))
}
