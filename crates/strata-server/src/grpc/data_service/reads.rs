//! Batches owner point reads into fresh read-index rounds.

use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use futures::future::join_all;
use strata_node::doc::{OwnerRead, PointRead};
use strata_substrate::{Clock, Env, Epoch};
use tokio::sync::mpsc;
use tonic::Status;

use crate::grpc::{TrackedRpcContext, owner_route::OwnerRoute, status::owner_read_overloaded};

use super::{
    OwnerStore, ServerContext, lock_owner_store_or_shutdown, map_doc_error, run_store_op_or_cancel,
};

const MAX_PENDING_READS: usize = 256;

pub(super) async fn capture_eventual(ctx: &ServerContext, key: &[u8]) -> Result<PointRead, Status> {
    if ctx.replica.is_none() {
        return Err(Status::unimplemented(
            "eventual read consistency requires a full-profile replica",
        ));
    }
    let mut routes = ctx.owner_route.subscribe();
    loop {
        let route = routes.borrow_and_update().clone();
        let Some(route) = route else {
            break;
        };
        let Some(epoch) = route.serving_epoch() else {
            break;
        };
        tokio::select! {
            biased;
            _ = routes.changed() => {}
            () = route.revoked(epoch) => {}
            read = capture_published_owner(ctx, &route, epoch, key) => {
                if let Some(read) = read? {
                    return Ok(read);
                }
            }
        }
    }
    let view = ctx
        .replica_documents
        .as_ref()
        .ok_or_else(|| Status::unavailable("full-profile read view is unavailable"))?;
    let log = ctx
        .env
        .log_device()
        .ok_or_else(|| Status::unavailable("replica journal is unavailable"))?;
    view.capture_at(log, key, ctx.env.clock().wall().0)
        .await
        .map_err(|err| map_doc_error(&err))?
        .ok_or_else(|| Status::unavailable("replica has not applied a committed prefix"))
}

async fn capture_published_owner(
    ctx: &ServerContext,
    route: &OwnerRoute,
    epoch: Epoch,
    key: &[u8],
) -> Result<Option<PointRead>, Status> {
    let mut guard = Arc::clone(&route.store).lock_owned().await;
    if route.serving_epoch() != Some(epoch) {
        return Ok(None);
    }
    ctx.flush_pending_external_wall(&mut guard);
    let mut owner = OwnerStore::new(ctx, guard);
    let replay = run_store_op_or_cancel(
        &mut ctx.subscribe_force_cancel(),
        owner.store.sync_applied_log(),
    )
    .await?;
    if route.serving_epoch() != Some(epoch) {
        return Ok(None);
    }
    replay.map_err(|err| map_doc_error(&err))?;
    let now_us = owner.store.effective_expiry_now_us(ctx.env.as_ref());
    owner
        .store
        .capture_eventual_at(key, now_us)
        .map(Some)
        .map_err(|err| map_doc_error(&err))
}

struct Lookup {
    key: Bytes,
    reply: mpsc::Sender<Result<OwnerRead, Status>>,
}

#[derive(Default)]
struct Pending {
    reads: Vec<Lookup>,
    driving: bool,
}

#[derive(Default)]
pub(in crate::grpc) struct ReadRounds(Mutex<Pending>);

impl ReadRounds {
    pub(super) async fn capture(
        &self,
        ctx: &Arc<ServerContext>,
        key: Bytes,
    ) -> Result<OwnerRead, Status> {
        let (reply, mut result) = mpsc::channel(1);
        self.enqueue(ctx, Lookup { key, reply })?;
        result
            .recv()
            .await
            .ok_or_else(|| Status::unavailable("owner read round stopped"))?
    }

    fn enqueue(&self, ctx: &Arc<ServerContext>, request: Lookup) -> Result<(), Status> {
        let mut pending = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        pending.reads.retain(|read| !read.reply.is_closed());
        if pending.reads.len() >= MAX_PENDING_READS {
            return Err(owner_read_overloaded());
        }
        if !pending.driving {
            let driver = ctx
                .track_rpc()
                .ok_or_else(|| Status::unavailable("server shutting down"))?;
            pending.driving = true;
            tokio::spawn(drive(driver));
        }
        pending.reads.push(request);
        Ok(())
    }
}

struct RoundDriver<'a> {
    queue: &'a ReadRounds,
    finished: bool,
}

impl RoundDriver<'_> {
    fn next(&mut self) -> Option<Vec<Lookup>> {
        let mut pending = self.queue.0.lock().unwrap_or_else(PoisonError::into_inner);
        pending.reads.retain(|read| !read.reply.is_closed());
        if pending.reads.is_empty() {
            pending.driving = false;
            self.finished = true;
            None
        } else {
            Some(std::mem::take(&mut pending.reads))
        }
    }
}

impl Drop for RoundDriver<'_> {
    fn drop(&mut self) {
        if !self.finished {
            let mut pending = self.queue.0.lock().unwrap_or_else(PoisonError::into_inner);
            pending.driving = false;
            pending.reads.clear();
        }
    }
}

async fn drive(driver: TrackedRpcContext) {
    let ctx = &driver.ctx;
    let mut queue = RoundDriver {
        queue: &ctx.read_rounds,
        finished: false,
    };
    while let Some(mut reads) = queue.next() {
        // The next batch remains in the queue until this confirmation returns.
        if let Err(status) = run_round(ctx, ctx.env.as_ref(), &mut reads).await {
            for read in reads {
                let _ = read.reply.try_send(Err(status.clone()));
            }
        }
    }
}

async fn run_round(
    ctx: &ServerContext,
    env: &impl Env,
    reads: &mut Vec<Lookup>,
) -> Result<(), Status> {
    let replies = join_all(reads.iter().map(|read| read.reply.closed()));
    let guard = tokio::select! {
        biased;
        _ = replies => return Ok(()),
        guard = lock_owner_store_or_shutdown(ctx) => guard?,
    };
    let mut owner = OwnerStore::new(ctx, guard);
    reads.retain(|read| !read.reply.is_closed());
    if reads.is_empty() {
        return Ok(());
    }
    let mut force_cancel = ctx.subscribe_force_cancel();
    let abandoned = async {
        join_all(reads.iter().map(|read| read.reply.closed())).await;
    };
    let Some(view) = run_store_op_or_cancel(
        &mut force_cancel,
        owner.store.confirm_gets_until_abandoned(env, abandoned),
    )
    .await?
    .map_err(|err| map_doc_error(&err))?
    else {
        return Ok(());
    };
    for read in reads.drain(..) {
        if read.reply.is_closed() {
            continue;
        }
        let _ = read
            .reply
            .try_send(view.capture(&read.key).map_err(|err| map_doc_error(&err)));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
