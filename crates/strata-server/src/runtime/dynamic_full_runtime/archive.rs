//! Per-partition background archive uploaders for dynamically mounted `Full` partitions.

use std::collections::BTreeMap;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use strata_node::TierProfile;
use strata_node::archive::{ArchiveIncarnation, ArchivePartition, SegmentUploader, UploaderConfig};
use strata_node::doc::{
    ArchiveJournal, ArchivePrefix, DocError, JournalReceiptCollector, JournalUploadError,
    JournalUploadQueue,
};
use strata_node::repl::ReplError;
use strata_substrate::{Clock, Env, LogError, LogPoint, LogPosition};
use tokio::sync::{Mutex, watch};
use tokio::task::JoinHandle;

use crate::archive_runtime::catalogs;
use crate::archive_runtime::durability::Reporter;
use crate::archive_runtime::slot::SlotStream;
use crate::env::PartitionEnv;
use crate::grpc::partitions::MountedPartition;
use crate::grpc::{ServerContext, wait_for_shutdown};

const RECONCILE_INTERVAL: Duration = Duration::from_millis(250);
const POLL_INTERVAL: Duration = Duration::from_millis(100);
const FLUSH_TICK: Duration = Duration::from_millis(100);
const GRACEFUL_STOP_TIMEOUT: Duration = Duration::from_millis(750);
const MAX_PENDING_RECEIPTS: NonZeroUsize = NonZeroUsize::new(4096).unwrap();

struct RunningDynamicArchive {
    part: Arc<MountedPartition>,
    stop_tx: watch::Sender<bool>,
    task: JoinHandle<()>,
}

async fn stop_worker_gracefully(
    ctx: &ServerContext,
    partition_id: &str,
    mut worker: RunningDynamicArchive,
) {
    let _ = worker.stop_tx.send(true);
    if tokio::time::timeout(GRACEFUL_STOP_TIMEOUT, &mut worker.task)
        .await
        .is_err()
    {
        worker.task.abort();
        let _ = worker.task.await;
    }
    ctx.backpressure.evict_partition_upload_lag(partition_id);
}

pub(super) async fn run_dynamic_archives(
    ctx: Arc<ServerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut workers: BTreeMap<String, RunningDynamicArchive> = BTreeMap::new();
    loop {
        reconcile_workers(&ctx, &mut workers, &shutdown_rx).await;
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => break,
            () = tokio::time::sleep(RECONCILE_INTERVAL) => {}
        }
    }
    for (pid, worker) in workers {
        stop_worker_gracefully(&ctx, &pid, worker).await;
    }
}

async fn reconcile_workers(
    ctx: &Arc<ServerContext>,
    workers: &mut BTreeMap<String, RunningDynamicArchive>,
    shutdown_rx: &watch::Receiver<bool>,
) {
    let active = ctx.partitions.list_all_active().await;
    let mut current_full: BTreeMap<String, Arc<MountedPartition>> = BTreeMap::new();
    for part in active {
        if part.partition_id != ctx.partition_id && part.as_full().is_some() {
            current_full.insert(part.partition_id.clone(), part);
        }
    }

    let stale_ids: Vec<String> = workers
        .iter()
        .filter(|(pid, running)| {
            current_full
                .get(*pid)
                .is_none_or(|cur| !Arc::ptr_eq(cur, &running.part))
                || running.task.is_finished()
        })
        .map(|(pid, _)| pid.clone())
        .collect();
    for pid in stale_ids {
        if let Some(worker) = workers.remove(&pid) {
            stop_worker_gracefully(ctx, &pid, worker).await;
        }
    }

    for (pid, part) in current_full {
        if workers.contains_key(&pid) || *shutdown_rx.borrow() {
            continue;
        }
        if let Some(running) =
            spawn_worker_for_partition(Arc::clone(ctx), part, shutdown_rx.clone()).await
        {
            workers.insert(pid, running);
        }
    }
}

async fn spawn_worker_for_partition(
    ctx: Arc<ServerContext>,
    part: Arc<MountedPartition>,
    shutdown_rx: watch::Receiver<bool>,
) -> Option<RunningDynamicArchive> {
    let (env, replica, store_arc) = part.as_full()?;
    let durability = part.full_archive_durability()?;
    let node_epoch = ctx.env.local_node_epoch(&ctx.node_id)?;
    let archive_part = ArchivePartition::parse(&part.partition_id)?;
    let (head, prefix_rx, start_point) = {
        let store = store_arc.lock().await;
        let head = store.owner().head().clone();
        if head.tier_profile != TierProfile::Full || head.owner != ctx.node_id {
            return None;
        }
        let after_point = store
            .recovered_archive_base()
            .map_or(LogPoint::default(), |b| b.point);
        (head, store.subscribe_archive_prefix(), after_point)
    };
    let config = UploaderConfig {
        generation: head.generation,
        retention_class: head.retention_class,
        node_id: ctx.node_id.clone(),
        node_epoch: node_epoch.get(),
        flush_tick: FLUSH_TICK,
        max_in_flight: 1,
    };
    // Use SegmentUploader::resume so same-boot respawns or demote+re-promote never collide on seq 1 (C2).
    let (handle, uploader) =
        SegmentUploader::resume(Arc::clone(env), config.clone(), Some(archive_part.clone()))
            .await
            .ok()?;
    let (queue, pending) =
        JournalUploadQueue::new(handle, archive_part, start_point, MAX_PENDING_RECEIPTS).ok()?;
    let reporter = durability.reporter();
    reporter.start_dynamic(start_point, queue.admission());

    let (stop_tx, stop_rx) = watch::channel(false);
    let env_bg = Arc::clone(env);
    let replica_bg = Arc::clone(replica);
    let pid = part.partition_id.clone();
    let task = tokio::spawn(async move {
        run_partition_archive_worker(
            ctx,
            pid,
            env_bg,
            replica_bg,
            config,
            Arc::new(Mutex::new(queue)),
            uploader,
            pending,
            reporter,
            prefix_rx,
            start_point.position,
            stop_rx,
            shutdown_rx,
        )
        .await;
    });
    Some(RunningDynamicArchive {
        part,
        stop_tx,
        task,
    })
}

#[allow(clippy::too_many_arguments)]
async fn run_partition_archive_worker(
    ctx: Arc<ServerContext>,
    partition_id: String,
    env: Arc<PartitionEnv>,
    replica: Arc<strata_node::repl::ReplicaState>,
    config: UploaderConfig,
    queue: Arc<Mutex<JournalUploadQueue>>,
    uploader: SegmentUploader<PartitionEnv>,
    pending: JournalReceiptCollector,
    reporter: Reporter,
    applied: watch::Receiver<Option<ArchivePrefix>>,
    after: LogPosition,
    stop_rx: watch::Receiver<bool>,
    shutdown_rx: watch::Receiver<bool>,
) {
    let catalog_rx = uploader.subscribe_landed();
    let (upload_done, upload_finished) = watch::channel(false);
    let mut source_stop = stop_rx.clone();
    let mut source_shutdown = shutdown_rx.clone();
    let mut source_done = upload_finished.clone();
    let source = async {
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut source_stop) => {}
            () = wait_for_shutdown(&mut source_shutdown) => {}
            () = wait_for_shutdown(&mut source_done) => {}
            () = drive_dynamic_journal(&ctx, &partition_id, &env, &replica, &queue, &applied) => {}
        }
        drop(queue);
    };
    let mut up_stop = stop_rx.clone();
    let mut up_shutdown = shutdown_rx.clone();
    let upload = async {
        let _ = uploader
            .run_until(async {
                tokio::select! {
                    biased;
                    () = wait_for_shutdown(&mut up_stop) => {}
                    () = wait_for_shutdown(&mut up_shutdown) => {}
                }
            })
            .await;
        upload_done.send_replace(true);
    };
    let mut cat_stop = stop_rx.clone();
    let mut cat_shutdown = shutdown_rx.clone();
    let catalog_stop = async {
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut cat_stop) => {}
            () = wait_for_shutdown(&mut cat_shutdown) => {}
        }
    };
    tokio::join!(
        source,
        upload,
        collect_dynamic_receipts(&ctx, pending, reporter, &config, upload_finished),
        catalogs::run_for_partition(
            &ctx,
            &partition_id,
            &config,
            catalog_rx,
            after,
            catalog_stop
        ),
    );
}

async fn collect_dynamic_receipts(
    ctx: &ServerContext,
    mut pending: JournalReceiptCollector,
    reporter: Reporter,
    config: &UploaderConfig,
    mut upload_finished: watch::Receiver<bool>,
) {
    let stream = Arc::new(SlotStream {
        generation: config.generation,
        retention_class: config.retention_class,
        incarnation: ArchiveIncarnation {
            node_id: config.node_id.clone(),
            node_epoch: config.node_epoch,
        },
    });
    let mut force = ctx.subscribe_force_cancel();
    let mut closing = false;
    loop {
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut force) => return,
            () = wait_for_shutdown(&mut upload_finished), if !closing => {
                pending.close();
                closing = true;
            }
            receipt = pending.next() => {
                let Ok(Some(receipt)) = receipt else { return };
                let Some(sequence) = NonZeroU64::new(receipt.segment.header.sequence) else { return };
                reporter.land_dynamic(&stream, sequence, receipt.after, receipt.point.position);
            }
        }
    }
}

async fn drive_dynamic_journal(
    ctx: &ServerContext,
    partition_id: &str,
    env: &PartitionEnv,
    replica: &strata_node::repl::ReplicaState,
    queue: &Mutex<JournalUploadQueue>,
    applied: &watch::Receiver<Option<ArchivePrefix>>,
) {
    let Some(log) = env.log_device() else {
        return;
    };
    let mut lagging_since_ns: Option<u64> = None;
    loop {
        let still_lagging = queue_dynamic_committed(log, replica, queue, applied).await;
        let now_ns = ctx.env.clock().now().0;
        if still_lagging {
            let start = *lagging_since_ns.get_or_insert(now_ns);
            let lag = Duration::from_nanos(now_ns.saturating_sub(start));
            ctx.backpressure
                .record_partition_upload_lag(partition_id, lag);
        } else {
            lagging_since_ns = None;
            ctx.backpressure
                .record_partition_upload_lag(partition_id, Duration::ZERO);
        }
        ctx.env.clock().sleep(POLL_INTERVAL).await;
    }
}

async fn queue_dynamic_committed(
    log: &crate::env::ConfiguredLogDevice,
    replica: &strata_node::repl::ReplicaState,
    queue: &Mutex<JournalUploadQueue>,
    applied: &watch::Receiver<Option<ArchivePrefix>>,
) -> bool {
    loop {
        let prefix = applied.borrow().clone();
        let Some(prefix) = prefix else {
            return false;
        };
        let mut queue = queue.lock().await;
        if !queue.needs_applied_prefix(&prefix) {
            return false;
        }
        let source = ArchiveJournal::committed(&prefix);
        match queue.queue_batch(log, replica, &source).await {
            Ok(true) => {}
            Ok(false)
            | Err(
                JournalUploadError::StreamMismatch
                | JournalUploadError::Journal(DocError::Repl(
                    ReplError::ReplayAnchorChanged
                    | ReplError::Log(LogError::ReplayAnchorChanged)
                    | ReplError::Fenced { .. },
                )),
            ) => return queue.needs_applied_prefix(&prefix),
            Err(_) => return true,
        }
    }
}
