//! High-level brokerless [`CompetingFeedConsumer`] (`StrataFeed::Consume`) enabling
//! `N >> partitions` KEDA worker scaling with `KeySticky` (default) or `Unordered` dispatch,
//! automatic partition discovery, `NotOwner`/`Moved` reconnect, split lineage following,
//! credit flow control, and graceful `drain()`.

mod retry;
mod worker;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::client::StrataClient;
use crate::error::ClientError;
use crate::feed::FeedChangeEvent;
use crate::types::KeyspaceRef;

use self::worker::{ConsumeWorkerParams, PartitionCmd, WorkerEvent, run_consume_worker};

const EVENT_CHANNEL_CAPACITY: usize = 128;
const CMD_CHANNEL_CAPACITY: usize = 64;

/// Dispatch ordering mode for [`CompetingFeedConsumer`].
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ConsumeMode {
    /// Strict FIFO ordering per `group_depth` prefix (or per key), parallel across distinct groups.
    #[default]
    KeySticky,
    /// Maximum concurrency across all records including hot keys (at-least-once).
    Unordered,
}

/// Configuration for [`CompetingFeedConsumer`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompetingConsumerConfig {
    pub consumer_group: String,
    pub worker_id: String,
    pub mode: ConsumeMode,
    pub max_in_flight: u32,
    pub visibility_timeout_ms: u32,
    pub max_delivery_attempts: u32,
}

impl CompetingConsumerConfig {
    /// Creates a new configuration with `KeySticky` default mode, `max_in_flight = 32`,
    /// `visibility_timeout_ms = 30_000`, and `max_delivery_attempts = 5`.
    #[must_use]
    pub fn new(consumer_group: impl Into<String>, worker_id: impl Into<String>) -> Self {
        Self {
            consumer_group: consumer_group.into(),
            worker_id: worker_id.into(),
            mode: ConsumeMode::KeySticky,
            max_in_flight: 32,
            visibility_timeout_ms: 30_000,
            max_delivery_attempts: 5,
        }
    }

    #[must_use]
    pub const fn with_mode(mut self, mode: ConsumeMode) -> Self {
        self.mode = mode;
        self
    }

    #[must_use]
    pub fn with_max_in_flight(mut self, max_in_flight: u32) -> Self {
        self.max_in_flight = max_in_flight.max(1);
        self
    }

    #[must_use]
    pub const fn with_visibility_timeout_ms(mut self, visibility_timeout_ms: u32) -> Self {
        self.visibility_timeout_ms = visibility_timeout_ms;
        self
    }

    #[must_use]
    pub const fn with_max_delivery_attempts(mut self, max_delivery_attempts: u32) -> Self {
        self.max_delivery_attempts = max_delivery_attempts;
        self
    }
}

/// One leased change-feed event delivered by [`CompetingFeedConsumer`].
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeasedFeedEvent {
    pub partition_id: String,
    pub delivery_id: u64,
    pub op_index: u32,
    pub attempt: u32,
    pub lease_expires_at_ms: u64,
    pub change: FeedChangeEvent,
}

/// Summary of one [`CompetingFeedConsumer::process_next`] batch execution.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CompetingBatchOutcome {
    pub processed: usize,
    pub nacked: usize,
}

struct PartitionHandle {
    cmd_tx: mpsc::Sender<PartitionCmd>,
    task: JoinHandle<()>,
}

/// High-level brokerless competing-consumer client spanning all partitions of a keyspace.
pub struct CompetingFeedConsumer {
    client: StrataClient,
    ks: KeyspaceRef,
    cfg: CompetingConsumerConfig,
    event_tx: mpsc::Sender<WorkerEvent>,
    event_rx: mpsc::Receiver<WorkerEvent>,
    workers: BTreeMap<String, PartitionHandle>,
    sealed_partitions: BTreeSet<String>,
    started: bool,
}

impl Drop for CompetingFeedConsumer {
    fn drop(&mut self) {
        for (_, h) in std::mem::take(&mut self.workers) {
            h.task.abort();
        }
    }
}

impl CompetingFeedConsumer {
    /// Creates a new competing consumer bound to `client` and `ks`.
    #[must_use]
    pub fn new(client: StrataClient, ks: KeyspaceRef, cfg: CompetingConsumerConfig) -> Self {
        let (event_tx, event_rx) = mpsc::channel(EVENT_CHANNEL_CAPACITY);
        Self {
            client,
            ks,
            cfg,
            event_tx,
            event_rx,
            workers: BTreeMap::new(),
            sealed_partitions: BTreeSet::new(),
            started: false,
        }
    }

    /// Discovers all active partitions for the keyspace and attaches a `Consume` worker to each.
    pub async fn start(&mut self) -> Result<Vec<String>, ClientError> {
        let table = self.client.refresh_routing(&self.ks, None).await?;
        let mut attached = Vec::new();
        for p in table.partitions {
            if !self.sealed_partitions.contains(&p.partition_id) {
                self.spawn_partition_worker(p.partition_id.clone());
                attached.push(p.partition_id);
            }
        }
        self.started = true;
        Ok(attached)
    }

    /// Waits for the next non-empty batch of leased records across all active partitions,
    /// transparently following split lineage (`PartitionSealed` -> child partitions).
    pub async fn next_batch(&mut self) -> Result<Option<Vec<LeasedFeedEvent>>, ClientError> {
        if !self.started {
            let _ = self.start().await?;
        }
        loop {
            if self.workers.is_empty() {
                return Ok(None);
            }
            let Some(ev) = self.event_rx.recv().await else {
                return Ok(None);
            };
            match ev {
                WorkerEvent::Batch(records) => return Ok(Some(records)),
                WorkerEvent::Sealed {
                    partition_id,
                    child_partition_ids,
                } => {
                    self.sealed_partitions.insert(partition_id.clone());
                    if let Some(h) = self.workers.remove(&partition_id) {
                        h.task.abort();
                    }
                    let _ = self.client.refresh_routing(&self.ks, None).await;
                    for child in child_partition_ids {
                        if !self.sealed_partitions.contains(&child) {
                            self.spawn_partition_worker(child);
                        }
                    }
                }
                WorkerEvent::Drained { partition_id } => {
                    self.workers.remove(&partition_id);
                }
                WorkerEvent::Error {
                    partition_id,
                    error,
                } => {
                    self.workers.remove(&partition_id);
                    return Err(error);
                }
            }
        }
    }

    /// Pulls the next batch, invokes `handler` per record, sends `Ack` on `Ok(())` or `Nack`
    /// on `Err(msg)`, and replenishes credits automatically.
    pub async fn process_next<F>(
        &mut self,
        mut handler: F,
    ) -> Result<Option<CompetingBatchOutcome>, ClientError>
    where
        F: FnMut(&LeasedFeedEvent) -> Result<(), String>,
    {
        let Some(batch) = self.next_batch().await? else {
            return Ok(None);
        };
        let mut acks: BTreeMap<String, Vec<u64>> = BTreeMap::new();
        let mut outcome = CompetingBatchOutcome::default();
        let mut first_err: Option<ClientError> = None;
        for ev in &batch {
            match handler(ev) {
                Ok(()) => {
                    acks.entry(ev.partition_id.clone())
                        .or_default()
                        .push(ev.delivery_id);
                    outcome.processed += 1;
                }
                Err(reason) => {
                    if let Err(err) = self
                        .nack(&ev.partition_id, ev.delivery_id, reason, false)
                        .await
                        && first_err.is_none()
                    {
                        first_err = Some(err);
                    }
                    outcome.nacked += 1;
                }
            }
        }
        for (pid, ids) in acks {
            if let Err(err) = self.ack(&pid, ids).await
                && first_err.is_none()
            {
                first_err = Some(err);
            }
        }
        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(Some(outcome))
    }

    /// Acknowledges processed deliveries on `partition_id` and replenishes credits.
    pub async fn ack(&self, partition_id: &str, delivery_ids: Vec<u64>) -> Result<(), ClientError> {
        if delivery_ids.is_empty() {
            return Ok(());
        }
        self.send_cmd(partition_id, PartitionCmd::Ack(delivery_ids))
            .await
    }

    /// Negatively acknowledges a delivery on `partition_id` and replenishes 1 credit.
    pub async fn nack(
        &self,
        partition_id: &str,
        delivery_id: u64,
        reason: impl Into<String>,
        terminal: bool,
    ) -> Result<(), ClientError> {
        self.send_cmd(
            partition_id,
            PartitionCmd::Nack {
                delivery_id,
                reason: reason.into(),
                terminal,
            },
        )
        .await
    }

    /// Extends the visibility timeout for active deliveries on `partition_id`.
    pub async fn extend_lease(
        &self,
        partition_id: &str,
        delivery_ids: Vec<u64>,
    ) -> Result<(), ClientError> {
        if delivery_ids.is_empty() {
            return Ok(());
        }
        self.send_cmd(partition_id, PartitionCmd::ExtendLease(delivery_ids))
            .await
    }

    /// Requests additional flow-control credits on `partition_id`.
    pub async fn add_credits(
        &self,
        partition_id: &str,
        max_records: u32,
    ) -> Result<(), ClientError> {
        if max_records == 0 {
            return Ok(());
        }
        self.send_cmd(partition_id, PartitionCmd::AddCredits(max_records))
            .await
    }

    /// Sends graceful `Drain` to every active partition stream (refunding in-flight attempt
    /// counts during KEDA scale-in) and waits for all worker tasks to exit within a strict bound.
    pub async fn drain(mut self) {
        self.event_rx.close();
        while self.event_rx.try_recv().is_ok() {}
        let handles = std::mem::take(&mut self.workers);
        for h in handles.values() {
            let _ = h.cmd_tx.send(PartitionCmd::Drain).await;
        }
        for mut h in handles.into_values() {
            if tokio::time::timeout(Duration::from_secs(3), &mut h.task)
                .await
                .is_err()
            {
                h.task.abort();
            }
        }
    }

    async fn send_cmd(&self, partition_id: &str, cmd: PartitionCmd) -> Result<(), ClientError> {
        let Some(handle) = self.workers.get(partition_id) else {
            return Err(ClientError::Internal {
                message: format!("no active consume stream for partition {partition_id:?}"),
            });
        };
        handle
            .cmd_tx
            .send(cmd)
            .await
            .map_err(|_| ClientError::Internal {
                message: format!("consume stream closed for partition {partition_id:?}"),
            })
    }

    fn spawn_partition_worker(&mut self, partition_id: String) {
        if self.workers.contains_key(&partition_id) {
            return;
        }
        let (cmd_tx, cmd_rx) = mpsc::channel(CMD_CHANNEL_CAPACITY);
        let params = ConsumeWorkerParams {
            client: self.client.clone(),
            ks: self.ks.clone(),
            partition_id: partition_id.clone(),
            cfg: self.cfg.clone(),
            cmd_rx,
            event_tx: self.event_tx.clone(),
        };
        let task = tokio::spawn(run_consume_worker(params));
        self.workers
            .insert(partition_id, PartitionHandle { cmd_tx, task });
    }
}

impl StrataClient {
    /// Creates a high-level brokerless [`CompetingFeedConsumer`] for `ks`.
    #[must_use]
    pub fn competing_consumer(
        &self,
        ks: KeyspaceRef,
        cfg: CompetingConsumerConfig,
    ) -> CompetingFeedConsumer {
        CompetingFeedConsumer::new(self.clone(), ks, cfg)
    }
}
