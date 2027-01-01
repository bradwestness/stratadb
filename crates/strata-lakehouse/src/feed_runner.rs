//! Streaming feed drain, continuous loop, confirmed-batch flush, and checkpoint mirroring.

use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use strata_substrate::ObjectStore;
use stratadb_client::{FeedSubscription, KeyspaceRef, StrataClient};
use tokio::sync::watch;

use crate::cursor::CursorCondition;
use crate::error::LakehouseError;
use crate::exporter::{LakehouseExporter, SyncReport, apply_outcome};
use crate::feed_buffer::{FeedBatchBuffer, FeedBufferEvent};

/// Maximum cursors sent per `StrataAdmin::Checkpoint` RPC
/// (`strata_proto::validate::MAX_CHECKPOINT_CURSORS`).
pub(crate) const MAX_CHECKPOINT_CURSORS_PER_RPC: usize = 1024;

/// Minimum bounded grace window to receive a closing `Heartbeat` (server cadence is 1s) when
/// unconfirmed tail records are pending at the end of an idle drain or graceful shutdown.
pub(crate) const DEFAULT_TAIL_CONFIRM_TIMEOUT: Duration = Duration::from_millis(1_500);

/// Narrow abstraction over [`FeedSubscription`] enabling deterministic offline tests of drain,
/// tail-confirmation, continuous flush, and shutdown handling.
pub(crate) trait FeedStream {
    fn next_buffer_event(
        &mut self,
        namespace: &str,
        keyspace: &str,
        include_previous: bool,
    ) -> impl Future<Output = Result<Option<FeedBufferEvent>, LakehouseError>> + Send;

    fn cursor_token(&self) -> Result<String, LakehouseError>;

    fn partition_positions(&self) -> BTreeMap<String, u64>;
}

impl FeedStream for FeedSubscription {
    async fn next_buffer_event(
        &mut self,
        namespace: &str,
        keyspace: &str,
        include_previous: bool,
    ) -> Result<Option<FeedBufferEvent>, LakehouseError> {
        let Some(item) = self.next_event().await? else {
            return Ok(None);
        };
        Ok(Some(FeedBufferEvent::from_feed_item(
            namespace,
            keyspace,
            include_previous,
            item,
        )))
    }

    fn cursor_token(&self) -> Result<String, LakehouseError> {
        Ok(FeedSubscription::cursor_token(self)?)
    }

    fn partition_positions(&self) -> BTreeMap<String, u64> {
        FeedSubscription::partition_positions(self)
    }
}

/// Narrow abstraction over [`StrataClient::checkpoint`] for secondary checkpoint mirroring.
pub(crate) trait CheckpointSink {
    fn save_checkpoints(
        &self,
        ks: &KeyspaceRef,
        consumer_group: &str,
        cursors: &[(String, u64, u64)],
    ) -> impl Future<Output = Result<(), LakehouseError>> + Send;
}

impl CheckpointSink for StrataClient {
    async fn save_checkpoints(
        &self,
        ks: &KeyspaceRef,
        consumer_group: &str,
        cursors: &[(String, u64, u64)],
    ) -> Result<(), LakehouseError> {
        self.checkpoint(ks, consumer_group, cursors).await?;
        Ok(())
    }
}

impl<O: ObjectStore> LakehouseExporter<O> {
    pub(crate) async fn drain_idle_batch_from(
        &self,
        sub: &mut impl FeedStream,
        buf: &mut FeedBatchBuffer,
        tail_confirm_timeout: Duration,
    ) -> Result<(), LakehouseError> {
        let cfg = self.config();
        let mut idle_deadline = tokio::time::Instant::now() + cfg.idle_timeout;
        while let Ok(item_res) = tokio::time::timeout_at(
            idle_deadline,
            sub.next_buffer_event(&cfg.namespace, &cfg.keyspace, cfg.include_previous),
        )
        .await
        {
            let Some(ev) = item_res? else {
                buf.reconcile_with_positions(&sub.partition_positions());
                return Ok(());
            };
            let is_change = matches!(ev, FeedBufferEvent::Change { .. });
            buf.push_event(ev);
            buf.reconcile_with_positions(&sub.partition_positions());
            if is_change {
                idle_deadline = tokio::time::Instant::now() + cfg.idle_timeout;
            }
            if buf.confirmed_len() >= cfg.max_rows_per_file {
                return Ok(());
            }
        }

        if buf.has_pending() {
            self.confirm_pending_tail(sub, buf, tail_confirm_timeout)
                .await?;
        }
        Ok(())
    }

    pub(crate) async fn run_continuous_stream(
        &self,
        sink: &impl CheckpointSink,
        ks: &KeyspaceRef,
        sub: &mut impl FeedStream,
        shutdown: &mut watch::Receiver<bool>,
        tail_confirm_timeout: Duration,
        report: &mut SyncReport,
    ) -> Result<(), LakehouseError> {
        if *shutdown.borrow_and_update() {
            return Ok(());
        }
        let cfg = self.config();
        let mut buf = FeedBatchBuffer::new();
        let mut ticker = tokio::time::interval(cfg.flush_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;

        loop {
            tokio::select! {
                biased;
                res = shutdown.changed() => {
                    if res.is_err() || *shutdown.borrow_and_update() {
                        break;
                    }
                }
                _ = ticker.tick() => {
                    self.flush_confirmed(sink, ks, sub, &mut buf, report).await?;
                }
                ev = sub.next_buffer_event(&cfg.namespace, &cfg.keyspace, cfg.include_previous) => {
                    let Some(item) = ev? else {
                        buf.reconcile_with_positions(&sub.partition_positions());
                        break;
                    };
                    buf.push_event(item);
                    buf.reconcile_with_positions(&sub.partition_positions());
                    if buf.confirmed_len() >= cfg.max_rows_per_file {
                        self.flush_confirmed(sink, ks, sub, &mut buf, report).await?;
                    }
                }
            }
        }

        if buf.has_pending() {
            self.confirm_pending_tail(sub, &mut buf, tail_confirm_timeout)
                .await?;
        }
        self.flush_confirmed(sink, ks, sub, &mut buf, report)
            .await?;
        Ok(())
    }

    pub(crate) async fn flush_confirmed(
        &self,
        sink: &impl CheckpointSink,
        ks: &KeyspaceRef,
        sub: &impl FeedStream,
        buf: &mut FeedBatchBuffer,
        report: &mut SyncReport,
    ) -> Result<(), LakehouseError> {
        let positions = sub.partition_positions();
        buf.reconcile_with_positions(&positions);
        if buf.confirmed_slice().is_empty() {
            return Ok(());
        }

        let next_token = sub.cursor_token()?;
        let condition = CursorCondition::Expected(report.state.cursor_token.clone());
        let outcome = self
            .export_records_with_condition(buf.confirmed_slice(), Some(next_token), &condition)
            .await?;
        if let Some(outcome) = outcome {
            apply_outcome(report, outcome);
            buf.clear_confirmed();
            let cursors = buf.checkpoint_cursors(&positions);
            self.mirror_checkpoints(sink, ks, &cursors).await;
        }
        Ok(())
    }

    async fn confirm_pending_tail(
        &self,
        sub: &mut impl FeedStream,
        buf: &mut FeedBatchBuffer,
        max_wait: Duration,
    ) -> Result<(), LakehouseError> {
        let targets = buf.pending_targets();
        if targets.is_empty() {
            return Ok(());
        }
        let cfg = self.config();
        let deadline = tokio::time::Instant::now() + max_wait;
        while !buf.all_targets_confirmed(&targets) {
            let Ok(item_res) = tokio::time::timeout_at(
                deadline,
                sub.next_buffer_event(&cfg.namespace, &cfg.keyspace, cfg.include_previous),
            )
            .await
            else {
                break;
            };
            let Some(ev) = item_res? else {
                break;
            };
            buf.push_event(ev);
            buf.reconcile_with_positions(&sub.partition_positions());
            if buf.confirmed_len() >= cfg.max_rows_per_file {
                break;
            }
        }
        buf.reconcile_with_positions(&sub.partition_positions());
        Ok(())
    }

    pub(crate) async fn mirror_checkpoints(
        &self,
        sink: &impl CheckpointSink,
        ks: &KeyspaceRef,
        cursors: &[(String, u64, u64)],
    ) {
        let cfg = self.config();
        if !cfg.commit_checkpoints || cursors.is_empty() {
            return;
        }
        for chunk in cursors.chunks(MAX_CHECKPOINT_CURSORS_PER_RPC) {
            if let Err(err) = sink.save_checkpoints(ks, &cfg.consumer_group, chunk).await {
                tracing::warn!(
                    namespace = %cfg.namespace,
                    keyspace = %cfg.keyspace,
                    consumer_group = %cfg.consumer_group,
                    chunk_len = chunk.len(),
                    error = %err,
                    "secondary StrataDB checkpoint mirroring failed after durable lakehouse commit"
                );
                return;
            }
        }
    }
}

#[cfg(test)]
#[path = "feed_runner_tests.rs"]
mod tests;
