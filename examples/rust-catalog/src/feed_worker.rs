//! Background pull change-feed workers reacting to product stock updates and
//! hold delete/expiry tombstones.

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::Result;
use stratadb_client::{
    FeedChangeEvent, FeedItemEvent, FeedStartMode, FeedSubscription, KeyspaceRef, OnPositionExpired,
};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::catalog::{
    CatalogAlert, CatalogService, HOLDS_KS, InventoryHold, LOW_STOCK_THRESHOLD, NAMESPACE,
    PRODUCTS_KS, Product, refund_idempotency_key,
};

pub const PRODUCT_CONSUMER_GROUP: &str = "catalog_low_stock";
pub const HOLD_CONSUMER_GROUP: &str = "catalog_hold_refund";

#[derive(Clone, Copy)]
enum FeedKind {
    Products,
    Holds,
}

impl FeedKind {
    const fn keyspace(self) -> &'static str {
        match self {
            Self::Products => PRODUCTS_KS,
            Self::Holds => HOLDS_KS,
        }
    }

    const fn consumer_group(self) -> &'static str {
        match self {
            Self::Products => PRODUCT_CONSUMER_GROUP,
            Self::Holds => HOLD_CONSUMER_GROUP,
        }
    }

    async fn handle(self, catalog: &CatalogService, ev: &FeedChangeEvent) -> Result<()> {
        match self {
            Self::Products => handle_product_change(catalog, ev).await,
            Self::Holds => handle_hold_change(catalog, ev).await,
        }
    }
}

/// Spawns live `products` and `holds` pull change-feed workers that run until `shutdown_rx` turns true.
pub async fn spawn_feed_workers(
    catalog: CatalogService,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<Vec<JoinHandle<()>>> {
    let products_ks = KeyspaceRef::new(NAMESPACE, PRODUCTS_KS);
    let holds_ks = KeyspaceRef::new(NAMESPACE, HOLDS_KS);

    catalog
        .client()
        .ensure_consumer(&products_ks, PRODUCT_CONSUMER_GROUP, "rust-catalog")
        .await?;
    catalog
        .client()
        .ensure_consumer(&holds_ks, HOLD_CONSUMER_GROUP, "rust-catalog")
        .await?;

    let product_task = tokio::spawn(run_feed_loop(
        catalog.clone(),
        FeedKind::Products,
        shutdown_rx.clone(),
    ));
    let hold_task = tokio::spawn(run_feed_loop(catalog, FeedKind::Holds, shutdown_rx));
    Ok(vec![product_task, hold_task])
}

async fn run_feed_loop(
    catalog: CatalogService,
    kind: FeedKind,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let ks = KeyspaceRef::new(NAMESPACE, kind.keyspace());
    let consumer_group = kind.consumer_group();
    while !*shutdown_rx.borrow() {
        // Always subscribe from persisted checkpoint so reconnects and restarts resume
        // strictly after already-processed positions (StrataDB starts at position 0 when
        // no checkpoint exists yet).
        let Ok(mut sub) = catalog
            .client()
            .subscribe(
                &ks,
                consumer_group,
                FeedStartMode::FromCheckpoint,
                OnPositionExpired::RestartFromEarliest,
                64,
            )
            .await
        else {
            if wait_retry_or_shutdown(&mut shutdown_rx).await {
                return;
            }
            continue;
        };

        let should_stop = drain_subscription(&catalog, &ks, kind, &mut sub, &mut shutdown_rx).await;
        if should_stop || wait_retry_or_shutdown(&mut shutdown_rx).await {
            return;
        }
    }
}

/// Tracks the latest processed `(epoch, position)` per partition and only releases a
/// position for checkpointing once a strictly higher position, a heartbeat covering that
/// position, or a split lineage event confirms all ops of a multi-op batch at that
/// `LogPosition` have been handled.
#[derive(Debug, Default)]
pub struct PendingCheckpoints {
    pending: BTreeMap<String, (u64, u64)>,
}

impl PendingCheckpoints {
    /// Flushes any strictly earlier pending position on `partition_id` before processing
    /// an event at `next_position`.
    pub fn take_completed_before(
        &mut self,
        partition_id: &str,
        next_position: u64,
    ) -> Option<(String, u64, u64)> {
        let ready = self
            .pending
            .get(partition_id)
            .is_some_and(|&(_, prev_pos)| next_position > prev_pos);
        if ready {
            let (epoch, pos) = self.pending.remove(partition_id)?;
            Some((partition_id.to_owned(), epoch, pos))
        } else {
            None
        }
    }

    /// Marks `position` as handled while keeping it deferred until its batch boundary closes.
    pub fn mark_processed(&mut self, partition_id: &str, epoch: u64, position: u64) {
        let should_update = self
            .pending
            .get(partition_id)
            .is_none_or(|&(_, prev_pos)| position >= prev_pos);
        if should_update {
            let normalized_epoch = if position == 0 { 0 } else { epoch.max(1) };
            self.pending
                .insert(partition_id.to_owned(), (normalized_epoch, position));
        }
    }

    /// Flushes a pending checkpoint once a server heartbeat confirms all ops up to `position`.
    pub fn take_completed_on_heartbeat(
        &mut self,
        partition_id: &str,
        position: u64,
    ) -> Option<(String, u64, u64)> {
        let ready = self
            .pending
            .get(partition_id)
            .is_some_and(|&(_, prev_pos)| position >= prev_pos);
        if ready {
            let (epoch, pos) = self.pending.remove(partition_id)?;
            Some((partition_id.to_owned(), epoch, pos))
        } else {
            None
        }
    }

    /// Flushes a pending checkpoint when a partition seals for split lineage.
    pub fn take_completed_on_lineage(&mut self, partition_id: &str) -> Option<(String, u64, u64)> {
        let (epoch, pos) = self.pending.remove(partition_id)?;
        Some((partition_id.to_owned(), epoch, pos))
    }
}

async fn drain_subscription(
    catalog: &CatalogService,
    ks: &KeyspaceRef,
    kind: FeedKind,
    sub: &mut FeedSubscription,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    let mut pending = PendingCheckpoints::default();
    loop {
        if *shutdown_rx.borrow() {
            return true;
        }
        tokio::select! {
            biased;
            _ = shutdown_rx.changed() => return true,
            ev = sub.next_event() => match ev {
                Ok(Some(item)) => {
                    if !handle_feed_item(catalog, ks, kind, &mut pending, item).await {
                        return false;
                    }
                }
                Ok(None) | Err(_) => return false,
            }
        }
    }
}

async fn handle_feed_item(
    catalog: &CatalogService,
    ks: &KeyspaceRef,
    kind: FeedKind,
    pending: &mut PendingCheckpoints,
    item: FeedItemEvent,
) -> bool {
    let consumer_group = kind.consumer_group();
    match item {
        FeedItemEvent::Change(change) => {
            if let Some((pid, epoch, pos)) =
                pending.take_completed_before(&change.partition_id, change.position)
                && !persist_checkpoint(catalog, ks, consumer_group, pid, epoch, pos).await
            {
                return false;
            }
            if let Err(err) = kind.handle(catalog, &change).await {
                tracing::warn!(
                    error = %err,
                    consumer_group,
                    partition_id = %change.partition_id,
                    position = change.position,
                    "process feed event failed; will retry from last checkpoint"
                );
                return false;
            }
            pending.mark_processed(&change.partition_id, change.epoch, change.position);
            true
        }
        FeedItemEvent::Heartbeat {
            partition_id,
            position,
            ..
        } => {
            if let Some((pid, epoch, pos)) =
                pending.take_completed_on_heartbeat(&partition_id, position)
            {
                return persist_checkpoint(catalog, ks, consumer_group, pid, epoch, pos).await;
            }
            true
        }
        FeedItemEvent::Lineage { partition_id, .. } => {
            if let Some((pid, epoch, pos)) = pending.take_completed_on_lineage(&partition_id) {
                return persist_checkpoint(catalog, ks, consumer_group, pid, epoch, pos).await;
            }
            true
        }
        _ => true,
    }
}

async fn persist_checkpoint(
    catalog: &CatalogService,
    ks: &KeyspaceRef,
    consumer_group: &str,
    partition_id: String,
    epoch: u64,
    position: u64,
) -> bool {
    if let Err(err) = catalog
        .client()
        .checkpoint(
            ks,
            consumer_group,
            &[(partition_id.clone(), epoch, position)],
        )
        .await
    {
        tracing::warn!(
            error = %err,
            consumer_group,
            partition_id = %partition_id,
            position,
            "checkpoint feed cursor failed; reconnecting"
        );
        return false;
    }
    true
}

/// Evaluates a single `products` change event and records a `low-stock` alert when stock <= 5.
pub async fn handle_product_change(catalog: &CatalogService, ev: &FeedChangeEvent) -> Result<()> {
    if ev.is_delete {
        return Ok(());
    }
    let Some(bytes) = ev.new_json.as_deref() else {
        return Ok(());
    };
    let product: Product = serde_json::from_slice(bytes)?;
    if product.stock <= LOW_STOCK_THRESHOLD {
        let alert = CatalogAlert {
            kind: "low-stock".to_owned(),
            sku: product.sku.clone(),
            message: format!("{} is down to {} unit(s)", product.title, product.stock),
            position: ev.position,
        };
        let alert_id = format!("{}-p{}", product.sku, ev.position);
        catalog.record_alert(&alert_id, &alert).await?;
    }
    Ok(())
}

/// Evaluates a single `holds` change event: on delete or TTL expiry, uses the tombstone's
/// previous document (`old_json`) to atomically refund stock back to the product.
pub async fn handle_hold_change(catalog: &CatalogService, ev: &FeedChangeEvent) -> Result<()> {
    if !ev.is_delete {
        return Ok(());
    }
    let Some(bytes) = ev.old_json.as_deref() else {
        return Ok(());
    };
    let hold: InventoryHold = serde_json::from_slice(bytes)?;
    let idem_key = refund_idempotency_key(&hold.hold_id);
    catalog.refund_stock_idempotent(&hold, &idem_key).await?;

    let alert = CatalogAlert {
        kind: "hold-released".to_owned(),
        sku: hold.sku.clone(),
        message: format!(
            "Released hold {} (+{} unit(s) refunded for {})",
            hold.hold_id, hold.quantity, hold.customer
        ),
        position: ev.position,
    };
    let alert_id = format!("{}-p{}", hold.hold_id, ev.position);
    catalog.record_alert(&alert_id, &alert).await?;
    Ok(())
}

async fn wait_retry_or_shutdown(shutdown_rx: &mut watch::Receiver<bool>) -> bool {
    if *shutdown_rx.borrow() {
        return true;
    }
    tokio::select! {
        biased;
        _ = shutdown_rx.changed() => *shutdown_rx.borrow(),
        () = tokio::time::sleep(Duration::from_millis(250)) => *shutdown_rx.borrow(),
    }
}

#[cfg(test)]
mod tests {
    use super::PendingCheckpoints;

    #[test]
    fn pending_checkpoints_defers_same_position_multi_op_batches() {
        let mut pending = PendingCheckpoints::default();

        // Op 0 at position 5: nothing prior to flush; position 5 stays pending.
        assert_eq!(pending.take_completed_before("p0", 5), None);
        pending.mark_processed("p0", 1, 5);

        // Op 1 at the same position 5: MUST NOT flush position 5 yet so a mid-batch
        // failure or shutdown replays from before position 5.
        assert_eq!(pending.take_completed_before("p0", 5), None);
        pending.mark_processed("p0", 1, 5);

        // Next event at strictly higher position 6 confirms all ops at position 5 finished.
        assert_eq!(
            pending.take_completed_before("p0", 6),
            Some(("p0".to_owned(), 1, 5))
        );
        pending.mark_processed("p0", 1, 6);

        // Heartbeat covering position 6 flushes position 6.
        assert_eq!(pending.take_completed_on_heartbeat("p0", 5), None);
        assert_eq!(
            pending.take_completed_on_heartbeat("p0", 6),
            Some(("p0".to_owned(), 1, 6))
        );
        assert_eq!(pending.take_completed_on_heartbeat("p0", 6), None);

        // Lineage flushes any pending position on a sealing partition.
        pending.mark_processed("p0", 2, 7);
        assert_eq!(
            pending.take_completed_on_lineage("p0"),
            Some(("p0".to_owned(), 2, 7))
        );
    }
}
