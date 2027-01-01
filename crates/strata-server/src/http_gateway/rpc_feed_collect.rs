//! Atomic `LogPosition`-aligned item collector for Connect/HTTP-JSON `StrataFeed/Subscribe`.
//!
//! Ensures multi-operation atomic batches sharing one `(partition_id, position)` are never
//! split across `max_items` or `wait_ms` boundaries, and computes exact server-confirmed
//! `safe_cursors` that consumers can checkpoint without skipping trailing batch operations.

use std::collections::BTreeMap;
use std::time::Duration;

use futures::StreamExt;
use serde_json::Value;
use strata_proto::v1;
use tonic::Status;

use super::MAX_HTTP_RESPONSE_BYTES;
use super::rpc_feed::subscribe_item_to_json;

const TAIL_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

fn estimate_change_bytes(ch: &v1::ChangeEvent) -> usize {
    let body_bytes = match ch.kind.as_ref() {
        Some(v1::change_event::Kind::Upsert(u)) => u
            .new_json
            .len()
            .saturating_add(u.old_json.as_ref().map_or(0, bytes::Bytes::len)),
        Some(v1::change_event::Kind::Delete(d)) => d.old_json.len(),
        None => 0,
    };
    body_bytes
        .saturating_add(ch.encoded_key.len() * 2)
        .saturating_add(192)
}

pub(super) struct CollectedSubscribe {
    pub(super) items: Vec<Value>,
    pub(super) safe_cursors: BTreeMap<String, (u64, u64)>,
}

struct PendingPosition {
    epoch: u64,
    position: u64,
    items: Vec<Value>,
    bytes: usize,
}

#[derive(Default)]
struct CollectState {
    completed: Vec<Value>,
    pending: BTreeMap<String, PendingPosition>,
    safe_cursors: BTreeMap<String, (u64, u64)>,
    completed_changes: usize,
    pending_changes: usize,
    completed_bytes: usize,
    pending_bytes: usize,
}

impl CollectState {
    fn flush_partition(&mut self, pid: &str) {
        if let Some(pend) = self.pending.remove(pid) {
            self.pending_changes = self.pending_changes.saturating_sub(pend.items.len());
            self.pending_bytes = self.pending_bytes.saturating_sub(pend.bytes);
            self.completed_changes = self.completed_changes.saturating_add(pend.items.len());
            self.completed_bytes = self.completed_bytes.saturating_add(pend.bytes);
            self.completed.extend(pend.items);
            let norm_epoch = if pend.position == 0 {
                0
            } else {
                pend.epoch.max(1)
            };
            self.safe_cursors
                .insert(pid.to_owned(), (norm_epoch, pend.position));
        }
    }

    fn clear_pending(&mut self) {
        self.pending.clear();
        self.pending_changes = 0;
        self.pending_bytes = 0;
    }

    fn on_change(&mut self, ch: v1::ChangeEvent, max_items: usize) -> bool {
        let est_bytes = estimate_change_bytes(&ch);
        let (pid, epoch, pos) = ch.cursor.as_ref().map_or_else(
            || (String::new(), 0_u64, 0_u64),
            |c| (c.partition_id.clone(), c.epoch, c.position),
        );
        if self.pending.get(&pid).is_some_and(|p| pos > p.position) {
            self.flush_partition(&pid);
            if self.completed_changes >= max_items
                || self.completed_bytes >= MAX_HTTP_RESPONSE_BYTES
            {
                self.clear_pending();
                return true;
            }
        }
        let val = subscribe_item_to_json(v1::SubscribeItem {
            item: Some(v1::subscribe_item::Item::Change(ch)),
        });
        let entry = self.pending.entry(pid).or_insert_with(|| PendingPosition {
            epoch,
            position: pos,
            items: Vec::new(),
            bytes: 0,
        });
        entry.epoch = epoch;
        entry.position = pos;
        entry.bytes = entry.bytes.saturating_add(est_bytes);
        entry.items.push(val);
        self.pending_changes = self.pending_changes.saturating_add(1);
        self.pending_bytes = self.pending_bytes.saturating_add(est_bytes);

        let over_items = self.completed_changes + self.pending_changes > max_items;
        let over_bytes =
            self.completed_bytes.saturating_add(self.pending_bytes) > MAX_HTTP_RESPONSE_BYTES;
        if self.completed_changes > 0 && (over_items || over_bytes) {
            self.clear_pending();
            return true;
        }
        false
    }

    fn on_heartbeat(&mut self, hb: &v1::FeedCursor, max_items: usize) -> bool {
        if self
            .pending
            .get(&hb.partition_id)
            .is_some_and(|p| hb.position >= p.position)
        {
            self.flush_partition(&hb.partition_id);
        }
        if self.completed_changes >= max_items {
            self.clear_pending();
            return true;
        }
        false
    }

    fn on_sealed(&mut self, sealed: v1::PartitionSealed, single_partition: bool) -> bool {
        self.flush_partition(&sealed.partition_id);
        self.completed
            .push(subscribe_item_to_json(v1::SubscribeItem {
                item: Some(v1::subscribe_item::Item::Sealed(sealed)),
            }));
        single_partition
    }

    fn apply_drain_item(&mut self, item: v1::SubscribeItem) {
        match item.item {
            Some(v1::subscribe_item::Item::Change(ch)) => {
                let (pid, pos) = ch.cursor.as_ref().map_or_else(
                    || (String::new(), 0_u64),
                    |c| (c.partition_id.clone(), c.position),
                );
                let Some(entry) = self.pending.get_mut(&pid) else {
                    return;
                };
                if pos == entry.position {
                    let est = estimate_change_bytes(&ch);
                    entry.bytes = entry.bytes.saturating_add(est);
                    entry.items.push(subscribe_item_to_json(v1::SubscribeItem {
                        item: Some(v1::subscribe_item::Item::Change(ch)),
                    }));
                    self.pending_changes = self.pending_changes.saturating_add(1);
                    self.pending_bytes = self.pending_bytes.saturating_add(est);
                } else if pos > entry.position {
                    self.flush_partition(&pid);
                }
            }
            Some(v1::subscribe_item::Item::Heartbeat(hb)) => {
                if self
                    .pending
                    .get(&hb.partition_id)
                    .is_some_and(|p| hb.position >= p.position)
                {
                    self.flush_partition(&hb.partition_id);
                }
            }
            Some(v1::subscribe_item::Item::Sealed(s))
                if self.pending.contains_key(&s.partition_id) =>
            {
                self.flush_partition(&s.partition_id);
                self.completed
                    .push(subscribe_item_to_json(v1::SubscribeItem {
                        item: Some(v1::subscribe_item::Item::Sealed(s)),
                    }));
            }
            Some(v1::subscribe_item::Item::Sealed(_)) | None => {}
        }
    }
}

pub(super) async fn collect_subscribe_items<S>(
    stream: &mut S,
    max_items: usize,
    wait_ms: u64,
    single_partition: bool,
) -> Result<CollectedSubscribe, Status>
where
    S: futures::Stream<Item = Result<v1::SubscribeItem, Status>> + Unpin,
{
    let mut state = CollectState::default();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(wait_ms);
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        match tokio::time::timeout(remaining, stream.next()).await {
            Ok(Some(Ok(item))) => {
                let done = match item.item {
                    Some(v1::subscribe_item::Item::Change(ch)) => state.on_change(ch, max_items),
                    Some(v1::subscribe_item::Item::Heartbeat(hb)) => {
                        state.on_heartbeat(&hb, max_items)
                    }
                    Some(v1::subscribe_item::Item::Sealed(s)) => {
                        state.on_sealed(s, single_partition)
                    }
                    None => false,
                };
                if done {
                    break;
                }
            }
            Ok(Some(Err(status))) => return Err(status),
            Ok(None) | Err(_) => break,
        }
    }
    if state.completed.is_empty() && !state.pending.is_empty() {
        drain_pending_tail(stream, &mut state).await?;
    }
    Ok(CollectedSubscribe {
        items: state.completed,
        safe_cursors: state.safe_cursors,
    })
}

async fn drain_pending_tail<S>(stream: &mut S, state: &mut CollectState) -> Result<(), Status>
where
    S: futures::Stream<Item = Result<v1::SubscribeItem, Status>> + Unpin,
{
    let drain_deadline = tokio::time::Instant::now() + TAIL_DRAIN_TIMEOUT;
    while !state.pending.is_empty() {
        let remaining = drain_deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        match tokio::time::timeout(remaining, stream.next()).await {
            Ok(Some(Ok(item))) => state.apply_drain_item(item),
            Ok(Some(Err(status))) => return Err(status),
            Ok(None) | Err(_) => break,
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use futures::stream;
    use strata_proto::v1;

    use super::collect_subscribe_items;

    fn change_item(pid: &str, epoch: u64, pos: u64, key: &str) -> v1::SubscribeItem {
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
                encoded_key: Bytes::from(key.as_bytes().to_vec()),
                committed_at_micros: 1,
                kind: Some(v1::change_event::Kind::Upsert(v1::UpsertEvent {
                    old_json: None,
                    new_json: Bytes::from_static(br#"{"ok":true}"#),
                    version: Some(v1::DocumentVersion {
                        epoch,
                        position: pos,
                    }),
                })),
            })),
        }
    }

    fn heartbeat_item(pid: &str, epoch: u64, pos: u64) -> v1::SubscribeItem {
        v1::SubscribeItem {
            item: Some(v1::subscribe_item::Item::Heartbeat(v1::FeedCursor {
                partition_id: pid.to_owned(),
                epoch,
                position: pos,
            })),
        }
    }

    #[tokio::test]
    async fn drops_incomplete_trailing_batch_on_max_items_instead_of_splitting() {
        // Position 1 has 2 ops; position 2 has 4 ops. With max_items=4, position 2 would
        // overflow max_items, so collector must return only position 1 completely.
        let mut s = stream::iter(
            [
                change_item("p0", 1, 1, "k1"),
                change_item("p0", 1, 1, "k2"),
                change_item("p0", 1, 2, "k3"),
                change_item("p0", 1, 2, "k4"),
                change_item("p0", 1, 2, "k5"),
                change_item("p0", 1, 2, "k6"),
                heartbeat_item("p0", 1, 2),
            ]
            .into_iter()
            .map(Ok),
        );
        let collected = collect_subscribe_items(&mut s, 4, 200, true)
            .await
            .expect("collect");
        assert_eq!(collected.items.len(), 2);
        assert_eq!(collected.safe_cursors.get("p0"), Some(&(1, 1)));
    }

    #[tokio::test]
    async fn drains_oversized_first_position_atomically_without_livelock() {
        // Position 1 alone has 5 ops while max_items=3: must deliver all 5 ops together.
        let mut s = stream::iter(
            [
                change_item("p0", 1, 1, "k1"),
                change_item("p0", 1, 1, "k2"),
                change_item("p0", 1, 1, "k3"),
                change_item("p0", 1, 1, "k4"),
                change_item("p0", 1, 1, "k5"),
                heartbeat_item("p0", 1, 1),
            ]
            .into_iter()
            .map(Ok),
        );
        let collected = collect_subscribe_items(&mut s, 3, 200, true)
            .await
            .expect("collect");
        assert_eq!(collected.items.len(), 5);
        assert_eq!(collected.safe_cursors.get("p0"), Some(&(1, 1)));
    }

    #[tokio::test]
    async fn stops_collecting_when_cumulative_response_byte_budget_exceeded() {
        let big = Bytes::from(format!(r#"{{"pad":"{}"}}"#, "x".repeat(5 * 1024 * 1024)));
        let make_big = |pos: u64, key: &str| v1::SubscribeItem {
            item: Some(v1::subscribe_item::Item::Change(v1::ChangeEvent {
                cursor: Some(v1::FeedCursor {
                    partition_id: "p0".to_owned(),
                    epoch: 1,
                    position: pos,
                }),
                key: Some(v1::TupleKey {
                    components: vec![v1::KeyValue {
                        value: Some(v1::key_value::Value::StringValue(key.to_owned())),
                    }],
                }),
                encoded_key: Bytes::from(key.as_bytes().to_vec()),
                committed_at_micros: 1,
                kind: Some(v1::change_event::Kind::Upsert(v1::UpsertEvent {
                    old_json: None,
                    new_json: big.clone(),
                    version: Some(v1::DocumentVersion {
                        epoch: 1,
                        position: pos,
                    }),
                })),
            })),
        };
        let mut s = stream::iter(
            [
                make_big(1, "k1"),
                make_big(2, "k2"),
                heartbeat_item("p0", 1, 2),
            ]
            .into_iter()
            .map(Ok),
        );
        let collected = collect_subscribe_items(&mut s, 100, 200, true)
            .await
            .expect("collect");
        assert_eq!(collected.items.len(), 1);
        assert_eq!(collected.safe_cursors.get("p0"), Some(&(1, 1)));
    }
}
