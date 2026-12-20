//! The four pluggable substrate seam traits and the deterministic [`Env`] bundle.

use std::future::Future;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rand::RngCore;

use crate::types::{
    ByteRange, DurabilityClass, Epoch, LogEntry, LogError, LogPoint, LogPosition,
    LogRecoveryCheckpoint, LogReplayAnchor, LogReplayPage, LogReplayView, MonoTime, Object,
    ObjectMeta, ObjectPath, PutMode, Redundancy, ReplicaMeta, StoreError, Stored, TransportError,
    WallTime,
};
use crate::{ChildObjectListing, ChildObjectPage, PutAdmission, listing::PagedChildObjects};

/// One shallow listing page and its opaque continuation, if more pages may follow.
#[derive(Debug)]
pub struct ChildPrefixPage {
    pub prefixes: Vec<ObjectPath>,
    pub continuation: Option<String>,
}

/// Cold tier, archive, coordination records, and stateless object-store log (`OS1`–`OS12`).
pub trait ObjectStore: Send + Sync {
    /// Declared availability-zone redundancy (`OS12`).
    fn redundancy(&self) -> Redundancy;

    /// Fetches an object or byte range (`OS4`, `OS5`).
    ///
    /// A successful read confirms that the returned version is durable according to
    /// the store's guarantees, including when the write returned [`StoreError::Indeterminate`].
    fn get(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> impl Future<Output = Result<Object, StoreError>> + Send;

    /// Reads from the same namespace with the same durability guarantees as [`Self::get`].
    /// Adapters can isolate blocking readback work so a caller can cancel it during shutdown.
    fn get_for_readback(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> impl Future<Output = Result<Object, StoreError>> + Send {
        self.get(path, range)
    }

    /// Fetches object metadata without reading the body (`OS7`).
    fn head(
        &self,
        path: &ObjectPath,
    ) -> impl Future<Output = Result<ObjectMeta, StoreError>> + Send;

    /// Conditionally writes an object (`OS1`, `OS2`, `OS3`, `OS11`).
    fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> impl Future<Output = Result<Stored, StoreError>> + Send;

    /// Performs the same conditional write as [`Self::put`] for background work.
    /// Adapters can isolate blocking I/O from runtime teardown. A dispatched
    /// write may finish even after the caller cancels.
    fn put_background(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> impl Future<Output = Result<Stored, StoreError>> + Send {
        self.put(path, body, mode)
    }

    /// Conditionally writes an object with admission at dispatch.
    ///
    /// Implementations must invoke admission once at the point where they enqueue
    /// or apply the prepared write, after asynchronous preparation. A denied or
    /// cancelled pre-dispatch write must never reach storage. After dispatch, the
    /// original conditional token orders the write even if the caller cancels.
    /// `AlreadyExists` and `Precondition` guarantee that this call did not write.
    /// Adapters must return `Indeterminate` if a request may have committed, even
    /// if a later provider response reported a conditional rejection.
    /// Adapters without a dispatch boundary fail closed.
    fn put_admitted<A: PutAdmission>(
        &self,
        _path: &ObjectPath,
        _body: Bytes,
        _mode: PutMode,
        _admission: A,
    ) -> impl Future<Output = Result<Stored, A::Error>> + Send {
        std::future::ready(Err(
            StoreError::Invalid("no guarded put support".into()).into()
        ))
    }

    /// Performs a background write with the same dispatch and admission guarantees
    /// as [`Self::put_admitted`].
    fn put_admitted_background<A: PutAdmission>(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
        admission: A,
    ) -> impl Future<Output = Result<Stored, A::Error>> + Send {
        self.put_admitted(path, body, mode, admission)
    }

    /// Lists objects under `prefix` in ascending lexicographical order (`OS6`).
    fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> impl Future<Output = Result<Vec<ObjectMeta>, StoreError>> + Send;

    /// Lists objects for verification whose caller may cancel on a deadline.
    /// Adapters can isolate blocking enumeration from writes and runtime teardown.
    /// Callers confirm selected objects with [`Self::get_for_readback`].
    fn list_for_readback(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> impl Future<Output = Result<Vec<ObjectMeta>, StoreError>> + Send {
        self.list(prefix, start_after)
    }

    /// Lists up to `limit` immediate object children.
    ///
    /// Use `None` for the first page, then pass the returned opaque continuation with the
    /// same prefix and limit. A page can be empty and still have a continuation. The
    /// cursor remains usable after cancelling a request or a failed request.
    /// The default pages the result of a recursive listing for older adapters.
    fn list_child_objects_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<ChildObjectPage, StoreError>> + Send {
        async move {
            let after = ChildObjectPage::path_cursor(prefix, continuation)?;
            let objects = self.list(Some(prefix), after.as_ref()).await?;
            Ok(ChildObjectPage::from_ordered(
                objects
                    .into_iter()
                    .map(|object| object.path)
                    .filter(|path| path.is_direct_child_of(prefix)),
                limit,
            ))
        }
    }

    /// Lists a shallow object page for verification whose caller may cancel.
    /// Uses the same continuation tokens as [`Self::list_child_objects_page`].
    fn list_child_objects_page_for_readback(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<ChildObjectPage, StoreError>> + Send {
        self.list_child_objects_page(prefix, continuation, limit)
    }

    /// Starts a shallow traversal with pages of up to `limit` paths. Adapters
    /// can keep the enumeration open across pages. Readback traversals support
    /// deadline cancellation independently of writes and runtime teardown.
    fn child_object_listing(
        &self,
        prefix: &ObjectPath,
        limit: NonZeroUsize,
        for_readback: bool,
    ) -> Box<dyn ChildObjectListing + '_> {
        Box::new(PagedChildObjects {
            store: self,
            prefix: prefix.clone(),
            limit,
            for_readback,
            continuation: None,
        })
    }

    /// Lists immediate child prefixes, without returning objects below them.
    ///
    /// Production adapters should discover these prefixes without walking
    /// their contents. The default supports adapters with only recursive listing.
    fn list_child_prefixes(
        &self,
        prefix: &ObjectPath,
    ) -> impl Future<Output = Result<Vec<ObjectPath>, StoreError>> + Send {
        async move {
            let parent = format!("{prefix}/");
            self.list(Some(prefix), None)
                .await?
                .iter()
                .filter_map(|meta| {
                    let (child, _) = meta.path.as_str().strip_prefix(&parent)?.split_once('/')?;
                    Some(
                        prefix
                            .child(child)
                            .map_err(|e| StoreError::Invalid(e.to_string())),
                    )
                })
                .collect::<Result<std::collections::BTreeSet<_>, _>>()
                .map(|paths| paths.into_iter().collect())
        }
    }

    /// Lists one page of immediate child prefixes in store-dependent order.
    ///
    /// Start with `None`, then pass the returned continuation with the same prefix.
    /// A continuation remains usable after an error or cancellation. A page can be
    /// empty even when it has a continuation. Adapters without native pagination
    /// can return their entire shallow listing as a single page.
    fn list_child_prefixes_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
    ) -> impl Future<Output = Result<ChildPrefixPage, StoreError>> + Send {
        async move {
            if continuation.is_some() {
                return Err(StoreError::Invalid(
                    "unexpected child prefix continuation".into(),
                ));
            }
            Ok(ChildPrefixPage {
                prefixes: self.list_child_prefixes(prefix).await?,
                continuation: None,
            })
        }
    }

    /// Idempotently removes an object (`OS8`). Deleting a missing path succeeds.
    fn delete(&self, path: &ObjectPath) -> impl Future<Output = Result<(), StoreError>> + Send;
}

/// Hot-tier durable local log device for a partition (`LD1`–`LD5`).
pub trait LogDevice: Send + Sync {
    /// Declared durability class (`LD5`).
    fn durability(&self) -> DurabilityClass;

    /// Durably appends entries, optionally truncating entries strictly after `truncate_after` (`LD1`, `LD4`).
    fn append(
        &self,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> impl Future<Output = Result<(), LogError>> + Send;

    /// Appends only while the confirmed replay attachment and durable promise match.
    /// Devices exposing reclaimed history must verify both in the same write order
    /// as resets, cuts, and metadata updates. An empty append checks the guard.
    fn append_with_replay_anchor(
        &self,
        _anchor: &LogReplayAnchor,
        _epoch: Epoch,
        _truncate_after: Option<LogPosition>,
        _entries: &[LogEntry],
    ) -> impl Future<Output = Result<(), LogError>> + Send {
        std::future::ready(Err(LogError::ReplayAnchorChanged))
    }

    /// Durably resets the log to empty at the given base point and discards the recovery checkpoint (`LD4`).
    fn reset(&self, base: LogPoint) -> impl Future<Output = Result<(), LogError>> + Send;

    /// Reads up to `max` entries starting at or after `from` in ascending position order (`LD2`).
    fn read(
        &self,
        from: LogPosition,
        max: usize,
    ) -> impl Future<Output = Result<Vec<LogEntry>, LogError>> + Send;

    /// Reads one confirmed replay page.
    ///
    /// Devices that expose a base return it from the same view as the entries,
    /// including on an empty page. The retained suffix after that base is
    /// contiguous. A caller replaying several pages serializes replay with
    /// operations that change the log and verifies that the base agrees across pages.
    fn read_for_replay(
        &self,
        from: LogPosition,
        max: usize,
    ) -> impl Future<Output = Result<LogReplayPage, LogError>> + Send {
        async move {
            Ok(LogReplayPage {
                base: None,
                entries: self.read(from, max).await?,
            })
        }
    }

    /// Reads confirmed entries with their exact replay base and optional context.
    /// A context-aware device returns both from one view even on an empty page.
    /// Context belongs to a nonzero base and must be discarded on reset, even
    /// when the replacement base has the same position and epoch.
    fn read_replay_view(
        &self,
        from: LogPosition,
        max: usize,
    ) -> impl Future<Output = Result<LogReplayView, LogError>> + Send {
        async move { Ok(self.read_for_replay(from, max).await?.into()) }
    }

    /// Runs a short callback against a stable, confirmed replay anchor.
    ///
    /// Devices supporting live history replacement must serialize the callback
    /// with reset and cut publication and return `Ok(None)` while one is in flight.
    /// Live anchors carry the identity of the journal attachment that supplied them.
    /// The callback must not reenter the device or wait on other work.
    /// The default passes no anchor. On these devices resets and reclamation
    /// must be coordinated externally with users caching journal history.
    fn with_replay_anchor<T>(
        &self,
        inspect: impl FnOnce(Option<LogReplayAnchor>) -> T,
    ) -> Result<Option<T>, LogError> {
        Ok(Some(inspect(None)))
    }

    /// Advises the device that entries strictly before `position` are archived and may be reclaimed.
    fn trim_before(
        &self,
        position: LogPosition,
    ) -> impl Future<Output = Result<(), LogError>> + Send;

    /// Durably persists replica metadata such as `promised_epoch` (`LD4`, `A1`).
    ///
    /// Implementations must enforce monotonic `promised_epoch` updates atomically so
    /// concurrent or stale calls with a lower epoch never regress durable metadata.
    fn save_meta(&self, meta: &ReplicaMeta) -> impl Future<Output = Result<(), LogError>> + Send;

    /// Saves monotonic replica metadata only if the confirmed replay attachment still matches.
    /// Devices exposing reclaimed history must check the attachment in the same write order
    /// as resets, cuts, and metadata updates, even when the metadata would be unchanged.
    fn save_meta_with_replay_anchor(
        &self,
        _anchor: &LogReplayAnchor,
        _meta: &ReplicaMeta,
    ) -> impl Future<Output = Result<(), LogError>> + Send {
        std::future::ready(Err(LogError::ReplayAnchorChanged))
    }

    /// Loads durable replica metadata if previously saved.
    fn load_meta(&self) -> impl Future<Output = Result<Option<ReplicaMeta>, LogError>> + Send;

    /// Reads the confirmed replay anchor and durable metadata from the same view.
    ///
    /// Devices supporting live replay anchors must read both together with no
    /// anchor or replica metadata publication in flight. Returns `None` while
    /// this view is temporarily unavailable or if the device has no live anchor.
    fn read_replay_metadata(
        &self,
    ) -> impl Future<Output = Result<Option<(LogReplayAnchor, Option<ReplicaMeta>)>, LogError>> + Send
    {
        std::future::ready(Ok(None))
    }

    /// Runs a short callback while the durable promise equals `epoch` and cannot change.
    /// The callback may install in-memory state or start an operation that completes asynchronously.
    /// The callback must neither reenter the log device nor block on other work.
    /// Returns `None` while the promise cannot be checked without waiting.
    /// A different promise or an unsupported device returns `Some(false)`.
    fn with_promised_epoch(
        &self,
        _epoch: Epoch,
        _install: impl FnOnce() -> bool,
    ) -> Result<Option<bool>, LogError> {
        Ok(Some(false))
    }

    /// Runs a short callback while both the promise and replay anchor are stable.
    /// Devices exposing live replay anchors must check both in one guarded view.
    /// The callback must neither reenter the device nor wait on other work.
    /// Returns `None` while either check is temporarily unavailable.
    fn with_promised_replay_anchor(
        &self,
        epoch: Epoch,
        inspect: impl FnOnce(Option<LogReplayAnchor>) -> bool,
    ) -> Result<Option<bool>, LogError> {
        self.with_promised_epoch(epoch, || inspect(None))
    }

    /// Durably replaces the advisory recovery checkpoint without changing replica metadata.
    fn save_recovery_checkpoint(
        &self,
        _checkpoint: LogRecoveryCheckpoint,
    ) -> impl Future<Output = Result<(), LogError>> + Send {
        std::future::ready(Err(LogError::Io(
            "log recovery checkpoints are unsupported".into(),
        )))
    }

    /// Saves a recovery checkpoint only while the confirmed attachment and promise match.
    /// Devices with reclaimed history must check both in the same order as journal writes.
    fn save_recovery_checkpoint_with_replay_anchor(
        &self,
        _anchor: &LogReplayAnchor,
        _epoch: Epoch,
        _checkpoint: LogRecoveryCheckpoint,
    ) -> impl Future<Output = Result<(), LogError>> + Send {
        std::future::ready(Err(LogError::ReplayAnchorChanged))
    }

    /// Loads the last recovery checkpoint, if the device supports it and has one.
    fn load_recovery_checkpoint(
        &self,
    ) -> impl Future<Output = Result<Option<LogRecoveryCheckpoint>, LogError>> + Send {
        std::future::ready(Ok(None))
    }
}

/// Node-to-node RPC transport seam (`TR1`–`TR4`).
pub trait Transport: Send + Sync {
    /// Sends an opaque framed peer message to `peer_id` and awaits a reply (`TR2`, `TR3`).
    fn call(
        &self,
        peer_id: &str,
        method: &str,
        payload: Bytes,
    ) -> impl Future<Output = Result<Bytes, TransportError>> + Send;
}

/// Monotonic and wall-clock time seam (`CK1`–`CK3`).
pub trait Clock: Send + Sync {
    /// Monotonic nanoseconds since an arbitrary epoch; never decreases (`CK1`).
    fn now(&self) -> MonoTime;

    /// Wall-clock microseconds since Unix epoch (`CK2`). Used only for HLC timestamps.
    fn wall(&self) -> WallTime;

    /// Suspends until at least `now() + duration` (`CK3`).
    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send {
        async move {
            let delta_ns = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
            self.sleep_until(MonoTime(self.now().0.saturating_add(delta_ns)))
                .await;
        }
    }

    /// Suspends until `now()` reaches the absolute monotonic `deadline` (`CK3`).
    fn sleep_until(&self, deadline: MonoTime) -> impl Future<Output = ()> + Send;
}

/// Static-dispatch environment bundle injected into every engine component.
pub trait Env: Send + Sync + 'static {
    type PrimaryStore: ObjectStore;
    type Log: LogDevice;
    type PeerTransport: Transport;
    type EnvClock: Clock;
    type Rng: RngCore + Send;

    /// Primary object store (`primary` role).
    fn primary_store(&self) -> &Self::PrimaryStore;

    /// Optional local log device (`None` on stateless `object` / `memory-object` nodes).
    fn log_device(&self) -> Option<&Self::Log>;

    /// Returns the local journal only when it is bound to this partition.
    fn log_device_for_partition(&self, _partition_id: &str) -> Option<&Self::Log> {
        None
    }

    /// Node-to-node peer transport.
    fn transport(&self) -> &Self::PeerTransport;

    /// Clock implementation.
    fn clock(&self) -> &Self::EnvClock;

    /// Incarnation established by this process for its local node ID, when available.
    fn local_node_epoch(&self, _node_id: &str) -> Option<NonZeroU64> {
        None
    }

    /// Runs a closure with a deterministic or seeded PRNG.
    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T;
}

/// An environment that can share its primary store with detached I/O tasks.
pub trait SharedPrimaryStore: Env<PrimaryStore: 'static> {
    /// Shares the store returned by [`Env::primary_store`] independently of
    /// the environment and its other resources, such as the local journal.
    fn shared_primary_store(&self) -> Arc<Self::PrimaryStore>;

    /// Shares the clock independently of the environment and its journal.
    fn shared_clock(&self) -> Arc<Self::EnvClock>;
}
