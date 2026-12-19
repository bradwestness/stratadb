//! In-memory substrate implementations for fast unit tests and benchmarks.

use std::collections::BTreeMap;
use std::future::{Future, ready};
use std::num::NonZeroUsize;
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, TryLockError};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::Notify;

use crate::traits::{Clock, LogDevice, ObjectStore, Transport};
use crate::types::{
    ByteRange, DurabilityClass, Epoch, LogEntry, LogError, LogPoint, LogPosition,
    LogRecoveryCheckpoint, MonoTime, Object, ObjectMeta, ObjectPath, PutMode, Redundancy,
    ReplicaMeta, StoreError, Stored, TransportError, VersionToken, WallTime,
};
use crate::{ChildObjectPage, PutAdmission, UnguardedPut};

#[derive(Clone, Debug)]
struct StoredEntry {
    bytes: Bytes,
    token: VersionToken,
    server_time: WallTime,
}

/// Thread-safe, strongly consistent in-memory [`ObjectStore`].
#[derive(Debug)]
pub struct MemoryObjectStore {
    redundancy: Redundancy,
    entries: Mutex<BTreeMap<ObjectPath, StoredEntry>>,
    next_version: AtomicU64,
    clock_us: AtomicU64,
}

impl Default for MemoryObjectStore {
    fn default() -> Self {
        Self::new(Redundancy::MultiZone)
    }
}

impl MemoryObjectStore {
    /// Creates an empty in-memory object store with the declared redundancy.
    #[must_use]
    pub fn new(redundancy: Redundancy) -> Self {
        Self {
            redundancy,
            entries: Mutex::new(BTreeMap::new()),
            next_version: AtomicU64::new(1),
            clock_us: AtomicU64::new(1_700_000_000_000_000),
        }
    }

    fn next_token(&self) -> VersionToken {
        let v = self.next_version.fetch_add(1, Ordering::Relaxed);
        VersionToken::new(format!("mem-v{v:020}"))
    }

    fn tick_wall(&self) -> WallTime {
        WallTime(self.clock_us.fetch_add(1, Ordering::Relaxed))
    }
}

// Intentional `async fn` without `.await` so futures stay lazy until polled
// (preventing unpolled `biased; tokio::select!` branches from mutating state).
#[allow(clippy::unused_async_trait_impl)]
impl ObjectStore for MemoryObjectStore {
    fn redundancy(&self) -> Redundancy {
        self.redundancy
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        let entry = {
            let guard = self
                .entries
                .lock()
                .map_err(|e| StoreError::Unavailable(e.to_string()))?;
            guard
                .get(path)
                .cloned()
                .ok_or_else(|| StoreError::NotFound(path.clone()))?
        };
        let bytes = slice_bytes(&entry.bytes, range);
        Ok(Object {
            bytes,
            token: entry.token,
            server_time: Some(entry.server_time),
        })
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        let guard = self
            .entries
            .lock()
            .map_err(|e| StoreError::Unavailable(e.to_string()))?;
        let entry = guard
            .get(path)
            .ok_or_else(|| StoreError::NotFound(path.clone()))?;
        Ok(ObjectMeta {
            path: path.clone(),
            size: entry.bytes.len() as u64,
            token: entry.token.clone(),
            server_time: Some(entry.server_time),
        })
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        self.put_admitted(path, body, mode, UnguardedPut).await
    }

    async fn put_admitted<A: PutAdmission>(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
        admission: A,
    ) -> Result<Stored, A::Error> {
        let mut guard = self
            .entries
            .lock()
            .map_err(|e| StoreError::Unavailable(e.to_string()))?;
        admission
            .dispatch(|| {
                match mode {
                    PutMode::Create => {
                        if guard.contains_key(path) {
                            return Err(StoreError::AlreadyExists(path.clone()));
                        }
                    }
                    PutMode::Update(expected) => match guard.get(path) {
                        Some(cur) if cur.token == expected => {}
                        Some(_) | None => return Err(StoreError::Precondition(path.clone())),
                    },
                }
                let token = self.next_token();
                let server_time = self.tick_wall();
                guard.insert(
                    path.clone(),
                    StoredEntry {
                        bytes: body,
                        token: token.clone(),
                        server_time,
                    },
                );
                Ok(Stored {
                    token,
                    server_time: Some(server_time),
                })
            })?
            .map_err(Into::into)
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        let guard = self
            .entries
            .lock()
            .map_err(|e| StoreError::Unavailable(e.to_string()))?;
        let prefix_str = prefix.map(ObjectPath::as_str);
        let mut out = Vec::new();
        for (path, entry) in guard.iter() {
            if let Some(p) = prefix_str
                && !matches_prefix(path.as_str(), p)
            {
                continue;
            }
            if let Some(after) = start_after
                && path <= after
            {
                continue;
            }
            out.push(ObjectMeta {
                path: path.clone(),
                size: entry.bytes.len() as u64,
                token: entry.token.clone(),
                server_time: Some(entry.server_time),
            });
        }
        Ok(out)
    }

    async fn list_child_objects_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        let after = ChildObjectPage::path_cursor(prefix, continuation)?;
        // '-' is the lowest byte allowed at the start of a validated path segment.
        let first = prefix
            .child("-")
            .map_err(|err| StoreError::Invalid(err.to_string()))?;
        let start = after.as_ref().map_or(Included(&first), Excluded);
        let guard = self
            .entries
            .lock()
            .map_err(|err| StoreError::Unavailable(err.to_string()))?;
        let children = guard
            .range::<ObjectPath, _>((start, Unbounded))
            .take_while(|(path, _)| matches_prefix(path.as_str(), prefix.as_str()))
            .filter(|(path, _)| path.is_direct_child_of(prefix))
            .map(|(path, _)| path.clone());
        Ok(ChildObjectPage::from_ordered(children, limit))
    }

    async fn list_child_prefixes(
        &self,
        prefix: &ObjectPath,
    ) -> Result<Vec<ObjectPath>, StoreError> {
        let guard = self
            .entries
            .lock()
            .map_err(|e| StoreError::Unavailable(e.to_string()))?;
        let parent = format!("{prefix}/");
        let parse_error = |e: crate::types::PathError| StoreError::Invalid(e.to_string());
        let mut cursor = Included(prefix.child("-").map_err(parse_error)?);
        let mut children = Vec::new();
        while let Some((path, _)) = guard.range((cursor, Unbounded)).next() {
            let Some(relative) = path.as_str().strip_prefix(&parent) else {
                break;
            };
            let Some((child, _)) = relative.split_once('/') else {
                cursor = Excluded(path.clone());
                continue;
            };
            children.push(prefix.child(child).map_err(parse_error)?);
            // ASCII '0' immediately follows '/', so this skips the entire subtree.
            cursor = Included(prefix.child(&format!("{child}0")).map_err(parse_error)?);
        }
        Ok(children)
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        let mut guard = self
            .entries
            .lock()
            .map_err(|e| StoreError::Unavailable(e.to_string()))?;
        guard.remove(path);
        Ok(())
    }
}

/// Checks whether `path` is a strict child under `prefix/` (`OS6`).
///
/// Matches cloud `object_store` listing semantics (S3, Azure Blob, GCS), which
/// append `/` to non-empty prefixes and exclude an object stored at `prefix` itself.
#[must_use]
pub fn matches_prefix(path: &str, prefix: &str) -> bool {
    path.strip_prefix(prefix)
        .is_some_and(|rest| rest.starts_with('/'))
}

/// Clips a byte range safely to the payload length (`OS5`).
#[must_use]
pub fn slice_bytes(bytes: &Bytes, range: Option<ByteRange>) -> Bytes {
    let Some(range) = range else {
        return bytes.clone();
    };
    let len = bytes.len();
    let start = usize::try_from(range.start).unwrap_or(len).min(len);
    let end = usize::try_from(range.end).unwrap_or(len).min(len);
    if start >= end {
        Bytes::new()
    } else {
        bytes.slice(start..end)
    }
}

#[derive(Default)]
struct LogState {
    base: LogPoint,
    last_position: LogPosition,
    entries: BTreeMap<LogPosition, LogEntry>,
    meta: Option<ReplicaMeta>,
    checkpoint: Option<LogRecoveryCheckpoint>,
}

/// In-memory [`LogDevice`] for unit tests.
#[derive(Default)]
pub struct MemoryLogDevice {
    state: Mutex<LogState>,
}

impl MemoryLogDevice {
    /// Creates an empty in-memory log device.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

// Intentional `async fn` without `.await` so futures stay lazy until polled
// (preventing unpolled `biased; tokio::select!` branches from mutating state).
#[allow(clippy::unused_async_trait_impl)]
impl LogDevice for MemoryLogDevice {
    fn durability(&self) -> DurabilityClass {
        DurabilityClass::Process
    }

    async fn append(
        &self,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        let mut guard = self.state.lock().map_err(|e| LogError::Io(e.to_string()))?;
        let effective_last = match truncate_after {
            Some(after) => guard.last_position.min(after).max(guard.base.position),
            None => guard.last_position.max(guard.base.position),
        };
        let start = effective_last.0 + 1;
        for (expected, entry) in (start..).zip(entries.iter()) {
            if entry.position.0 != expected {
                return Err(LogError::OutOfOrder {
                    expected,
                    actual: entry.position.0,
                });
            }
        }
        if let Some(after) = truncate_after {
            guard.entries.retain(|pos, _| *pos <= after);
            guard.last_position = effective_last;
        }
        for entry in entries {
            guard.entries.insert(entry.position, entry.clone());
            guard.last_position = entry.position;
        }
        Ok(())
    }

    async fn reset(&self, base: LogPoint) -> Result<(), LogError> {
        let mut guard = self.state.lock().map_err(|e| LogError::Io(e.to_string()))?;
        guard.base = base;
        guard.last_position = base.position;
        guard.entries.clear();
        guard.checkpoint = None;
        Ok(())
    }

    async fn read(&self, from: LogPosition, max: usize) -> Result<Vec<LogEntry>, LogError> {
        let guard = self.state.lock().map_err(|e| LogError::Io(e.to_string()))?;
        Ok(guard
            .entries
            .range(from..)
            .take(max)
            .map(|(_, entry)| entry.clone())
            .collect())
    }

    async fn trim_before(&self, position: LogPosition) -> Result<(), LogError> {
        let mut guard = self.state.lock().map_err(|e| LogError::Io(e.to_string()))?;
        guard.entries.retain(|pos, _| *pos >= position);
        Ok(())
    }

    async fn save_meta(&self, meta: &ReplicaMeta) -> Result<(), LogError> {
        let mut guard = self.state.lock().map_err(|e| LogError::Io(e.to_string()))?;
        if let Some(merged) = ReplicaMeta::merge_monotonic(guard.meta.as_ref(), meta) {
            guard.meta = Some(merged);
        }
        Ok(())
    }

    async fn load_meta(&self) -> Result<Option<ReplicaMeta>, LogError> {
        let guard = self.state.lock().map_err(|e| LogError::Io(e.to_string()))?;
        Ok(guard.meta.clone())
    }

    fn with_promised_epoch(
        &self,
        epoch: Epoch,
        install: impl FnOnce() -> bool,
    ) -> Result<Option<bool>, LogError> {
        let guard = match self.state.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(error) => return Err(LogError::Io(error.to_string())),
        };
        Ok(Some(
            guard
                .meta
                .as_ref()
                .is_some_and(|meta| meta.promised_epoch == epoch)
                && install(),
        ))
    }

    async fn save_recovery_checkpoint(
        &self,
        checkpoint: LogRecoveryCheckpoint,
    ) -> Result<(), LogError> {
        let mut guard = self.state.lock().map_err(|e| LogError::Io(e.to_string()))?;
        guard.checkpoint = Some(checkpoint);
        Ok(())
    }

    async fn load_recovery_checkpoint(&self) -> Result<Option<LogRecoveryCheckpoint>, LogError> {
        let guard = self.state.lock().map_err(|e| LogError::Io(e.to_string()))?;
        Ok(guard.checkpoint)
    }
}

/// Deterministic manually-driven [`Clock`] for tests and simulation.
#[derive(Debug)]
pub struct ManualClock {
    mono_ns: AtomicU64,
    wall_us: AtomicU64,
    wake: Notify,
}

impl Default for ManualClock {
    fn default() -> Self {
        Self::new(0, 1_700_000_000_000_000)
    }
}

impl ManualClock {
    /// Creates a manual clock initialized at `(mono_ns, wall_us)`.
    #[must_use]
    pub fn new(mono_ns: u64, wall_us: u64) -> Self {
        Self {
            mono_ns: AtomicU64::new(mono_ns),
            wall_us: AtomicU64::new(wall_us),
            wake: Notify::new(),
        }
    }

    /// Advances monotonic and wall clocks by `duration` and wakes sleepers.
    pub fn advance(&self, duration: Duration) {
        let ns = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        let us = u64::try_from(duration.as_micros()).unwrap_or(u64::MAX);
        self.mono_ns.fetch_add(ns, Ordering::SeqCst);
        self.wall_us.fetch_add(us, Ordering::SeqCst);
        self.wake.notify_waiters();
    }

    /// Steps only the wall clock (to simulate NTP jumps without moving monotonic time).
    pub fn set_wall(&self, wall_us: u64) {
        self.wall_us.store(wall_us, Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now(&self) -> MonoTime {
        MonoTime(self.mono_ns.load(Ordering::SeqCst))
    }

    fn wall(&self) -> WallTime {
        WallTime(self.wall_us.load(Ordering::SeqCst))
    }

    async fn sleep_until(&self, deadline: MonoTime) {
        loop {
            let notified = self.wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.now() >= deadline {
                break;
            }
            notified.await;
        }
    }
}

/// Stub transport that reports all peers unreachable (for single-node unit tests).
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopTransport;

impl Transport for NoopTransport {
    fn call(
        &self,
        peer_id: &str,
        _method: &str,
        _payload: Bytes,
    ) -> impl Future<Output = Result<Bytes, TransportError>> + Send {
        ready(Err(TransportError::Unreachable(peer_id.to_owned())))
    }
}

#[cfg(test)]
mod tests {
    use super::matches_prefix;

    #[test]
    fn matches_prefix_requires_strict_directory_child() {
        assert!(matches_prefix("a/b", "a"));
        assert!(matches_prefix("a/b/c", "a"));
        assert!(!matches_prefix("a", "a"));
        assert!(!matches_prefix("ab/c", "a"));
    }
}
