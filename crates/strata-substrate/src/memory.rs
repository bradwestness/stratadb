//! In-memory substrate implementations for fast unit tests and benchmarks.

use std::collections::BTreeMap;
use std::future::{Future, ready};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::Notify;

use crate::traits::{Clock, LogDevice, ObjectStore, Transport};
use crate::types::{
    ByteRange, DurabilityClass, LogEntry, LogError, LogPoint, LogPosition, MonoTime, Object,
    ObjectMeta, ObjectPath, PutMode, Redundancy, ReplicaMeta, StoreError, Stored, TransportError,
    VersionToken, WallTime,
};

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

impl ObjectStore for MemoryObjectStore {
    fn redundancy(&self) -> Redundancy {
        self.redundancy
    }

    fn get(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> impl Future<Output = Result<Object, StoreError>> + Send {
        let res = (|| {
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
        })();
        ready(res)
    }

    fn head(
        &self,
        path: &ObjectPath,
    ) -> impl Future<Output = Result<ObjectMeta, StoreError>> + Send {
        let res = (|| {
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
        })();
        ready(res)
    }

    fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> impl Future<Output = Result<Stored, StoreError>> + Send {
        let res = (|| {
            let mut guard = self
                .entries
                .lock()
                .map_err(|e| StoreError::Unavailable(e.to_string()))?;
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
        })();
        ready(res)
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> impl Future<Output = Result<Vec<ObjectMeta>, StoreError>> + Send {
        let res = (|| {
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
        })();
        ready(res)
    }

    fn delete(&self, path: &ObjectPath) -> impl Future<Output = Result<(), StoreError>> + Send {
        let res = (|| {
            let mut guard = self
                .entries
                .lock()
                .map_err(|e| StoreError::Unavailable(e.to_string()))?;
            guard.remove(path);
            Ok(())
        })();
        ready(res)
    }
}

/// Checks prefix matching against either an exact path or a path prefix.
#[must_use]
pub fn matches_prefix(path: &str, prefix: &str) -> bool {
    path == prefix || path.starts_with(&format!("{prefix}/"))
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

impl LogDevice for MemoryLogDevice {
    fn durability(&self) -> DurabilityClass {
        DurabilityClass::Process
    }

    fn append(
        &self,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> impl Future<Output = Result<(), LogError>> + Send {
        let res = (|| {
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
        })();
        ready(res)
    }

    fn reset(&self, base: LogPoint) -> impl Future<Output = Result<(), LogError>> + Send {
        let res = (|| {
            let mut guard = self.state.lock().map_err(|e| LogError::Io(e.to_string()))?;
            guard.base = base;
            guard.last_position = base.position;
            guard.entries.clear();
            Ok(())
        })();
        ready(res)
    }

    fn read(
        &self,
        from: LogPosition,
        max: usize,
    ) -> impl Future<Output = Result<Vec<LogEntry>, LogError>> + Send {
        let res = (|| {
            let guard = self.state.lock().map_err(|e| LogError::Io(e.to_string()))?;
            Ok(guard
                .entries
                .range(from..)
                .take(max)
                .map(|(_, entry)| entry.clone())
                .collect())
        })();
        ready(res)
    }

    fn trim_before(
        &self,
        position: LogPosition,
    ) -> impl Future<Output = Result<(), LogError>> + Send {
        let res = (|| {
            let mut guard = self.state.lock().map_err(|e| LogError::Io(e.to_string()))?;
            guard.entries.retain(|pos, _| *pos >= position);
            Ok(())
        })();
        ready(res)
    }

    fn save_meta(&self, meta: &ReplicaMeta) -> impl Future<Output = Result<(), LogError>> + Send {
        let res = (|| {
            let mut guard = self.state.lock().map_err(|e| LogError::Io(e.to_string()))?;
            guard.meta = Some(meta.clone());
            Ok(())
        })();
        ready(res)
    }

    fn load_meta(&self) -> impl Future<Output = Result<Option<ReplicaMeta>, LogError>> + Send {
        let res = (|| {
            let guard = self.state.lock().map_err(|e| LogError::Io(e.to_string()))?;
            Ok(guard.meta.clone())
        })();
        ready(res)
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

    async fn sleep(&self, duration: Duration) {
        let delta_ns = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        let target = self.now().0.saturating_add(delta_ns);
        while self.now().0 < target {
            let notified = self.wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.now().0 >= target {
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
    use std::sync::Arc;

    use super::*;
    use crate::testkit::{
        ObjectStoreSuiteConfig, run_clock_suite, run_log_device_suite, run_object_store_suite,
    };

    #[tokio::test]
    async fn memory_object_store_passes_conformance_suite() {
        let store = Arc::new(MemoryObjectStore::default());
        run_object_store_suite(store, ObjectStoreSuiteConfig::fast())
            .await
            .expect("memory object store must pass OS1-OS11");
    }

    #[tokio::test]
    async fn memory_log_device_passes_conformance_suite() {
        let device = MemoryLogDevice::new();
        run_log_device_suite(&device)
            .await
            .expect("memory log device must pass LD1-LD4");
    }

    #[tokio::test]
    async fn manual_clock_passes_conformance_suite() {
        let clock = Arc::new(ManualClock::default());
        let driver = Arc::clone(&clock);
        let handle = tokio::spawn(async move {
            for _ in 0..10 {
                tokio::task::yield_now().await;
                driver.advance(Duration::from_millis(5));
            }
        });
        run_clock_suite(clock.as_ref(), Duration::from_millis(10))
            .await
            .expect("manual clock must pass CK1-CK3");
        handle.await.expect("clock driver task");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn manual_clock_sleep_does_not_lose_concurrent_wakeup() {
        for _ in 0..200 {
            let clock = Arc::new(ManualClock::default());
            let driver = Arc::clone(&clock);
            let sleeper = tokio::spawn({
                let clock = Arc::clone(&clock);
                async move {
                    clock.sleep(Duration::from_millis(5)).await;
                }
            });
            let waker = tokio::spawn(async move {
                driver.advance(Duration::from_millis(5));
            });
            tokio::time::timeout(Duration::from_secs(3), async {
                sleeper.await.expect("sleeper task");
                waker.await.expect("waker task");
            })
            .await
            .expect("ManualClock::sleep must not deadlock on concurrent advance()");
        }
    }
}
