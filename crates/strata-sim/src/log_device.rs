//! Deterministic, fault-injecting [`LogDevice`] modeling volatile buffers, torn
//! unsynced tails on crash, slow `fdatasync` stalls, I/O errors, corruption, and disk wipes.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use rand::SeedableRng;
use rand::rngs::SmallRng;
use serde::{Deserialize, Serialize};
use strata_substrate::{
    Clock, DurabilityClass, LogDevice, LogEntry, LogError, LogPoint, LogPosition,
    LogRecoveryCheckpoint, ReplicaMeta,
};
use tokio::sync::{Mutex as AsyncMutex, Notify};

use crate::clock::SimClock;
use crate::object_store::next_unit_f64;

/// Fault-injection parameters for [`SimLogDevice`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct LogFaults {
    /// Virtual `fdatasync` stall duration injected on durable write calls (`append`, `reset`, `save_meta`).
    #[serde(default)]
    pub sync_delay_ms: u64,
    /// Probability (`0.0..=1.0`) that a durable write fails with `LogError::Io` before committing.
    #[serde(default)]
    pub io_error_prob: f64,
    /// When true, marks the durable log as corrupted (`LogError::Corrupt` until wiped/reset).
    #[serde(default)]
    pub corrupt: bool,
}

/// Statistics tracked by a [`SimLogDevice`] for assertions and trace inspection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SimLogStats {
    /// Total process crashes injected on this device.
    pub crashes: u64,
    /// Total disk wipes injected on this device.
    pub wipes: u64,
    /// Total in-flight unsynced appends discarded as torn tails during crashes.
    pub torn_tails_discarded: u64,
    /// Total `fdatasync` operations completed durably.
    pub fsyncs_completed: u64,
}

#[derive(Default)]
struct DurableLog {
    base: LogPoint,
    last_position: LogPosition,
    entries: BTreeMap<LogPosition, LogEntry>,
    meta: Option<ReplicaMeta>,
    checkpoint: Option<LogRecoveryCheckpoint>,
}

struct SimLogInner {
    durable: DurableLog,
    online: bool,
    volatile_inflight: usize,
    crash_epoch: u64,
    faults: LogFaults,
    rng: SmallRng,
    stats: SimLogStats,
}

struct InflightGuard<'a> {
    device: &'a SimLogDevice,
    start_epoch: u64,
    active: bool,
}

impl InflightGuard<'_> {
    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        if let Ok(mut guard) = self.device.inner.lock()
            && guard.crash_epoch == self.start_epoch
        {
            guard.volatile_inflight = guard.volatile_inflight.saturating_sub(1);
        }
    }
}

/// Deterministic [`LogDevice`] supporting slow disks, crashes with torn unsynced tails, and wipes.
pub struct SimLogDevice {
    durability: DurabilityClass,
    clock: SimClock,
    write_gate: AsyncMutex<()>,
    inner: Mutex<SimLogInner>,
    crash_notify: Arc<Notify>,
}

impl SimLogDevice {
    /// Creates a new simulated log device seeded from `seed`.
    #[must_use]
    pub fn new(seed: u64, durability: DurabilityClass, clock: SimClock) -> Self {
        Self {
            durability,
            clock,
            write_gate: AsyncMutex::new(()),
            inner: Mutex::new(SimLogInner {
                durable: DurableLog::default(),
                online: true,
                volatile_inflight: 0,
                crash_epoch: 0,
                faults: LogFaults::default(),
                rng: SmallRng::seed_from_u64(seed),
                stats: SimLogStats::default(),
            }),
            crash_notify: Arc::new(Notify::new()),
        }
    }

    /// Updates fault-injection parameters on this log device.
    pub fn set_faults(&self, faults: LogFaults) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.faults = faults;
        }
    }

    /// Returns the currently active [`LogFaults`].
    #[must_use]
    pub fn faults(&self) -> LogFaults {
        self.inner
            .lock()
            .map_or_else(|_| LogFaults::default(), |g| g.faults)
    }

    /// Returns durability and fault statistics recorded by this device.
    #[must_use]
    pub fn stats(&self) -> SimLogStats {
        self.inner
            .lock()
            .map_or_else(|_| SimLogStats::default(), |g| g.stats)
    }

    /// Marks this log device online or offline (e.g., while its node is crashed).
    pub fn set_online(&self, online: bool) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.online = online;
        }
        if !online {
            self.crash_notify.notify_waiters();
        }
    }

    /// Simulates an abrupt process crash: discards any unsynced in-flight writes (torn tail).
    /// `DurabilityClass::Node` and `Volume` preserve previously `fdatasync`ed entries and
    /// `ReplicaMeta`, while `DurabilityClass::Process` loses all volatile state (`LD5`).
    pub fn crash(&self) {
        self.apply_crash(false, false);
    }

    /// Simulates total local disk loss (ephemeral NVMe host replacement): wipes both
    /// unsynced volatile state and all durable entries and metadata.
    pub fn wipe_disk(&self) {
        self.apply_crash(true, false);
    }

    /// Atomically takes this log device offline and simulates a crash (or disk wipe) under one
    /// lock so in-flight writers cannot drop their `InflightGuard` before torn tails are counted.
    pub fn crash_offline(&self, wipe_disk: bool) {
        self.apply_crash(wipe_disk, true);
    }

    fn apply_crash(&self, wipe_disk: bool, take_offline: bool) {
        if let Ok(mut guard) = self.inner.lock() {
            if take_offline {
                guard.online = false;
            }
            guard.crash_epoch = guard.crash_epoch.saturating_add(1);
            if wipe_disk {
                guard.stats.wipes = guard.stats.wipes.saturating_add(1);
            } else {
                guard.stats.crashes = guard.stats.crashes.saturating_add(1);
            }
            if guard.volatile_inflight > 0 {
                guard.stats.torn_tails_discarded = guard
                    .stats
                    .torn_tails_discarded
                    .saturating_add(guard.volatile_inflight as u64);
                guard.volatile_inflight = 0;
            }
            if wipe_disk || self.durability == DurabilityClass::Process {
                guard.durable = DurableLog::default();
                guard.faults.corrupt = false;
            }
        }
        self.crash_notify.notify_waiters();
    }

    fn capture_entry_epoch(&self, allow_corrupt: bool) -> Result<u64, LogError> {
        let guard = self
            .inner
            .lock()
            .map_err(|e| LogError::Io(format!("sim log lock poisoned: {e}")))?;
        if !guard.online {
            return Err(LogError::Io("simulated log device is offline".to_owned()));
        }
        if !allow_corrupt && guard.faults.corrupt {
            return Err(LogError::Corrupt(
                "simulated durable log corruption".to_owned(),
            ));
        }
        Ok(guard.crash_epoch)
    }

    fn begin_durable_write<F>(
        &self,
        entry_epoch: u64,
        allow_corrupt: bool,
        pre_check: F,
    ) -> Result<(InflightGuard<'_>, Duration), LogError>
    where
        F: FnOnce(&DurableLog) -> Result<(), LogError>,
    {
        let mut guard = self
            .inner
            .lock()
            .map_err(|e| LogError::Io(format!("sim log lock poisoned: {e}")))?;
        if guard.crash_epoch != entry_epoch {
            return Err(LogError::Io(
                "simulated process crash before write acquired device lock".to_owned(),
            ));
        }
        if !guard.online {
            return Err(LogError::Io("simulated log device is offline".to_owned()));
        }
        if !allow_corrupt && guard.faults.corrupt {
            return Err(LogError::Corrupt(
                "simulated durable log corruption".to_owned(),
            ));
        }
        pre_check(&guard.durable)?;
        if guard.faults.io_error_prob > 0.0
            && next_unit_f64(&mut guard.rng) < guard.faults.io_error_prob
        {
            return Err(LogError::Io("simulated disk I/O error".to_owned()));
        }
        guard.volatile_inflight = guard.volatile_inflight.saturating_add(1);
        let inflight = InflightGuard {
            device: self,
            start_epoch: entry_epoch,
            active: true,
        };
        Ok((inflight, Duration::from_millis(guard.faults.sync_delay_ms)))
    }

    async fn wait_sync_or_crash(&self, start_epoch: u64, delay: Duration) -> Result<(), LogError> {
        if delay.is_zero() && !self.clock.is_paused() {
            return Ok(());
        }
        let sleep_fut = self.clock.sleep(delay);
        tokio::pin!(sleep_fut);
        loop {
            let notified = self.crash_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            self.ensure_alive_in_epoch(start_epoch)?;
            tokio::select! {
                biased;
                () = &mut notified => {
                    self.ensure_alive_in_epoch(start_epoch)?;
                }
                () = &mut sleep_fut => {
                    self.ensure_alive_in_epoch(start_epoch)?;
                    return Ok(());
                }
            }
        }
    }

    fn ensure_alive_in_epoch(&self, start_epoch: u64) -> Result<(), LogError> {
        let guard = self
            .inner
            .lock()
            .map_err(|e| LogError::Io(format!("sim log lock poisoned: {e}")))?;
        if guard.crash_epoch != start_epoch {
            return Err(LogError::Io(
                "simulated process crash during fdatasync (torn tail discarded)".to_owned(),
            ));
        }
        if !guard.online {
            return Err(LogError::Io("simulated log device is offline".to_owned()));
        }
        Ok(())
    }

    fn lock_in_epoch(&self, start_epoch: u64) -> Result<MutexGuard<'_, SimLogInner>, LogError> {
        let guard = self
            .inner
            .lock()
            .map_err(|e| LogError::Io(format!("sim log lock poisoned: {e}")))?;
        if guard.crash_epoch != start_epoch {
            return Err(LogError::Io(
                "simulated process crash during log operation".to_owned(),
            ));
        }
        if !guard.online {
            return Err(LogError::Io("simulated log device is offline".to_owned()));
        }
        if guard.faults.corrupt {
            return Err(LogError::Corrupt(
                "simulated durable log corruption".to_owned(),
            ));
        }
        Ok(guard)
    }

    fn finish_durable_write<F>(
        &self,
        mut inflight: InflightGuard<'_>,
        allow_corrupt: bool,
        clear_corrupt: bool,
        apply: F,
    ) -> Result<(), LogError>
    where
        F: FnOnce(&mut DurableLog) -> Result<(), LogError>,
    {
        let mut guard = self
            .inner
            .lock()
            .map_err(|e| LogError::Io(format!("sim log lock poisoned: {e}")))?;
        inflight.disarm();
        if guard.crash_epoch != inflight.start_epoch {
            return Err(LogError::Io(
                "simulated process crash before commit".to_owned(),
            ));
        }
        guard.volatile_inflight = guard.volatile_inflight.saturating_sub(1);
        if !guard.online {
            return Err(LogError::Io("simulated log device is offline".to_owned()));
        }
        if !allow_corrupt && guard.faults.corrupt {
            return Err(LogError::Corrupt(
                "simulated durable log corruption".to_owned(),
            ));
        }
        apply(&mut guard.durable)?;
        if clear_corrupt {
            guard.faults.corrupt = false;
        }
        guard.stats.fsyncs_completed = guard.stats.fsyncs_completed.saturating_add(1);
        Ok(())
    }
}

fn validate_append(
    durable: &DurableLog,
    truncate_after: Option<LogPosition>,
    entries: &[LogEntry],
) -> Result<LogPosition, LogError> {
    let effective_last = match truncate_after {
        Some(after) => durable.last_position.min(after).max(durable.base.position),
        None => durable.last_position.max(durable.base.position),
    };
    let mut expected = effective_last
        .0
        .checked_add(1)
        .ok_or_else(|| LogError::Io("log position overflow".to_owned()))?;
    for entry in entries {
        if entry.position.0 != expected {
            return Err(LogError::OutOfOrder {
                expected,
                actual: entry.position.0,
            });
        }
        expected = expected
            .checked_add(1)
            .ok_or_else(|| LogError::Io("log position overflow".to_owned()))?;
    }
    Ok(effective_last)
}

#[allow(clippy::unused_async_trait_impl)]
impl LogDevice for SimLogDevice {
    fn durability(&self) -> DurabilityClass {
        self.durability
    }

    async fn append(
        &self,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        let entry_epoch = self.capture_entry_epoch(false)?;
        let _write_lock = self.write_gate.lock().await;
        let (inflight, delay) = self.begin_durable_write(entry_epoch, false, |durable| {
            validate_append(durable, truncate_after, entries).map(|_| ())
        })?;
        self.wait_sync_or_crash(inflight.start_epoch, delay).await?;
        self.finish_durable_write(inflight, false, false, |durable| {
            let effective_last = validate_append(durable, truncate_after, entries)?;
            if let Some(after) = truncate_after {
                durable.entries.retain(|pos, _| *pos <= after);
                durable.last_position = effective_last;
            }
            for entry in entries {
                durable.entries.insert(entry.position, entry.clone());
                durable.last_position = entry.position;
            }
            Ok(())
        })
    }

    async fn reset(&self, base: LogPoint) -> Result<(), LogError> {
        let entry_epoch = self.capture_entry_epoch(true)?;
        let _write_lock = self.write_gate.lock().await;
        let (inflight, delay) = self.begin_durable_write(entry_epoch, true, |_| Ok(()))?;
        self.wait_sync_or_crash(inflight.start_epoch, delay).await?;
        self.finish_durable_write(inflight, true, true, |durable| {
            durable.base = base;
            durable.last_position = base.position;
            durable.entries.clear();
            durable.checkpoint = None;
            Ok(())
        })
    }

    async fn read(&self, from: LogPosition, max: usize) -> Result<Vec<LogEntry>, LogError> {
        let start_epoch = self.capture_entry_epoch(false)?;
        self.wait_sync_or_crash(start_epoch, Duration::ZERO).await?;
        let guard = self.lock_in_epoch(start_epoch)?;
        Ok(guard
            .durable
            .entries
            .range(from..)
            .take(max)
            .map(|(_, entry)| entry.clone())
            .collect())
    }

    async fn trim_before(&self, position: LogPosition) -> Result<(), LogError> {
        let start_epoch = self.capture_entry_epoch(false)?;
        let _write_lock = self.write_gate.lock().await;
        self.wait_sync_or_crash(start_epoch, Duration::ZERO).await?;
        let mut guard = self.lock_in_epoch(start_epoch)?;
        guard.durable.entries.retain(|pos, _| *pos >= position);
        Ok(())
    }

    async fn save_meta(&self, meta: &ReplicaMeta) -> Result<(), LogError> {
        let entry_epoch = self.capture_entry_epoch(false)?;
        let _write_lock = self.write_gate.lock().await;
        let (inflight, delay) = self.begin_durable_write(entry_epoch, false, |_| Ok(()))?;
        self.wait_sync_or_crash(inflight.start_epoch, delay).await?;
        self.finish_durable_write(inflight, false, false, |durable| {
            if let Some(merged) = ReplicaMeta::merge_monotonic(durable.meta.as_ref(), meta) {
                durable.meta = Some(merged);
            }
            Ok(())
        })
    }

    async fn load_meta(&self) -> Result<Option<ReplicaMeta>, LogError> {
        let start_epoch = self.capture_entry_epoch(false)?;
        self.wait_sync_or_crash(start_epoch, Duration::ZERO).await?;
        let guard = self.lock_in_epoch(start_epoch)?;
        Ok(guard.durable.meta.clone())
    }

    async fn save_recovery_checkpoint(
        &self,
        checkpoint: LogRecoveryCheckpoint,
    ) -> Result<(), LogError> {
        let entry_epoch = self.capture_entry_epoch(false)?;
        let _write_lock = self.write_gate.lock().await;
        let (inflight, delay) = self.begin_durable_write(entry_epoch, false, |_| Ok(()))?;
        self.wait_sync_or_crash(inflight.start_epoch, delay).await?;
        self.finish_durable_write(inflight, false, false, |durable| {
            durable.checkpoint = Some(checkpoint);
            Ok(())
        })
    }

    async fn load_recovery_checkpoint(&self) -> Result<Option<LogRecoveryCheckpoint>, LogError> {
        let start_epoch = self.capture_entry_epoch(false)?;
        self.wait_sync_or_crash(start_epoch, Duration::ZERO).await?;
        Ok(self.lock_in_epoch(start_epoch)?.durable.checkpoint)
    }
}
