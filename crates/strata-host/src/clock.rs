//! OS-backed [`Clock`] implementation.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use strata_substrate::{Clock, MonoTime, WallTime};

/// Production host clock backed by `std::time::Instant` and `SystemTime`.
#[derive(Debug)]
pub struct SystemClock {
    origin: Instant,
}

impl Default for SystemClock {
    fn default() -> Self {
        Self::new()
    }
}

impl SystemClock {
    /// Creates a new system clock anchored at the current monotonic instant.
    #[must_use]
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}

impl Clock for SystemClock {
    fn now(&self) -> MonoTime {
        let elapsed = self.origin.elapsed();
        MonoTime(u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX))
    }

    fn wall(&self) -> WallTime {
        let dur = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        WallTime(u64::try_from(dur.as_micros()).unwrap_or(u64::MAX))
    }

    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }

    async fn sleep_until(&self, deadline: MonoTime) {
        let deadline = self.origin + Duration::from_nanos(deadline.0);
        tokio::time::sleep_until(deadline.into()).await;
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use strata_substrate::testkit::run_clock_suite;

    use super::SystemClock;

    #[tokio::test]
    async fn system_clock_passes_conformance_suite() {
        let clock = SystemClock::new();
        run_clock_suite(&clock, Duration::from_millis(5))
            .await
            .expect("system clock must pass CK1-CK3");
    }
}
