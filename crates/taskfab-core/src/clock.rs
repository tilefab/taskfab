//! The clock every time that decides an outcome goes through.

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use jiff::{SignedDuration, Timestamp};

/// The source of time of an engine.
///
/// `now` is the wall clock (dates, fire times, every time recorded); `monotonic` measures
/// durations and detects jumps of the wall clock.
#[async_trait]
pub trait Clock: Send + Sync + std::fmt::Debug + 'static {
    /// The current wall-clock time.
    fn now(&self) -> Timestamp;

    /// A monotonic reading, from an arbitrary origin.
    fn monotonic(&self) -> Duration;

    /// Completes once `now() >= at`.
    async fn sleep_until(&self, at: Timestamp);
}

/// Adds a duration to a time, saturating at the end of the range of `Timestamp`.
pub(crate) fn add(t: Timestamp, d: Duration) -> Timestamp {
    let d = SignedDuration::try_from(d).unwrap_or(SignedDuration::MAX);
    t.checked_add(d).unwrap_or(Timestamp::MAX)
}

/// The time from `from` to `to`, zero when `to` is not after `from`.
pub(crate) fn until(from: Timestamp, to: Timestamp) -> Duration {
    Duration::try_from(to.duration_since(from)).unwrap_or(Duration::ZERO)
}

/// Sleeps for `d` on `clock`.
pub(crate) async fn sleep_for(clock: &Arc<dyn Clock>, d: Duration) {
    let at = add(clock.now(), d);
    clock.sleep_until(at).await;
}

/// The system clock: the system time for dates, `Instant` for durations.
#[derive(Debug)]
pub struct SystemClock {
    origin: Instant,
}

impl SystemClock {
    /// The system clock.
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}

impl Default for SystemClock {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Clock for SystemClock {
    fn now(&self) -> Timestamp {
        Timestamp::now()
    }

    fn monotonic(&self) -> Duration {
        self.origin.elapsed()
    }

    async fn sleep_until(&self, at: Timestamp) {
        // The wall clock may jump while sleeping: sleep in steps of at most a minute and
        // look again, so that a jump forward is seen within a minute.
        loop {
            let left = until(Timestamp::now(), at);
            if left.is_zero() {
                return;
            }
            tokio::time::sleep(left.min(Duration::from_secs(60))).await;
        }
    }
}

/// A clock that advances only when told, for deterministic tests.
#[cfg(any(test, feature = "testing"))]
#[derive(Debug, Clone)]
pub struct TestClock {
    inner: Arc<TestClockInner>,
}

#[cfg(any(test, feature = "testing"))]
#[derive(Debug)]
struct TestClockInner {
    // (wall, monotonic)
    time: tokio::sync::watch::Sender<(Timestamp, Duration)>,
}

#[cfg(any(test, feature = "testing"))]
impl TestClock {
    /// A test clock at `start`.
    pub fn new(start: Timestamp) -> Self {
        let (time, _) = tokio::sync::watch::channel((start, Duration::ZERO));
        Self {
            inner: Arc::new(TestClockInner { time }),
        }
    }

    /// A test clock at 2026-01-01T00:00:00Z.
    pub fn at_default() -> Self {
        Self::new(Timestamp::from_second(1_767_225_600).unwrap_or(Timestamp::UNIX_EPOCH))
    }

    /// Advances both the wall clock and the monotonic clock by `d`.
    pub fn advance(&self, d: Duration) {
        self.inner.time.send_modify(|(wall, mono)| {
            *wall = add(*wall, d);
            *mono += d;
        });
    }

    /// Moves the wall clock by `d` (forward or backward) without moving the monotonic
    /// clock: a jump of the system time, or a suspended machine.
    pub fn jump(&self, d: SignedDuration) {
        self.inner.time.send_modify(|(wall, _)| {
            *wall = wall.checked_add(d).unwrap_or(*wall);
        });
    }

    /// Sets the wall clock to `t`, advancing the monotonic clock by the same amount when
    /// `t` is later.
    pub fn set(&self, t: Timestamp) {
        self.inner.time.send_modify(|(wall, mono)| {
            *mono += until(*wall, t);
            *wall = t;
        });
    }
}

#[cfg(any(test, feature = "testing"))]
#[async_trait]
impl Clock for TestClock {
    fn now(&self) -> Timestamp {
        self.inner.time.borrow().0
    }

    fn monotonic(&self) -> Duration {
        self.inner.time.borrow().1
    }

    async fn sleep_until(&self, at: Timestamp) {
        let mut rx = self.inner.time.subscribe();
        loop {
            if rx.borrow_and_update().0 >= at {
                return;
            }
            if rx.changed().await.is_err() {
                // The sender lives as long as the clock: this cannot happen while a
                // caller holds it, but a sleeper must never spin.
                std::future::pending::<()>().await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_clock_wakes_sleepers_when_advanced() {
        let clock = TestClock::new(Timestamp::UNIX_EPOCH);
        let at = add(Timestamp::UNIX_EPOCH, Duration::from_secs(10));
        let sleeper = {
            let clock = clock.clone();
            tokio::spawn(async move { clock.sleep_until(at).await })
        };
        tokio::task::yield_now().await;
        clock.advance(Duration::from_secs(5));
        tokio::task::yield_now().await;
        assert!(!sleeper.is_finished());
        clock.advance(Duration::from_secs(5));
        sleeper.await.unwrap();
        assert_eq!(clock.monotonic(), Duration::from_secs(10));
    }

    #[test]
    fn jumps_move_the_wall_clock_only() {
        let clock = TestClock::new(Timestamp::UNIX_EPOCH);
        clock.jump(SignedDuration::from_secs(-30));
        assert_eq!(clock.now().as_second(), -30);
        assert_eq!(clock.monotonic(), Duration::ZERO);
    }
}
