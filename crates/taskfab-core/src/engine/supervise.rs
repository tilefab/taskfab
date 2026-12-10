//! Supervision of the internal loops (ENGINE §13.2).
//!
//! Each loop runs in its own task. If it ends while the engine is not stopped (a panic, or
//! a return it should not make), the engine logs it, becomes `Degraded`, and restarts the
//! loop after a backoff; once it runs again, the engine is `Running` again.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use taskfab_api::EventPayload;

use super::{Inner, Phase};

/// A loop of the engine.
pub(crate) type LoopFn = fn(Arc<Inner>) -> Pin<Box<dyn Future<Output = ()> + Send>>;

/// The first and the longest wait before a loop restarts.
const RESTART_FIRST: Duration = Duration::from_millis(100);
const RESTART_MAX: Duration = Duration::from_secs(30);
/// A loop that ran this long without stopping restarts after the first wait again.
const HEALTHY_AFTER: Duration = Duration::from_secs(60);

impl Inner {
    /// Runs `body` under supervision until the engine stops.
    pub(crate) fn supervise(self: &Arc<Self>, name: &'static str, body: LoopFn) {
        let inner = self.clone();
        tokio::spawn(async move {
            let mut delay = RESTART_FIRST;
            loop {
                let started = tokio::time::Instant::now();
                let outcome = tokio::spawn(body(inner.clone())).await;
                if inner.lock().phase == Phase::Stopped {
                    return;
                }
                let reason = match outcome {
                    Ok(()) => format!("the {name} loop stopped"),
                    Err(e) if e.is_panic() => format!("the {name} loop panicked"),
                    Err(_) => format!("the {name} loop was cancelled"),
                };
                tracing::error!(target: "taskfab", "{reason}: it restarts after {delay:?}");
                inner.loop_down(name, Some(reason));
                if started.elapsed() >= HEALTHY_AFTER {
                    delay = RESTART_FIRST;
                }
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(RESTART_MAX);
                if inner.lock().phase == Phase::Stopped {
                    return;
                }
                inner.loop_down(name, None);
            }
        });
    }

    /// Records that a loop stopped (`Some(reason)`) or runs again (`None`), and publishes
    /// the engine state when it changes.
    fn loop_down(&self, name: &'static str, reason: Option<String>) {
        let mut st = self.lock();
        let before = st.engine_state();
        match reason {
            Some(reason) => {
                st.loops_down.insert(name, reason);
            }
            None => {
                st.loops_down.remove(name);
            }
        }
        let state = st.engine_state();
        if state != before {
            st.publish(self.now(), EventPayload::EngineState { state });
        }
    }

    /// Test hook: makes the named loop panic at its next turn.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn fail_loop(&self, name: &'static str) {
        self.lock().loop_faults.insert(name);
        self.wake_dispatcher.notify_one();
        self.wake_scheduler.notify_one();
    }

    /// Panics if a test asked the named loop to fail.
    #[cfg(any(test, feature = "testing"))]
    #[allow(clippy::panic, reason = "the test hook makes a loop fail on purpose")]
    pub(crate) fn check_fault(&self, name: &'static str) {
        if self.lock().loop_faults.remove(name) {
            panic!("the {name} loop fails, as a test asked");
        }
    }

    #[cfg(not(any(test, feature = "testing")))]
    pub(crate) fn check_fault(&self, _name: &'static str) {}
}
