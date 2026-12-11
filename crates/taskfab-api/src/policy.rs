//! The execution policy of a task.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::run::Priority;

/// What happens to a run whose attempt was interrupted by a shutdown or a crash.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnInterrupted {
    /// Back to `Queued`; an attempt interrupted by a shutdown is not consumed, up to
    /// `max_shutdown_requeues`.
    #[default]
    Requeue,
    /// The run ends `Interrupted`.
    Fail,
}

/// The delay between two attempts.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Backoff {
    /// The same delay every time.
    Fixed {
        /// The delay.
        #[serde(with = "crate::serde_util::duration")]
        delay: Duration,
    },
    /// `initial × factor^(n−1)` after the n-th consumed attempt, capped at `max_delay`.
    Exponential {
        /// The first delay.
        #[serde(with = "crate::serde_util::duration")]
        initial: Duration,
        /// The growth factor, from 1.0 to 10.0.
        factor: f64,
        /// The cap.
        #[serde(with = "crate::serde_util::duration")]
        max_delay: Duration,
    },
}

/// How many attempts a run may consume, and the delay between them.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RetryPolicy {
    /// The most consumed attempts, from 1 (no retry) to 100.
    pub max_attempts: u32,
    /// The delay between attempts.
    pub backoff: Backoff,
    /// ±20 % on every delay.
    pub jitter: bool,
}

/// The bounds of a policy, checked by [`ExecutionPolicy::validate`].
pub mod bounds {
    use std::time::Duration;

    /// The most attempts a retry policy allows.
    pub const MAX_ATTEMPTS: u32 = 100;
    /// The most attempts a shutdown may interrupt without consuming them.
    pub const MAX_SHUTDOWN_REQUEUES: u32 = 100;
    /// The shortest initial or fixed delay.
    pub const MIN_DELAY: Duration = Duration::from_millis(100);
    /// The longest initial, fixed or maximum delay.
    pub const MAX_DELAY: Duration = Duration::from_secs(24 * 3600);
    /// The smallest exponential factor.
    pub const MIN_FACTOR: f64 = 1.0;
    /// The largest exponential factor.
    pub const MAX_FACTOR: f64 = 10.0;
    /// The default cap of an exponential backoff.
    pub const DEFAULT_MAX_DELAY: Duration = Duration::from_secs(300);
    /// The default exponential factor.
    pub const DEFAULT_FACTOR: f64 = 2.0;
    /// The share of a delay that jitter may add or remove.
    pub const JITTER: f64 = 0.2;
}

impl RetryPolicy {
    /// One attempt, no retry: the default.
    pub fn none() -> Self {
        Self::fixed(1, bounds::MIN_DELAY)
    }

    /// `attempts` attempts with the same delay between them.
    pub fn fixed(attempts: u32, delay: Duration) -> Self {
        Self {
            max_attempts: attempts,
            backoff: Backoff::Fixed { delay },
            jitter: true,
        }
    }

    /// `attempts` attempts, the delay doubling from `initial`, capped at 5 minutes.
    pub fn exponential(attempts: u32, initial: Duration) -> Self {
        Self {
            max_attempts: attempts,
            backoff: Backoff::Exponential {
                initial,
                factor: bounds::DEFAULT_FACTOR,
                max_delay: bounds::DEFAULT_MAX_DELAY,
            },
            jitter: true,
        }
    }

    /// Sets the factor of an exponential backoff; no effect on a fixed one.
    pub fn factor(mut self, f: f64) -> Self {
        if let Backoff::Exponential { factor, .. } = &mut self.backoff {
            *factor = f;
        }
        self
    }

    /// Sets the cap of an exponential backoff; no effect on a fixed one.
    pub fn max_delay(mut self, d: Duration) -> Self {
        if let Backoff::Exponential { max_delay, .. } = &mut self.backoff {
            *max_delay = d;
        }
        self
    }

    /// Turns the ±20 % jitter on or off.
    pub fn jitter(mut self, on: bool) -> Self {
        self.jitter = on;
        self
    }

    /// The delay after the `consumed`-th consumed attempt (from 1), before jitter.
    pub fn delay_after(&self, consumed: u32) -> Duration {
        match self.backoff {
            Backoff::Fixed { delay } => delay,
            Backoff::Exponential {
                initial,
                factor,
                max_delay,
            } => {
                let exponent = i32::try_from(consumed.saturating_sub(1)).unwrap_or(i32::MAX);
                let secs = initial.as_secs_f64() * factor.powi(exponent);
                if !secs.is_finite() || secs >= max_delay.as_secs_f64() {
                    max_delay
                } else {
                    Duration::from_secs_f64(secs)
                }
            }
        }
    }

    /// Applies the jitter to `delay`, given `unit`, a random number in `[0, 1)`.
    pub fn apply_jitter(&self, delay: Duration, unit: f64) -> Duration {
        if !self.jitter {
            return delay;
        }
        let scale = 1.0 + bounds::JITTER * (2.0 * unit.clamp(0.0, 1.0) - 1.0);
        Duration::from_secs_f64(delay.as_secs_f64() * scale)
    }

    fn validate(&self) -> Result<(), String> {
        if !(1..=bounds::MAX_ATTEMPTS).contains(&self.max_attempts) {
            return Err(format!(
                "retries: {} attempts is outside 1 to {}",
                self.max_attempts,
                bounds::MAX_ATTEMPTS
            ));
        }
        let check_delay = |name: &str, d: Duration| {
            if d < bounds::MIN_DELAY || d > bounds::MAX_DELAY {
                Err(format!("retries: {name} {d:?} is outside 100 ms to 24 h"))
            } else {
                Ok(())
            }
        };
        match self.backoff {
            Backoff::Fixed { delay } => check_delay("delay", delay),
            Backoff::Exponential {
                initial,
                factor,
                max_delay,
            } => {
                check_delay("initial delay", initial)?;
                if max_delay > bounds::MAX_DELAY {
                    return Err(format!("retries: max_delay {max_delay:?} is over 24 h"));
                }
                if !(bounds::MIN_FACTOR..=bounds::MAX_FACTOR).contains(&factor) {
                    return Err(format!("retries: factor {factor} is outside 1.0 to 10.0"));
                }
                Ok(())
            }
        }
    }
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self::none()
    }
}

/// The execution policy of a task.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ExecutionPolicy {
    /// The longest an attempt may run.
    #[serde(
        default,
        with = "crate::serde_util::opt_duration",
        skip_serializing_if = "Option::is_none"
    )]
    pub timeout: Option<Duration>,
    /// The retry policy.
    pub retries: RetryPolicy,
    /// How many runs of the task may run at once; absent: unlimited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent: Option<u32>,
    /// A template over parameters (`"db:{database}"`): runs with the same key never run at
    /// once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency_key: Option<String>,
    /// The priority of the task's runs.
    pub priority: Priority,
    /// The time between the cooperative cancellation and the forced one.
    #[serde(with = "crate::serde_util::duration")]
    pub cancel_grace: Duration,
    /// What happens to a run interrupted by a shutdown or a crash.
    pub on_interrupted: OnInterrupted,
    /// How many attempts of one run a shutdown may interrupt without consuming them.
    pub max_shutdown_requeues: u32,
    /// How long a run that has not started may wait once eligible.
    #[serde(
        default,
        with = "crate::serde_util::opt_duration",
        skip_serializing_if = "Option::is_none"
    )]
    pub queue_timeout: Option<Duration>,
}

impl Default for ExecutionPolicy {
    fn default() -> Self {
        Self {
            timeout: None,
            retries: RetryPolicy::none(),
            max_concurrent: None,
            concurrency_key: None,
            priority: Priority::Normal,
            cancel_grace: Duration::from_secs(10),
            on_interrupted: OnInterrupted::Requeue,
            max_shutdown_requeues: 10,
            queue_timeout: None,
        }
    }
}

impl ExecutionPolicy {
    /// Sets the timeout of an attempt.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Sets the retry policy.
    pub fn retries(mut self, retries: RetryPolicy) -> Self {
        self.retries = retries;
        self
    }

    /// Sets how many runs of the task may run at once.
    pub fn max_concurrent(mut self, n: u32) -> Self {
        self.max_concurrent = Some(n);
        self
    }

    /// Sets the concurrency key template.
    pub fn concurrency_key(mut self, template: impl Into<String>) -> Self {
        self.concurrency_key = Some(template.into());
        self
    }

    /// Sets the priority.
    pub fn priority(mut self, priority: Priority) -> Self {
        self.priority = priority;
        self
    }

    /// Sets the cancellation grace.
    pub fn cancel_grace(mut self, grace: Duration) -> Self {
        self.cancel_grace = grace;
        self
    }

    /// Sets what happens to an interrupted run.
    pub fn on_interrupted(mut self, on_interrupted: OnInterrupted) -> Self {
        self.on_interrupted = on_interrupted;
        self
    }

    /// Sets how many shutdowns a run may go through without consuming attempts.
    pub fn max_shutdown_requeues(mut self, n: u32) -> Self {
        self.max_shutdown_requeues = n;
        self
    }

    /// Sets the queue timeout.
    pub fn queue_timeout(mut self, timeout: Duration) -> Self {
        self.queue_timeout = Some(timeout);
        self
    }

    /// Checks the bounds of the policy; the message names the field at fault.
    pub fn validate(&self) -> Result<(), String> {
        self.retries.validate()?;
        if self.max_shutdown_requeues > bounds::MAX_SHUTDOWN_REQUEUES {
            return Err(format!(
                "max_shutdown_requeues: {} is over {}",
                self.max_shutdown_requeues,
                bounds::MAX_SHUTDOWN_REQUEUES
            ));
        }
        if self.max_concurrent == Some(0) {
            return Err("max_concurrent: must be at least 1".to_owned());
        }
        if self.timeout == Some(Duration::ZERO) {
            return Err("timeout: must be longer than zero".to_owned());
        }
        for (setting, value) in [
            ("timeout", self.timeout),
            ("cancel_grace", Some(self.cancel_grace)),
            ("queue_timeout", self.queue_timeout),
        ] {
            if let Some(d) = value
                && !crate::limits::duration_in_range(d)
            {
                return Err(format!(
                    "{setting}: {} s is over the longest duration, {} s",
                    d.as_secs(),
                    crate::limits::LONGEST_DURATION.as_secs()
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations_over_the_longest_a_message_holds_are_refused() {
        let too_long = crate::limits::LONGEST_DURATION + Duration::from_secs(1);
        let mut policy = ExecutionPolicy {
            queue_timeout: Some(too_long),
            ..ExecutionPolicy::default()
        };
        assert!(policy.validate().unwrap_err().starts_with("queue_timeout"));
        policy.queue_timeout = Some(crate::limits::LONGEST_DURATION);
        assert_eq!(policy.validate(), Ok(()));
        policy.cancel_grace = too_long;
        assert!(policy.validate().unwrap_err().starts_with("cancel_grace"));
    }

    #[test]
    fn exponential_delays_grow_and_are_capped() {
        let policy = RetryPolicy::exponential(10, Duration::from_secs(10));
        assert_eq!(policy.delay_after(1), Duration::from_secs(10));
        assert_eq!(policy.delay_after(2), Duration::from_secs(20));
        assert_eq!(policy.delay_after(3), Duration::from_secs(40));
        assert_eq!(policy.delay_after(9), Duration::from_secs(300));
        assert_eq!(policy.delay_after(u32::MAX), Duration::from_secs(300));
    }

    #[test]
    fn jitter_stays_within_twenty_percent() {
        let policy = RetryPolicy::fixed(3, Duration::from_secs(10));
        assert_eq!(
            policy.apply_jitter(Duration::from_secs(10), 0.0),
            Duration::from_secs(8)
        );
        assert_eq!(
            policy.apply_jitter(Duration::from_secs(10), 1.0),
            Duration::from_secs(12)
        );
        let off = policy.jitter(false);
        assert_eq!(
            off.apply_jitter(Duration::from_secs(10), 0.0),
            Duration::from_secs(10)
        );
    }

    #[test]
    fn bounds_are_checked() {
        assert!(ExecutionPolicy::default().validate().is_ok());
        let too_many =
            ExecutionPolicy::default().retries(RetryPolicy::fixed(101, bounds::MIN_DELAY));
        assert!(too_many.validate().is_err());
        let too_short =
            ExecutionPolicy::default().retries(RetryPolicy::fixed(2, Duration::from_millis(10)));
        assert!(too_short.validate().is_err());
        let bad_factor = ExecutionPolicy::default()
            .retries(RetryPolicy::exponential(2, Duration::from_secs(1)).factor(11.0));
        assert!(bad_factor.validate().unwrap_err().contains("factor"));
        assert!(
            ExecutionPolicy::default()
                .max_shutdown_requeues(101)
                .validate()
                .is_err()
        );
    }

    #[test]
    fn durations_use_the_jsonl_form() {
        let json = serde_json::to_value(ExecutionPolicy::default()).unwrap();
        assert_eq!(json["cancel_grace"], "10s");
        assert_eq!(json["retries"]["backoff"]["fixed"]["delay"], "0.1s");
    }
}
