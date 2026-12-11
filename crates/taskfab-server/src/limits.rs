//! The server's limits (API §9.4, TRANSPORT §7), and the accounting that enforces them.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use crate::conn::Activity;
use std::time::{Duration, Instant};

/// The limits of a server. Every limit has a default; set the ones to change.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ServerLimits {
    /// Connections from addresses other than loopback: 256.
    pub connections: usize,
    /// Connections from loopback or the Unix socket, outside `connections`: 32.
    pub local_connections: usize,
    /// Connections bound to one identity: 64.
    pub connections_per_identity: usize,
    /// Connections not yet identified, per peer address: 16.
    pub unidentified_per_peer: usize,
    /// Concurrent unary calls of one identity, `WaitRun` included: 64.
    pub calls_per_identity: usize,
    /// Concurrent streams of one HTTP/2 connection: 32.
    pub streams_per_connection: u32,
    /// Subscriptions of one identity: 8.
    pub subscriptions_per_identity: usize,
    /// The largest request message: 1 MiB.
    pub max_request_bytes: usize,
    /// The largest response message: 4 MiB.
    pub max_response_bytes: usize,
    /// The largest `ListRuns` page: 500.
    pub max_run_page_size: u32,
    /// The largest `GetRunLogs` page, in lines: 1 000.
    pub max_log_page_lines: u32,
    /// The largest `GetRunLogs` page, in bytes of text: 1 MiB.
    pub max_log_page_bytes: usize,
    /// The size a snapshot chunk aims at: 256 KiB.
    pub snapshot_chunk_bytes: usize,
    /// The deadline of a unary call whose client sets none: 30 s.
    pub call_deadline: Duration,
    /// The longest `WaitRun`: 1 h.
    pub max_wait: Duration,
    /// Submissions per identity: 20 per second…
    pub submissions_per_second: u32,
    /// …with a burst of 100.
    pub submission_burst: u32,
    /// The TLS handshake: 10 s.
    pub handshake_timeout: Duration,
    /// A connection without a call or stream is closed after: 10 min.
    pub idle_timeout: Duration,
    /// How often the token of an open stream is checked again: every minute.
    pub stream_token_check: Duration,
    /// The audit sink's queue: 10 000 records.
    pub audit_queue: usize,
    /// The counters of refused calls in the audit: 10 000.
    pub audit_counters: usize,
}

impl Default for ServerLimits {
    fn default() -> Self {
        Self {
            connections: 256,
            local_connections: 32,
            connections_per_identity: 64,
            unidentified_per_peer: 16,
            calls_per_identity: 64,
            streams_per_connection: 32,
            subscriptions_per_identity: 8,
            max_request_bytes: 1024 * 1024,
            max_response_bytes: 4 * 1024 * 1024,
            max_run_page_size: 500,
            max_log_page_lines: 1_000,
            max_log_page_bytes: 1024 * 1024,
            snapshot_chunk_bytes: taskfab_protocol::snapshot::CHUNK_BYTES,
            call_deadline: Duration::from_secs(30),
            max_wait: Duration::from_secs(3600),
            submissions_per_second: 20,
            submission_burst: 100,
            handshake_timeout: Duration::from_secs(10),
            idle_timeout: Duration::from_secs(600),
            stream_token_check: Duration::from_secs(60),
            audit_queue: 10_000,
            audit_counters: 10_000,
        }
    }
}

impl ServerLimits {
    /// Sets the subscriptions per identity.
    #[must_use]
    pub fn subscriptions_per_identity(mut self, n: usize) -> Self {
        self.subscriptions_per_identity = n;
        self
    }

    /// Sets the connections from addresses other than loopback.
    #[must_use]
    pub fn connections(mut self, n: usize) -> Self {
        self.connections = n;
        self
    }

    /// Sets the connections from loopback or the Unix socket.
    #[must_use]
    pub fn local_connections(mut self, n: usize) -> Self {
        self.local_connections = n;
        self
    }

    /// Sets the connections per identity.
    #[must_use]
    pub fn connections_per_identity(mut self, n: usize) -> Self {
        self.connections_per_identity = n;
        self
    }

    /// Sets the concurrent unary calls per identity.
    #[must_use]
    pub fn calls_per_identity(mut self, n: usize) -> Self {
        self.calls_per_identity = n;
        self
    }

    /// Sets the submission rate per identity.
    #[must_use]
    pub fn submissions(mut self, per_second: u32, burst: u32) -> Self {
        self.submissions_per_second = per_second;
        self.submission_burst = burst;
        self
    }

    /// Sets how long a connection without a call or stream stays open.
    #[must_use]
    pub fn idle_timeout(mut self, idle: Duration) -> Self {
        self.idle_timeout = idle;
        self
    }

    /// Sets how often the token of an open stream is checked again.
    #[must_use]
    pub fn stream_token_check(mut self, every: Duration) -> Self {
        self.stream_token_check = every;
        self
    }

    /// Sets the size a snapshot chunk aims at.
    #[must_use]
    pub fn snapshot_chunk_bytes(mut self, bytes: usize) -> Self {
        self.snapshot_chunk_bytes = bytes;
        self
    }

    /// Sets the audit sink's queue.
    #[must_use]
    pub fn audit_queue(mut self, n: usize) -> Self {
        self.audit_queue = n;
        self
    }

    pub(crate) fn check(&self) -> Result<(), String> {
        let zero = [
            ("connections", self.connections),
            ("local_connections", self.local_connections),
            ("connections_per_identity", self.connections_per_identity),
            ("unidentified_per_peer", self.unidentified_per_peer),
            ("calls_per_identity", self.calls_per_identity),
            (
                "subscriptions_per_identity",
                self.subscriptions_per_identity,
            ),
            ("max_request_bytes", self.max_request_bytes),
            ("max_response_bytes", self.max_response_bytes),
            ("max_log_page_bytes", self.max_log_page_bytes),
            ("snapshot_chunk_bytes", self.snapshot_chunk_bytes),
            ("audit_queue", self.audit_queue),
            ("audit_counters", self.audit_counters),
        ];
        if let Some((name, _)) = zero.iter().find(|(_, v)| *v == 0) {
            return Err(format!("{name} must be at least 1"));
        }
        if self.submissions_per_second == 0 || self.submission_burst == 0 {
            return Err("the submission rate must be at least 1".to_owned());
        }
        if self.max_log_page_bytes < taskfab_api::limits::LOG_LINE_BYTES {
            return Err("max_log_page_bytes must hold at least one log line (16 KiB)".to_owned());
        }
        Ok(())
    }
}

/// Which pool a connection counts in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Pool {
    /// Loopback or the Unix socket.
    Local,
    /// Any other address.
    Remote,
}

#[derive(Debug, Default)]
struct Counts {
    local: usize,
    remote: usize,
    unidentified: HashMap<IpAddr, usize>,
    identities: HashMap<String, IdentityCounts>,
}

#[derive(Debug)]
struct IdentityCounts {
    connections: usize,
    calls: usize,
    subscriptions: usize,
    tokens: f64,
    refilled: Instant,
}

impl IdentityCounts {
    fn new(burst: u32) -> Self {
        Self {
            connections: 0,
            calls: 0,
            subscriptions: 0,
            tokens: f64::from(burst),
            refilled: Instant::now(),
        }
    }

    fn idle(&self) -> bool {
        self.connections == 0 && self.calls == 0 && self.subscriptions == 0
    }
}

/// What a limit refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Exceeded(pub(crate) &'static str);

/// The accounting of connections, calls, subscriptions and submissions.
#[derive(Debug)]
pub(crate) struct Budgets {
    limits: ServerLimits,
    counts: Mutex<Counts>,
    /// The open connections, to close those still open at the end of a shutdown.
    live: Mutex<Vec<Weak<Activity>>>,
}

impl Budgets {
    pub(crate) fn new(limits: ServerLimits) -> Arc<Self> {
        Arc::new(Self {
            limits,
            counts: Mutex::new(Counts::default()),
            live: Mutex::new(Vec::new()),
        })
    }

    /// The activity of a new connection: watched for the idle timeout, and closed by
    /// [`Budgets::close_all`].
    pub(crate) fn activity(&self) -> Arc<Activity> {
        let activity = Activity::watch(self.limits.idle_timeout);
        let mut live = self
            .live
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        live.retain(|a| a.strong_count() > 0);
        live.push(Arc::downgrade(&activity));
        activity
    }

    /// Closes every open connection, its calls in progress cut.
    pub(crate) fn close_all(&self) {
        let live = std::mem::take(
            &mut *self
                .live
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        for activity in live.iter().filter_map(Weak::upgrade) {
            activity.close();
        }
    }

    fn lock(&self) -> MutexGuard<'_, Counts> {
        self.counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Admits a new connection in its pool, not yet identified.
    pub(crate) fn connect(
        self: &Arc<Self>,
        pool: Pool,
        peer: Option<IpAddr>,
    ) -> Result<ConnectionSlot, Exceeded> {
        let mut c = self.lock();
        match pool {
            Pool::Local if c.local >= self.limits.local_connections => {
                return Err(Exceeded("local connections"));
            }
            Pool::Remote if c.remote >= self.limits.connections => {
                return Err(Exceeded("connections"));
            }
            _ => {}
        }
        if let Some(ip) = peer {
            let n = c.unidentified.entry(ip).or_insert(0);
            if *n >= self.limits.unidentified_per_peer {
                return Err(Exceeded("unidentified connections per peer"));
            }
            *n += 1;
        }
        match pool {
            Pool::Local => c.local += 1,
            Pool::Remote => c.remote += 1,
        }
        Ok(ConnectionSlot {
            budgets: Arc::clone(self),
            pool,
            peer,
            identity: Mutex::new(None),
        })
    }

    /// Takes one concurrent unary call of `identity`.
    pub(crate) fn call(self: &Arc<Self>, identity: &str) -> Result<Guard, Exceeded> {
        self.take(identity, Kind::Call)
    }

    /// Takes one subscription of `identity`.
    pub(crate) fn subscription(self: &Arc<Self>, identity: &str) -> Result<Guard, Exceeded> {
        self.take(identity, Kind::Subscription)
    }

    fn take(self: &Arc<Self>, identity: &str, kind: Kind) -> Result<Guard, Exceeded> {
        let mut c = self.lock();
        let counts = c
            .identities
            .entry(identity.to_owned())
            .or_insert_with(|| IdentityCounts::new(self.limits.submission_burst));
        let (n, max, what) = match kind {
            Kind::Call => (
                &mut counts.calls,
                self.limits.calls_per_identity,
                "concurrent calls per identity",
            ),
            Kind::Subscription => (
                &mut counts.subscriptions,
                self.limits.subscriptions_per_identity,
                "subscriptions per identity",
            ),
        };
        if *n >= max {
            return Err(Exceeded(what));
        }
        *n += 1;
        Ok(Guard {
            budgets: Arc::clone(self),
            identity: identity.to_owned(),
            kind,
        })
    }

    /// Takes one submission of `identity` from its rate.
    pub(crate) fn submission(&self, identity: &str) -> Result<(), Exceeded> {
        let mut c = self.lock();
        let burst = f64::from(self.limits.submission_burst);
        let rate = f64::from(self.limits.submissions_per_second);
        let counts = c
            .identities
            .entry(identity.to_owned())
            .or_insert_with(|| IdentityCounts::new(self.limits.submission_burst));
        let now = Instant::now();
        let elapsed = now.duration_since(counts.refilled).as_secs_f64();
        counts.tokens = (counts.tokens + elapsed * rate).min(burst);
        counts.refilled = now;
        if counts.tokens < 1.0 {
            return Err(Exceeded("submissions per identity"));
        }
        counts.tokens -= 1.0;
        Ok(())
    }

    fn release(&self, identity: &str, kind: Kind) {
        let mut c = self.lock();
        if let Some(counts) = c.identities.get_mut(identity) {
            match kind {
                Kind::Call => counts.calls = counts.calls.saturating_sub(1),
                Kind::Subscription => counts.subscriptions = counts.subscriptions.saturating_sub(1),
            }
            if counts.idle() && counts.tokens >= f64::from(self.limits.submission_burst) {
                c.identities.remove(identity);
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Kind {
    Call,
    Subscription,
}

/// A call or a subscription in progress: released when dropped.
#[derive(Debug)]
pub(crate) struct Guard {
    budgets: Arc<Budgets>,
    identity: String,
    kind: Kind,
}

impl Drop for Guard {
    fn drop(&mut self) {
        self.budgets.release(&self.identity, self.kind);
    }
}

/// An open connection: its place in its pool, and the identity it is bound to.
#[derive(Debug)]
pub(crate) struct ConnectionSlot {
    budgets: Arc<Budgets>,
    pool: Pool,
    peer: Option<IpAddr>,
    identity: Mutex<Option<String>>,
}

/// What binding a connection to an identity found.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Binding {
    /// Bound now, or already bound to this identity.
    Bound,
    /// Bound to another identity.
    Other,
    /// The identity holds its connection budget.
    Exceeded(Exceeded),
}

impl ConnectionSlot {
    /// Binds the connection to `identity` at its first authenticated native gRPC call.
    pub(crate) fn bind(&self, identity: &str) -> Binding {
        let mut bound = self
            .identity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match bound.as_deref() {
            Some(current) if current == identity => return Binding::Bound,
            Some(_) => return Binding::Other,
            None => {}
        }
        let mut c = self.budgets.lock();
        let max = self.budgets.limits.connections_per_identity;
        let burst = self.budgets.limits.submission_burst;
        let counts = c
            .identities
            .entry(identity.to_owned())
            .or_insert_with(|| IdentityCounts::new(burst));
        if counts.connections >= max {
            return Binding::Exceeded(Exceeded("connections per identity"));
        }
        counts.connections += 1;
        if let Some(ip) = self.peer {
            unidentified_done(&mut c, ip);
        }
        *bound = Some(identity.to_owned());
        Binding::Bound
    }
}

fn unidentified_done(c: &mut Counts, ip: IpAddr) {
    if let Some(n) = c.unidentified.get_mut(&ip) {
        *n = n.saturating_sub(1);
        if *n == 0 {
            c.unidentified.remove(&ip);
        }
    }
}

impl Drop for ConnectionSlot {
    fn drop(&mut self) {
        let bound = self
            .identity
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        let mut c = self.budgets.lock();
        match self.pool {
            Pool::Local => c.local = c.local.saturating_sub(1),
            Pool::Remote => c.remote = c.remote.saturating_sub(1),
        }
        match bound {
            Some(identity) => {
                let burst = f64::from(self.budgets.limits.submission_burst);
                if let Some(counts) = c.identities.get_mut(&identity) {
                    counts.connections = counts.connections.saturating_sub(1);
                    if counts.idle() && counts.tokens >= burst {
                        c.identities.remove(&identity);
                    }
                }
            }
            None => {
                if let Some(ip) = self.peer {
                    unidentified_done(&mut c, ip);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pools_are_separate_and_slots_are_released() {
        let budgets = Budgets::new(ServerLimits::default().connections(1).local_connections(1));
        let remote = budgets
            .connect(Pool::Remote, Some("10.0.0.1".parse().unwrap()))
            .unwrap();
        assert!(
            budgets
                .connect(Pool::Remote, Some("10.0.0.2".parse().unwrap()))
                .is_err()
        );
        let local = budgets.connect(Pool::Local, None).unwrap();
        drop(remote);
        assert!(budgets.connect(Pool::Remote, None).is_ok());
        drop(local);
    }

    #[test]
    fn a_connection_is_bound_to_one_identity() {
        let budgets = Budgets::new(ServerLimits::default().connections_per_identity(1));
        let a = budgets.connect(Pool::Remote, None).unwrap();
        assert_eq!(a.bind("token:a"), Binding::Bound);
        assert_eq!(a.bind("token:a"), Binding::Bound);
        assert_eq!(a.bind("token:b"), Binding::Other);
        let b = budgets.connect(Pool::Remote, None).unwrap();
        assert!(matches!(b.bind("token:a"), Binding::Exceeded(_)));
        assert_eq!(b.bind("token:b"), Binding::Bound);
        drop(a);
        let c = budgets.connect(Pool::Remote, None).unwrap();
        assert_eq!(c.bind("token:a"), Binding::Bound);
    }

    #[test]
    fn calls_and_submissions_are_bounded_per_identity() {
        let budgets = Budgets::new(
            ServerLimits::default()
                .calls_per_identity(2)
                .submissions(1, 2),
        );
        let one = budgets.call("token:a").unwrap();
        let _two = budgets.call("token:a").unwrap();
        assert!(budgets.call("token:a").is_err());
        assert!(budgets.call("token:b").is_ok());
        drop(one);
        assert!(budgets.call("token:a").is_ok());
        assert!(budgets.submission("token:a").is_ok());
        assert!(budgets.submission("token:a").is_ok());
        assert!(budgets.submission("token:a").is_err());
        assert!(budgets.submission("token:b").is_ok());
    }
}
