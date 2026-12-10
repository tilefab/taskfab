//! The mirror: a task that keeps a `MirrorState` in step with an engine.

use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use taskfab_api::jiff::Timestamp;
use taskfab_api::{
    ApiError, CallContext, EngineApi, EngineState, Event, EventFilter, EventPayload, EventStream,
    StreamItem,
};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;
use tokio_stream::StreamExt;

use crate::connection::ConnectionState;
use crate::state::MirrorState;

/// The default number of finished runs kept.
pub const DEFAULT_FINISHED_RUNS: u32 = 200;
/// The default capacity of the change channel.
pub const DEFAULT_CHANGES_CAPACITY: usize = 1024;

const BACKOFF_MIN: Duration = Duration::from_millis(100);
const BACKOFF_MAX: Duration = Duration::from_secs(5);

/// How a mirror is built.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct MirrorOptions {
    finished_runs: u32,
    filter: EventFilter,
    connection: Option<watch::Receiver<ConnectionState>>,
    context: Option<CallContext>,
    changes_capacity: usize,
}

impl Default for MirrorOptions {
    fn default() -> Self {
        Self {
            finished_runs: DEFAULT_FINISHED_RUNS,
            filter: EventFilter::default(),
            connection: None,
            context: None,
            changes_capacity: DEFAULT_CHANGES_CAPACITY,
        }
    }
}

impl MirrorOptions {
    /// The number of finished runs kept locally (default 200).
    pub fn finished_runs(mut self, n: u32) -> Self {
        self.finished_runs = n;
        self
    }

    /// The filter of the mirror's subscription (default: every event but logs). Logs are
    /// never mirrored: a `RunLog` the filter lets through is ignored.
    pub fn filter(mut self, filter: EventFilter) -> Self {
        self.filter = filter;
        self
    }

    /// The connection state of a remote `EngineApi`, which the mirror follows and shows.
    pub fn connection(mut self, connection: watch::Receiver<ConnectionState>) -> Self {
        self.connection = Some(connection);
        self
    }

    /// The context of the mirror's calls (default: the local actor `mirror`).
    pub fn context(mut self, context: CallContext) -> Self {
        self.context = Some(context);
        self
    }

    /// The capacity of the change channel (default 1024, at least 1). A receiver that
    /// falls further behind gets [`MirrorChange::Lagged`].
    pub fn changes_capacity(mut self, capacity: usize) -> Self {
        self.changes_capacity = capacity.max(1);
        self
    }
}

/// What changed in the mirror.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum MirrorChange {
    /// An event was applied.
    Event(Arc<Event>),
    /// The state was replaced by a new snapshot: at the first synchronization, and after
    /// the mirror's subscription could not be resumed.
    Resynced,
    /// The state was replaced by a snapshot of a new engine instance.
    EngineRestarted,
    /// The catalogue changed without an engine restart (reserved: a v1 engine never
    /// does it).
    Catalogue,
    /// The connection state changed.
    Connection(Arc<ConnectionState>),
    /// The mirror may be missing changes: it is disconnected, resubscribing or
    /// resynchronizing.
    Stale,
    /// The mirror follows the engine again.
    Live,
    /// This receiver fell behind and lost `missed` changes: read `Mirror::state()` again.
    Lagged {
        /// The number of changes lost.
        missed: u64,
    },
    /// The engine stopped. A mirror without a connection state then ends.
    EngineStopped,
}

/// The receiving end of a mirror's changes.
#[derive(Debug)]
pub struct MirrorChanges {
    rx: broadcast::Receiver<MirrorChange>,
    ended: watch::Receiver<bool>,
}

impl MirrorChanges {
    /// The next change; `None` once the mirror has ended and every change was received.
    pub async fn recv(&mut self) -> Option<MirrorChange> {
        loop {
            if let Some(change) = self.try_recv() {
                return Some(change);
            }
            if *self.ended.borrow_and_update() {
                return None;
            }
            tokio::select! {
                received = self.rx.recv() => return match received {
                    Ok(change) => Some(change),
                    Err(broadcast::error::RecvError::Lagged(missed)) => {
                        Some(MirrorChange::Lagged { missed })
                    }
                    Err(broadcast::error::RecvError::Closed) => None,
                },
                changed = self.ended.changed() => {
                    if changed.is_err() {
                        return self.try_recv();
                    }
                }
            }
        }
    }

    /// The next change if one is ready.
    pub fn try_recv(&mut self) -> Option<MirrorChange> {
        match self.rx.try_recv() {
            Ok(change) => Some(change),
            Err(broadcast::error::TryRecvError::Lagged(missed)) => {
                Some(MirrorChange::Lagged { missed })
            }
            Err(_) => None,
        }
    }
}

struct Shared {
    state: Mutex<Arc<MirrorState>>,
    changes: broadcast::Sender<MirrorChange>,
    /// Whether the mirror is live (not stale).
    live: watch::Sender<bool>,
    /// Whether the mirror's task has ended.
    ended: watch::Sender<bool>,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Arc<MirrorState>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Changes the state in place, or in a copy when a reader still holds the current one.
    fn update<R>(&self, f: impl FnOnce(&mut MirrorState) -> R) -> R {
        let mut guard = self.lock();
        f(Arc::make_mut(&mut guard))
    }

    fn send(&self, change: MirrorChange) {
        // No receiver is not an error: the state is always readable.
        let _ = self.changes.send(change);
    }

    fn set_stale(&self, stale: bool) {
        let changed = self.update(|s| std::mem::replace(&mut s.stale, stale) != stale);
        if changed {
            self.live.send_replace(!stale);
            self.send(if stale {
                MirrorChange::Stale
            } else {
                MirrorChange::Live
            });
        }
    }
}

/// A local mirror of an engine's state, over any `EngineApi`.
///
/// It is kept by a task spawned on the current tokio runtime, which ends when the last
/// clone of the mirror is dropped, or, without a connection state, when the engine stops.
#[derive(Clone)]
pub struct Mirror {
    shared: Arc<Shared>,
    _task: Arc<TaskGuard>,
}

struct TaskGuard(JoinHandle<()>);

impl Drop for TaskGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl fmt::Debug for Mirror {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state();
        f.debug_struct("Mirror")
            .field("cursor", &state.cursor)
            .field("stale", &state.stale)
            .finish_non_exhaustive()
    }
}

impl Mirror {
    /// Starts mirroring `api`. Must be called within a tokio runtime.
    pub fn new(api: Arc<dyn EngineApi>, options: MirrorOptions) -> Self {
        let (changes, _) = broadcast::channel(options.changes_capacity);
        let mut state = MirrorState::new();
        state.connection = options.connection.as_ref().map(|c| c.borrow().clone());
        let shared = Arc::new(Shared {
            state: Mutex::new(Arc::new(state)),
            changes,
            live: watch::Sender::new(false),
            ended: watch::Sender::new(false),
        });
        let context = options
            .context
            .clone()
            .or_else(|| CallContext::local("mirror").ok());
        let worker = Worker {
            api,
            shared: shared.clone(),
            context,
            finished_runs: options.finished_runs,
            filter: options.filter,
            connection: options.connection,
            backoff: BACKOFF_MIN,
        };
        let handle = tokio::spawn(worker.run());
        Self {
            shared,
            _task: Arc::new(TaskGuard(handle)),
        }
    }

    /// A consistent copy of the state.
    pub fn state(&self) -> Arc<MirrorState> {
        self.shared.lock().clone()
    }

    /// A receiver of the changes made from now on.
    pub fn subscribe(&self) -> MirrorChanges {
        MirrorChanges {
            rx: self.shared.changes.subscribe(),
            ended: self.shared.ended.subscribe(),
        }
    }

    /// Waits until the mirror follows the engine (not stale).
    pub async fn live(&self) {
        let mut rx = self.shared.live.subscribe();
        let _ = rx.wait_for(|live| *live).await;
    }

    /// Waits until the mirror's task has ended: without a connection state, once the
    /// engine has stopped.
    pub async fn ended(&self) {
        let mut rx = self.shared.ended.subscribe();
        let _ = rx.wait_for(|ended| *ended).await;
    }

    /// Whether the mirror's task has ended.
    pub fn has_ended(&self) -> bool {
        *self.shared.ended.borrow()
    }
}

/// How a subscription ended.
enum Followed {
    /// Resubscribe from the cursor.
    Resubscribe,
    /// Resubscribe after a pause: the stream broke.
    Broken,
    /// Take a new snapshot.
    Resync,
    /// The engine stopped.
    Stopped,
}

struct Worker {
    api: Arc<dyn EngineApi>,
    shared: Arc<Shared>,
    context: Option<CallContext>,
    finished_runs: u32,
    filter: EventFilter,
    connection: Option<watch::Receiver<ConnectionState>>,
    backoff: Duration,
}

impl Worker {
    async fn run(mut self) {
        let Some(cx) = self.context.take() else {
            tracing::error!("the mirror has no valid call context");
            self.shared.ended.send_replace(true);
            return;
        };
        'resync: loop {
            self.shared.set_stale(true);
            match self.resync(&cx).await {
                Ok(()) => self.backoff = BACKOFF_MIN,
                Err(error) => {
                    if self.ends_on(&error) {
                        break 'resync;
                    }
                    tracing::debug!(%error, "mirror snapshot failed");
                    self.pause().await;
                    continue 'resync;
                }
            }
            loop {
                let Some(cursor) = self.shared.lock().cursor else {
                    continue 'resync;
                };
                let stream = match self.api.subscribe(&cx, cursor, self.filter.clone()).await {
                    Ok(stream) => stream,
                    Err(ApiError::ResyncRequired) => continue 'resync,
                    Err(error) => {
                        if self.ends_on(&error) {
                            break 'resync;
                        }
                        tracing::debug!(%error, "mirror subscription failed");
                        self.shared.set_stale(true);
                        self.pause().await;
                        continue;
                    }
                };
                if self.connected() {
                    self.shared.set_stale(false);
                    self.backoff = BACKOFF_MIN;
                }
                match self.follow(stream).await {
                    Followed::Resubscribe => self.shared.set_stale(true),
                    Followed::Broken => {
                        self.shared.set_stale(true);
                        self.pause().await;
                    }
                    Followed::Resync => continue 'resync,
                    Followed::Stopped => {
                        self.shared.send(MirrorChange::EngineStopped);
                        if self.connection.is_none() {
                            break 'resync;
                        }
                        // A remote engine may come back: wait for the connection.
                        self.shared.set_stale(true);
                        self.pause().await;
                        continue 'resync;
                    }
                }
            }
        }
        self.shared.set_stale(true);
        self.shared.ended.send_replace(true);
    }

    /// Whether the connection, if any, is up.
    fn connected(&self) -> bool {
        self.connection
            .as_ref()
            .is_none_or(|c| c.borrow().is_connected())
    }

    /// Whether `error` means that an in-process engine has stopped for good.
    fn ends_on(&self, error: &ApiError) -> bool {
        self.connection.is_none() && matches!(error, ApiError::ShuttingDown)
    }

    /// Takes a snapshot and replaces the state, then fetches the catalogue if it changed.
    async fn resync(&mut self, cx: &CallContext) -> Result<(), ApiError> {
        let snapshot = self.api.snapshot(cx, self.finished_runs).await?;
        let (old_instance, old_catalogue) = {
            let state = self.shared.lock();
            (
                state.info.as_ref().map(|i| i.instance),
                state.catalogue.as_ref().map(|c| c.version.clone()),
            )
        };
        let catalogue =
            if old_catalogue.as_deref() == Some(snapshot.info.catalogue_version.as_str()) {
                None
            } else {
                Some(self.api.catalogue(cx).await?)
            };
        let restarted = old_instance.is_some_and(|i| i != snapshot.info.instance);
        let catalogue_changed = !restarted && old_catalogue.is_some() && catalogue.is_some();
        let cap = self.finished_runs as usize;
        self.shared.update(|s| {
            s.replace(snapshot, cap);
            if let Some(catalogue) = catalogue {
                s.catalogue = Some(catalogue);
            }
        });
        self.shared.send(if restarted {
            MirrorChange::EngineRestarted
        } else {
            MirrorChange::Resynced
        });
        if catalogue_changed {
            self.shared.send(MirrorChange::Catalogue);
        }
        Ok(())
    }

    /// Waits before a retry: for a change of the connection state when there is one,
    /// at most the backoff.
    async fn pause(&mut self) {
        let delay = self.backoff;
        self.backoff = (self.backoff * 2).min(BACKOFF_MAX);
        match &mut self.connection {
            Some(rx) => {
                tokio::select! {
                    changed = rx.changed() => {
                        if changed.is_ok() {
                            let state = rx.borrow_and_update().clone();
                            self.on_connection(state);
                        } else {
                            tokio::time::sleep(delay).await;
                        }
                    }
                    () = tokio::time::sleep(delay) => {}
                }
            }
            None => tokio::time::sleep(delay).await,
        }
    }

    /// Records a new connection state; whether the engine behind it is another instance.
    fn on_connection(&mut self, state: ConnectionState) -> bool {
        let restarted = match &state {
            ConnectionState::Connected { info } => {
                self.backoff = BACKOFF_MIN;
                self.shared
                    .lock()
                    .info
                    .as_ref()
                    .is_some_and(|known| known.instance != info.instance)
            }
            _ => false,
        };
        let connected = state.is_connected();
        self.shared.update(|s| s.connection = Some(state.clone()));
        self.shared.send(MirrorChange::Connection(Arc::new(state)));
        if !connected {
            self.shared.set_stale(true);
        }
        restarted
    }

    /// Applies the items of one subscription until it ends.
    async fn follow(&mut self, mut stream: EventStream) -> Followed {
        let cap = self.finished_runs as usize;
        let mut stopped = false;
        loop {
            let item = match &mut self.connection {
                Some(rx) => tokio::select! {
                    item = stream.next() => item,
                    changed = rx.changed() => {
                        if changed.is_err() {
                            // The client was dropped: follow the stream alone.
                            self.connection = None;
                            continue;
                        }
                        let state = rx.borrow_and_update().clone();
                        let connected = state.is_connected();
                        if self.on_connection(state) {
                            return Followed::Resync;
                        }
                        if connected {
                            self.shared.set_stale(false);
                        }
                        continue;
                    }
                },
                None => stream.next().await,
            };
            let item = match item {
                None if stopped => return Followed::Stopped,
                None => return Followed::Resubscribe,
                Some(Err(ApiError::ResyncRequired)) => return Followed::Resync,
                Some(Err(error)) => {
                    tracing::debug!(%error, "mirror stream broke");
                    return Followed::Broken;
                }
                Some(Ok(item)) => item,
            };
            let Some(cursor) = self.shared.lock().cursor else {
                return Followed::Resync;
            };
            match item {
                StreamItem::Event(event) => {
                    if event.instance != cursor.instance {
                        return Followed::Resync;
                    }
                    if event.seq <= cursor.seq {
                        continue;
                    }
                    if event.prev_seq != cursor.seq {
                        // Events were lost: treat it as `Lagged` (rule 2).
                        return Followed::Resubscribe;
                    }
                    if matches!(
                        event.payload,
                        EventPayload::EngineState {
                            state: EngineState::Stopped
                        }
                    ) {
                        stopped = true;
                    }
                    self.shared.update(|s| s.apply(&event, cap));
                    self.shared.send(MirrorChange::Event(Arc::new(event)));
                }
                StreamItem::Heartbeat { seq, prev_seq } => {
                    if seq <= cursor.seq {
                        continue;
                    }
                    if prev_seq != cursor.seq {
                        return Followed::Resubscribe;
                    }
                    self.shared.update(|s| {
                        s.cursor = Some(taskfab_api::Cursor::new(cursor.instance, seq));
                        s.as_of = Some(Timestamp::now());
                    });
                }
                StreamItem::Lagged { .. } => return Followed::Resubscribe,
                _ => {}
            }
        }
    }
}
