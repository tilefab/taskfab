//! The event bus: sequence numbers, the ring buffer of state events, and the bounded queue
//! of each subscription. Publishing never waits for a subscriber.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use jiff::Timestamp;
use taskfab_api::{
    ApiError, Cursor, EngineInstance, EngineState, Event, EventFilter, EventPayload, EventStream,
    StreamItem, TaskName,
};
use tokio::sync::Notify;

/// The bounds of the bus.
#[derive(Debug, Clone)]
pub(crate) struct BusLimits {
    pub(crate) ring: usize,
    pub(crate) queue_events: usize,
    pub(crate) queue_bytes: usize,
    pub(crate) total_bytes: usize,
    pub(crate) subscribers: usize,
    pub(crate) reserved_local: usize,
    pub(crate) heartbeat: Duration,
}

/// An estimate of the bytes an event takes in a queue.
fn event_bytes(event: &Event) -> usize {
    match &event.payload {
        EventPayload::RunLog { record, .. } => {
            256 + record.message.len()
                + record.target.len()
                + record
                    .fields
                    .iter()
                    .map(|f| f.name.len() + f.value.len())
                    .sum::<usize>()
        }
        EventPayload::RunProgress { progress, .. } => {
            256 + progress.message.as_ref().map_or(0, String::len)
        }
        _ => 2048,
    }
}

#[derive(Debug, Default)]
struct QueueState {
    items: VecDeque<StreamItem>,
    bytes: usize,
    /// The last `seq` examined, delivered or filtered out (for heartbeats).
    examined: u64,
    /// The `seq` of the last event delivered (the `prev_seq` of the next one).
    delivered: u64,
    /// No more items will come after those queued.
    closed: bool,
    /// The stream was dropped.
    dropped: bool,
}

#[derive(Debug, Default)]
struct Queue {
    state: Mutex<QueueState>,
    notify: Notify,
}

impl Queue {
    fn lock(&self) -> std::sync::MutexGuard<'_, QueueState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[derive(Debug)]
struct Subscriber {
    queue: Arc<Queue>,
    filter: EventFilter,
    local: bool,
}

/// The bus, kept inside the engine's state lock: `publish` is called with it held.
#[derive(Debug)]
pub(crate) struct Bus {
    instance: EngineInstance,
    seq: u64,
    ring: VecDeque<Event>,
    subscribers: Vec<Subscriber>,
    limits: BusLimits,
}

/// The task a payload concerns, for filters, when the payload does not name it.
pub(crate) type TaskOf<'a> = &'a dyn Fn(&EventPayload) -> Option<TaskName>;

impl Bus {
    pub(crate) fn new(instance: EngineInstance, limits: BusLimits) -> Self {
        Self {
            instance,
            seq: 0,
            ring: VecDeque::new(),
            subscribers: Vec::new(),
            limits,
        }
    }

    pub(crate) fn cursor(&self) -> Cursor {
        Cursor::new(self.instance, self.seq)
    }

    /// Numbers and publishes an event.
    pub(crate) fn publish(&mut self, time: Timestamp, payload: EventPayload, task_of: TaskOf<'_>) {
        self.seq += 1;
        let seq = self.seq;
        let state = payload.kind().is_state();
        let task = payload.task().cloned().or_else(|| task_of(&payload));
        let mut event = Event::new(self.instance, seq, 0, time, payload);
        let bytes = event_bytes(&event);
        let mut total: usize = 0;
        self.subscribers.retain(|s| !s.queue.lock().dropped);
        for sub in &self.subscribers {
            let mut q = sub.queue.lock();
            if q.closed {
                continue;
            }
            q.examined = seq;
            if !selected(&sub.filter, &event.payload, task.as_ref()) {
                continue;
            }
            if q.items.len() >= self.limits.queue_events
                || q.bytes + bytes > self.limits.queue_bytes
            {
                q.items.push_back(StreamItem::Lagged {
                    missed_from_seq: seq,
                });
                q.closed = true;
                drop(q);
                sub.queue.notify.notify_one();
                continue;
            }
            event.prev_seq = q.delivered;
            q.delivered = seq;
            q.items.push_back(StreamItem::Event(event.clone()));
            q.bytes += bytes;
            total += q.bytes;
            drop(q);
            sub.queue.notify.notify_one();
        }
        if total > self.limits.total_bytes {
            self.end_largest();
        }
        if state {
            event.prev_seq = seq - 1;
            self.ring.push_back(event);
            while self.ring.len() > self.limits.ring {
                self.ring.pop_front();
            }
        }
    }

    /// Ends the subscription whose queue holds the most bytes.
    fn end_largest(&mut self) {
        let largest = self
            .subscribers
            .iter()
            .filter(|s| !s.queue.lock().closed)
            .max_by_key(|s| s.queue.lock().bytes);
        if let Some(sub) = largest {
            let mut q = sub.queue.lock();
            q.items.push_back(StreamItem::Lagged {
                missed_from_seq: self.seq,
            });
            q.closed = true;
            drop(q);
            sub.queue.notify.notify_one();
        }
    }

    /// Registers a subscription from `from`, replaying the state events after it.
    pub(crate) fn subscribe(
        &mut self,
        from: Cursor,
        filter: EventFilter,
        local: bool,
        task_of: TaskOf<'_>,
    ) -> Result<EventStream, ApiError> {
        if from.instance != self.instance || from.seq > self.seq {
            return Err(ApiError::ResyncRequired);
        }
        let oldest_kept = self.ring.front().map_or(self.seq, |e| e.seq - 1);
        // A cursor before the oldest event kept may have missed events no longer kept.
        if from.seq < oldest_kept && from.seq < self.seq {
            return Err(ApiError::ResyncRequired);
        }
        self.subscribers.retain(|s| !s.queue.lock().dropped);
        let open = self
            .subscribers
            .iter()
            .filter(|s| !s.queue.lock().closed)
            .count();
        let remote = self
            .subscribers
            .iter()
            .filter(|s| !s.local && !s.queue.lock().closed)
            .count();
        let remote_cap = self.limits.subscribers - self.limits.reserved_local;
        if open >= self.limits.subscribers || (!local && remote >= remote_cap) {
            return Err(ApiError::unavailable("too many subscriptions"));
        }
        let queue = Arc::new(Queue::default());
        {
            let mut q = queue.lock();
            q.delivered = from.seq;
            q.examined = from.seq;
            for event in self.ring.iter().filter(|e| e.seq > from.seq) {
                q.examined = event.seq;
                let task = event
                    .payload
                    .task()
                    .cloned()
                    .or_else(|| task_of(&event.payload));
                if selected(&filter, &event.payload, task.as_ref()) {
                    let mut e = event.clone();
                    e.prev_seq = q.delivered;
                    q.delivered = e.seq;
                    q.bytes += event_bytes(&e);
                    q.items.push_back(StreamItem::Event(e));
                }
            }
            q.examined = self.seq;
        }
        self.subscribers.push(Subscriber {
            queue: queue.clone(),
            filter,
            local,
        });
        Ok(Box::pin(SubscriptionStream {
            queue,
            heartbeat: self.limits.heartbeat,
            next: None,
        }))
    }

    /// Ends every subscription after the items already queued (after `Stopped`).
    pub(crate) fn close_all(&mut self) {
        for sub in self.subscribers.drain(..) {
            sub.queue.lock().closed = true;
            sub.queue.notify.notify_one();
        }
    }

    #[cfg(test)]
    pub(crate) fn seq(&self) -> u64 {
        self.seq
    }
}

type NextItem = Pin<Box<dyn Future<Output = Option<Result<StreamItem, ApiError>>> + Send>>;

struct SubscriptionStream {
    queue: Arc<Queue>,
    heartbeat: Duration,
    next: Option<NextItem>,
}

impl Drop for SubscriptionStream {
    fn drop(&mut self) {
        self.queue.lock().dropped = true;
    }
}

async fn next_item(queue: Arc<Queue>, heartbeat: Duration) -> Option<Result<StreamItem, ApiError>> {
    loop {
        let notified = queue.notify.notified();
        {
            let mut q = queue.lock();
            if let Some(item) = q.items.pop_front() {
                if let StreamItem::Event(e) = &item {
                    q.bytes = q.bytes.saturating_sub(event_bytes(e));
                }
                return Some(Ok(item));
            }
            if q.closed {
                return None;
            }
        }
        if tokio::time::timeout(heartbeat, notified).await.is_err() {
            let q = queue.lock();
            if q.items.is_empty() && !q.closed {
                return Some(Ok(StreamItem::Heartbeat {
                    seq: q.examined,
                    prev_seq: q.delivered,
                }));
            }
        }
    }
}

impl futures_core::Stream for SubscriptionStream {
    type Item = Result<StreamItem, ApiError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        let fut = this
            .next
            .get_or_insert_with(|| Box::pin(next_item(this.queue.clone(), this.heartbeat)));
        match fut.as_mut().poll(cx) {
            Poll::Ready(item) => {
                this.next = None;
                Poll::Ready(item)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl std::fmt::Debug for SubscriptionStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubscriptionStream").finish_non_exhaustive()
    }
}

/// Whether a subscriber with `filter` gets `payload`: `EngineState { Stopped }`, the last
/// event of every subscription, passes any filter.
fn selected(filter: &EventFilter, payload: &EventPayload, task: Option<&TaskName>) -> bool {
    matches!(
        payload,
        EventPayload::EngineState {
            state: EngineState::Stopped
        }
    ) || filter.accepts(payload, task)
}

#[cfg(test)]
mod tests {
    use super::*;
    use taskfab_api::{EngineState, EventKind};

    fn limits() -> BusLimits {
        BusLimits {
            ring: 4,
            queue_events: 3,
            queue_bytes: 1 << 20,
            total_bytes: 1 << 30,
            subscribers: 4,
            reserved_local: 1,
            heartbeat: Duration::from_secs(15),
        }
    }

    fn engine_state() -> EventPayload {
        EventPayload::EngineState {
            state: EngineState::Running,
        }
    }

    async fn next(stream: &mut EventStream) -> StreamItem {
        std::future::poll_fn(|cx| stream.as_mut().poll_next(cx))
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn replay_then_live_with_prev_seq() {
        let mut bus = Bus::new(EngineInstance::generate(), limits());
        let none: TaskOf<'_> = &|_| None;
        bus.publish(Timestamp::UNIX_EPOCH, engine_state(), none);
        let cursor = bus.cursor();
        bus.publish(Timestamp::UNIX_EPOCH, engine_state(), none);
        let mut stream = bus
            .subscribe(cursor, EventFilter::new(), true, none)
            .unwrap();
        bus.publish(Timestamp::UNIX_EPOCH, engine_state(), none);
        let StreamItem::Event(a) = next(&mut stream).await else {
            panic!("expected an event")
        };
        let StreamItem::Event(b) = next(&mut stream).await else {
            panic!("expected an event")
        };
        assert_eq!((a.seq, a.prev_seq), (2, 1));
        assert_eq!((b.seq, b.prev_seq), (3, 2));
    }

    #[tokio::test]
    async fn old_or_foreign_cursors_need_a_resync() {
        let mut bus = Bus::new(EngineInstance::generate(), limits());
        let none: TaskOf<'_> = &|_| None;
        let start = bus.cursor();
        for _ in 0..10 {
            bus.publish(Timestamp::UNIX_EPOCH, engine_state(), none);
        }
        assert!(matches!(
            bus.subscribe(start, EventFilter::new(), true, none),
            Err(ApiError::ResyncRequired)
        ));
        let foreign = Cursor::new(EngineInstance::generate(), 10);
        assert!(
            bus.subscribe(foreign, EventFilter::new(), true, none)
                .is_err()
        );
        assert!(
            bus.subscribe(bus.cursor(), EventFilter::new(), true, none)
                .is_ok()
        );
    }

    #[tokio::test]
    async fn a_full_queue_ends_with_lagged() {
        let mut bus = Bus::new(EngineInstance::generate(), limits());
        let none: TaskOf<'_> = &|_| None;
        let mut stream = bus
            .subscribe(bus.cursor(), EventFilter::new(), true, none)
            .unwrap();
        for _ in 0..5 {
            bus.publish(Timestamp::UNIX_EPOCH, engine_state(), none);
        }
        for _ in 0..3 {
            assert!(matches!(next(&mut stream).await, StreamItem::Event(_)));
        }
        assert_eq!(
            next(&mut stream).await,
            StreamItem::Lagged { missed_from_seq: 4 }
        );
        let end = std::future::poll_fn(|cx| stream.as_mut().poll_next(cx)).await;
        assert!(end.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_filtered_subscription_advances_by_heartbeats() {
        let mut bus = Bus::new(EngineInstance::generate(), limits());
        let none: TaskOf<'_> = &|_| None;
        let mut stream = bus
            .subscribe(
                bus.cursor(),
                EventFilter::new().kinds([EventKind::RunQueued]),
                true,
                none,
            )
            .unwrap();
        bus.publish(Timestamp::UNIX_EPOCH, engine_state(), none);
        bus.publish(Timestamp::UNIX_EPOCH, engine_state(), none);
        assert_eq!(
            next(&mut stream).await,
            StreamItem::Heartbeat {
                seq: 2,
                prev_seq: 0
            }
        );
        assert_eq!(bus.seq(), 2);
    }

    #[tokio::test]
    async fn remote_callers_cannot_take_the_reserved_subscriptions() {
        let mut bus = Bus::new(EngineInstance::generate(), limits());
        let none: TaskOf<'_> = &|_| None;
        let mut kept = Vec::new();
        for _ in 0..3 {
            kept.push(
                bus.subscribe(bus.cursor(), EventFilter::new(), false, none)
                    .unwrap(),
            );
        }
        assert!(
            bus.subscribe(bus.cursor(), EventFilter::new(), false, none)
                .is_err()
        );
        kept.push(
            bus.subscribe(bus.cursor(), EventFilter::new(), true, none)
                .unwrap(),
        );
        assert!(
            bus.subscribe(bus.cursor(), EventFilter::new(), true, none)
                .is_err()
        );
        kept.pop();
        assert!(
            bus.subscribe(bus.cursor(), EventFilter::new(), true, none)
                .is_ok()
        );
    }
}
