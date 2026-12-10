//! Run logs: the `tracing` layer that records the events of an attempt's span, and the
//! per-attempt sink that cleans, bounds and redacts every line.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use jiff::Timestamp;
use taskfab_api::{LogField, LogLevel, LogRecord, RunId, limits, secrets, text};
use tokio::sync::Notify;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::Context;
use tracing_subscriber::registry::LookupSpan;

use crate::clock::Clock;

/// The name of the span field that ties an attempt's span to its sink.
pub(crate) const SINK_FIELD: &str = "taskfab.sink";

/// The per-attempt bounds of logs.
#[derive(Debug, Clone, Copy)]
pub(crate) struct LogLimits {
    pub(crate) lines: u64,
    pub(crate) bytes: usize,
}

#[derive(Debug, Default)]
struct SinkState {
    next_line: u64,
    bytes: usize,
    dropped: u64,
    pending: Vec<LogRecord>,
    closed: bool,
}

/// Where the lines of one attempt go before the engine writes them.
#[derive(Debug)]
pub(crate) struct AttemptLog {
    pub(crate) run: RunId,
    pub(crate) attempt: u32,
    limits: LogLimits,
    secrets: Vec<String>,
    state: Mutex<SinkState>,
    pub(crate) notify: Notify,
    key: u64,
    clock: Arc<dyn Clock>,
}

fn sinks() -> &'static Mutex<HashMap<u64, Weak<AttemptLog>>> {
    static SINKS: OnceLock<Mutex<HashMap<u64, Weak<AttemptLog>>>> = OnceLock::new();
    SINKS.get_or_init(Default::default)
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Cleans a log text: like `text::clean_text`, without a cut.
fn clean(s: &str) -> String {
    text::clean_text(s, usize::MAX)
}

impl AttemptLog {
    pub(crate) fn new(
        run: RunId,
        attempt: u32,
        limits: LogLimits,
        secrets: Vec<String>,
        clock: Arc<dyn Clock>,
    ) -> Arc<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let key = NEXT.fetch_add(1, Ordering::Relaxed);
        let sink = Arc::new(Self {
            run,
            attempt,
            limits,
            secrets,
            state: Mutex::new(SinkState::default()),
            notify: Notify::new(),
            key,
            clock,
        });
        lock(sinks()).insert(key, Arc::downgrade(&sink));
        sink
    }

    /// The current time on the engine's clock.
    pub(crate) fn now(&self) -> Timestamp {
        self.clock.now()
    }

    /// The key recorded in the attempt's span.
    pub(crate) fn key(&self) -> u64 {
        self.key
    }

    /// Records one message, split on line breaks, cleaned, redacted and bounded.
    pub(crate) fn push(
        &self,
        level: LogLevel,
        target: &str,
        message: &str,
        fields: Vec<(String, String)>,
        time: Timestamp,
    ) {
        let redact = |s: &str| secrets::redact(s, &self.secrets);
        let mut target = redact(&clean(target));
        text::truncate_string(&mut target, limits::LOG_TARGET_BYTES);
        let mut values = 0;
        let mut cut = false;
        let mut kept = Vec::new();
        for (name, value) in fields.into_iter() {
            if kept.len() >= limits::LOG_FIELDS {
                cut = true;
                break;
            }
            let mut name = clean(&name);
            text::truncate_string(&mut name, limits::LOG_FIELD_NAME_BYTES);
            let mut value = redact(&clean(&value));
            let room = limits::LOG_FIELD_VALUES_BYTES.saturating_sub(values);
            if value.len() > room {
                text::truncate_string(&mut value, room);
                cut = true;
            }
            values += value.len();
            kept.push(LogField { name, value });
        }
        if cut {
            kept.push(LogField {
                name: "taskfab.fields_cut".to_owned(),
                value: "true".to_owned(),
            });
        }
        let cleaned = redact(&clean(message));
        let mut state = lock(&self.state);
        if state.closed {
            return;
        }
        for line in cleaned.split('\n') {
            let mut line = line.to_owned();
            if line.len() > limits::LOG_LINE_BYTES {
                text::truncate_string(&mut line, limits::LOG_LINE_BYTES - 12);
                line.push_str(" [cut]");
            }
            if state.next_line >= self.limits.lines || state.bytes + line.len() > self.limits.bytes
            {
                state.dropped += 1;
                continue;
            }
            state.next_line += 1;
            state.bytes += line.len();
            let record = LogRecord::new(
                self.attempt,
                state.next_line,
                level,
                target.clone(),
                line,
                kept.clone(),
                time,
            );
            state.pending.push(record);
        }
        drop(state);
        self.notify.notify_one();
    }

    /// Takes the lines waiting to be written.
    pub(crate) fn take(&self) -> Vec<LogRecord> {
        std::mem::take(&mut lock(&self.state).pending)
    }

    /// Closes the sink: later lines are ignored; returns the last lines, with a record of
    /// the lines dropped beyond the limits.
    pub(crate) fn close(&self, time: Timestamp) -> Vec<LogRecord> {
        let mut state = lock(&self.state);
        state.closed = true;
        let mut lines = std::mem::take(&mut state.pending);
        if state.dropped > 0 {
            state.next_line += 1;
            lines.push(LogRecord::new(
                self.attempt,
                state.next_line,
                LogLevel::Warn,
                "taskfab",
                format!(
                    "{} log lines dropped: the attempt reached its log limit",
                    state.dropped
                ),
                Vec::new(),
                time,
            ));
        }
        lock(sinks()).remove(&self.key);
        lines
    }
}

impl Drop for AttemptLog {
    fn drop(&mut self) {
        lock(sinks()).remove(&self.key);
    }
}

/// The `tracing` layer that records, as logs of a run, the events raised inside the span
/// of one of its attempts (directly, or in a child span or a task that inherits it).
///
/// One layer serves every engine of the process: add it once to the application's
/// subscriber.
#[derive(Debug, Default, Clone)]
pub struct EngineLayer {
    _private: (),
}

impl EngineLayer {
    /// The layer.
    pub fn new() -> Self {
        Self::default()
    }
}

struct SinkRef(Arc<AttemptLog>);

#[derive(Default)]
struct KeyVisitor(Option<u64>);

impl Visit for KeyVisitor {
    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == SINK_FIELD {
            self.0 = Some(value);
        }
    }

    fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}
}

#[derive(Default)]
struct EventVisitor {
    message: String,
    fields: Vec<(String, String)>,
}

impl Visit for EventVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message.push_str(value);
        } else {
            self.fields
                .push((field.name().to_owned(), value.to_owned()));
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            let _ = write!(self.message, "{value:?}");
        } else {
            self.fields
                .push((field.name().to_owned(), format!("{value:?}")));
        }
    }
}

fn level_of(level: &tracing::Level) -> LogLevel {
    match *level {
        tracing::Level::TRACE => LogLevel::Trace,
        tracing::Level::DEBUG => LogLevel::Debug,
        tracing::Level::INFO => LogLevel::Info,
        tracing::Level::WARN => LogLevel::Warn,
        tracing::Level::ERROR => LogLevel::Error,
    }
}

impl<S> tracing_subscriber::Layer<S> for EngineLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let mut visitor = KeyVisitor::default();
        attrs.record(&mut visitor);
        let Some(key) = visitor.0 else {
            return;
        };
        let sink = lock(sinks()).get(&key).and_then(Weak::upgrade);
        if let (Some(sink), Some(span)) = (sink, ctx.span(id)) {
            span.extensions_mut().insert(SinkRef(sink));
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let Some(scope) = ctx.event_scope(event) else {
            return;
        };
        for span in scope {
            let sink = span.extensions().get::<SinkRef>().map(|s| s.0.clone());
            if let Some(sink) = sink {
                let mut visitor = EventVisitor::default();
                event.record(&mut visitor);
                let meta = event.metadata();
                sink.push(
                    level_of(meta.level()),
                    meta.target(),
                    &visitor.message,
                    visitor.fields,
                    sink.now(),
                );
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing_subscriber::layer::SubscriberExt;

    fn sink(lines: u64) -> Arc<AttemptLog> {
        AttemptLog::new(
            RunId::generate(),
            1,
            LogLimits {
                lines,
                bytes: 1 << 20,
            },
            vec!["hunter2hunter2".to_owned(), "short".to_owned()],
            Arc::new(crate::clock::TestClock::at_default()),
        )
    }

    #[test]
    fn lines_are_split_cleaned_redacted_and_bounded() {
        let s = sink(3);
        s.push(
            LogLevel::Info,
            "app",
            "one\r\ntwo\u{1b}[31m\tthree hunter2hunter2 short",
            Vec::new(),
            Timestamp::UNIX_EPOCH,
        );
        s.push(
            LogLevel::Info,
            "app",
            "four\nfive",
            Vec::new(),
            Timestamp::UNIX_EPOCH,
        );
        let lines = s.take();
        let messages: Vec<_> = lines.iter().map(|r| r.message.as_str()).collect();
        assert_eq!(messages, ["one", "two\u{fffd}[31m three *** short", "four"]);
        assert_eq!(lines.iter().map(|r| r.line).collect::<Vec<_>>(), [1, 2, 3]);
        let last = s.close(Timestamp::UNIX_EPOCH);
        assert_eq!(last.len(), 1);
        assert_eq!(last[0].line, 4);
        assert!(last[0].message.starts_with("1 log lines dropped"));
    }

    #[test]
    fn a_long_line_is_cut_on_a_character_boundary() {
        let s = sink(10);
        let long = "\u{7}".repeat(limits::LOG_LINE_BYTES);
        s.push(
            LogLevel::Info,
            "app",
            &long,
            Vec::new(),
            Timestamp::UNIX_EPOCH,
        );
        let line = &s.take()[0].message;
        assert!(line.len() <= limits::LOG_LINE_BYTES);
        assert!(line.ends_with(" [cut]"));
    }

    #[test]
    fn events_in_the_attempt_span_reach_the_sink() {
        let s = sink(10);
        let subscriber = tracing_subscriber::registry().with(EngineLayer::new());
        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!("attempt", taskfab.sink = s.key());
            tracing::info!("outside");
            span.in_scope(|| {
                let child = tracing::debug_span!("child");
                child.in_scope(|| tracing::warn!(rows = 3, "inside"));
            });
        });
        let lines = s.take();
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0].message, "inside");
        assert_eq!(lines[0].level, LogLevel::Warn);
        assert_eq!(lines[0].fields[0].value, "3");
    }
}
