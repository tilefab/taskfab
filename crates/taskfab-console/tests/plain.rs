//! Plain mode (CLIENT §3.9): a scripted engine written as text and JSON Lines, compared with
//! golden files and checked against the JSON Schema; an engine in process journaled to a
//! file; the `error` record of a refused call and of a failed connection.
//!
//! The golden files are in `tests/golden/`; run with `TASKFAB_BLESS=1` to write them again.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on any unexpected value"
)]

use std::collections::VecDeque;
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use taskfab_api::async_trait::async_trait;
use taskfab_api::{
    ApiError, ApiResult, CallContext, Catalogue, Cursor, EngineApi, Event, EventFilter, EventKind,
    EventStream, Info, LogLevel, LogRecord, Page, PageRequest, Run, RunFilter, RunId, RunSummary,
    Schedule, ScheduleRef, ScheduleSpec, ScheduleSummary, ScheduleUpdate, ShutdownMode, Snapshot,
    StreamItem, SubmitOptions, TaskName, TriggerOutcome,
};
use taskfab_console::{
    ConnectionError, ConnectionErrorKind, ConnectionState, Console, PlainError, PlainFormat,
    PlainOptions,
};
use taskfab_core::{Engine, EngineLayer, Output, RunContext, TaskError, TaskHandler, TaskSpec};
use tokio::sync::watch;

// ---------------------------------------------------------------------------------------
// A scripted engine

const A: &str = "0190f1a2-0000-7000-8000-00000000000a";
const B: &str = "0190f1a2-0000-7000-8000-00000000000b";
const RUN: &str = "0190f1a2-0000-7000-8000-0000000091bd";
const SCHEDULE: &str = "0190f1a2-0000-7000-8000-00000000c0de";

fn from<T: DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

fn info(instance: &str) -> Value {
    json!({
        "name": "reports", "engine_version": "1.0.0", "api_version": "1.0.0",
        "instance": instance, "state": "running", "catalogue_version": "c1",
        "limits": {
            "max_params_bytes": 65536, "max_waiting_runs": 10000,
            "max_finished_runs_in_snapshot": 1000, "max_run_page_size": 500,
            "max_log_page_lines": 1000
        },
        "capabilities": [], "caller": {"identity": "journal", "roles": ["observer"]}
    })
}

fn run(state: &str) -> Value {
    let mut run = json!({
        "id": RUN, "task": "reports", "actor": "cron", "origin": "request",
        "priority": "normal", "state": state, "attempt": 1, "consumed_attempts": 0,
        "created": "2026-12-08T12:04:00Z", "started": "2026-12-08T12:04:01Z"
    });
    if state == "succeeded" {
        run["consumed_attempts"] = json!(1);
        run["finished"] = json!("2026-12-08T12:04:07.25Z");
        run["output_summary"] = json!("42 pages");
    }
    run
}

fn schedule() -> Value {
    json!({
        "id": SCHEDULE, "name": "nightly", "kind": "runtime", "task": "reports",
        "trigger": {"cron": {"expression": "0 2 * * *", "time_zone": "Europe/Paris"}},
        "misfire": {"fire_all": {"max": 3}}, "overlap": "skip", "jitter": "1.5s",
        "enabled": true, "state": "active", "next_fires": ["2026-12-09T01:00:00Z"],
        "created": "2026-12-01T00:00:00Z", "created_by": "admin",
        "updated": "2026-12-01T00:00:00Z", "updated_by": "admin"
    })
}

fn snapshot(instance: &str, seq: u64, active: Vec<Value>, schedules: Vec<Value>) -> Snapshot {
    from(json!({
        "info": info(instance), "active_runs": active, "schedules": schedules,
        "finished_runs": [], "cursor": {"instance": instance, "seq": seq.to_string()}
    }))
}

fn event(instance: &str, seq: u64, time: &str, kind: &str, payload: Value) -> StreamItem {
    StreamItem::Event(from::<Event>(json!({
        "v": 1, "seq": seq.to_string(), "prev_seq": (seq - 1).to_string(),
        "instance": instance, "time": time, "kind": kind, "payload": payload
    })))
}

type Answer = ApiResult<Vec<ApiResult<StreamItem>>>;

/// An engine that answers `snapshot` and `subscribe` from a script, and records the cursors
/// it was asked to subscribe from.
#[derive(Default)]
struct Scripted {
    snapshots: Mutex<VecDeque<ApiResult<Snapshot>>>,
    subscriptions: Mutex<VecDeque<Answer>>,
    cursors: Mutex<Vec<Cursor>>,
    filters: Mutex<Vec<EventFilter>>,
}

impl Scripted {
    fn new(snapshots: Vec<ApiResult<Snapshot>>, subscriptions: Vec<Answer>) -> Arc<Self> {
        Arc::new(Self {
            snapshots: Mutex::new(snapshots.into()),
            subscriptions: Mutex::new(subscriptions.into()),
            ..Self::default()
        })
    }
}

fn not_scripted() -> ApiError {
    ApiError::ShuttingDown
}

#[async_trait]
impl EngineApi for Scripted {
    async fn info(&self, _: &CallContext) -> ApiResult<Info> {
        Err(not_scripted())
    }
    async fn catalogue(&self, _: &CallContext) -> ApiResult<Catalogue> {
        Err(not_scripted())
    }
    async fn submit(
        &self,
        _: &CallContext,
        _: &TaskName,
        _: Value,
        _: SubmitOptions,
    ) -> ApiResult<RunId> {
        Err(not_scripted())
    }
    async fn cancel(&self, _: &CallContext, _: RunId, _: Option<String>) -> ApiResult<()> {
        Err(not_scripted())
    }
    async fn get_run(&self, _: &CallContext, _: RunId) -> ApiResult<Run> {
        Err(not_scripted())
    }
    async fn list_runs(
        &self,
        _: &CallContext,
        _: RunFilter,
        _: PageRequest,
    ) -> ApiResult<Page<RunSummary>> {
        Err(not_scripted())
    }
    async fn run_logs(
        &self,
        _: &CallContext,
        _: RunId,
        _: u32,
        _: PageRequest,
    ) -> ApiResult<Page<LogRecord>> {
        Err(not_scripted())
    }
    async fn wait(&self, _: &CallContext, _: RunId, _: Duration) -> ApiResult<Run> {
        Err(not_scripted())
    }
    async fn list_schedules(&self, _: &CallContext) -> ApiResult<Vec<ScheduleSummary>> {
        Err(not_scripted())
    }
    async fn get_schedule(&self, _: &CallContext, _: &ScheduleRef) -> ApiResult<Schedule> {
        Err(not_scripted())
    }
    async fn create_schedule(&self, _: &CallContext, _: ScheduleSpec) -> ApiResult<Schedule> {
        Err(not_scripted())
    }
    async fn update_schedule(
        &self,
        _: &CallContext,
        _: &ScheduleRef,
        _: ScheduleUpdate,
    ) -> ApiResult<Schedule> {
        Err(not_scripted())
    }
    async fn delete_schedule(&self, _: &CallContext, _: &ScheduleRef) -> ApiResult<()> {
        Err(not_scripted())
    }
    async fn pause_schedule(&self, _: &CallContext, _: &ScheduleRef) -> ApiResult<Schedule> {
        Err(not_scripted())
    }
    async fn resume_schedule(&self, _: &CallContext, _: &ScheduleRef) -> ApiResult<Schedule> {
        Err(not_scripted())
    }
    async fn trigger_schedule(
        &self,
        _: &CallContext,
        _: &ScheduleRef,
    ) -> ApiResult<TriggerOutcome> {
        Err(not_scripted())
    }
    async fn snapshot(&self, _: &CallContext, _: u32) -> ApiResult<Snapshot> {
        self.snapshots
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Err(not_scripted()))
    }
    async fn subscribe(
        &self,
        _: &CallContext,
        from: Cursor,
        filter: EventFilter,
    ) -> ApiResult<EventStream> {
        self.cursors.lock().unwrap().push(from);
        self.filters.lock().unwrap().push(filter);
        let answer = self
            .subscriptions
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Err(not_scripted()))?;
        Ok(Box::pin(tokio_stream::iter(answer)))
    }
    async fn shutdown(&self, _: &CallContext, _: ShutdownMode) -> ApiResult<()> {
        Err(not_scripted())
    }
}

/// The script: a subscription that writes a run's start, a log line holding control
/// characters, its end, a heartbeat and a loss; a resubscription refused with
/// `ResyncRequired`; then a restarted engine that skips a fire, removes a schedule and
/// stops.
fn script() -> Arc<Scripted> {
    let log = json!({
        "run_id": RUN,
        "record": {
            "attempt": 1, "line": "1", "level": "warn", "target": "reports",
            "message": "slow\u{9b}disk\u{202e}x\nend",
            "fields": [{"name": "disk", "value": "sda"}],
            "time": "2026-12-08T12:04:03.5Z"
        }
    });
    let mut skipped = schedule();
    skipped["last_fire"] = json!("2026-12-08T01:00:00Z");
    Scripted::new(
        vec![
            Ok(snapshot(A, 10, vec![run("queued")], vec![schedule()])),
            Ok(snapshot(B, 3, Vec::new(), vec![schedule()])),
        ],
        vec![
            Ok(vec![
                Ok(event(
                    A,
                    11,
                    "2026-12-08T12:04:01Z",
                    "run_started",
                    json!({"attempt": 1, "run": run("running")}),
                )),
                Ok(StreamItem::Heartbeat {
                    seq: 13,
                    prev_seq: 11,
                }),
                Ok(event(A, 14, "2026-12-08T12:04:03.5Z", "run_log", log)),
                Ok(event(
                    A,
                    15,
                    "2026-12-08T12:04:07.25Z",
                    "run_finished",
                    json!({"state": "succeeded", "output_summary": "42 pages", "run": run("succeeded")}),
                )),
                Ok(StreamItem::Lagged {
                    missed_from_seq: 16,
                }),
            ]),
            Err(ApiError::ResyncRequired),
            Ok(vec![
                Ok(event(
                    B,
                    4,
                    "2026-12-08T13:00:00Z",
                    "schedule_fired",
                    json!({"schedule_id": SCHEDULE, "skipped": "overlap", "summary": skipped}),
                )),
                Ok(event(
                    B,
                    5,
                    "2026-12-08T13:00:01Z",
                    "schedule_removed",
                    json!({"schedule_id": SCHEDULE}),
                )),
                Ok(event(
                    B,
                    6,
                    "2026-12-08T13:00:02Z",
                    "engine_state",
                    json!({"state": "stopped"}),
                )),
            ]),
        ],
    )
}

// ---------------------------------------------------------------------------------------
// Helpers

/// A writer into memory that tests can read.
#[derive(Clone, Default)]
struct Buffer(Arc<Mutex<Vec<u8>>>);

impl Write for Buffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Buffer {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

/// A writer that fails at once.
struct Broken;

impl Write for Broken {
    fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
        Err(std::io::Error::other("disk full"))
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn schema() -> &'static jsonschema::Validator {
    static SCHEMA: OnceLock<jsonschema::Validator> = OnceLock::new();
    SCHEMA.get_or_init(|| {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("schema/jsonl-v1.schema.json");
        let schema: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        jsonschema::validator_for(&schema).unwrap()
    })
}

/// Checks every line of a journal against the JSON Schema, and returns them parsed.
fn checked(jsonl: &str) -> Vec<Value> {
    jsonl
        .lines()
        .map(|line| {
            let value: Value = serde_json::from_str(line).unwrap();
            let errors: Vec<String> = schema()
                .iter_errors(&value)
                .map(|e| e.to_string())
                .collect();
            assert!(errors.is_empty(), "{line}\n{errors:#?}");
            value
        })
        .collect()
}

/// The times the console sets when it writes a record, replaced so that a golden file
/// does not change from one run to the next.
fn normalized_jsonl(jsonl: &str) -> String {
    let mut out = String::new();
    for (line, value) in jsonl.lines().zip(checked(jsonl)) {
        let mut line = line.to_owned();
        if matches!(value["kind"].as_str(), Some("start" | "gap" | "error")) {
            let time = format!("\"time\":\"{}\"", value["time"].as_str().unwrap());
            line = line.replacen(&time, "\"time\":\"<now>\"", 1);
        }
        out.push_str(&line);
        out.push('\n');
    }
    out
}

fn normalized_text(text: &str) -> String {
    let mut out = String::new();
    for line in text.lines() {
        let (time, rest) = line.split_at(20);
        if rest.starts_with("  start  ")
            || rest.starts_with("  gap ")
            || rest.starts_with("  error  ")
        {
            out.push_str("<now>");
        } else {
            out.push_str(time);
        }
        out.push_str(rest);
        out.push('\n');
    }
    out
}

fn golden(name: &str, actual: &str) {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden")
        .join(name);
    if std::env::var_os("TASKFAB_BLESS").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, actual).unwrap();
        return;
    }
    let expected = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("{}: {e} (run with TASKFAB_BLESS=1)", path.display()));
    assert_eq!(actual, expected, "{} differs", path.display());
}

async fn journal(
    api: Arc<dyn EngineApi>,
    options: PlainOptions,
) -> (Result<(), PlainError>, String) {
    let buffer = Buffer::default();
    let result = tokio::time::timeout(
        Duration::from_secs(20),
        Console::plain(api, buffer.clone(), options),
    )
    .await
    .expect("the journal did not end");
    (result, buffer.text())
}

// ---------------------------------------------------------------------------------------
// Tests

#[tokio::test]
async fn a_scripted_engine_in_json_lines() {
    let engine = script();
    let options = PlainOptions::default()
        .format(PlainFormat::Jsonl)
        .logs(LogLevel::Info);
    let (result, jsonl) = journal(engine.clone(), options).await;
    result.unwrap();
    golden("plain.jsonl", &normalized_jsonl(&jsonl));
    // A gap is always written, with its cursors; a heartbeat never is.
    let lines = checked(&jsonl);
    assert_eq!(lines[0]["kind"], "start");
    assert_eq!(lines[0]["cursor"], json!({"instance": A, "seq": "10"}));
    let gaps: Vec<&Value> = lines.iter().filter(|l| l["kind"] == "gap").collect();
    assert_eq!(gaps.len(), 2, "{jsonl}");
    assert_eq!(gaps[0]["reason"], "lagged");
    assert_eq!(gaps[0]["last_seq"], "15");
    assert_eq!(gaps[0]["missed_from_seq"], "16");
    assert_eq!(gaps[0]["resumed_at"], json!({"instance": A, "seq": "15"}));
    assert_eq!(gaps[1]["reason"], "resync");
    assert_eq!(gaps[1]["instance"], A);
    assert_eq!(gaps[1]["last_seq"], "15");
    assert_eq!(gaps[1]["resumed_at"], json!({"instance": B, "seq": "3"}));
    assert!(!jsonl.contains("heartbeat"), "{jsonl}");
    // The log line is written as received, escaped by JSON.
    let log = lines.iter().find(|l| l["kind"] == "run_log").unwrap();
    assert_eq!(
        log["payload"]["record"]["message"],
        "slow\u{9b}disk\u{202e}x\nend"
    );
    // Resubscribed from the heartbeat's position, then from the new snapshot.
    let cursors = engine.cursors.lock().unwrap().clone();
    let seqs: Vec<(String, u64)> = cursors
        .iter()
        .map(|c| (c.instance.to_string(), c.seq))
        .collect();
    assert_eq!(
        seqs,
        vec![(A.to_owned(), 10), (A.to_owned(), 15), (B.to_owned(), 3)]
    );
    // State events and logs at the chosen level, never progress.
    let filter = engine.filters.lock().unwrap()[0].clone();
    assert!(filter.kinds.contains(&EventKind::RunLog));
    assert!(!filter.kinds.contains(&EventKind::RunProgress));
    assert_eq!(filter.min_log_level, Some(LogLevel::Info));
}

#[tokio::test]
async fn a_scripted_engine_in_text() {
    let (result, text) = journal(script(), PlainOptions::default().logs(LogLevel::Info)).await;
    result.unwrap();
    golden("plain.txt", &normalized_text(&text));
    // Cleaned on one line: controls and the bidirectional override removed, the line
    // break shown as `↵`.
    assert!(text.contains("slowdiskx↵end disk=sda"), "{text}");
    // A removed schedule is named.
    assert!(text.contains("schedule nightly removed"), "{text}");
}

#[tokio::test]
async fn without_logs_the_journal_asks_for_none() {
    let engine = script();
    let (result, text) = journal(engine.clone(), PlainOptions::default()).await;
    result.unwrap();
    let filter = engine.filters.lock().unwrap()[0].clone();
    assert!(!filter.kinds.contains(&EventKind::RunLog), "{filter:?}");
    assert!(text.contains("finished"), "{text}");
}

#[tokio::test]
async fn a_refused_call_ends_the_journal_with_an_error_record() {
    let engine = Scripted::new(
        vec![Ok(snapshot(A, 10, Vec::new(), Vec::new()))],
        vec![Err(ApiError::PermissionDenied {
            message: "no role".to_owned(),
        })],
    );
    let options = PlainOptions::default().format(PlainFormat::Jsonl);
    let (result, jsonl) = journal(engine, options).await;
    assert!(
        matches!(
            result,
            Err(PlainError::Engine(ApiError::PermissionDenied { .. }))
        ),
        "{result:?}"
    );
    let lines = checked(&jsonl);
    let last = lines.last().unwrap();
    assert_eq!(last["kind"], "error");
    assert_eq!(last["code"], "permission_denied");
}

#[tokio::test]
async fn a_failed_connection_ends_the_journal_with_its_kind() {
    let engine = Scripted::new(
        vec![Ok(snapshot(A, 10, Vec::new(), Vec::new()))],
        vec![Err(ApiError::unavailable("connection lost"))],
    );
    let (tx, rx) = watch::channel(ConnectionState::Connecting);
    tx.send_replace(ConnectionState::Failed {
        error: ConnectionError::new(ConnectionErrorKind::Unauthenticated, "token refused"),
    });
    let options = PlainOptions::default()
        .format(PlainFormat::Jsonl)
        .connection(rx);
    let (result, jsonl) = journal(engine, options).await;
    assert!(
        matches!(&result, Err(PlainError::Connection(e)) if e.kind == ConnectionErrorKind::Unauthenticated),
        "{result:?}"
    );
    let lines = checked(&jsonl);
    let last = lines.last().unwrap();
    assert_eq!(last["code"], "connection");
    assert_eq!(last["connection"], "unauthenticated");

    // The same in text.
    let engine = Scripted::new(
        vec![Ok(snapshot(A, 10, Vec::new(), Vec::new()))],
        vec![Err(ApiError::unavailable("connection lost"))],
    );
    let (_tx2, rx) = watch::channel(ConnectionState::Failed {
        error: ConnectionError::new(ConnectionErrorKind::Other, "gone"),
    });
    let (_, text) = journal(engine, PlainOptions::default().connection(rx)).await;
    assert!(
        text.lines()
            .last()
            .unwrap()
            .contains("  error  connection: "),
        "{text}"
    );
}

#[tokio::test]
async fn a_write_error_ends_the_journal() {
    let result = tokio::time::timeout(
        Duration::from_secs(20),
        Console::plain(script(), Broken, PlainOptions::default()),
    )
    .await
    .unwrap();
    assert!(matches!(result, Err(PlainError::Write(_))), "{result:?}");
}

// ---------------------------------------------------------------------------------------
// An engine in process

struct Report;
#[async_trait]
impl TaskHandler for Report {
    async fn run(&self, ctx: RunContext, _: Value) -> Result<Output, TaskError> {
        ctx.progress(Some(0.5), Some("halfway".to_owned()));
        tracing::info!(pages = 42, "rendered");
        tracing::debug!("not journaled");
        Ok(Output::summary("42 pages"))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_engine_in_process_journaled_to_a_file() {
    use tracing_subscriber::layer::SubscriberExt;
    let _ = tracing::subscriber::set_global_default(
        tracing_subscriber::registry().with(EngineLayer::new()),
    );
    let engine = Engine::builder()
        .name("reports")
        .task(TaskSpec::new("report", Report))
        .build()
        .unwrap();
    engine.start().await.unwrap();
    let api = engine.api();
    let path = std::env::temp_dir().join(format!("taskfab-journal-{}.jsonl", std::process::id()));
    let file = std::fs::File::create(&path).unwrap();
    let journal = tokio::spawn(Console::plain(
        api.clone(),
        file,
        PlainOptions::default()
            .format(PlainFormat::Jsonl)
            .logs(LogLevel::Info),
    ));
    // Let the journal subscribe before the run.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let cx = CallContext::local("tester").unwrap();
    let task: TaskName = "report".parse().unwrap();
    let run = api
        .submit(&cx, &task, json!({}), SubmitOptions::new())
        .await
        .unwrap();
    api.wait(&cx, run, Duration::from_secs(5)).await.unwrap();
    api.shutdown(
        &cx,
        ShutdownMode::Drain {
            grace: Duration::from_secs(5),
        },
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), journal)
        .await
        .expect("the journal did not end with the engine")
        .unwrap()
        .unwrap();

    let jsonl = std::fs::read_to_string(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    let lines = checked(&jsonl);
    let kinds: Vec<&str> = lines.iter().map(|l| l["kind"].as_str().unwrap()).collect();
    assert_eq!(kinds[0], "start", "{jsonl}");
    for kind in [
        "run_queued",
        "run_started",
        "run_log",
        "run_finished",
        "engine_state",
    ] {
        assert!(kinds.contains(&kind), "no {kind} in {jsonl}");
    }
    assert!(!kinds.contains(&"run_progress"), "{jsonl}");
    assert!(!jsonl.contains("not journaled"), "{jsonl}");
    assert_eq!(lines.last().unwrap()["payload"]["state"], "stopped");
}
