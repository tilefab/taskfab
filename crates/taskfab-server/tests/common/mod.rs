//! What the server tests share: a fake engine that records its calls, tokens and roles for
//! each role, an audit sink in memory, and clients over every transport.

#![allow(
    dead_code,
    unreachable_pub,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers, each test file uses a part of them"
)]

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use taskfab_api::async_trait::async_trait;
use taskfab_api::jiff::Timestamp;
use taskfab_api::{
    ApiError, ApiResult, CallContext, Caller, Catalogue, Cursor, EngineApi, EngineInstance,
    EngineState, Event, EventFilter, EventPayload, EventStream, ExecutionPolicy, Info, Limits,
    LogField, LogLevel, LogRecord, MisfirePolicy, Origin, OverlapPolicy, Page, PageRequest,
    Priority, Run, RunFilter, RunId, RunState, RunSummary, Schedule, ScheduleId, ScheduleKind,
    ScheduleRef, ScheduleSpec, ScheduleSummary, ScheduleUpdate, ShutdownMode, Snapshot, StreamItem,
    SubmitOptions, TaskEntry, TaskName, Trigger, TriggerOutcome, Violation,
};
use taskfab_protocol::pb;
use taskfab_protocol::pb::engine_client::EngineClient;
use taskfab_server::{
    AuditRecord, AuditSink, Role, RoleMap, Server, ServerHandle, ServerLimits, TokenStore,
    generate_token,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, Endpoint, Uri};

/// The secret parameter of the task `deploy`.
pub const SECRET: &str = "hunter2-very-secret";

/// The size of one log line of the fake engine.
pub const LOG_LINE_BYTES: usize = 16 * 1024;

/// An engine that answers every call with fixed values and records what it was asked.
pub struct Fake {
    pub instance: EngineInstance,
    pub run: RunId,
    pub schedule: ScheduleId,
    /// `(method, actor, detail)` of every call.
    calls: Mutex<Vec<(String, String, String)>>,
    /// The senders of the open subscriptions.
    pub subscribers: Mutex<Vec<mpsc::Sender<ApiResult<StreamItem>>>>,
    /// Finished runs in a snapshot.
    pub finished_runs: usize,
}

impl Fake {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            instance: EngineInstance::generate(),
            run: RunId::generate(),
            schedule: ScheduleId::generate(),
            calls: Mutex::new(Vec::new()),
            subscribers: Mutex::new(Vec::new()),
            finished_runs: 400,
        })
    }

    fn record(&self, cx: &CallContext, method: &str, detail: impl Into<String>) {
        assert!(
            cx.via_transport(),
            "the server forwards calls as remote calls"
        );
        self.calls
            .lock()
            .unwrap()
            .push((method.to_owned(), cx.actor().to_owned(), detail.into()));
    }

    /// The calls so far, `(method, actor, detail)`.
    pub fn calls(&self) -> Vec<(String, String, String)> {
        self.calls.lock().unwrap().clone()
    }

    /// The calls of `method`, `(actor, detail)`.
    pub fn calls_of(&self, method: &str) -> Vec<(String, String)> {
        self.calls()
            .into_iter()
            .filter(|(m, _, _)| m == method)
            .map(|(_, a, d)| (a, d))
            .collect()
    }

    pub fn forget_calls(&self) {
        self.calls.lock().unwrap().clear();
    }

    fn info(&self) -> Info {
        Info::new(
            "fake",
            "0.0.0",
            self.instance,
            EngineState::Running,
            "catalogue-1",
            Limits::new(65_536, 10_000, 1_000, 500, 1_000),
            vec!["schedules".to_owned()],
            Caller::new("engine-side", vec![]),
        )
    }

    pub fn deploy_run(&self) -> Run {
        Run::queued(
            self.run,
            "deploy".parse().unwrap(),
            json!({"password": SECRET, "region": "eu"}),
            "token:operator",
            Origin::Request,
            Priority::Normal,
            Timestamp::now(),
        )
    }

    fn summary(&self, task: &str) -> ScheduleSummary {
        ScheduleSummary::new(
            self.schedule,
            Some("nightly".parse().unwrap()),
            ScheduleKind::Runtime,
            task.parse().unwrap(),
            Trigger::every(Duration::from_secs(3600)),
            MisfirePolicy::Skip,
            OverlapPolicy::Skip,
            None,
            true,
            Timestamp::now(),
            "token:admin",
        )
    }

    fn schedule(&self) -> Schedule {
        Schedule::new(
            self.summary("deploy"),
            json!({"password": SECRET, "region": "eu"}),
        )
    }

    fn found(&self, schedule: &ScheduleRef) -> ApiResult<()> {
        match schedule {
            ScheduleRef::Id(id) if *id == self.schedule => Ok(()),
            ScheduleRef::Name(name) if name.as_str() == "nightly" => Ok(()),
            ScheduleRef::Name(name) if name.as_str() == "boom" => Err(ApiError::Internal {
                message: "the store is corrupt at /var/lib/secret-path".to_owned(),
            }),
            other => Err(ApiError::NotFound {
                target: format!("schedule {other}"),
            }),
        }
    }

    fn run_summary(&self, n: usize) -> RunSummary {
        let mut summary = RunSummary::new(
            RunId::generate(),
            "report".parse().unwrap(),
            "token:operator",
            Origin::Request,
            Priority::Normal,
            RunState::Succeeded,
            Timestamp::now(),
        );
        summary.output_summary = Some(format!("report number {n} with some text to fill it"));
        summary
    }

    /// Sends an event to every subscriber.
    pub async fn publish(&self, seq: u64) {
        let senders = self.subscribers.lock().unwrap().clone();
        for tx in senders {
            let event = Event::new(
                self.instance,
                seq,
                seq.saturating_sub(1),
                Timestamp::now(),
                EventPayload::EngineState {
                    state: EngineState::Running,
                },
            );
            let _ = tx.send(Ok(StreamItem::Event(event))).await;
        }
    }
}

#[async_trait]
impl EngineApi for Fake {
    async fn info(&self, cx: &CallContext) -> ApiResult<Info> {
        self.record(cx, "info", "");
        Ok(self.info())
    }

    async fn catalogue(&self, cx: &CallContext) -> ApiResult<Catalogue> {
        self.record(cx, "catalogue", "");
        let schema = json!({
            "type": "object",
            "properties": {
                "password": {"type": "string", "writeOnly": true},
                "region": {"type": "string"},
            },
        });
        Ok(Catalogue::new(
            "catalogue-1",
            vec![
                TaskEntry::new(
                    "deploy".parse().unwrap(),
                    "Deploys",
                    Some(schema),
                    ExecutionPolicy::default(),
                    vec!["prod".to_owned()],
                ),
                TaskEntry::new(
                    "report".parse().unwrap(),
                    "Reports",
                    None,
                    ExecutionPolicy::default(),
                    vec![],
                ),
            ],
        ))
    }

    async fn submit(
        &self,
        cx: &CallContext,
        task: &TaskName,
        params: Value,
        _options: SubmitOptions,
    ) -> ApiResult<RunId> {
        self.record(cx, "submit", format!("{task} {params}"));
        if params.get("fail").is_some() {
            let secret = params["password"].as_str().unwrap_or_default();
            return Err(ApiError::InvalidParams {
                violations: vec![Violation::new(
                    "/region",
                    format!("unknown region for password {secret}"),
                )],
            });
        }
        Ok(self.run)
    }

    async fn cancel(&self, cx: &CallContext, run: RunId, _reason: Option<String>) -> ApiResult<()> {
        self.record(cx, "cancel", run.to_string());
        Ok(())
    }

    async fn get_run(&self, cx: &CallContext, run: RunId) -> ApiResult<Run> {
        self.record(cx, "get_run", run.to_string());
        if run == self.run {
            Ok(self.deploy_run())
        } else {
            Err(ApiError::NotFound {
                target: format!("run {run}"),
            })
        }
    }

    async fn list_runs(
        &self,
        cx: &CallContext,
        _filter: RunFilter,
        page: PageRequest,
    ) -> ApiResult<Page<RunSummary>> {
        self.record(cx, "list_runs", format!("{:?}", page.page_size));
        Ok(Page::new(vec![self.run_summary(0)], None))
    }

    async fn run_logs(
        &self,
        cx: &CallContext,
        _run: RunId,
        attempt: u32,
        page: PageRequest,
    ) -> ApiResult<Page<LogRecord>> {
        let size = page.page_size.unwrap_or(100);
        self.record(cx, "run_logs", size.to_string());
        let records = (1..=u64::from(size))
            .map(|line| {
                LogRecord::new(
                    attempt,
                    line,
                    LogLevel::Info,
                    "fake",
                    "x".repeat(LOG_LINE_BYTES),
                    vec![LogField {
                        name: "k".to_owned(),
                        value: "v".to_owned(),
                    }],
                    Timestamp::now(),
                )
            })
            .collect();
        Ok(Page::new(records, Some(format!("after-{size}"))))
    }

    async fn wait(&self, cx: &CallContext, run: RunId, timeout: Duration) -> ApiResult<Run> {
        self.record(cx, "wait", format!("{}", timeout.as_secs()));
        if timeout >= Duration::from_secs(1) && timeout < Duration::from_secs(60) {
            // A slow call, to hold a call slot.
            tokio::time::sleep(timeout).await;
            return Err(ApiError::Timeout);
        }
        let mut found = self.deploy_run();
        found.id = run;
        Ok(found)
    }

    async fn list_schedules(&self, cx: &CallContext) -> ApiResult<Vec<ScheduleSummary>> {
        self.record(cx, "list_schedules", "");
        Ok(vec![self.summary("deploy")])
    }

    async fn get_schedule(&self, cx: &CallContext, schedule: &ScheduleRef) -> ApiResult<Schedule> {
        self.record(cx, "get_schedule", schedule.to_string());
        self.found(schedule)?;
        Ok(self.schedule())
    }

    async fn create_schedule(&self, cx: &CallContext, spec: ScheduleSpec) -> ApiResult<Schedule> {
        self.record(cx, "create_schedule", spec.params.to_string());
        let mut created = self.schedule();
        created.params = spec.params;
        Ok(created)
    }

    async fn update_schedule(
        &self,
        cx: &CallContext,
        schedule: &ScheduleRef,
        update: ScheduleUpdate,
    ) -> ApiResult<Schedule> {
        self.record(cx, "update_schedule", format!("{:?}", update.params));
        self.found(schedule)?;
        let mut updated = self.schedule();
        if let Some(params) = update.params {
            updated.params = params;
        }
        Ok(updated)
    }

    async fn delete_schedule(&self, cx: &CallContext, schedule: &ScheduleRef) -> ApiResult<()> {
        self.record(cx, "delete_schedule", schedule.to_string());
        self.found(schedule)
    }

    async fn pause_schedule(
        &self,
        cx: &CallContext,
        schedule: &ScheduleRef,
    ) -> ApiResult<Schedule> {
        self.record(cx, "pause_schedule", schedule.to_string());
        self.found(schedule)?;
        Ok(self.schedule())
    }

    async fn resume_schedule(
        &self,
        cx: &CallContext,
        schedule: &ScheduleRef,
    ) -> ApiResult<Schedule> {
        self.record(cx, "resume_schedule", schedule.to_string());
        self.found(schedule)?;
        Ok(self.schedule())
    }

    async fn trigger_schedule(
        &self,
        cx: &CallContext,
        schedule: &ScheduleRef,
    ) -> ApiResult<TriggerOutcome> {
        self.record(cx, "trigger_schedule", schedule.to_string());
        self.found(schedule)?;
        Ok(TriggerOutcome::Fired { run: self.run })
    }

    async fn snapshot(&self, cx: &CallContext, finished_runs: u32) -> ApiResult<Snapshot> {
        self.record(cx, "snapshot", finished_runs.to_string());
        Ok(Snapshot::new(
            self.info(),
            vec![],
            vec![self.summary("deploy")],
            (0..self.finished_runs)
                .map(|n| self.run_summary(n))
                .collect(),
            Cursor::new(self.instance, 42),
        ))
    }

    async fn subscribe(
        &self,
        cx: &CallContext,
        from: Cursor,
        _filter: EventFilter,
    ) -> ApiResult<EventStream> {
        self.record(cx, "subscribe", from.seq.to_string());
        let (tx, rx) = mpsc::channel(16);
        self.subscribers.lock().unwrap().push(tx);
        Ok(Box::pin(ReceiverStream::new(rx)))
    }

    async fn shutdown(&self, cx: &CallContext, mode: ShutdownMode) -> ApiResult<()> {
        self.record(cx, "shutdown", format!("{mode:?}"));
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------
// Tokens and roles

/// One token per role, and their tables.
pub struct Identities {
    pub observer: String,
    pub operator: String,
    pub admin: String,
    /// An operator restricted to the tasks tagged `prod`.
    pub restricted: String,
    /// A valid token without any role.
    pub nobody: String,
    /// `tokens.toml`.
    pub tokens_toml: String,
    /// `roles.toml`.
    pub roles_toml: String,
}

impl Identities {
    pub fn new() -> Self {
        let mut tokens_toml = String::new();
        let mut token = |name: &str| {
            let generated = generate_token(name, None).unwrap();
            tokens_toml.push_str(&generated.line);
            generated.token
        };
        let observer = token("observer");
        let operator = token("operator");
        let admin = token("admin");
        let restricted = token("restricted");
        let nobody = token("nobody");
        let roles_toml = r#"
[[roles]]
identity = "token:observer"
roles = ["observer"]

[[roles]]
identity = "token:operator"
roles = ["operator"]

[[roles]]
identity = "token:admin"
roles = ["admin"]

[[roles]]
identity = "token:restricted"
roles = ["observer"]

[[roles]]
identity = "token:restricted"
roles = ["operator"]
tasks = ["prod"]
"#
        .to_owned();
        Self {
            observer,
            operator,
            admin,
            restricted,
            nobody,
            tokens_toml,
            roles_toml,
        }
    }

    pub fn tokens(&self) -> TokenStore {
        TokenStore::from_toml(&self.tokens_toml).unwrap()
    }

    pub fn roles(&self) -> RoleMap {
        RoleMap::from_toml(&self.roles_toml).unwrap()
    }

    /// The token of `role`.
    pub fn of(&self, role: Role) -> &str {
        match role {
            Role::Observer => &self.observer,
            Role::Operator => &self.operator,
            _ => &self.admin,
        }
    }
}

// ---------------------------------------------------------------------------------------
// Audit

/// An audit sink that keeps its records.
#[derive(Clone, Default)]
pub struct Records(pub Arc<Mutex<Vec<AuditRecord>>>);

impl AuditSink for Records {
    fn record(&self, record: AuditRecord) {
        self.0.lock().unwrap().push(record);
    }
}

impl Records {
    /// The records so far, once the sink's queue has drained.
    pub async fn get(&self) -> Vec<AuditRecord> {
        tokio::time::sleep(Duration::from_millis(100)).await;
        self.0.lock().unwrap().clone()
    }
}

// ---------------------------------------------------------------------------------------
// Servers and clients

/// A server with an in-memory listener, the identities' tables, and an audit sink.
pub async fn memory_server(
    fake: &Arc<Fake>,
    ids: &Identities,
    limits: ServerLimits,
) -> (ServerHandle, Records) {
    let records = Records::default();
    let handle = Server::builder(Arc::clone(fake) as Arc<dyn EngineApi>)
        .listen_in_memory()
        .tokens(ids.tokens())
        .roles(ids.roles())
        .limits(limits)
        .audit_sink(records.clone())
        .build()
        .unwrap()
        .start()
        .await
        .unwrap();
    (handle, records)
}

/// A channel over one connection given by `connect`.
pub async fn channel_over<S>(stream: S) -> Channel
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin + 'static,
{
    let slot = Arc::new(Mutex::new(Some(stream)));
    Endpoint::from_static("http://taskfab.test")
        .connect_with_connector(tower::service_fn(move |_: Uri| {
            let stream = slot.lock().unwrap().take();
            async move {
                stream
                    .map(TokioIo::new)
                    .ok_or_else(|| std::io::Error::other("the test connection is used once"))
            }
        }))
        .await
        .unwrap()
}

/// A client over a new in-memory connection.
pub async fn memory_client(handle: &ServerHandle) -> EngineClient<Channel> {
    let stream = handle.connect_in_memory().await.unwrap();
    EngineClient::new(channel_over(stream).await)
}

/// `message` with the bearer token `token`.
pub fn with_token<T>(message: T, token: &str) -> tonic::Request<T> {
    let mut request = tonic::Request::new(message);
    request
        .metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    request
}

pub fn schedule_ref(name: &str) -> Option<pb::ScheduleRef> {
    Some(pb::ScheduleRef {
        schedule: Some(pb::schedule_ref::Schedule::Name(name.to_owned())),
    })
}

/// A new directory under the system's temporary directory, removed by the caller.
pub fn scratch(name: &str) -> PathBuf {
    let mut bytes = [0u8; 6];
    getrandom::fill(&mut bytes).unwrap();
    let suffix: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    let dir = std::env::temp_dir().join(format!("tfab-{name}-{suffix}"));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Writes `text` to `path` with mode `0600`.
pub fn write_private(path: &Path, text: &str) {
    std::fs::write(path, text).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}

/// A valid request for each RPC, sent with `token`: `Ok` when the server accepted it
/// (for a stream, when it answered with its first message or opened it).
pub async fn invoke(
    client: &mut EngineClient<Channel>,
    rpc: taskfab_server::Rpc,
    token: &str,
    fake: &Fake,
) -> Result<(), tonic::Status> {
    use taskfab_server::Rpc;
    let run = fake.run.to_string();
    match rpc {
        Rpc::GetInfo => client
            .get_info(with_token(pb::GetInfoRequest {}, token))
            .await
            .map(drop),
        Rpc::GetCatalogue => client
            .get_catalogue(with_token(pb::GetCatalogueRequest {}, token))
            .await
            .map(drop),
        Rpc::SubmitRun => client
            .submit_run(with_token(
                pb::SubmitRunRequest {
                    task: "deploy".to_owned(),
                    params_json: json!({"password": SECRET, "region": "eu"}).to_string(),
                    ..Default::default()
                },
                token,
            ))
            .await
            .map(drop),
        Rpc::CancelRun => client
            .cancel_run(with_token(
                pb::CancelRunRequest {
                    run_id: run,
                    reason: None,
                },
                token,
            ))
            .await
            .map(drop),
        Rpc::GetRun => client
            .get_run(with_token(pb::GetRunRequest { run_id: run }, token))
            .await
            .map(drop),
        Rpc::ListRuns => client
            .list_runs(with_token(pb::ListRunsRequest::default(), token))
            .await
            .map(drop),
        Rpc::WaitRun => client
            .wait_run(with_token(
                pb::WaitRunRequest {
                    run_id: run,
                    timeout: Some(prost_types::Duration {
                        seconds: 0,
                        nanos: 0,
                    }),
                },
                token,
            ))
            .await
            .map(drop),
        Rpc::GetRunLogs => client
            .get_run_logs(with_token(
                pb::GetRunLogsRequest {
                    run_id: run,
                    attempt: 1,
                    page_size: 2,
                    page_token: None,
                },
                token,
            ))
            .await
            .map(drop),
        Rpc::ListSchedules => client
            .list_schedules(with_token(pb::ListSchedulesRequest {}, token))
            .await
            .map(drop),
        Rpc::GetSchedule => client
            .get_schedule(with_token(
                pb::GetScheduleRequest {
                    schedule: schedule_ref("nightly"),
                },
                token,
            ))
            .await
            .map(drop),
        Rpc::CreateSchedule => {
            use taskfab_protocol::convert::ToProto;
            let mut spec = ScheduleSpec::new(
                "deploy".parse().unwrap(),
                Trigger::every(Duration::from_secs(60)),
            );
            spec.params = json!({"password": SECRET});
            client
                .create_schedule(with_token(
                    pb::CreateScheduleRequest {
                        spec: Some(spec.to_proto()),
                    },
                    token,
                ))
                .await
                .map(drop)
        }
        Rpc::UpdateSchedule => client
            .update_schedule(with_token(
                pb::UpdateScheduleRequest {
                    schedule: schedule_ref("nightly"),
                    update: Some(pb::ScheduleUpdate {
                        params_json: Some(json!({"password": SECRET}).to_string()),
                        ..Default::default()
                    }),
                },
                token,
            ))
            .await
            .map(drop),
        Rpc::DeleteSchedule => client
            .delete_schedule(with_token(
                pb::DeleteScheduleRequest {
                    schedule: schedule_ref("nightly"),
                },
                token,
            ))
            .await
            .map(drop),
        Rpc::PauseSchedule => client
            .pause_schedule(with_token(
                pb::PauseScheduleRequest {
                    schedule: schedule_ref("nightly"),
                },
                token,
            ))
            .await
            .map(drop),
        Rpc::ResumeSchedule => client
            .resume_schedule(with_token(
                pb::ResumeScheduleRequest {
                    schedule: schedule_ref("nightly"),
                },
                token,
            ))
            .await
            .map(drop),
        Rpc::TriggerSchedule => client
            .trigger_schedule(with_token(
                pb::TriggerScheduleRequest {
                    schedule: schedule_ref("nightly"),
                },
                token,
            ))
            .await
            .map(drop),
        Rpc::GetSnapshot => {
            let mut stream = client
                .get_snapshot(with_token(
                    pb::GetSnapshotRequest {
                        finished_runs: Some(1),
                    },
                    token,
                ))
                .await?
                .into_inner();
            stream.message().await.map(drop)
        }
        Rpc::Subscribe => client
            .subscribe(with_token(
                pb::SubscribeRequest {
                    from: Some(pb::Cursor {
                        instance: fake.instance.to_string(),
                        seq: 0,
                    }),
                    filter: None,
                },
                token,
            ))
            .await
            .map(drop),
        Rpc::Shutdown => client
            .shutdown(with_token(
                pb::ShutdownRequest {
                    mode: Some(pb::shutdown_request::Mode::Now(pb::Now {})),
                },
                token,
            ))
            .await
            .map(drop),
        other => panic!("no request for {other:?}"),
    }
}
