//! `taskfab-client` against `taskfab-server` and a real engine over the in-memory transport,
//! and over TLS on loopback (CLIENT §5, TRANSPORT §9).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests fail on any unexpected value"
)]

mod common;

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::{Stack, engine, write_private};
use serde_json::{Value, json};
use taskfab::async_trait::async_trait;
use taskfab::client::{Client, ClientError, ConnectionErrorKind, ConnectionState};
use taskfab::server::{Role, Rpc, ServerLimits};
use taskfab::{
    ApiError, ApiResult, CallContext, Catalogue, Cursor, EngineApi, EventFilter, EventStream, Info,
    LogRecord, Page, PageRequest, Run, RunFilter, RunId, RunState, RunSummary, Schedule,
    ScheduleRef, ScheduleSpec, ScheduleSummary, ScheduleUpdate, ShutdownMode, Snapshot,
    SubmitOptions, TaskName, Trigger, TriggerOutcome,
};
use tokio_stream::StreamExt;

fn cx() -> CallContext {
    CallContext::local("test").unwrap()
}

fn sleep_task() -> TaskName {
    "sleep".parse().unwrap()
}

// ---------------------------------------------------------------------------------------
// An engine that fails on demand

/// Forwards every call to an engine, but answers some with scripted errors.
struct Faulty {
    inner: Arc<dyn EngineApi>,
    /// Errors `get_run` returns, one per call, before it forwards again.
    get_run_errors: Mutex<Vec<ApiError>>,
    get_run_calls: AtomicU32,
    /// Errors `cancel` returns, one per call, before it forwards again.
    cancel_errors: Mutex<Vec<ApiError>>,
    cancel_calls: AtomicU32,
    /// An error `submit` returns once, after the engine took the submission: a lost reply.
    submit_reply_lost: Mutex<Option<ApiError>>,
}

impl Faulty {
    fn new(inner: Arc<dyn EngineApi>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            get_run_errors: Mutex::new(Vec::new()),
            get_run_calls: AtomicU32::new(0),
            cancel_errors: Mutex::new(Vec::new()),
            cancel_calls: AtomicU32::new(0),
            submit_reply_lost: Mutex::new(None),
        })
    }
}

#[async_trait]
impl EngineApi for Faulty {
    async fn info(&self, cx: &CallContext) -> ApiResult<Info> {
        self.inner.info(cx).await
    }
    async fn catalogue(&self, cx: &CallContext) -> ApiResult<Catalogue> {
        self.inner.catalogue(cx).await
    }
    async fn submit(
        &self,
        cx: &CallContext,
        task: &TaskName,
        params: Value,
        options: SubmitOptions,
    ) -> ApiResult<RunId> {
        let run = self.inner.submit(cx, task, params, options).await?;
        match self.submit_reply_lost.lock().unwrap().take() {
            Some(e) => Err(e),
            None => Ok(run),
        }
    }
    async fn cancel(&self, cx: &CallContext, run: RunId, reason: Option<String>) -> ApiResult<()> {
        self.cancel_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(e) = self.cancel_errors.lock().unwrap().pop() {
            return Err(e);
        }
        self.inner.cancel(cx, run, reason).await
    }
    async fn get_run(&self, cx: &CallContext, run: RunId) -> ApiResult<Run> {
        self.get_run_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(e) = self.get_run_errors.lock().unwrap().pop() {
            return Err(e);
        }
        self.inner.get_run(cx, run).await
    }
    async fn list_runs(
        &self,
        cx: &CallContext,
        filter: RunFilter,
        page: PageRequest,
    ) -> ApiResult<Page<RunSummary>> {
        self.inner.list_runs(cx, filter, page).await
    }
    async fn run_logs(
        &self,
        cx: &CallContext,
        run: RunId,
        attempt: u32,
        page: PageRequest,
    ) -> ApiResult<Page<LogRecord>> {
        self.inner.run_logs(cx, run, attempt, page).await
    }
    async fn wait(&self, cx: &CallContext, run: RunId, timeout: Duration) -> ApiResult<Run> {
        self.inner.wait(cx, run, timeout).await
    }
    async fn list_schedules(&self, cx: &CallContext) -> ApiResult<Vec<ScheduleSummary>> {
        self.inner.list_schedules(cx).await
    }
    async fn get_schedule(&self, cx: &CallContext, schedule: &ScheduleRef) -> ApiResult<Schedule> {
        self.inner.get_schedule(cx, schedule).await
    }
    async fn create_schedule(&self, cx: &CallContext, spec: ScheduleSpec) -> ApiResult<Schedule> {
        self.inner.create_schedule(cx, spec).await
    }
    async fn update_schedule(
        &self,
        cx: &CallContext,
        schedule: &ScheduleRef,
        update: ScheduleUpdate,
    ) -> ApiResult<Schedule> {
        self.inner.update_schedule(cx, schedule, update).await
    }
    async fn delete_schedule(&self, cx: &CallContext, schedule: &ScheduleRef) -> ApiResult<()> {
        self.inner.delete_schedule(cx, schedule).await
    }
    async fn pause_schedule(
        &self,
        cx: &CallContext,
        schedule: &ScheduleRef,
    ) -> ApiResult<Schedule> {
        self.inner.pause_schedule(cx, schedule).await
    }
    async fn resume_schedule(
        &self,
        cx: &CallContext,
        schedule: &ScheduleRef,
    ) -> ApiResult<Schedule> {
        self.inner.resume_schedule(cx, schedule).await
    }
    async fn trigger_schedule(
        &self,
        cx: &CallContext,
        schedule: &ScheduleRef,
    ) -> ApiResult<TriggerOutcome> {
        self.inner.trigger_schedule(cx, schedule).await
    }
    async fn snapshot(&self, cx: &CallContext, finished_runs: u32) -> ApiResult<Snapshot> {
        self.inner.snapshot(cx, finished_runs).await
    }
    async fn subscribe(
        &self,
        cx: &CallContext,
        from: Cursor,
        filter: EventFilter,
    ) -> ApiResult<EventStream> {
        self.inner.subscribe(cx, from, filter).await
    }
    async fn shutdown(&self, cx: &CallContext, mode: ShutdownMode) -> ApiResult<()> {
        self.inner.shutdown(cx, mode).await
    }
}

fn unavailable() -> ApiError {
    ApiError::Unavailable {
        message: "store outage".to_owned(),
    }
}

/// Records the states a client goes through.
fn record_states(client: &Client) -> Arc<Mutex<Vec<String>>> {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut state = client.state();
    let into = Arc::clone(&seen);
    tokio::spawn(async move {
        loop {
            let name = match &*state.borrow_and_update() {
                ConnectionState::Connecting => "connecting",
                ConnectionState::Connected { .. } => "connected",
                ConnectionState::Reconnecting { .. } => "reconnecting",
                ConnectionState::Failed { .. } => "failed",
                _ => "other",
            };
            into.lock().unwrap().push(name.to_owned());
            if state.changed().await.is_err() {
                break;
            }
        }
    });
    seen
}

fn failed_kind(client: &Client) -> Option<ConnectionErrorKind> {
    match &*client.state().borrow() {
        ConnectionState::Failed { error } => Some(error.kind.clone()),
        _ => None,
    }
}

// ---------------------------------------------------------------------------------------
// Connection

#[tokio::test(flavor = "multi_thread")]
async fn the_client_reconnects_after_a_server_restart() {
    let engine = engine().await;
    let stack = Stack::start(engine.api(), ServerLimits::default()).await;
    let client = stack.client(Role::Operator);
    let states = record_states(&client);
    let api = client.api();
    let run = api
        .submit(&cx(), &sleep_task(), json!({}), SubmitOptions::new())
        .await
        .unwrap();
    assert_eq!(client.info().unwrap().caller.identity, "token:operator");

    stack.restart(Duration::ZERO).await;
    // A read is retried across the reconnection.
    let found = api.get_run(&cx(), run).await.unwrap();
    assert_eq!(found.id, run);
    let seen = states.lock().unwrap().clone();
    assert_eq!(seen.first().map(String::as_str), Some("connecting"));
    assert!(seen.iter().any(|s| s == "reconnecting"), "{seen:?}");
    assert_eq!(
        seen.last().map(String::as_str),
        Some("connected"),
        "{seen:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_subscription_ends_with_its_connection() {
    let engine = engine().await;
    let stack = Stack::start(engine.api(), ServerLimits::default()).await;
    let client = stack.client(Role::Observer);
    let api = client.api();
    let snapshot = api.snapshot(&cx(), 0).await.unwrap();
    let mut events = api
        .subscribe(&cx(), snapshot.cursor, EventFilter::new())
        .await
        .unwrap();
    stack.restart(Duration::ZERO).await;
    let end = tokio::time::timeout(Duration::from_secs(5), events.next())
        .await
        .expect("the stream ended");
    match end {
        Some(Err(ApiError::Unavailable { .. })) | None => {}
        other => panic!("unexpected end {other:?}"),
    }
    // A new subscription works once reconnected.
    let snapshot = api.snapshot(&cx(), 0).await.unwrap();
    let _events = api
        .subscribe(&cx(), snapshot.cursor, EventFilter::new())
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wait_survives_a_server_restart_with_its_remaining_time() {
    let engine = engine().await;
    let stack = Stack::start(engine.api(), ServerLimits::default()).await;
    let client = stack.client(Role::Operator);
    let api = client.api();
    let run = api
        .submit(
            &cx(),
            &sleep_task(),
            json!({"ms": 2000}),
            SubmitOptions::new(),
        )
        .await
        .unwrap();
    let started = Instant::now();
    let waiting = {
        let api = Arc::clone(&api);
        tokio::spawn(async move { api.wait(&cx(), run, Duration::from_secs(20)).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    stack.restart(Duration::from_millis(50)).await;
    let done = waiting.await.unwrap().unwrap();
    assert_eq!(done.state, RunState::Succeeded);
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );

    // A wait that runs out returns `Timeout`, also across a restart.
    let long = api
        .submit(
            &cx(),
            &sleep_task(),
            json!({"ms": 10_000}),
            SubmitOptions::new(),
        )
        .await
        .unwrap();
    let started = Instant::now();
    let waiting = {
        let api = Arc::clone(&api);
        tokio::spawn(async move { api.wait(&cx(), long, Duration::from_secs(2)).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    stack.restart(Duration::from_millis(50)).await;
    let result = waiting.await.unwrap();
    assert!(matches!(result, Err(ApiError::Timeout)), "{result:?}");
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(5),
        "the remaining wait was kept: {elapsed:?}"
    );
}

// ---------------------------------------------------------------------------------------
// Retries

#[tokio::test(flavor = "multi_thread")]
async fn a_submission_is_retried_with_its_key() {
    let engine = engine().await;
    let faulty = Faulty::new(engine.api());
    let stack = Stack::start(faulty.clone(), ServerLimits::default()).await;
    let api = stack.client(Role::Operator).api();

    // The reply is lost: the client sends again with the key it made, and the run the
    // engine took is the result.
    *faulty.submit_reply_lost.lock().unwrap() = Some(unavailable());
    let run = api
        .submit(&cx(), &sleep_task(), json!({}), SubmitOptions::new())
        .await
        .unwrap();
    let runs = api
        .list_runs(&cx(), RunFilter::new(), PageRequest::default())
        .await
        .unwrap();
    assert_eq!(runs.items.len(), 1);
    assert_eq!(runs.items[0].id, run);

    // With the caller's key, `Duplicate` is the error it is.
    *faulty.submit_reply_lost.lock().unwrap() = Some(unavailable());
    let result = api
        .submit(
            &cx(),
            &sleep_task(),
            json!({}),
            SubmitOptions::new().idempotency_key("mine"),
        )
        .await;
    assert!(
        matches!(result, Err(ApiError::Duplicate { .. })),
        "{result:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn retries_are_bounded_and_never_follow_shutting_down() {
    let engine = engine().await;
    let faulty = Faulty::new(engine.api());
    let stack = Stack::start(faulty.clone(), ServerLimits::default()).await;
    let api = stack.client(Role::Operator).api();
    let run = RunId::generate();

    *faulty.get_run_errors.lock().unwrap() = vec![unavailable(); 2];
    let result = api.get_run(&cx(), run).await;
    assert!(
        matches!(result, Err(ApiError::NotFound { .. })),
        "{result:?}"
    );
    assert_eq!(faulty.get_run_calls.swap(0, Ordering::SeqCst), 3);

    *faulty.get_run_errors.lock().unwrap() = vec![unavailable(); 10];
    let result = api.get_run(&cx(), run).await;
    assert!(
        matches!(result, Err(ApiError::Unavailable { .. })),
        "{result:?}"
    );
    assert_eq!(
        faulty.get_run_calls.swap(0, Ordering::SeqCst),
        6,
        "1 call and 5 retries"
    );

    *faulty.get_run_errors.lock().unwrap() = vec![ApiError::ShuttingDown; 3];
    let result = api.get_run(&cx(), run).await;
    assert!(matches!(result, Err(ApiError::ShuttingDown)), "{result:?}");
    assert_eq!(faulty.get_run_calls.swap(0, Ordering::SeqCst), 1);

    // A call that is not a read is not retried.
    *faulty.cancel_errors.lock().unwrap() = vec![unavailable(); 2];
    let result = api.cancel(&cx(), run, None).await;
    assert!(
        matches!(result, Err(ApiError::Unavailable { .. })),
        "{result:?}"
    );
    assert_eq!(faulty.cancel_calls.swap(0, Ordering::SeqCst), 1);
}

// ---------------------------------------------------------------------------------------
// Tokens and fatal errors

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_token_fails_the_client_until_reconnect() {
    let engine = engine().await;
    let stack = Stack::start(engine.api(), ServerLimits::default()).await;
    let path = stack.dir.join("wrong");
    write_private(&path, &format!("tfab_{}", "A".repeat(43)));
    let client = stack.builder().token_file(&path).unwrap().build().unwrap();
    let api = client.api();

    let result = client.connect().await;
    let Err(ClientError::Connection(error)) = result else {
        panic!("connected with a wrong token: {result:?}");
    };
    assert_eq!(error.kind, ConnectionErrorKind::Unauthenticated);
    assert_eq!(
        failed_kind(&client),
        Some(ConnectionErrorKind::Unauthenticated)
    );

    // Every call is answered at once while `Failed`.
    let started = Instant::now();
    let result = api.info(&cx()).await;
    assert!(
        matches!(result, Err(ApiError::Unauthenticated { .. })),
        "{result:?}"
    );
    assert!(started.elapsed() < Duration::from_millis(200));

    // The file is fixed: `reconnect` leaves `Failed`.
    std::fs::copy(stack.token_file(Role::Observer), &path).unwrap();
    client.reconnect().await.unwrap();
    assert!(client.state().borrow().is_connected());
    api.info(&cx()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rotated_token_is_picked_up_once() {
    let engine = engine().await;
    let stack = Stack::start(engine.api(), ServerLimits::default()).await;
    let client = stack.client(Role::Operator);
    let api = client.api();
    api.info(&cx()).await.unwrap();

    // The server and the file get a new token: the next call picks it up.
    let token = stack.rotate(Role::Operator).await;
    write_private(&stack.token_file(Role::Operator), &token);
    api.info(&cx()).await.unwrap();
    assert!(client.state().borrow().is_connected());

    // The server alone gets a new token: the file holds the refused one, `Failed`.
    stack.rotate(Role::Operator).await;
    let result = api.info(&cx()).await;
    assert!(
        matches!(result, Err(ApiError::Unauthenticated { .. })),
        "{result:?}"
    );
    assert_eq!(
        failed_kind(&client),
        Some(ConnectionErrorKind::Unauthenticated)
    );
}

// ---------------------------------------------------------------------------------------
// Roles through the client (TRANSPORT §9, conformance per role)

/// One call of each RPC through the API: `Err(PermissionDenied)` if refused.
async fn call(api: &Arc<dyn EngineApi>, rpc: Rpc, run: RunId) -> ApiResult<()> {
    let cx = cx();
    let nightly = ScheduleRef::Name("nightly".parse().unwrap());
    let spec = ScheduleSpec::new(sleep_task(), Trigger::every(Duration::from_secs(3600)))
        .name("nightly".parse().unwrap());
    match rpc {
        Rpc::GetInfo => api.info(&cx).await.map(drop),
        Rpc::GetCatalogue => api.catalogue(&cx).await.map(drop),
        Rpc::SubmitRun => api
            .submit(&cx, &sleep_task(), json!({}), SubmitOptions::new())
            .await
            .map(drop),
        Rpc::CancelRun => api.cancel(&cx, run, None).await,
        Rpc::GetRun => api.get_run(&cx, run).await.map(drop),
        Rpc::ListRuns => api
            .list_runs(&cx, RunFilter::new(), PageRequest::default())
            .await
            .map(drop),
        Rpc::WaitRun => api.wait(&cx, run, Duration::ZERO).await.map(drop),
        Rpc::GetRunLogs => api
            .run_logs(&cx, run, 1, PageRequest::default())
            .await
            .map(drop),
        Rpc::ListSchedules => api.list_schedules(&cx).await.map(drop),
        Rpc::GetSchedule => api.get_schedule(&cx, &nightly).await.map(drop),
        Rpc::CreateSchedule => api.create_schedule(&cx, spec).await.map(drop),
        Rpc::UpdateSchedule => api
            .update_schedule(&cx, &nightly, ScheduleUpdate::new())
            .await
            .map(drop),
        Rpc::PauseSchedule => api.pause_schedule(&cx, &nightly).await.map(drop),
        Rpc::ResumeSchedule => api.resume_schedule(&cx, &nightly).await.map(drop),
        Rpc::TriggerSchedule => api.trigger_schedule(&cx, &nightly).await.map(drop),
        Rpc::DeleteSchedule => api.delete_schedule(&cx, &nightly).await,
        Rpc::GetSnapshot => api.snapshot(&cx, 0).await.map(drop),
        Rpc::Subscribe => {
            let snapshot = api.snapshot(&cx, 0).await?;
            api.subscribe(&cx, snapshot.cursor, EventFilter::new())
                .await
                .map(drop)
        }
        Rpc::Shutdown => api.shutdown(&cx, ShutdownMode::Now).await,
        other => panic!("no call for {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn each_role_is_allowed_its_rpcs_only() {
    let engine = engine().await;
    let stack = Stack::start(engine.api(), ServerLimits::default()).await;
    let admin = stack.client(Role::Admin).api();
    let run = admin
        .submit(&cx(), &sleep_task(), json!({}), SubmitOptions::new())
        .await
        .unwrap();
    // The order puts the schedule's creation before its uses, and the shutdown last.
    let mut order: Vec<Rpc> = Rpc::ALL
        .into_iter()
        .filter(|r| !matches!(r, Rpc::DeleteSchedule | Rpc::Shutdown | Rpc::CreateSchedule))
        .collect();
    order.insert(0, Rpc::CreateSchedule);
    order.push(Rpc::DeleteSchedule);
    order.push(Rpc::Shutdown);
    for role in [Role::Observer, Role::Operator, Role::Admin] {
        let api = stack.client(role).api();
        for rpc in &order {
            if role != Role::Admin && *rpc == Rpc::CreateSchedule {
                // The schedule `nightly` exists for the others.
                admin
                    .create_schedule(
                        &cx(),
                        ScheduleSpec::new(sleep_task(), Trigger::every(Duration::from_secs(3600)))
                            .name("nightly".parse().unwrap()),
                    )
                    .await
                    .ok();
            }
            let result = call(&api, *rpc, run).await;
            let refused = matches!(result, Err(ApiError::PermissionDenied { .. }));
            assert_eq!(refused, role < rpc.role(), "{role:?} {rpc:?}: {result:?}");
        }
        admin
            .delete_schedule(&cx(), &ScheduleRef::Name("nightly".parse().unwrap()))
            .await
            .ok();
    }
}

// ---------------------------------------------------------------------------------------
// TLS on loopback

mod tls {
    use rcgen::{CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair};
    use taskfab::server::{PqPolicy, RoleMap, Server, ServerHandle, TlsConfig};

    use super::*;

    struct Pki {
        issuer: CertifiedIssuer<'static, KeyPair>,
        server_pem: String,
        server_key: String,
    }

    impl Pki {
        fn new() -> Self {
            let mut ca = CertificateParams::default();
            ca.is_ca = IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            ca.distinguished_name.push(DnType::CommonName, "test CA");
            let issuer = CertifiedIssuer::self_signed(ca, KeyPair::generate().unwrap()).unwrap();
            let key = KeyPair::generate().unwrap();
            let cert = CertificateParams::new(vec!["localhost".to_owned()])
                .unwrap()
                .signed_by(&key, &issuer)
                .unwrap();
            Self {
                issuer,
                server_pem: cert.pem(),
                server_key: key.serialize_pem(),
            }
        }

        fn client(&self, cn: &str) -> (String, String) {
            let key = KeyPair::generate().unwrap();
            let mut params = CertificateParams::default();
            params.distinguished_name.push(DnType::CommonName, cn);
            let cert = params.signed_by(&key, &self.issuer).unwrap();
            (cert.pem(), key.serialize_pem())
        }
    }

    async fn server(pki: &Pki, api: Arc<dyn EngineApi>, pq: PqPolicy) -> ServerHandle {
        let tls = TlsConfig::from_pem(pki.server_pem.as_bytes(), pki.server_key.as_bytes())
            .unwrap()
            .client_ca_pem(pki.issuer.pem().as_bytes())
            .unwrap()
            .pq_key_exchange(pq);
        Server::builder(api)
            .listen_tcp("127.0.0.1:0".parse().unwrap())
            .tls(tls)
            .roles(
                RoleMap::default()
                    .grant("cert:CN=robot", Role::Admin)
                    .unwrap(),
            )
            .build()
            .unwrap()
            .start()
            .await
            .unwrap()
    }

    fn endpoint(handle: &ServerHandle) -> String {
        format!("https://localhost:{}", handle.local_addrs()[0].port())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_client_certificate_over_tls() {
        let engine = engine().await;
        let pki = Pki::new();
        let handle = server(&pki, engine.api(), PqPolicy::Require).await;
        let (cert, key) = pki.client("robot");
        let client = Client::builder(&endpoint(&handle))
            .ca_pem(pki.issuer.pem().as_bytes())
            .client_cert_pem(cert.as_bytes(), key.as_bytes())
            .pq_key_exchange(PqPolicy::Require)
            .build()
            .unwrap();
        client.connect().await.unwrap();
        assert_eq!(client.info().unwrap().caller.identity, "cert:CN=robot");
        let api = client.api();
        let run = api
            .submit(&cx(), &sleep_task(), json!({}), SubmitOptions::new())
            .await
            .unwrap();
        let done = api.wait(&cx(), run, Duration::from_secs(5)).await.unwrap();
        assert_eq!(done.state, RunState::Succeeded);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_untrusted_server_certificate_is_fatal() {
        let engine = engine().await;
        let pki = Pki::new();
        let handle = server(&pki, engine.api(), PqPolicy::Prefer).await;
        let other = Pki::new();
        let (cert, key) = pki.client("robot");
        let client = Client::builder(&endpoint(&handle))
            .ca_pem(other.issuer.pem().as_bytes())
            .client_cert_pem(cert.as_bytes(), key.as_bytes())
            .build()
            .unwrap();
        let Err(ClientError::Connection(error)) = client.connect().await else {
            panic!("connected to an untrusted server");
        };
        assert_eq!(
            error.kind,
            ConnectionErrorKind::ServerCertificate,
            "{error}"
        );
        assert_eq!(
            failed_kind(&client),
            Some(ConnectionErrorKind::ServerCertificate)
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_client_certificate_from_another_ca_is_refused() {
        let engine = engine().await;
        let pki = Pki::new();
        let handle = server(&pki, engine.api(), PqPolicy::Prefer).await;
        let other = Pki::new();
        let (cert, key) = other.client("robot");
        let client = Client::builder(&endpoint(&handle))
            .ca_pem(pki.issuer.pem().as_bytes())
            .client_cert_pem(cert.as_bytes(), key.as_bytes())
            .build()
            .unwrap();
        let Err(ClientError::Connection(error)) = client.connect().await else {
            panic!("connected with a certificate of another CA");
        };
        assert_eq!(error.kind, ConnectionErrorKind::Unauthenticated, "{error}");
    }
}
