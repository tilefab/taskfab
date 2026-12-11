//! The `Engine` service: every RPC authenticated, authorized, bounded, forwarded to the
//! `EngineApi`, masked and audited, in one place.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde_json::Value;
use taskfab_api::jiff::Timestamp;
use taskfab_api::secrets::SecretPaths;
use taskfab_api::{ApiError, CallContext, EngineApi, ScheduleRef};
use taskfab_protocol::convert::{ConvertError, ToProto};
use taskfab_protocol::{pb, request, snapshot, status};
use tokio::sync::{mpsc, watch};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::MetadataMap;
use tonic::{Code, Request, Response, Status};

use crate::audit::{AuditRecord, Auditor};
use crate::auth::roles::Rights;
use crate::auth::tokens::TokenCheck;
use crate::auth::{AuthState, Identity, Rpc};
use crate::conn::{Busy, PeerInfo, Transport};
use crate::limits::{Binding, Budgets, Exceeded, Guard, ServerLimits};

/// The mark a gRPC-Web call carries in its extensions.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WebCall;

/// What the server keeps of a task of the catalogue: its secrets and tags.
#[derive(Debug, Clone, Default)]
struct TaskMeta {
    secrets: Option<SecretPaths>,
    tags: Vec<String>,
}

/// The state every call reads.
pub(crate) struct Shared {
    pub(crate) api: Arc<dyn EngineApi>,
    pub(crate) auth: AuthState,
    pub(crate) budgets: Arc<Budgets>,
    pub(crate) auditor: Arc<Auditor>,
    pub(crate) limits: ServerLimits,
    pub(crate) web: bool,
    pub(crate) shutdown: watch::Receiver<bool>,
    tasks: Mutex<HashMap<String, TaskMeta>>,
}

impl Shared {
    pub(crate) fn new(
        api: Arc<dyn EngineApi>,
        auth: AuthState,
        budgets: Arc<Budgets>,
        auditor: Arc<Auditor>,
        limits: ServerLimits,
        web: bool,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        Self {
            api,
            auth,
            budgets,
            auditor,
            limits,
            web,
            shutdown,
            tasks: Mutex::new(HashMap::new()),
        }
    }
}

/// The service.
#[derive(Clone)]
pub(crate) struct EngineService {
    shared: Arc<Shared>,
}

impl EngineService {
    pub(crate) fn new(shared: Arc<Shared>) -> Self {
        Self { shared }
    }
}

/// The caller of a call, once authenticated and authorized.
#[derive(Debug, Clone)]
struct Caller {
    identity: String,
    peer: String,
    rights: Rights,
    /// The name of the token that authenticated the call, if one did.
    token: Option<String>,
    cx: CallContext,
    /// Keeps the connection from the idle timeout while the call or its stream lasts.
    _busy: Arc<Busy>,
}

/// The bearer token of a call: `None` without an `authorization` header.
fn bearer(meta: &MetadataMap) -> Result<Option<&str>, ()> {
    let Some(value) = meta.get("authorization") else {
        return Ok(None);
    };
    let text = value.to_str().map_err(|_| ())?;
    let token = text.strip_prefix("Bearer ").ok_or(())?;
    Ok(Some(token.trim()))
}

fn has_deadline(meta: &MetadataMap) -> bool {
    meta.get("grpc-timeout").is_some()
}

impl EngineService {
    fn refuse(
        &self,
        identity: &str,
        peer: &str,
        rpc: Rpc,
        code: Code,
        reason: &str,
        message: &str,
    ) -> Status {
        let result = match code {
            Code::Unauthenticated => "unauthenticated",
            Code::PermissionDenied => "permission_denied",
            Code::ResourceExhausted => "limit",
            _ => "refused",
        };
        let mut record = AuditRecord::new(identity, peer, rpc.name(), "", result);
        record.target = reason.to_owned();
        self.shared.auditor.refusal(record);
        Status::new(code, message)
    }

    /// Establishes the caller's identity and checks its role for `rpc` (TRANSPORT §6).
    fn authenticate<T>(&self, req: &Request<T>, rpc: Rpc) -> Result<Caller, Status> {
        let Some(info) = req.extensions().get::<PeerInfo>() else {
            return Err(Status::internal(status::INTERNAL_MESSAGE));
        };
        let web = req.extensions().get::<WebCall>().is_some();
        let peer = info.peer.clone();
        let tables = self.shared.auth.current();
        let unauthenticated = |identity: &str, reason: &str, message: &str| {
            self.refuse(identity, &peer, rpc, Code::Unauthenticated, reason, message)
        };
        let Ok(token) = bearer(req.metadata()) else {
            return Err(unauthenticated(
                "-",
                "malformed authorization",
                "the authorization header is not `Bearer <token>`",
            ));
        };
        let (identity, token_name) = match (&info.transport, &info.cert, token) {
            (Transport::Unix(uid), _, None) => (Identity::Uid(*uid), None),
            (Transport::Unix(uid), _, Some(_)) => {
                return Err(unauthenticated(
                    &Identity::Uid(*uid).to_string(),
                    "token on the Unix socket",
                    "a call on the Unix socket carries no token",
                ));
            }
            (_, Some(Ok(cert)), None) => (cert.clone(), None),
            (_, Some(Ok(cert)), Some(_)) => {
                return Err(unauthenticated(
                    &cert.to_string(),
                    "certificate and token",
                    "a call has one identity: it carries a token on a connection authenticated by a certificate",
                ));
            }
            (_, Some(Err(e)), _) => {
                return Err(unauthenticated("-", "client certificate", &e.to_string()));
            }
            (_, None, Some(token)) => match tables.tokens.check(token, Timestamp::now()) {
                TokenCheck::Valid(name) => (Identity::Token(name.clone()), Some(name)),
                TokenCheck::Expired(name) => {
                    return Err(unauthenticated(
                        &Identity::Token(name).to_string(),
                        "expired token",
                        "the token has expired",
                    ));
                }
                TokenCheck::Unknown => {
                    return Err(unauthenticated(
                        "-",
                        "unknown token",
                        "the token is not valid",
                    ));
                }
            },
            (_, None, None) => {
                return Err(unauthenticated(
                    "-",
                    "no credentials",
                    "the call carries no credentials",
                ));
            }
        };
        let identity = identity.to_string();
        if !web {
            match info.slot.bind(&identity) {
                Binding::Bound => {}
                Binding::Other => {
                    return Err(unauthenticated(
                        &identity,
                        "another identity on the connection",
                        "this connection is bound to another identity",
                    ));
                }
                Binding::Exceeded(Exceeded(what)) => {
                    return Err(self.refuse(
                        &identity,
                        &peer,
                        rpc,
                        Code::ResourceExhausted,
                        what,
                        &format!("limit reached: {what}"),
                    ));
                }
            }
        }
        let rights = tables.roles.rights(&identity);
        if !rights.has(rpc.role()) {
            return Err(self.refuse(
                &identity,
                &peer,
                rpc,
                Code::PermissionDenied,
                rpc.role().as_str(),
                &format!("{} needs the role {}", rpc.name(), rpc.role()),
            ));
        }
        let cx = CallContext::remote(&identity)
            .map_err(|e| unauthenticated(&identity, "identity", &e.to_string()))?;
        Ok(Caller {
            identity,
            peer,
            rights,
            token: token_name,
            cx,
            _busy: Arc::new(info.activity.begin()),
        })
    }

    /// Authenticates a unary call and takes one of its identity's concurrent calls.
    fn begin<T>(&self, req: &Request<T>, rpc: Rpc) -> Result<(Caller, Guard), Status> {
        let caller = self.authenticate(req, rpc)?;
        let guard = self
            .shared
            .budgets
            .call(&caller.identity)
            .map_err(|Exceeded(what)| {
                self.refuse(
                    &caller.identity,
                    &caller.peer,
                    rpc,
                    Code::ResourceExhausted,
                    what,
                    &format!("limit reached: {what}"),
                )
            })?;
        Ok((caller, guard))
    }

    /// Runs an engine call within the server's deadline when the client set none.
    async fn deadline<T>(
        &self,
        client_deadline: bool,
        call: impl std::future::Future<Output = Result<T, ApiError>>,
    ) -> Result<T, ApiError> {
        if client_deadline {
            return call.await;
        }
        tokio::time::timeout(self.shared.limits.call_deadline, call)
            .await
            .unwrap_or_else(|_| {
                Err(ApiError::Unavailable {
                    message: "the call took longer than the server's deadline".to_owned(),
                })
            })
    }

    /// The status of an engine error; an internal error is logged, not sent.
    fn error(&self, rpc: Rpc, e: &ApiError) -> Status {
        if let ApiError::Internal { message } = e {
            tracing::error!(target: "taskfab_server", rpc = rpc.name(), error = %message, "the engine failed a call");
        }
        status::to_status(e)
    }

    fn invalid(e: ConvertError) -> Status {
        status::to_status(&e.into_invalid_params())
    }

    fn invalid_schedule(e: ConvertError) -> Status {
        status::to_status(&e.into_invalid_schedule())
    }

    /// Audits a mutating call.
    fn audit(
        &self,
        caller: &Caller,
        rpc: Rpc,
        target: &str,
        result: Result<(), &ApiError>,
        params: Option<(&Value, usize)>,
    ) {
        let outcome = match result {
            Ok(()) => "ok",
            Err(e) => e.code(),
        };
        let mut record =
            AuditRecord::new(&caller.identity, &caller.peer, rpc.name(), target, outcome);
        if let Some((masked, bytes)) = params {
            record = record.with_params(masked, bytes);
        }
        self.shared.auditor.call(record);
    }

    /// The secrets and tags of `task`, from the catalogue, read again when the task is not
    /// known yet (the catalogue changes with an engine restart).
    async fn task_meta(&self, cx: &CallContext, task: &str) -> TaskMeta {
        if let Some(meta) = self.cached(task) {
            return meta;
        }
        if let Ok(catalogue) = self.shared.api.catalogue(cx).await {
            let tasks = catalogue
                .tasks
                .iter()
                .map(|t| {
                    let secrets = t
                        .params_schema
                        .as_ref()
                        .and_then(|s| SecretPaths::from_schema(s).ok())
                        .filter(|s| !s.is_empty());
                    (
                        t.name.to_string(),
                        TaskMeta {
                            secrets,
                            tags: t.tags.clone(),
                        },
                    )
                })
                .collect();
            *self
                .shared
                .tasks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = tasks;
        }
        self.cached(task).unwrap_or_default()
    }

    fn cached(&self, task: &str) -> Option<TaskMeta> {
        self.shared
            .tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(task)
            .cloned()
    }

    /// Masks the secrets of parameters of `task`: the second barrier (TRANSPORT §3.2).
    async fn mask(&self, cx: &CallContext, task: &str, params: &mut Value) {
        if let Some(secrets) = self.task_meta(cx, task).await.secrets {
            secrets.mask(params);
        }
    }

    /// The masked copy of parameters and the secret values they hold.
    async fn masked_params(
        &self,
        cx: &CallContext,
        task: &str,
        params: &Value,
    ) -> (Value, Vec<String>) {
        match self.task_meta(cx, task).await.secrets {
            Some(secrets) => (secrets.masked(params), secrets.values(params)),
            None => (params.clone(), Vec::new()),
        }
    }

    /// The error of a call that carried parameters: no secret value in its messages.
    fn redacted(&self, rpc: Rpc, e: ApiError, secrets: &[String]) -> Status {
        let e = match e {
            ApiError::InvalidParams { violations } if !secrets.is_empty() => {
                ApiError::InvalidParams {
                    violations: violations
                        .into_iter()
                        .map(|v| {
                            taskfab_api::Violation::new(
                                taskfab_api::secrets::redact(&v.path, secrets),
                                taskfab_api::secrets::redact(&v.message, secrets),
                            )
                        })
                        .collect(),
                }
            }
            other => other,
        };
        self.error(rpc, &e)
    }

    /// Checks the operator rights of a caller restricted to some tasks.
    async fn may_operate(&self, caller: &Caller, rpc: Rpc, task: &str) -> Result<(), Status> {
        if caller.rights.operates_any_task() {
            return Ok(());
        }
        let tags = self.task_meta(&caller.cx, task).await.tags;
        if caller.rights.may_operate(task, &tags) {
            return Ok(());
        }
        Err(self.refuse(
            &caller.identity,
            &caller.peer,
            rpc,
            Code::PermissionDenied,
            "task restriction",
            &format!("{} is not allowed on task {task}", rpc.name()),
        ))
    }

    /// The task of a schedule, for the per-task restriction (best effort, TRANSPORT §6.2).
    async fn schedule_task(
        &self,
        caller: &Caller,
        rpc: Rpc,
        schedule: &ScheduleRef,
    ) -> Result<(), Status> {
        if caller.rights.operates_any_task() {
            return Ok(());
        }
        let found = self
            .shared
            .api
            .get_schedule(&caller.cx, schedule)
            .await
            .map_err(|e| self.error(rpc, &e))?;
        self.may_operate(caller, rpc, found.summary.task.as_str())
            .await
    }

    /// `Info` as the server shows it: the caller it established, its capabilities, the
    /// protocol fields.
    fn info_message(&self, info: &taskfab_api::Info, caller: &Caller) -> pb::Info {
        let mut message = info.to_proto();
        message.caller = Some(pb::Caller {
            identity: caller.identity.clone(),
            roles: caller
                .rights
                .roles()
                .into_iter()
                .map(|r| r.as_str().to_owned())
                .collect(),
        });
        if self.shared.web && !message.capabilities.iter().any(|c| c == "web") {
            message.capabilities.push("web".to_owned());
        }
        message.protocol_version = taskfab_protocol::PROTOCOL_VERSION.to_owned();
        message.server_version = env!("CARGO_PKG_VERSION").to_owned();
        let l = &self.shared.limits;
        let small = |n: usize| u32::try_from(n).unwrap_or(u32::MAX);
        message.server_limits = Some(pb::ServerLimits {
            max_request_bytes: small(l.max_request_bytes),
            max_response_bytes: small(l.max_response_bytes),
            max_run_page_size: l.max_run_page_size,
            max_log_page_lines: l.max_log_page_lines,
            max_log_page_bytes: small(l.max_log_page_bytes),
            max_subscriptions_per_identity: small(l.subscriptions_per_identity),
        });
        message
    }

    /// Forwards a stream to the client, checking every minute that its token and rights
    /// still hold (TRANSPORT §6.1), and ending it when the server shuts down.
    fn guarded<M: Send + 'static>(
        &self,
        caller: Caller,
        rpc: Rpc,
        mut inner: std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<M, Status>> + Send>>,
        guard: Guard,
    ) -> ReceiverStream<Result<M, Status>> {
        let (tx, rx) = mpsc::channel(16);
        let shared = Arc::clone(&self.shared);
        let mut shutdown = shared.shutdown.clone();
        tokio::spawn(async move {
            // The whole caller, not only the fields the loop reads: it holds the stream's
            // place in the connection's activity.
            let caller = caller;
            let _guard = guard;
            let mut check = tokio::time::interval(shared.limits.stream_token_check);
            check.tick().await;
            loop {
                tokio::select! {
                    item = inner.next() => match item {
                        Some(item) => {
                            let end = item.is_err();
                            if tx.send(item).await.is_err() || end {
                                break;
                            }
                        }
                        None => break,
                    },
                    _ = check.tick() => {
                        let tables = shared.auth.current();
                        let token_ok = caller
                            .token
                            .as_ref()
                            .is_none_or(|name| tables.tokens.name_is_valid(name, Timestamp::now()));
                        let rights_ok = tables.roles.rights(&caller.identity).has(rpc.role());
                        if !(token_ok && rights_ok) {
                            shared.auditor.refusal(AuditRecord::new(
                                &caller.identity,
                                &caller.peer,
                                rpc.name(),
                                "open stream",
                                "unauthenticated",
                            ));
                            let _ = tx
                                .send(Err(Status::unauthenticated(
                                    "the token of this stream has expired or was revoked",
                                )))
                                .await;
                            break;
                        }
                    }
                    // The client went away: free the slot now, not at the next item.
                    () = tx.closed() => break,
                    _ = shutdown.changed() => {
                        let _ = tx.send(Err(Status::unavailable("the server is shutting down"))).await;
                        break;
                    }
                }
            }
        });
        ReceiverStream::new(rx)
    }
}

type Stream<M> = ReceiverStream<Result<M, Status>>;

#[tonic::async_trait]
impl pb::engine_server::Engine for EngineService {
    async fn get_info(
        &self,
        req: Request<pb::GetInfoRequest>,
    ) -> Result<Response<pb::Info>, Status> {
        let rpc = Rpc::GetInfo;
        let (caller, _guard) = self.begin(&req, rpc)?;
        let info = self
            .deadline(
                has_deadline(req.metadata()),
                self.shared.api.info(&caller.cx),
            )
            .await
            .map_err(|e| self.error(rpc, &e))?;
        Ok(Response::new(self.info_message(&info, &caller)))
    }

    async fn get_catalogue(
        &self,
        req: Request<pb::GetCatalogueRequest>,
    ) -> Result<Response<pb::Catalogue>, Status> {
        let rpc = Rpc::GetCatalogue;
        let (caller, _guard) = self.begin(&req, rpc)?;
        let catalogue = self
            .deadline(
                has_deadline(req.metadata()),
                self.shared.api.catalogue(&caller.cx),
            )
            .await
            .map_err(|e| self.error(rpc, &e))?;
        Ok(Response::new(catalogue.to_proto()))
    }

    async fn submit_run(
        &self,
        req: Request<pb::SubmitRunRequest>,
    ) -> Result<Response<pb::SubmitRunResponse>, Status> {
        let rpc = Rpc::SubmitRun;
        let (caller, _guard) = self.begin(&req, rpc)?;
        let deadline = has_deadline(req.metadata());
        let bytes = req.get_ref().params_json.len();
        let (task, params, options) = request::submit(req.into_inner()).map_err(Self::invalid)?;
        self.may_operate(&caller, rpc, task.as_str()).await?;
        self.shared
            .budgets
            .submission(&caller.identity)
            .map_err(|Exceeded(what)| {
                self.refuse(
                    &caller.identity,
                    &caller.peer,
                    rpc,
                    Code::ResourceExhausted,
                    what,
                    &format!("limit reached: {what}"),
                )
            })?;
        let (masked, secrets) = self.masked_params(&caller.cx, task.as_str(), &params).await;
        let result = self
            .deadline(
                deadline,
                self.shared.api.submit(&caller.cx, &task, params, options),
            )
            .await;
        self.audit(
            &caller,
            rpc,
            task.as_str(),
            result.as_ref().map(|_| ()),
            Some((&masked, bytes)),
        );
        let run = result.map_err(|e| self.redacted(rpc, e, &secrets))?;
        Ok(Response::new(pb::SubmitRunResponse {
            run_id: run.to_string(),
        }))
    }

    async fn cancel_run(
        &self,
        req: Request<pb::CancelRunRequest>,
    ) -> Result<Response<pb::CancelRunResponse>, Status> {
        let rpc = Rpc::CancelRun;
        let (caller, _guard) = self.begin(&req, rpc)?;
        let deadline = has_deadline(req.metadata());
        let (run, reason) = request::cancel(req.into_inner()).map_err(Self::invalid)?;
        if !caller.rights.operates_any_task() {
            // A run never changes task: the check is exact.
            let found = self
                .shared
                .api
                .get_run(&caller.cx, run)
                .await
                .map_err(|e| self.error(rpc, &e))?;
            self.may_operate(&caller, rpc, found.task.as_str()).await?;
        }
        let result = self
            .deadline(deadline, self.shared.api.cancel(&caller.cx, run, reason))
            .await;
        self.audit(
            &caller,
            rpc,
            &run.to_string(),
            result.as_ref().map(|_| ()),
            None,
        );
        result.map_err(|e| self.error(rpc, &e))?;
        Ok(Response::new(pb::CancelRunResponse {}))
    }

    async fn get_run(&self, req: Request<pb::GetRunRequest>) -> Result<Response<pb::Run>, Status> {
        let rpc = Rpc::GetRun;
        let (caller, _guard) = self.begin(&req, rpc)?;
        let run = request::get_run(req.get_ref()).map_err(Self::invalid)?;
        let mut run = self
            .deadline(
                has_deadline(req.metadata()),
                self.shared.api.get_run(&caller.cx, run),
            )
            .await
            .map_err(|e| self.error(rpc, &e))?;
        self.mask(&caller.cx, run.task.as_str(), &mut run.params)
            .await;
        Ok(Response::new(run.to_proto()))
    }

    async fn list_runs(
        &self,
        req: Request<pb::ListRunsRequest>,
    ) -> Result<Response<pb::ListRunsResponse>, Status> {
        let rpc = Rpc::ListRuns;
        let (caller, _guard) = self.begin(&req, rpc)?;
        let deadline = has_deadline(req.metadata());
        let (filter, mut page) = request::list_runs(req.into_inner()).map_err(Self::invalid)?;
        let max = self.shared.limits.max_run_page_size;
        page.page_size = Some(page.page_size.map_or(max, |n| n.min(max)));
        let page = self
            .deadline(
                deadline,
                self.shared.api.list_runs(&caller.cx, filter, page),
            )
            .await
            .map_err(|e| self.error(rpc, &e))?;
        Ok(Response::new(pb::ListRunsResponse {
            runs: page.items.iter().map(ToProto::to_proto).collect(),
            next_page_token: page.next_page_token,
        }))
    }

    async fn wait_run(
        &self,
        req: Request<pb::WaitRunRequest>,
    ) -> Result<Response<pb::Run>, Status> {
        let rpc = Rpc::WaitRun;
        let (caller, _guard) = self.begin(&req, rpc)?;
        let (run, timeout) = request::wait_run(req.into_inner()).map_err(Self::invalid)?;
        let timeout = timeout.min(self.shared.limits.max_wait);
        let mut run = self
            .shared
            .api
            .wait(&caller.cx, run, timeout)
            .await
            .map_err(|e| self.error(rpc, &e))?;
        self.mask(&caller.cx, run.task.as_str(), &mut run.params)
            .await;
        Ok(Response::new(run.to_proto()))
    }

    async fn get_run_logs(
        &self,
        req: Request<pb::GetRunLogsRequest>,
    ) -> Result<Response<pb::GetRunLogsResponse>, Status> {
        let rpc = Rpc::GetRunLogs;
        let (caller, _guard) = self.begin(&req, rpc)?;
        let deadline = has_deadline(req.metadata());
        let (run, attempt, mut page) =
            request::run_logs(req.into_inner()).map_err(Self::invalid)?;
        let max = self.shared.limits.max_log_page_lines;
        page.page_size = Some(page.page_size.map_or(max, |n| n.min(max)));
        let api = &self.shared.api;
        let mut got = self
            .deadline(
                deadline,
                api.run_logs(&caller.cx, run, attempt, page.clone()),
            )
            .await
            .map_err(|e| self.error(rpc, &e))?;
        // A page stops at 1 MiB of text: ask again for the lines that fit, so that the
        // engine's token points after them. A line is at most 16 KiB, so one always fits.
        let limit = self.shared.limits.max_log_page_bytes;
        let mut total = 0;
        let fits = got
            .items
            .iter()
            .take_while(|r| {
                total += r.message.len()
                    + r.target.len()
                    + r.fields
                        .iter()
                        .map(|f| f.name.len() + f.value.len())
                        .sum::<usize>();
                total <= limit
            })
            .count()
            .max(1);
        if fits < got.items.len() {
            page.page_size = Some(u32::try_from(fits).unwrap_or(1));
            got = self
                .deadline(deadline, api.run_logs(&caller.cx, run, attempt, page))
                .await
                .map_err(|e| self.error(rpc, &e))?;
        }
        Ok(Response::new(pb::GetRunLogsResponse {
            last_line: got.items.last().map_or(0, |r| r.line),
            records: got.items.iter().map(ToProto::to_proto).collect(),
            next_page_token: got.next_page_token,
        }))
    }

    async fn list_schedules(
        &self,
        req: Request<pb::ListSchedulesRequest>,
    ) -> Result<Response<pb::ListSchedulesResponse>, Status> {
        let rpc = Rpc::ListSchedules;
        let (caller, _guard) = self.begin(&req, rpc)?;
        let schedules = self
            .deadline(
                has_deadline(req.metadata()),
                self.shared.api.list_schedules(&caller.cx),
            )
            .await
            .map_err(|e| self.error(rpc, &e))?;
        Ok(Response::new(pb::ListSchedulesResponse {
            schedules: schedules.iter().map(ToProto::to_proto).collect(),
        }))
    }

    async fn get_schedule(
        &self,
        req: Request<pb::GetScheduleRequest>,
    ) -> Result<Response<pb::Schedule>, Status> {
        let rpc = Rpc::GetSchedule;
        let (caller, _guard) = self.begin(&req, rpc)?;
        let deadline = has_deadline(req.metadata());
        let schedule = request::schedule(req.into_inner().schedule).map_err(Self::invalid)?;
        let mut schedule = self
            .deadline(
                deadline,
                self.shared.api.get_schedule(&caller.cx, &schedule),
            )
            .await
            .map_err(|e| self.error(rpc, &e))?;
        self.mask(
            &caller.cx,
            schedule.summary.task.as_str(),
            &mut schedule.params,
        )
        .await;
        Ok(Response::new(schedule.to_proto()))
    }

    async fn create_schedule(
        &self,
        req: Request<pb::CreateScheduleRequest>,
    ) -> Result<Response<pb::Schedule>, Status> {
        let rpc = Rpc::CreateSchedule;
        let (caller, _guard) = self.begin(&req, rpc)?;
        let deadline = has_deadline(req.metadata());
        let bytes = req
            .get_ref()
            .spec
            .as_ref()
            .map_or(0, |s| s.params_json.len());
        let spec = request::create_schedule(req.into_inner()).map_err(Self::invalid_schedule)?;
        let task = spec.task.to_string();
        let (masked, secrets) = self.masked_params(&caller.cx, &task, &spec.params).await;
        let target = spec
            .name
            .as_ref()
            .map_or_else(|| task.clone(), ToString::to_string);
        let result = self
            .deadline(deadline, self.shared.api.create_schedule(&caller.cx, spec))
            .await;
        self.audit(
            &caller,
            rpc,
            &target,
            result.as_ref().map(|_| ()),
            Some((&masked, bytes)),
        );
        let mut schedule = result.map_err(|e| self.redacted(rpc, e, &secrets))?;
        self.mask(&caller.cx, &task, &mut schedule.params).await;
        Ok(Response::new(schedule.to_proto()))
    }

    async fn update_schedule(
        &self,
        req: Request<pb::UpdateScheduleRequest>,
    ) -> Result<Response<pb::Schedule>, Status> {
        let rpc = Rpc::UpdateSchedule;
        let (caller, _guard) = self.begin(&req, rpc)?;
        let deadline = has_deadline(req.metadata());
        let bytes = req
            .get_ref()
            .update
            .as_ref()
            .and_then(|u| u.params_json.as_ref())
            .map(String::len);
        let (schedule, update) =
            request::update_schedule(req.into_inner()).map_err(Self::invalid_schedule)?;
        let (masked, secrets) = match (&update.params, &update.task) {
            (Some(params), Some(task)) => {
                let (m, s) = self.masked_params(&caller.cx, task.as_str(), params).await;
                (Some(m), s)
            }
            (Some(params), None) => match self.shared.api.get_schedule(&caller.cx, &schedule).await
            {
                Ok(current) => {
                    let (m, s) = self
                        .masked_params(&caller.cx, current.summary.task.as_str(), params)
                        .await;
                    (Some(m), s)
                }
                // The update fails the same way below.
                Err(_) => (None, Vec::new()),
            },
            _ => (None, Vec::new()),
        };
        let result = self
            .deadline(
                deadline,
                self.shared
                    .api
                    .update_schedule(&caller.cx, &schedule, update),
            )
            .await;
        let params = masked.as_ref().zip(bytes);
        self.audit(
            &caller,
            rpc,
            &schedule.to_string(),
            result.as_ref().map(|_| ()),
            params,
        );
        let mut updated = result.map_err(|e| self.redacted(rpc, e, &secrets))?;
        let task = updated.summary.task.to_string();
        self.mask(&caller.cx, &task, &mut updated.params).await;
        Ok(Response::new(updated.to_proto()))
    }

    async fn delete_schedule(
        &self,
        req: Request<pb::DeleteScheduleRequest>,
    ) -> Result<Response<pb::DeleteScheduleResponse>, Status> {
        let rpc = Rpc::DeleteSchedule;
        let (caller, _guard) = self.begin(&req, rpc)?;
        let deadline = has_deadline(req.metadata());
        let schedule = request::schedule(req.into_inner().schedule).map_err(Self::invalid)?;
        let result = self
            .deadline(
                deadline,
                self.shared.api.delete_schedule(&caller.cx, &schedule),
            )
            .await;
        self.audit(
            &caller,
            rpc,
            &schedule.to_string(),
            result.as_ref().map(|_| ()),
            None,
        );
        result.map_err(|e| self.error(rpc, &e))?;
        Ok(Response::new(pb::DeleteScheduleResponse {}))
    }

    async fn pause_schedule(
        &self,
        req: Request<pb::PauseScheduleRequest>,
    ) -> Result<Response<pb::Schedule>, Status> {
        let rpc = Rpc::PauseSchedule;
        let (caller, _guard) = self.begin(&req, rpc)?;
        let deadline = has_deadline(req.metadata());
        let schedule = request::schedule(req.into_inner().schedule).map_err(Self::invalid)?;
        self.schedule_task(&caller, rpc, &schedule).await?;
        let result = self
            .deadline(
                deadline,
                self.shared.api.pause_schedule(&caller.cx, &schedule),
            )
            .await;
        self.audit(
            &caller,
            rpc,
            &schedule.to_string(),
            result.as_ref().map(|_| ()),
            None,
        );
        let mut paused = result.map_err(|e| self.error(rpc, &e))?;
        let task = paused.summary.task.to_string();
        self.mask(&caller.cx, &task, &mut paused.params).await;
        Ok(Response::new(paused.to_proto()))
    }

    async fn resume_schedule(
        &self,
        req: Request<pb::ResumeScheduleRequest>,
    ) -> Result<Response<pb::Schedule>, Status> {
        let rpc = Rpc::ResumeSchedule;
        let (caller, _guard) = self.begin(&req, rpc)?;
        let deadline = has_deadline(req.metadata());
        let schedule = request::schedule(req.into_inner().schedule).map_err(Self::invalid)?;
        self.schedule_task(&caller, rpc, &schedule).await?;
        let result = self
            .deadline(
                deadline,
                self.shared.api.resume_schedule(&caller.cx, &schedule),
            )
            .await;
        self.audit(
            &caller,
            rpc,
            &schedule.to_string(),
            result.as_ref().map(|_| ()),
            None,
        );
        let mut resumed = result.map_err(|e| self.error(rpc, &e))?;
        let task = resumed.summary.task.to_string();
        self.mask(&caller.cx, &task, &mut resumed.params).await;
        Ok(Response::new(resumed.to_proto()))
    }

    async fn trigger_schedule(
        &self,
        req: Request<pb::TriggerScheduleRequest>,
    ) -> Result<Response<pb::TriggerScheduleResponse>, Status> {
        let rpc = Rpc::TriggerSchedule;
        let (caller, _guard) = self.begin(&req, rpc)?;
        let deadline = has_deadline(req.metadata());
        let schedule = request::schedule(req.into_inner().schedule).map_err(Self::invalid)?;
        self.schedule_task(&caller, rpc, &schedule).await?;
        let result = self
            .deadline(
                deadline,
                self.shared.api.trigger_schedule(&caller.cx, &schedule),
            )
            .await;
        self.audit(
            &caller,
            rpc,
            &schedule.to_string(),
            result.as_ref().map(|_| ()),
            None,
        );
        let outcome = result.map_err(|e| self.error(rpc, &e))?;
        Ok(Response::new(outcome.to_proto()))
    }

    type GetSnapshotStream = Stream<pb::SnapshotChunk>;

    async fn get_snapshot(
        &self,
        req: Request<pb::GetSnapshotRequest>,
    ) -> Result<Response<Self::GetSnapshotStream>, Status> {
        let rpc = Rpc::GetSnapshot;
        let (caller, guard) = self.begin(&req, rpc)?;
        let finished = request::snapshot(
            req.get_ref(),
            taskfab_api::limits::defaults::SNAPSHOT_FINISHED_RUNS,
        );
        let snap = self
            .deadline(
                has_deadline(req.metadata()),
                self.shared.api.snapshot(&caller.cx, finished),
            )
            .await
            .map_err(|e| self.error(rpc, &e))?;
        let mut chunks = snapshot::chunks(&snap, self.shared.limits.snapshot_chunk_bytes);
        if let Some(first) = chunks.first_mut() {
            first.info = Some(self.info_message(&snap.info, &caller));
        }
        let items = tokio_stream::iter(chunks.into_iter().map(Ok));
        Ok(Response::new(self.guarded(
            caller,
            rpc,
            Box::pin(items),
            guard,
        )))
    }

    type SubscribeStream = Stream<pb::EventMessage>;

    async fn subscribe(
        &self,
        req: Request<pb::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let rpc = Rpc::Subscribe;
        let caller = self.authenticate(&req, rpc)?;
        let guard =
            self.shared
                .budgets
                .subscription(&caller.identity)
                .map_err(|Exceeded(what)| {
                    self.refuse(
                        &caller.identity,
                        &caller.peer,
                        rpc,
                        Code::ResourceExhausted,
                        what,
                        &format!("limit reached: {what}"),
                    )
                })?;
        let (from, filter) = request::subscribe(req.into_inner()).map_err(Self::invalid)?;
        let events = self
            .shared
            .api
            .subscribe(&caller.cx, from, filter)
            .await
            .map_err(|e| self.error(rpc, &e))?;
        let items = events.map(|item| match item {
            Ok(item) => Ok(item.to_proto()),
            Err(e) => Err(status::to_status(&e)),
        });
        Ok(Response::new(self.guarded(
            caller,
            rpc,
            Box::pin(items),
            guard,
        )))
    }

    async fn shutdown(
        &self,
        req: Request<pb::ShutdownRequest>,
    ) -> Result<Response<pb::ShutdownResponse>, Status> {
        let rpc = Rpc::Shutdown;
        let (caller, _guard) = self.begin(&req, rpc)?;
        let mode = request::shutdown(req.into_inner()).map_err(Self::invalid)?;
        let result = self.shared.api.shutdown(&caller.cx, mode).await;
        self.audit(&caller, rpc, "", result.as_ref().map(|_| ()), None);
        result.map_err(|e| self.error(rpc, &e))?;
        Ok(Response::new(pb::ShutdownResponse {}))
    }
}
