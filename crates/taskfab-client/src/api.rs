//! `EngineApi` over the protocol: deadlines, bounded retries, token rotation, snapshots
//! assembled from their chunks (CLIENT §2.2).

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;
use taskfab_api::{
    ApiError, ApiResult, CallContext, Catalogue, Cursor, EngineApi, EventFilter, EventStream, Info,
    LogRecord, Page, PageRequest, Run, RunFilter, RunId, RunSummary, Schedule, ScheduleRef,
    ScheduleSpec, ScheduleSummary, ScheduleUpdate, ShutdownMode, Snapshot, StreamItem,
    SubmitOptions, TaskName, Trigger, TriggerOutcome, limits,
};
use taskfab_mirror::{ConnectionError, ConnectionErrorKind};
use taskfab_protocol::convert::{ConvertError, FromProto};
use taskfab_protocol::pb::engine_client::EngineClient;
use taskfab_protocol::request::build;
use taskfab_protocol::snapshot::Assembler;
use taskfab_protocol::{pb, status};
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tonic::{Code, Status};

use crate::connection::{Inner, backoff, client, is_transport, not_sent, request};

/// The deadline of a unary call.
const CALL_DEADLINE: Duration = Duration::from_secs(30);
/// The deadline of a whole `GetSnapshot` stream.
const SNAPSHOT_DEADLINE: Duration = Duration::from_secs(60);
/// What a `WaitRun` gets beyond its own timeout.
const WAIT_MARGIN: Duration = Duration::from_secs(10);
/// The most automatic retries of one call.
const MAX_RETRIES: u32 = 5;
/// A `WaitRun` attempt cut after this long was waiting on the engine: it does not count as
/// a retry.
const WAITING: Duration = Duration::from_secs(1);

/// Which calls are retried automatically.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Retry {
    /// Only when the request was never sent.
    Never,
    /// Reads, `GetInfo`, `SubmitRun` with its key: after `Unavailable`, at most 5 times.
    Bounded,
    /// `WaitRun`: as `Bounded`, but a wait cut by a lost connection is free.
    Wait,
}

/// What an attempt is given.
struct Attempt {
    client: EngineClient<Channel>,
    token: Option<String>,
    /// The time left before the call's deadline.
    remaining: Duration,
    generation: u64,
}

/// The `EngineApi` of a client.
#[derive(Debug, Clone)]
pub(crate) struct Api(pub(crate) Arc<Inner>);

fn internal(e: ConvertError) -> ApiError {
    e.into_internal()
}

/// Refuses, as the engine would, the durations of a schedule that no message can carry:
/// they are never cut to fit (TRANSPORT §3.2).
fn check_schedule(trigger: Option<&Trigger>, jitter: Option<Duration>) -> ApiResult<()> {
    let too_long = |what: &str| ApiError::InvalidSchedule {
        message: format!("the {what} is longer than the longest duration"),
    };
    if let Some(Trigger::Interval { period, .. }) = trigger
        && !limits::duration_in_range(*period)
    {
        return Err(too_long("period"));
    }
    if jitter.is_some_and(|j| !limits::duration_in_range(j)) {
        return Err(too_long("jitter"));
    }
    Ok(())
}

impl Api {
    /// Runs `attempt` until it succeeds, fails for good, or the deadline passes.
    async fn call<R, F, Fut>(
        &self,
        retry: Retry,
        deadline: Duration,
        mut attempt: F,
    ) -> ApiResult<R>
    where
        F: FnMut(Attempt) -> Fut,
        Fut: Future<Output = Result<R, Status>>,
    {
        let end = Instant::now() + deadline;
        let mut retries = 0;
        let mut rotated = false;
        let mut last: Option<ApiError> = None;
        loop {
            let remaining = end.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(last.unwrap_or_else(|| ApiError::Unavailable {
                    message: "the call's deadline was reached".to_owned(),
                }));
            }
            let (channel, generation) = match self.0.channel().await {
                Ok(found) => found,
                Err(unready) => {
                    let error = unready.api_error();
                    if unready.fatal || retry == Retry::Never || retries >= MAX_RETRIES {
                        return Err(error);
                    }
                    retries += 1;
                    last = Some(error);
                    self.0.wait_ready(end).await;
                    continue;
                }
            };
            let token = self.0.token();
            let sent = Instant::now();
            let call = attempt(Attempt {
                client: client(channel),
                token: token.clone(),
                remaining,
                generation,
            });
            let status = match tokio::time::timeout(remaining, call).await {
                Ok(Ok(value)) => return Ok(value),
                Ok(Err(status)) => status,
                Err(_) => Status::deadline_exceeded("the call's deadline was reached"),
            };
            let unsent = not_sent(&status);
            let transport = unsent || is_transport(&status);
            if transport {
                let error = ConnectionError::new(ConnectionErrorKind::Other, status.message());
                self.0.lost(generation, error).await;
            }
            let error = if transport {
                lost_connection(&status)
            } else {
                status::from_status(&status)
            };
            if matches!(error, ApiError::Unauthenticated { .. }) && !rotated {
                if self
                    .0
                    .token_refused(token.as_deref(), status.message())
                    .await
                {
                    rotated = true;
                    continue;
                }
                return Err(error);
            }
            let unavailable = matches!(error, ApiError::Unavailable { .. });
            let may_retry = unsent || (retry != Retry::Never && unavailable);
            if !may_retry || Instant::now() >= end {
                return Err(error);
            }
            let free = retry == Retry::Wait && transport && !unsent && sent.elapsed() >= WAITING;
            if !free {
                if retries >= MAX_RETRIES {
                    return Err(error);
                }
                retries += 1;
            }
            last = Some(error);
            if transport {
                self.0.wait_ready(end).await;
            } else {
                let pause = Instant::now() + backoff(retries.max(1));
                tokio::time::sleep_until(pause.min(end)).await;
            }
        }
    }
}

#[async_trait]
impl EngineApi for Api {
    async fn info(&self, _cx: &CallContext) -> ApiResult<Info> {
        let message = self
            .call(Retry::Bounded, CALL_DEADLINE, |mut a| async move {
                let r = request(pb::GetInfoRequest {}, a.token.as_deref(), a.remaining);
                a.client.get_info(r).await.map(tonic::Response::into_inner)
            })
            .await?;
        Info::from_proto(message).map_err(internal)
    }

    async fn catalogue(&self, _cx: &CallContext) -> ApiResult<Catalogue> {
        let message = self
            .call(Retry::Bounded, CALL_DEADLINE, |mut a| async move {
                let r = request(pb::GetCatalogueRequest {}, a.token.as_deref(), a.remaining);
                a.client
                    .get_catalogue(r)
                    .await
                    .map(tonic::Response::into_inner)
            })
            .await?;
        Catalogue::from_proto(message).map_err(internal)
    }

    async fn submit(
        &self,
        _cx: &CallContext,
        task: &TaskName,
        params: Value,
        mut options: SubmitOptions,
    ) -> ApiResult<RunId> {
        // A submission is retried only with an idempotency key: the client makes one when
        // the caller gives none.
        let generated = options.idempotency_key.is_none();
        if generated {
            options.idempotency_key = Some(format!("tfab-client-{}", RunId::generate()));
        }
        let message = build::submit(task, &params, &options);
        let result = self
            .call(Retry::Bounded, CALL_DEADLINE, |mut a| {
                let m = message.clone();
                async move {
                    let r = request(m, a.token.as_deref(), a.remaining);
                    a.client
                        .submit_run(r)
                        .await
                        .map(tonic::Response::into_inner)
                }
            })
            .await;
        match result {
            Ok(answer) => answer.run_id.parse().map_err(|e| ApiError::Internal {
                message: format!("the server sent an invalid run id: {e}"),
            }),
            // Only an earlier attempt of this call can have used a key the client made.
            Err(ApiError::Duplicate { run }) if generated => Ok(run),
            Err(e) => Err(e),
        }
    }

    async fn cancel(&self, _cx: &CallContext, run: RunId, reason: Option<String>) -> ApiResult<()> {
        let message = build::cancel(run, reason);
        self.call(Retry::Never, CALL_DEADLINE, |mut a| {
            let m = message.clone();
            async move {
                let r = request(m, a.token.as_deref(), a.remaining);
                a.client.cancel_run(r).await.map(drop)
            }
        })
        .await
    }

    async fn get_run(&self, _cx: &CallContext, run: RunId) -> ApiResult<Run> {
        let message = self
            .call(Retry::Bounded, CALL_DEADLINE, |mut a| async move {
                let r = request(build::get_run(run), a.token.as_deref(), a.remaining);
                a.client.get_run(r).await.map(tonic::Response::into_inner)
            })
            .await?;
        Run::from_proto(message).map_err(internal)
    }

    async fn list_runs(
        &self,
        _cx: &CallContext,
        filter: RunFilter,
        page: PageRequest,
    ) -> ApiResult<Page<RunSummary>> {
        let message = build::list_runs(&filter, &page);
        let answer = self
            .call(Retry::Bounded, CALL_DEADLINE, |mut a| {
                let m = message.clone();
                async move {
                    let r = request(m, a.token.as_deref(), a.remaining);
                    a.client.list_runs(r).await.map(tonic::Response::into_inner)
                }
            })
            .await?;
        let items = answer
            .runs
            .into_iter()
            .map(RunSummary::from_proto)
            .collect::<Result<_, _>>()
            .map_err(internal)?;
        Ok(Page::new(items, answer.next_page_token))
    }

    async fn run_logs(
        &self,
        _cx: &CallContext,
        run: RunId,
        attempt: u32,
        page: PageRequest,
    ) -> ApiResult<Page<LogRecord>> {
        let message = build::run_logs(run, attempt, &page);
        let answer = self
            .call(Retry::Bounded, CALL_DEADLINE, |mut a| {
                let m = message.clone();
                async move {
                    let r = request(m, a.token.as_deref(), a.remaining);
                    a.client
                        .get_run_logs(r)
                        .await
                        .map(tonic::Response::into_inner)
                }
            })
            .await?;
        let items = answer
            .records
            .into_iter()
            .map(LogRecord::from_proto)
            .collect::<Result<_, _>>()
            .map_err(internal)?;
        Ok(Page::new(items, answer.next_page_token))
    }

    async fn wait(&self, _cx: &CallContext, run: RunId, timeout: Duration) -> ApiResult<Run> {
        let start = Instant::now();
        let message = self
            .call(
                Retry::Wait,
                timeout.saturating_add(WAIT_MARGIN),
                |mut a| async move {
                    // Each attempt waits for what is left of the caller's timeout.
                    let left = timeout.saturating_sub(start.elapsed());
                    let r = request(build::wait_run(run, left), a.token.as_deref(), a.remaining);
                    a.client.wait_run(r).await.map(tonic::Response::into_inner)
                },
            )
            .await?;
        Run::from_proto(message).map_err(internal)
    }

    async fn list_schedules(&self, _cx: &CallContext) -> ApiResult<Vec<ScheduleSummary>> {
        let answer = self
            .call(Retry::Bounded, CALL_DEADLINE, |mut a| async move {
                let r = request(pb::ListSchedulesRequest {}, a.token.as_deref(), a.remaining);
                a.client
                    .list_schedules(r)
                    .await
                    .map(tonic::Response::into_inner)
            })
            .await?;
        answer
            .schedules
            .into_iter()
            .map(ScheduleSummary::from_proto)
            .collect::<Result<_, _>>()
            .map_err(internal)
    }

    async fn get_schedule(&self, _cx: &CallContext, schedule: &ScheduleRef) -> ApiResult<Schedule> {
        let message = pb::GetScheduleRequest {
            schedule: build::schedule(schedule),
        };
        let answer = self
            .call(Retry::Bounded, CALL_DEADLINE, |mut a| {
                let m = message.clone();
                async move {
                    let r = request(m, a.token.as_deref(), a.remaining);
                    a.client
                        .get_schedule(r)
                        .await
                        .map(tonic::Response::into_inner)
                }
            })
            .await?;
        Schedule::from_proto(answer).map_err(internal)
    }

    async fn create_schedule(&self, _cx: &CallContext, spec: ScheduleSpec) -> ApiResult<Schedule> {
        check_schedule(Some(&spec.trigger), spec.jitter)?;
        let message = build::create_schedule(&spec);
        let answer = self
            .call(Retry::Never, CALL_DEADLINE, |mut a| {
                let m = message.clone();
                async move {
                    let r = request(m, a.token.as_deref(), a.remaining);
                    a.client
                        .create_schedule(r)
                        .await
                        .map(tonic::Response::into_inner)
                }
            })
            .await?;
        Schedule::from_proto(answer).map_err(internal)
    }

    async fn update_schedule(
        &self,
        _cx: &CallContext,
        schedule: &ScheduleRef,
        update: ScheduleUpdate,
    ) -> ApiResult<Schedule> {
        check_schedule(update.trigger.as_ref(), update.jitter)?;
        let message = build::update_schedule(schedule, &update);
        let answer = self
            .call(Retry::Never, CALL_DEADLINE, |mut a| {
                let m = message.clone();
                async move {
                    let r = request(m, a.token.as_deref(), a.remaining);
                    a.client
                        .update_schedule(r)
                        .await
                        .map(tonic::Response::into_inner)
                }
            })
            .await?;
        Schedule::from_proto(answer).map_err(internal)
    }

    async fn delete_schedule(&self, _cx: &CallContext, schedule: &ScheduleRef) -> ApiResult<()> {
        let message = pb::DeleteScheduleRequest {
            schedule: build::schedule(schedule),
        };
        self.call(Retry::Never, CALL_DEADLINE, |mut a| {
            let m = message.clone();
            async move {
                let r = request(m, a.token.as_deref(), a.remaining);
                a.client.delete_schedule(r).await.map(drop)
            }
        })
        .await
    }

    async fn pause_schedule(
        &self,
        _cx: &CallContext,
        schedule: &ScheduleRef,
    ) -> ApiResult<Schedule> {
        let message = pb::PauseScheduleRequest {
            schedule: build::schedule(schedule),
        };
        let answer = self
            .call(Retry::Never, CALL_DEADLINE, |mut a| {
                let m = message.clone();
                async move {
                    let r = request(m, a.token.as_deref(), a.remaining);
                    a.client
                        .pause_schedule(r)
                        .await
                        .map(tonic::Response::into_inner)
                }
            })
            .await?;
        Schedule::from_proto(answer).map_err(internal)
    }

    async fn resume_schedule(
        &self,
        _cx: &CallContext,
        schedule: &ScheduleRef,
    ) -> ApiResult<Schedule> {
        let message = pb::ResumeScheduleRequest {
            schedule: build::schedule(schedule),
        };
        let answer = self
            .call(Retry::Never, CALL_DEADLINE, |mut a| {
                let m = message.clone();
                async move {
                    let r = request(m, a.token.as_deref(), a.remaining);
                    a.client
                        .resume_schedule(r)
                        .await
                        .map(tonic::Response::into_inner)
                }
            })
            .await?;
        Schedule::from_proto(answer).map_err(internal)
    }

    async fn trigger_schedule(
        &self,
        _cx: &CallContext,
        schedule: &ScheduleRef,
    ) -> ApiResult<TriggerOutcome> {
        let message = pb::TriggerScheduleRequest {
            schedule: build::schedule(schedule),
        };
        let answer = self
            .call(Retry::Never, CALL_DEADLINE, |mut a| {
                let m = message.clone();
                async move {
                    let r = request(m, a.token.as_deref(), a.remaining);
                    a.client
                        .trigger_schedule(r)
                        .await
                        .map(tonic::Response::into_inner)
                }
            })
            .await?;
        TriggerOutcome::from_proto(answer).map_err(internal)
    }

    async fn snapshot(&self, _cx: &CallContext, finished_runs: u32) -> ApiResult<Snapshot> {
        // The chunks are applied only once the last one has arrived; a stream that breaks
        // before it is asked again from its beginning.
        self.call(Retry::Bounded, SNAPSHOT_DEADLINE, |mut a| async move {
            let r = request(
                build::snapshot(finished_runs),
                a.token.as_deref(),
                a.remaining,
            );
            let mut stream = a.client.get_snapshot(r).await?.into_inner();
            let mut assembler = Assembler::new();
            loop {
                let Some(chunk) = stream.message().await? else {
                    return Err(Status::unavailable(
                        "the snapshot stream ended before its last chunk",
                    ));
                };
                let last = assembler
                    .push(chunk)
                    .map_err(|e| Status::internal(format!("invalid snapshot chunk: {e}")))?;
                if last {
                    return assembler
                        .finish()
                        .map_err(|e| Status::internal(format!("invalid snapshot: {e}")));
                }
            }
        })
        .await
    }

    async fn subscribe(
        &self,
        _cx: &CallContext,
        from: Cursor,
        filter: EventFilter,
    ) -> ApiResult<EventStream> {
        let message = build::subscribe(&from, &filter);
        let (stream, generation, token) = self
            .call(Retry::Never, CALL_DEADLINE, |mut a| {
                let m = message.clone();
                async move {
                    let token = a.token.clone();
                    let r = request(m, a.token.as_deref(), a.remaining);
                    let stream = a.client.subscribe(r).await?.into_inner();
                    Ok((stream, a.generation, token))
                }
            })
            .await?;
        let inner = Arc::clone(&self.0);
        let (tx, rx) = mpsc::channel(64);
        tokio::spawn(async move {
            let mut stream = stream;
            loop {
                let next = tokio::select! {
                    next = stream.message() => next,
                    () = tx.closed() => break,
                };
                let item = match next {
                    Ok(Some(message)) => StreamItem::from_proto(message).map_err(internal),
                    Ok(None) => break,
                    Err(status) => {
                        Err(stream_error(&inner, &status, generation, token.as_deref()).await)
                    }
                };
                let end = item.is_err();
                if tx.send(item).await.is_err() || end {
                    break;
                }
            }
        });
        Ok(Box::pin(ReceiverStream::new(rx)))
    }

    async fn shutdown(&self, _cx: &CallContext, mode: ShutdownMode) -> ApiResult<()> {
        let message = build::shutdown(&mode);
        self.call(Retry::Never, CALL_DEADLINE, |mut a| async move {
            let r = request(message, a.token.as_deref(), a.remaining);
            a.client.shutdown(r).await.map(drop)
        })
        .await
    }
}

/// The error of a call cut by its connection, whatever code the transport gave it.
fn lost_connection(status: &Status) -> ApiError {
    ApiError::Unavailable {
        message: format!(
            "the connection to the server was lost: {}",
            status.message()
        ),
    }
}

/// The error that ends a subscription: the lost connection is reported, and a refused
/// token is checked against the token file once.
async fn stream_error(
    inner: &Arc<Inner>,
    status: &Status,
    generation: u64,
    token: Option<&str>,
) -> ApiError {
    if is_transport(status) {
        let error = ConnectionError::new(ConnectionErrorKind::Other, status.message());
        inner.lost(generation, error).await;
        return lost_connection(status);
    }
    match status::from_status(status) {
        ApiError::Unauthenticated { message } if status.code() == Code::Unauthenticated => {
            if inner.token_refused(token, &message).await {
                ApiError::Unavailable {
                    message: "the token was replaced: subscribe again".to_owned(),
                }
            } else {
                ApiError::Unauthenticated { message }
            }
        }
        other => other,
    }
}
