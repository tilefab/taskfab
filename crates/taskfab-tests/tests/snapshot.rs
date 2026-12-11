//! A snapshot stream that ends without its `last` chunk is discarded, and `GetSnapshot` is
//! asked again from its beginning (CLI-016): `taskfab-client` against a fake gRPC server
//! that truncates the first streams.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests fail on any unexpected value"
)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use common::engine;
use serde_json::json;
use taskfab::client::Client;
use taskfab::{ApiError, CallContext, Snapshot, SubmitOptions, TaskName};
use taskfab_protocol::pb::engine_server::{Engine, EngineServer};
use taskfab_protocol::{PROTOCOL_VERSION, ToProto, pb, snapshot};
use tonic::{Request, Response, Status};

fn cx() -> CallContext {
    CallContext::local("test").unwrap()
}

/// A server that knows `GetInfo` and `GetSnapshot` only, and cuts the last chunk off its
/// first `truncated` snapshot streams.
struct Truncating {
    info: pb::Info,
    snapshot: Snapshot,
    truncated: u32,
    calls: AtomicU32,
}

type Chunks = tokio_stream::Iter<std::vec::IntoIter<Result<pb::SnapshotChunk, Status>>>;
type Events = tokio_stream::Empty<Result<pb::EventMessage, Status>>;

impl Truncating {
    fn get_snapshot_impl(&self) -> Chunks {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let mut chunks = snapshot::chunks(&self.snapshot, 64);
        assert!(
            chunks.len() >= 2,
            "the snapshot fits in {} chunk",
            chunks.len()
        );
        if call < self.truncated {
            let last = chunks.pop().unwrap();
            assert!(last.last, "the cut chunk is the last one");
        }
        tokio_stream::iter(chunks.into_iter().map(Ok).collect::<Vec<_>>())
    }
}

/// The `Engine` impl of [`Truncating`]: `async_trait` sees the methods only once the macro
/// has written them, so the macro writes the whole impl.
macro_rules! engine_impl {
    ($($name:ident($req:ident) -> $resp:ident;)*) => {
        #[tonic::async_trait]
        impl Engine for Truncating {
            async fn get_info(
                &self,
                _request: Request<pb::GetInfoRequest>,
            ) -> Result<Response<pb::Info>, Status> {
                Ok(Response::new(self.info.clone()))
            }

            type GetSnapshotStream = Chunks;

            async fn get_snapshot(
                &self,
                _request: Request<pb::GetSnapshotRequest>,
            ) -> Result<Response<Chunks>, Status> {
                Ok(Response::new(self.get_snapshot_impl()))
            }

            type SubscribeStream = Events;

            async fn subscribe(
                &self,
                _request: Request<pb::SubscribeRequest>,
            ) -> Result<Response<Events>, Status> {
                Err(Status::unimplemented("subscribe"))
            }

            $(
                async fn $name(
                    &self,
                    _request: Request<pb::$req>,
                ) -> Result<Response<pb::$resp>, Status> {
                    Err(Status::unimplemented(stringify!($name)))
                }
            )*
        }
    };
}

engine_impl! {
    get_catalogue(GetCatalogueRequest) -> Catalogue;
    submit_run(SubmitRunRequest) -> SubmitRunResponse;
    cancel_run(CancelRunRequest) -> CancelRunResponse;
    get_run(GetRunRequest) -> Run;
    list_runs(ListRunsRequest) -> ListRunsResponse;
    wait_run(WaitRunRequest) -> Run;
    get_run_logs(GetRunLogsRequest) -> GetRunLogsResponse;
    list_schedules(ListSchedulesRequest) -> ListSchedulesResponse;
    get_schedule(GetScheduleRequest) -> Schedule;
    create_schedule(CreateScheduleRequest) -> Schedule;
    update_schedule(UpdateScheduleRequest) -> Schedule;
    delete_schedule(DeleteScheduleRequest) -> DeleteScheduleResponse;
    pause_schedule(PauseScheduleRequest) -> Schedule;
    resume_schedule(ResumeScheduleRequest) -> Schedule;
    trigger_schedule(TriggerScheduleRequest) -> TriggerScheduleResponse;
    shutdown(ShutdownRequest) -> ShutdownResponse;
}

/// A snapshot of a real engine, with enough runs to take several chunks, and a client of a
/// fake server that truncates its first `truncated` snapshot streams.
async fn setup(truncated: u32) -> (Snapshot, Arc<Truncating>, Client) {
    let engine = engine().await;
    let api = engine.api();
    let task: TaskName = "sleep".parse().unwrap();
    for _ in 0..4 {
        api.submit(&cx(), &task, json!({"ms": 60_000}), SubmitOptions::new())
            .await
            .unwrap();
    }
    let snapshot = api.snapshot(&cx(), 10).await.unwrap();
    let mut info = api.info(&cx()).await.unwrap().to_proto();
    info.protocol_version = PROTOCOL_VERSION.to_owned();
    let server = Arc::new(Truncating {
        info,
        snapshot: snapshot.clone(),
        truncated,
        calls: AtomicU32::new(0),
    });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = EngineServer::from_arc(Arc::clone(&server));
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming(tonic::transport::server::TcpIncoming::from(listener)),
    );
    let client = Client::builder(&format!("http://{address}"))
        .build()
        .unwrap();
    (snapshot, server, client)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_without_its_last_chunk_is_asked_again_from_its_beginning() {
    let (expected, server, client) = setup(2).await;
    let snapshot = client.api().snapshot(&cx(), 10).await.unwrap();
    assert_eq!(snapshot, expected);
    assert_eq!(
        server.calls.load(Ordering::SeqCst),
        3,
        "two cut streams, then a whole one"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_that_never_ends_is_unavailable_after_the_retries() {
    let (_, server, client) = setup(u32::MAX).await;
    let result = client.api().snapshot(&cx(), 10).await;
    assert!(
        matches!(result, Err(ApiError::Unavailable { .. })),
        "{result:?}"
    );
    assert_eq!(
        server.calls.load(Ordering::SeqCst),
        6,
        "1 call and 5 retries"
    );
}
