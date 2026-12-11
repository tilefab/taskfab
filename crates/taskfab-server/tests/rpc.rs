//! Every RPC over an in-memory connection: forwarding, roles, masking, audit, limits and
//! streams (TRANSPORT §3, §6, §7).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on any unexpected value"
)]

mod common;

use std::time::Duration;

use common::*;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use taskfab_protocol::pb;
use taskfab_protocol::snapshot::Assembler;
use taskfab_server::{Role, Rpc, ServerLimits};
use tonic::Code;

#[tokio::test]
async fn every_rpc_reaches_the_engine_as_the_caller() {
    let fake = Fake::new();
    let ids = Identities::new();
    let (handle, _) = memory_server(&fake, &ids, ServerLimits::default()).await;
    let mut client = memory_client(&handle).await;
    for rpc in Rpc::ALL {
        invoke(&mut client, rpc, &ids.admin, &fake)
            .await
            .unwrap_or_else(|s| panic!("{rpc:?}: {s:?}"));
    }
    let methods: Vec<_> = fake.calls().into_iter().map(|(m, _, _)| m).collect();
    for expected in [
        "info",
        "catalogue",
        "submit",
        "cancel",
        "get_run",
        "list_runs",
        "wait",
        "run_logs",
        "list_schedules",
        "get_schedule",
        "create_schedule",
        "update_schedule",
        "delete_schedule",
        "pause_schedule",
        "resume_schedule",
        "trigger_schedule",
        "snapshot",
        "subscribe",
        "shutdown",
    ] {
        assert!(
            methods.iter().any(|m| m == expected),
            "{expected} was not called"
        );
    }
    assert!(
        fake.calls()
            .iter()
            .all(|(_, actor, _)| actor == "token:admin"),
        "every call carries the caller's identity"
    );
}

#[tokio::test]
async fn each_rpc_needs_its_role() {
    let fake = Fake::new();
    let ids = Identities::new();
    let (handle, _) = memory_server(&fake, &ids, ServerLimits::default()).await;
    for role in [Role::Observer, Role::Operator, Role::Admin] {
        // A native connection is bound to one identity: one per role.
        let mut client = memory_client(&handle).await;
        for rpc in Rpc::ALL {
            let result = invoke(&mut client, rpc, ids.of(role), &fake).await;
            if role >= rpc.role() {
                result.unwrap_or_else(|s| panic!("{role:?} {rpc:?}: {s:?}"));
            } else {
                let status = result.expect_err("refused");
                assert_eq!(status.code(), Code::PermissionDenied, "{role:?} {rpc:?}");
                assert!(status.message().contains(rpc.role().as_str()));
            }
        }
    }
    let mut client = memory_client(&handle).await;
    let status = invoke(&mut client, Rpc::GetInfo, &ids.nobody, &fake)
        .await
        .unwrap_err();
    assert_eq!(
        status.code(),
        Code::PermissionDenied,
        "a token without a role"
    );
}

#[tokio::test]
async fn calls_without_valid_credentials_are_unauthenticated() {
    let fake = Fake::new();
    let ids = Identities::new();
    let (handle, records) = memory_server(&fake, &ids, ServerLimits::default()).await;
    let mut client = memory_client(&handle).await;

    let status = client.get_info(pb::GetInfoRequest {}).await.unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);

    let unknown = format!("tfab_{}", "A".repeat(43));
    let status = client
        .get_info(with_token(pb::GetInfoRequest {}, &unknown))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);
    assert!(!status.message().contains(&unknown));

    let mut request = tonic::Request::new(pb::GetInfoRequest {});
    request
        .metadata_mut()
        .insert("authorization", "Basic abc".parse().unwrap());
    let status = client.get_info(request).await.unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);

    assert!(fake.calls().is_empty(), "nothing reached the engine");
    let records = records.get().await;
    assert!(records.iter().any(|r| r.result == "unauthenticated"));
    assert!(records.iter().all(|r| !r.target.contains(&unknown)));
}

#[tokio::test]
async fn a_connection_keeps_its_first_identity() {
    let fake = Fake::new();
    let ids = Identities::new();
    let (handle, _) = memory_server(&fake, &ids, ServerLimits::default()).await;
    let mut client = memory_client(&handle).await;
    invoke(&mut client, Rpc::GetInfo, &ids.observer, &fake)
        .await
        .unwrap();
    let status = invoke(&mut client, Rpc::GetInfo, &ids.admin, &fake)
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);
    invoke(&mut client, Rpc::GetInfo, &ids.observer, &fake)
        .await
        .unwrap();
}

#[tokio::test]
async fn info_shows_the_caller_and_the_server() {
    let fake = Fake::new();
    let ids = Identities::new();
    let (handle, _) = memory_server(&fake, &ids, ServerLimits::default()).await;
    let mut client = memory_client(&handle).await;
    let info = client
        .get_info(with_token(pb::GetInfoRequest {}, &ids.restricted))
        .await
        .unwrap()
        .into_inner();
    let caller = info.caller.unwrap();
    assert_eq!(caller.identity, "token:restricted");
    assert_eq!(caller.roles, ["observer", "operator"]);
    assert_eq!(info.protocol_version, taskfab_protocol::PROTOCOL_VERSION);
    assert_eq!(info.server_version, env!("CARGO_PKG_VERSION"));
    assert_eq!(info.server_limits.unwrap().max_run_page_size, 500);
    assert_eq!(
        info.capabilities.iter().any(|c| c == "web"),
        cfg!(feature = "web")
    );
}

#[tokio::test]
async fn a_restricted_operator_acts_on_its_tasks_only() {
    let fake = Fake::new();
    let ids = Identities::new();
    let (handle, _) = memory_server(&fake, &ids, ServerLimits::default()).await;
    let mut client = memory_client(&handle).await;
    let submit = |task: &str| {
        with_token(
            pb::SubmitRunRequest {
                task: task.to_owned(),
                params_json: "{}".to_owned(),
                ..Default::default()
            },
            &ids.restricted,
        )
    };
    // `deploy` has the tag `prod`.
    client.submit_run(submit("deploy")).await.unwrap();
    let status = client.submit_run(submit("report")).await.unwrap_err();
    assert_eq!(status.code(), Code::PermissionDenied);
    // The run of the fake is a `deploy` run; the schedule `nightly` runs `deploy`.
    for rpc in [
        Rpc::CancelRun,
        Rpc::PauseSchedule,
        Rpc::ResumeSchedule,
        Rpc::TriggerSchedule,
    ] {
        invoke(&mut client, rpc, &ids.restricted, &fake)
            .await
            .unwrap_or_else(|s| panic!("{rpc:?}: {s:?}"));
    }
    assert_eq!(fake.calls_of("submit").len(), 1);
}

#[tokio::test]
async fn secrets_never_leave_the_server() {
    let fake = Fake::new();
    let ids = Identities::new();
    let (handle, records) = memory_server(&fake, &ids, ServerLimits::default()).await;
    let mut client = memory_client(&handle).await;

    let run = client
        .get_run(with_token(
            pb::GetRunRequest {
                run_id: fake.run.to_string(),
            },
            &ids.admin,
        ))
        .await
        .unwrap()
        .into_inner();
    let params: Value = serde_json::from_str(&run.params_json).unwrap();
    assert_eq!(params, json!({"password": "***", "region": "eu"}));

    let schedule = client
        .get_schedule(with_token(
            pb::GetScheduleRequest {
                schedule: schedule_ref("nightly"),
            },
            &ids.admin,
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(!schedule.params_json.contains(SECRET));

    let params = json!({"password": SECRET, "region": "eu"}).to_string();
    client
        .submit_run(with_token(
            pb::SubmitRunRequest {
                task: "deploy".to_owned(),
                params_json: params.clone(),
                ..Default::default()
            },
            &ids.admin,
        ))
        .await
        .unwrap();
    // The engine gets the secret: it needs it.
    assert!(fake.calls_of("submit")[0].1.contains(SECRET));

    // An error that quotes the secret is redacted.
    let status = client
        .submit_run(with_token(
            pb::SubmitRunRequest {
                task: "deploy".to_owned(),
                params_json: json!({"password": SECRET, "fail": true}).to_string(),
                ..Default::default()
            },
            &ids.admin,
        ))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    let back = taskfab_protocol::status::from_status(&status);
    assert!(!format!("{back:?}").contains(SECRET), "{back:?}");
    assert!(!status.message().contains(SECRET));

    let records = records.get().await;
    let submit = records
        .iter()
        .find(|r| r.rpc == "SubmitRun" && r.result == "ok")
        .unwrap();
    assert_eq!(submit.identity, "token:admin");
    assert_eq!(submit.target, "deploy");
    assert_eq!(submit.params_bytes, Some(params.len()));
    let masked = json!({"password": "***", "region": "eu"}).to_string();
    let hash: String = Sha256::digest(masked.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(submit.params_sha256.as_deref(), Some(hash.as_str()));
    let line = format!("{records:?}");
    assert!(!line.contains(SECRET), "the audit holds no secret");
}

#[tokio::test]
async fn only_mutating_calls_are_audited() {
    let fake = Fake::new();
    let ids = Identities::new();
    let (handle, records) = memory_server(&fake, &ids, ServerLimits::default()).await;
    let mut client = memory_client(&handle).await;
    for rpc in Rpc::ALL {
        invoke(&mut client, rpc, &ids.admin, &fake).await.unwrap();
    }
    let audited: Vec<_> = records.get().await.into_iter().map(|r| r.rpc).collect();
    let mut expected: Vec<_> = Rpc::ALL
        .iter()
        .filter(|r| r.is_mutating())
        .map(|r| r.name().to_owned())
        .collect();
    let mut audited_sorted = audited.clone();
    audited_sorted.sort();
    expected.sort();
    assert_eq!(audited_sorted, expected);
}

#[tokio::test]
async fn internal_errors_carry_no_detail() {
    let fake = Fake::new();
    let ids = Identities::new();
    let (handle, _) = memory_server(&fake, &ids, ServerLimits::default()).await;
    let mut client = memory_client(&handle).await;
    let status = client
        .get_schedule(with_token(
            pb::GetScheduleRequest {
                schedule: schedule_ref("boom"),
            },
            &ids.observer,
        ))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Internal);
    assert_eq!(status.message(), taskfab_protocol::status::INTERNAL_MESSAGE);
    assert!(!format!("{status:?}").contains("secret-path"));
}

#[tokio::test]
async fn malformed_requests_are_invalid_arguments() {
    let fake = Fake::new();
    let ids = Identities::new();
    let (handle, _) = memory_server(&fake, &ids, ServerLimits::default()).await;
    let mut client = memory_client(&handle).await;
    let status = client
        .get_run(with_token(
            pb::GetRunRequest {
                run_id: "not-a-run".to_owned(),
            },
            &ids.operator,
        ))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    let status = client
        .submit_run(with_token(
            pb::SubmitRunRequest {
                task: "deploy".to_owned(),
                params_json: "{not json".to_owned(),
                ..Default::default()
            },
            &ids.operator,
        ))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(fake.calls_of("submit").is_empty());
}

#[tokio::test]
async fn pages_and_waits_are_bounded() {
    let fake = Fake::new();
    let ids = Identities::new();
    let (handle, _) = memory_server(&fake, &ids, ServerLimits::default()).await;
    let mut client = memory_client(&handle).await;

    client
        .list_runs(with_token(
            pb::ListRunsRequest {
                page_size: 100_000,
                ..Default::default()
            },
            &ids.observer,
        ))
        .await
        .unwrap();
    assert_eq!(fake.calls_of("list_runs")[0].1, "Some(500)");

    client
        .wait_run(with_token(
            pb::WaitRunRequest {
                run_id: fake.run.to_string(),
                timeout: Some(prost_types::Duration {
                    seconds: 7200,
                    nanos: 0,
                }),
            },
            &ids.observer,
        ))
        .await
        .unwrap();
    assert_eq!(fake.calls_of("wait")[0].1, "3600");
}

#[tokio::test]
async fn a_log_page_stops_at_one_mebibyte() {
    let fake = Fake::new();
    let ids = Identities::new();
    let (handle, _) = memory_server(&fake, &ids, ServerLimits::default()).await;
    let mut client = memory_client(&handle).await;
    let page = client
        .get_run_logs(with_token(
            pb::GetRunLogsRequest {
                run_id: fake.run.to_string(),
                attempt: 1,
                page_size: 5_000,
                page_token: None,
            },
            &ids.observer,
        ))
        .await
        .unwrap()
        .into_inner();
    let asked: Vec<_> = fake
        .calls_of("run_logs")
        .into_iter()
        .map(|(_, d)| d)
        .collect();
    // Capped at 1 000 lines, then asked again for the lines that fit in 1 MiB.
    assert_eq!(asked[0], "1000");
    let fits = (1024 * 1024) / (LOG_LINE_BYTES + "fake".len() + 2);
    assert_eq!(asked[1], fits.to_string());
    assert_eq!(page.records.len(), fits);
    let bytes: usize = page.records.iter().map(|r| r.message.len()).sum();
    assert!(bytes <= 1024 * 1024);
    assert_eq!(page.last_line, fits as u64);
    // The token is the engine's, after the last line sent.
    assert_eq!(
        page.next_page_token.as_deref(),
        Some(format!("after-{fits}").as_str())
    );
}

#[tokio::test]
async fn a_snapshot_comes_in_chunks_with_the_caller() {
    let fake = Fake::new();
    let ids = Identities::new();
    let limits = ServerLimits::default().snapshot_chunk_bytes(4096);
    let (handle, _) = memory_server(&fake, &ids, limits).await;
    let mut client = memory_client(&handle).await;
    let mut stream = client
        .get_snapshot(with_token(
            pb::GetSnapshotRequest {
                finished_runs: Some(400),
            },
            &ids.observer,
        ))
        .await
        .unwrap()
        .into_inner();
    let mut chunks = Vec::new();
    while let Some(chunk) = stream.message().await.unwrap() {
        chunks.push(chunk);
    }
    assert!(chunks.len() > 2, "{} chunks", chunks.len());
    assert!(chunks.last().unwrap().last);
    let caller = chunks[0].info.as_ref().unwrap().caller.as_ref().unwrap();
    assert_eq!(caller.identity, "token:observer");
    let mut assembler = Assembler::new();
    for chunk in chunks {
        assembler.push(chunk).unwrap();
    }
    let snapshot = assembler.finish().unwrap();
    assert_eq!(snapshot.finished_runs.len(), 400);
    assert_eq!(snapshot.cursor.seq, 42);
}

#[tokio::test]
async fn calls_of_one_identity_are_bounded() {
    let fake = Fake::new();
    let ids = Identities::new();
    let limits = ServerLimits::default()
        .calls_per_identity(1)
        .submissions(1, 2)
        .subscriptions_per_identity(1);
    let (handle, records) = memory_server(&fake, &ids, limits).await;
    let mut slow = memory_client(&handle).await;
    let mut client = memory_client(&handle).await;

    // A WaitRun of 2 s holds the only call slot of `operator`.
    let run = fake.run.to_string();
    let token = ids.operator.clone();
    let waiting = tokio::spawn(async move {
        slow.wait_run(with_token(
            pb::WaitRunRequest {
                run_id: run,
                timeout: Some(prost_types::Duration {
                    seconds: 2,
                    nanos: 0,
                }),
            },
            &token,
        ))
        .await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let status = invoke(&mut client, Rpc::GetInfo, &ids.operator, &fake)
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted);
    // Another identity is not affected.
    let mut other = memory_client(&handle).await;
    invoke(&mut other, Rpc::GetInfo, &ids.observer, &fake)
        .await
        .unwrap();
    let _ = waiting.await.unwrap();
    invoke(&mut client, Rpc::GetInfo, &ids.operator, &fake)
        .await
        .unwrap();

    // A burst of 2 submissions.
    for expected in [true, true, false] {
        let result = invoke(&mut client, Rpc::SubmitRun, &ids.operator, &fake).await;
        assert_eq!(result.is_ok(), expected, "{result:?}");
    }
    assert_eq!(
        invoke(&mut client, Rpc::SubmitRun, &ids.operator, &fake)
            .await
            .unwrap_err()
            .code(),
        Code::ResourceExhausted
    );

    // One subscription.
    let open = client
        .subscribe(with_token(
            pb::SubscribeRequest {
                from: Some(pb::Cursor {
                    instance: fake.instance.to_string(),
                    seq: 0,
                }),
                filter: None,
            },
            &ids.operator,
        ))
        .await
        .unwrap();
    let status = invoke(&mut client, Rpc::Subscribe, &ids.operator, &fake)
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted);
    drop(open);
    tokio::time::sleep(Duration::from_millis(200)).await;
    invoke(&mut client, Rpc::Subscribe, &ids.operator, &fake)
        .await
        .unwrap();

    assert!(records.get().await.iter().any(|r| r.result == "limit"));
}

#[tokio::test]
async fn connections_are_bounded() {
    let fake = Fake::new();
    let ids = Identities::new();
    let limits = ServerLimits::default()
        .local_connections(3)
        .connections_per_identity(1);
    let (handle, _) = memory_server(&fake, &ids, limits).await;
    let mut first = memory_client(&handle).await;
    invoke(&mut first, Rpc::GetInfo, &ids.observer, &fake)
        .await
        .unwrap();
    let mut second = memory_client(&handle).await;
    let status = invoke(&mut second, Rpc::GetInfo, &ids.observer, &fake)
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted);
    // The second connection is not bound: another identity can use it.
    invoke(&mut second, Rpc::GetInfo, &ids.admin, &fake)
        .await
        .unwrap();
    let _third = handle.connect_in_memory().await.unwrap();
    assert!(
        handle.connect_in_memory().await.is_err(),
        "3 local connections"
    );
}

fn subscribe_request(fake: &Fake, token: &str) -> tonic::Request<pb::SubscribeRequest> {
    with_token(
        pb::SubscribeRequest {
            from: Some(pb::Cursor {
                instance: fake.instance.to_string(),
                seq: 0,
            }),
            filter: None,
        },
        token,
    )
}

#[tokio::test]
async fn a_revoked_token_ends_its_streams() {
    let fake = Fake::new();
    let ids = Identities::new();
    let dir = scratch("revoke");
    let tokens = dir.join("tokens.toml");
    let roles = dir.join("roles.toml");
    write_private(&tokens, &ids.tokens_toml);
    write_private(&roles, &ids.roles_toml);
    let handle = taskfab_server::Server::builder(fake.clone())
        .listen_in_memory()
        .tokens(taskfab_server::TokenStore::from_file(&tokens).unwrap())
        .roles(taskfab_server::RoleMap::from_file(&roles).unwrap())
        .limits(ServerLimits::default().stream_token_check(Duration::from_millis(100)))
        .build()
        .unwrap()
        .start()
        .await
        .unwrap();
    let mut client = memory_client(&handle).await;
    let mut stream = client
        .subscribe(subscribe_request(&fake, &ids.observer))
        .await
        .unwrap()
        .into_inner();
    fake.publish(1).await;
    let first = stream.message().await.unwrap().unwrap();
    assert!(first.item.is_some());

    // An invalid role file: the reload fails and nothing changes.
    write_private(
        &roles,
        "[[roles]]\nidentity = \"nobody\"\nroles = [\"admin\"]\n",
    );
    assert!(handle.reload_auth().is_err());
    tokio::time::sleep(Duration::from_millis(300)).await;
    fake.publish(2).await;
    assert!(stream.message().await.unwrap().is_some(), "still open");

    // The token of `observer` is removed.
    write_private(&roles, &ids.roles_toml);
    let kept: String = ids
        .tokens_toml
        .split("[[tokens]]")
        .filter(|t| !t.trim().is_empty() && !t.contains("\"observer\""))
        .map(|t| format!("[[tokens]]{t}"))
        .collect();
    write_private(&tokens, &kept);
    handle.reload_auth().unwrap();
    let status = tokio::time::timeout(Duration::from_secs(5), stream.message())
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);
    let status = invoke(
        &mut memory_client(&handle).await,
        Rpc::GetInfo,
        &ids.observer,
        &fake,
    )
    .await
    .unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);
    invoke(&mut client, Rpc::GetInfo, &ids.observer, &fake)
        .await
        .unwrap_err();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn an_expired_token_ends_its_streams() {
    let fake = Fake::new();
    let expires = taskfab_api::jiff::Timestamp::now() + Duration::from_secs(1);
    let generated = taskfab_server::generate_token("brief", Some(expires)).unwrap();
    let handle = taskfab_server::Server::builder(fake.clone())
        .listen_in_memory()
        .tokens(taskfab_server::TokenStore::from_toml(&generated.line).unwrap())
        .roles(
            taskfab_server::RoleMap::default()
                .grant("token:brief", Role::Observer)
                .unwrap(),
        )
        .limits(ServerLimits::default().stream_token_check(Duration::from_millis(100)))
        .build()
        .unwrap()
        .start()
        .await
        .unwrap();
    let mut client = memory_client(&handle).await;
    let mut stream = client
        .subscribe(subscribe_request(&fake, &generated.token))
        .await
        .unwrap()
        .into_inner();
    let status = tokio::time::timeout(Duration::from_secs(5), stream.message())
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);
    let status = invoke(&mut client, Rpc::GetInfo, &generated.token, &fake)
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);
    assert!(status.message().contains("expired"));
}

#[tokio::test]
async fn a_shutdown_ends_the_open_streams() {
    let fake = Fake::new();
    let ids = Identities::new();
    let (handle, _) = memory_server(&fake, &ids, ServerLimits::default()).await;
    let mut client = memory_client(&handle).await;
    let mut stream = client
        .subscribe(subscribe_request(&fake, &ids.observer))
        .await
        .unwrap()
        .into_inner();
    let stopping = tokio::spawn(handle.shutdown(Duration::from_secs(2)));
    let end = tokio::time::timeout(Duration::from_secs(5), stream.message())
        .await
        .unwrap();
    match end {
        Err(status) => assert_eq!(status.code(), Code::Unavailable),
        Ok(None) => {}
        Ok(Some(m)) => panic!("unexpected message {m:?}"),
    }
    tokio::time::timeout(Duration::from_secs(5), stopping)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn an_idle_connection_is_closed() {
    let fake = Fake::new();
    let ids = Identities::new();
    let limits = ServerLimits::default().idle_timeout(Duration::from_millis(300));
    let (handle, _) = memory_server(&fake, &ids, limits).await;

    let mut idle = memory_client(&handle).await;
    invoke(&mut idle, Rpc::GetInfo, &ids.observer, &fake)
        .await
        .unwrap();

    // A connection with an open stream is not idle.
    let mut busy = memory_client(&handle).await;
    let mut stream = busy
        .subscribe(subscribe_request(&fake, &ids.observer))
        .await
        .unwrap()
        .into_inner();

    tokio::time::sleep(Duration::from_millis(900)).await;
    let status = invoke(&mut idle, Rpc::GetInfo, &ids.observer, &fake)
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");

    fake.publish(1).await;
    assert!(stream.message().await.unwrap().is_some());
    invoke(&mut busy, Rpc::GetInfo, &ids.observer, &fake)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_shutdown_cuts_the_calls_still_running_after_its_grace() {
    let fake = Fake::new();
    let ids = Identities::new();
    let (handle, _) = memory_server(&fake, &ids, ServerLimits::default()).await;
    let mut client = memory_client(&handle).await;
    let run = fake.run.to_string();
    let token = ids.observer.clone();
    let waiting = tokio::spawn(async move {
        client
            .wait_run(with_token(
                pb::WaitRunRequest {
                    run_id: run,
                    timeout: Some(prost_types::Duration {
                        seconds: 5,
                        nanos: 0,
                    }),
                },
                &token,
            ))
            .await
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let started = std::time::Instant::now();
    handle.shutdown(Duration::from_millis(200)).await;
    let result = tokio::time::timeout(Duration::from_secs(2), waiting)
        .await
        .expect("the call was cut")
        .unwrap();
    assert!(result.is_err(), "{result:?}");
    assert!(started.elapsed() < Duration::from_secs(2));
}
