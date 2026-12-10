//! Process tasks run through the engine (Unix): arguments, environment, output file,
//! exit codes, cancellation of the process group, and the temporary directory.
#![cfg(unix)]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::single_range_in_vec_init,
    reason = "test helpers fail the test on any unexpected value; exit code lists"
)]

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use taskfab_api::{
    AttemptOutcome, CallContext, EngineApi, ExecutionPolicy, PageRequest, RetryPolicy, Run, RunId,
    RunState, SubmitOptions, TaskName,
};
use taskfab_core::testing::TestClock;
use taskfab_core::{Engine, ExitOutcome, ProcessSpec, TaskSpec};

fn cx() -> CallContext {
    CallContext::local("tester").unwrap()
}

fn sh(script: &str) -> ProcessSpec {
    ProcessSpec::new("/bin/sh").arg("-c").arg(script.to_owned())
}

fn schema(properties: Value) -> Value {
    json!({ "type": "object", "properties": properties })
}

async fn engine(tasks: Vec<TaskSpec>) -> (Engine, Arc<dyn EngineApi>, TestClock) {
    let clock = TestClock::at_default();
    let mut b = Engine::builder().clock(clock.clone());
    for t in tasks {
        b = b.task(t);
    }
    let engine = b.build().unwrap();
    engine.start().await.unwrap();
    let api = engine.api();
    (engine, api, clock)
}

async fn submit(api: &Arc<dyn EngineApi>, task: &str, params: Value) -> RunId {
    api.submit(
        &cx(),
        &TaskName::try_from(task).unwrap(),
        params,
        SubmitOptions::new(),
    )
    .await
    .unwrap()
}

/// Waits (in real time) for the end of the run, advancing the test clock past backoffs.
async fn finish(api: &Arc<dyn EngineApi>, clock: &TestClock, run: RunId) -> Run {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let r = api.get_run(&cx(), run).await.unwrap();
        if r.state.is_terminal() {
            return r;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "run still {:?}",
            r.state
        );
        if r.state == RunState::Retrying {
            clock.advance(Duration::from_secs(1));
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn log_lines(api: &Arc<dyn EngineApi>, run: RunId, attempt: u32) -> Vec<String> {
    api.run_logs(&cx(), run, attempt, PageRequest::first())
        .await
        .unwrap()
        .items
        .into_iter()
        .map(|r| r.message)
        .collect()
}

#[tokio::test]
async fn a_process_gets_its_variables_and_writes_its_output_file() {
    let script = r#"
        dir=$(dirname "$TASKFAB_OUTPUT")
        echo "manifest=${CARGO_MANIFEST_DIR:-absent} path=${PATH:+set} added=$GREETING"
        printf '{"summary":"run %s attempt %s","data":{"dir":"%s"}}' \
            "$TASKFAB_RUN_ID" "$TASKFAB_ATTEMPT" "$dir" > "$TASKFAB_OUTPUT"
    "#;
    let (_e, api, clock) = engine(vec![TaskSpec::process(
        "out",
        sh(script).env("GREETING", "hello"),
    )])
    .await;
    let run = submit(&api, "out", json!({})).await;
    let done = finish(&api, &clock, run).await;
    assert_eq!(done.state, RunState::Succeeded, "{:?}", done.error);
    let output = done.output.unwrap();
    assert_eq!(
        output.summary.as_deref(),
        Some(format!("run {run} attempt 1").as_str())
    );
    // The process saw only the inherited list, plus what the definition adds.
    assert_eq!(
        log_lines(&api, run, 1).await,
        ["manifest=absent path=set added=hello"]
    );
    // The private directory of the output file is removed.
    let dir = output.data.unwrap()["dir"].as_str().unwrap().to_owned();
    assert!(!dir.is_empty());
    assert!(!std::path::Path::new(&dir).exists(), "{dir} still exists");
}

#[tokio::test]
async fn arguments_come_from_parameters_without_a_shell() {
    let props = schema(json!({
        "word": { "type": "string" },
        "opt": { "type": "string" },
    }));
    let (_e, api, clock) = engine(vec![
        TaskSpec::process(
            "plain",
            ProcessSpec::new("/bin/echo")
                .arg("a")
                .arg_param("opt")
                .arg_param("word")
                .arg("b"),
        )
        .params_schema_json(props.clone()),
        TaskSpec::process(
            "after",
            ProcessSpec::new("/bin/echo")
                .arg("x")
                .end_of_options()
                .arg_param("word"),
        )
        .params_schema_json(props),
    ])
    .await;
    // A parameter is one argument: no shell splits or expands it.
    let run = submit(&api, "plain", json!({ "word": "$HOME; rm *" })).await;
    finish(&api, &clock, run).await;
    assert_eq!(log_lines(&api, run, 1).await, ["a $HOME; rm * b"]);
    // A leading `-` is refused in a positional argument, but not after `--`.
    let refused = api
        .submit(
            &cx(),
            &TaskName::try_from("plain").unwrap(),
            json!({ "word": "-rf" }),
            SubmitOptions::new(),
        )
        .await;
    assert_eq!(refused.map_err(|e| e.code()), Err("invalid_params"));
    let run = submit(&api, "after", json!({ "word": "-rf" })).await;
    finish(&api, &clock, run).await;
    assert_eq!(log_lines(&api, run, 1).await, ["x -- -rf"]);
}

#[tokio::test]
async fn exit_codes_decide_the_outcome() {
    let policy = ExecutionPolicy::default()
        .retries(RetryPolicy::fixed(3, Duration::from_secs(1)).jitter(false));
    let spec = |code: i32| {
        sh(&format!("exit {code}"))
            .permanent_exit_codes([3..=3])
            .retryable_exit_codes([4..=4])
            .default_exit_outcome(ExitOutcome::Permanent)
    };
    let (_e, api, clock) = engine(vec![
        TaskSpec::process("permanent", spec(3)).policy(policy.clone()),
        TaskSpec::process("retryable", spec(4)).policy(policy.clone()),
        TaskSpec::process("unlisted", spec(9)).policy(policy),
    ])
    .await;
    for (task, attempts, outcome) in [
        ("permanent", 1, AttemptOutcome::Permanent),
        ("retryable", 3, AttemptOutcome::Retryable),
        ("unlisted", 1, AttemptOutcome::Permanent),
    ] {
        let run = submit(&api, task, json!({})).await;
        let done = finish(&api, &clock, run).await;
        assert_eq!(done.state, RunState::Failed, "{task}");
        assert_eq!(done.attempts.len(), attempts, "{task}");
        assert_eq!(done.attempts[0].outcome, Some(outcome), "{task}");
        assert!(
            done.attempts[0]
                .error
                .as_deref()
                .unwrap()
                .contains("exited with code")
        );
    }
}

#[tokio::test]
async fn a_cancel_reaches_the_children_of_the_process() {
    let script = r#"
        sleep 300 &
        echo "child $!"
        wait
    "#;
    let (_e, api, clock) = engine(vec![TaskSpec::process("tree", sh(script))]).await;
    let run = submit(&api, "tree", json!({})).await;
    let mut pid = None;
    for _ in 0..2000 {
        if let Some(line) = log_lines(&api, run, 1).await.first() {
            pid = line.strip_prefix("child ").map(str::to_owned);
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let pid = pid.expect("the process never logged its child");
    let alive = |pid: &str| {
        std::process::Command::new("kill")
            .args(["-0", pid])
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap()
            .success()
    };
    assert!(alive(&pid));
    api.cancel(&cx(), run, None).await.unwrap();
    let done = finish(&api, &clock, run).await;
    assert_eq!(done.state, RunState::Cancelled);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while alive(&pid) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the child {pid} outlived the cancellation"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[test]
fn a_definition_cannot_add_a_taskfab_variable() {
    let built = Engine::builder()
        .task(TaskSpec::process("bad", sh("true").env("TASKFAB_X", "1")))
        .build();
    assert!(built.is_err());
}
