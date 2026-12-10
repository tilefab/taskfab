//! ENG-002: whatever the calls, a run follows the state machine (ENGINE §4) and never
//! leaves a terminal state. A property test drives an engine with random operations and
//! checks every run's events.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on any unexpected value"
)]

use std::collections::HashMap;
use std::time::Duration;

use async_trait::async_trait;
use proptest::prelude::*;
use serde_json::{Value, json};
use taskfab_api::{
    CallContext, EventFilter, EventPayload, ExecutionPolicy, RetryPolicy, RunId, RunState,
    StreamItem, SubmitOptions, TaskName,
};
use taskfab_core::testing::TestClock;
use taskfab_core::{Engine, Output, RunContext, TaskError, TaskHandler, TaskSpec};

struct Succeeds;
#[async_trait]
impl TaskHandler for Succeeds {
    async fn run(&self, _: RunContext, _: Value) -> Result<Output, TaskError> {
        Ok(Output::new())
    }
}

struct Retries;
#[async_trait]
impl TaskHandler for Retries {
    async fn run(&self, ctx: RunContext, _: Value) -> Result<Output, TaskError> {
        if ctx.attempt() < 3 {
            Err(TaskError::retryable("not yet"))
        } else {
            Ok(Output::new())
        }
    }
}

struct Blocks;
#[async_trait]
impl TaskHandler for Blocks {
    async fn run(&self, ctx: RunContext, _: Value) -> Result<Output, TaskError> {
        ctx.cancelled().await;
        Err(TaskError::Cancelled)
    }
}

struct Panics;
#[async_trait]
impl TaskHandler for Panics {
    async fn run(&self, _: RunContext, _: Value) -> Result<Output, TaskError> {
        panic!("a test panic")
    }
}

const TASKS: [&str; 4] = ["succeeds", "retries", "blocks", "panics"];

#[derive(Debug, Clone)]
enum Op {
    Submit { task: usize, delay: Option<u64> },
    Cancel(usize),
    Advance(u64),
    Yield,
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (0..TASKS.len(), prop::option::of(0u64..5))
            .prop_map(|(task, delay)| Op::Submit { task, delay }),
        2 => (0usize..16).prop_map(Op::Cancel),
        2 => (0u64..4).prop_map(Op::Advance),
        1 => Just(Op::Yield),
    ]
}

fn allowed(from: Option<RunState>, to: RunState) -> bool {
    use RunState::*;
    match from {
        None => to == Queued,
        Some(Queued) => matches!(to, Running | Cancelled | Failed),
        Some(Running) => matches!(
            to,
            Retrying | Queued | Succeeded | Failed | Cancelled | TimedOut | Interrupted
        ),
        Some(Retrying) => matches!(to, Queued | Cancelled),
        Some(_) => false,
    }
}

async fn scenario(ops: Vec<Op>) -> Result<(), String> {
    let clock = TestClock::at_default();
    let fixed = || {
        ExecutionPolicy::default()
            .retries(RetryPolicy::fixed(3, Duration::from_secs(1)).jitter(false))
    };
    let engine = Engine::builder()
        .clock(clock.clone())
        .max_running(2)
        .task(TaskSpec::new("succeeds", Succeeds))
        .task(TaskSpec::new("retries", Retries).policy(fixed()))
        .task(TaskSpec::new("blocks", Blocks))
        .task(TaskSpec::new("panics", Panics).policy(fixed()))
        .build()
        .unwrap();
    engine.start().await.unwrap();
    let api = engine.api();
    let cx = CallContext::local("tester").unwrap();
    let snap = api.snapshot(&cx, 0).await.unwrap();
    let mut stream = api
        .subscribe(&cx, snap.cursor, EventFilter::new())
        .await
        .unwrap();

    let mut runs: Vec<RunId> = Vec::new();
    for op in ops {
        match op {
            Op::Submit { task, delay } => {
                let mut options = SubmitOptions::new();
                if let Some(d) = delay {
                    let at = taskfab_core::Clock::now(&clock)
                        .checked_add(jiff::SignedDuration::from_secs(d as i64))
                        .unwrap();
                    options = options.not_before(at);
                }
                let id = api
                    .submit(
                        &cx,
                        &TaskName::try_from(TASKS[task]).unwrap(),
                        json!({}),
                        options,
                    )
                    .await
                    .unwrap();
                runs.push(id);
            }
            Op::Cancel(i) => {
                if let Some(id) = runs.get(i % runs.len().max(1)) {
                    // Any answer is fine: the run may have ended already.
                    let _ = api.cancel(&cx, *id, None).await;
                }
            }
            Op::Advance(secs) => clock.advance(Duration::from_secs(secs)),
            Op::Yield => tokio::task::yield_now().await,
        }
    }
    // Settle: cancel what blocks, run out the backoffs and delays.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let mut active = 0;
        for id in &runs {
            let r = api.get_run(&cx, *id).await.unwrap();
            if !r.state.is_terminal() {
                active += 1;
                if r.task.as_str() == "blocks" {
                    let _ = api.cancel(&cx, *id, None).await;
                }
            }
        }
        if active == 0 {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            return Err(format!("{active} runs never ended"));
        }
        clock.advance(Duration::from_secs(1));
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    // Every event up to now, checked run by run.
    let mut states: HashMap<RunId, RunState> = HashMap::new();
    let mut attempts: HashMap<RunId, u32> = HashMap::new();
    let mut finished = 0;
    while finished < runs.len() {
        let item = tokio::time::timeout(
            Duration::from_secs(5),
            std::future::poll_fn(|c| stream.as_mut().poll_next(c)),
        )
        .await
        .map_err(|_| "an event is missing".to_owned())?
        .ok_or("the stream ended")?
        .map_err(|e| e.to_string())?;
        let StreamItem::Event(event) = item else {
            continue;
        };
        let (run, to) = match &event.payload {
            EventPayload::RunQueued { run } => (run.id, RunState::Queued),
            EventPayload::RunStarted { run, attempt } => {
                let last = attempts.insert(run.id, *attempt).unwrap_or(0);
                if *attempt <= last {
                    return Err(format!("run {}: attempt {attempt} after {last}", run.id));
                }
                (run.id, RunState::Running)
            }
            EventPayload::RunRetrying { run, .. } => (run.id, RunState::Retrying),
            EventPayload::RunFinished { run, state, .. } => {
                finished += 1;
                (run.id, *state)
            }
            _ => continue,
        };
        let from = states.get(&run).copied();
        if !allowed(from, to) {
            return Err(format!("run {run}: {from:?} -> {to:?}"));
        }
        states.insert(run, to);
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn runs_follow_the_state_machine(ops in prop::collection::vec(op(), 1..24)) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let outcome = rt.block_on(scenario(ops));
        prop_assert!(outcome.is_ok(), "{}", outcome.unwrap_err());
    }
}
