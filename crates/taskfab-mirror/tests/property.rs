//! Property test of the mirror: a random sequence of engine operations, observed through a
//! mirror with random disconnections, slow reading and filters. After the last event, the
//! mirror equals a fresh snapshot, except the last progress of active runs.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on any unexpected value"
)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{Flaky, cx, engine_with, name, same_as};
use proptest::prelude::*;
use serde_json::json;
use taskfab_api::{
    EventFilter, EventKind, RunFilter, RunState, ScheduleName, ScheduleRef, SubmitOptions,
};
use taskfab_mirror::{Mirror, MirrorOptions};
use tokio::sync::Semaphore;

#[derive(Debug, Clone)]
enum Op {
    Submit(&'static str),
    Release,
    CancelOne,
    Pause,
    Resume,
    Trigger,
    Break,
    Hold(bool),
    Settle,
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => prop_oneof![Just("ok"), Just("fail"), Just("hold")].prop_map(Op::Submit),
        1 => Just(Op::Release),
        1 => Just(Op::CancelOne),
        1 => Just(Op::Pause),
        1 => Just(Op::Resume),
        1 => Just(Op::Trigger),
        1 => Just(Op::Break),
        1 => any::<bool>().prop_map(Op::Hold),
        1 => Just(Op::Settle),
    ]
}

fn filter(choice: u8) -> EventFilter {
    match choice {
        // Every state event but progress: progress leaves holes in `seq`.
        1 => EventFilter::default().kinds(EventKind::ALL.iter().copied().filter(|k| k.is_state())),
        // Every task, named.
        2 => EventFilter::default().tasks([name("ok"), name("fail"), name("hold")]),
        _ => EventFilter::default(),
    }
}

async fn scenario(ops: Vec<Op>, filter_choice: u8, ring: usize, queue: usize) {
    let gate = Arc::new(Semaphore::new(0));
    let engine = engine_with(&gate, |b| {
        b.event_buffer(ring)
            .subscriber_queue(queue, 4 * 1024 * 1024)
    });
    engine.start().await.unwrap();
    let api = engine.api();
    let flaky = Flaky::new(api.clone());
    let mirror = Mirror::new(
        flaky.clone(),
        MirrorOptions::default().filter(filter(filter_choice)),
    );
    let hourly = ScheduleRef::from(ScheduleName::try_from("hourly").unwrap());
    for op in ops {
        match op {
            Op::Submit(task) => {
                let _ = api
                    .submit(&cx(), &name(task), json!({}), SubmitOptions::default())
                    .await;
            }
            Op::Release => gate.add_permits(1),
            Op::CancelOne => {
                let page = api
                    .list_runs(
                        &cx(),
                        RunFilter::default().states([RunState::Queued, RunState::Running]),
                        taskfab_api::PageRequest::first(),
                    )
                    .await
                    .unwrap();
                if let Some(run) = page.items.first() {
                    let _ = api.cancel(&cx(), run.id, None).await;
                }
            }
            Op::Pause => {
                api.pause_schedule(&cx(), &hourly).await.unwrap();
            }
            Op::Resume => {
                api.resume_schedule(&cx(), &hourly).await.unwrap();
            }
            Op::Trigger => {
                let _ = api.trigger_schedule(&cx(), &hourly).await;
            }
            Op::Break => flaky.break_streams(),
            Op::Hold(held) => flaky.hold(held),
            Op::Settle => tokio::time::sleep(Duration::from_millis(5)).await,
        }
        tokio::task::yield_now().await;
    }
    flaky.hold(false);
    // The last event: wait until the engine is quiet (no run that can still move).
    let reached = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let snapshot = api.snapshot(&cx(), 200).await.unwrap();
            let quiet = snapshot
                .active_runs
                .iter()
                .all(|r| r.state == RunState::Running && r.task.as_str() == "hold");
            let state = mirror.state();
            if quiet && !state.stale && same_as(&state, &snapshot).is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    if reached.is_err() {
        let snapshot = api.snapshot(&cx(), 200).await.unwrap();
        panic!(
            "the mirror never matched a snapshot: {:?}",
            same_as(&mirror.state(), &snapshot)
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 32, ..ProptestConfig::default() })]

    #[test]
    fn a_mirror_equals_a_fresh_snapshot(
        ops in prop::collection::vec(op(), 1..40),
        filter_choice in 0u8..3,
        ring in prop_oneof![Just(4usize), Just(16), Just(10_000)],
        queue in prop_oneof![Just(2usize), Just(8), Just(1024)],
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(scenario(ops, filter_choice, ring, queue));
    }
}
