//! Every `taskfab-api` value survives a round trip through its protobuf message, down to
//! the bytes on the wire (TRN-021, TRANSPORT §9).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on any unexpected value"
)]

use std::fmt::Debug;
use std::time::Duration;

use proptest::collection::vec;
use proptest::option;
use proptest::prelude::*;
use prost::Message;
use serde_json::Value;
use taskfab_api::jiff::Timestamp;
use taskfab_api::jiff::civil::DateTime;
use taskfab_api::*;
use taskfab_protocol::convert::{FromProto, ToProto};
use taskfab_protocol::snapshot::{Assembler, chunks};
use taskfab_protocol::{pb, status};

// ---------------------------------------------------------------------------------------
// Strategies

fn time() -> impl Strategy<Value = Timestamp> {
    let low = limits::EARLIEST_TIME.as_second();
    let high = Timestamp::MAX.as_second();
    // Only the last second of the range has fewer nanoseconds.
    (low..=high, 0..1_000_000_000i32)
        .prop_map(|(s, n)| Timestamp::new(s, n).unwrap_or(Timestamp::MAX))
}

fn duration() -> impl Strategy<Value = Duration> {
    prop_oneof![
        (0..=limits::LONGEST_DURATION.as_secs(), 0..1_000_000_000u32)
            .prop_map(|(s, n)| Duration::new(s, n)),
        Just(limits::LONGEST_DURATION),
        Just(Duration::ZERO),
    ]
}

fn run_id() -> impl Strategy<Value = RunId> {
    any::<[u8; 16]>().prop_map(RunId::from_bytes)
}

fn schedule_id() -> impl Strategy<Value = ScheduleId> {
    any::<[u8; 16]>().prop_map(ScheduleId::from_bytes)
}

fn instance() -> impl Strategy<Value = EngineInstance> {
    any::<[u8; 16]>().prop_map(EngineInstance::from_bytes)
}

fn task_name() -> impl Strategy<Value = TaskName> {
    "[a-z][a-z0-9_.-]{0,20}".prop_map(|n| TaskName::try_from(n).unwrap())
}

fn schedule_name() -> impl Strategy<Value = ScheduleName> {
    "[a-z][a-z0-9_.-]{0,20}".prop_map(|n| ScheduleName::try_from(n).unwrap())
}

fn text() -> impl Strategy<Value = String> {
    "\\PC{0,24}"
}

fn json() -> BoxedStrategy<Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::from),
        any::<i64>().prop_map(Value::from),
        any::<u64>().prop_map(Value::from),
        any::<f64>()
            .prop_filter("finite", |f| f.is_finite())
            .prop_map(Value::from),
        text().prop_map(Value::from),
    ];
    leaf.prop_recursive(3, 24, 4, |inner| {
        prop_oneof![
            vec(inner.clone(), 0..4).prop_map(Value::Array),
            vec((text(), inner), 0..4)
                .prop_map(|fields| Value::Object(fields.into_iter().collect())),
        ]
    })
    .boxed()
}

fn run_state() -> impl Strategy<Value = RunState> {
    prop_oneof![
        Just(RunState::Queued),
        Just(RunState::Running),
        Just(RunState::Retrying),
        Just(RunState::Succeeded),
        Just(RunState::Failed),
        Just(RunState::Cancelled),
        Just(RunState::TimedOut),
        Just(RunState::Interrupted),
    ]
}

fn outcome() -> impl Strategy<Value = AttemptOutcome> {
    prop_oneof![
        Just(AttemptOutcome::Succeeded),
        Just(AttemptOutcome::Retryable),
        Just(AttemptOutcome::Permanent),
        Just(AttemptOutcome::Panicked),
        Just(AttemptOutcome::Cancelled),
        Just(AttemptOutcome::TimedOut),
        Just(AttemptOutcome::Interrupted),
        Just(AttemptOutcome::OutputTooLarge),
        Just(AttemptOutcome::InvalidOutput),
    ]
}

fn priority() -> impl Strategy<Value = Priority> {
    prop_oneof![
        Just(Priority::Low),
        Just(Priority::Normal),
        Just(Priority::High)
    ]
}

fn level() -> impl Strategy<Value = LogLevel> {
    prop_oneof![
        Just(LogLevel::Trace),
        Just(LogLevel::Debug),
        Just(LogLevel::Info),
        Just(LogLevel::Warn),
        Just(LogLevel::Error),
    ]
}

fn origin() -> impl Strategy<Value = Origin> {
    prop_oneof![
        Just(Origin::Request),
        schedule_id().prop_map(Origin::Schedule)
    ]
}

fn progress() -> impl Strategy<Value = Progress> {
    (option::of(0.0f32..=1.0), option::of(text()), time())
        .prop_map(|(f, m, t)| Progress::new(f, m, t))
}

fn attempt() -> impl Strategy<Value = AttemptRecord> {
    (
        any::<u32>(),
        time(),
        option::of(time()),
        option::of(outcome()),
        option::of(text()),
        any::<bool>(),
        any::<bool>(),
    )
        .prop_map(|(n, started, ended, outcome, error, consumed, abandoned)| {
            let mut a = AttemptRecord::started(n, started);
            a.ended = ended;
            a.outcome = outcome;
            a.error = error;
            a.consumed = consumed;
            a.abandoned = abandoned;
            a
        })
}

fn summary() -> BoxedStrategy<RunSummary> {
    (
        (
            run_id(),
            task_name(),
            text(),
            origin(),
            priority(),
            run_state(),
            time(),
        ),
        (
            any::<u32>(),
            any::<u32>(),
            option::of(time()),
            option::of(time()),
            option::of(time()),
        ),
        (
            option::of(run_id()),
            option::of(text()),
            option::of(progress()),
            option::of(text()),
        ),
    )
        .prop_map(|(a, b, c)| {
            let mut s = RunSummary::new(a.0, a.1, a.2, a.3, a.4, a.5, a.6);
            (
                s.attempt,
                s.consumed_attempts,
                s.started,
                s.finished,
                s.not_before,
            ) = b;
            (s.after, s.output_summary, s.progress, s.error) = c;
            s
        })
        .boxed()
}

fn run() -> BoxedStrategy<Run> {
    (
        (
            run_id(),
            task_name(),
            json(),
            text(),
            origin(),
            priority(),
            time(),
        ),
        (
            run_state(),
            option::of(time()),
            option::of(time()),
            time(),
            option::of(time()),
        ),
        (
            option::of(run_id()),
            any::<u32>(),
            any::<u32>(),
            vec(attempt(), 0..3),
        ),
        (
            option::of((option::of(text()), option::of(json()))),
            option::of(progress()),
            option::of((text(), option::of(text()), time())),
            option::of(text()),
        ),
    )
        .prop_map(|(a, b, c, d)| {
            let mut r = Run::queued(a.0, a.1, a.2, a.3, a.4, a.5, a.6);
            (r.state, r.started, r.finished, r.queued_at, r.not_before) = b;
            (r.after, r.attempt, r.consumed_attempts, r.attempts) = c;
            r.output = d.0.map(|(summary, data)| {
                let mut o = Output::new();
                o.summary = summary;
                o.data = data;
                o
            });
            r.progress = d.1;
            r.cancellation =
                d.2.map(|(actor, reason, t)| Cancellation::new(actor, reason, t));
            r.error = d.3;
            r
        })
        .boxed()
}

fn trigger() -> BoxedStrategy<Trigger> {
    prop_oneof![
        (text(), text()).prop_map(|(e, z)| Trigger::cron_in(e, z)),
        (duration(), option::of(time())).prop_map(|(p, start)| {
            let mut t = Trigger::every(p);
            if let Trigger::Interval { start: s, .. } = &mut t {
                *s = start;
            }
            t
        }),
        (
            -9999i16..=9999,
            1i8..=12,
            1i8..=28,
            0i8..24,
            0i8..60,
            0i8..60,
            0..1_000_000_000i32,
            text()
        )
            .prop_map(|(y, mo, d, h, mi, s, n, z)| {
                Trigger::once_local(DateTime::new(y, mo, d, h, mi, s, n).unwrap(), z)
            }),
    ]
    .boxed()
}

fn misfire() -> impl Strategy<Value = MisfirePolicy> {
    prop_oneof![
        Just(MisfirePolicy::Skip),
        Just(MisfirePolicy::FireOnce),
        any::<u32>().prop_map(|max| MisfirePolicy::FireAll { max }),
    ]
}

fn overlap() -> impl Strategy<Value = OverlapPolicy> {
    prop_oneof![
        Just(OverlapPolicy::Skip),
        Just(OverlapPolicy::Queue),
        Just(OverlapPolicy::Allow),
    ]
}

fn schedule_state() -> impl Strategy<Value = ScheduleState> {
    prop_oneof![
        Just(ScheduleState::Active),
        Just(ScheduleState::Paused),
        Just(ScheduleState::Completed),
        Just(ScheduleState::Invalid),
    ]
}

fn skip_reason() -> impl Strategy<Value = SkipReason> {
    prop_oneof![
        Just(SkipReason::Overlap),
        Just(SkipReason::Misfire),
        Just(SkipReason::QueueFull),
    ]
}

fn schedule_summary() -> BoxedStrategy<ScheduleSummary> {
    (
        (
            schedule_id(),
            option::of(schedule_name()),
            prop_oneof![Just(ScheduleKind::Code), Just(ScheduleKind::Runtime)],
            task_name(),
            trigger(),
            misfire(),
            overlap(),
            option::of(duration()),
            any::<bool>(),
            time(),
            text(),
        ),
        (
            schedule_state(),
            option::of(time()),
            vec(time(), 0..5),
            time(),
            text(),
        ),
    )
        .prop_map(|(a, b)| {
            let mut s =
                ScheduleSummary::new(a.0, a.1, a.2, a.3, a.4, a.5, a.6, a.7, a.8, a.9, a.10);
            (s.state, s.last_fire, s.next_fires, s.updated, s.updated_by) = b;
            s
        })
        .boxed()
}

fn policy() -> BoxedStrategy<ExecutionPolicy> {
    let retries = (
        any::<u32>(),
        prop_oneof![
            duration().prop_map(|d| (d, None)),
            (duration(), 1.0f64..=10.0, duration()).prop_map(|(i, f, m)| (i, Some((f, m)))),
        ],
        any::<bool>(),
    )
        .prop_map(|(n, backoff, jitter)| {
            let policy = match backoff {
                (delay, None) => RetryPolicy::fixed(n, delay),
                (initial, Some((factor, max))) => RetryPolicy::exponential(n, initial)
                    .factor(factor)
                    .max_delay(max),
            };
            policy.jitter(jitter)
        });
    (
        option::of(duration()),
        retries,
        option::of(any::<u32>()),
        option::of(text()),
        priority(),
        duration(),
        prop_oneof![Just(OnInterrupted::Requeue), Just(OnInterrupted::Fail)],
        any::<u32>(),
        option::of(duration()),
    )
        .prop_map(
            |(timeout, retries, mc, key, priority, grace, oi, msr, qt)| {
                let mut p = ExecutionPolicy::default();
                p.timeout = timeout;
                p.retries = retries;
                p.max_concurrent = mc;
                p.concurrency_key = key;
                p.priority = priority;
                p.cancel_grace = grace;
                p.on_interrupted = oi;
                p.max_shutdown_requeues = msr;
                p.queue_timeout = qt;
                p
            },
        )
        .boxed()
}

fn engine_state() -> impl Strategy<Value = EngineState> {
    prop_oneof![
        Just(EngineState::Starting),
        Just(EngineState::Running),
        text().prop_map(|reason| EngineState::Degraded { reason }),
        Just(EngineState::Draining),
        Just(EngineState::Stopped),
    ]
}

fn info() -> BoxedStrategy<Info> {
    (
        (text(), text(), text(), instance(), engine_state(), text()),
        any::<[u32; 5]>(),
        vec(text(), 0..3),
        (text(), vec(text(), 0..3)),
    )
        .prop_map(|(a, l, capabilities, (identity, roles))| {
            let mut info = Info::new(
                a.0,
                a.1,
                a.3,
                a.4,
                a.5,
                Limits::new(l[0], l[1], l[2], l[3], l[4]),
                capabilities,
                Caller::new(identity, roles),
            );
            info.api_version = a.2;
            info
        })
        .boxed()
}

fn log_record() -> BoxedStrategy<LogRecord> {
    (
        any::<u32>(),
        any::<u64>(),
        level(),
        text(),
        text(),
        vec((text(), text()), 0..3),
        time(),
    )
        .prop_map(|(a, l, lv, t, m, f, time)| {
            let fields = f
                .into_iter()
                .map(|(name, value)| LogField { name, value })
                .collect();
            LogRecord::new(a, l, lv, t, m, fields, time)
        })
        .boxed()
}

fn payload() -> BoxedStrategy<EventPayload> {
    prop_oneof![
        summary().prop_map(|run| EventPayload::RunQueued { run }),
        (any::<u32>(), summary())
            .prop_map(|(attempt, run)| EventPayload::RunStarted { attempt, run }),
        (any::<u32>(), time(), text(), summary()).prop_map(|(attempt, at, error, run)| {
            EventPayload::RunRetrying {
                attempt,
                at,
                error,
                run,
            }
        }),
        (
            run_state(),
            option::of(text()),
            option::of(text()),
            summary()
        )
            .prop_map(
                |(state, output_summary, error, run)| EventPayload::RunFinished {
                    state,
                    output_summary,
                    error,
                    run
                }
            ),
        (run_id(), progress())
            .prop_map(|(run_id, progress)| EventPayload::RunProgress { run_id, progress }),
        (run_id(), log_record())
            .prop_map(|(run_id, record)| EventPayload::RunLog { run_id, record }),
        schedule_summary().prop_map(|schedule| EventPayload::ScheduleChanged { schedule }),
        schedule_id().prop_map(|schedule_id| EventPayload::ScheduleRemoved { schedule_id }),
        (
            schedule_id(),
            prop_oneof![
                run_id().prop_map(|r| (Some(r), None)),
                skip_reason().prop_map(|s| (None, Some(s))),
            ],
            schedule_summary()
        )
            .prop_map(|(schedule_id, (run_id, skipped_reason), summary)| {
                EventPayload::ScheduleFired {
                    schedule_id,
                    run_id,
                    skipped_reason,
                    summary,
                }
            }),
        engine_state().prop_map(|state| EventPayload::EngineState { state }),
    ]
    .boxed()
}

fn event() -> BoxedStrategy<Event> {
    (
        instance(),
        any::<u64>(),
        any::<u64>(),
        time(),
        any::<u32>(),
        payload(),
    )
        .prop_map(|(instance, seq, prev, time, v, payload)| {
            let mut e = Event::new(instance, seq, prev, time, payload);
            e.v = v;
            e
        })
        .boxed()
}

// ---------------------------------------------------------------------------------------
// The round trip

/// API value → message → bytes → message → API value.
fn round_trip<T>(value: &T) -> T
where
    T: ToProto + FromProto<Message = <T as ToProto>::Message> + Debug,
    <T as ToProto>::Message: Message + Default,
{
    let bytes = value.to_proto().encode_to_vec();
    let message = <T as ToProto>::Message::decode(bytes.as_slice()).unwrap();
    T::from_proto(message).unwrap()
}

/// The same, for the values whose message is optional in its parent.
fn round_trip_opt<T, M>(value: &T) -> T
where
    T: ToProto<Message = M> + FromProto<Message = Option<M>> + Debug,
    M: Message + Default,
{
    let bytes = value.to_proto().encode_to_vec();
    T::from_proto(Some(M::decode(bytes.as_slice()).unwrap())).unwrap()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn runs(value in run()) {
        prop_assert_eq!(round_trip(&value), value);
    }

    #[test]
    fn run_summaries(value in summary()) {
        prop_assert_eq!(round_trip(&value), value);
    }

    #[test]
    fn infos(value in info()) {
        prop_assert_eq!(round_trip(&value), value);
    }

    #[test]
    fn catalogues(
        version in text(),
        tasks in vec((task_name(), text(), option::of(json()), policy(), vec(text(), 0..3)), 0..3),
    ) {
        let tasks = tasks
            .into_iter()
            .map(|(n, d, s, p, t)| TaskEntry::new(n, d, s, p, t))
            .collect();
        let value = Catalogue::new(version, tasks);
        prop_assert_eq!(round_trip(&value), value);
    }

    #[test]
    fn schedules(summary in schedule_summary(), params in json()) {
        let value = Schedule::new(summary, params);
        prop_assert_eq!(round_trip(&value), value);
    }

    #[test]
    fn schedule_specs(
        name in option::of(schedule_name()),
        task in task_name(),
        params in json(),
        trigger in trigger(),
        misfire in option::of(misfire()),
        overlap in overlap(),
        jitter in option::of(duration()),
        enabled in any::<bool>(),
    ) {
        let mut value = ScheduleSpec::new(task, trigger);
        value.name = name;
        value.params = params;
        value.misfire = misfire;
        value.overlap = overlap;
        value.jitter = jitter;
        value.enabled = enabled;
        prop_assert_eq!(round_trip_opt(&value), value);
    }

    #[test]
    fn schedule_updates(
        name in option::of(schedule_name()),
        task in option::of(task_name()),
        params in option::of(json()),
        trigger in option::of(trigger()),
        misfire in option::of(misfire()),
        overlap in option::of(overlap()),
        jitter in option::of(duration()),
        enabled in option::of(any::<bool>()),
    ) {
        let mut value = ScheduleUpdate::new();
        value.name = name;
        value.task = task;
        value.params = params;
        value.trigger = trigger;
        value.misfire = misfire;
        value.overlap = overlap;
        value.jitter = jitter;
        value.enabled = enabled;
        prop_assert_eq!(round_trip_opt(&value), value);
    }

    #[test]
    fn trigger_outcomes(run in run_id(), reason in skip_reason(), fired in any::<bool>()) {
        let value = if fired {
            TriggerOutcome::Fired { run }
        } else {
            TriggerOutcome::Skipped { reason }
        };
        prop_assert_eq!(round_trip(&value), value);
    }

    #[test]
    fn stream_items(event in event(), seq in any::<u64>(), prev in any::<u64>(), which in 0..3u8) {
        let value = match which {
            0 => StreamItem::Event(event),
            1 => StreamItem::Heartbeat { seq, prev_seq: prev },
            _ => StreamItem::Lagged { missed_from_seq: seq },
        };
        prop_assert_eq!(round_trip(&value), value);
    }

    #[test]
    fn filters(
        states in vec(run_state(), 0..3),
        tasks in vec(task_name(), 0..3),
        origin in option::of(origin()),
        range in option::of((option::of(time()), option::of(time()))),
        suffix in option::of(text()),
        kinds in vec(prop_oneof![
            Just(EventKind::RunQueued),
            Just(EventKind::RunLog),
            Just(EventKind::EngineState),
        ], 0..3),
        runs in vec(run_id(), 0..3),
        min in option::of(level()),
    ) {
        let mut runs_filter = RunFilter::new().states(states).tasks(tasks.clone());
        runs_filter.origin = origin;
        runs_filter.created = range.map(|(from, to)| TimeRange::new(from, to));
        runs_filter.id_suffix = suffix;
        prop_assert_eq!(round_trip_opt(&runs_filter), runs_filter);

        let mut events = EventFilter::new().kinds(kinds).tasks(tasks).runs(runs);
        events.min_log_level = min;
        prop_assert_eq!(round_trip_opt(&events), events);
    }

    #[test]
    fn small_values(
        instance in instance(),
        seq in any::<u64>(),
        id in schedule_id(),
        name in schedule_name(),
        grace in duration(),
    ) {
        let cursor = Cursor::new(instance, seq);
        prop_assert_eq!(round_trip(&cursor), cursor);
        for r in [ScheduleRef::Id(id), ScheduleRef::Name(name)] {
            prop_assert_eq!(round_trip_opt(&r), r);
        }
        for mode in [ShutdownMode::Drain { grace }, ShutdownMode::Now] {
            prop_assert_eq!(round_trip(&mode), mode);
        }
    }

    #[test]
    fn snapshots(
        info in info(),
        cursor in (instance(), any::<u64>()),
        schedules in vec(schedule_summary(), 0..6),
        active in vec(summary(), 0..6),
        finished in vec(summary(), 0..6),
        chunk_bytes in 1usize..4096,
    ) {
        let value = Snapshot::new(info, active, schedules, finished, Cursor::new(cursor.0, cursor.1));
        let mut assembler = Assembler::new();
        let parts = chunks(&value, chunk_bytes);
        let count = parts.len();
        for (i, part) in parts.into_iter().enumerate() {
            let bytes = part.encode_to_vec();
            let done = assembler.push(pb::SnapshotChunk::decode(bytes.as_slice()).unwrap()).unwrap();
            prop_assert_eq!(done, i + 1 == count);
        }
        prop_assert_eq!(assembler.finish().unwrap(), value);
    }

    #[test]
    fn errors(run in run_id(), id in schedule_id(), name in schedule_name(), state in run_state(), t in text(), u in text()) {
        let errors = [
            ApiError::UnknownTask { task: t.clone() },
            ApiError::InvalidParams {
                violations: vec![Violation::new(t.clone(), u.clone()), Violation::new(u.clone(), t.clone())],
            },
            ApiError::InvalidSchedule { message: t.clone() },
            ApiError::QueueFull,
            ApiError::LimitReached { limit: t.clone() },
            ApiError::ShuttingDown,
            ApiError::Duplicate { run },
            ApiError::IdempotencyConflict { run },
            ApiError::NotFound { target: t.clone() },
            ApiError::AlreadyExists { name },
            ApiError::AlreadyFinished { run, state },
            ApiError::ReadOnly { schedule: id },
            ApiError::Timeout,
            ApiError::ResyncRequired,
            ApiError::Unavailable { message: t.clone() },
            ApiError::Unauthenticated { message: t.clone() },
            ApiError::PermissionDenied { message: t },
        ];
        for error in errors {
            let status = status::to_status(&error);
            prop_assert_eq!(status::from_status(&status), error);
        }
    }
}

// ---------------------------------------------------------------------------------------
// The JSON Lines of the console name what the protocol names (CLIENT §3.9)

/// Every event kind of the protocol has its JSON Lines kind, and every payload (and the
/// summaries and records it holds) has the fields of its protobuf message, by name.
#[test]
fn the_jsonl_form_names_the_protocol_fields() {
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::Path;

    use proptest::strategy::ValueTree;
    use proptest::test_runner::TestRunner;

    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let files = protox::compile(["taskfab/v1/engine.proto"], [root.join("proto")]).unwrap();
    let file = files
        .file
        .iter()
        .find(|f| f.package() == "taskfab.v1")
        .unwrap();
    let message = |name: &str| {
        file.message_type
            .iter()
            .find(|m| m.name() == name)
            .unwrap_or_else(|| panic!("no message {name}"))
    };
    let fields = |name: &str| -> BTreeSet<String> {
        message(name)
            .field
            .iter()
            .map(|f| f.name().to_owned())
            .collect()
    };

    // The oneof `payload` of `Event`: its field names are the JSON Lines kinds.
    let event = message("Event");
    let index = event
        .oneof_decl
        .iter()
        .position(|o| o.name() == "payload")
        .unwrap();
    let index = i32::try_from(index).unwrap();
    let kinds: BTreeMap<String, String> = event
        .field
        .iter()
        .filter(|f| f.oneof_index == Some(index))
        .map(|f| {
            let ty = f.type_name().rsplit('.').next().unwrap().to_owned();
            (f.name().to_owned(), ty)
        })
        .collect();
    let jsonl_kinds: BTreeSet<String> = EventKind::ALL
        .iter()
        .map(|k| {
            serde_json::to_value(k)
                .unwrap()
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(kinds.keys().cloned().collect::<BTreeSet<_>>(), jsonl_kinds);

    // The fields seen in many generated payloads, by kind, and in what they hold.
    let mut runner = TestRunner::deterministic();
    let mut seen: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut add = |name: &str, value: &Value| {
        if let Value::Object(object) = value {
            seen.entry(name.to_owned())
                .or_default()
                .extend(object.keys().cloned());
        }
    };
    for _ in 0..3000 {
        let payload = payload().new_tree(&mut runner).unwrap().current();
        let json = serde_json::to_value(Event::new(
            EngineInstance::generate(),
            2,
            1,
            Timestamp::UNIX_EPOCH,
            payload,
        ))
        .unwrap();
        let kind = json["kind"].as_str().unwrap();
        let body = &json["payload"];
        add(&kinds[kind], body);
        for key in ["run", "summary", "schedule"] {
            if let Some(nested) = body.get(key) {
                let name = if key == "run" {
                    "RunSummary"
                } else {
                    "ScheduleSummary"
                };
                add(name, nested);
            }
        }
        if let Some(record) = body.get("record") {
            add("LogRecord", record);
        }
        if let Some(progress) = body.get("progress") {
            add("Progress", progress);
        }
    }
    for (name, keys) in &seen {
        assert_eq!(keys, &fields(name), "the fields of {name}");
    }
    assert_eq!(seen.len(), kinds.len() + 4, "{:?}", seen.keys());
}
