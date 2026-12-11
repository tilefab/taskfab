//! What a message can hold and the API cannot is refused (TRANSPORT §3.2, §4, CLIENT §2.2).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on any unexpected value"
)]

use taskfab_api::{ApiError, RunState, ShutdownMode, Snapshot, Violation};
use taskfab_protocol::convert::{FromProto, from_duration, from_timestamp};
use taskfab_protocol::snapshot::{Assembler, chunks};
use taskfab_protocol::{pb, status};
use tonic::{Code, Status};

#[test]
fn instants_and_durations_out_of_range_are_refused() {
    let before_year_1 = prost_types::Timestamp {
        seconds: -62_135_596_801,
        nanos: 0,
    };
    let error = from_timestamp("not_before", before_year_1).unwrap_err();
    assert_eq!(error.field, "not_before");
    let year_1 = prost_types::Timestamp {
        seconds: -62_135_596_800,
        nanos: 0,
    };
    assert!(from_timestamp("t", year_1).is_ok());
    let bad_nanos = prost_types::Timestamp {
        seconds: 0,
        nanos: -1,
    };
    assert!(from_timestamp("t", bad_nanos).is_err());

    let negative = prost_types::Duration {
        seconds: -1,
        nanos: 0,
    };
    assert!(
        from_duration("grace", negative)
            .unwrap_err()
            .reason
            .contains("negative")
    );
    let too_long = prost_types::Duration {
        seconds: 315_576_000_001,
        nanos: 0,
    };
    assert!(from_duration("grace", too_long).is_err());
    let bad_nanos = prost_types::Duration {
        seconds: 1,
        nanos: 1_000_000_000,
    };
    assert!(from_duration("grace", bad_nanos).is_err());
}

#[test]
fn refusals_name_the_field_and_map_to_the_side_that_received_them() {
    let message = pb::ShutdownRequest {
        mode: Some(pb::shutdown_request::Mode::Drain(pb::Drain {
            grace: Some(prost_types::Duration {
                seconds: -5,
                nanos: 0,
            }),
        })),
    };
    let error = ShutdownMode::from_proto(message).unwrap_err();
    assert_eq!(error.field, "drain.grace");
    match error.clone().into_invalid_params() {
        ApiError::InvalidParams { violations } => {
            assert_eq!(
                violations,
                [Violation::new("drain.grace", error.reason.clone())]
            );
        }
        other => panic!("{other:?}"),
    }
    assert!(matches!(error.into_internal(), ApiError::Internal { .. }));
}

#[test]
fn unknown_and_unspecified_enum_values_are_refused() {
    let mut run = pb::RunSummary {
        id: "0190c5d2-0000-7000-8000-000000000001".to_owned(),
        task: "report".to_owned(),
        origin: Some(pb::Origin {
            origin: Some(pb::origin::Origin::Request(pb::RequestOrigin {})),
        }),
        priority: pb::Priority::Normal.into(),
        state: 99,
        created: Some(prost_types::Timestamp::default()),
        ..Default::default()
    };
    let error = taskfab_api::RunSummary::from_proto(run.clone()).unwrap_err();
    assert_eq!(error.field, "state");
    run.state = 0;
    assert_eq!(
        taskfab_api::RunSummary::from_proto(run.clone())
            .unwrap_err()
            .reason,
        "is missing"
    );
    run.state = pb::RunState::Queued.into();
    run.task = "Not A Name".to_owned();
    assert_eq!(
        taskfab_api::RunSummary::from_proto(run).unwrap_err().field,
        "task"
    );
}

#[test]
fn parameters_must_be_json() {
    let schedule = pb::Schedule {
        summary: None,
        params_json: "{".to_owned(),
    };
    assert!(taskfab_api::Schedule::from_proto(schedule).is_err());
}

#[test]
fn statuses_without_a_taskfab_code_map_by_their_grpc_code() {
    let cases = [
        (Code::Unauthenticated, "unauthenticated"),
        (Code::PermissionDenied, "permission_denied"),
        (Code::ResourceExhausted, "unavailable"),
        (Code::Unavailable, "unavailable"),
        (Code::DeadlineExceeded, "unavailable"),
        (Code::Cancelled, "unavailable"),
        (Code::Unknown, "internal"),
        (Code::InvalidArgument, "internal"),
    ];
    for (code, expected) in cases {
        let error = status::from_status(&Status::new(code, "from the server"));
        assert_eq!(error.code(), expected, "{code:?}");
    }
}

#[test]
fn engine_limits_keep_their_code_and_are_not_retried() {
    let status = status::to_status(&ApiError::QueueFull);
    assert_eq!(status.code(), Code::ResourceExhausted);
    let error = status::from_status(&status);
    assert_eq!(error, ApiError::QueueFull);
    assert!(!error.is_retryable());
    // The same code without a taskfab code is a server limit: retried.
    let limit = status::from_status(&Status::resource_exhausted("too many calls"));
    assert!(limit.is_retryable());
}

#[test]
fn errors_map_to_the_codes_of_the_table() {
    let run = "0190c5d2-0000-7000-8000-000000000001".parse().unwrap();
    let cases = [
        (ApiError::UnknownTask { task: "x".into() }, Code::NotFound),
        (
            ApiError::NotFound {
                target: "run".into(),
            },
            Code::NotFound,
        ),
        (ApiError::invalid_params("/a", "bad"), Code::InvalidArgument),
        (
            ApiError::InvalidSchedule {
                message: "m".into(),
            },
            Code::InvalidArgument,
        ),
        (ApiError::Duplicate { run }, Code::AlreadyExists),
        (ApiError::IdempotencyConflict { run }, Code::AlreadyExists),
        (
            ApiError::AlreadyFinished {
                run,
                state: RunState::Succeeded,
            },
            Code::FailedPrecondition,
        ),
        (ApiError::QueueFull, Code::ResourceExhausted),
        (
            ApiError::LimitReached { limit: "l".into() },
            Code::ResourceExhausted,
        ),
        (ApiError::ShuttingDown, Code::Unavailable),
        (ApiError::unavailable("store"), Code::Unavailable),
        (ApiError::ResyncRequired, Code::OutOfRange),
        (ApiError::Timeout, Code::DeadlineExceeded),
    ];
    for (error, code) in cases {
        assert_eq!(status::to_status(&error).code(), code, "{error:?}");
    }
}

#[test]
fn an_internal_error_carries_no_detail() {
    let status = status::to_status(&ApiError::Internal {
        message: "the store file /var/lib/app/engine.db is corrupt".to_owned(),
    });
    assert_eq!(status.code(), Code::Internal);
    assert_eq!(status.message(), status::INTERNAL_MESSAGE);
    assert!(matches!(
        status::from_status(&status),
        ApiError::Internal { .. }
    ));
}

#[test]
fn a_snapshot_without_its_last_chunk_is_refused() {
    let info = taskfab_api::Info::new(
        "engine",
        "0.1.0",
        taskfab_api::EngineInstance::generate(),
        taskfab_api::EngineState::Running,
        "c",
        taskfab_api::Limits::new(1, 1, 1, 1, 1),
        Vec::new(),
        taskfab_api::Caller::new("token:ci", vec!["observer".to_owned()]),
    );
    let cursor = taskfab_api::Cursor::new(info.instance, 7);
    let snapshot = Snapshot::new(info, Vec::new(), Vec::new(), Vec::new(), cursor);
    let mut parts = chunks(&snapshot, 1024);
    assert_eq!(parts.len(), 1);
    parts[0].last = false;
    let mut assembler = Assembler::new();
    assert!(!assembler.push(parts.remove(0)).unwrap());
    assert!(assembler.finish().is_err());

    // A chunk after the last one, and a first chunk without its head, are refused too.
    let mut assembler = Assembler::new();
    let part = chunks(&snapshot, 1024).remove(0);
    assert!(assembler.push(part.clone()).unwrap());
    assert!(assembler.push(part).is_err());
    assert!(Assembler::new().push(pb::SnapshotChunk::default()).is_err());
}

#[test]
fn instants_before_1970_have_a_positive_fraction_on_the_wire() {
    let t: taskfab_api::jiff::Timestamp = "1969-12-31T23:59:58.25Z".parse().unwrap();
    let message = taskfab_protocol::convert::timestamp(t);
    assert_eq!((message.seconds, message.nanos), (-2, 250_000_000));
    assert_eq!(from_timestamp("t", message).unwrap(), t);
}

proptest::proptest! {
    /// Arbitrary bytes, decoded as each request a server receives: refused or converted,
    /// never a panic (the fuzz targets in `fuzz/` explore further).
    #[test]
    fn arbitrary_requests_never_panic(kind in 0u8..11, bytes in proptest::collection::vec(proptest::num::u8::ANY, 0..256)) {
        taskfab_protocol::fuzzing::convert_request(kind, &bytes);
    }

    /// Arbitrary text as JSON parameters: parsed or refused.
    #[test]
    fn arbitrary_json_never_panics(text in "\\PC{0,64}") {
        let _ = taskfab_protocol::convert::from_json("params_json", &text);
    }
}
