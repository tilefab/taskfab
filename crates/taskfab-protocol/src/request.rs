//! The arguments of each RPC, read from its request message: what a server does before it
//! calls the engine. A request the API cannot take is refused with a [`ConvertError`],
//! which the server answers with `InvalidParams`.

use std::time::Duration;

use taskfab_api::{
    Cursor, EventFilter, PageRequest, RunFilter, RunId, ScheduleRef, ScheduleSpec, ScheduleUpdate,
    ShutdownMode, SubmitOptions, TaskName,
};

use crate::convert::{
    ConvertError, ConvertResult, FromProto, from_json, request_duration, request_priority,
    request_time, run_id, task_name,
};
use crate::pb;

/// The arguments of `SubmitRun`.
pub fn submit(
    m: pb::SubmitRunRequest,
) -> ConvertResult<(TaskName, serde_json::Value, SubmitOptions)> {
    let task = task_name("task", &m.task)?;
    let params = from_json("params_json", &m.params_json)?;
    let mut options = SubmitOptions::new();
    options.priority = request_priority("priority", m.priority)?;
    options.idempotency_key = m.idempotency_key;
    options.not_before = request_time("not_before", m.not_before)?;
    Ok((task, params, options))
}

/// The arguments of `CancelRun`.
pub fn cancel(m: pb::CancelRunRequest) -> ConvertResult<(RunId, Option<String>)> {
    Ok((run_id("run_id", &m.run_id)?, m.reason))
}

/// The run of `GetRun`.
pub fn get_run(m: &pb::GetRunRequest) -> ConvertResult<RunId> {
    run_id("run_id", &m.run_id)
}

/// The arguments of `ListRuns`.
pub fn list_runs(m: pb::ListRunsRequest) -> ConvertResult<(RunFilter, PageRequest)> {
    let filter = RunFilter::from_proto(m.filter)?;
    Ok((filter, page(m.page_size, m.page_token)))
}

/// The arguments of `WaitRun`.
pub fn wait_run(m: pb::WaitRunRequest) -> ConvertResult<(RunId, Duration)> {
    Ok((
        run_id("run_id", &m.run_id)?,
        request_duration("timeout", m.timeout)?,
    ))
}

/// The arguments of `GetRunLogs`.
pub fn run_logs(m: pb::GetRunLogsRequest) -> ConvertResult<(RunId, u32, PageRequest)> {
    Ok((
        run_id("run_id", &m.run_id)?,
        m.attempt,
        page(m.page_size, m.page_token),
    ))
}

/// The schedule of a request that designates one.
pub fn schedule(m: Option<pb::ScheduleRef>) -> ConvertResult<ScheduleRef> {
    ScheduleRef::from_proto(m)
}

/// The specification of `CreateSchedule`.
pub fn create_schedule(m: pb::CreateScheduleRequest) -> ConvertResult<ScheduleSpec> {
    ScheduleSpec::from_proto(m.spec)
}

/// The arguments of `UpdateSchedule`.
pub fn update_schedule(
    m: pb::UpdateScheduleRequest,
) -> ConvertResult<(ScheduleRef, ScheduleUpdate)> {
    Ok((
        ScheduleRef::from_proto(m.schedule)?,
        ScheduleUpdate::from_proto(m.update)?,
    ))
}

/// The number of finished runs of `GetSnapshot`, `default` when absent.
pub fn snapshot(m: &pb::GetSnapshotRequest, default: u32) -> u32 {
    m.finished_runs.unwrap_or(default)
}

/// The arguments of `Subscribe`.
pub fn subscribe(m: pb::SubscribeRequest) -> ConvertResult<(Cursor, EventFilter)> {
    let from =
        Cursor::from_proto(m.from.ok_or_else(|| missing("from"))?).map_err(|e| e.within("from"))?;
    Ok((from, EventFilter::from_proto(m.filter)?))
}

/// The mode of `Shutdown`.
pub fn shutdown(m: pb::ShutdownRequest) -> ConvertResult<ShutdownMode> {
    ShutdownMode::from_proto(m)
}

fn page(size: u32, token: Option<String>) -> PageRequest {
    let mut page = PageRequest::default();
    page.page_size = (size > 0).then_some(size);
    page.page_token = token;
    page
}

/// The refusal of a request whose required field is absent.
pub fn missing(field: &str) -> ConvertError {
    ConvertError::new(field, "is missing")
}

/// The request messages a client sends: the inverse of the readers above.
pub mod build {
    use std::time::Duration;

    use taskfab_api::{
        Cursor, EventFilter, PageRequest, RunFilter, RunId, ScheduleRef, ScheduleSpec,
        ScheduleUpdate, ShutdownMode, SubmitOptions, TaskName,
    };

    use crate::convert::{ToProto, code, duration, json, timestamp};
    use crate::pb;

    /// `SubmitRun`.
    pub fn submit(
        task: &TaskName,
        params: &serde_json::Value,
        options: &SubmitOptions,
    ) -> pb::SubmitRunRequest {
        pb::SubmitRunRequest {
            task: task.to_string(),
            params_json: json(params),
            priority: options.priority.as_ref().map_or(0, code),
            idempotency_key: options.idempotency_key.clone(),
            not_before: options.not_before.map(timestamp),
        }
    }

    /// `CancelRun`.
    pub fn cancel(run: RunId, reason: Option<String>) -> pb::CancelRunRequest {
        pb::CancelRunRequest {
            run_id: run.to_string(),
            reason,
        }
    }

    /// `GetRun`.
    pub fn get_run(run: RunId) -> pb::GetRunRequest {
        pb::GetRunRequest {
            run_id: run.to_string(),
        }
    }

    /// `ListRuns`.
    pub fn list_runs(filter: &RunFilter, page: &PageRequest) -> pb::ListRunsRequest {
        pb::ListRunsRequest {
            filter: Some(filter.to_proto()),
            page_size: page.page_size.unwrap_or(0),
            page_token: page.page_token.clone(),
        }
    }

    /// `WaitRun`.
    pub fn wait_run(run: RunId, timeout: Duration) -> pb::WaitRunRequest {
        pb::WaitRunRequest {
            run_id: run.to_string(),
            timeout: Some(duration(timeout)),
        }
    }

    /// `GetRunLogs`.
    pub fn run_logs(run: RunId, attempt: u32, page: &PageRequest) -> pb::GetRunLogsRequest {
        pb::GetRunLogsRequest {
            run_id: run.to_string(),
            attempt,
            page_size: page.page_size.unwrap_or(0),
            page_token: page.page_token.clone(),
        }
    }

    /// The schedule of a request that designates one.
    pub fn schedule(schedule: &ScheduleRef) -> Option<pb::ScheduleRef> {
        Some(schedule.to_proto())
    }

    /// `CreateSchedule`.
    pub fn create_schedule(spec: &ScheduleSpec) -> pb::CreateScheduleRequest {
        pb::CreateScheduleRequest {
            spec: Some(spec.to_proto()),
        }
    }

    /// `UpdateSchedule`.
    pub fn update_schedule(
        schedule: &ScheduleRef,
        update: &ScheduleUpdate,
    ) -> pb::UpdateScheduleRequest {
        pb::UpdateScheduleRequest {
            schedule: Some(schedule.to_proto()),
            update: Some(update.to_proto()),
        }
    }

    /// `GetSnapshot`.
    pub fn snapshot(finished_runs: u32) -> pb::GetSnapshotRequest {
        pb::GetSnapshotRequest {
            finished_runs: Some(finished_runs),
        }
    }

    /// `Subscribe`.
    pub fn subscribe(from: &Cursor, filter: &EventFilter) -> pb::SubscribeRequest {
        pb::SubscribeRequest {
            from: Some(from.to_proto()),
            filter: Some(filter.to_proto()),
        }
    }

    /// `Shutdown`.
    pub fn shutdown(mode: &ShutdownMode) -> pb::ShutdownRequest {
        mode.to_proto()
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "tests")]

    use std::time::Duration;

    use taskfab_api::jiff::Timestamp;
    use taskfab_api::*;

    use super::*;

    #[test]
    fn each_request_reads_back_what_was_built() {
        let task: TaskName = "deploy".parse().unwrap();
        let params = serde_json::json!({"a": [1, 2.5, "x"]});
        let mut options = SubmitOptions::new();
        options.priority = Some(Priority::High);
        options.idempotency_key = Some("key-1".to_owned());
        options.not_before = Some(Timestamp::from_second(1_900_000_000).unwrap());
        assert_eq!(
            submit(build::submit(&task, &params, &options)).unwrap(),
            (task.clone(), params.clone(), options)
        );
        let plain = SubmitOptions::new();
        assert_eq!(
            submit(build::submit(&task, &params, &plain)).unwrap().2,
            plain
        );

        let run = RunId::generate();
        assert_eq!(
            cancel(build::cancel(run, Some("why".to_owned()))).unwrap(),
            (run, Some("why".to_owned()))
        );
        assert_eq!(get_run(&build::get_run(run)).unwrap(), run);
        let mut filter = RunFilter::new();
        filter.tasks = vec![task.clone()];
        let mut page = PageRequest::default();
        page.page_size = Some(7);
        page.page_token = Some("t".to_owned());
        assert_eq!(
            list_runs(build::list_runs(&filter, &page)).unwrap(),
            (filter, page.clone())
        );
        assert_eq!(
            wait_run(build::wait_run(run, Duration::from_millis(1500))).unwrap(),
            (run, Duration::from_millis(1500))
        );
        assert_eq!(
            run_logs(build::run_logs(run, 3, &page)).unwrap(),
            (run, 3, page)
        );
        let name: ScheduleRef = ScheduleRef::Name("nightly".parse().unwrap());
        assert_eq!(schedule(build::schedule(&name)).unwrap(), name);
        let spec = ScheduleSpec::new(task, Trigger::every(Duration::from_secs(60)));
        assert_eq!(
            create_schedule(build::create_schedule(&spec)).unwrap(),
            spec
        );
        let update = ScheduleUpdate::new().name("other".parse().unwrap());
        assert_eq!(
            update_schedule(build::update_schedule(&name, &update)).unwrap(),
            (name, update)
        );
        assert_eq!(snapshot(&build::snapshot(12), 5), 12);
        let from = Cursor::new(EngineInstance::generate(), 9);
        let filter = EventFilter::new();
        assert_eq!(
            subscribe(build::subscribe(&from, &filter)).unwrap(),
            (from, filter)
        );
        let mode = ShutdownMode::Drain {
            grace: Duration::from_secs(5),
        };
        assert_eq!(shutdown(build::shutdown(&mode)).unwrap(), mode);
    }
}
