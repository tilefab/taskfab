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
