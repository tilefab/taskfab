//! Schedules: their checks, their changes, and the scheduler loop.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use serde_json::Value;
use taskfab_api::{
    ApiError, ApiResult, EventPayload, MisfirePolicy, Origin, OverlapPolicy, RunId, RunState,
    Schedule, ScheduleId, ScheduleKind, ScheduleRef, ScheduleSpec, ScheduleState, ScheduleSummary,
    ScheduleUpdate, SkipReason, Trigger, TriggerOutcome, limits, reserved_actors,
};

use super::runs::new_run;
use super::{BuildError, Config, Inner, Phase, ScheduleEntry, State, schedules_limit, writable};
use crate::catalogue::Tasks;
use crate::clock;
use crate::store::{Fire, StoredRun, StoredSchedule};
use crate::triggers::Compiled;

/// The actor recorded for code schedules.
const CODE_ACTOR: &str = reserved_actors::ENGINE;

/// The most missed times counted for one misfire.
const MAX_MISSED: usize = 10_000;

/// Checks what a schedule holds; returns its compiled trigger.
#[allow(
    clippy::too_many_arguments,
    reason = "the parts of a schedule definition"
)]
fn check_definition(
    tasks: &Tasks,
    config: &Config,
    task: &taskfab_api::TaskName,
    params: &Value,
    trigger: &Trigger,
    misfire: MisfirePolicy,
    jitter: Option<Duration>,
    created: Timestamp,
    now: Timestamp,
) -> ApiResult<Compiled> {
    check_ranges(trigger, jitter)?;
    let t = tasks.get(task).ok_or_else(|| ApiError::UnknownTask {
        task: task.to_string(),
    })?;
    let violations = t.check_params(params, config.params_bytes);
    if !violations.is_empty() {
        return Err(ApiError::InvalidParams { violations });
    }
    if let Trigger::Cron { expression, .. } = trigger {
        taskfab_api::validate_cron(expression).map_err(|e| ApiError::InvalidSchedule {
            message: e.to_string(),
        })?;
    }
    if let MisfirePolicy::FireAll { max } = misfire
        && (max == 0 || max > limits::MAX_FIRE_ALL)
    {
        return Err(ApiError::InvalidSchedule {
            message: format!("FireAll max {max} is outside 1 to {}", limits::MAX_FIRE_ALL),
        });
    }
    let compiled =
        Compiled::new(trigger, created).map_err(|message| ApiError::InvalidSchedule { message })?;
    if let Compiled::Once { at } = &compiled
        && clock::add(*at, config.misfire_grace) < now
    {
        return Err(ApiError::InvalidSchedule {
            message: format!("the time {at} is past by more than the misfire grace"),
        });
    }
    Ok(compiled)
}

/// Refuses the instants and durations of a schedule that the protocol cannot carry
/// (TRANSPORT §3.2), so that every schedule converts exactly.
fn check_ranges(trigger: &Trigger, jitter: Option<Duration>) -> ApiResult<()> {
    let invalid = |message: String| Err(ApiError::InvalidSchedule { message });
    if let Trigger::Interval { period, start } = trigger {
        if !limits::duration_in_range(*period) {
            return invalid(format!("the period {} s is too long", period.as_secs()));
        }
        if let Some(start) = start
            && !limits::time_in_range(*start)
        {
            return invalid(format!("the start {start} is before year 1"));
        }
    }
    if let Some(jitter) = jitter
        && !limits::duration_in_range(jitter)
    {
        return invalid(format!("the jitter {} s is too long", jitter.as_secs()));
    }
    Ok(())
}

/// Checks the code schedules at build time and makes their records.
pub(crate) fn check_code_schedules(
    specs: Vec<ScheduleSpec>,
    tasks: &Tasks,
    config: &Config,
    now: Timestamp,
) -> Result<Vec<StoredSchedule>, BuildError> {
    if specs.len() > config.max_schedules {
        return Err(BuildError::LimitReached {
            limit: schedules_limit(config.max_schedules),
        });
    }
    let mut names = HashSet::new();
    let mut out = Vec::new();
    for spec in specs {
        let Some(name) = spec.name.clone() else {
            return Err(BuildError::InvalidSchedule {
                schedule: format!("(a schedule of task {})", spec.task),
                reason: "a code schedule must have a name".to_owned(),
            });
        };
        if !names.insert(name.clone()) {
            return Err(BuildError::DuplicateSchedule {
                schedule: name.to_string(),
            });
        }
        let misfire = spec.effective_misfire();
        // A code `Once` found past is a missed fire, not an error: check it against `now`
        // as if just created.
        let once_check = match spec.trigger {
            Trigger::Once { .. } => Timestamp::MIN,
            _ => now,
        };
        check_definition(
            tasks,
            config,
            &spec.task,
            &spec.params,
            &spec.trigger,
            misfire,
            spec.jitter,
            now,
            once_check,
        )
        .map_err(|e| BuildError::InvalidSchedule {
            schedule: name.to_string(),
            reason: e.to_string(),
        })?;
        let summary = ScheduleSummary::new(
            taskfab_api::ScheduleId::for_code_schedule(&name),
            Some(name),
            ScheduleKind::Code,
            spec.task,
            spec.trigger,
            misfire,
            spec.overlap,
            spec.jitter.filter(|j| !j.is_zero()),
            spec.enabled,
            now,
            CODE_ACTOR,
        );
        out.push(StoredSchedule {
            summary,
            params: spec.params,
        });
    }
    Ok(out)
}

/// The base after which the first fire of a schedule is looked for.
fn fire_base(summary: &ScheduleSummary, compiled: &Compiled) -> Timestamp {
    match (summary.last_fire, compiled) {
        (Some(last), _) => last,
        (None, Compiled::Once { .. }) => Timestamp::MIN,
        (None, _) => summary
            .created
            .checked_sub(SignedDuration::from_nanos(1))
            .unwrap_or(summary.created),
    }
}

impl Inner {
    /// Computes a schedule's next fire (with its jitter) and its next fire times, from
    /// `after`.
    pub(crate) fn arm(&self, entry: &mut ScheduleEntry, after: Option<Timestamp>) {
        let summary = &mut entry.stored.summary;
        entry.due = None;
        summary.next_fires.clear();
        let Some(compiled) = &entry.compiled else {
            summary.state = ScheduleState::Invalid;
            return;
        };
        if summary.state == ScheduleState::Invalid {
            summary.state = if summary.enabled {
                ScheduleState::Active
            } else {
                ScheduleState::Paused
            };
        }
        if summary.state != ScheduleState::Active {
            return;
        }
        let base = after.unwrap_or_else(|| fire_base(summary, compiled));
        // Never a time at or before the last recorded fire.
        let base = match summary.last_fire {
            Some(last) => base.max(last),
            None => base,
        };
        let next = compiled.next_n(base, limits::NEXT_FIRES);
        if let Some(first) = next.first() {
            let jitter = summary.jitter.map_or(Duration::ZERO, |j| {
                Duration::from_nanos(fastrand::u64(
                    ..=u64::try_from(j.as_nanos()).unwrap_or(u64::MAX),
                ))
            });
            entry.due = Some((*first, clock::add(*first, jitter)));
        }
        summary.next_fires = next;
    }

    /// Adds a schedule to the published state.
    pub(crate) fn insert_schedule(&self, st: &mut State, stored: StoredSchedule) -> ScheduleId {
        let id = stored.summary.id;
        let compiled = self
            .tasks
            .get(&stored.summary.task)
            .and_then(|_| Compiled::new(&stored.summary.trigger, stored.summary.created).ok());
        let mut entry = ScheduleEntry {
            stored,
            compiled,
            due: None,
        };
        self.arm(&mut entry, None);
        if let Some(name) = &entry.stored.summary.name {
            st.names.insert(name.clone(), id);
        }
        st.schedules.insert(id, entry);
        id
    }

    fn find_schedule(&self, st: &State, r: &ScheduleRef) -> ApiResult<ScheduleId> {
        let id = match r {
            ScheduleRef::Id(id) => Some(*id).filter(|id| st.schedules.contains_key(id)),
            ScheduleRef::Name(name) => st.names.get(name).copied(),
        };
        id.ok_or_else(|| ApiError::schedule_not_found(r))
    }

    fn masked_schedule(&self, entry: &ScheduleEntry) -> Schedule {
        let mut params = entry.stored.params.clone();
        if let Some(task) = self.tasks.get(&entry.stored.summary.task) {
            task.secrets.mask(&mut params);
        }
        Schedule::new(entry.stored.summary.clone(), params)
    }

    pub(crate) fn get_schedule(&self, r: &ScheduleRef) -> ApiResult<Schedule> {
        let st = self.lock();
        let id = self.find_schedule(&st, r)?;
        Ok(self.masked_schedule(&st.schedules[&id]))
    }

    pub(crate) fn list_schedules(&self) -> Vec<ScheduleSummary> {
        let st = self.lock();
        let mut out: Vec<ScheduleSummary> = st
            .schedules
            .values()
            .map(|e| e.stored.summary.clone())
            .collect();
        out.sort_by(|a, b| a.created.cmp(&b.created).then(a.id.cmp(&b.id)));
        out
    }

    /// Stores a schedule, then publishes it.
    async fn save_and_publish(&self, entry: ScheduleEntry) -> ApiResult<Schedule> {
        self.store
            .save_schedule(entry.stored.clone())
            .await
            .map_err(|e| {
                self.store_failed(&e);
                ApiError::unavailable(e.message)
            })?;
        self.store_recovered();
        let schedule = self.masked_schedule(&entry);
        let mut st = self.lock();
        let id = entry.stored.summary.id;
        if let Some(old) = st.schedules.get(&id)
            && let Some(name) = &old.stored.summary.name
        {
            let name = name.clone();
            st.names.remove(&name);
        }
        if let Some(name) = &entry.stored.summary.name {
            st.names.insert(name.clone(), id);
        }
        let summary = entry.stored.summary.clone();
        st.schedules.insert(id, entry);
        st.publish(
            self.now(),
            EventPayload::ScheduleChanged { schedule: summary },
        );
        drop(st);
        self.wake_scheduler.notify_one();
        Ok(schedule)
    }

    fn check_writable(&self) -> ApiResult<()> {
        writable(self.lock().phase)?;
        self.check_store_up()
    }

    pub(crate) async fn create_schedule(
        &self,
        actor: &str,
        spec: ScheduleSpec,
    ) -> ApiResult<Schedule> {
        self.check_writable()?;
        let now = self.now();
        let misfire = spec.effective_misfire();
        let compiled = check_definition(
            &self.tasks,
            &self.config,
            &spec.task,
            &spec.params,
            &spec.trigger,
            misfire,
            spec.jitter,
            now,
            now,
        )?;
        let _w = self.writer.lock().await;
        {
            let st = self.lock();
            if let Some(name) = &spec.name
                && st.names.contains_key(name)
            {
                return Err(ApiError::AlreadyExists { name: name.clone() });
            }
            if st.schedules.len() >= self.config.max_schedules {
                return Err(ApiError::LimitReached {
                    limit: schedules_limit(self.config.max_schedules),
                });
            }
        }
        let summary = ScheduleSummary::new(
            ScheduleId::generate(),
            spec.name,
            ScheduleKind::Runtime,
            spec.task,
            spec.trigger,
            misfire,
            spec.overlap,
            spec.jitter.filter(|j| !j.is_zero()),
            spec.enabled,
            now,
            actor,
        );
        let mut entry = ScheduleEntry {
            stored: StoredSchedule {
                summary,
                params: spec.params,
            },
            compiled: Some(compiled),
            due: None,
        };
        self.arm(&mut entry, None);
        self.save_and_publish(entry).await
    }

    pub(crate) async fn update_schedule(
        &self,
        actor: &str,
        r: &ScheduleRef,
        update: ScheduleUpdate,
    ) -> ApiResult<Schedule> {
        self.check_writable()?;
        let _w = self.writer.lock().await;
        let now = self.now();
        let (mut stored, old_trigger) = {
            let st = self.lock();
            let id = self.find_schedule(&st, r)?;
            let entry = &st.schedules[&id];
            if entry.stored.summary.kind == ScheduleKind::Code {
                return Err(ApiError::ReadOnly { schedule: id });
            }
            if let Some(name) = &update.name
                && st.names.get(name).is_some_and(|other| *other != id)
            {
                return Err(ApiError::AlreadyExists { name: name.clone() });
            }
            (entry.stored.clone(), entry.stored.summary.trigger.clone())
        };
        let s = &mut stored.summary;
        if let Some(name) = update.name {
            s.name = Some(name);
        }
        if let Some(task) = update.task {
            s.task = task;
        }
        if let Some(params) = update.params {
            stored.params = params;
        }
        let s = &mut stored.summary;
        if let Some(trigger) = update.trigger {
            s.trigger = trigger;
        }
        if let Some(misfire) = update.misfire {
            s.misfire = misfire;
        }
        if let Some(overlap) = update.overlap {
            s.overlap = overlap;
        }
        if let Some(jitter) = update.jitter {
            s.jitter = Some(jitter).filter(|j| !j.is_zero());
        }
        if let Some(enabled) = update.enabled {
            s.enabled = enabled;
        }
        s.updated = now;
        s.updated_by = actor.to_owned();
        let trigger_changed = s.trigger != old_trigger;
        let compiled = check_definition(
            &self.tasks,
            &self.config,
            &s.task,
            &stored.params,
            &s.trigger,
            s.misfire,
            s.jitter,
            s.created,
            if trigger_changed { now } else { Timestamp::MIN },
        )?;
        let s = &mut stored.summary;
        rearm_state(s, &compiled);
        let mut entry = ScheduleEntry {
            stored,
            compiled: Some(compiled),
            due: None,
        };
        self.arm(&mut entry, None);
        self.save_and_publish(entry).await
    }

    pub(crate) async fn delete_schedule(&self, r: &ScheduleRef) -> ApiResult<()> {
        self.check_writable()?;
        let _w = self.writer.lock().await;
        let id = {
            let st = self.lock();
            let id = self.find_schedule(&st, r)?;
            if st.schedules[&id].stored.summary.kind == ScheduleKind::Code {
                return Err(ApiError::ReadOnly { schedule: id });
            }
            id
        };
        self.store.delete_schedule(id).await.map_err(|e| {
            self.store_failed(&e);
            ApiError::unavailable(e.message)
        })?;
        let mut st = self.lock();
        if let Some(entry) = st.schedules.remove(&id)
            && let Some(name) = entry.stored.summary.name
        {
            st.names.remove(&name);
        }
        st.publish(
            self.now(),
            EventPayload::ScheduleRemoved { schedule_id: id },
        );
        Ok(())
    }

    pub(crate) async fn set_enabled(
        &self,
        actor: &str,
        r: &ScheduleRef,
        enabled: bool,
    ) -> ApiResult<Schedule> {
        self.check_writable()?;
        let _w = self.writer.lock().await;
        let now = self.now();
        let mut entry = {
            let st = self.lock();
            let id = self.find_schedule(&st, r)?;
            let e = &st.schedules[&id];
            if e.stored.summary.enabled == enabled {
                return Ok(self.masked_schedule(e));
            }
            ScheduleEntry {
                stored: e.stored.clone(),
                compiled: e.compiled.clone(),
                due: None,
            }
        };
        let s = &mut entry.stored.summary;
        s.enabled = enabled;
        s.updated = now;
        s.updated_by = actor.to_owned();
        if s.state == ScheduleState::Active || s.state == ScheduleState::Paused {
            s.state = if enabled {
                ScheduleState::Active
            } else {
                ScheduleState::Paused
            };
        }
        // Resuming never fires the times passed while paused.
        let after = enabled.then_some(now);
        let after = match (&entry.compiled, after) {
            (Some(Compiled::Once { .. }), _) => None,
            (_, a) => a,
        };
        self.arm(&mut entry, after);
        self.save_and_publish(entry).await
    }

    /// A manual fire: a run now, without jitter, under the `overlap` policy.
    pub(crate) async fn trigger_schedule(
        &self,
        actor: &str,
        r: &ScheduleRef,
    ) -> ApiResult<TriggerOutcome> {
        self.check_writable()?;
        let _w = self.writer.lock().await;
        let now = self.now();
        let (stored, after) = {
            let st = self.lock();
            let id = self.find_schedule(&st, r)?;
            let entry = &st.schedules[&id];
            if entry.compiled.is_none() || self.tasks.get(&entry.stored.summary.task).is_none() {
                return Err(ApiError::UnknownTask {
                    task: entry.stored.summary.task.to_string(),
                });
            }
            if st.waiting >= self.config.max_waiting {
                return Err(ApiError::QueueFull);
            }
            let overlap = overlap_check(&st, &entry.stored.summary, &HashSet::new());
            (entry.stored.clone(), overlap)
        };
        let summary = stored.summary.clone();
        let after = match after {
            Err(reason) => {
                self.lock().publish(
                    now,
                    EventPayload::ScheduleFired {
                        schedule_id: summary.id,
                        run_id: None,
                        skipped_reason: Some(reason),
                        summary,
                    },
                );
                return Ok(TriggerOutcome::Skipped { reason });
            }
            Ok(after) => after,
        };
        let Some(task) = self.tasks.get(&summary.task).cloned() else {
            return Err(ApiError::UnknownTask {
                task: summary.task.to_string(),
            });
        };
        let run = new_run(
            &task,
            stored.params.clone(),
            actor,
            Origin::Schedule(summary.id),
            None,
            None,
            after,
            now,
        );
        let id = run.id;
        self.store
            .insert_run(StoredRun {
                run: run.clone(),
                key: None,
            })
            .await
            .map_err(|e| {
                self.store_failed(&e);
                ApiError::unavailable(e.message)
            })?;
        let mut st = self.lock();
        self.publish_run(&mut st, run, None);
        st.publish(
            now,
            EventPayload::ScheduleFired {
                schedule_id: summary.id,
                run_id: Some(id),
                skipped_reason: None,
                summary,
            },
        );
        drop(st);
        self.wake_dispatcher.notify_one();
        Ok(TriggerOutcome::Fired { run: id })
    }

    /// The scheduler loop.
    pub(crate) async fn scheduler_loop(self: Arc<Self>) {
        let mut stopped = self.stopped.subscribe();
        let mut last_wall = self.now();
        let mut last_mono = self.clock.monotonic();
        loop {
            let notified = self.wake_scheduler.notified();
            self.check_fault("scheduler");
            let now = self.now();
            // A due fire is aimed at only when it can be made: otherwise a fire left in
            // the past would make `sleep_until` return at once, and the loop would spin.
            let next = {
                let st = self.lock();
                if st.phase == Phase::Running && st.store_down.is_none() {
                    st.schedules
                        .values()
                        .filter_map(|e| e.due.map(|d| d.1))
                        .min()
                } else {
                    None
                }
            };
            let step = clock::add(now, self.config.sleep_step);
            let target = next.map_or(step, |n| n.min(step));
            let mut timed_out = false;
            tokio::select! {
                () = self.clock.sleep_until(target) => timed_out = true,
                () = notified => {}
                _ = stopped.changed() => return,
            }
            let now = self.now();
            let mono = self.clock.monotonic();
            let wall_elapsed = now.duration_since(last_wall);
            let mono_elapsed = SignedDuration::try_from(mono.saturating_sub(last_mono))
                .unwrap_or(SignedDuration::MAX);
            let drift = (wall_elapsed - mono_elapsed).abs();
            let tolerance = SignedDuration::try_from(self.config.clock_tolerance)
                .unwrap_or(SignedDuration::MAX);
            let late = timed_out && now.duration_since(target) > tolerance;
            if drift > tolerance || late {
                self.recompute_after_jump(now).await;
            }
            last_wall = now;
            last_mono = mono;
            match self.lock().phase {
                Phase::Running => {}
                Phase::Stopped => return,
                _ => continue,
            }
            if self.lock().store_down.is_some() {
                continue;
            }
            let due: Vec<ScheduleId> = {
                let st = self.lock();
                st.schedules
                    .iter()
                    .filter(|(_, e)| e.due.is_some_and(|d| d.1 <= now))
                    .map(|(id, _)| *id)
                    .collect()
            };
            for id in due {
                self.fire(id).await;
            }
        }
    }

    /// After a clock jump: next fires still ahead are recomputed from now (never at or
    /// before the last fire); fires left behind follow the misfire grace.
    async fn recompute_after_jump(&self, now: Timestamp) {
        let mut st = self.lock();
        let ids: Vec<ScheduleId> = st.schedules.keys().copied().collect();
        for id in ids {
            let Some(mut entry) = st.schedules.remove(&id) else {
                continue;
            };
            let before = entry.stored.summary.next_fires.clone();
            if entry.due.is_some_and(|d| d.0 > now)
                && !matches!(entry.compiled, Some(Compiled::Once { .. }))
            {
                self.arm(&mut entry, Some(now));
            }
            let changed = entry.stored.summary.next_fires != before;
            let summary = entry.stored.summary.clone();
            st.schedules.insert(id, entry);
            if changed {
                st.publish(now, EventPayload::ScheduleChanged { schedule: summary });
            }
        }
    }

    /// Handles the due fire of one schedule.
    async fn fire(&self, id: ScheduleId) {
        let _w = self.writer.lock().await;
        let now = self.now();
        let (mut stored, compiled, (nominal, at)) = {
            let st = self.lock();
            let Some(entry) = st.schedules.get(&id) else {
                return;
            };
            let (Some(due), Some(compiled)) = (entry.due, entry.compiled.clone()) else {
                return;
            };
            if due.1 > now {
                return;
            }
            (entry.stored.clone(), compiled, due)
        };
        let Some(task) = self.tasks.get(&stored.summary.task).cloned() else {
            return;
        };
        let grace =
            SignedDuration::try_from(self.config.misfire_grace).unwrap_or(SignedDuration::MAX);
        let missed = now.duration_since(at) > grace;

        // The nominal times this fire stands for, and how many runs it makes.
        let mut last = nominal;
        let (runs_wanted, skip_reason) = if missed {
            let mut count = 1usize;
            while count < MAX_MISSED {
                match compiled.next_after(last) {
                    Some(t) if t <= now => {
                        last = t;
                        count += 1;
                    }
                    _ => break,
                }
            }
            match stored.summary.misfire {
                MisfirePolicy::Skip => (0, Some(SkipReason::Misfire)),
                MisfirePolicy::FireOnce => (1, None),
                MisfirePolicy::FireAll { max } => (count.min(max as usize), None),
                _ => (0, Some(SkipReason::Misfire)),
            }
        } else {
            (1, None)
        };

        let mut runs: Vec<StoredRun> = Vec::new();
        let mut skipped = skip_reason;
        {
            let st = self.lock();
            let mut created: HashSet<RunId> = HashSet::new();
            for waiting in (st.waiting..).take(runs_wanted) {
                if waiting >= self.config.max_waiting {
                    skipped = Some(SkipReason::QueueFull);
                    break;
                }
                let after = match overlap_check_with(&st, &stored.summary, &created, &runs) {
                    Ok(after) => after,
                    Err(reason) => {
                        skipped = Some(reason);
                        break;
                    }
                };
                let run = new_run(
                    &task,
                    stored.params.clone(),
                    reserved_actors::SCHEDULER,
                    Origin::Schedule(id),
                    None,
                    None,
                    after,
                    now,
                );
                created.insert(run.id);
                runs.push(StoredRun { run, key: None });
            }
        }

        stored.summary.last_fire = Some(last);
        let completed = matches!(compiled, Compiled::Once { .. });
        if completed {
            stored.summary.state = ScheduleState::Completed;
        }
        let mut entry = ScheduleEntry {
            stored,
            compiled: Some(compiled),
            due: None,
        };
        self.arm(&mut entry, Some(last));
        let fire = Fire {
            schedule: entry.stored.clone(),
            runs: runs.clone(),
        };
        if let Err(e) = self.store.record_fire(fire).await {
            // Not recorded: the fire stays due and is tried again once the store is back.
            self.store_failed(&e);
            return;
        }
        self.store_recovered();
        let summary = entry.stored.summary.clone();
        let mut st = self.lock();
        st.schedules.insert(id, entry);
        let mut fired = false;
        for r in runs {
            let run_id = r.run.id;
            self.publish_run(&mut st, r.run, None);
            st.publish(
                now,
                EventPayload::ScheduleFired {
                    schedule_id: id,
                    run_id: Some(run_id),
                    skipped_reason: None,
                    summary: summary.clone(),
                },
            );
            fired = true;
        }
        let _ = fired;
        if let Some(reason) = skipped {
            st.publish(
                now,
                EventPayload::ScheduleFired {
                    schedule_id: id,
                    run_id: None,
                    skipped_reason: Some(reason),
                    summary,
                },
            );
        }
        drop(st);
        self.wake_dispatcher.notify_one();
    }
}

/// Re-arms a `Once` whose time moved after its last fire; a later one stays `Completed`.
fn rearm_state(s: &mut ScheduleSummary, compiled: &Compiled) {
    if let Compiled::Once { at } = compiled {
        let moved_later = s.last_fire.is_none_or(|last| *at > last);
        if s.state == ScheduleState::Completed && moved_later {
            s.state = if s.enabled {
                ScheduleState::Active
            } else {
                ScheduleState::Paused
            };
        }
    }
}

pub(crate) fn rearm_code_once(s: &mut ScheduleSummary, compiled: &Compiled) {
    rearm_state(s, compiled);
}

/// The `after` of a new run under the schedule's `overlap` policy, or why it is skipped.
fn overlap_check(
    st: &State,
    summary: &ScheduleSummary,
    created: &HashSet<RunId>,
) -> Result<Option<RunId>, SkipReason> {
    overlap_check_with(st, summary, created, &[])
}

fn overlap_check_with(
    st: &State,
    summary: &ScheduleSummary,
    _created: &HashSet<RunId>,
    pending: &[StoredRun],
) -> Result<Option<RunId>, SkipReason> {
    let origin = Origin::Schedule(summary.id);
    let mut unfinished: Vec<(RunId, Option<RunId>, RunState)> = st
        .runs
        .values()
        .filter(|e| e.run.origin == origin && e.run.state.is_active())
        .map(|e| (e.run.id, e.run.after, e.run.state))
        .collect();
    unfinished.extend(pending.iter().map(|r| (r.run.id, r.run.after, r.run.state)));
    if unfinished.is_empty() {
        return Ok(None);
    }
    match summary.overlap {
        OverlapPolicy::Allow => Ok(None),
        OverlapPolicy::Queue => {
            let active =
                |id: &RunId| st.runs.contains_key(id) || pending.iter().any(|r| r.run.id == *id);
            if unfinished
                .iter()
                .any(|(_, after, _)| after.as_ref().is_some_and(active))
            {
                return Err(SkipReason::Overlap);
            }
            Ok(unfinished.iter().map(|(id, _, _)| *id).max())
        }
        _ => Err(SkipReason::Overlap),
    }
}
