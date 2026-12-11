//! What the console shows: cleaned values, event lines, status rows and tables.

use std::fmt::Display;
use std::time::Duration;

use jiff::Timestamp;
use jiff::tz::TimeZone;
use taskfab_api::text::is_unsafe_char;
use taskfab_api::{
    EngineState, Event, EventPayload, LogLevel, LogRecord, RunId, RunState, RunSummary,
};
use taskfab_mirror::MirrorState;
use tilefab::{Color, Line, Modifier, Span, Style};

/// A value received from the engine, made safe to display on one line: line breaks become
/// `↵`, a tab a space, and the C0 and C1 controls, DEL and the bidirectional formatting
/// characters are removed. `U+FFFD`, left by an engine that cleaned the value, is kept.
pub(crate) fn clean(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\r' => {
                if chars.peek() == Some(&'\n') {
                    chars.next();
                }
                out.push('↵');
            }
            '\n' | '\u{2028}' | '\u{2029}' | '\u{85}' => out.push('↵'),
            '\t' => out.push(' '),
            c if is_unsafe_char(c) => {}
            c => out.push(c),
        }
    }
    out
}

/// The hexadecimal digits of an id, without hyphens.
pub(crate) fn hex(id: impl Display) -> String {
    id.to_string().chars().filter(|c| *c != '-').collect()
}

/// The short form of an id: its last 8 hexadecimal digits.
pub(crate) fn short(id: impl Display) -> String {
    let hex = hex(id);
    hex[hex.len().saturating_sub(8)..].to_owned()
}

/// `HH:MM:SS` in `zone`.
pub(crate) fn clock(at: Timestamp, zone: &TimeZone) -> String {
    zone.to_datetime(at).strftime("%H:%M:%S").to_string()
}

/// A date and time in `zone`, to the second.
pub(crate) fn date_time(at: Timestamp, zone: &TimeZone) -> String {
    zone.to_datetime(at)
        .strftime("%Y-%m-%d %H:%M:%S")
        .to_string()
}

/// A duration for a result: `6.2 s` below a minute, `1m 12s` above.
pub(crate) fn seconds(d: Duration) -> String {
    if d < Duration::from_secs(60) {
        format!("{:.1} s", d.as_secs_f64())
    } else {
        elapsed(d)
    }
}

/// A duration for a status row: `4s`, `1m 12s`, `2h 05m`.
pub(crate) fn elapsed(d: Duration) -> String {
    let s = d.as_secs();
    match s {
        0..60 => format!("{s}s"),
        60..3600 => format!("{}m {:02}s", s / 60, s % 60),
        _ => format!("{}h {:02}m", s / 3600, (s % 3600) / 60),
    }
}

/// The time from `from` to `to`, zero if negative.
pub(crate) fn between(from: Timestamp, to: Timestamp) -> Duration {
    Duration::try_from(to.duration_since(from)).unwrap_or_default()
}

pub(crate) fn state_style(state: RunState) -> Style {
    match state {
        RunState::Succeeded => Style::new().fg(Color::Green),
        RunState::Failed | RunState::TimedOut => Style::new().fg(Color::Red),
        RunState::Cancelled | RunState::Interrupted => Style::new().fg(Color::Yellow),
        _ => Style::new(),
    }
}

pub(crate) fn level_style(level: LogLevel) -> Style {
    match level {
        LogLevel::Error => Style::new().fg(Color::Red),
        LogLevel::Warn => Style::new().fg(Color::Yellow),
        LogLevel::Info => Style::new(),
        _ => Style::new().add_modifier(Modifier::DIM),
    }
}

fn level_name(level: LogLevel) -> &'static str {
    match level {
        LogLevel::Trace => "trace",
        LogLevel::Debug => "debug",
        LogLevel::Info => "info",
        LogLevel::Warn => "warn",
        LogLevel::Error => "error",
    }
}

/// The display name of a run state: `Succeeded`, `TimedOut`…
pub(crate) fn state_label(state: RunState) -> String {
    format!("{state:?}")
}

fn dim() -> Style {
    Style::new().add_modifier(Modifier::DIM)
}

/// The first columns of an output line: time, task (or schedule), run id (or blank).
fn head(time: Timestamp, zone: &TimeZone, who: &str, id: &str) -> Vec<Span<'static>> {
    vec![
        Span::styled(clock(time, zone), dim()),
        Span::raw("  "),
        Span::raw(format!("{:<10}", clean(who))),
        Span::raw(" "),
        Span::styled(format!("{id:<8}"), dim()),
        Span::raw("  "),
    ]
}

/// The final line of a run: `finished  Succeeded  in 6.2 s  "42 pages"`.
pub(crate) fn finished_line(
    time: Timestamp,
    zone: &TimeZone,
    run: &RunSummary,
    state: RunState,
    output_summary: Option<&str>,
    error: Option<&str>,
) -> Line<'static> {
    let mut spans = head(time, zone, run.task.as_str(), &short(run.id));
    spans.push(Span::raw("finished  "));
    spans.push(Span::styled(state_label(state), state_style(state)));
    if let (Some(started), Some(finished)) = (run.started, run.finished) {
        spans.push(Span::raw(format!(
            "  in {}",
            seconds(between(started, finished))
        )));
    }
    if let Some(summary) = output_summary {
        spans.push(Span::raw(format!("  \"{}\"", clean(summary))));
    }
    if let Some(error) = error {
        spans.push(Span::raw("  "));
        spans.push(Span::styled(clean(error), state_style(state)));
    }
    Line::from(spans)
}

/// The line of an event in the output area, if it has one. A line about a schedule shows
/// the schedule's name where a run line shows the run id.
pub(crate) fn event_line(
    event: &Event,
    zone: &TimeZone,
    state: &MirrorState,
) -> Option<Line<'static>> {
    let time = event.time;
    let line = match &event.payload {
        EventPayload::RunQueued { run } => {
            let mut spans = head(time, zone, run.task.as_str(), &short(run.id));
            spans.push(Span::raw("queued"));
            Line::from(spans)
        }
        EventPayload::RunStarted { attempt, run } => {
            let mut spans = head(time, zone, run.task.as_str(), &short(run.id));
            spans.push(Span::raw(format!("started (attempt {attempt})")));
            Line::from(spans)
        }
        EventPayload::RunRetrying {
            attempt,
            at,
            error,
            run,
        } => {
            let mut spans = head(time, zone, run.task.as_str(), &short(run.id));
            spans.push(Span::styled(
                format!(
                    "attempt {attempt} failed, retrying at {}: ",
                    clock(*at, zone)
                ),
                Style::new().fg(Color::Yellow),
            ));
            spans.push(Span::raw(clean(error)));
            Line::from(spans)
        }
        EventPayload::RunFinished {
            state: final_state,
            output_summary,
            error,
            run,
        } => finished_line(
            time,
            zone,
            run,
            *final_state,
            output_summary.as_deref(),
            error.as_deref(),
        ),
        EventPayload::ScheduleFired {
            schedule_id,
            run_id,
            skipped_reason,
            summary,
        } => {
            let name = summary
                .name
                .as_ref()
                .map_or_else(|| short(schedule_id), ToString::to_string);
            let mut spans = head(time, zone, summary.task.as_str(), "");
            match (run_id, skipped_reason) {
                (_, Some(reason)) => {
                    spans.push(Span::raw(format!("{}  ", clean(&name))));
                    spans.push(Span::styled(
                        format!("skipped ({})", skip_text(*reason)),
                        Style::new().fg(Color::Yellow),
                    ));
                }
                (Some(run), None) => {
                    spans.push(Span::raw(format!(
                        "{}  fired: run {}",
                        clean(&name),
                        short(run)
                    )));
                }
                (None, None) => spans.push(Span::raw(format!("{}  fired", clean(&name)))),
            }
            Line::from(spans)
        }
        EventPayload::ScheduleRemoved { schedule_id } => {
            let name = state
                .schedules
                .get(schedule_id)
                .and_then(|s| s.name.as_ref())
                .map_or_else(|| short(schedule_id), ToString::to_string);
            let mut spans = head(time, zone, "", "");
            spans.push(Span::raw(format!("schedule {} removed", clean(&name))));
            Line::from(spans)
        }
        EventPayload::EngineState { state: engine } => {
            let mut spans = head(time, zone, "engine", "");
            let (text, style) = match engine {
                EngineState::Starting => ("starting".to_owned(), Style::new()),
                EngineState::Running => ("running".to_owned(), Style::new().fg(Color::Green)),
                EngineState::Degraded { reason } => (
                    format!("degraded: {}", clean(reason)),
                    Style::new().fg(Color::Red),
                ),
                EngineState::Draining => ("draining".to_owned(), Style::new().fg(Color::Yellow)),
                EngineState::Stopped => ("stopped".to_owned(), Style::new().fg(Color::Yellow)),
                _ => ("changed state".to_owned(), Style::new()),
            };
            spans.push(Span::styled(text, style));
            Line::from(spans)
        }
        _ => return None,
    };
    Some(line)
}

fn skip_text(reason: taskfab_api::SkipReason) -> String {
    match reason {
        taskfab_api::SkipReason::Overlap => "previous run still running".to_owned(),
        other => other.to_string(),
    }
}

/// A log line of a run: `12:04:09  backup  3f2a9c1e  warn  slow disk`.
pub(crate) fn log_line(
    run: RunId,
    task: &str,
    record: &LogRecord,
    zone: &TimeZone,
) -> Line<'static> {
    let mut spans = head(record.time, zone, task, &short(run));
    spans.push(Span::styled(
        format!("{:<5} ", level_name(record.level)),
        level_style(record.level),
    ));
    spans.push(Span::raw(clean(&record.message)));
    for field in &record.fields {
        spans.push(Span::styled(
            format!(" {}={}", clean(&field.name), clean(&field.value)),
            dim(),
        ));
    }
    Line::from(spans)
}

const SPINNER: [char; 10] = ['⠋', '⠙', '⠹', '⠸', '⠼', '⠴', '⠦', '⠧', '⠇', '⠏'];
const GAUGE: usize = 12;

/// The status row of a running run: task, short id, a gauge (or a spinner without
/// fraction), the last progress message, the elapsed time.
pub(crate) fn status_row(run: &RunSummary, now: Timestamp, tick: usize) -> Line<'static> {
    let progress = run.progress.as_ref();
    let gauge = match progress.and_then(|p| p.fraction) {
        Some(fraction) => {
            let fraction = f64::from(fraction).clamp(0.0, 1.0);
            #[allow(
                clippy::cast_possible_truncation,
                clippy::cast_sign_loss,
                reason = "a fraction in [0, 1] times 12, rounded"
            )]
            let filled = (fraction * GAUGE as f64).round() as usize;
            #[allow(
                clippy::cast_possible_truncation,
                clippy::cast_sign_loss,
                reason = "a fraction in [0, 1] as a percentage"
            )]
            let percent = (fraction * 100.0).round() as u32;
            format!(
                "{}{}  {percent:>3} %",
                "▓".repeat(filled),
                "░".repeat(GAUGE - filled)
            )
        }
        None => format!(
            "{:<width$}",
            SPINNER[tick % SPINNER.len()],
            width = GAUGE + 7
        ),
    };
    let message = progress
        .and_then(|p| p.message.as_deref())
        .map(clean)
        .unwrap_or_default();
    let since = run
        .started
        .map(|s| elapsed(between(s, now)))
        .unwrap_or_default();
    Line::from(vec![
        Span::raw(format!(" {:<10}", clean(run.task.as_str()))),
        Span::raw(" "),
        Span::styled(short(run.id), dim()),
        Span::raw("  "),
        Span::styled(gauge, Style::new().fg(Color::Cyan)),
        Span::raw(format!("  {message:<18}")),
        Span::styled(format!(" {since}"), dim()),
    ])
}

/// Lays out a table at `width`: columns that do not fit are dropped from the right, never
/// wrapped. Every cell is cleaned.
pub(crate) fn table(headers: &[&str], rows: &[Vec<String>], width: usize) -> Vec<Line<'static>> {
    let rows: Vec<Vec<String>> = rows
        .iter()
        .map(|row| row.iter().map(|cell| clean(cell)).collect())
        .collect();
    let mut widths: Vec<usize> = headers.iter().map(|h| tilefab::str_width(h)).collect();
    for row in &rows {
        for (i, cell) in row.iter().enumerate() {
            if let Some(w) = widths.get_mut(i) {
                *w = (*w).max(tilefab::str_width(cell));
            }
        }
    }
    let mut columns = widths.len();
    while columns > 1 && widths[..columns].iter().sum::<usize>() + 2 * (columns - 1) > width {
        columns -= 1;
    }
    let render = |cells: Vec<&str>, style: Style| {
        let mut text = String::new();
        for (i, cell) in cells.into_iter().take(columns).enumerate() {
            if i > 0 {
                text.push_str("  ");
            }
            text.push_str(cell);
            if i + 1 < columns {
                let pad = widths[i].saturating_sub(tilefab::str_width(cell));
                text.push_str(&" ".repeat(pad));
            }
        }
        Line::styled(text, style)
    };
    let mut lines = vec![render(
        headers.to_vec(),
        Style::new().add_modifier(Modifier::BOLD),
    )];
    for row in &rows {
        lines.push(render(
            row.iter().map(String::as_str).collect(),
            Style::new(),
        ));
    }
    lines
}

/// The plain text of a line, without its styles.
pub(crate) fn plain_text(line: &Line<'_>) -> String {
    line.spans.iter().map(|s| s.content.as_ref()).collect()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "tests")]

    use super::*;

    #[test]
    fn cleaning_removes_controls_and_keeps_the_replacement_character() {
        // Cleaned by the engine: shown as it is.
        assert_eq!(clean("bad \u{fffd} byte"), "bad \u{fffd} byte");
        // Uncleaned: C0, C1, DEL and a bidirectional override are removed.
        assert_eq!(
            clean("a\u{1b}[31mred\u{7f}\u{9b}x\u{202e}evil\u{2066}"),
            "a[31mredxevil"
        );
        // Line breaks never make a value look like several lines.
        assert_eq!(
            clean("one\ntwo\r\nthree\rfour\u{2028}"),
            "one↵two↵three↵four↵"
        );
        assert_eq!(clean("a\tb"), "a b");
    }

    #[test]
    fn uncleaned_values_from_an_engine_are_cleaned_on_screen() {
        use taskfab_api::{EngineInstance, Origin, Priority, Run, TaskName};
        let mut run = Run::queued(
            RunId::generate(),
            TaskName::try_from("backup").unwrap(),
            serde_json::json!({}),
            "tester",
            Origin::Request,
            Priority::Normal,
            Timestamp::now(),
        )
        .summary();
        run.state = RunState::Failed;
        // An engine that does not clean: C0, C1, DEL, a bidirectional override, a line break.
        let event = Event::new(
            EngineInstance::generate(),
            2,
            1,
            Timestamp::now(),
            EventPayload::RunFinished {
                state: RunState::Failed,
                output_summary: Some("ok\u{7}\u{85}x".to_owned()),
                error: Some("bad\u{1b}[2J\u{202e}gnirts\u{7f}\nnext".to_owned()),
                run,
            },
        );
        let line = event_line(&event, &TimeZone::UTC, &MirrorState::default()).unwrap();
        let text = plain_text(&line);
        assert!(
            text.ends_with("finished  Failed  \"ok↵x\"  bad[2Jgnirts↵next"),
            "{text}"
        );
        assert!(!text.chars().any(|c| c.is_control()));
    }

    #[test]
    fn short_ids_and_durations() {
        let id: RunId = "0190a5b2-7c3d-7e4f-8a9b-0c1d3f2a9c1e".parse().unwrap();
        assert_eq!(short(id), "3f2a9c1e");
        assert_eq!(seconds(Duration::from_millis(6200)), "6.2 s");
        assert_eq!(seconds(Duration::from_secs(72)), "1m 12s");
        assert_eq!(elapsed(Duration::from_secs(4)), "4s");
        assert_eq!(elapsed(Duration::from_secs(7500)), "2h 05m");
    }

    #[test]
    fn tables_drop_columns_from_the_right() {
        let rows = vec![vec!["backup".to_owned(), "a long description".to_owned()]];
        let wide = table(&["task", "description"], &rows, 80);
        assert_eq!(plain_text(&wide[1]), "backup  a long description");
        let narrow = table(&["task", "description"], &rows, 12);
        assert_eq!(plain_text(&narrow[0]), "task");
        assert_eq!(plain_text(&narrow[1]), "backup");
        // Cells are cleaned.
        let rows = vec![vec!["a\u{1b}b\nc".to_owned()]];
        assert_eq!(plain_text(&table(&["x"], &rows, 80)[1]), "ab↵c");
    }
}
