//! The console's argument syntax: words with shell-like quoting, durations, instants and
//! the lower-case names of policies and enums. Every value is checked here, before a call.

use std::time::Duration;

use jiff::civil::DateTime;
use jiff::tz::TimeZone;
use jiff::{Span, SpanRelativeTo, Timestamp};
use taskfab_api::{LogLevel, MisfirePolicy, OverlapPolicy, Priority, RunState};

/// Splits a command line into words: separated by spaces, with `'…'`, `"…"` and `\`,
/// without expansion of any kind.
pub(crate) fn split(line: &str) -> Result<Vec<String>, String> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut in_word = false;
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        match c {
            c if c.is_whitespace() => {
                if in_word {
                    words.push(std::mem::take(&mut word));
                    in_word = false;
                }
            }
            '\'' => {
                in_word = true;
                loop {
                    match chars.next() {
                        Some('\'') => break,
                        Some(c) => word.push(c),
                        None => return Err("unterminated single quote".to_owned()),
                    }
                }
            }
            '"' => {
                in_word = true;
                loop {
                    match chars.next() {
                        Some('"') => break,
                        Some('\\') => match chars.next() {
                            Some(c @ ('"' | '\\')) => word.push(c),
                            Some(c) => {
                                word.push('\\');
                                word.push(c);
                            }
                            None => return Err("unterminated double quote".to_owned()),
                        },
                        Some(c) => word.push(c),
                        None => return Err("unterminated double quote".to_owned()),
                    }
                }
            }
            '\\' => {
                in_word = true;
                match chars.next() {
                    Some(c) => word.push(c),
                    None => return Err("a line cannot end with `\\`".to_owned()),
                }
            }
            c => {
                in_word = true;
                word.push(c);
            }
        }
    }
    if in_word {
        words.push(word);
    }
    Ok(words)
}

/// A duration: a number with a unit (`ms`, `s`, `m`, `h`, `d`), possibly several and with a
/// fraction (`500ms`, `1h30m`, `1.5h`, `2d`), or ISO 8601 (`PT5M`). A day is 24 hours.
pub(crate) fn duration(text: &str) -> Result<Duration, String> {
    let invalid = || {
        format!(
            "invalid duration {text:?}: give a number with a unit (ms, s, m, h, d), such as 30s or 1h30m"
        )
    };
    if text.trim_start().starts_with('-') {
        return Err(format!(
            "invalid duration {text:?}: a duration cannot be negative"
        ));
    }
    let span: Span = text.parse().map_err(|_| invalid())?;
    if span.is_negative() {
        return Err(format!(
            "invalid duration {text:?}: a duration cannot be negative"
        ));
    }
    if span.get_years() != 0 || span.get_months() != 0 || span.get_weeks() != 0 {
        return Err(format!(
            "invalid duration {text:?}: weeks, months and years are not accepted, use days"
        ));
    }
    let signed = span
        .to_duration(SpanRelativeTo::days_are_24_hours())
        .map_err(|_| invalid())?;
    Duration::try_from(signed).map_err(|_| invalid())
}

/// A point in time as written: an instant, or a local time without offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum When {
    /// RFC 3339 with an offset or `Z`.
    Instant(Timestamp),
    /// A local time, to be read in a time zone.
    Local(DateTime),
}

/// An instant (`2026-12-24T18:00:00+01:00`) or a local time without offset
/// (`2026-12-24T18:00`, `2026-12-24 18:00`, seconds optional). The form with an offset is
/// tried first, so that an offset is never dropped.
pub(crate) fn when(text: &str) -> Result<When, String> {
    if let Ok(at) = text.parse::<Timestamp>() {
        return Ok(When::Instant(at));
    }
    let has_time = text.contains('T') || text.contains(' ') || text.contains('t');
    match text.parse::<DateTime>() {
        Ok(local) if has_time => Ok(When::Local(local)),
        _ => Err(format!(
            "invalid time {text:?}: give 2026-12-24T18:00:00+01:00, 2026-12-24T18:00:00Z, or a local time such as 2026-12-24 18:00"
        )),
    }
}

/// A time zone by its IANA name.
pub(crate) fn time_zone(name: &str) -> Result<TimeZone, String> {
    TimeZone::get(name).map_err(|_| format!("unknown time zone {name:?}"))
}

/// An instant: one with an offset as it is, a local time read in `zone` (a time in a gap
/// moves after it, a repeated time takes its first occurrence).
pub(crate) fn instant(text: &str, zone: &str) -> Result<Timestamp, String> {
    match when(text)? {
        When::Instant(at) => Ok(at),
        When::Local(local) => time_zone(zone)?
            .to_ambiguous_timestamp(local)
            .compatible()
            .map_err(|e| format!("invalid time {text:?} in {zone}: {e}")),
    }
}

fn one_of<T: Copy>(what: &str, text: &str, values: &[(&str, T)]) -> Result<T, String> {
    values
        .iter()
        .find(|(name, _)| *name == text)
        .map(|(_, value)| *value)
        .ok_or_else(|| {
            let names: Vec<&str> = values.iter().map(|(name, _)| *name).collect();
            format!("invalid {what} {text:?}: expected {}", names.join(", "))
        })
}

pub(crate) const PRIORITIES: &[(&str, Priority)] = &[
    ("low", Priority::Low),
    ("normal", Priority::Normal),
    ("high", Priority::High),
];

pub(crate) const LEVELS: &[(&str, LogLevel)] = &[
    ("trace", LogLevel::Trace),
    ("debug", LogLevel::Debug),
    ("info", LogLevel::Info),
    ("warn", LogLevel::Warn),
    ("error", LogLevel::Error),
];

pub(crate) const STATES: &[(&str, RunState)] = &[
    ("queued", RunState::Queued),
    ("running", RunState::Running),
    ("retrying", RunState::Retrying),
    ("succeeded", RunState::Succeeded),
    ("failed", RunState::Failed),
    ("cancelled", RunState::Cancelled),
    ("timed-out", RunState::TimedOut),
    ("interrupted", RunState::Interrupted),
];

pub(crate) const OVERLAPS: &[(&str, OverlapPolicy)] = &[
    ("skip", OverlapPolicy::Skip),
    ("queue", OverlapPolicy::Queue),
    ("allow", OverlapPolicy::Allow),
];

/// The names `--misfire` takes, for completion.
pub(crate) const MISFIRES: &[&str] = &["skip", "fire-once", "fire-all="];

pub(crate) fn priority(text: &str) -> Result<Priority, String> {
    one_of("priority", text, PRIORITIES)
}

pub(crate) fn level(text: &str) -> Result<LogLevel, String> {
    one_of("level", text, LEVELS)
}

pub(crate) fn state(text: &str) -> Result<RunState, String> {
    one_of("state", text, STATES)
}

pub(crate) fn overlap(text: &str) -> Result<OverlapPolicy, String> {
    one_of("overlap policy", text, OVERLAPS)
}

/// `skip`, `fire-once` or `fire-all=N` with `N` from 1 to 100.
pub(crate) fn misfire(text: &str) -> Result<MisfirePolicy, String> {
    match text {
        "skip" => Ok(MisfirePolicy::Skip),
        "fire-once" => Ok(MisfirePolicy::FireOnce),
        _ => {
            let max = text
                .strip_prefix("fire-all=")
                .and_then(|n| n.parse::<u32>().ok())
                .filter(|n| (1..=100).contains(n));
            max.map(|max| MisfirePolicy::FireAll { max }).ok_or_else(|| {
                format!(
                    "invalid misfire policy {text:?}: expected skip, fire-once or fire-all=N with N from 1 to 100"
                )
            })
        }
    }
}

/// The lower-case name of a run state.
pub(crate) fn state_name(state: RunState) -> &'static str {
    STATES
        .iter()
        .find(|(_, s)| *s == state)
        .map_or("unknown", |(name, _)| name)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "tests")]

    use super::*;

    #[test]
    fn words_and_quotes() {
        assert_eq!(
            split(r#"run backup db=main  tables='["a","b"]' note="a \"b\"" x\ y"#).unwrap(),
            vec![
                "run",
                "backup",
                "db=main",
                r#"tables=["a","b"]"#,
                r#"note=a "b""#,
                "x y"
            ]
        );
        assert_eq!(split("  ").unwrap(), Vec::<String>::new());
        assert_eq!(split("a ''").unwrap(), vec!["a", ""]);
        assert!(split("say 'oops").is_err());
        assert!(split("say \"oops").is_err());
        // No expansion of any kind.
        assert_eq!(split("$HOME ~/x *").unwrap(), vec!["$HOME", "~/x", "*"]);
    }

    #[test]
    fn durations_with_each_unit() {
        let s = Duration::from_secs;
        assert_eq!(duration("500ms").unwrap(), Duration::from_millis(500));
        assert_eq!(duration("30s").unwrap(), s(30));
        assert_eq!(duration("5m").unwrap(), s(300));
        assert_eq!(duration("1h30m").unwrap(), s(5400));
        assert_eq!(duration("1.5h").unwrap(), s(5400));
        assert_eq!(duration("2d").unwrap(), s(48 * 3600));
        assert_eq!(duration("PT5M").unwrap(), s(300));
        assert_eq!(duration("0s").unwrap(), s(0));
    }

    #[test]
    fn durations_refused() {
        for text in ["30", "-5s", "5s ago", "1w", "2mo", "1y", "", "soon", "P1W"] {
            assert!(duration(text).is_err(), "{text} was accepted");
        }
    }

    #[test]
    fn instants_and_local_times() {
        let at: Timestamp = "2026-12-24T17:00:00Z".parse().unwrap();
        assert_eq!(
            when("2026-12-24T18:00:00+01:00").unwrap(),
            When::Instant(at)
        );
        assert_eq!(
            instant("2026-12-24T18:00:00+01:00", "Asia/Tokyo").unwrap(),
            at
        );
        let local = jiff::civil::date(2026, 12, 24).at(18, 0, 0, 0);
        assert_eq!(when("2026-12-24T18:00").unwrap(), When::Local(local));
        assert_eq!(when("2026-12-24 18:00").unwrap(), When::Local(local));
        assert_eq!(when("2026-12-24 18:00:00").unwrap(), When::Local(local));
        // A local time is read in UTC by default, or in the zone given.
        assert_eq!(
            instant("2026-12-24 18:00", "UTC").unwrap(),
            "2026-12-24T18:00:00Z".parse::<Timestamp>().unwrap()
        );
        assert_eq!(instant("2026-12-24 18:00", "Europe/Paris").unwrap(), at);
        for text in ["tomorrow", "2026-12-24", "18:00", "2026-13-01 10:00"] {
            assert!(when(text).is_err(), "{text} was accepted");
        }
        assert!(instant("2026-12-24 18:00", "Mars/Olympus").is_err());
    }

    #[test]
    fn a_time_in_a_gap_moves_after_it() {
        // Paris skips from 02:00 to 03:00 on 2027-03-28.
        let at = instant("2027-03-28 02:30", "Europe/Paris").unwrap();
        assert_eq!(at, "2027-03-28T01:30:00Z".parse::<Timestamp>().unwrap());
        // A repeated time takes its first occurrence.
        let at = instant("2027-10-31 02:30", "Europe/Paris").unwrap();
        assert_eq!(at, "2027-10-31T00:30:00Z".parse::<Timestamp>().unwrap());
    }

    #[test]
    fn policies_and_enums() {
        assert_eq!(misfire("skip").unwrap(), MisfirePolicy::Skip);
        assert_eq!(misfire("fire-once").unwrap(), MisfirePolicy::FireOnce);
        assert_eq!(
            misfire("fire-all=100").unwrap(),
            MisfirePolicy::FireAll { max: 100 }
        );
        for text in [
            "fire-all=0",
            "fire-all=101",
            "fire-all",
            "Skip",
            "fire_once",
        ] {
            assert!(misfire(text).is_err(), "{text} was accepted");
        }
        for (name, value) in OVERLAPS {
            assert_eq!(overlap(name).unwrap(), *value);
        }
        for (name, value) in PRIORITIES {
            assert_eq!(priority(name).unwrap(), *value);
        }
        for (name, value) in LEVELS {
            assert_eq!(level(name).unwrap(), *value);
        }
        for (name, value) in STATES {
            assert_eq!(state(name).unwrap(), *value);
            assert_eq!(state_name(*value), *name);
        }
        assert!(overlap("Queue").is_err());
        assert!(priority("urgent").is_err());
        assert!(level("warning").is_err());
        assert!(state("timed_out").is_err());
    }
}
