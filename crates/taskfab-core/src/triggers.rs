//! Fire times of triggers, with the time zone rules of the cron syntax.
//!
//! Cron expressions are checked by the validator of `taskfab-api`, then evaluated by
//! `croner` with two adaptations: the day-of-month / day-of-week rule is set from how the
//! day fields are written, and, for a schedule with a fixed hour, the second occurrence of
//! a repeated local time is dropped.

use std::time::Duration;

use jiff::civil::DateTime;
use jiff::tz::{AmbiguousOffset, TimeZone};
use jiff::{SignedDuration, Timestamp};
use taskfab_api::__unstable::CronExpr;
use taskfab_api::{Trigger, limits};

/// A trigger ready to compute fire times.
#[derive(Debug, Clone)]
pub(crate) enum Compiled {
    Cron {
        cron: Box<croner::Cron>,
        hour_is_rate: bool,
        tz: TimeZone,
    },
    Interval {
        period: Duration,
        start: Timestamp,
    },
    Once {
        at: Timestamp,
    },
}

fn time_zone(name: &str) -> Result<TimeZone, String> {
    if name.len() > limits::TIME_ZONE_BYTES {
        return Err(format!(
            "the time zone name is longer than {} bytes",
            limits::TIME_ZONE_BYTES
        ));
    }
    TimeZone::get(name).map_err(|_| format!("unknown time zone {name:?}"))
}

/// Resolves a local time: a time in a gap gives the first valid instant after the gap, a
/// time that occurs twice gives its first occurrence.
pub(crate) fn resolve_local(dt: DateTime, tz: &TimeZone) -> Result<Timestamp, String> {
    let ambiguous = tz.to_ambiguous_timestamp(dt);
    match ambiguous.offset() {
        AmbiguousOffset::Unambiguous { offset } | AmbiguousOffset::Fold { before: offset, .. } => {
            offset
                .to_timestamp(dt)
                .map_err(|e| format!("local time {dt} out of range: {e}"))
        }
        AmbiguousOffset::Gap { after, .. } => {
            // With the offset after the gap, the local time designates an instant before
            // the transition: the transition that follows it is the end of the gap.
            let probe = after
                .to_timestamp(dt)
                .map_err(|e| format!("local time {dt} out of range: {e}"))?;
            tz.following(probe)
                .next()
                .map(|t| t.timestamp())
                .ok_or_else(|| format!("no transition found after the gap at {dt}"))
        }
    }
}

impl Compiled {
    /// Compiles a trigger; `created` is the start of an `Interval` without one.
    pub(crate) fn new(trigger: &Trigger, created: Timestamp) -> Result<Self, String> {
        match trigger {
            Trigger::Cron {
                expression,
                time_zone: tz,
            } => {
                let expr = CronExpr::parse(expression).map_err(|e| e.to_string())?;
                let tz = time_zone(tz)?;
                let dom_and_dow = !(expr.dom_restricted && expr.dow_restricted);
                let cron = croner::parser::CronParser::builder()
                    .seconds(croner::parser::Seconds::Optional)
                    .year(croner::parser::Year::Disallowed)
                    .dom_and_dow(dom_and_dow)
                    .build()
                    .parse(expression)
                    // An expression the validator accepts and `croner` refuses is a bug of
                    // taskfab: it is reported, never a panic.
                    .map_err(|e| format!("cannot evaluate {expression:?}: {e}"))?;
                Ok(Self::Cron {
                    cron: Box::new(cron),
                    hour_is_rate: expr.hour_is_rate,
                    tz,
                })
            }
            Trigger::Interval { period, start } => {
                if *period < limits::MIN_INTERVAL {
                    return Err("the interval period is shorter than 1 s".to_owned());
                }
                Ok(Self::Interval {
                    period: *period,
                    start: start.unwrap_or(created),
                })
            }
            Trigger::Once {
                local_time,
                time_zone: tz,
            } => {
                let tz = time_zone(tz)?;
                Ok(Self::Once {
                    at: resolve_local(*local_time, &tz)?,
                })
            }
            _ => Err("unsupported trigger".to_owned()),
        }
    }

    /// The first fire time strictly after `after`.
    pub(crate) fn next_after(&self, after: Timestamp) -> Option<Timestamp> {
        match self {
            Self::Once { at } => (*at > after).then_some(*at),
            Self::Interval { period, start } => {
                if after < *start {
                    return Some(*start);
                }
                let period_ns = i128::try_from(period.as_nanos()).ok()?;
                let elapsed = after.duration_since(*start).as_nanos();
                let n = elapsed / period_ns + 1;
                let offset = i64::try_from(n * period_ns).ok()?;
                start.checked_add(SignedDuration::from_nanos(offset)).ok()
            }
            Self::Cron {
                cron,
                hour_is_rate,
                tz,
            } => {
                let mut from = after;
                // A bounded number of steps: each skipped result is a second occurrence of
                // a repeated local time, of which a day has at most a few.
                for _ in 0..1000 {
                    let zoned = from.to_zoned_datetime(tz.clone());
                    let next = cron.find_next_occurrence(&zoned, false).ok()?;
                    let t = next.timestamp();
                    if t <= from {
                        return None;
                    }
                    if !hour_is_rate && is_second_occurrence(t, tz) {
                        from = t;
                        continue;
                    }
                    return Some(t);
                }
                None
            }
        }
    }

    /// The next `n` fire times strictly after `after`.
    pub(crate) fn next_n(&self, after: Timestamp, n: usize) -> Vec<Timestamp> {
        let mut out = Vec::with_capacity(n);
        let mut t = after;
        while out.len() < n {
            match self.next_after(t) {
                Some(next) => {
                    out.push(next);
                    t = next;
                }
                None => break,
            }
        }
        out
    }
}

/// Whether `t` is the second occurrence of a local time that occurs twice in `tz`.
fn is_second_occurrence(t: Timestamp, tz: &TimeZone) -> bool {
    let local = tz.to_datetime(t);
    match tz.to_ambiguous_timestamp(local).offset() {
        AmbiguousOffset::Fold { before, .. } => {
            before.to_timestamp(local).is_ok_and(|first| first != t)
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PARIS: &str = "Europe/Paris";

    fn ts(s: &str) -> Timestamp {
        s.parse().unwrap()
    }

    fn fires(trigger: Trigger, from: &str, to: &str) -> Vec<String> {
        let compiled = Compiled::new(&trigger, ts(from)).unwrap();
        let tz = TimeZone::get(PARIS).unwrap();
        let end = ts(to);
        let mut out = Vec::new();
        let mut t = ts(from);
        while let Some(next) = compiled.next_after(t) {
            if next > end {
                break;
            }
            out.push(
                next.to_zoned_datetime(tz.clone())
                    .strftime("%d %H:%M %:z")
                    .to_string(),
            );
            t = next;
        }
        out
    }

    // 2026 in Europe/Paris: spring forward on March 29 at 02:00 (+01 to +02), fall back on
    // October 25 at 03:00 (+02 to +01).

    #[test]
    fn a_daily_fixed_time_fires_after_the_gap_and_once_in_the_fold() {
        let daily = || Trigger::cron_in("0 30 2 * * *", PARIS);
        assert_eq!(
            fires(daily(), "2026-03-28T00:00:00Z", "2026-03-30T12:00:00Z"),
            ["28 02:30 +01:00", "29 03:00 +02:00", "30 02:30 +02:00"]
        );
        assert_eq!(
            fires(daily(), "2026-10-24T00:00:00Z", "2026-10-26T12:00:00Z"),
            ["24 02:30 +02:00", "25 02:30 +02:00", "26 02:30 +01:00"]
        );
    }

    #[test]
    fn a_rate_fires_once_for_a_gap_and_twice_in_a_fold() {
        let rate = || Trigger::cron_in("*/15 * * * *", PARIS);
        assert_eq!(
            fires(rate(), "2026-03-29T00:30:00Z", "2026-03-29T01:20:00Z"),
            ["29 01:45 +01:00", "29 03:00 +02:00", "29 03:15 +02:00"]
        );
        let fold = fires(rate(), "2026-10-24T23:50:00Z", "2026-10-25T01:20:00Z");
        assert_eq!(
            fold,
            [
                "25 02:00 +02:00",
                "25 02:15 +02:00",
                "25 02:30 +02:00",
                "25 02:45 +02:00",
                "25 02:00 +01:00",
                "25 02:15 +01:00"
            ]
        );
    }

    #[test]
    fn hour_fields_decide_the_fold_rule_by_how_they_are_written() {
        // A range of hours is a fixed hour: 02:00 fires once.
        let fixed = fires(
            Trigger::cron_in("0 0 1-3 * * *", PARIS),
            "2026-10-24T22:00:00Z",
            "2026-10-25T03:00:00Z",
        );
        assert_eq!(
            fixed,
            ["25 01:00 +02:00", "25 02:00 +02:00", "25 03:00 +01:00"]
        );
        // `*/2` and `0-23/1` are rates: both occurrences fire.
        let rate = fires(
            Trigger::cron_in("0 0 */2 * * *", PARIS),
            "2026-10-24T22:30:00Z",
            "2026-10-25T01:30:00Z",
        );
        assert_eq!(rate, ["25 02:00 +02:00", "25 02:00 +01:00"]);
        let hourly = fires(
            Trigger::cron_in("0 0 0-23/1 * * *", PARIS),
            "2026-10-24T23:30:00Z",
            "2026-10-25T02:30:00Z",
        );
        assert_eq!(
            hourly,
            ["25 02:00 +02:00", "25 02:00 +01:00", "25 03:00 +01:00"]
        );
    }

    #[test]
    fn day_fields_follow_the_classic_rule() {
        // June 2026: the 1st is a Monday.
        let either = fires(
            Trigger::cron_in("0 0 12 1,15 * 3", PARIS),
            "2026-06-01T00:00:00Z",
            "2026-06-16T00:00:00Z",
        );
        assert_eq!(
            either,
            [
                "01 12:00 +02:00",
                "03 12:00 +02:00",
                "10 12:00 +02:00",
                "15 12:00 +02:00"
            ]
        );
        // `*/2` is unrestricted: Mondays on odd days only.
        let both = fires(
            Trigger::cron_in("0 0 12 */2 * 1", PARIS),
            "2026-06-01T00:00:00Z",
            "2026-07-01T00:00:00Z",
        );
        assert_eq!(
            both,
            ["01 12:00 +02:00", "15 12:00 +02:00", "29 12:00 +02:00"]
        );
        // Names, and 7 for Sunday.
        let sundays = fires(
            Trigger::cron_in("0 12 * jun 7", PARIS),
            "2026-06-01T00:00:00Z",
            "2026-06-15T00:00:00Z",
        );
        assert_eq!(sundays, ["07 12:00 +02:00", "14 12:00 +02:00"]);
    }

    #[test]
    fn once_resolves_gaps_and_folds() {
        let tz = TimeZone::get(PARIS).unwrap();
        let gap: DateTime = "2026-03-29T02:30:00".parse().unwrap();
        assert_eq!(resolve_local(gap, &tz).unwrap(), ts("2026-03-29T01:00:00Z"));
        let fold: DateTime = "2026-10-25T02:30:00".parse().unwrap();
        assert_eq!(
            resolve_local(fold, &tz).unwrap(),
            ts("2026-10-25T00:30:00Z")
        );
    }

    #[test]
    fn intervals_count_from_the_start() {
        let trigger = Trigger::Interval {
            period: Duration::from_secs(600),
            start: Some(ts("2026-01-01T00:00:00Z")),
        };
        let c = Compiled::new(&trigger, ts("2026-01-01T00:00:00Z")).unwrap();
        assert_eq!(
            c.next_after(ts("2025-12-31T00:00:00Z")),
            Some(ts("2026-01-01T00:00:00Z"))
        );
        assert_eq!(
            c.next_after(ts("2026-01-01T00:00:00Z")),
            Some(ts("2026-01-01T00:10:00Z"))
        );
        assert_eq!(
            c.next_after(ts("2026-01-01T00:25:00Z")),
            Some(ts("2026-01-01T00:30:00Z"))
        );
        assert!(
            Compiled::new(
                &Trigger::every(Duration::from_millis(500)),
                Timestamp::UNIX_EPOCH
            )
            .is_err()
        );
    }

    mod cron_property {
        use super::*;
        use proptest::prelude::*;

        /// One part of a list: a value, a range, a step or a stepped range.
        fn part(min: u32, max: u32) -> BoxedStrategy<String> {
            let v = move || min..=max;
            prop_oneof![
                v().prop_map(|a| a.to_string()),
                (v(), v()).prop_map(|(a, b)| format!("{}-{}", a.min(b), a.max(b))),
                (1..=max).prop_map(|n| format!("*/{n}")),
                (v(), v(), 1..=max).prop_map(|(a, b, n)| format!("{}-{}/{n}", a.min(b), a.max(b))),
            ]
            .boxed()
        }

        /// A field: mostly valid, sometimes out of range (to exercise the refusals).
        fn field(min: u32, max: u32) -> BoxedStrategy<String> {
            prop_oneof![
                3 => Just("*".to_owned()),
                8 => prop::collection::vec(part(min, max), 1..=3).prop_map(|p| p.join(",")),
                1 => Just(format!("{}", max + 1)),
            ]
            .boxed()
        }

        fn expression() -> impl Strategy<Value = String> {
            (
                prop::option::of(field(0, 59)),
                field(0, 59),
                field(0, 23),
                field(1, 31),
                field(1, 12),
                field(0, 7),
            )
                .prop_map(|(s, m, h, dom, mon, dow)| {
                    let five = format!("{m} {h} {dom} {mon} {dow}");
                    match s {
                        Some(s) => format!("{s} {five}"),
                        None => five,
                    }
                })
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(256))]

            /// ENG-019: what the validator accepts, croner accepts, with the same fires.
            #[test]
            fn croner_agrees_with_the_validator(expr in expression(), day in 0i64..365) {
                let Ok(ours) = CronExpr::parse(&expr) else {
                    return Ok(());
                };
                let start = ts("2026-01-01T00:00:00Z")
                    .checked_add(SignedDuration::from_hours(24 * day))
                    .unwrap();
                let compiled = Compiled::new(&Trigger::cron(expr.clone()), start);
                prop_assert!(compiled.is_ok(), "croner refused {expr}: {:?}", compiled.err());
                let compiled = compiled.unwrap();
                // Seconds over 6 hours, or minutes over 8 days.
                let (step, count) = if ours.has_seconds { (1, 6 * 3600) } else { (60, 8 * 1440) };
                let end = start.checked_add(SignedDuration::from_secs(step * count)).unwrap();
                let mut expected = Vec::new();
                for i in 0..count {
                    let t = start.checked_add(SignedDuration::from_secs(step * i)).unwrap();
                    let dt = TimeZone::UTC.to_datetime(t);
                    let dow = u32::from(dt.weekday().to_sunday_zero_offset().unsigned_abs());
                    let matched = ours.matches(
                        u32::from(dt.month().unsigned_abs()),
                        u32::from(dt.day().unsigned_abs()),
                        dow,
                        u32::from(dt.hour().unsigned_abs()),
                        u32::from(dt.minute().unsigned_abs()),
                        u32::from(dt.second().unsigned_abs()),
                    );
                    if matched {
                        expected.push(t);
                    }
                }
                let mut fired = Vec::new();
                let mut at = start.checked_sub(SignedDuration::from_secs(1)).unwrap();
                while let Some(next) = compiled.next_after(at) {
                    if next >= end {
                        break;
                    }
                    fired.push(next);
                    at = next;
                }
                prop_assert_eq!(fired, expected, "fires of {}", expr);
            }
        }
    }
}
