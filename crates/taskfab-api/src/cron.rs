//! The validator of the taskfab cron syntax.
//!
//! Fields: `[second] minute hour day-of-month month day-of-week`. Each field accepts `*`,
//! a value, a range `a-b`, a list `a,b`, and a step `*/n` or `a-b/n`; months and days may
//! be given by their three-letter English name; day-of-week is 0 to 6 with 0 = Sunday, and
//! 7 is also Sunday. `L`, `W`, `#` and `?` are refused.

use std::fmt;

use crate::limits;

/// Why a cron expression was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid cron expression: {0}")]
pub struct CronError(String);

/// Checks a cron expression against the taskfab syntax.
pub fn validate_cron(expression: &str) -> Result<(), CronError> {
    CronExpr::parse(expression).map(|_| ())
}

/// A set of allowed values, as a bit set over `0..64`.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct ValueSet(u64);

impl ValueSet {
    /// Whether `value` is in the set.
    pub const fn contains(self, value: u32) -> bool {
        value < 64 && self.0 & (1 << value) != 0
    }

    /// The values of the set, in increasing order.
    pub fn values(self) -> impl Iterator<Item = u32> {
        (0..64).filter(move |&v| self.contains(v))
    }

    /// The smallest value at least `from`.
    pub fn next_from(self, from: u32) -> Option<u32> {
        (from..64).find(|&v| self.contains(v))
    }
}

impl fmt::Debug for ValueSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.values()).finish()
    }
}

/// A parsed cron expression. Unstable: reserved to `taskfab-core`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CronExpr {
    /// Seconds, 0 to 59 (`{0}` for 5 fields).
    pub seconds: ValueSet,
    /// Minutes, 0 to 59.
    pub minutes: ValueSet,
    /// Hours, 0 to 23.
    pub hours: ValueSet,
    /// Days of the month, 1 to 31.
    pub days_of_month: ValueSet,
    /// Months, 1 to 12.
    pub months: ValueSet,
    /// Days of the week, 0 (Sunday) to 6.
    pub days_of_week: ValueSet,
    /// Whether the day-of-month field is restricted (does not start with `*`).
    pub dom_restricted: bool,
    /// Whether the day-of-week field is restricted (does not start with `*`).
    pub dow_restricted: bool,
    /// Whether the hour field is a rate (`*`, `*/n`, `0-23`, `0-23/n`); a fixed hour
    /// otherwise.
    pub hour_is_rate: bool,
    /// Whether the expression has a seconds field.
    pub has_seconds: bool,
}

const MONTHS: [&str; 12] = [
    "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
];
const DAYS: [&str; 7] = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"];

struct FieldSpec {
    name: &'static str,
    min: u32,
    max: u32,
    names: &'static [&'static str],
    names_from: u32,
}

const SECOND: FieldSpec = FieldSpec {
    name: "second",
    min: 0,
    max: 59,
    names: &[],
    names_from: 0,
};
const MINUTE: FieldSpec = FieldSpec {
    name: "minute",
    min: 0,
    max: 59,
    names: &[],
    names_from: 0,
};
const HOUR: FieldSpec = FieldSpec {
    name: "hour",
    min: 0,
    max: 23,
    names: &[],
    names_from: 0,
};
const DAY_OF_MONTH: FieldSpec = FieldSpec {
    name: "day-of-month",
    min: 1,
    max: 31,
    names: &[],
    names_from: 0,
};
const MONTH: FieldSpec = FieldSpec {
    name: "month",
    min: 1,
    max: 12,
    names: &MONTHS,
    names_from: 1,
};
// 7 is accepted as Sunday, then folded onto 0.
const DAY_OF_WEEK: FieldSpec = FieldSpec {
    name: "day-of-week",
    min: 0,
    max: 7,
    names: &DAYS,
    names_from: 0,
};

impl FieldSpec {
    fn error(&self, field: &str, reason: impl fmt::Display) -> CronError {
        CronError(format!("{} field {field:?}: {reason}", self.name))
    }

    fn value(&self, field: &str, text: &str) -> Result<u32, CronError> {
        let lower = text.to_ascii_lowercase();
        if let Some(i) = self.names.iter().position(|n| *n == lower) {
            return Ok(self.names_from + u32::try_from(i).unwrap_or(0));
        }
        if text.contains(['L', 'l', 'W', 'w', '#', '?']) {
            return Err(self.error(field, "`L`, `W`, `#` and `?` are not supported"));
        }
        if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
            return Err(self.error(field, format_args!("{text:?} is not a value")));
        }
        let value: u32 = text
            .parse()
            .map_err(|_| self.error(field, format_args!("{text:?} is out of range")))?;
        if value < self.min || value > self.max {
            return Err(self.error(
                field,
                format_args!("{value} is outside {} to {}", self.min, self.max),
            ));
        }
        Ok(value)
    }

    fn parse(&self, field: &str) -> Result<ValueSet, CronError> {
        let mut set = 0u64;
        let listed = field.contains(',');
        for item in field.split(',') {
            if listed && item == "*" {
                // `*` stands for the whole field: in a list it adds nothing, and the
                // evaluator refuses it.
                return Err(self.error(field, "`*` cannot be part of a list"));
            }
            let (range, step) = match item.split_once('/') {
                Some((range, step)) => {
                    if step.is_empty() || !step.bytes().all(|b| b.is_ascii_digit()) {
                        return Err(
                            self.error(field, format_args!("step {step:?} is not a number"))
                        );
                    }
                    let step: u32 = step
                        .parse()
                        .map_err(|_| self.error(field, "the step is out of range"))?;
                    if step == 0 || step > self.max {
                        return Err(self.error(field, format_args!("step {step} is out of range")));
                    }
                    (range, Some(step))
                }
                None => (item, None),
            };
            let (low, high) = if range == "*" {
                (self.min, self.max)
            } else if let Some((a, b)) = range.split_once('-') {
                let (a, b) = (self.value(field, a)?, self.value(field, b)?);
                if a > b {
                    return Err(self.error(field, format_args!("range {range:?} is reversed")));
                }
                (a, b)
            } else {
                if step.is_some() {
                    return Err(self.error(field, "a step applies to `*` or to a range `a-b` only"));
                }
                let v = self.value(field, range)?;
                (v, v)
            };
            let step = step.unwrap_or(1);
            let mut v = low;
            while v <= high {
                set |= 1 << v;
                v += step;
            }
        }
        Ok(ValueSet(set))
    }
}

impl CronExpr {
    /// Parses an expression of 5 or 6 fields.
    pub fn parse(expression: &str) -> Result<Self, CronError> {
        if expression.len() > limits::CRON_EXPRESSION_BYTES {
            return Err(CronError(format!(
                "longer than {} bytes",
                limits::CRON_EXPRESSION_BYTES
            )));
        }
        let fields: Vec<&str> = expression.split_whitespace().collect();
        let (second, rest) = match fields.len() {
            6 => (Some(fields[0]), &fields[1..]),
            5 => (None, &fields[..]),
            n => {
                return Err(CronError(format!("{n} fields; 5 or 6 are expected")));
            }
        };
        let seconds = match second {
            Some(field) => SECOND.parse(field)?,
            None => ValueSet(1),
        };
        let mut days_of_week = DAY_OF_WEEK.parse(rest[4])?;
        if days_of_week.contains(7) {
            days_of_week = ValueSet((days_of_week.0 & !(1 << 7)) | 1);
        }
        Ok(Self {
            seconds,
            minutes: MINUTE.parse(rest[0])?,
            hours: HOUR.parse(rest[1])?,
            days_of_month: DAY_OF_MONTH.parse(rest[2])?,
            months: MONTH.parse(rest[3])?,
            days_of_week,
            dom_restricted: !rest[2].starts_with('*'),
            dow_restricted: !rest[4].starts_with('*'),
            hour_is_rate: is_rate_hour(rest[1]),
            has_seconds: second.is_some(),
        })
    }

    /// Whether a day matches, by the classic rule: when both day fields are restricted,
    /// either may match; otherwise both must.
    pub fn day_matches(&self, day_of_month: u32, month: u32, day_of_week: u32) -> bool {
        if !self.months.contains(month) {
            return false;
        }
        let dom = self.days_of_month.contains(day_of_month);
        let dow = self.days_of_week.contains(day_of_week % 7);
        if self.dom_restricted && self.dow_restricted {
            dom || dow
        } else {
            dom && dow
        }
    }

    /// Whether a local time matches (`day_of_week` 0 = Sunday).
    #[allow(clippy::too_many_arguments, reason = "the six parts of a local time")]
    pub fn matches(
        &self,
        month: u32,
        day_of_month: u32,
        day_of_week: u32,
        hour: u32,
        minute: u32,
        second: u32,
    ) -> bool {
        self.seconds.contains(second)
            && self.minutes.contains(minute)
            && self.hours.contains(hour)
            && self.day_matches(day_of_month, month, day_of_week)
    }
}

/// A rate: the hour field is written `*`, `*/n`, `0-23` or `0-23/n`.
fn is_rate_hour(field: &str) -> bool {
    let range = match field.split_once('/') {
        Some((range, _)) => range,
        None => field,
    };
    range == "*" || range == "0-23"
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(e: &str) -> CronExpr {
        CronExpr::parse(e).unwrap()
    }

    #[test]
    fn five_and_six_fields() {
        let five = parse("30 2 * * *");
        assert!(!five.has_seconds);
        assert_eq!(five.seconds.values().collect::<Vec<_>>(), [0]);
        let six = parse("*/20 30 2 * * *");
        assert_eq!(six.seconds.values().collect::<Vec<_>>(), [0, 20, 40]);
        assert!(CronExpr::parse("* * * *").is_err());
        assert!(CronExpr::parse("* * * * * * *").is_err());
    }

    #[test]
    fn names_and_sunday_as_seven() {
        let e = parse("0 0 * JAN-mar sun,7");
        assert_eq!(e.months.values().collect::<Vec<_>>(), [1, 2, 3]);
        assert_eq!(e.days_of_week.values().collect::<Vec<_>>(), [0]);
        let e = parse("0 0 * jul,aug wed");
        assert_eq!(e.months.values().collect::<Vec<_>>(), [7, 8]);
        assert_eq!(e.days_of_week.values().collect::<Vec<_>>(), [3]);
        let e = parse("0 0 * * 5-7");
        assert_eq!(e.days_of_week.values().collect::<Vec<_>>(), [0, 5, 6]);
    }

    #[test]
    fn unsupported_and_malformed_expressions_are_refused() {
        for bad in [
            "0 0 L * *",
            "0 0 15W * *",
            "0 0 * * 5#3",
            "0 0 ? * 1",
            "0 0 * * 5L",
            "60 * * * *",
            "* 24 * * *",
            "* * 0 * *",
            "* * * 13 *",
            "* * * * 8",
            "5-1 * * * *",
            "*/0 * * * *",
            "5/10 * * * *",
            "a * * * *",
            "1,,2 * * * *",
            "*,5 * * * *",
            "* * * * 1,*",
            "- * * * *",
            "",
        ] {
            assert!(CronExpr::parse(bad).is_err(), "{bad:?} was accepted");
        }
        assert!(CronExpr::parse(&"1,".repeat(200)).is_err());
    }

    #[test]
    fn day_fields_follow_the_classic_rule() {
        // Both restricted: either matches.
        let e = parse("0 0 1,15 * 1");
        assert!(e.day_matches(1, 6, 3));
        assert!(e.day_matches(8, 6, 1));
        assert!(!e.day_matches(8, 6, 3));
        // `*/2` is unrestricted: both must match.
        let e = parse("0 0 */2 * 1");
        assert!(!e.dom_restricted);
        assert!(e.day_matches(3, 6, 1));
        assert!(!e.day_matches(4, 6, 1));
        assert!(!e.day_matches(3, 6, 2));
    }

    #[test]
    fn hour_rates_are_decided_by_how_the_field_is_written() {
        for rate in ["*", "*/2", "0-23", "0-23/1", "0-23/6"] {
            assert!(parse(&format!("0 {rate} * * *")).hour_is_rate, "{rate}");
        }
        for fixed in ["2", "1,2", "1-3", "0-6/2", "0-22"] {
            assert!(!parse(&format!("0 {fixed} * * *")).hour_is_rate, "{fixed}");
        }
    }
}
