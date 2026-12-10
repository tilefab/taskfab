//! Identifiers: runs, schedules, tasks, engine instances and cursors.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};
use uuid::Uuid;

/// The namespace of the UUID version 5 ids of code schedules, derived from their names.
/// It never changes: a code schedule keeps its id from one version of taskfab to the next.
const CODE_SCHEDULE_NAMESPACE: Uuid = Uuid::from_bytes([
    0x5f, 0x0c, 0x1d, 0x6b, 0x8a, 0x3e, 0x4c, 0x52, 0x9d, 0x27, 0x41, 0xe0, 0x7b, 0x93, 0xc4, 0x18,
]);

/// The error of parsing an identifier or a name.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid {kind} {value:?}: {reason}")]
pub struct IdError {
    kind: &'static str,
    value: String,
    reason: &'static str,
}

impl IdError {
    fn new(kind: &'static str, value: &str, reason: &'static str) -> Self {
        Self {
            kind,
            value: crate::text::truncate_utf8(value, 80).to_owned(),
            reason,
        }
    }
}

macro_rules! uuid_id {
    ($(#[$doc:meta])* $name:ident, $kind:literal) => {
        $(#[$doc])*
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(Uuid);

        impl $name {
            /// Builds the id from its 16 bytes.
            pub const fn from_bytes(bytes: [u8; 16]) -> Self {
                Self(Uuid::from_bytes(bytes))
            }

            /// The 16 bytes of the id.
            pub const fn as_bytes(&self) -> &[u8; 16] {
                self.0.as_bytes()
            }

            /// The 32 lowercase hexadecimal digits of the id, without hyphens.
            pub fn hex(&self) -> String {
                self.0.simple().to_string()
            }

            /// The short form shown by clients: the last 8 hexadecimal digits.
            pub fn short(&self) -> String {
                let hex = self.hex();
                hex[24..].to_owned()
            }

            /// Whether `suffix` designates this id.
            pub fn matches(&self, suffix: &IdSuffix) -> bool {
                self.hex().ends_with(suffix.as_str())
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(&self.0.hyphenated(), f)
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, concat!(stringify!($name), "({})"), self.0.hyphenated())
            }
        }

        impl FromStr for $name {
            type Err = IdError;

            fn from_str(s: &str) -> Result<Self, IdError> {
                Uuid::try_parse(s)
                    .map(Self)
                    .map_err(|_| IdError::new($kind, s, "not a UUID"))
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                s.collect_str(&self.0.hyphenated())
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                let text = String::deserialize(d)?;
                text.parse().map_err(D::Error::custom)
            }
        }
    };
}

uuid_id!(
    /// The id of a run: a UUID version 7, sortable by creation time.
    RunId,
    "run id"
);

uuid_id!(
    /// The id of a schedule: a UUID version 7 for a runtime schedule, a UUID version 5
    /// derived from its name for a code schedule.
    ScheduleId,
    "schedule id"
);

uuid_id!(
    /// The id of one start of an engine.
    EngineInstance,
    "engine instance"
);

impl RunId {
    /// A new id, ordered after every id generated before it by this process.
    pub fn generate() -> Self {
        Self(Uuid::now_v7())
    }
}

impl ScheduleId {
    /// A new id for a runtime schedule.
    pub fn generate() -> Self {
        Self(Uuid::now_v7())
    }

    /// The id of the code schedule named `name`: the same at every start.
    pub fn for_code_schedule(name: &ScheduleName) -> Self {
        Self(Uuid::new_v5(
            &CODE_SCHEDULE_NAMESPACE,
            name.as_str().as_bytes(),
        ))
    }
}

impl EngineInstance {
    /// A new instance id, created at each start of an engine.
    pub fn generate() -> Self {
        Self(Uuid::now_v7())
    }
}

/// A suffix of an id, at least 8 hexadecimal digits; hyphens are ignored.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct IdSuffix(String);

impl IdSuffix {
    /// The fewest hexadecimal digits a suffix has.
    pub const MIN_DIGITS: usize = 8;

    /// The lowercase hexadecimal digits of the suffix.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for IdSuffix {
    type Err = IdError;

    fn from_str(s: &str) -> Result<Self, IdError> {
        let mut digits = String::with_capacity(s.len());
        for c in s.chars() {
            match c {
                '-' => {}
                c if c.is_ascii_hexdigit() => digits.push(c.to_ascii_lowercase()),
                _ => return Err(IdError::new("id suffix", s, "not hexadecimal")),
            }
        }
        if digits.len() < Self::MIN_DIGITS {
            return Err(IdError::new(
                "id suffix",
                s,
                "fewer than 8 hexadecimal digits",
            ));
        }
        if digits.len() > 32 {
            return Err(IdError::new(
                "id suffix",
                s,
                "more than 32 hexadecimal digits",
            ));
        }
        Ok(Self(digits))
    }
}

/// Checks the syntax shared by task and schedule names: `[a-z][a-z0-9_.-]{0,63}`.
fn check_name(kind: &'static str, s: &str) -> Result<(), IdError> {
    let mut bytes = s.bytes();
    match bytes.next() {
        Some(b'a'..=b'z') => {}
        Some(_) => return Err(IdError::new(kind, s, "must start with a lowercase letter")),
        None => return Err(IdError::new(kind, s, "empty")),
    }
    if s.len() > 64 {
        return Err(IdError::new(kind, s, "longer than 64 bytes"));
    }
    if !bytes.all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-')) {
        return Err(IdError::new(
            kind,
            s,
            "only lowercase letters, digits, `_`, `.` and `-` are allowed",
        ));
    }
    Ok(())
}

macro_rules! name_type {
    ($(#[$doc:meta])* $name:ident, $kind:literal) => {
        $(#[$doc])*
        #[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(String);

        impl $name {
            /// The name.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl TryFrom<&str> for $name {
            type Error = IdError;

            fn try_from(s: &str) -> Result<Self, IdError> {
                check_name($kind, s)?;
                Ok(Self(s.to_owned()))
            }
        }

        impl TryFrom<String> for $name {
            type Error = IdError;

            fn try_from(s: String) -> Result<Self, IdError> {
                check_name($kind, &s)?;
                Ok(Self(s))
            }
        }

        impl FromStr for $name {
            type Err = IdError;

            fn from_str(s: &str) -> Result<Self, IdError> {
                Self::try_from(s)
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, concat!(stringify!($name), "({:?})"), self.0)
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                s.serialize_str(&self.0)
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                let text = String::deserialize(d)?;
                Self::try_from(text).map_err(D::Error::custom)
            }
        }
    };
}

name_type!(
    /// The name of a task, unique in the catalogue: `[a-z][a-z0-9_.-]{0,63}`.
    TaskName,
    "task name"
);

name_type!(
    /// The name of a schedule, unique among all schedules; same syntax as [`TaskName`].
    ScheduleName,
    "schedule name"
);

/// How a schedule is designated: its id or its name.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleRef {
    /// The schedule's full id.
    Id(ScheduleId),
    /// The schedule's name.
    Name(ScheduleName),
}

impl From<ScheduleId> for ScheduleRef {
    fn from(id: ScheduleId) -> Self {
        Self::Id(id)
    }
}

impl From<ScheduleName> for ScheduleRef {
    fn from(name: ScheduleName) -> Self {
        Self::Name(name)
    }
}

impl fmt::Display for ScheduleRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Id(id) => fmt::Display::fmt(id, f),
            Self::Name(name) => fmt::Display::fmt(name, f),
        }
    }
}

/// A position in the event stream of one engine instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Cursor {
    /// The engine instance the sequence number belongs to.
    pub instance: EngineInstance,
    /// The sequence number of the last event seen.
    #[serde(with = "crate::serde_util::u64_string")]
    pub seq: u64,
}

impl Cursor {
    /// The cursor at `seq` in `instance`.
    pub const fn new(instance: EngineInstance, seq: u64) -> Self {
        Self { instance, seq }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_follow_the_syntax() {
        for ok in ["a", "backup", "reports.daily", "a-b_c.d9", &"a".repeat(64)] {
            assert!(TaskName::try_from(ok).is_ok(), "{ok:?} was refused");
        }
        for bad in ["", "Backup", "9a", "a b", "a/b", "é", &"a".repeat(65), ".a"] {
            assert!(TaskName::try_from(bad).is_err(), "{bad:?} was accepted");
        }
    }

    #[test]
    fn ids_round_trip_through_text_and_serde() {
        let id = RunId::generate();
        assert_eq!(id.to_string().parse::<RunId>(), Ok(id));
        let json = serde_json::to_string(&id).unwrap();
        assert_eq!(serde_json::from_str::<RunId>(&json).unwrap(), id);
        assert_eq!(RunId::from_bytes(*id.as_bytes()), id);
        assert_eq!(id.short().len(), 8);
    }

    #[test]
    fn generated_run_ids_are_increasing() {
        let ids: Vec<RunId> = (0..1000).map(|_| RunId::generate()).collect();
        assert!(ids.windows(2).all(|w| w[0] < w[1]));
    }

    #[test]
    fn code_schedule_ids_are_stable() {
        let name = ScheduleName::try_from("nightly").unwrap();
        assert_eq!(
            ScheduleId::for_code_schedule(&name),
            ScheduleId::for_code_schedule(&name)
        );
        let other = ScheduleName::try_from("weekly").unwrap();
        assert_ne!(
            ScheduleId::for_code_schedule(&name),
            ScheduleId::for_code_schedule(&other)
        );
    }

    #[test]
    fn suffixes_ignore_hyphens_and_case() {
        let id: RunId = "0190a1b2-c3d4-7e5f-9c1e-0b7f3a2d4e5f".parse().unwrap();
        for suffix in [
            "3a2d4e5f",
            "9c1e-0b7f3a2d4e5f",
            "9C1E0B7F3A2D4E5F",
            "f-3a2d4e5f",
        ] {
            let suffix: IdSuffix = suffix.parse().unwrap();
            assert!(id.matches(&suffix), "{suffix:?} does not match");
        }
        assert!(!id.matches(&"00000000".parse().unwrap()));
        assert!("3a2d4e5".parse::<IdSuffix>().is_err());
        assert!("3a2d4e5g".parse::<IdSuffix>().is_err());
    }

    #[test]
    fn cursor_seq_is_a_decimal_string() {
        let cursor = Cursor::new(EngineInstance::generate(), u64::MAX);
        let json = serde_json::to_value(cursor).unwrap();
        assert_eq!(json["seq"], "18446744073709551615");
        assert_eq!(serde_json::from_value::<Cursor>(json).unwrap(), cursor);
    }
}
