//! The role map (TRANSPORT §6.2): the only source of roles, by prefixed identity.
//!
//! `roles.toml` lists one table per entry:
//!
//! ```toml
//! [[roles]]
//! identity = "token:ci"          # exact, or a pattern: `cert:CN=ops-*`
//! roles = ["operator"]
//! tasks = ["reports.*"]          # optional: limits the operator rights to these tasks
//! ```
//!
//! A pattern is a literal with an optional single `*` at its end, which matches any rest,
//! the empty rest included, byte for byte. An identity pattern starts with a method prefix
//! (`cert:`, `token:`, `uid:`); a task pattern may be `*` alone. An identity that matches
//! several entries has the union of their rights.

use std::fmt;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::error::ServerError;

/// A role. Each role holds the rights of the ones before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Role {
    /// Reads: info, catalogue, runs, logs, schedules, snapshots, events.
    Observer,
    /// Observer, plus submitting and cancelling runs, pausing, resuming and firing
    /// schedules.
    Operator,
    /// Operator, plus creating, changing and deleting schedules, and shutting down.
    Admin,
}

impl Role {
    /// Its name in `roles.toml` and in `Info.caller`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Observer => "observer",
            Self::Operator => "operator",
            Self::Admin => "admin",
        }
    }

    fn parse(name: &str) -> Option<Self> {
        match name {
            "observer" => Some(Self::Observer),
            "operator" => Some(Self::Operator),
            "admin" => Some(Self::Admin),
            _ => None,
        }
    }
}

impl fmt::Display for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A literal with an optional trailing `*`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pattern {
    literal: String,
    prefix: bool,
}

impl Pattern {
    /// Reads a pattern; a `*` anywhere but at the end, or a `?`, is refused.
    pub fn parse(text: &str) -> Result<Self, String> {
        let (literal, prefix) = match text.strip_suffix('*') {
            Some(rest) => (rest, true),
            None => (text, false),
        };
        if literal.contains(['*', '?']) {
            return Err(format!(
                "{text:?}: a pattern is a literal with an optional `*` at its end"
            ));
        }
        if literal.is_empty() && !prefix {
            return Err("an empty pattern".to_owned());
        }
        Ok(Self {
            literal: literal.to_owned(),
            prefix,
        })
    }

    /// Whether `text` matches.
    pub fn matches(&self, text: &str) -> bool {
        if self.prefix {
            text.as_bytes().starts_with(self.literal.as_bytes())
        } else {
            text == self.literal
        }
    }
}

/// The rights of one entry of the map.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Entry {
    identity: Pattern,
    roles: Vec<Role>,
    tasks: Option<Vec<Pattern>>,
}

/// The rights of one identity: the union of the entries it matches.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Rights {
    grants: Vec<(Role, Option<Vec<Pattern>>)>,
}

impl Rights {
    /// Its roles, highest last, without repetition.
    pub fn roles(&self) -> Vec<Role> {
        let mut roles: Vec<Role> = self.grants.iter().map(|(r, _)| *r).collect();
        roles.sort();
        roles.dedup();
        roles
    }

    /// Whether the identity has no role at all: it is refused every call.
    pub fn is_empty(&self) -> bool {
        self.grants.is_empty()
    }

    /// Whether it holds `role`, or a role above it; a task restriction is checked apart,
    /// by [`Rights::may_operate`].
    pub fn has(&self, role: Role) -> bool {
        self.grants.iter().any(|(r, _)| *r >= role)
    }

    /// Whether it holds the operator rights for every task: an operator or admin grant
    /// without a task restriction.
    pub fn operates_any_task(&self) -> bool {
        self.grants
            .iter()
            .any(|(role, tasks)| *role >= Role::Operator && tasks.is_none())
    }

    /// Whether it holds the operator rights for a task named `task` with `tags`: an
    /// operator or admin grant without a task restriction, or one whose patterns match the
    /// name or a tag.
    pub fn may_operate(&self, task: &str, tags: &[String]) -> bool {
        self.grants.iter().any(|(role, tasks)| {
            *role >= Role::Operator
                && tasks.as_ref().is_none_or(|patterns| {
                    patterns
                        .iter()
                        .any(|p| p.matches(task) || tags.iter().any(|t| p.matches(t)))
                })
        })
    }
}

/// The role map.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RoleMap {
    entries: Vec<Entry>,
    path: Option<PathBuf>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RoleFile {
    #[serde(default)]
    roles: Vec<RoleLine>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RoleLine {
    identity: String,
    roles: Vec<String>,
    #[serde(default)]
    tasks: Option<Vec<String>>,
}

/// The method prefixes an identity pattern must start with.
const METHODS: [&str; 3] = ["cert:", "token:", "uid:"];

impl RoleMap {
    /// Reads `roles.toml`. On Unix, a file readable by group or others is refused.
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self, ServerError> {
        let path = path.as_ref();
        let text = crate::files::read_private(path)?;
        let mut map = Self::from_toml(&text).map_err(|reason| ServerError::Config {
            item: path.display().to_string(),
            reason,
        })?;
        map.path = Some(path.to_owned());
        Ok(map)
    }

    /// Reads the text of a role file.
    pub fn from_toml(text: &str) -> Result<Self, String> {
        let file: RoleFile = toml::from_str(text).map_err(|e| e.message().to_owned())?;
        let mut entries = Vec::with_capacity(file.roles.len());
        for line in file.roles {
            let identity = Pattern::parse(&line.identity)?;
            if !METHODS.iter().any(|m| identity.literal.starts_with(m)) {
                return Err(format!(
                    "{:?}: an identity starts with `cert:`, `token:` or `uid:`",
                    line.identity
                ));
            }
            if line.roles.is_empty() {
                return Err(format!("{:?}: no role", line.identity));
            }
            let roles = line
                .roles
                .iter()
                .map(|r| {
                    Role::parse(r).ok_or_else(|| format!("{:?}: unknown role {r:?}", line.identity))
                })
                .collect::<Result<_, _>>()?;
            let tasks = line
                .tasks
                .map(|tasks| {
                    tasks
                        .iter()
                        .map(|t| Pattern::parse(t))
                        .collect::<Result<_, _>>()
                })
                .transpose()?;
            entries.push(Entry {
                identity,
                roles,
                tasks,
            });
        }
        Ok(Self {
            entries,
            path: None,
        })
    }

    /// The file this map was read from, if any.
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Gives `role` to `identity` (exact or pattern), for an application that builds its map
    /// in code.
    pub fn grant(mut self, identity: &str, role: Role) -> Result<Self, ServerError> {
        let line = format!(
            "[[roles]]\nidentity = {}\nroles = [\"{role}\"]\n",
            toml::Value::String(identity.to_owned())
        );
        let added = Self::from_toml(&line).map_err(|reason| ServerError::Config {
            item: format!("role map entry {identity:?}"),
            reason,
        })?;
        self.entries.extend(added.entries);
        Ok(self)
    }

    /// The rights of `identity`: the union of the entries it matches.
    pub fn rights(&self, identity: &str) -> Rights {
        let mut grants = Vec::new();
        for entry in self.entries.iter().filter(|e| e.identity.matches(identity)) {
            for role in &entry.roles {
                grants.push((*role, entry.tasks.clone()));
            }
        }
        Rights { grants }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_trailing_star_matches_any_rest_including_none() {
        let p = Pattern::parse("cert:CN=ops-*").unwrap();
        assert!(p.matches("cert:CN=ops-"));
        assert!(p.matches("cert:CN=ops-1"));
        assert!(!p.matches("cert:CN=Ops-1"));
        let exact = Pattern::parse("token:ci").unwrap();
        assert!(exact.matches("token:ci"));
        assert!(!exact.matches("token:ci2"));
        assert!(Pattern::parse("*").unwrap().matches(""));
    }

    #[test]
    fn other_forms_are_refused() {
        for bad in ["cert:CN=*-ops", "token:c?", "token:**"] {
            assert!(Pattern::parse(bad).is_err(), "{bad}");
        }
        for identity in ["*", "CN=ops-*", "ops"] {
            let text = format!("[[roles]]\nidentity = \"{identity}\"\nroles = [\"observer\"]\n");
            assert!(RoleMap::from_toml(&text).is_err(), "{identity}");
        }
        assert!(
            RoleMap::from_toml("[[roles]]\nidentity = \"uid:1\"\nroles = [\"root\"]\n").is_err()
        );
        assert!(RoleMap::from_toml("[[roles]]\nidentity = \"uid:1\"\nroles = []\n").is_err());
    }

    #[test]
    fn an_identity_matching_two_entries_gets_both() {
        let map = RoleMap::from_toml(
            "[[roles]]\nidentity = \"token:deploy-*\"\nroles = [\"observer\"]\n\
             [[roles]]\nidentity = \"token:deploy-prod\"\nroles = [\"operator\"]\ntasks = [\"deploy.*\"]\n",
        )
        .unwrap();
        let rights = map.rights("token:deploy-prod");
        assert_eq!(rights.roles(), [Role::Observer, Role::Operator]);
        assert!(rights.may_operate("deploy.web", &[]));
        assert!(!rights.may_operate("reports.daily", &[]));
        assert!(!rights.has(Role::Admin));
        let other = map.rights("token:deploy-test");
        assert!(other.has(Role::Observer) && !other.may_operate("deploy.web", &[]));
        assert!(map.rights("token:nobody").is_empty());
    }

    #[test]
    fn task_patterns_match_names_or_tags() {
        let map = RoleMap::from_toml(
            "[[roles]]\nidentity = \"uid:1000\"\nroles = [\"operator\"]\ntasks = [\"nightly\"]\n",
        )
        .unwrap();
        let rights = map.rights("uid:1000");
        assert!(rights.may_operate("backup", &["nightly".to_owned()]));
        assert!(!rights.may_operate("backup", &[]));
    }

    #[test]
    fn a_token_named_like_a_certificate_gets_none_of_its_roles() {
        let map = RoleMap::new_for_test("cert:CN=admin", Role::Admin);
        assert!(map.rights("token:CN=admin").is_empty());
        assert!(map.rights("cert:CN=admin").has(Role::Admin));
    }

    impl RoleMap {
        fn new_for_test(identity: &str, role: Role) -> Self {
            Self::default().grant(identity, role).unwrap()
        }
    }
}
