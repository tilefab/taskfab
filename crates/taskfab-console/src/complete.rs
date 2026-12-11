//! Completion and hints. They read only local data, the mirror's catalogue and state, and
//! never call the engine: a completer runs on the terminal's thread and must not block.

use std::sync::Arc;

use taskfab_mirror::MirrorState;
use tilefab::{Candidate, Completer, Completions, Hinter, History, HistoryHinter};

use crate::args;
use crate::command::COMMANDS;
use crate::display::short;
use crate::params;

/// Where the completer reads the state: the mirror, in the console.
pub(crate) type StateSource = Arc<dyn Fn() -> Arc<MirrorState> + Send + Sync>;

/// The console's completer.
pub(crate) struct Complete {
    state: StateSource,
}

impl Complete {
    pub(crate) fn new(state: StateSource) -> Self {
        Self { state }
    }
}

fn matching(prefix: &str, items: impl IntoIterator<Item = String>, space: bool) -> Vec<Candidate> {
    let mut items: Vec<String> = items
        .into_iter()
        .filter(|item| item.starts_with(prefix))
        .collect();
    items.sort();
    items.dedup();
    items
        .into_iter()
        .map(|item| {
            let candidate = Candidate::new(item);
            if space {
                candidate.append_space()
            } else {
                candidate
            }
        })
        .collect()
}

const RUN_COMMANDS: &[&str] = &["cancel", "show", "logs"];
const SCHEDULE_COMMANDS: &[&str] = &["pause", "resume", "trigger"];
const SCHEDULE_SUBCOMMANDS: &[&str] = &["show", "create", "update", "delete"];

impl Complete {
    fn tasks(state: &MirrorState) -> Vec<String> {
        state
            .catalogue
            .as_ref()
            .map(|c| c.tasks.iter().map(|t| t.name.to_string()).collect())
            .unwrap_or_default()
    }

    fn runs(state: &MirrorState) -> Vec<String> {
        state.runs().map(|r| short(r.id)).collect()
    }

    fn schedules(state: &MirrorState) -> Vec<String> {
        state
            .schedules
            .values()
            .map(|s| {
                s.name
                    .as_ref()
                    .map_or_else(|| short(s.id), ToString::to_string)
            })
            .collect()
    }

    fn option_values(state: &MirrorState, option: &str) -> Option<Vec<String>> {
        fn names<T>(list: &[(&str, T)]) -> Vec<String> {
            list.iter().map(|(n, _)| (*n).to_owned()).collect()
        }
        Some(match option {
            "--priority" => names(args::PRIORITIES),
            "--level" => names(args::LEVELS),
            "--state" => names(args::STATES),
            "--overlap" => names(args::OVERLAPS),
            "--misfire" => args::MISFIRES.iter().map(|s| (*s).to_owned()).collect(),
            "--logs" => vec!["on".to_owned(), "off".to_owned()],
            "--task" => Self::tasks(state),
            _ => return None,
        })
    }

    fn candidates(&self, typed: &str) -> (usize, Vec<Candidate>) {
        let start = typed.rfind(char::is_whitespace).map_or(0, |i| i + 1);
        let word = &typed[start..];
        let before: Vec<&str> = typed[..start].split_whitespace().collect();
        let Some(command) = before.first().copied() else {
            let names = COMMANDS.iter().map(|c| c.name.to_owned());
            return (start, matching(word, names, true));
        };
        let state = (self.state)();
        let state = &*state;
        // The value of an option.
        if let Some(values) = before
            .last()
            .and_then(|last| Self::option_values(state, last))
        {
            return (start, matching(word, values, true));
        }
        // An option name.
        if word.starts_with('-') {
            let options = COMMANDS
                .iter()
                .find(|c| c.name == command)
                .map(|c| {
                    c.options
                        .iter()
                        .map(|o| (*o).to_owned())
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            return (start, matching(word, options, true));
        }
        let positional: Vec<&str> = before
            .iter()
            .skip(1)
            .copied()
            .filter(|w| !w.starts_with('-'))
            .collect();
        let task_of = |name: &str| {
            state
                .catalogue
                .as_ref()
                .and_then(|c| c.task(name))
                .and_then(|t| t.params_schema.clone())
        };
        match (command, positional.as_slice()) {
            ("run" | "task", []) | ("schedule", ["create"]) => {
                (start, matching(word, Self::tasks(state), true))
            }
            ("run", [task, ..]) | ("schedule", ["create", task, ..]) => {
                let schema = task_of(task);
                if let Some((key, value)) = word.split_once('=') {
                    let start = start + key.len() + 1;
                    let values = params::values(schema.as_ref(), key);
                    return (start, matching(value, values, true));
                }
                let keys = params::names(schema.as_ref())
                    .into_iter()
                    .map(|k| format!("{k}="));
                (start, matching(word, keys, false))
            }
            (c, []) if RUN_COMMANDS.contains(&c) => {
                (start, matching(word, Self::runs(state), true))
            }
            (c, []) if SCHEDULE_COMMANDS.contains(&c) => {
                (start, matching(word, Self::schedules(state), true))
            }
            ("schedule", []) => (
                start,
                matching(
                    word,
                    SCHEDULE_SUBCOMMANDS.iter().map(|s| (*s).to_owned()),
                    true,
                ),
            ),
            ("schedule", ["show" | "update" | "delete"]) => {
                (start, matching(word, Self::schedules(state), true))
            }
            ("help", []) => (
                start,
                matching(word, COMMANDS.iter().map(|c| c.name.to_owned()), false),
            ),
            ("tasks", []) => {
                let tags = state
                    .catalogue
                    .as_ref()
                    .map(|c| {
                        c.tasks
                            .iter()
                            .flat_map(|t| t.tags.clone())
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();
                (start, matching(word, tags, false))
            }
            _ => (start, Vec::new()),
        }
    }
}

impl Completer for Complete {
    fn complete(&self, line: &str, cursor: usize) -> Completions {
        let typed = line.get(..cursor).unwrap_or(line);
        let (start, candidates) = self.candidates(typed);
        Completions { start, candidates }
    }
}

/// The history hint, plus the parameter list of a task after `run <task> `.
pub(crate) struct Hint {
    state: StateSource,
}

impl Hint {
    pub(crate) fn new(state: StateSource) -> Self {
        Self { state }
    }
}

impl Hinter for Hint {
    fn hint(&self, line: &str, history: &History) -> Option<String> {
        if let Some(rest) = line.strip_prefix("run ")
            && let Some(task) = rest.strip_suffix(' ')
        {
            let task = task.trim();
            if !task.is_empty() && !task.contains(' ') {
                let state = (self.state)();
                let schema = state
                    .catalogue
                    .as_ref()
                    .and_then(|c| c.task(task))
                    .and_then(|t| t.params_schema.as_ref())?;
                let hint = params::hint(Some(schema));
                return (!hint.is_empty()).then_some(hint);
            }
        }
        HistoryHinter.hint(line, history)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "tests")]

    use serde_json::json;
    use taskfab_api::{Catalogue, ExecutionPolicy, TaskEntry, TaskName};

    use super::*;

    fn state() -> StateSource {
        let mut state = MirrorState::default();
        state.catalogue = Some(Catalogue::new(
            "v1",
            vec![
                TaskEntry::new(
                    TaskName::try_from("backup").unwrap(),
                    "Backs a database up",
                    Some(json!({
                        "type": "object",
                        "required": ["db"],
                        "properties": {
                            "db": {"type": "string"},
                            "full": {"type": "boolean"},
                            "mode": {"enum": ["fast", "safe"]}
                        }
                    })),
                    ExecutionPolicy::default(),
                    vec!["nightly".to_owned()],
                ),
                TaskEntry::new(
                    TaskName::try_from("build").unwrap(),
                    "",
                    None,
                    ExecutionPolicy::default(),
                    Vec::new(),
                ),
            ],
        ));
        let state = Arc::new(state);
        Arc::new(move || state.clone())
    }

    fn complete(line: &str) -> (usize, Vec<String>) {
        let c = Complete::new(state()).complete(line, line.len());
        (
            c.start,
            c.candidates.iter().map(|c| c.replacement.clone()).collect(),
        )
    }

    #[test]
    fn commands_tasks_and_parameters() {
        assert_eq!(
            complete("sh"),
            (0, vec!["show".to_owned(), "shutdown".to_owned()])
        );
        assert_eq!(complete("run b").1, vec!["backup", "build"]);
        assert_eq!(complete("run backup ").1, vec!["db=", "full=", "mode="]);
        assert_eq!(complete("run backup f").1, vec!["full="]);
        assert_eq!(complete("run backup mode=").1, vec!["fast", "safe"]);
        assert_eq!(complete("run backup mode=").0, "run backup mode=".len());
        assert_eq!(complete("run backup full=t").1, vec!["true"]);
        assert_eq!(complete("run backup --w").1, vec!["--wait"]);
        assert_eq!(
            complete("run backup --priority ").1,
            vec!["high", "low", "normal"]
        );
        assert_eq!(complete("runs --state t").1, vec!["timed-out"]);
        assert_eq!(complete("schedule c").1, vec!["create"]);
        assert_eq!(complete("schedule create b").1, vec!["backup", "build"]);
        assert_eq!(complete("tasks n").1, vec!["nightly"]);
    }

    #[test]
    fn the_parameter_hint() {
        let hint = Hint::new(state());
        let history = History::new(10);
        assert_eq!(
            hint.hint("run backup ", &history).as_deref(),
            Some("db=<string> [full=<bool>] [mode=<value>]")
        );
        assert_eq!(hint.hint("run build ", &history), None);
    }
}
