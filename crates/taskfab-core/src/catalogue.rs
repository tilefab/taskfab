//! The registered tasks: checked at build time, with their compiled schemas and secrets.

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::Value;
use taskfab_api::secrets::{MASK, SecretPaths};
use taskfab_api::{Catalogue, TaskEntry, TaskName, Violation, limits};

use crate::engine::BuildError;
use crate::task::{TaskKind, TaskSpec};

/// A 64-bit FNV-1a hash: stable across versions and platforms, so that it can be stored.
pub(crate) fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

/// The hash of parameters: of their JSON text, whose keys are sorted.
pub(crate) fn params_hash(params: &Value) -> u64 {
    fnv1a(params.to_string().as_bytes())
}

/// One registered task.
pub(crate) struct Task {
    pub(crate) name: TaskName,
    pub(crate) entry: TaskEntry,
    pub(crate) kind: TaskKind,
    pub(crate) validator: Option<jsonschema::Validator>,
    pub(crate) secrets: SecretPaths,
}

impl std::fmt::Debug for Task {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Task")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl Task {
    /// Checks parameters: a JSON object within its size, valid against the schema, without
    /// the mask as a secret value. The messages never hold a rejected value.
    pub(crate) fn check_params(&self, params: &Value, max_bytes: usize) -> Vec<Violation> {
        if !params.is_object() {
            return vec![Violation::new("", "the parameters must be a JSON object")];
        }
        let size = params.to_string().len();
        if size > max_bytes {
            return vec![Violation::new(
                "",
                format!("the parameters take {size} bytes, more than the limit of {max_bytes}"),
            )];
        }
        let mut out = Vec::new();
        match &self.validator {
            Some(validator) => {
                for error in validator.iter_errors(params) {
                    out.push(Violation::new(
                        error.instance_path().to_string(),
                        error.masked().to_string(),
                    ));
                }
            }
            None => {
                if params.as_object().is_some_and(|m| !m.is_empty()) {
                    out.push(Violation::new("", "this task takes no parameters"));
                }
            }
        }
        for path in self.secrets.mask_values(params) {
            out.push(Violation::new(
                path,
                format!("{MASK:?} is not a valid secret value: give the secret itself"),
            ));
        }
        if let TaskKind::Process(spec) = &self.kind {
            out.extend(spec.check_params(params, self.entry.params_schema.as_ref()));
        }
        out
    }

    /// The concurrency key of a run with these parameters.
    pub(crate) fn concurrency_key(&self, params: &Value) -> Option<String> {
        let template = self.entry.policy.concurrency_key.as_ref()?;
        let mut out = String::new();
        let mut rest = template.as_str();
        while let Some(start) = rest.find('{') {
            out.push_str(&rest[..start]);
            let after = &rest[start + 1..];
            let Some(end) = after.find('}') else {
                out.push_str(&rest[start..]);
                rest = "";
                break;
            };
            let name = &after[..end];
            match params.get(name) {
                Some(Value::String(s)) => out.push_str(s),
                Some(Value::Null) | None => {}
                Some(v) => out.push_str(&v.to_string()),
            }
            rest = &after[end + 1..];
        }
        out.push_str(rest);
        Some(out)
    }
}

/// The names a concurrency key template uses.
fn template_names(template: &str) -> Vec<&str> {
    let mut names = Vec::new();
    let mut rest = template;
    while let Some(start) = rest.find('{') {
        let after = &rest[start + 1..];
        let Some(end) = after.find('}') else { break };
        names.push(&after[..end]);
        rest = &after[end + 1..];
    }
    names
}

/// The tasks of an engine.
#[derive(Debug)]
pub(crate) struct Tasks {
    pub(crate) by_name: HashMap<TaskName, Arc<Task>>,
    pub(crate) catalogue: Catalogue,
}

impl Tasks {
    pub(crate) fn build(specs: Vec<TaskSpec>) -> Result<Self, BuildError> {
        let mut by_name = HashMap::new();
        let mut entries = Vec::new();
        for spec in specs {
            let name =
                TaskName::try_from(spec.name.as_str()).map_err(|e| BuildError::InvalidName {
                    name: spec.name.clone(),
                    reason: e.to_string(),
                })?;
            if by_name.contains_key(&name) {
                return Err(BuildError::DuplicateTask {
                    task: name.to_string(),
                });
            }
            let too_large = |what: &str| BuildError::CatalogueTooLarge {
                what: format!("task {name}: {what}"),
            };
            if spec.description.len() > limits::TASK_DESCRIPTION_BYTES {
                return Err(too_large("description over 4 KiB"));
            }
            if spec.tags.len() > limits::TASK_TAGS {
                return Err(too_large("more than 16 tags"));
            }
            if spec.tags.iter().any(|t| t.len() > limits::TASK_TAG_BYTES) {
                return Err(too_large("a tag over 64 bytes"));
            }
            if let Some(schema) = &spec.schema
                && schema.to_string().len() > limits::TASK_SCHEMA_BYTES
            {
                return Err(too_large("parameter schema over 64 KiB"));
            }
            spec.policy
                .validate()
                .map_err(|reason| BuildError::InvalidSetting {
                    setting: format!("task {name} policy"),
                    reason,
                })?;
            let invalid_schema = |reason: String| BuildError::InvalidSchema {
                task: name.to_string(),
                reason,
            };
            let (validator, secrets) = match &spec.schema {
                Some(schema) => {
                    let secrets = SecretPaths::from_schema(schema)
                        .map_err(|e| invalid_schema(e.to_string()))?;
                    let validator = jsonschema::validator_for(schema)
                        .map_err(|e| invalid_schema(e.masked().to_string()))?;
                    (Some(validator), secrets)
                }
                None => (None, SecretPaths::default()),
            };
            if let Some(template) = &spec.policy.concurrency_key
                && template_names(template)
                    .iter()
                    .any(|n| secrets.touches_property(n))
            {
                return Err(invalid_schema(
                    "the concurrency key names a secret parameter".to_owned(),
                ));
            }
            if let TaskKind::Process(process) = &spec.kind {
                process.validate(spec.schema.as_ref()).map_err(|reason| {
                    BuildError::InvalidProcess {
                        task: name.to_string(),
                        reason,
                    }
                })?;
            }
            let entry = TaskEntry::new(
                name.clone(),
                spec.description.clone(),
                spec.schema.clone(),
                spec.policy.clone(),
                spec.tags.clone(),
            );
            entries.push(entry.clone());
            by_name.insert(
                name.clone(),
                Arc::new(Task {
                    name,
                    entry,
                    kind: spec.kind,
                    validator,
                    secrets,
                }),
            );
        }
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        let json = serde_json::to_string(&entries).map_err(|e| BuildError::CatalogueTooLarge {
            what: format!("the catalogue cannot be serialized: {e}"),
        })?;
        if json.len() > limits::CATALOGUE_BYTES {
            return Err(BuildError::CatalogueTooLarge {
                what: "the whole catalogue is over 2 MiB".to_owned(),
            });
        }
        let version = format!("{:016x}", fnv1a(json.as_bytes()));
        Ok(Self {
            by_name,
            catalogue: Catalogue::new(version, entries),
        })
    }

    pub(crate) fn get(&self, name: &TaskName) -> Option<&Arc<Task>> {
        self.by_name.get(name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::task::{RunContext, TaskError, TaskHandler};
    use serde_json::json;
    use taskfab_api::Output;

    struct Nop;

    #[async_trait::async_trait]
    impl TaskHandler for Nop {
        async fn run(&self, _: RunContext, _: Value) -> Result<Output, TaskError> {
            Ok(Output::new())
        }
    }

    fn secret_task() -> Tasks {
        Tasks::build(vec![TaskSpec::new("login", Nop).params_schema_json(json!({
            "type": "object",
            "properties": {"user": {"type": "string"}, "pin": {"type": "string", "writeOnly": true, "minLength": 12}},
            "required": ["user"],
        }))])
        .unwrap()
    }

    #[test]
    fn violations_never_hold_a_secret() {
        let tasks = secret_task();
        let task = tasks.get(&"login".try_into().unwrap()).unwrap();
        let v = task.check_params(&json!({"user": 3, "pin": "sample-pin"}), 65536);
        assert_eq!(v.len(), 2);
        assert!(v.iter().all(|v| !v.message.contains("sample-pin")), "{v:?}");
        let v = task.check_params(&json!({"user": "a", "pin": "***"}), 65536);
        assert!(v.iter().any(|v| v.path == "/pin"));
        assert_eq!(task.check_params(&json!([]), 65536).len(), 1);
    }

    #[test]
    fn definitions_are_checked_at_build_time() {
        let dup = Tasks::build(vec![TaskSpec::new("a", Nop), TaskSpec::new("a", Nop)]);
        assert!(matches!(dup, Err(BuildError::DuplicateTask { .. })));
        let name = Tasks::build(vec![TaskSpec::new("A", Nop)]);
        assert!(matches!(name, Err(BuildError::InvalidName { .. })));
        let long = Tasks::build(vec![TaskSpec::new("a", Nop).description("x".repeat(4097))]);
        assert!(matches!(long, Err(BuildError::CatalogueTooLarge { .. })));
        let tags = Tasks::build(vec![
            (0..17).fold(TaskSpec::new("a", Nop), |t, i| t.tag(format!("t{i}"))),
        ]);
        assert!(matches!(tags, Err(BuildError::CatalogueTooLarge { .. })));
        let big_schema =
            |kib: usize| json!({"description": "x".repeat(kib * 1024), "properties": {}});
        let schema = Tasks::build(vec![
            TaskSpec::new("a", Nop).params_schema_json(big_schema(65)),
        ]);
        assert!(matches!(schema, Err(BuildError::CatalogueTooLarge { .. })));
        let whole = Tasks::build(
            (0..40)
                .map(|i| TaskSpec::new(format!("t{i}"), Nop).params_schema_json(big_schema(60)))
                .collect(),
        );
        assert!(matches!(whole, Err(BuildError::CatalogueTooLarge { .. })));
        let external = Tasks::build(vec![TaskSpec::new("a", Nop).params_schema_json(
            json!({"properties": {"x": {"$ref": "https://example.com/x"}}}),
        )]);
        assert!(matches!(external, Err(BuildError::InvalidSchema { .. })));
        let key = Tasks::build(vec![
            TaskSpec::new("a", Nop)
                .params_schema_json(json!({"properties": {"pw": {"writeOnly": true}}}))
                .policy(taskfab_api::ExecutionPolicy::default().concurrency_key("k:{pw}")),
        ]);
        assert!(matches!(key, Err(BuildError::InvalidSchema { .. })));
    }

    #[test]
    fn concurrency_keys_are_rendered_from_parameters() {
        let tasks = Tasks::build(vec![TaskSpec::new("a", Nop).policy(
            taskfab_api::ExecutionPolicy::default().concurrency_key("db:{database}/{n}"),
        )])
        .unwrap();
        let task = tasks.get(&"a".try_into().unwrap()).unwrap();
        assert_eq!(
            task.concurrency_key(&json!({"database": "main", "n": 2}))
                .as_deref(),
            Some("db:main/2")
        );
    }
}
