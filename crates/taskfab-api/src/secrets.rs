//! The schema walk that locates secret parameters.
//!
//! A property marked `"writeOnly": true` holds a secret. The walk finds every such property
//! from the schema alone, following local `$ref`s, so that the engine can mask secrets in
//! what it returns and redact them from what a run writes.

use std::collections::HashSet;
use std::fmt;

use serde_json::Value;

/// The text that replaces a secret value.
pub const MASK: &str = "***";

/// The shortest secret value that is redacted from free text.
pub const MIN_REDACTED_LEN: usize = 8;

/// The keywords under which a secret cannot be located from the schema alone.
const CONDITIONAL_KEYWORDS: [&str; 8] = [
    "oneOf",
    "anyOf",
    "not",
    "if",
    "then",
    "else",
    "additionalProperties",
    "patternProperties",
];

/// Why a parameter schema cannot be used.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SchemaError {
    /// A `$ref` to another resource: the engine never fetches a schema.
    #[error(
        "the schema refers to another resource ({reference:?}): only `#/…` references are allowed"
    )]
    ExternalRef {
        /// The reference.
        reference: String,
    },
    /// A `$ref` to a place that does not exist in the schema.
    #[error("the reference {reference:?} points to nothing in the schema")]
    DanglingRef {
        /// The reference.
        reference: String,
    },
    /// A `writeOnly` property whose place depends on the value.
    #[error("a secret (`writeOnly`) property under `{keyword}` at {path} cannot be located")]
    UnlocatableSecret {
        /// The keyword it is under.
        keyword: String,
        /// Where in the schema.
        path: String,
    },
}

/// One step of a path into the parameters.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Segment {
    /// A property of an object.
    Key(String),
    /// One element of an array.
    Index(usize),
    /// Every element of an array.
    Any,
}

/// The places of the secrets of a parameter schema.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SecretPaths {
    paths: Vec<Vec<Segment>>,
}

impl fmt::Display for SecretPaths {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut first = true;
        for path in &self.paths {
            if !first {
                f.write_str(", ")?;
            }
            first = false;
            for segment in path {
                match segment {
                    Segment::Key(k) => write!(f, "/{}", k.replace('~', "~0").replace('/', "~1"))?,
                    Segment::Index(i) => write!(f, "/{i}")?,
                    Segment::Any => f.write_str("/*")?,
                }
            }
        }
        Ok(())
    }
}

impl SecretPaths {
    /// Locates the secrets of `schema`.
    pub fn from_schema(schema: &Value) -> Result<Self, SchemaError> {
        check_refs(schema, schema)?;
        let mut walker = Walker {
            root: schema,
            paths: Vec::new(),
            expanding: Vec::new(),
        };
        walker.walk(schema, &mut Vec::new(), "")?;
        let mut seen = HashSet::new();
        walker.paths.retain(|p| seen.insert(p.clone()));
        Ok(Self {
            paths: walker.paths,
        })
    }

    /// Whether the schema has no secret.
    pub fn is_empty(&self) -> bool {
        self.paths.is_empty()
    }

    /// Whether a top-level property is a secret, or holds one.
    pub fn touches_property(&self, name: &str) -> bool {
        self.paths
            .iter()
            .any(|p| matches!(p.first(), Some(Segment::Key(k)) if k == name))
    }

    /// Replaces every secret value of `params` with [`MASK`].
    pub fn mask(&self, params: &mut Value) {
        for path in &self.paths {
            visit_mut(params, path, &mut |v| *v = Value::String(MASK.to_owned()));
        }
    }

    /// A copy of `params` with its secrets masked.
    pub fn masked(&self, params: &Value) -> Value {
        let mut copy = params.clone();
        self.mask(&mut copy);
        copy
    }

    /// The JSON Pointers of the secrets of `params` whose value is the mask itself.
    pub fn mask_values(&self, params: &Value) -> Vec<String> {
        let mut found = Vec::new();
        for path in &self.paths {
            visit(params, path, &mut String::new(), &mut |pointer, v| {
                if v.as_str() == Some(MASK) {
                    found.push(pointer.to_owned());
                }
            });
        }
        found
    }

    /// The secret values of `params`, as text (a string as is, any other value as JSON).
    pub fn values(&self, params: &Value) -> Vec<String> {
        let mut found = Vec::new();
        for path in &self.paths {
            visit(params, path, &mut String::new(), &mut |_, v| {
                found.push(match v {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                });
            });
        }
        found
    }
}

/// Replaces, in `text`, every occurrence of a secret of at least [`MIN_REDACTED_LEN`]
/// characters with [`MASK`].
pub fn redact(text: &str, secrets: &[String]) -> String {
    let mut out = text.to_owned();
    for secret in secrets {
        if secret.chars().count() >= MIN_REDACTED_LEN && out.contains(secret.as_str()) {
            out = out.replace(secret.as_str(), MASK);
        }
    }
    out
}

/// Replaces the secrets in every string of a JSON value (keys included).
pub fn redact_value(value: &mut Value, secrets: &[String]) {
    match value {
        Value::String(s) => *s = redact(s, secrets),
        Value::Array(items) => items.iter_mut().for_each(|v| redact_value(v, secrets)),
        Value::Object(map) => {
            let entries: Vec<(String, Value)> = std::mem::take(map).into_iter().collect();
            for (k, mut v) in entries {
                redact_value(&mut v, secrets);
                map.insert(redact(&k, secrets), v);
            }
        }
        _ => {}
    }
}

fn escape_pointer(key: &str) -> String {
    key.replace('~', "~0").replace('/', "~1")
}

fn visit(value: &Value, path: &[Segment], pointer: &mut String, f: &mut dyn FnMut(&str, &Value)) {
    let Some((first, rest)) = path.split_first() else {
        f(pointer, value);
        return;
    };
    let len = pointer.len();
    match (first, value) {
        (Segment::Key(k), Value::Object(map)) => {
            if let Some(v) = map.get(k) {
                pointer.push('/');
                pointer.push_str(&escape_pointer(k));
                visit(v, rest, pointer, f);
            }
        }
        (Segment::Index(i), Value::Array(items)) => {
            if let Some(v) = items.get(*i) {
                pointer.push_str(&format!("/{i}"));
                visit(v, rest, pointer, f);
            }
        }
        (Segment::Any, Value::Array(items)) => {
            for (i, v) in items.iter().enumerate() {
                pointer.push_str(&format!("/{i}"));
                visit(v, rest, pointer, f);
                pointer.truncate(len);
            }
        }
        _ => {}
    }
    pointer.truncate(len);
}

fn visit_mut(value: &mut Value, path: &[Segment], f: &mut dyn FnMut(&mut Value)) {
    let Some((first, rest)) = path.split_first() else {
        f(value);
        return;
    };
    match (first, value) {
        (Segment::Key(k), Value::Object(map)) => {
            if let Some(v) = map.get_mut(k) {
                visit_mut(v, rest, f);
            }
        }
        (Segment::Index(i), Value::Array(items)) => {
            if let Some(v) = items.get_mut(*i) {
                visit_mut(v, rest, f);
            }
        }
        (Segment::Any, Value::Array(items)) => {
            for v in items {
                visit_mut(v, rest, f);
            }
        }
        _ => {}
    }
}

/// Resolves a local reference `#/…` against the root.
fn resolve<'a>(root: &'a Value, reference: &str) -> Result<&'a Value, SchemaError> {
    let pointer = reference
        .strip_prefix('#')
        .ok_or_else(|| SchemaError::ExternalRef {
            reference: reference.to_owned(),
        })?;
    root.pointer(pointer)
        .ok_or_else(|| SchemaError::DanglingRef {
            reference: reference.to_owned(),
        })
}

/// Refuses every `$ref` that is not local, and every local one that points to nothing.
fn check_refs(node: &Value, root: &Value) -> Result<(), SchemaError> {
    match node {
        Value::Object(map) => {
            if let Some(Value::String(reference)) = map.get("$ref") {
                resolve(root, reference)?;
            }
            map.values().try_for_each(|v| check_refs(v, root))
        }
        Value::Array(items) => items.iter().try_for_each(|v| check_refs(v, root)),
        _ => Ok(()),
    }
}

/// Whether a subschema holds a `writeOnly` property anywhere, following references.
fn holds_secret(node: &Value, root: &Value, visited: &mut HashSet<String>) -> bool {
    match node {
        Value::Object(map) => {
            if map.get("writeOnly") == Some(&Value::Bool(true)) {
                return true;
            }
            if let Some(Value::String(reference)) = map.get("$ref")
                && visited.insert(reference.clone())
                && let Ok(target) = resolve(root, reference)
                && holds_secret(target, root, visited)
            {
                return true;
            }
            map.iter()
                .filter(|(k, _)| k.as_str() != "$defs" && k.as_str() != "definitions")
                .any(|(_, v)| holds_secret(v, root, visited))
        }
        Value::Array(items) => items.iter().any(|v| holds_secret(v, root, visited)),
        _ => false,
    }
}

struct Walker<'a> {
    root: &'a Value,
    paths: Vec<Vec<Segment>>,
    /// The references being expanded, to stop at a recursive one.
    expanding: Vec<String>,
}

impl<'a> Walker<'a> {
    fn walk(
        &mut self,
        node: &'a Value,
        path: &mut Vec<Segment>,
        schema_path: &str,
    ) -> Result<(), SchemaError> {
        let Value::Object(map) = node else {
            return Ok(());
        };
        if map.get("writeOnly") == Some(&Value::Bool(true)) {
            self.paths.push(path.clone());
        }
        for keyword in CONDITIONAL_KEYWORDS {
            if let Some(sub) = map.get(keyword)
                && holds_secret(sub, self.root, &mut HashSet::new())
            {
                return Err(SchemaError::UnlocatableSecret {
                    keyword: keyword.to_owned(),
                    path: format!("{schema_path}/{keyword}"),
                });
            }
        }
        if let Some(Value::String(reference)) = map.get("$ref") {
            let target = resolve(self.root, reference)?;
            if self.expanding.contains(reference) {
                // A recursive structure: a secret inside it would be at unbounded depth.
                if holds_secret(target, self.root, &mut HashSet::new()) {
                    return Err(SchemaError::UnlocatableSecret {
                        keyword: "$ref".to_owned(),
                        path: format!("{schema_path}/$ref"),
                    });
                }
            } else {
                self.expanding.push(reference.clone());
                self.walk(target, path, &reference[1..])?;
                self.expanding.pop();
            }
        }
        if let Some(Value::Array(all)) = map.get("allOf") {
            for (i, sub) in all.iter().enumerate() {
                self.walk(sub, path, &format!("{schema_path}/allOf/{i}"))?;
            }
        }
        if let Some(Value::Object(properties)) = map.get("properties") {
            for (name, sub) in properties {
                path.push(Segment::Key(name.clone()));
                let at = format!("{schema_path}/properties/{}", escape_pointer(name));
                self.walk(sub, path, &at)?;
                path.pop();
            }
        }
        if let Some(Value::Array(prefix)) = map.get("prefixItems") {
            for (i, sub) in prefix.iter().enumerate() {
                path.push(Segment::Index(i));
                self.walk(sub, path, &format!("{schema_path}/prefixItems/{i}"))?;
                path.pop();
            }
        }
        if let Some(items) = map.get("items") {
            match items {
                Value::Array(tuple) => {
                    for (i, sub) in tuple.iter().enumerate() {
                        path.push(Segment::Index(i));
                        self.walk(sub, path, &format!("{schema_path}/items/{i}"))?;
                        path.pop();
                    }
                }
                sub => {
                    path.push(Segment::Any);
                    self.walk(sub, path, &format!("{schema_path}/items"))?;
                    path.pop();
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn secrets_are_found_through_references_and_arrays() {
        let schema = json!({
            "type": "object",
            "properties": {
                "user": {"type": "string"},
                "password": {"type": "string", "writeOnly": true},
                "targets": {"type": "array", "items": {"$ref": "#/$defs/Target"}},
            },
            "$defs": {
                "Target": {
                    "type": "object",
                    "properties": {"token": {"type": "string", "writeOnly": true}},
                }
            }
        });
        let secrets = SecretPaths::from_schema(&schema).unwrap();
        assert_eq!(secrets.to_string(), "/password, /targets/*/token");
        let params = json!({
            "user": "bob",
            "password": "hunter22",
            "targets": [{"token": "abc"}, {"token": "***"}],
        });
        assert_eq!(
            secrets.masked(&params),
            json!({"user": "bob", "password": "***", "targets": [{"token": "***"}, {"token": "***"}]})
        );
        assert_eq!(secrets.mask_values(&params), ["/targets/1/token"]);
        assert_eq!(secrets.values(&params), ["hunter22", "abc", "***"]);
        assert!(secrets.touches_property("targets"));
        assert!(!secrets.touches_property("user"));
    }

    #[test]
    fn secrets_that_depend_on_the_value_are_refused() {
        for keyword in ["oneOf", "anyOf"] {
            let schema = json!({ keyword: [{"properties": {"k": {"writeOnly": true}}}] });
            assert!(matches!(
                SecretPaths::from_schema(&schema),
                Err(SchemaError::UnlocatableSecret { .. })
            ));
        }
        let schema = json!({
            "additionalProperties": {"$ref": "#/$defs/S"},
            "$defs": {"S": {"type": "string", "writeOnly": true}},
        });
        assert!(SecretPaths::from_schema(&schema).is_err());
        // A condition without secrets is fine.
        let schema =
            json!({"oneOf": [{"type": "object"}], "properties": {"a": {"writeOnly": true}}});
        assert!(SecretPaths::from_schema(&schema).is_ok());
    }

    #[test]
    fn external_and_dangling_references_are_refused() {
        let schema = json!({"properties": {"a": {"$ref": "https://example.com/s.json"}}});
        assert!(matches!(
            SecretPaths::from_schema(&schema),
            Err(SchemaError::ExternalRef { .. })
        ));
        let schema = json!({"properties": {"a": {"$ref": "#/$defs/Missing"}}});
        assert!(matches!(
            SecretPaths::from_schema(&schema),
            Err(SchemaError::DanglingRef { .. })
        ));
    }

    #[test]
    fn recursive_schemas_are_walked_once() {
        let schema = json!({
            "$ref": "#/$defs/Node",
            "$defs": {"Node": {"properties": {"children": {"items": {"$ref": "#/$defs/Node"}}}}},
        });
        assert!(SecretPaths::from_schema(&schema).unwrap().is_empty());
        let schema = json!({
            "$ref": "#/$defs/Node",
            "$defs": {"Node": {"properties": {
                "key": {"writeOnly": true},
                "children": {"items": {"$ref": "#/$defs/Node"}},
            }}},
        });
        assert!(SecretPaths::from_schema(&schema).is_err());
    }

    #[test]
    fn redaction_skips_short_secrets() {
        let secrets = vec!["hunter22".to_owned(), "abc".to_owned()];
        assert_eq!(redact("login hunter22 abc", &secrets), "login *** abc");
        let mut value = json!({"msg": ["hunter22!"], "hunter22": 1});
        redact_value(&mut value, &secrets);
        assert_eq!(value, json!({"msg": ["***!"], "***": 1}));
    }
}
