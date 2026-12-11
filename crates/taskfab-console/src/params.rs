//! `key=value` parameters, converted with the task's schema.

use serde_json::{Map, Value};
use taskfab_api::secrets::SecretPaths;

/// Parameters ready to send, and what the console must know about them.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Converted {
    /// The parameters, a JSON object.
    pub(crate) value: Value,
    /// Whether the command line holds a secret value: it is then kept out of the history.
    pub(crate) holds_secret: bool,
    /// The secret parameters given as `key=?`, to ask for without echo.
    pub(crate) asks: Vec<String>,
    /// The secrets given as `key=env:VARIABLE`: read from the environment (one-shot mode).
    pub(crate) from_env: Vec<(String, String)>,
}

/// The schema of property `key`, if the schema names it.
fn property<'a>(schema: Option<&'a Value>, key: &str) -> Option<&'a Value> {
    schema?.get("properties")?.get(key)
}

/// The JSON types a property accepts.
fn types(property: Option<&Value>) -> Vec<&str> {
    match property.and_then(|p| p.get("type")) {
        Some(Value::String(t)) => vec![t.as_str()],
        Some(Value::Array(ts)) => ts.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    }
}

fn convert_one(key: &str, text: &str, property: Option<&Value>) -> Result<Value, String> {
    let types = types(property);
    let invalid = |what: &str| format!("invalid value for {key}: {text:?} is not {what}");
    if types.is_empty() {
        // No type: JSON when it reads as JSON, a string otherwise.
        return Ok(serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_owned())));
    }
    for t in &types {
        match *t {
            "integer" => {
                if let Ok(n) = text.parse::<i64>() {
                    return Ok(Value::from(n));
                }
            }
            "number" => {
                if let Ok(n) = text.parse::<f64>()
                    && let Some(n) = serde_json::Number::from_f64(n)
                {
                    return Ok(Value::Number(n));
                }
            }
            "boolean" => match text {
                "true" => return Ok(Value::Bool(true)),
                "false" => return Ok(Value::Bool(false)),
                _ => {}
            },
            "object" | "array" => {
                if let Ok(v @ (Value::Object(_) | Value::Array(_))) =
                    serde_json::from_str::<Value>(text)
                {
                    return Ok(v);
                }
            }
            "null" if text == "null" => {
                return Ok(Value::Null);
            }
            _ => {}
        }
    }
    if types.contains(&"string") {
        return Ok(Value::String(text.to_owned()));
    }
    Err(invalid(&types.join(" or ")))
}

/// Converts the secret typed for `key=?`, as `convert` converts a value. The error never
/// quotes the text typed.
pub(crate) fn secret_value(schema: Option<&Value>, key: &str, text: &str) -> Result<Value, String> {
    let property = property(schema, key);
    convert_one(key, text, property).map_err(|_| {
        format!(
            "invalid value for {key}: the value typed is not {}",
            types(property).join(" or ")
        )
    })
}

/// Converts `key=value` pairs with `schema`. `key=?` is accepted only for a secret
/// (`writeOnly`) property; its value is left out, to be asked.
pub(crate) fn convert(
    schema: Option<&Value>,
    pairs: &[(String, String)],
) -> Result<Converted, String> {
    let secrets = schema
        .map(SecretPaths::from_schema)
        .transpose()
        .map_err(|e| e.to_string())?;
    let mut object = Map::new();
    let mut holds_secret = false;
    let mut asks = Vec::new();
    let mut from_env = Vec::new();
    for (key, text) in pairs {
        if object.contains_key(key) || asks.contains(key) || from_env.iter().any(|(k, _)| k == key)
        {
            return Err(format!("parameter {key} given twice"));
        }
        let secret = secrets.as_ref().is_some_and(|s| s.touches_property(key));
        if text == "?" {
            if !secret {
                return Err(format!(
                    "{key}=? asks for a secret: {key} is not a secret (writeOnly) parameter"
                ));
            }
            asks.push(key.clone());
            continue;
        }
        if secret && let Some(variable) = text.strip_prefix("env:") {
            from_env.push((key.clone(), variable.to_owned()));
            continue;
        }
        holds_secret |= secret;
        object.insert(key.clone(), convert_one(key, text, property(schema, key))?);
    }
    Ok(Converted {
        value: Value::Object(object),
        holds_secret,
        asks,
        from_env,
    })
}

/// The parameter list of a task, as a hint: `db=<string> [full=<bool>]`.
pub(crate) fn hint(schema: Option<&Value>) -> String {
    let Some(properties) = schema
        .and_then(|s| s.get("properties"))
        .and_then(Value::as_object)
    else {
        return String::new();
    };
    let required: Vec<&str> = schema
        .and_then(|s| s.get("required"))
        .and_then(Value::as_array)
        .map(|r| r.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let mut names: Vec<&String> = properties.keys().collect();
    names.sort_by_key(|n| (!required.contains(&n.as_str()), n.as_str()));
    names
        .into_iter()
        .map(|name| {
            let t = types(properties.get(name));
            let t = match t.first().copied() {
                Some("boolean") => "bool",
                Some("integer") => "int",
                Some(other) => other,
                None => "value",
            };
            if required.contains(&name.as_str()) {
                format!("{name}=<{t}>")
            } else {
                format!("[{name}=<{t}>]")
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// The enumerated values of property `key`, for completion.
pub(crate) fn values(schema: Option<&Value>, key: &str) -> Vec<String> {
    let property = property(schema, key);
    if let Some(values) = property
        .and_then(|p| p.get("enum"))
        .and_then(Value::as_array)
    {
        return values
            .iter()
            .map(|v| match v {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            })
            .collect();
    }
    if types(property).contains(&"boolean") {
        return vec!["true".to_owned(), "false".to_owned()];
    }
    Vec::new()
}

/// The parameter names of a schema.
pub(crate) fn names(schema: Option<&Value>) -> Vec<String> {
    schema
        .and_then(|s| s.get("properties"))
        .and_then(Value::as_object)
        .map(|p| p.keys().cloned().collect())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "tests")]

    use serde_json::json;

    use super::*;

    fn schema() -> Value {
        json!({
            "type": "object",
            "required": ["db"],
            "properties": {
                "db": {"type": "string"},
                "full": {"type": "boolean"},
                "count": {"type": "integer"},
                "ratio": {"type": "number"},
                "tables": {"type": "array"},
                "mode": {"type": "string", "enum": ["fast", "safe"]},
                "password": {"type": "string", "writeOnly": true}
            }
        })
    }

    fn pairs(list: &[(&str, &str)]) -> Vec<(String, String)> {
        list.iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[test]
    fn values_follow_the_schema() {
        let s = schema();
        let c = convert(
            Some(&s),
            &pairs(&[
                ("db", "42"),
                ("full", "true"),
                ("count", "3"),
                ("ratio", "0.5"),
                ("tables", r#"["a","b"]"#),
            ]),
        )
        .unwrap();
        assert_eq!(
            c.value,
            json!({"db": "42", "full": true, "count": 3, "ratio": 0.5, "tables": ["a", "b"]})
        );
        assert!(!c.holds_secret);
        assert!(convert(Some(&s), &pairs(&[("full", "yes")])).is_err());
        assert!(convert(Some(&s), &pairs(&[("count", "3.5")])).is_err());
        assert!(convert(Some(&s), &pairs(&[("tables", "a,b")])).is_err());
        assert!(convert(Some(&s), &pairs(&[("db", "a"), ("db", "b")])).is_err());
        // Without a schema: JSON when it reads as JSON.
        let c = convert(None, &pairs(&[("n", "3"), ("s", "text")])).unwrap();
        assert_eq!(c.value, json!({"n": 3, "s": "text"}));
    }

    #[test]
    fn secrets() {
        let s = schema();
        let c = convert(Some(&s), &pairs(&[("db", "x"), ("password", "hunter2")])).unwrap();
        assert!(c.holds_secret);
        let c = convert(Some(&s), &pairs(&[("db", "x"), ("password", "?")])).unwrap();
        assert!(!c.holds_secret);
        assert_eq!(c.asks, vec!["password"]);
        assert_eq!(c.value, json!({"db": "x"}));
        assert!(convert(Some(&s), &pairs(&[("db", "?")])).is_err());
        // The value typed for `key=?`: converted, and never quoted in an error.
        assert_eq!(
            secret_value(Some(&s), "password", "hunter2").unwrap(),
            json!("hunter2")
        );
        let e = secret_value(Some(&s), "count", "hunter2").unwrap_err();
        assert!(!e.contains("hunter2"), "{e}");
        assert!(e.contains("count"), "{e}");
    }

    #[test]
    fn hints_and_values() {
        let s = schema();
        assert_eq!(
            hint(Some(&s)),
            "db=<string> [count=<int>] [full=<bool>] [mode=<string>] [password=<string>] [ratio=<number>] [tables=<array>]"
        );
        assert_eq!(values(Some(&s), "mode"), vec!["fast", "safe"]);
        assert_eq!(values(Some(&s), "full"), vec!["true", "false"]);
        assert!(values(Some(&s), "db").is_empty());
    }
}
