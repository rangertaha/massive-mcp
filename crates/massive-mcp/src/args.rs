//! Tool arguments as agents really send them.
//!
//! Models differ in how they fill in a schema: numbers as strings, one ticker
//! where a list is expected, `symbol` for `tickers`, a JSON object as text.
//! [`fit`] turns such arguments into what the tool's input schema asks for.
//! What it can't place is an error naming the valid arguments. It must never
//! be ignored: a dropped `ticker` would silently mean "all tickers".

use serde_json::{Map, Value};

/// Other names for an argument; used only if the tool has the target and the
/// call doesn't set it.
const ALIASES: &[(&str, &[&str])] = &[
    ("tickers", &["ticker", "symbols", "symbol"]),
    ("table", &["dataset", "table_name"]),
    ("dataset", &["table", "table_name"]),
    ("tables", &["table", "datasets", "dataset"]),
    ("datasets", &["dataset", "tables", "table"]),
    ("from", &["start", "start_date", "from_date", "since"]),
    ("to", &["end", "end_date", "to_date", "until"]),
    ("date", &["day"]),
    ("sql", &["query", "statement"]),
    ("query", &["text", "name", "search", "company", "ticker", "symbol"]),
    ("max_rows", &["limit", "max_results"]),
    ("limit", &["max_rows", "max_results", "top"]),
    ("top", &["limit"]),
    ("conditions", &["condition", "filters", "filter"]),
    ("indicators", &["indicator"]),
    ("name", &["indicator", "model"]),
    ("model", &["name"]),
    ("features", &["feature", "inputs"]),
    ("target", &["label", "y"]),
    ("job_id", &["id", "job"]),
    ("dir", &["directory", "path", "folder"]),
    ("descending", &["desc"]),
];

/// Fit `args` to `schema` (a tool's input schema).
pub fn fit(
    schema: &Map<String, Value>,
    args: Map<String, Value>,
) -> Result<Map<String, Value>, String> {
    let empty = Map::new();
    let props = schema.get("properties").and_then(Value::as_object).unwrap_or(&empty);
    let mut out = Map::new();
    let mut others = vec![];
    for (k, v) in args {
        if props.contains_key(&k) {
            out.insert(k, v);
        } else {
            others.push((k, v));
        }
    }
    for (k, v) in others {
        // `startDate`, `Start-Date` -> `start_date`
        let mut key = String::new();
        for (i, c) in k.chars().enumerate() {
            if c.is_ascii_uppercase() && i > 0 && !key.ends_with('_') {
                key.push('_');
            }
            key.push(if c == '-' { '_' } else { c.to_ascii_lowercase() });
        }
        let target = props.keys().find(|p| **p == key).or_else(|| {
            props.keys().find(|p| {
                ALIASES.iter().any(|(name, also)| name == p && also.contains(&key.as_str()))
            })
        });
        match target {
            Some(t) if !out.contains_key(t) => drop(out.insert(t.clone(), v)),
            _ if v.is_null() => {}
            _ => {
                let valid: Vec<&str> = props.keys().map(String::as_str).collect();
                return Err(if valid.is_empty() {
                    format!("unknown argument `{k}`: this tool takes none")
                } else {
                    format!("unknown argument `{k}`; valid arguments: {}", valid.join(", "))
                });
            }
        }
    }
    // null = not given
    out.retain(|_, v| !v.is_null());
    let required = schema.get("required").and_then(Value::as_array);
    for r in required.into_iter().flatten().filter_map(Value::as_str) {
        if !out.contains_key(r) {
            let about = props.get(r).and_then(|p| p.get("description")).and_then(Value::as_str);
            let about = about.unwrap_or_default().replace('\n', " ");
            return Err(format!("missing argument `{r}`: {about}"));
        }
    }
    for (k, v) in out.iter_mut() {
        let old = std::mem::take(v);
        *v = match k.as_str() {
            "indicators" => indicators(old),
            _ => value(&props[k], old),
        };
        check(k, &props[k], v)?;
    }
    Ok(out)
}

fn has_type(schema: &Value, t: &str) -> bool {
    match schema.get("type") {
        Some(Value::String(s)) => s == t,
        Some(Value::Array(a)) => a.iter().any(|x| x == t),
        _ => false,
    }
}

/// Say what is wrong with a value that has the wrong type or is out of range.
fn check(name: &str, schema: &Value, v: &Value) -> Result<(), String> {
    let kinds = [
        ("string", "text"),
        ("integer", "a whole number"),
        ("number", "a number"),
        ("boolean", "true or false"),
        ("array", "a list"),
        ("object", "an object"),
    ];
    let want: Vec<&str> =
        kinds.iter().filter(|(t, _)| has_type(schema, t)).map(|(_, say)| *say).collect();
    let ok = match v {
        Value::String(_) => has_type(schema, "string"),
        Value::Bool(_) => has_type(schema, "boolean"),
        Value::Array(_) => has_type(schema, "array"),
        Value::Object(_) => has_type(schema, "object"),
        Value::Number(n) => {
            has_type(schema, "number") || (has_type(schema, "integer") && !n.is_f64())
        }
        Value::Null => true,
    };
    if !ok && !want.is_empty() {
        return Err(format!("`{name}` must be {}, not {v}", want.join(" or ")));
    }
    let limit = |k: &str| schema.get(k).and_then(Value::as_f64);
    let (min, max) = (limit("minimum"), limit("maximum"));
    if let Some(x) = v.as_f64() {
        if min.is_some_and(|m| x < m) || max.is_some_and(|m| x > m) {
            return Err(match (min, max) {
                (Some(a), Some(b)) => format!("`{name}` must be from {a} to {b}, not {v}"),
                (Some(a), None) => format!("`{name}` must be at least {a}, not {v}"),
                _ => format!("`{name}` must be at most {}, not {v}", max.unwrap_or_default()),
            });
        }
    }
    Ok(())
}

/// Convert `v` if it doesn't have a type the schema allows. A value that
/// can't be converted is left for the tool to reject.
fn value(schema: &Value, v: Value) -> Value {
    match v {
        Value::String(s) => {
            if has_type(schema, "string") || schema.get("type").is_none() {
                return Value::String(s);
            }
            let t = s.trim();
            if has_type(schema, "array") {
                if let Ok(Value::Array(a)) = serde_json::from_str(t) {
                    return value(schema, Value::Array(a));
                }
                // "AAPL, MSFT"; commas inside parentheses belong to a condition
                let items = split_calls(t).into_iter().map(Value::String).collect();
                return value(schema, Value::Array(items));
            }
            let plain = t.replace([',', '_'], "");
            let parsed = if has_type(schema, "boolean") {
                match t.to_ascii_lowercase().as_str() {
                    "true" | "yes" | "1" => Some(Value::Bool(true)),
                    "false" | "no" | "0" => Some(Value::Bool(false)),
                    _ => None,
                }
            } else if has_type(schema, "integer") {
                plain.parse::<i64>().ok().map(Value::from)
            } else if has_type(schema, "number") {
                plain.parse::<f64>().ok().map(Value::from)
            } else if has_type(schema, "object") {
                serde_json::from_str(t).ok().filter(Value::is_object)
            } else {
                None
            };
            parsed.unwrap_or(Value::String(s))
        }
        Value::Number(n) if !has_type(schema, "number") => {
            if has_type(schema, "integer") {
                // 10.0 -> 10
                match n.as_f64() {
                    Some(f) if n.as_i64().is_none() && f.fract() == 0.0 && f.abs() < 1e15 => {
                        Value::from(f as i64)
                    }
                    _ => Value::Number(n),
                }
            } else if has_type(schema, "string") {
                Value::String(n.to_string())
            } else {
                Value::Number(n)
            }
        }
        Value::Array(a) if has_type(schema, "array") => {
            let item = schema.get("items").cloned().unwrap_or(Value::Null);
            Value::Array(a.into_iter().map(|x| value(&item, x)).collect())
        }
        // a one-element list where one value is expected
        Value::Array(mut a) if a.len() == 1 && !has_type(schema, "array") => {
            value(schema, a.remove(0))
        }
        other => other,
    }
}

/// `indicators` as specs: also accepts one spec, a name, or compact text such
/// as `"rsi(close, 14)"`.
fn indicators(v: Value) -> Value {
    let list = match v {
        Value::Array(a) => a,
        Value::String(s) => match serde_json::from_str(&s) {
            Ok(Value::Array(a)) => a,
            Ok(o @ Value::Object(_)) => vec![o],
            _ => split_calls(&s).into_iter().map(Value::String).collect(),
        },
        other => vec![other],
    };
    let spec = |x: Value| match x {
        Value::String(s) => compact(&s),
        other => other,
    };
    Value::Array(list.into_iter().map(spec).collect())
}

/// Split on commas outside parentheses: `rsi(close, 14), macd`.
fn split_calls(s: &str) -> Vec<String> {
    let (mut out, mut depth, mut cur) = (vec![], 0i32, String::new());
    for c in s.chars() {
        match c {
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' | ';' if depth == 0 => {
                out.push(std::mem::take(&mut cur));
                continue;
            }
            _ => {}
        }
        cur.push(c);
    }
    out.push(cur);
    out.iter().map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect()
}

fn compact(s: &str) -> Value {
    let s = s.trim();
    let (name, rest) = s.split_once('(').unwrap_or((s, ""));
    let name = name.trim().to_ascii_lowercase();
    let mut spec = serde_json::json!({ "name": name });
    let Some(def) = massive_ta::registry().iter().find(|d| d.name == name) else { return spec };
    let (mut inputs, mut params) = (Map::new(), Map::new());
    let (mut next_in, mut next_par) = (def.inputs.iter(), def.params.iter());
    for a in split_calls(rest.trim_end().strip_suffix(')').unwrap_or(rest)) {
        // `period=20` or by position
        let (key, val) = match a.split_once('=') {
            Some((k, v)) => (Some(k.trim().to_string()), v.trim().to_string()),
            None => (None, a),
        };
        match val.parse::<f64>() {
            Ok(n) => {
                let p = key.or_else(|| next_par.next().map(|p| p.0.to_string()));
                params.insert(p.unwrap_or_else(|| "too_many_parameters".into()), n.into());
            }
            Err(_) => {
                let i = key.or_else(|| next_in.next().map(|i| i.to_string()));
                inputs.insert(i.unwrap_or_else(|| "too_many_inputs".into()), val.into());
            }
        }
    }
    spec["inputs"] = inputs.into();
    spec["params"] = params.into();
    spec
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn schema() -> Map<String, Value> {
        json!({"properties": {
            "table": {"type": "string"},
            "tickers": {"type": "array", "items": {"type": "string"}},
            "from": {"type": ["string", "null"]},
            "max_rows": {"type": ["integer", "null"]},
            "min_price": {"type": ["number", "null"]},
            "summary": {"type": ["boolean", "null"]},
            "indicators": {"type": "array"},
        }})
        .as_object()
        .unwrap()
        .clone()
    }

    fn fitted(v: Value) -> Result<Value, String> {
        fit(&schema(), v.as_object().unwrap().clone()).map(Value::Object)
    }

    #[test]
    fn fits_loose_arguments_to_the_schema() {
        for (given, want) in [
            (json!({"symbol": "AAPL"}), json!({"tickers": ["AAPL"]})),
            (json!({"tickers": "[\"A\",\"B\"]"}), json!({"tickers": ["A", "B"]})),
            (json!({"tickers": "AAPL, MSFT"}), json!({"tickers": ["AAPL", "MSFT"]})),
            (json!({"startDate": "30d", "end": null}), json!({"from": "30d"})),
            (
                json!({"max_rows": "1,000", "summary": "true"}),
                json!({"max_rows": 1000, "summary": true}),
            ),
            (json!({"limit": 5.0, "min_price": "2.5"}), json!({"max_rows": 5, "min_price": 2.5})),
            (
                json!({"table": ["stocks_day"], "from": 20250131}),
                json!({"table": "stocks_day", "from": "20250131"}),
            ),
            (
                json!({"indicators": "rsi(close, 14), macd"}),
                json!({"indicators": [
                    {"name": "rsi", "inputs": {"values": "close"}, "params": {"period": 14.0}},
                    {"name": "macd", "inputs": {}, "params": {}}]}),
            ),
            (
                json!({"indicators": [{"name": "rsi", "params": {"period": 3}}]}),
                json!({"indicators": [{"name": "rsi", "params": {"period": 3}}]}),
            ),
        ] {
            assert_eq!(fitted(given.clone()), Ok(want), "{given}");
        }
    }

    #[test]
    fn unknown_or_conflicting_arguments_are_errors() {
        let e = fitted(json!({"tikcers": ["AAPL"]})).unwrap_err();
        assert!(e.contains("tikcers") && e.contains("tickers"), "{e}");
        assert!(fitted(json!({"tickers": ["A"], "symbol": "B"})).is_err());
        let e = fitted(json!({"max_rows": "many"})).unwrap_err();
        assert_eq!(e, "`max_rows` must be a whole number, not \"many\"");
        let s = json!({"properties": {"top": {"type": "integer", "minimum": 1, "maximum": 100},
                       "sql": {"type": "string", "description": "One SELECT."}}, "required": ["sql"]});
        let f = |v: Value| fit(s.as_object().unwrap(), v.as_object().unwrap().clone()).unwrap_err();
        assert_eq!(f(json!({"sql": "x", "top": 500})), "`top` must be from 1 to 100, not 500");
        assert_eq!(f(json!({})), "missing argument `sql`: One SELECT.");
    }
}
