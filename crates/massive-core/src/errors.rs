//! Error messages for people and agents: one plain sentence instead of an
//! error chain that repeats itself in the query engine's words.

use anyhow::{anyhow, Error};

/// The whole chain as one message, without repetition or engine jargon.
pub fn message(e: &Error) -> String {
    let mut out: Vec<String> = vec![];
    for cause in e.chain() {
        let c = clean(&cause.to_string());
        if c.is_empty() || out.iter().any(|o| o.contains(&c)) {
            continue;
        }
        // a cause that says the same and more replaces its wrapper
        if out.last().is_some_and(|o| c.contains(o.as_str())) {
            out.pop();
        }
        out.push(c);
    }
    out.join(": ")
}

fn clean(s: &str) -> String {
    const PREFIXES: &[&str] = &[
        "Error during planning: ",
        "Schema error: ",
        "SQL error: ",
        "External error: ",
        "Execution error: ",
        "Arrow error: ",
        "sql parser error: ",
        "DataFusion error: ",
        "This feature is not implemented: ",
    ];
    let mut s = s.trim();
    while let Some(rest) = PREFIXES.iter().find_map(|p| s.strip_prefix(p)) {
        s = rest.trim();
    }
    if let Some(p) = s.strip_prefix("ParserError(\"").and_then(|x| x.strip_suffix("\")")) {
        return clean(&p.replace("\\\"", "\"").replace("\\n", " "));
    }
    if let Some(f) = s.strip_prefix("Invalid function '").and_then(|x| x.split_once('\'')) {
        return match massive_ta::sql::functions().iter().any(|i| i.sql_name() == f.0) {
            true => format!(
                "`{0}` is an indicator and needs a window: \
                 {0}(...) OVER (PARTITION BY ticker ORDER BY window_start)",
                f.0
            ),
            false => format!("unknown function `{}`", f.0),
        };
    }
    if let Some((name, _)) = s
        .strip_prefix("Function '")
        .and_then(|x| x.split_once('\''))
        .filter(|(_, rest)| rest.trim_start().starts_with("failed to match any signature"))
    {
        let forms: Vec<&str> = s
            .rsplit_once("Candidate functions:")
            .map_or("", |x| x.1)
            .lines()
            .map(str::trim)
            .filter(|l| l.starts_with(name))
            .take(6)
            .collect();
        return match forms.is_empty() {
            true => format!("`{name}` doesn't take arguments of these types"),
            false => {
                format!("`{name}` doesn't take arguments of these types; use {}", forms.join(", "))
            }
        };
    }
    if let Some(what) = s.strip_prefix("No field named ") {
        return no_column(what);
    }
    if s.starts_with("DDL not supported") || s.starts_with("DML not supported") {
        return "not supported: the lake is read-only, use a SELECT query".into();
    }
    if let Some(p) = s.strip_prefix("Expected: ") {
        return format!("SQL syntax: expected {p}");
    }
    let s = s.replace("datafusion.public.", "");
    match s.strip_prefix("table '").and_then(|x| x.strip_suffix("' not found")) {
        Some(t) => format!("unknown table `{t}`"),
        None => s,
    }
}

/// `foo. Valid fields are t.a, t.b.` -> "unknown column `foo`; columns: a, b"
fn no_column(what: &str) -> String {
    let what = what.split_whitespace().collect::<Vec<_>>().join(" ");
    let (name, rest) = what.split_once(". ").unwrap_or((what.trim_end_matches('.'), ""));
    let name = name.replace('"', "");
    let mut out = format!("unknown column `{name}`");
    let list = rest.split_once("Valid fields are ").map(|(_, l)| l);
    let Some(list) = list else { return out };
    let full: Vec<&str> = list.trim().trim_end_matches('.').split(", ").collect();
    let table = |c: &str| c.rsplit_once('.').map(|(t, _)| t.to_string());
    let first = table(full[0]);
    let cols: Vec<&str> = if full.iter().all(|c| table(c) == first) {
        full.iter().map(|c| c.rsplit('.').next().unwrap_or(c)).collect()
    } else {
        full // a join: the table matters
    };
    out.push_str(&format!("; columns: {}", cols.join(", ")));
    // Unquoted names are lower-cased; "AAPL" in double quotes is a column.
    if name.chars().any(|c| c.is_ascii_uppercase()) {
        out.push_str(". Text values need single quotes: 'AAPL'");
    }
    out
}

/// Add the tables that exist to an "unknown table" message.
pub(crate) fn with_tables(e: Error, tables: &[String]) -> Error {
    let m = message(&e);
    if !m.starts_with("unknown table") || m.contains("available:") {
        return anyhow!(m);
    }
    if tables.is_empty() {
        return anyhow!("{m}; the lake is empty: download data first (sync)");
    }
    anyhow!("{m}; available: {}", tables.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Context;

    #[test]
    fn chains_become_one_plain_sentence() {
        let e = anyhow!("disk full").context("writing a.parquet");
        assert_eq!(message(&e), "writing a.parquet: disk full");
        let e = Err::<(), _>(anyhow!("table 'datafusion.public.x' not found"))
            .context("Error during planning: table 'datafusion.public.x' not found");
        let e = e.unwrap_err();
        assert_eq!(message(&e), "unknown table `x`");
        let e = with_tables(e, &["a".into(), "b".into()]);
        assert_eq!(message(&e), "unknown table `x`; available: a, b");
    }

    #[test]
    fn engine_wording_is_translated() {
        for (raw, want) in [
            (
                "Schema error: No field named foo.\nValid fields are t.a, t.b.",
                "unknown column `foo`; columns: a, b",
            ),
            (
                "No field named \"AAPL\". Valid fields are t.a, u.b.",
                "unknown column `AAPL`; columns: t.a, u.b. Text values need single quotes: 'AAPL'",
            ),
            (
                "Error during planning: Invalid function 'rsi'.\nDid you mean 'sin'?",
                "`rsi` is an indicator and needs a window: \
                 rsi(...) OVER (PARTITION BY ticker ORDER BY window_start)",
            ),
            (
                "SQL error: ParserError(\"Expected: an SQL statement, found: SELEC at Line: 1\")",
                "SQL syntax: expected an SQL statement, found: SELEC at Line: 1",
            ),
            (
                "Error during planning: Function 'date_part' failed to match any signature, \
                 errors: Error during planning: Function 'date_part' requires Date, but received \
                 Int64.\n\tCandidate functions:\n\tdate_part(String, Date)\n\tdate_part(String, Time)",
                "`date_part` doesn't take arguments of these types; \
                 use date_part(String, Date), date_part(String, Time)",
            ),
            (
                "Error during planning: DDL not supported: DropTable",
                "not supported: the lake is read-only, use a SELECT query",
            ),
        ] {
            assert_eq!(clean(raw), want);
        }
    }
}
