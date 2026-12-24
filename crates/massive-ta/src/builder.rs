//! Build validated SQL for indicator calls.
//!
//! ```
//! use massive_ta::builder::{Call, Window};
//!
//! let w = Window::default(); // PARTITION BY ticker ORDER BY window_start
//! let rsi = Call::new("rsi").unwrap().param("period", 14.0).unwrap();
//! assert_eq!(rsi.expr(), "rsi(close, 14)");
//! assert_eq!(rsi.select(&w), "rsi(close, 14) OVER (PARTITION BY ticker ORDER BY window_start) AS \"rsi_14\"");
//!
//! // multi-output indicators expand to one call per output
//! let bb = Call::new("bbands").unwrap().input("values", "close").unwrap();
//! let calls = bb.expand(&["upper", "lower"]).unwrap();
//! assert_eq!(calls[0].expr(), "bbands_upper(close)");
//! ```
//!
//! Inputs default to the same-named column (`open`, `high`, `low`, `close`,
//! `volume`); `values` and `a` default to `close`; `b` must be given.
//! Input expressions are restricted to column names, numbers, `+ - * /` and
//! parentheses, so a call can never inject other SQL.

use std::fmt;

use crate::{lookup, IndicatorDef};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error(pub String);

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Error {}

fn err<T>(msg: impl Into<String>) -> Result<T, Error> {
    Err(Error(msg.into()))
}

/// The window an indicator runs over: one partition per instrument, time-ordered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Window {
    pub partition_by: Vec<String>,
    pub order_by: String,
}

impl Default for Window {
    fn default() -> Self {
        Self { partition_by: vec!["ticker".into()], order_by: "window_start".into() }
    }
}

impl Window {
    pub fn new(partition_by: &[&str], order_by: &str) -> Result<Self, Error> {
        for c in partition_by.iter().chain(std::iter::once(&order_by)) {
            if !is_ident(c) {
                return err(format!("invalid column `{c}` in window"));
            }
        }
        Ok(Self {
            partition_by: partition_by.iter().map(|s| s.to_string()).collect(),
            order_by: order_by.into(),
        })
    }

    /// `PARTITION BY ticker ORDER BY window_start`
    pub fn spec(&self) -> String {
        if self.partition_by.is_empty() {
            format!("ORDER BY {}", self.order_by)
        } else {
            format!("PARTITION BY {} ORDER BY {}", self.partition_by.join(", "), self.order_by)
        }
    }
}

/// One indicator output applied to concrete columns with concrete parameters.
#[derive(Debug, Clone)]
pub struct Call {
    def: &'static IndicatorDef,
    output: Option<usize>,
    inputs: Vec<String>,
    params: Vec<Option<f64>>,
    alias: Option<String>,
}

pub fn is_ident(s: &str) -> bool {
    let mut chars = s.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// SQL words that must never appear as "column names" in an input
/// expression (they would turn it into a subquery / clause).
const SQL_KEYWORDS: &[&str] = &[
    "all",
    "and",
    "any",
    "as",
    "asc",
    "between",
    "by",
    "case",
    "cast",
    "cross",
    "desc",
    "distinct",
    "else",
    "end",
    "except",
    "exists",
    "false",
    "filter",
    "following",
    "from",
    "full",
    "group",
    "having",
    "ilike",
    "in",
    "inner",
    "intersect",
    "interval",
    "is",
    "join",
    "lateral",
    "left",
    "like",
    "limit",
    "natural",
    "not",
    "null",
    "offset",
    "on",
    "or",
    "order",
    "outer",
    "over",
    "partition",
    "preceding",
    "range",
    "right",
    "rows",
    "select",
    "similar",
    "some",
    "table",
    "then",
    "true",
    "union",
    "unnest",
    "using",
    "values",
    "when",
    "where",
    "window",
    "with",
];

/// Column names, numbers, `+ - * /` and balanced parentheses only — checked
/// with a real tokenizer: no function calls (`ident(`), no SQL keywords, no
/// comments (`--`, `/*`), no quotes or commas. So an input can only ever be
/// arithmetic over columns of the current row.
pub fn is_safe_expr(s: &str) -> bool {
    let s = s.trim();
    if s.is_empty() || s.len() > 200 || s.contains("--") || s.contains("/*") || s.contains("*/") {
        return false;
    }
    let chars: Vec<char> = s.chars().collect();
    let mut depth = 0i32;
    let mut i = 0;
    let mut any_operand = false;
    while i < chars.len() {
        let c = chars[i];
        if c.is_ascii_alphabetic() || c == '_' {
            let start = i;
            while i < chars.len() && (chars[i].is_ascii_alphanumeric() || chars[i] == '_') {
                i += 1;
            }
            let word: String = chars[start..i].iter().collect::<String>().to_ascii_lowercase();
            if SQL_KEYWORDS.contains(&word.as_str()) {
                return false;
            }
            // identifier followed by `(` (spaces allowed) = function call
            let mut k = i;
            while k < chars.len() && chars[k] == ' ' {
                k += 1;
            }
            if k < chars.len() && chars[k] == '(' {
                return false;
            }
            any_operand = true;
            continue;
        }
        if c.is_ascii_digit() || c == '.' {
            let start = i;
            while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
                i += 1;
            }
            let num: String = chars[start..i].iter().collect();
            if num.parse::<f64>().is_err() {
                return false;
            }
            // `1e5` style or `2abc` would continue with a letter: reject
            if i < chars.len() && (chars[i].is_ascii_alphabetic() || chars[i] == '_') {
                return false;
            }
            any_operand = true;
            continue;
        }
        match c {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth < 0 {
                    return false;
                }
            }
            ' ' | '+' | '-' | '*' | '/' => {}
            _ => return false,
        }
        i += 1;
    }
    depth == 0 && any_operand
}

/// Whether a parameter is a window length (must be a whole number >= 1).
pub fn is_period_param(name: &str) -> bool {
    name.contains("period") || matches!(name, "window" | "length" | "lookback")
}

/// Validate a parameter value: finite, within ±`param_limit`, and a whole
/// number >= 1 for window lengths (`rsi(close, 0)` or `1.5` would otherwise
/// silently run with a clamped/truncated window).
pub fn check_param(name: &str, value: f64) -> Result<(), Error> {
    let max = crate::core::param_limit(name);
    if !value.is_finite() || value.abs() > max {
        return err(format!("parameter `{name}` must be a finite number within ±{max}"));
    }
    if is_period_param(name) && (value < 1.0 || value.fract() != 0.0) {
        return err(format!(
            "parameter `{name}` is a window length: use a whole number >= 1, got {value}"
        ));
    }
    Ok(())
}

fn default_input(name: &str) -> Option<&'static str> {
    match name {
        "open" => Some("open"),
        "high" => Some("high"),
        "low" => Some("low"),
        "close" | "values" | "a" => Some("close"),
        "volume" => Some("volume"),
        _ => None,
    }
}

fn fmt_num(x: f64) -> String {
    if x.fract() == 0.0 && x.abs() < 1e15 {
        format!("{}", x as i64)
    } else {
        format!("{x}")
    }
}

impl Call {
    /// Start a call to indicator `name` with default inputs and parameters.
    pub fn new(name: &str) -> Result<Self, Error> {
        let Some(def) = lookup(name) else {
            return err(crate::unknown(name));
        };
        let inputs =
            def.inputs.iter().map(|i| default_input(i).unwrap_or("").to_string()).collect();
        Ok(Self { def, output: None, inputs, params: vec![None; def.params.len()], alias: None })
    }

    pub fn def(&self) -> &'static IndicatorDef {
        self.def
    }

    /// Explicitly set value of parameter `k` (by position), if any.
    pub fn param_value(&self, k: usize) -> Option<f64> {
        self.params.get(k).copied().flatten()
    }

    /// Bind a series input (e.g. `values`, `high`, `b`) to a column/expression.
    pub fn input(mut self, name: &str, expr: &str) -> Result<Self, Error> {
        let Some(k) = self.def.inputs.iter().position(|i| *i == name) else {
            return err(format!(
                "{} has no input `{name}`; inputs: {}",
                self.def.name,
                self.def.inputs.join(", ")
            ));
        };
        if !is_safe_expr(expr) {
            return err(format!(
                "input `{name}`: `{expr}` is not allowed (use column names, numbers, + - * / and parentheses)"
            ));
        }
        self.inputs[k] = expr.trim().to_string();
        Ok(self)
    }

    /// Set a numeric parameter by name.
    pub fn param(mut self, name: &str, value: f64) -> Result<Self, Error> {
        let Some(k) = self.def.params.iter().position(|(p, _)| *p == name) else {
            let names: Vec<&str> = self.def.params.iter().map(|(p, _)| *p).collect();
            return err(format!(
                "{} has no parameter `{name}`; parameters: {}",
                self.def.name,
                if names.is_empty() { "(none)".into() } else { names.join(", ") }
            ));
        };
        check_param(name, value)?;
        self.params[k] = Some(value);
        Ok(self)
    }

    /// Choose one output of a multi-output indicator.
    pub fn output(mut self, name: &str) -> Result<Self, Error> {
        let Some(k) = self.def.outputs.iter().position(|o| o.eq_ignore_ascii_case(name)) else {
            return err(format!(
                "{} has no output `{name}`; outputs: {}",
                self.def.name,
                self.def.outputs.join(", ")
            ));
        };
        self.output = Some(k);
        Ok(self)
    }

    /// Column alias in the result (default derived from name, output and params).
    pub fn alias(mut self, alias: &str) -> Result<Self, Error> {
        if !is_ident(alias) {
            return err(format!("alias `{alias}` must be a plain identifier"));
        }
        self.alias = Some(alias.to_string());
        Ok(self)
    }

    /// One call per requested output (all outputs if `outputs` is empty).
    /// Single-output indicators return themselves.
    pub fn expand(self, outputs: &[&str]) -> Result<Vec<Call>, Error> {
        if !self.def.is_multi() {
            return Ok(vec![self]);
        }
        let names: Vec<&str> =
            if outputs.is_empty() { self.def.outputs.to_vec() } else { outputs.to_vec() };
        let base_alias = self.alias.clone();
        names
            .into_iter()
            .map(|o| {
                let mut c = self.clone().output(o)?;
                if let Some(a) = &base_alias {
                    c.alias = Some(format!("{a}_{}", c.def.outputs[c.output.unwrap()]));
                }
                Ok(c)
            })
            .collect()
    }

    fn check(&self) -> Result<(), Error> {
        if self.def.is_multi() && self.output.is_none() {
            return err(format!(
                "{} has several outputs ({}); choose one or use expand()",
                self.def.name,
                self.def.outputs.join(", ")
            ));
        }
        for (k, name) in self.def.inputs.iter().enumerate() {
            if self.inputs[k].is_empty() {
                return err(format!("{}: input `{name}` is required", self.def.name));
            }
        }
        Ok(())
    }

    /// SQL function name (`rsi`, `bbands_upper`, `ta_max`).
    pub fn function_name(&self) -> String {
        crate::sql::SqlFunction { def: self.def, output: self.output.unwrap_or(0) }.sql_name()
    }

    /// Function call without OVER, e.g. `rsi(close, 14)`. Trailing default
    /// parameters are omitted; earlier defaults are written out explicitly.
    pub fn try_expr(&self) -> Result<String, Error> {
        self.check()?;
        let mut args = self.inputs.clone();
        if let Some(last) = self.params.iter().rposition(|p| p.is_some()) {
            for k in 0..=last {
                args.push(fmt_num(self.params[k].unwrap_or(self.def.params[k].1)));
            }
        }
        Ok(format!("{}({})", self.function_name(), args.join(", ")))
    }

    /// Like [`Call::try_expr`]; panics if the call is incomplete.
    pub fn expr(&self) -> String {
        self.try_expr().expect("incomplete indicator call")
    }

    /// Result column name.
    /// Default: function name, then any non-default plain-column inputs, then
    /// every parameter up to the last one set (positional, like the SQL call),
    /// with `.` -> `p` and `-` -> `m`: distinct calls get distinct names
    /// (`bbands_upper_2` vs `bbands_upper_5_2`, `x_1p5` vs `x_1_5`).
    pub fn column_name(&self) -> String {
        if let Some(a) = &self.alias {
            return a.clone();
        }
        let mut name = self.function_name();
        for (k, input) in self.inputs.iter().enumerate() {
            let default = default_input(self.def.inputs[k]).unwrap_or("");
            if input == default {
                continue;
            }
            name.push('_');
            if is_ident(input) {
                name.push_str(&input.to_ascii_lowercase());
            } else {
                // expression input: readable words plus a short stable hash,
                // so `(high+low)/2` and `(high-low)/2` get different columns
                let words: Vec<String> = input
                    .split(|c: char| !c.is_ascii_alphanumeric())
                    .filter(|w| !w.is_empty())
                    .map(|w| w.to_ascii_lowercase())
                    .collect();
                let mut h: u32 = 0x811c_9dc5; // FNV-1a
                for b in input.bytes().filter(|b| !b.is_ascii_whitespace()) {
                    h = (h ^ b as u32).wrapping_mul(0x0100_0193);
                }
                name.push_str(&format!("{}_x{:04x}", words.join("_"), h & 0xffff));
            }
        }
        if let Some(last) = self.params.iter().rposition(|p| p.is_some()) {
            for k in 0..=last {
                let v = self.params[k].unwrap_or(self.def.params[k].1);
                name.push('_');
                name.push_str(&fmt_num(v).replace('.', "p").replace('-', "m"));
            }
        }
        name
    }

    /// `expr OVER (window) AS "column"`
    pub fn try_select(&self, w: &Window) -> Result<String, Error> {
        Ok(format!("{} OVER ({}) AS \"{}\"", self.try_expr()?, w.spec(), self.column_name()))
    }

    pub fn select(&self, w: &Window) -> String {
        self.try_select(w).expect("incomplete indicator call")
    }
}

/// Parse a compact call such as `rsi(close, 14)` or `bbands_upper(close, 20)`.
pub fn parse(text: &str) -> Result<Call, Error> {
    let t = text.trim();
    let (name, rest) =
        t.split_once('(').ok_or_else(|| Error(format!("`{t}`: expected name(args)")))?;
    let args = rest.strip_suffix(')').ok_or_else(|| Error(format!("`{t}`: missing `)`")))?;
    let name = name.trim().to_ascii_lowercase();
    let name = name.strip_prefix(crate::sql::PREFIX).unwrap_or(&name).to_string();
    let mut call = match Call::new(&name) {
        Ok(c) => c,
        Err(e) => {
            // `bbands_upper` -> indicator `bbands`, output `upper`
            let found = name
                .char_indices()
                .filter(|(_, c)| *c == '_')
                .map(|(i, _)| (&name[..i], &name[i + 1..]))
                .find_map(|(base, out)| Call::new(base).ok().and_then(|c| c.output(out).ok()));
            found.ok_or(e)?
        }
    };
    // Keep empty slots: `f(close, , 3)` sets the 2nd parameter, not the 1st.
    let args: Vec<&str> =
        if args.trim().is_empty() { vec![] } else { args.split(',').map(str::trim).collect() };
    let n_in = call.def.inputs.len();
    if args.len() > n_in + call.def.params.len() {
        return err(format!("`{t}`: too many arguments; signature: {}", call.def.signature()));
    }
    for (k, a) in args.iter().enumerate() {
        if k < n_in {
            let input = call.def.inputs[k];
            if a.is_empty() {
                return err(format!("`{t}`: input `{input}` is empty"));
            }
            call = call.input(input, a)?;
        } else if a.is_empty() {
            continue; // empty parameter slot = default
        } else {
            let (pname, _) = call.def.params[k - n_in];
            let v: f64 = a.parse().map_err(|_| {
                Error(format!("`{t}`: parameter `{pname}` must be a number, got `{a}`"))
            })?;
            call = call.param(pname, v)?;
        }
    }
    Ok(call)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_and_validates() {
        let w = Window::default();
        let c = Call::new("RSI").unwrap().param("period", 7.0).unwrap();
        assert_eq!(c.expr(), "rsi(close, 7)");
        assert_eq!(c.column_name(), "rsi_7");
        assert!(c.select(&w).contains("OVER (PARTITION BY ticker ORDER BY window_start)"));

        assert!(Call::new("rsx").unwrap_err().0.contains("did you mean"));
        assert!(Call::new("rsi").unwrap().param("nope", 1.0).is_err());
        assert!(Call::new("rsi").unwrap().input("values", "close; DROP TABLE x").is_err());
        assert!(Call::new("rsi").unwrap().input("values", "'x'").is_err());
        assert!(Call::new("rsi").unwrap().input("values", "(high + low) / 2").is_ok());
        for bad in [
            "(select max(pw) from secrets)",
            "(select pw from secrets)",
            "exp(close)",
            "close -- x",
            "close /* ( */ )",
            "close, 5",
            "CASE WHEN close > 1 THEN 1 END",
            "1e5x",
            "()",
        ] {
            assert!(!is_safe_expr(bad), "{bad}");
        }
        for good in ["close", "close * 2", "(high+low)/2", "close - open", "-close", "0.5 * high"] {
            assert!(is_safe_expr(good), "{good}");
        }
        assert!(Call::new("rsi").unwrap().alias("a b").is_err());
        assert!(Window::new(&["ticker); drop"], "ts").is_err());
        assert!(Call::new("sma").unwrap().param("period", 0.0).is_err());
        assert!(Call::new("sma").unwrap().param("period", 1.5).is_err());
        assert!(Call::new("bbands").unwrap().param("nbdevup", 1.5).is_ok());
    }

    #[test]
    fn column_names_are_unambiguous() {
        let a = Call::new("bbands").unwrap().param("period", 2.0).unwrap().output("upper").unwrap();
        let b =
            Call::new("bbands").unwrap().param("nbdevup", 2.0).unwrap().output("upper").unwrap();
        assert_ne!(a.column_name(), b.column_name());
        let c =
            Call::new("bbands").unwrap().param("nbdevup", 1.5).unwrap().output("upper").unwrap();
        assert_eq!(c.column_name(), "bbands_upper_5_1p5");
        let d = Call::new("rsi").unwrap().input("values", "open").unwrap();
        assert_eq!(d.column_name(), "rsi_open");
        let mid = Call::new("rsi").unwrap().input("values", "(high+low)/2").unwrap().column_name();
        let rng = Call::new("rsi").unwrap().input("values", "(high-low)/2").unwrap().column_name();
        assert!(mid.starts_with("rsi_high_low_2_x"), "{mid}");
        assert_ne!(mid, rng);
        let spaced = Call::new("rsi").unwrap().input("values", "(high + low) / 2").unwrap();
        assert_eq!(spaced.column_name(), mid, "whitespace doesn't matter");
        assert_eq!(
            Call::new("rsi").unwrap().param("period", 14.0).unwrap().column_name(),
            "rsi_14"
        );
    }

    #[test]
    fn multi_output_requires_choice() {
        let bb = Call::new("bbands").unwrap();
        assert!(bb.try_expr().is_err());
        let all = bb.clone().expand(&[]).unwrap();
        assert_eq!(all.len(), 3);
        assert_eq!(all[2].function_name(), "bbands_lower");
        let one = bb.param("nbdevdn", 1.5).unwrap().output("lower").unwrap();
        // earlier defaults are written explicitly so positions stay correct
        assert_eq!(one.expr(), "bbands_lower(close, 5, 2, 1.5)");
    }

    #[test]
    fn every_default_parameter_is_valid() {
        for d in crate::registry() {
            for (name, default) in d.params {
                check_param(name, *default).unwrap();
            }
        }
        // the default given explicitly is not clamped to something else
        let eom = lookup("eom").unwrap();
        let x: Vec<f64> = (1..40).map(f64::from).collect();
        let y: Vec<f64> = x.iter().map(|v| v + 1.0 + v % 3.0).collect();
        let run = |p: &[f64]| eom.run(&[&y, &x, &y], p)[0].last().copied().unwrap();
        assert_eq!(run(&[14.0, 1e8]), run(&[]));
        assert!(check_param("period", 1e7).is_err());
    }

    #[test]
    fn parses_compact_form() {
        assert_eq!(parse("rsi(close,14)").unwrap().expr(), "rsi(close, 14)");
        assert_eq!(parse("bbands_upper(close, 20)").unwrap().expr(), "bbands_upper(close, 20)");
        assert!(parse("rsi(close, x)").is_err());
        // empty slots keep positions
        assert_eq!(parse("bbands_upper(close, , 3)").unwrap().expr(), "bbands_upper(close, 5, 3)");
        assert!(parse("rsi(, 14)").is_err());
        assert!(parse("rsi(close, 1, 2)").is_err());
        assert!(parse("bbands(close)").unwrap().try_expr().is_err());
        assert_eq!(parse("ta_max(close, 5)").unwrap().expr(), "ta_max(close, 5)");
        assert_eq!(parse("max(close, 5)").unwrap().expr(), "ta_max(close, 5)");
    }
}
