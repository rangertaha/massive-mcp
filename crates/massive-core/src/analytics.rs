//! Typed analytics that compile to SQL (used by the CLI and MCP tools).
//!
//! [`BarsQuery`] = OHLCV bars + any number of indicator calls built with
//! [`massive_ta::builder`]. With `from`, enough earlier history is read for the
//! indicators to give their full-history values (see [`crate::warmup`]), then
//! trimmed from the result.

use anyhow::{bail, Result};
use chrono::NaiveDate;
use massive_ta::builder::{self, Call, Window};

#[derive(Debug, Clone)]
pub struct BarsQuery {
    /// Aggregate table, e.g. `stocks_day`, `stocks_minute`, `crypto_minute`.
    pub table: String,
    /// Tickers to include (empty = all).
    pub tickers: Vec<String>,
    pub from: Option<NaiveDate>,
    pub to: Option<NaiveDate>,
    /// Fully specified indicator calls (multi-output ones already expanded).
    pub indicators: Vec<Call>,
    /// Include open/high/low/close/volume columns.
    pub ohlcv: bool,
    pub limit: Option<usize>,
}

impl BarsQuery {
    pub fn new(table: &str) -> Self {
        Self {
            table: table.into(),
            tickers: vec![],
            from: None,
            to: None,
            indicators: vec![],
            ohlcv: true,
            limit: None,
        }
    }

    /// Add calls from compact strings like `rsi(close, 14)` or `bbands(close)`
    /// (multi-output indicators expand to all outputs).
    pub fn with_compact(mut self, exprs: &[String]) -> Result<Self> {
        for e in exprs {
            let call = builder::parse(e)?;
            if call.def().is_multi() && call.try_expr().is_err() {
                self.indicators.extend(call.expand(&[])?);
            } else {
                self.indicators.push(call);
            }
        }
        Ok(self)
    }

    /// Without dates, start at the latest `days` days of the table, so the
    /// newest bars are shown rather than the oldest. Returns whether it did.
    pub fn default_to_recent(&mut self, engine: &crate::Engine, days: usize) -> bool {
        if self.from.is_some() || self.to.is_some() || days == 0 {
            return false;
        }
        let all = engine.days(&self.table);
        if all.len() <= days {
            return false;
        }
        self.from = Some(all[all.len() - days]);
        true
    }

    /// First day to read: `from`, less the history the indicators need.
    /// `None` = everything (no `from`, or an indicator such as OBV that
    /// depends on the whole series).
    pub fn history_from(&self) -> Option<NaiveDate> {
        let from = self.from?;
        let mut days = 0;
        for c in &self.indicators {
            let bars = crate::warmup::settled_bars(c, crate::warmup::EXACT)?;
            days = days.max(crate::warmup::calendar_days(&self.table, bars)?);
        }
        from.checked_sub_days(chrono::Days::new(days))
    }

    pub fn to_sql(&self) -> Result<String> {
        if let (Some(a), Some(b)) = (self.from, self.to) {
            if a > b {
                bail!("the first day ({a}) is after the last day ({b})");
            }
        }
        if !builder::is_ident(&self.table) {
            bail!("invalid table name `{}`", self.table);
        }
        let w = Window::default();
        let ts = &w.order_by;
        let mut cols = vec!["ticker".to_string(), ts.clone()];
        if self.ohlcv {
            cols.extend(["open", "high", "low", "close"].map(String::from));
            // indices are calculated, not traded
            if !self.table.contains("indices") {
                cols.push("volume".into());
            }
        }
        let mut seen: std::collections::HashSet<String> =
            ["ticker", "window_start", "open", "high", "low", "close", "volume", "date"]
                .map(String::from)
                .into();
        for c in &self.indicators {
            if !seen.insert(c.column_name()) {
                bail!(
                    "output column `{}` is already used (duplicate indicator or a base column); \
                     set a different alias",
                    c.column_name()
                );
            }
            cols.push(c.try_select(&w)?);
        }
        let mut inner_where = vec![];
        if !self.tickers.is_empty() {
            let names = crate::input::tickers(&self.table, &self.tickers);
            if names.is_empty() {
                bail!("no ticker given");
            }
            let list: Vec<String> = names.iter().map(|t| sql_str(t)).collect();
            inner_where.push(format!("ticker IN ({})", list.join(", ")));
        }
        if let Some(d) = self.history_from() {
            inner_where.push(format!("date >= DATE '{d}'"));
        }
        if let Some(t) = self.to {
            inner_where.push(format!("date <= DATE '{t}'"));
        }
        let inner = format!(
            "SELECT date, {} FROM {}{}",
            cols.join(", "),
            self.table,
            where_clause(&inner_where)
        );
        let outer_where: Vec<String> =
            self.from.iter().map(|f| format!("date >= DATE '{f}'")).collect();
        let limit = self.limit.map(|l| format!(" LIMIT {l}")).unwrap_or_default();
        Ok(format!(
            "SELECT * EXCEPT (date) FROM ({inner}){} ORDER BY ticker, {ts}{limit}",
            where_clause(&outer_where)
        ))
    }
}

/// Double-quoted SQL identifier.
pub fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Make column names unique: duplicates (e.g. `a.close, b.close` from a
/// self-join) become `close_2`, `close_3`, ... skipping any name that is
/// already used anywhere in the input, so no two outputs ever collide.
pub fn unique_names(names: &[String]) -> Vec<String> {
    let all: std::collections::HashSet<&str> = names.iter().map(String::as_str).collect();
    let mut used: std::collections::HashSet<String> = std::collections::HashSet::new();
    names
        .iter()
        .map(|n| {
            if used.insert(n.clone()) {
                return n.clone();
            }
            let mut k = 2;
            loop {
                let cand = format!("{n}_{k}");
                if !all.contains(cand.as_str()) && used.insert(cand.clone()) {
                    return cand;
                }
                k += 1;
            }
        })
        .collect()
}

/// Wrap any read-only query in an aggregate summary — what an agent usually
/// needs instead of hundreds of raw rows:
/// `rows`, and per column `<c>_min`, `<c>_max` (+ `<c>_mean` for numbers,
/// `<c>_last` when an ordering column is given), optionally per group.
///
/// The inner query is placed on its own lines (a trailing `-- comment` can't
/// swallow the closing parenthesis) and its columns are renamed by position
/// with unique names (`AS t(c1, c2, ...)`), so duplicate column names from
/// joins work too.
pub fn summary_sql(
    inner_sql: &str,
    fields: &[(String, datafusion::arrow::datatypes::DataType)],
    group_by: Option<&str>,
    order_by: Option<&str>,
) -> String {
    use datafusion::arrow::datatypes::DataType;
    let inner = inner_sql.trim().trim_end_matches(';').trim_end();
    let names = unique_names(&fields.iter().map(|(n, _)| n.clone()).collect::<Vec<_>>());
    // group/order refer to the first column with that name
    let pick = |want: Option<&str>| {
        want.and_then(|w| fields.iter().position(|(n, _)| n == w)).map(|i| names[i].clone())
    };
    let (group, order) = (pick(group_by), pick(order_by));
    let mut cols = vec![];
    if let Some(g) = &group {
        cols.push(quote_ident(g));
    }
    cols.push("count(*) AS \"rows\"".to_string());
    for (name, (_, t)) in names.iter().zip(fields) {
        if Some(name) == group.as_ref() {
            continue;
        }
        let q = quote_ident(name);
        let alias = |suffix: &str| quote_ident(&format!("{name}_{suffix}"));
        if t.is_numeric() {
            cols.push(format!("avg({q}) AS {}", alias("mean")));
        }
        if t.is_numeric()
            || t.is_temporal()
            || matches!(
                t,
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 | DataType::Boolean
            )
        {
            cols.push(format!("min({q}) AS {}", alias("min")));
            cols.push(format!("max({q}) AS {}", alias("max")));
        }
        if let Some(o) = &order {
            if o != name {
                cols.push(format!(
                    "last_value({q} ORDER BY {}) AS {}",
                    quote_ident(o),
                    alias("last")
                ));
            }
        }
    }
    let aliases: Vec<String> = names.iter().map(|n| quote_ident(n)).collect();
    let mut sql =
        format!("SELECT {} FROM (\n{inner}\n) AS t({})", cols.join(", "), aliases.join(", "));
    if let Some(g) = &group {
        let g = quote_ident(g);
        sql.push_str(&format!(" GROUP BY {g} ORDER BY {g}"));
    }
    sql
}

fn where_clause(conds: &[String]) -> String {
    if conds.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conds.join(" AND "))
    }
}

pub fn sql_str(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_sql_with_escaping_and_expansion() {
        let mut q = BarsQuery::new("stocks_day")
            .with_compact(&["sma(close, 20)".into(), "bbands(close)".into()])
            .unwrap();
        q.tickers = vec!["AAPL".into(), "O'X".into()];
        q.from = NaiveDate::from_ymd_opt(2025, 1, 1);
        let sql = q.to_sql().unwrap();
        assert!(sql.contains("'O''X'"));
        assert!(sql.contains(
            "sma(close, 20) OVER (PARTITION BY ticker ORDER BY window_start) AS \"sma_20\""
        ));
        assert!(sql.contains("bbands_upper(close)") && sql.contains("bbands_lower(close)"));
        // 20-bar windows: weeks of history before `from`, not all of it
        let start = q.history_from().unwrap();
        assert!(sql.contains(&format!("date >= DATE '{start}'")), "{sql}");
        assert!((20..=90).contains(&(q.from.unwrap() - start).num_days()), "{start}");
        let with = |s: &str| q.clone().with_compact(&[s.into()]).unwrap().history_from();
        assert_eq!(with("obv(close, volume)"), None, "needs the whole series");
        let plain = BarsQuery { indicators: vec![], ..q.clone() };
        assert_eq!(plain.history_from(), q.from);
        assert!(BarsQuery { table: "x; drop".into(), ..q.clone() }.to_sql().is_err());

        let dup = BarsQuery::new("stocks_day")
            .with_compact(&["rsi(close)".into(), "rsi(close)".into()])
            .unwrap();
        assert!(dup.to_sql().is_err());
        assert!(BarsQuery::new("t").with_compact(&["nope(close)".into()]).is_err());
    }

    #[test]
    fn unique_names_never_collide() {
        let n = |v: &[&str]| unique_names(&v.iter().map(|s| s.to_string()).collect::<Vec<_>>());
        assert_eq!(n(&["close", "close", "close_2"]), ["close", "close_3", "close_2"]);
        assert_eq!(n(&["a", "a", "a"]), ["a", "a_2", "a_3"]);
        let out = n(&["x", "x_2", "x", "x"]);
        let set: std::collections::HashSet<_> = out.iter().collect();
        assert_eq!(set.len(), 4, "{out:?}");
    }

    #[test]
    fn index_tables_have_no_volume() {
        for (table, volume) in [("indices_day", false), ("stocks_day", true)] {
            let sql = BarsQuery::new(table).to_sql().unwrap();
            assert_eq!(sql.contains("volume"), volume, "{sql}");
        }
    }
}
