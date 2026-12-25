//! Whole-market views on one trading day: a market overview (gainers, losers,
//! most active, unusual volume) and indicator screens
//! (`rsi(close,14) < 30`, `close > sma(close,200)`, ...).
//!
//! Screen conditions are parsed, not pasted: only the table's columns,
//! indicator calls (validated by [`massive_ta::builder`]), numbers, arithmetic,
//! comparisons and AND/OR/NOT are accepted, so a condition can't inject SQL.
//! Indicators warm up on just enough history before the screened day.

use std::collections::HashSet;

use anyhow::{bail, Context, Result};
use chrono::{Days, NaiveDate};
use datafusion::arrow::array::{Array, Date32Array};
use massive_ta::builder::{self, Call, Window};
use serde::Serialize;

use crate::analytics::quote_ident;
use crate::engine::{Engine, QueryResult};
use crate::warmup;

/// Latest date with data in `table`.
pub async fn latest_date(engine: &Engine, table: &str) -> Result<NaiveDate> {
    if let Some(d) = engine.days(table).last() {
        return Ok(*d);
    }
    let r = engine.query(&format!("SELECT max(date) AS d FROM {}", quote_ident(table)), 1).await?;
    let col = r.batches.first().map(|b| b.column(0).clone()).context("empty result")?;
    let dates = col.as_any().downcast_ref::<Date32Array>().context("date column")?;
    anyhow::ensure!(!dates.is_empty() && !dates.is_null(0), "table `{table}` has no data");
    dates.value_as_date(0).context("invalid date")
}

async fn date_scalar(engine: &Engine, sql: &str) -> Result<Option<NaiveDate>> {
    let r = engine.query(sql, 1).await?;
    let Some(col) = r.batches.first().map(|b| b.column(0).clone()) else { return Ok(None) };
    let dates = col.as_any().downcast_ref::<Date32Array>().context("date column")?;
    Ok((!dates.is_empty() && !dates.is_null(0)).then(|| dates.value_as_date(0)).flatten())
}

/// The trading day to report (`requested` or the latest), checked to have
/// data, and the trading day before it in the table (if any).
pub async fn trading_day(
    engine: &Engine,
    table: &str,
    requested: Option<NaiveDate>,
) -> Result<(NaiveDate, Option<NaiveDate>)> {
    let t = quote_ident(table);
    // The manifest knows the days; asking SQL lists every file of the table.
    let days = engine.days(table);
    if !days.is_empty() {
        let last = days[days.len() - 1];
        let date = requested.unwrap_or(last);
        return match days.binary_search(&date) {
            Ok(i) => Ok((date, i.checked_sub(1).map(|i| days[i]))),
            Err(0) => bail!("no data on or before {date} in `{table}`"),
            Err(i) => bail!(
                "no data for {date} in `{table}` (not a trading day, or not downloaded); the \
                 latest earlier day is {}",
                days[i - 1]
            ),
        };
    }
    let date = match requested {
        None => latest_date(engine, table).await?,
        Some(d) => {
            let have =
                date_scalar(engine, &format!("SELECT max(date) FROM {t} WHERE date <= DATE '{d}'"))
                    .await?;
            match have {
                Some(h) if h == d => d,
                Some(h) => bail!("no data for {d} in `{table}` (not a trading day, or not downloaded); the latest earlier day is {h}"),
                None => bail!("no data on or before {d} in `{table}`"),
            }
        }
    };
    let prev =
        date_scalar(engine, &format!("SELECT max(date) FROM {t} WHERE date < DATE '{date}'"))
            .await?;
    Ok((date, prev))
}

fn check_finite(name: &str, v: f64) -> Result<()> {
    anyhow::ensure!(v.is_finite(), "`{name}` must be a finite number");
    Ok(())
}

fn check_table(engine: &Engine, table: &str) -> Result<()> {
    anyhow::ensure!(
        engine.table_names().iter().any(|t| t == table),
        "unknown table `{table}`; available: {}",
        engine.table_names().join(", ")
    );
    Ok(())
}

// ------------------------------------------------------------------ market

#[derive(Debug, Clone)]
pub struct MarketRequest {
    pub table: String,
    /// Day to report (default: latest in the table).
    pub date: Option<NaiveDate>,
    pub top: usize,
    /// Ignore penny stocks and illiquid names.
    pub min_price: f64,
    pub min_volume: f64,
}

impl Default for MarketRequest {
    fn default() -> Self {
        Self {
            table: "stocks_day".into(),
            date: None,
            top: 10,
            min_price: 1.0,
            min_volume: 100_000.0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct MarketOverview {
    pub date: NaiveDate,
    /// Trading day the changes are measured against.
    pub prev_date: NaiveDate,
    pub warnings: Vec<String>,
    pub gainers: QueryResult,
    pub losers: QueryResult,
    pub most_active: QueryResult,
    pub unusual_volume: QueryResult,
}

/// Overview of one day: change vs previous close, dollar volume, and volume
/// relative to the prior 20-day average.
pub async fn market_overview(engine: &Engine, req: &MarketRequest) -> Result<MarketOverview> {
    check_table(engine, &req.table)?;
    anyhow::ensure!(
        req.table.ends_with("_day") || req.table.ends_with("_session_aggs"),
        "a market overview needs a daily table, such as stocks_day; `{}` isn't one",
        req.table
    );
    anyhow::ensure!(
        !req.table.contains("indices"),
        "`{}` has no volume, which a market overview needs",
        req.table
    );
    check_finite("min_price", req.min_price)?;
    check_finite("min_volume", req.min_volume)?;
    let (date, prev) = trading_day(engine, &req.table, req.date).await?;
    let prev = prev.with_context(|| {
        format!("`{}` has no day before {date} to compare with; download more history", req.table)
    })?;
    let mut warnings = vec![];
    if (date - prev).num_days() > 5 {
        warnings.push(format!(
            "the previous day in `{}` is {prev}, {} days earlier: days may be missing (find_gaps / backfill)",
            req.table,
            (date - prev).num_days()
        ));
    }
    let from = date - Days::new(45);
    let base = format!(
        "SELECT ticker, close, round(100 * (close / prev_close - 1), 2) AS change_pct, round(volume, 2) AS volume,
                round(close * volume / 1e6, 1) AS dollar_volume_m, round(volume / avg_volume_20, 2) AS rel_volume
         FROM (SELECT ticker, date, close, volume,
                      CASE WHEN lag(date) OVER (PARTITION BY ticker ORDER BY window_start) = DATE '{prev}'
                           THEN lag(close) OVER (PARTITION BY ticker ORDER BY window_start) END AS prev_close,
                      avg(volume) OVER (PARTITION BY ticker ORDER BY window_start
                                        ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING) AS avg_volume_20,
                      count(volume) OVER (PARTITION BY ticker ORDER BY window_start
                                          ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING) AS history_days
               FROM {t} WHERE date BETWEEN DATE '{from}' AND DATE '{date}')
         WHERE date = DATE '{date}' AND close >= {mp} AND volume >= {mv} AND prev_close > 0",
        t = quote_ident(&req.table),
        mp = req.min_price,
        mv = req.min_volume
    );
    let n = req.top.clamp(1, 500);
    let q = |order: &str, extra: &str| format!("{base}{extra} ORDER BY {order} LIMIT {n}");
    let unusual_volume = engine
        .query(&q("rel_volume DESC", " AND avg_volume_20 > 0 AND history_days >= 10"), n)
        .await?;
    if unusual_volume.rows == 0 {
        warnings.push(format!(
            "unusual volume needs at least 10 earlier trading days per ticker; `{}` has too \
             little history before {date} (download more with sync_plan / sync_start)",
            req.table
        ));
    }
    Ok(MarketOverview {
        date,
        prev_date: prev,
        warnings,
        gainers: engine.query(&q("change_pct DESC", ""), n).await?,
        losers: engine.query(&q("change_pct ASC", ""), n).await?,
        most_active: engine.query(&q("dollar_volume_m DESC", ""), n).await?,
        unusual_volume,
    })
}

// ------------------------------------------------------------------ screen

#[derive(Debug, Clone)]
pub struct ScreenRequest {
    pub table: String,
    pub date: Option<NaiveDate>,
    /// Conditions, all of which must hold, e.g. `rsi(close, 14) < 30`.
    pub conditions: Vec<String>,
    pub min_price: f64,
    pub min_volume: f64,
    /// Sort by a column or indicator expression (default: ticker).
    pub sort: Option<String>,
    pub descending: bool,
    pub limit: usize,
}

impl Default for ScreenRequest {
    fn default() -> Self {
        Self {
            table: "stocks_day".into(),
            date: None,
            conditions: vec![],
            min_price: 1.0,
            min_volume: 100_000.0,
            sort: None,
            descending: false,
            limit: 100,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ScreenSql {
    pub date: NaiveDate,
    pub sql: String,
    /// Result columns added for indicators, in order.
    pub indicator_columns: Vec<String>,
    /// First date read for indicator warm-up.
    pub history_from: NaiveDate,
    /// Things that may make results incomplete (e.g. too little history).
    pub warnings: Vec<String>,
}

/// Translate one condition/sort expression into SQL over the inner query's
/// columns, collecting indicator calls into `calls`.
///
/// Tokens are re-emitted separated by spaces, so no character sequence of the
/// input can form an SQL comment (`--`, `/*`) or any token not listed here.
fn translate(expr: &str, columns: &HashSet<String>, calls: &mut Vec<Call>) -> Result<String> {
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser, tokenizer::Token};
    let sql = translate_tokens(expr, columns, calls)?;
    let whole = Parser::new(&GenericDialect)
        .try_with_sql(&sql)
        .and_then(|mut p| p.parse_expr().map(|_| p.peek_token().token == Token::EOF));
    if !matches!(whole, Ok(true)) {
        bail!("`{expr}` is not a complete expression; write e.g. `rsi(close, 14) < 30`");
    }
    Ok(sql)
}

fn translate_tokens(
    expr: &str,
    columns: &HashSet<String>,
    calls: &mut Vec<Call>,
) -> Result<String> {
    let chars: Vec<char> = expr.chars().collect();
    let mut toks: Vec<String> = vec![];
    let mut i = 0;
    let mut depth = 0i32;
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
        } else if c.is_ascii_alphabetic() || c == '_' {
            let start = i;
            while i < chars.len() && (chars[i].is_ascii_alphanumeric() || chars[i] == '_') {
                i += 1;
            }
            let word: String = chars[start..i].iter().collect();
            let mut j = i;
            while j < chars.len() && chars[j].is_whitespace() {
                j += 1;
            }
            let keyword = matches!(word.to_ascii_uppercase().as_str(), "AND" | "OR" | "NOT");
            if !keyword && j < chars.len() && chars[j] == '(' {
                // indicator call: take the balanced parenthesised argument list
                let mut d = 0;
                let mut k = j;
                loop {
                    match chars.get(k) {
                        Some('(') => d += 1,
                        Some(')') => {
                            d -= 1;
                            if d == 0 {
                                break;
                            }
                        }
                        None => bail!("unbalanced parentheses in `{expr}`"),
                        _ => {}
                    }
                    k += 1;
                }
                let text: String = chars[start..=k].iter().collect();
                let call = builder::parse(&text).map_err(|e| anyhow::anyhow!("{e}"))?;
                let sql = call.try_expr().map_err(|e| {
                    anyhow::anyhow!(
                        "{e} (e.g. `{}_{}(...)`)",
                        call.def().name,
                        call.def().outputs[0]
                    )
                })?;
                toks.push(quote_ident(&add_call(calls, call, &sql)?));
                i = k + 1;
            } else {
                match word.to_ascii_uppercase().as_str() {
                    kw @ ("AND" | "OR" | "NOT") => toks.push(kw.into()),
                    _ if columns.contains(&word.to_ascii_lowercase()) => {
                        toks.push(quote_ident(&word.to_ascii_lowercase()))
                    }
                    _ => bail!("`{word}` is not a column or indicator; columns: {}", {
                        let mut v: Vec<_> = columns.iter().cloned().collect();
                        v.sort();
                        v.join(", ")
                    }),
                }
            }
        } else if c.is_ascii_digit() || c == '.' {
            let start = i;
            while i < chars.len()
                && (chars[i].is_ascii_alphanumeric()
                    || chars[i] == '.'
                    || ((chars[i] == '-' || chars[i] == '+') && matches!(chars[i - 1], 'e' | 'E')))
            {
                i += 1;
            }
            let num: String = chars[start..i].iter().collect();
            let v: f64 = num.parse().map_err(|_| anyhow::anyhow!("`{num}` is not a number"))?;
            anyhow::ensure!(v.is_finite(), "`{num}` is not a finite number");
            toks.push(num);
        } else if "<>=!".contains(c) {
            let two: String = chars[i..(i + 2).min(chars.len())].iter().collect();
            let op = match two.as_str() {
                "<=" | ">=" | "<>" | "!=" => two.clone(),
                _ if c == '!' => bail!("unexpected `!` in `{expr}`"),
                _ => c.to_string(),
            };
            i += op.len();
            toks.push(op);
        } else if "+-*/".contains(c) {
            toks.push(c.to_string());
            i += 1;
        } else if c == '(' || c == ')' {
            depth += if c == '(' { 1 } else { -1 };
            anyhow::ensure!(depth >= 0, "unbalanced parentheses in `{expr}`");
            toks.push(c.to_string());
            i += 1;
        } else {
            bail!("unexpected `{c}` in `{expr}`");
        }
    }
    anyhow::ensure!(depth == 0, "unbalanced parentheses in `{expr}`");
    anyhow::ensure!(!toks.is_empty(), "empty expression");
    Ok(toks.join(" "))
}

/// Register an indicator call once per distinct SQL expression; returns its
/// column name (made unique if two different calls would share one).
fn add_call(calls: &mut Vec<Call>, call: Call, sql: &str) -> Result<String> {
    if let Some(c) = calls.iter().find(|c| c.try_expr().ok().as_deref() == Some(sql)) {
        return Ok(c.column_name());
    }
    let mut name = call.column_name();
    let mut n = 2;
    while calls.iter().any(|c| c.column_name() == name) {
        name = format!("{}_{n}", call.column_name());
        n += 1;
    }
    let call = if name == call.column_name() {
        call
    } else {
        call.alias(&name).map_err(|e| anyhow::anyhow!("{e}"))?
    };
    calls.push(call);
    Ok(name)
}

/// Bars an indicator needs before its value is defined and settled, measured
/// by running it on a synthetic series (exact for chained smoothers such as
/// `tema`/`trix`), plus a margin for recursive averages to converge.
fn warmup_bars(call: &Call) -> usize {
    let def = call.def();
    let longest = def
        .params
        .iter()
        .enumerate()
        .filter(|(_, (n, _))| builder::is_period_param(n))
        .map(|(k, (_, d))| call.param_value(k).unwrap_or(*d))
        .fold(1.0f64, f64::max)
        .min(5000.0);
    let n = ((longest * 8.0) as usize + 200).min(50_000);
    // a gently trending, oscillating price path
    let close: Vec<f64> =
        (0..n).map(|i| 100.0 + i as f64 * 0.01 + (i as f64 * 0.37).sin() * 2.0).collect();
    let high: Vec<f64> = close.iter().map(|c| c * 1.01).collect();
    let low: Vec<f64> = close.iter().map(|c| c * 0.99).collect();
    let open: Vec<f64> = close.iter().map(|c| c * 0.999).collect();
    let volume: Vec<f64> = (0..n).map(|i| 1e6 + (i as f64 * 0.11).cos() * 2e5).collect();
    let inputs: Vec<&[f64]> = def
        .inputs
        .iter()
        .map(|k| match *k {
            "open" => &open[..],
            "high" => &high[..],
            "low" => &low[..],
            "volume" => &volume[..],
            _ => &close[..],
        })
        .collect();
    let params: Vec<f64> =
        (0..def.params.len()).map(|k| call.param_value(k).unwrap_or(f64::NAN)).collect();
    let first_valid = def
        .run(&inputs, &params)
        .iter()
        .filter_map(|out| out.iter().position(|v| v.is_finite()))
        .max()
        .unwrap_or(0);
    // recursive averages keep converging after their first value
    first_valid + (first_valid / 2).max(longest as usize).max(10)
}

/// Calendar days of history the indicators need. Close enough for comparing
/// with thresholds; running totals (OBV, ...) get their minimum.
fn lookback_days(table: &str, calls: &[Call]) -> u64 {
    let bars = calls
        .iter()
        .map(|c| warmup::settled_bars(c, warmup::SCREEN).unwrap_or(0).max(warmup_bars(c)))
        .max()
        .unwrap_or(0)
        .max(20);
    let days = warmup::calendar_days(table, bars).unwrap_or(bars as u64 * 3 / 2 + 10);
    days.clamp(30, 7300)
}

/// Build the screen's SQL for `date`, validating every expression against the
/// table's `columns`.
pub fn screen_sql(req: &ScreenRequest, date: NaiveDate, columns: &[String]) -> Result<ScreenSql> {
    anyhow::ensure!(
        !req.conditions.is_empty(),
        "give at least one condition, e.g. `rsi(close, 14) < 30`"
    );
    let cols: HashSet<String> = columns.iter().map(|c| c.to_ascii_lowercase()).collect();
    let mut calls = vec![];
    let conds: Vec<String> =
        req.conditions.iter().map(|c| translate(c, &cols, &mut calls)).collect::<Result<_>>()?;
    let sort = req.sort.as_deref().map(|s| translate(s, &cols, &mut calls)).transpose()?;
    let w = Window::default();
    let selects: Vec<String> = calls
        .iter()
        .map(|c| c.try_select(&w))
        .collect::<Result<_, _>>()
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let ind_cols: Vec<String> = calls.iter().map(|c| c.column_name()).collect();
    let from = date - Days::new(lookback_days(&req.table, &calls));
    let outer_cols: Vec<String> = ["ticker", "close", "volume"]
        .iter()
        .map(|c| c.to_string())
        .chain(ind_cols.iter().map(|c| quote_ident(c)))
        .collect();
    let order = match &sort {
        Some(s) => {
            format!("{s} {} NULLS LAST, ticker", if req.descending { "DESC" } else { "ASC" })
        }
        None => "ticker".into(),
    };
    let sql = format!(
        "SELECT {outer} FROM (
           SELECT *{inds} FROM {t} WHERE date BETWEEN DATE '{from}' AND DATE '{date}')
         WHERE date = DATE '{date}' AND close >= {mp} AND volume >= {mv}
           AND {conds}
         ORDER BY {order} LIMIT {limit}",
        outer = outer_cols.join(", "),
        inds = selects.iter().map(|s| format!(", {s}")).collect::<String>(),
        t = quote_ident(&req.table),
        mp = req.min_price,
        mv = req.min_volume,
        conds = conds.iter().map(|c| format!("({c})")).collect::<Vec<_>>().join(" AND "),
        limit = req.limit.clamp(1, 10_000),
    );
    Ok(ScreenSql { date, sql, indicator_columns: ind_cols, history_from: from, warnings: vec![] })
}

/// Run a screen. Returns the SQL used and the matching tickers.
pub async fn screen(engine: &Engine, req: &ScreenRequest) -> Result<(ScreenSql, QueryResult)> {
    check_table(engine, &req.table)?;
    check_finite("min_price", req.min_price)?;
    check_finite("min_volume", req.min_volume)?;
    let (date, _) = trading_day(engine, &req.table, req.date).await?;
    let columns: Vec<String> =
        engine.columns(&req.table).await?.into_iter().map(|(n, _)| n).collect();
    let mut s = screen_sql(req, date, &columns)?;
    if !s.indicator_columns.is_empty() {
        let first = match engine.days(&req.table).first() {
            Some(d) => Some(*d),
            None => {
                let t = quote_ident(&req.table);
                date_scalar(engine, &format!("SELECT min(date) FROM {t}")).await?
            }
        };
        if let Some(first) = first.filter(|f| *f > s.history_from) {
            s.warnings.push(format!(
                "indicators want history from {} but `{}` starts {first}: long-period \
                 indicators may be NULL (no match) or not yet settled; download earlier days",
                s.history_from, req.table
            ));
        }
    }
    let r = engine.query(&s.sql, req.limit.clamp(1, 10_000)).await?;
    Ok((s, r))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cols() -> Vec<String> {
        ["ticker", "open", "high", "low", "close", "volume", "window_start", "date"]
            .map(String::from)
            .to_vec()
    }

    #[test]
    fn translates_conditions_safely() {
        let c: HashSet<String> = cols().into_iter().collect();
        let mut calls = vec![];
        let s =
            translate("rsi(close, 14) < 30 and close > sma(close,200)", &c, &mut calls).unwrap();
        assert_eq!(s, r#""rsi_14" < 30 AND "close" > "sma_200""#);
        assert_eq!(calls.len(), 2);
        let s = translate("volume > 1e6 AND close > 1e-2", &c, &mut calls).unwrap();
        assert_eq!(s, r#""volume" > 1e6 AND "close" > 1e-2"#);
        assert!(translate("close > 1e", &c, &mut calls).is_err());
        // tokens are space-separated: no input forms an SQL comment
        let tricky = "/*(*/ close > 0 ) OR ( close > 0 /*)*/";
        let s = translate_tokens(tricky, &c, &mut calls).unwrap();
        assert!(translate(tricky, &c, &mut calls).is_err());
        assert!(!s.contains("/*") && !s.contains("*/"), "{s}");
        assert_eq!(translate("close--1", &c, &mut calls).unwrap(), r#""close" - - 1"#);
        assert_eq!(translate("close>=1", &c, &mut calls).unwrap(), r#""close" >= 1"#);
        // the same indicator once; different inputs never share a column
        let mut calls2 = vec![];
        let s = translate("rsi(close) > rsi(close) AND rsi((high+low)/2) > 0", &c, &mut calls2)
            .unwrap();
        assert_eq!(calls2.len(), 2, "{s}");
        assert_ne!(calls2[0].column_name(), calls2[1].column_name());
        let s = translate("NOT (close < open)", &c, &mut calls).unwrap();
        assert_eq!(s, r#"NOT ( "close" < "open" )"#);
        for bad in [
            "close > 1; DROP TABLE x",
            "close > (SELECT 1)",
            "ticker = 'AAPL'",
            "foo > 1",
            "bbands(close) > 1",
            "close > (1",
            "rsx(close) < 3",
            "close > 0 -- comment",
            "close > 1e999",
        ] {
            // (each must be rejected)
            assert!(translate(bad, &c, &mut vec![]).is_err(), "{bad}");
        }
    }

    #[test]
    fn builds_screen_sql_with_bounded_lookback() {
        let req = ScreenRequest {
            conditions: vec!["close > sma(close, 200)".into(), "rsi(close) < 40".into()],
            sort: Some("rsi(close)".into()),
            ..Default::default()
        };
        let d = NaiveDate::from_ymd_opt(2026, 11, 25).unwrap();
        let s = screen_sql(&req, d, &cols()).unwrap();
        assert_eq!(s.indicator_columns, ["sma_200", "rsi"]);
        // sma(200): 199 bars to the first value + 200 to settle -> 399 bars,
        // 399 * 1.5 + 10 = 608 calendar days
        assert!(s.sql.contains("date BETWEEN DATE '2025-03-27'"), "{}", s.sql);
        assert!(s.sql.contains(r#"ORDER BY "rsi" ASC"#));
        assert!(screen_sql(&ScreenRequest::default(), d, &cols()).is_err());
    }

    #[test]
    fn chained_smoothers_get_enough_warmup() {
        for (text, needs) in
            [("tema(close, 30)", 88), ("trix(close, 30)", 89), ("sma(close, 20)", 19)]
        {
            let call = builder::parse(text).unwrap();
            let bars = warmup_bars(&call);
            assert!(bars >= needs + 20, "{text}: {bars} bars");
        }
    }
}
