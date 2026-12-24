//! Performance and risk statistics for a set of tickers: returns, volatility,
//! Sharpe, max drawdown, beta vs a benchmark, and a correlation matrix of
//! daily returns. Prices are unadjusted, so likely split days are flagged.

use std::collections::{BTreeMap, HashMap};

use anyhow::{Context, Result};
use chrono::NaiveDate;
use datafusion::arrow::array::{Array, Date32Array, Float64Array, StringArray, StringViewArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use serde::Serialize;

use crate::analytics::{quote_ident, sql_str};
use crate::engine::Engine;

#[derive(Debug, Clone)]
pub struct AnalyzeRequest {
    pub table: String,
    pub tickers: Vec<String>,
    pub from: Option<NaiveDate>,
    pub to: Option<NaiveDate>,
    /// Benchmark ticker for beta/correlation (e.g. `SPY`); skipped if absent.
    pub benchmark: Option<String>,
    /// Bars per year for annualization (252 trading days; 365 for crypto).
    pub periods_per_year: f64,
}

impl Default for AnalyzeRequest {
    fn default() -> Self {
        Self {
            table: "stocks_day".into(),
            tickers: vec![],
            from: None,
            to: None,
            benchmark: Some("SPY".into()),
            periods_per_year: 252.0,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct TickerStats {
    pub ticker: String,
    pub bars: usize,
    pub first_date: NaiveDate,
    pub last_date: NaiveDate,
    pub start_close: f64,
    pub end_close: f64,
    /// Fractions (0.12 = +12%).
    pub total_return: f64,
    pub annualized_return: Option<f64>,
    pub volatility: Option<f64>,
    pub sharpe: Option<f64>,
    pub max_drawdown: f64,
    pub max_drawdown_peak: NaiveDate,
    pub max_drawdown_trough: NaiveDate,
    pub best_day: Option<(NaiveDate, f64)>,
    pub worst_day: Option<(NaiveDate, f64)>,
    /// Beta of daily returns vs the benchmark.
    pub beta: Option<f64>,
    /// Days whose move looks like an (unadjusted) stock split.
    pub possible_splits: Vec<NaiveDate>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Analysis {
    pub table: String,
    pub benchmark: Option<String>,
    pub stats: Vec<TickerStats>,
    /// Tickers in matrix order.
    pub tickers: Vec<String>,
    /// Pairwise correlation of daily returns (on common dates).
    pub correlation: Vec<Vec<Option<f64>>>,
    pub notes: Vec<String>,
}

type Series = Vec<(NaiveDate, f64)>;

fn strings(a: &dyn Array) -> Result<Vec<String>> {
    if let Some(s) = a.as_any().downcast_ref::<StringViewArray>() {
        return Ok((0..s.len()).map(|i| s.value(i).to_string()).collect());
    }
    let s = cast(a, &DataType::Utf8)?;
    let s = s.as_any().downcast_ref::<StringArray>().context("ticker column")?;
    Ok((0..s.len()).map(|i| s.value(i).to_string()).collect())
}

/// Close series per ticker, ordered by time.
async fn load(
    engine: &Engine,
    req: &AnalyzeRequest,
    tickers: &[String],
) -> Result<HashMap<String, Series>> {
    let mut wh = vec![format!(
        "ticker IN ({})",
        tickers.iter().map(|t| sql_str(t)).collect::<Vec<_>>().join(", ")
    )];
    if let Some(f) = req.from {
        wh.push(format!("date >= DATE '{f}'"));
    }
    if let Some(t) = req.to {
        wh.push(format!("date <= DATE '{t}'"));
    }
    let sql = format!(
        "SELECT ticker, date, CAST(close AS DOUBLE) AS close FROM {} WHERE {} AND close > 0 ORDER BY ticker, window_start",
        quote_ident(&req.table),
        wh.join(" AND ")
    );
    // one row per bar: bound it (a daily table over decades for 51 tickers
    // is ~0.5M rows; this stops e.g. minute tables from filling memory)
    const MAX_BARS: usize = 5_000_000;
    let r = engine.query(&sql, MAX_BARS).await?;
    anyhow::ensure!(
        !r.truncated,
        "more than {MAX_BARS} bars: use a daily table or a shorter date range"
    );
    let mut out: HashMap<String, Series> = HashMap::new();
    for b in &r.batches {
        let t = strings(b.column(0).as_ref())?;
        let d = b.column(1).as_any().downcast_ref::<Date32Array>().context("date column")?;
        let c = b.column(2).as_any().downcast_ref::<Float64Array>().context("close column")?;
        for (i, ticker) in t.into_iter().enumerate() {
            if let (Some(date), false) = (d.value_as_date(i), c.is_null(i)) {
                out.entry(ticker).or_default().push((date, c.value(i)));
            }
        }
    }
    Ok(out)
}

fn returns(s: &Series) -> Vec<(NaiveDate, f64)> {
    s.windows(2).map(|w| (w[1].0, w[1].1 / w[0].1 - 1.0)).collect()
}

fn mean(x: &[f64]) -> f64 {
    x.iter().sum::<f64>() / x.len() as f64
}

/// Sample standard deviation.
fn stdev(x: &[f64]) -> Option<f64> {
    if x.len() < 2 {
        return None;
    }
    let m = mean(x);
    Some((x.iter().map(|v| (v - m).powi(2)).sum::<f64>() / (x.len() - 1) as f64).sqrt())
}

/// Correlation and beta (of `a` on `b`) over common dates.
fn corr_beta(a: &[(NaiveDate, f64)], b: &[(NaiveDate, f64)]) -> (Option<f64>, Option<f64>) {
    let bm: BTreeMap<NaiveDate, f64> = b.iter().copied().collect();
    let pairs: Vec<(f64, f64)> =
        a.iter().filter_map(|(d, x)| bm.get(d).map(|y| (*x, *y))).collect();
    if pairs.len() < 3 {
        return (None, None);
    }
    let (xs, ys): (Vec<f64>, Vec<f64>) = pairs.into_iter().unzip();
    let (mx, my) = (mean(&xs), mean(&ys));
    let cov = xs.iter().zip(&ys).map(|(x, y)| (x - mx) * (y - my)).sum::<f64>();
    let vx = xs.iter().map(|x| (x - mx).powi(2)).sum::<f64>();
    let vy = ys.iter().map(|y| (y - my).powi(2)).sum::<f64>();
    let corr = (vx > 0.0 && vy > 0.0).then(|| cov / (vx * vy).sqrt());
    let beta = (vy > 0.0).then(|| cov / vy);
    (corr, beta)
}

/// A daily move close to a common split ratio (2:1, 3:1, 1:10, ...).
fn looks_like_split(ret: f64) -> bool {
    let ratio = 1.0 + ret;
    if ratio <= 0.0 || (0.6..1.6).contains(&ratio) {
        return false;
    }
    let r = if ratio < 1.0 { 1.0 / ratio } else { ratio };
    [2.0, 3.0, 4.0, 5.0, 8.0, 10.0, 15.0, 20.0, 1.5].iter().any(|s| ((r - s) / s).abs() < 0.03)
}

fn stats_for(ticker: &str, s: &Series, ppy: f64) -> Option<TickerStats> {
    let (first, last) = (s.first()?, s.last()?);
    let rets = returns(s);
    let r: Vec<f64> = rets.iter().map(|x| x.1).collect();
    let total = last.1 / first.1 - 1.0;
    let ann =
        (!r.is_empty() && total > -1.0).then(|| (1.0 + total).powf(ppy / r.len() as f64) - 1.0);
    let vol = stdev(&r).map(|sd| sd * ppy.sqrt());
    let sharpe = stdev(&r).filter(|sd| *sd > 0.0).map(|sd| mean(&r) / sd * ppy.sqrt());
    let (mut peak, mut peak_date) = (first.1, first.0);
    let (mut mdd, mut mdd_peak, mut mdd_trough) = (0.0, first.0, first.0);
    for (d, c) in s {
        if *c > peak {
            peak = *c;
            peak_date = *d;
        }
        let dd = c / peak - 1.0;
        if dd < mdd {
            mdd = dd;
            mdd_peak = peak_date;
            mdd_trough = *d;
        }
    }
    let best = rets.iter().copied().max_by(|a, b| a.1.total_cmp(&b.1));
    let worst = rets.iter().copied().min_by(|a, b| a.1.total_cmp(&b.1));
    Some(TickerStats {
        ticker: ticker.into(),
        bars: s.len(),
        first_date: first.0,
        last_date: last.0,
        start_close: first.1,
        end_close: last.1,
        total_return: total,
        annualized_return: ann,
        volatility: vol,
        sharpe,
        max_drawdown: mdd,
        max_drawdown_peak: mdd_peak,
        max_drawdown_trough: mdd_trough,
        best_day: best,
        worst_day: worst,
        beta: None,
        possible_splits: rets.iter().filter(|x| looks_like_split(x.1)).map(|x| x.0).collect(),
    })
}

pub async fn analyze(engine: &Engine, req: &AnalyzeRequest) -> Result<Analysis> {
    anyhow::ensure!(
        engine.table_names().contains(&req.table),
        "unknown table `{}`; available: {}",
        req.table,
        engine.table_names().join(", ")
    );
    anyhow::ensure!(!req.tickers.is_empty(), "give at least one ticker");
    anyhow::ensure!(req.tickers.len() <= 50, "at most 50 tickers");
    anyhow::ensure!(
        req.periods_per_year.is_finite() && req.periods_per_year > 0.0,
        "periods_per_year must be > 0 (252 for stocks, 365 for crypto)"
    );
    use crate::input::{candidates, split_tickers};
    let mut wanted: Vec<Vec<String>> = vec![];
    for t in split_tickers(&req.tickers) {
        let c = candidates(&req.table, t);
        if !c.is_empty() && !wanted.contains(&c) {
            wanted.push(c);
        }
    }
    anyhow::ensure!(!wanted.is_empty(), "give at least one ticker");
    let bench_names = req.benchmark.as_ref().map(|b| candidates(&req.table, b)).unwrap_or_default();
    let mut all: Vec<String> = wanted.iter().flatten().chain(&bench_names).cloned().collect();
    all.sort();
    all.dedup();
    let series = load(engine, req, &all).await?;
    // of the names a ticker may have, the one with data
    let pick = |c: &Vec<String>| c.iter().find(|t| series.contains_key(*t)).or(c.first()).cloned();
    let tickers: Vec<String> = wanted.iter().filter_map(pick).collect();
    let benchmark = pick(&bench_names);
    let mut notes = vec![];
    let bench = benchmark.as_ref().and_then(|b| series.get(b).map(returns));
    if let (Some(b), None) = (&benchmark, &bench) {
        notes.push(format!("benchmark {b} not found in {}: no beta", req.table));
    }
    let mut stats = vec![];
    let mut rets: Vec<Vec<(NaiveDate, f64)>> = vec![];
    let mut found = vec![];
    for t in &tickers {
        let Some(s) = series.get(t) else {
            notes.push(format!("{t}: no data in range"));
            continue;
        };
        let Some(mut st) = stats_for(t, s, req.periods_per_year) else { continue };
        let r = returns(s);
        if let Some(b) = &bench {
            st.beta = corr_beta(&r, b).1;
        }
        if !st.possible_splits.is_empty() {
            notes.push(format!(
                "{t}: move on {} looks like a stock split; prices are unadjusted, so returns around it are distorted (the `splits` table has the ratio)",
                st.possible_splits.iter().map(|d| d.to_string()).collect::<Vec<_>>().join(", ")
            ));
        }
        stats.push(st);
        rets.push(r);
        found.push(t.clone());
    }
    if stats.is_empty() {
        let days = engine.days(&req.table);
        let covers = match (days.first(), days.last()) {
            (Some(a), Some(b)) => format!("it covers {a} to {b}"),
            _ => "it is empty".into(),
        };
        anyhow::bail!("no data for {} in `{}`; {covers}", tickers.join(", "), req.table);
    }
    let correlation = rets
        .iter()
        .enumerate()
        .map(|(i, a)| {
            rets.iter()
                .enumerate()
                .map(|(j, b)| if i == j { Some(1.0) } else { corr_beta(a, b).0 })
                .collect()
        })
        .collect();
    Ok(Analysis {
        table: req.table.clone(),
        benchmark: benchmark.filter(|_| bench.is_some()),
        stats,
        tickers: found,
        correlation,
        notes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(n: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(2025, 1, n).unwrap()
    }

    #[test]
    fn stats_on_a_known_series() {
        // 100 -> 110 -> 99 -> 121: total +21%, max drawdown 110 -> 99 = -10%
        let s: Series = vec![(d(1), 100.0), (d(2), 110.0), (d(3), 99.0), (d(4), 121.0)];
        let st = stats_for("X", &s, 252.0).unwrap();
        assert!((st.total_return - 0.21).abs() < 1e-12);
        assert!((st.max_drawdown + 0.1).abs() < 1e-12);
        assert_eq!((st.max_drawdown_peak, st.max_drawdown_trough), (d(2), d(3)));
        assert_eq!(st.best_day.unwrap().0, d(4));
        assert_eq!(st.worst_day.unwrap().0, d(3));
        assert!(st.volatility.unwrap() > 0.0);
    }

    #[test]
    fn correlation_and_beta() {
        let a: Vec<(NaiveDate, f64)> =
            (1..=10).map(|i| (d(i), (i as f64 * 0.7).sin() * 0.01)).collect();
        let b2: Vec<(NaiveDate, f64)> = a.iter().map(|(d, x)| (*d, 2.0 * x)).collect();
        let (corr, beta) = corr_beta(&b2, &a);
        assert!((corr.unwrap() - 1.0).abs() < 1e-12);
        assert!((beta.unwrap() - 2.0).abs() < 1e-12);
    }

    #[test]
    fn split_detection() {
        assert!(looks_like_split(-0.5)); // 2:1 split
        assert!(looks_like_split(-0.9)); // 10:1
        assert!(looks_like_split(9.0)); // 1:10 reverse split
        assert!(!looks_like_split(-0.12));
        assert!(!looks_like_split(0.35));
    }
}
