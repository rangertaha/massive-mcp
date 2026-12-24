//! Whole-market and multi-ticker analysis: `market_overview`, `screen`,
//! `analyze_tickers`.

use massive_core::analysis::{self, AnalyzeRequest};
use massive_core::screens::{self, MarketRequest, ScreenRequest};
use rmcp::handler::server::common::schema_for_output;
use rmcp::handler::server::wrapper::{Json, Parameters};
use rmcp::model::CallToolResult;
use rmcp::schemars::{self, JsonSchema};
use rmcp::{tool, tool_router};
use serde::{Deserialize, Serialize};

use super::parse_date;
use crate::server::MassiveServer;
use crate::types::{compact_result, table_summary, Table};

fn err(e: anyhow::Error) -> String {
    massive_core::errors::message(&e)
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct MarketArgs {
    /// Daily aggregate table (default `stocks_day`; also e.g. `crypto_day`).
    pub table: Option<String>,
    /// Day YYYY-MM-DD (default: latest day in the table).
    pub date: Option<String>,
    /// Rows per list (default 10).
    #[schemars(range(min = 1, max = 100))]
    pub top: Option<usize>,
    /// Ignore tickers closing below this price (default 1).
    pub min_price: Option<f64>,
    /// Ignore tickers trading less than this volume (default 100000).
    pub min_volume: Option<f64>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct MarketOutput {
    pub table: String,
    pub date: String,
    /// Trading day the changes are measured against.
    pub prev_date: String,
    /// Things that may make the lists misleading (e.g. missing days).
    pub warnings: Vec<String>,
    /// Columns: ticker, close, change_pct (vs previous close), volume,
    /// dollar_volume_m (close*volume in $M), rel_volume (vs prior 20-day avg).
    pub gainers: Table,
    pub losers: Table,
    /// By dollar volume.
    pub most_active: Table,
    /// By volume relative to the prior 20-day average.
    pub unusual_volume: Table,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ScreenArgs {
    /// Conditions that must ALL hold on the screened day. Each may use the
    /// table's columns, indicator calls (same syntax as list_indicators, e.g.
    /// `rsi(close, 14)`, `macd_histogram(close)`, `sma(close, 200)`), numbers,
    /// arithmetic, comparisons and AND/OR/NOT. Example:
    /// `["rsi(close, 14) < 30", "close > sma(close, 200)"]`.
    #[schemars(length(min = 1, max = 20))]
    pub conditions: Vec<String>,
    /// Daily aggregate table (default `stocks_day`).
    pub table: Option<String>,
    /// Day YYYY-MM-DD (default: latest day in the table).
    pub date: Option<String>,
    /// Sort by a column or indicator expression, e.g. `rsi(close, 14)` (default ticker).
    pub sort: Option<String>,
    pub descending: Option<bool>,
    /// Default 1.
    pub min_price: Option<f64>,
    /// Default 100000.
    pub min_volume: Option<f64>,
    /// Max rows (default and upper limit from config).
    #[schemars(range(min = 1))]
    pub limit: Option<usize>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ScreenOutput {
    pub date: String,
    /// First day read so indicators can warm up.
    pub history_from: String,
    /// Reasons results may be empty or incomplete (e.g. too little history).
    pub warnings: Vec<String>,
    /// Suggestions when nothing matched or the list was cut off.
    pub next_steps: Vec<String>,
    /// The SQL that was executed (adapt it with the query tool).
    pub sql: String,
    /// ticker, close, volume and one column per indicator used.
    pub result: Table,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct AnalyzeArgs {
    /// Tickers, e.g. `["AAPL", "MSFT"]`.
    #[schemars(length(min = 1, max = 50))]
    pub tickers: Vec<String>,
    /// Inclusive start YYYY-MM-DD (default: all local data).
    pub from: Option<String>,
    pub to: Option<String>,
    /// Daily table (default `stocks_day`).
    pub table: Option<String>,
    /// Benchmark ticker for beta (default `SPY`; empty string to skip).
    pub benchmark: Option<String>,
    /// Bars per year for annualizing (default 252; 365 for crypto).
    #[schemars(range(min = 1.0, max = 100000.0))]
    pub periods_per_year: Option<f64>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct TickerStatsOut {
    pub ticker: String,
    pub bars: usize,
    pub first_date: String,
    pub last_date: String,
    pub start_close: f64,
    pub end_close: f64,
    /// Fractions: 0.12 = +12%.
    pub total_return: f64,
    pub annualized_return: Option<f64>,
    /// Annualized standard deviation of daily returns.
    pub volatility: Option<f64>,
    /// Annualized, zero risk-free rate.
    pub sharpe: Option<f64>,
    /// Most negative peak-to-trough fall (e.g. -0.3).
    pub max_drawdown: f64,
    pub max_drawdown_peak: String,
    pub max_drawdown_trough: String,
    pub best_day: Option<String>,
    pub best_day_return: Option<f64>,
    pub worst_day: Option<String>,
    pub worst_day_return: Option<f64>,
    pub beta: Option<f64>,
    /// Days with a split-like move (prices are unadjusted).
    pub possible_splits: Vec<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct AnalyzeOutput {
    pub table: String,
    pub benchmark: Option<String>,
    pub stats: Vec<TickerStatsOut>,
    /// Row/column order of `correlation`.
    pub tickers: Vec<String>,
    /// Correlation of daily returns on common dates.
    pub correlation: Vec<Vec<Option<f64>>>,
    pub notes: Vec<String>,
}

#[tool_router(router = insights_router, vis = "pub(crate)")]
impl MassiveServer {
    #[tool(
        annotations(title = "Market overview", read_only_hint = true, open_world_hint = false),

        description = "Market overview for one day from a daily table: top gainers, losers, most \
        active (dollar volume) and unusual volume (vs 20-day average), with price/volume floors.",
        output_schema = schema_for_output::<MarketOutput>()
    )]
    async fn market_overview(
        &self,
        Parameters(a): Parameters<MarketArgs>,
    ) -> Result<CallToolResult, String> {
        let engine = self.engine().await?;
        let d = MarketRequest::default();
        let req = MarketRequest {
            table: a.table.unwrap_or(d.table),
            date: a.date.as_deref().map(|s| parse_date("date", s)).transpose()?,
            top: a.top.unwrap_or(d.top).clamp(1, 100),
            min_price: a.min_price.unwrap_or(d.min_price),
            min_volume: a.min_volume.unwrap_or(d.min_volume),
        };
        let m = screens::market_overview(&engine, &req).await.map_err(err)?;
        let t = |r| Table::from_result(r).map_err(err);
        let out = MarketOutput {
            table: req.table,
            date: m.date.to_string(),
            prev_date: m.prev_date.to_string(),
            warnings: m.warnings.clone(),
            gainers: t(&m.gainers)?,
            losers: t(&m.losers)?,
            most_active: t(&m.most_active)?,
            unusual_volume: t(&m.unusual_volume)?,
        };
        let mut text = format!("market {} vs {} ({})", out.date, out.prev_date, out.table);
        for w in &out.warnings {
            text.push_str(&format!("\nwarning: {w}"));
        }
        for (name, tb) in [
            ("gainers", &out.gainers),
            ("losers", &out.losers),
            ("most_active", &out.most_active),
            ("unusual_volume", &out.unusual_volume),
        ] {
            text.push_str(&format!("\n\n{name}:\n{}", tb.to_csv()));
        }
        compact_result(&out, &text, None)
    }

    #[tool(
        annotations(title = "Screen the market", read_only_hint = true, open_world_hint = false),

        description = "Screen every ticker of a daily table on one day by conditions over columns \
        and indicators, e.g. [\"rsi(close, 14) < 30\", \"close > sma(close, 200)\"]. Indicators \
        warm up on prior history automatically. Text output is CSV.",
        output_schema = schema_for_output::<ScreenOutput>()
    )]
    async fn screen(
        &self,
        Parameters(a): Parameters<ScreenArgs>,
    ) -> Result<CallToolResult, String> {
        let engine = self.engine().await?;
        let d = ScreenRequest::default();
        let req = ScreenRequest {
            table: a.table.unwrap_or(d.table),
            date: a.date.as_deref().map(|s| parse_date("date", s)).transpose()?,
            conditions: a.conditions,
            min_price: a.min_price.unwrap_or(d.min_price),
            min_volume: a.min_volume.unwrap_or(d.min_volume),
            sort: a.sort,
            descending: a.descending.unwrap_or(false),
            limit: self.row_cap(a.limit),
        };
        let (s, r) = screens::screen(&engine, &req).await.map_err(err)?;
        let result = Table::from_result(&r).map_err(err)?;
        let mut next_steps = vec![];
        if result.row_count == 0 {
            next_steps.push(
                "Nothing matched: loosen a condition, lower min_price/min_volume, or check \
                 an indicator's values with get_bars on a few tickers."
                    .to_string(),
            );
        }
        if result.truncated {
            next_steps.push(
                "More tickers matched than `limit`: add a `sort` to get the strongest first, \
                 or tighten the conditions."
                    .to_string(),
            );
        }
        let out = ScreenOutput {
            date: s.date.to_string(),
            history_from: s.history_from.to_string(),
            warnings: s.warnings,
            next_steps,
            sql: s.sql,
            result,
        };
        let mut text = format!("screen {}: {}", out.date, table_summary(&out.result));
        for w in out.warnings.iter().chain(&out.next_steps) {
            text.push_str(&format!("\nnote: {w}"));
        }
        compact_result(&out, &text, Some(&out.result))
    }

    #[tool(
        annotations(title = "Analyze tickers", read_only_hint = true, open_world_hint = false),
        description = "Performance and risk of tickers over a date range from a daily table: \
        total/annualized return, volatility, Sharpe, max drawdown (with dates), best/worst day, \
        beta vs a benchmark, and the correlation matrix of daily returns. Prices are unadjusted; \
        split-like days are flagged in notes."
    )]
    async fn analyze_tickers(
        &self,
        Parameters(a): Parameters<AnalyzeArgs>,
    ) -> Result<Json<AnalyzeOutput>, String> {
        let engine = self.engine().await?;
        let d = AnalyzeRequest::default();
        let req = AnalyzeRequest {
            table: a.table.unwrap_or(d.table),
            tickers: a.tickers,
            from: a.from.as_deref().map(|s| parse_date("from", s)).transpose()?,
            to: a.to.as_deref().map(|s| parse_date("to", s)).transpose()?,
            benchmark: match a.benchmark {
                Some(b) if b.trim().is_empty() => None,
                Some(b) => Some(b.trim().to_ascii_uppercase()),
                None => d.benchmark,
            },
            periods_per_year: a.periods_per_year.unwrap_or(d.periods_per_year),
        };
        let r = analysis::analyze(&engine, &req).await.map_err(err)?;
        Ok(Json(AnalyzeOutput {
            table: r.table,
            benchmark: r.benchmark,
            stats: r
                .stats
                .into_iter()
                .map(|s| TickerStatsOut {
                    ticker: s.ticker,
                    bars: s.bars,
                    first_date: s.first_date.to_string(),
                    last_date: s.last_date.to_string(),
                    start_close: s.start_close,
                    end_close: s.end_close,
                    total_return: s.total_return,
                    annualized_return: s.annualized_return,
                    volatility: s.volatility,
                    sharpe: s.sharpe,
                    max_drawdown: s.max_drawdown,
                    max_drawdown_peak: s.max_drawdown_peak.to_string(),
                    max_drawdown_trough: s.max_drawdown_trough.to_string(),
                    best_day: s.best_day.map(|x| x.0.to_string()),
                    best_day_return: s.best_day.map(|x| x.1),
                    worst_day: s.worst_day.map(|x| x.0.to_string()),
                    worst_day_return: s.worst_day.map(|x| x.1),
                    beta: s.beta,
                    possible_splits: s.possible_splits.iter().map(|d| d.to_string()).collect(),
                })
                .collect(),
            tickers: r.tickers,
            correlation: r.correlation,
            notes: r.notes,
        }))
    }
}
