//! Context for agents: short server instructions plus richer MCP resources.
//!
//! Resources:
//! - `massive://guide`       how to use the server well (workflow, conventions, examples)
//! - `massive://schema`      live tables, columns and date coverage
//! - `massive://indicators`  full indicator catalog with SQL signatures

use massive_core::Engine;
use massive_ta::sql::functions;

pub const URI_GUIDE: &str = "massive://guide";
pub const URI_SCHEMA: &str = "massive://schema";
pub const URI_INDICATORS: &str = "massive://indicators";

/// Sent at initialize; kept short (resources hold the detail).
pub fn instructions() -> String {
    format!(
        "Local market-data lake (Massive / Polygon.io flat files) queried with DataFusion SQL, \
plus {} technical indicators.\n\
Workflow: list_datasets -> (find_gaps / sync_plan / sync_start to download or backfill) -> \
get_bars with structured indicator specs, or query with SQL.\n\
Rules: always filter on `date` (DATE partition column); timestamps are UTC; prices are \
unadjusted; indicators are window functions computed per ticker in time order.\n\
Read resource {URI_GUIDE} for conventions and examples, {URI_INDICATORS} for the catalog.",
        massive_ta::registry().len()
    )
}

pub fn guide() -> String {
    r#"# massive MCP guide

## Data model
- One table per dataset, e.g. `stocks_day`, `stocks_minute`, `stocks_trades`,
  `options_day`, `crypto_minute`, `forex_minute`, `indices_day`,
  `us_futures_cme_minute_aggs` (see list_datasets).
- Aggregate tables: ticker, volume, open, close, high, low, window_start
  (Timestamp ns UTC), transactions, plus partition columns year, month, date (DATE).
- Day bars have window_start at 05:00 UTC (midnight US/Eastern).
- Options tickers look like `O:SPY250117C00500000`; crypto `X:BTCUSD`; forex `C:EURUSD`; indices `I:SPX`.
- Prices are unadjusted for splits/dividends.

## Performance
- ALWAYS filter on `date` (e.g. `date >= DATE '2025-01-01'`): it prunes whole files.
- Filter `ticker` early; files are sorted by (ticker, window_start) and have ticker bloom filters.
- Aggregate in SQL instead of returning raw rows. Results are capped (max_rows); use `export`
  for full results (written as a file whose path is returned).

## Indicators
Two ways:
1. get_bars with structured specs (preferred, validated):
   {"table":"stocks_day","tickers":["AAPL"],"from":"2025-01-01",
    "indicators":[{"name":"rsi","params":{"period":14}},
                  {"name":"bbands","params":{"period":20},"outputs":["upper","lower"]},
                  {"name":"atr","params":{"period":14}}]}
2. SQL window functions:
   SELECT ticker, window_start, close,
          rsi(close, 14)          OVER w AS rsi14,
          bbands_upper(close, 20) OVER w AS bb_up,   -- multi-output: <name>_<output>
          atr(high, low, close, 14) OVER w AS atr14
   FROM stocks_day
   WHERE ticker = 'AAPL' AND date >= DATE '2024-01-01'
   WINDOW w AS (PARTITION BY ticker ORDER BY window_start)
   Arguments: series inputs first (columns or arithmetic like (high+low)/2), then numeric
   parameters in order (omit trailing ones for defaults). Use build_indicator_sql to get
   exact expressions, describe_indicator for inputs/params/outputs.
- Indicators need warm-up history: filter the date range in an OUTER query (get_bars does this).
- Candlestick patterns (cdl*) return 100 (bullish), -100 (bearish) or 0.
- compute_indicator runs any indicator on arrays you pass in (no table needed).

## Downloading / backfilling
- list_remote_datasets: what exists upstream.
- find_gaps: missing days per local table (holes and the tail up to today).
- sync_plan (dry run) -> sync_start (background job) -> sync_status.
- backfill_start: fill every gap in local tables (or chosen ones) in the background.
- Downloads are capped by config (mcp.max_sync_gb) and may be disabled (mcp.allow_sync).
- Flat files for a trading day appear ~11:00 ET the next day.
"#
    .to_string()
}

pub async fn schema(engine: &Engine) -> String {
    let mut out = String::from("# Local tables\n\n");
    match engine.tables().await {
        Ok(tables) if !tables.is_empty() => {
            for t in tables {
                let c = &t.coverage;
                out.push_str(&format!(
                    "## {}\nfiles: {}, rows: {}, dates: {} .. {}\n",
                    t.name,
                    c.files,
                    c.rows,
                    c.first_date.map(|d| d.to_string()).unwrap_or_else(|| "-".into()),
                    c.last_date.map(|d| d.to_string()).unwrap_or_else(|| "-".into()),
                ));
                for (n, ty) in &t.columns {
                    out.push_str(&format!("- {n}: {ty}\n"));
                }
                out.push('\n');
            }
        }
        Ok(_) => out.push_str("(no local data yet; see find_gaps / sync_start)\n"),
        Err(e) => out.push_str(&format!("(error reading tables: {e:#})\n")),
    }
    out
}

pub fn indicators_catalog() -> String {
    let mut out = String::from(
        "# Indicator SQL functions\n\n\
         Use as `<fn>(inputs..., params...) OVER (PARTITION BY ticker ORDER BY window_start)`.\n\
         Inputs: open/high/low/close/volume, values (any series), a/b (two series).\n\n",
    );
    let mut fs = functions();
    fs.sort_by_key(|f| (f.def.group, f.sql_name()));
    for f in fs {
        out.push_str(&format!("- [{}] {} — {}\n", f.def.group, f.signature(), f.def.description));
    }
    out
}
