//! Context for agents: short server instructions plus richer MCP resources.
//!
//! Resources:
//! - `massive://guide`       how to use the server well (workflow, conventions, examples)
//! - `massive://schema`      live tables, columns and date coverage
//! - `massive://indicators`  full indicator catalog with SQL signatures
//! - `massive://functions`   SQL functions for statistics, matrices, calculus, text, models
//! - `massive://recipes`     complete, tested queries by task
//! - `massive://access`      what the user's Massive plan includes (cached probe)
//! - `massive://table/{name}` one table: columns, coverage, sample rows (template)
//!
//! The initialize instructions also carry a live snapshot (tables, date
//! ranges, plan access, what the agent may download), so an agent can act
//! without first listing anything.

use massive_core::access::{self, Access};
use massive_core::analytics::quote_ident;
use massive_core::{Config, Engine};
use massive_ta::sql::functions;

pub const URI_GUIDE: &str = "massive://guide";
pub const URI_SCHEMA: &str = "massive://schema";
pub const URI_INDICATORS: &str = "massive://indicators";
pub const URI_ACCESS: &str = "massive://access";
pub const URI_FUNCTIONS: &str = "massive://functions";
pub const URI_RECIPES: &str = "massive://recipes";

/// Tested example queries, by task.
pub const RECIPES: &str = include_str!("recipes.md");
pub const URI_TABLE_PREFIX: &str = "massive://table/";
pub const URI_TABLE_TEMPLATE: &str = "massive://table/{name}";

/// Live state at connect time, appended to the instructions (kept short).
/// Lake summary for the instructions sent at connect. Read from the
/// manifest only (fast even for a bucket) and given a few seconds at most:
/// the client's connect handshake must never wait on storage.
pub async fn snapshot(lake: &massive_core::lake::Lake, cfg: &Config) -> String {
    let mut out = String::from("\nState at connect (call list_datasets for live numbers):\n");
    out.push_str(&format!(
        "- lake: {} ({})\n",
        lake.location(),
        if lake.is_remote() { "cloud bucket" } else { "local directory" }
    ));
    let l2 = lake.clone();
    let manifest = tokio::time::timeout(
        std::time::Duration::from_secs(8),
        tokio::task::spawn_blocking(move || l2.load_manifest()),
    )
    .await;
    match manifest {
        Ok(Ok(Ok(m))) if !m.tables.is_empty() => {
            for t in m.tables.keys().take(30) {
                let c = m.coverage(t);
                let range = match (c.first_date, c.last_date) {
                    (Some(a), Some(b)) => format!("{a}..{b}"),
                    _ => "-".into(),
                };
                out.push_str(&format!("- {t}: {range}, {} days, {} rows\n", c.files, c.rows));
            }
            if m.tables.len() > 30 {
                out.push_str(&format!("- ... {} more tables\n", m.tables.len() - 30));
            }
        }
        Ok(Ok(Ok(_))) => out.push_str("- no local data yet (find_gaps / sync_plan / sync_start)\n"),
        Ok(Ok(Err(e))) => out.push_str(&format!("- tables unavailable: {e:#}\n")),
        _ => out.push_str("- (storage slow to answer; call list_datasets)\n"),
    }
    match access::load(lake) {
        Some(r) => {
            // compact: `us_futures_cme/{quotes,trades}`, grouped by start date
            fn group<'a>(names: impl Iterator<Item = &'a str>) -> String {
                let mut by_root: std::collections::BTreeMap<&str, Vec<&str>> = Default::default();
                for n in names {
                    let (root, kind) = n.split_once('/').unwrap_or((n, ""));
                    by_root.entry(root).or_default().push(kind.trim_end_matches("_v1"));
                }
                by_root
                    .iter()
                    .map(|(root, k)| {
                        if k.len() == 1 {
                            format!("{root}/{}", k[0])
                        } else {
                            format!("{root}/{{{}}}", k.join(","))
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(", ")
            }
            let none = group(
                r.datasets
                    .iter()
                    .filter(|d| matches!(d.access, Access::None))
                    .map(|d| d.prefix.as_str()),
            );
            let mut by_date: std::collections::BTreeMap<String, Vec<&str>> = Default::default();
            for d in &r.datasets {
                if let Access::Window { first_readable, .. } = &d.access {
                    by_date.entry(first_readable.to_string()).or_default().push(d.prefix.as_str());
                }
            }
            let limited: Vec<String> = by_date
                .iter()
                .map(|(date, names)| format!("from {date}: {}", group(names.iter().copied())))
                .collect();
            out.push_str(&format!(
                "Plan access (checked {}; details {URI_ACCESS}): not in plan: {}. Limited history: {}.\n",
                r.checked_at.format("%Y-%m-%d"),
                if none.is_empty() { "none".to_string() } else { none },
                if limited.is_empty() { "none".to_string() } else { limited.join("; ") },
            ));
        }
        None => out.push_str("Plan access: unknown (doctor with probe_access=true checks it).\n"),
    }
    let m = &cfg.mcp;
    out.push_str(&if m.allow_sync {
        format!(
            "Downloads: allowed, up to {} GiB per request across running jobs{}{}.\n",
            m.max_sync_gb,
            if m.allow_tick_data { "" } else { "; tick data (trades/quotes) not allowed" },
            if m.sync_allowlist.is_empty() {
                String::new()
            } else {
                format!("; only {}", m.sync_allowlist.join(", "))
            }
        )
    } else {
        "Downloads: disabled for agents (mcp.allow_sync = false); ask the user to run `massive sync`.\n"
            .to_string()
    });
    out.push_str(&format!("Row cap per result: {}.\n", cfg.query.max_rows));
    out
}

/// `massive://access`: the cached plan-access probe.
pub fn access_markdown(engine: &Engine) -> String {
    let Some(r) = access::load(engine.lake()) else {
        return "# Plan access\n\nUnknown: call the `doctor` tool with `probe_access: true` \
                (about 10 s) to check which datasets and date ranges the plan includes.\n"
            .into();
    };
    let mut out = format!(
        "# Plan access\n\nChecked {}. History windows roll forward daily; sync plans skip \
         days outside them (`outside_plan`).\n\n| dataset | access | from |\n|---|---|---|\n",
        r.checked_at.format("%Y-%m-%d %H:%M UTC")
    );
    for d in &r.datasets {
        let (kind, from) = match &d.access {
            Access::Full => ("full", d.first_file.map(|x| x.to_string()).unwrap_or_default()),
            Access::Window { first_readable, .. } => ("limited", first_readable.to_string()),
            Access::None => ("not in plan", String::new()),
            Access::Empty => ("empty", String::new()),
            Access::Unknown { error } => ("unknown", error.clone()),
        };
        out.push_str(&format!("| {} | {kind} | {from} |\n", d.prefix));
    }
    out
}

/// `massive://table/{name}`: columns, coverage and a few sample rows.
pub async fn table_markdown(engine: &Engine, name: &str) -> Result<String, String> {
    if !engine.table_names().iter().any(|t| t == name) {
        return Err(format!(
            "unknown table `{name}`; available: {}",
            engine.table_names().join(", ")
        ));
    }
    let cols = engine.columns(name).await.map_err(|e| massive_core::errors::message(&e))?;
    let cov = engine
        .lake()
        .load_manifest()
        .map(|m| m.coverage(name))
        .map_err(|e| massive_core::errors::message(&e))?;
    let mut out = format!(
        "# {name}\n\n{} days, {} rows, {} .. {}\n\n## Columns\n",
        cov.files,
        cov.rows,
        cov.first_date.map(|d| d.to_string()).unwrap_or_else(|| "-".into()),
        cov.last_date.map(|d| d.to_string()).unwrap_or_else(|| "-".into()),
    );
    for (n, t) in &cols {
        out.push_str(&format!("- {n}: {t}\n"));
    }
    let t = quote_ident(name);
    let day = match engine.days(name).last() {
        Some(d) => format!("DATE '{d}'"),
        None => format!("(SELECT max(date) FROM {t})"),
    };
    let sql = format!("SELECT * FROM {t} WHERE date = {day} LIMIT 5");
    if let Ok(r) = engine.query(&sql, 5).await {
        if let Ok(tb) = crate::types::Table::from_result(&r) {
            out.push_str("\n## Sample (latest day, CSV)\n```csv\n");
            out.push_str(&tb.to_csv());
            out.push_str("```\n");
        }
    }
    Ok(out)
}

/// Sent at initialize; kept short (resources hold the detail).
pub fn instructions() -> String {
    format!(
        "Local market-data lake (Massive / Polygon.io flat files) queried with DataFusion SQL, \
plus {} technical indicators.\n\
Name to symbol: find_tickers. Workflow: list_datasets -> (find_gaps / sync_plan / sync_start to download or backfill) -> \
get_bars with structured indicator specs, or query with SQL. Whole-market: market_overview, \
screen; multi-ticker stats: analyze_tickers. Copy tables to a folder / external drive: \
export_plan -> export_start -> export_status. Live (today's) data: live_status / live_start \
(rows land in the normal tables). Setup/403 problems: doctor; data integrity: verify_lake.\n\
Rules: always filter on `date` (DATE partition column); timestamps are UTC; prices are \
unadjusted; indicators are window functions computed per ticker in time order.\n\
Coverage: stocks, options, indices and futures are US markets only (futures include global \
contracts traded on CME/CBOT/NYMEX/COMEX); crypto and forex are global. There is no \
non-US exchange data (no LSE, TSE, ...): for other markets use US-listed ADRs/ETFs \
(e.g. EWJ, FXI, VGK, TSM), forex pairs or futures, and say that you did. Details in {URI_GUIDE}.\n\
News: table `news` (REST API, since 2016; sync with dataset `news`): one row per article with \
published_utc, title, description, publisher_name, tickers (list: filter with \
array_has(tickers, 'AAPL')) and insights (list of per-ticker sentiment structs).\n\
Analysis in SQL: besides indicators there are {} functions for statistics, hypothesis tests, time \
series, matrices and eigenvalues, calculus, probability, option pricing, 3D, text and sentiment, \
and machine learning. Before writing such a query, read guide {{\"topic\": \"recipes\"}} (complete \
examples) and search guide {{\"topic\": \"functions\", \"search\": \"...\"}}. Models: train_model, \
predict.\n\
Ticker info: table `tickers` (sync with dataset `tickers`): one row per ticker with name, market, \
type, active, primary_exchange; join on ticker, no date filter needed. No sector or market cap.\n\
Prices are unadjusted: tables `splits` and `dividends` (sync the same way, no dates) hold what is \
needed to adjust them, see guide {{\"topic\": \"recipes\", \"search\": \"split\"}}. If they are missing, \
offer to sync them before comparing prices over months.\n\
The guide tool returns the same text as resource {URI_GUIDE}: read it before writing SQL. \
Dates may be YYYY-MM-DD or ages such as 30d, 6m, 1y.\n\
Read resource {URI_GUIDE} for conventions and examples, {URI_INDICATORS} for the catalog, \
{URI_TABLE_TEMPLATE} for one table, {URI_ACCESS} for the plan. Prompts market_brief, \
research_tickers and data_health walk through common tasks.\n\
Every result is structured (structuredContent); tabular ones also come as CSV text. Read \
`warnings` and `next_steps` in results: they explain empty or partial answers.",
        massive_ta::registry().len(),
        massive_core::ml::function_count()
    )
}

/// Recipes with one of the words in them; all without words, or without a match.
pub fn recipes(search: &str) -> String {
    let words: Vec<String> = search.to_lowercase().split_whitespace().map(String::from).collect();
    let mut parts = RECIPES.split("\n## ");
    let intro = parts.next().unwrap_or_default();
    let found: Vec<&str> =
        parts.filter(|p| words.iter().any(|w| p.to_lowercase().contains(w))).collect();
    if found.is_empty() {
        return RECIPES.to_string();
    }
    format!("{intro}\n## {}", found.join("\n## "))
}

pub fn guide() -> String {
    r#"# massive MCP guide

## Coverage (what Massive provides)
| Asset class | Tables (prefix) | Scope |
|---|---|---|
| Stocks | `stocks_*` (`us_stocks_sip`) | US only: consolidated tape of all US exchanges; includes US-listed ADRs and ETFs |
| Options | `options_*` (`us_options_opra`) | US-listed options only (OPRA) |
| Indices | `indices_*` (`us_indices`) | US indices, e.g. `I:SPX`, `I:NDX`, `I:VIX` |
| Futures | `us_futures_{cme,cbot,nymex,comex}_*` | US exchanges, global underlyings: rates, equity index, FX, energy, metals, grains |
| Crypto | `crypto_*` (`global_crypto`) | Global, e.g. `X:BTC-USD` |
| Forex | `forex_*` (`global_forex`) | Global currency pairs, e.g. `C:EUR-USD` |
| News | `news` (REST API, not flat files) | Articles since 2016 with tickers, keywords and per-ticker sentiment (`insights`) |
| Splits, dividends | `splits`, `dividends` (REST API) | Whole history since 1978 / 2000, and announced events; event day in `execution_date` / `ex_dividend_date` |
| Financials | `income_statements`, `balance_sheets`, `cash_flow_statements`, `ratios` (REST API, only in some plans) | US companies; filter statements with `array_has(tickers, 'AAPL')` and `timeframe`; known since `filing_date` |
| Benzinga | `benzinga_news`, `benzinga_ratings`, `benzinga_earnings`, `benzinga_guidance`, ... (add-on) | Analyst ratings, price targets, earnings calendar; day in `event_date` |
| ETF Global | `etf_constituents`, `etf_fund_flows`, `etf_analytics`, `etf_profiles`, `etf_taxonomies` (add-on) | Holdings, flows, scores and fees of ETFs, by day |
| Ticker info | `tickers` (REST API) | Name, type, exchange and status of stock, crypto, forex and index tickers |

- There is NO non-US exchange data: no London, Tokyo, Frankfurt, Hong Kong, Toronto, ...
  listings, and no non-US indices such as FTSE 100, Nikkei 225 or DAX.
- When asked about other markets, do not invent data. Offer US-listed proxies and say so:
  - ADRs: `TSM`, `BABA`, `ASML`, `SONY`, `TM`, `SAP`, `NVO`, `SHEL`, `HSBC`
  - Country/region ETFs: `EWJ` (Japan), `FXI`/`MCHI` (China), `EWG` (Germany),
    `EWU` (UK), `VGK` (Europe), `EEM` (emerging), `INDA` (India), `EWZ` (Brazil)
  - Currency pairs (`C:USD-JPY`) and futures on global underlyings (FX, Brent, gold)
- The user's plan may cover less (see `massive://access`). `list_remote_datasets` is the
  authoritative list of what exists upstream; new datasets appear there automatically.

## Data model
- One table per dataset, e.g. `stocks_day`, `stocks_minute`, `stocks_trades`,
  `options_day`, `crypto_minute`, `forex_minute`, `indices_day`,
  `us_futures_cme_minute_aggs` (see list_datasets).
- Aggregate tables: ticker, volume, open, close, high, low, window_start
  (Timestamp ns UTC), transactions, plus partition columns year, month, date (DATE).
- Day bars: use `date` for the trading day. The time in window_start varies (04:00, 05:00 or
  02:00 UTC), so never match on it or convert it to a day.
- Pairs have a dash: `X:BTC-USD`, not `X:BTCUSD` (get_bars and analyze_tickers accept both; in SQL
  write the dash). Only `news.tickers` has them without a dash.
- Options tickers look like `O:SPY250117C00500000`; crypto `X:BTC-USD`; forex `C:EUR-USD`; indices `I:SPX`.
- Prices are unadjusted for splits/dividends.
- `news` (REST API, articles since 2016): id, published_utc (Timestamp ns UTC), title,
  author, description, article_url, amp_url, image_url, publisher_name,
  publisher_homepage_url, tickers (List<Utf8>), keywords (List<Utf8>), insights
  (List<Struct{ticker, sentiment, sentiment_reasoning}>), partitioned by publication date.
  SELECT published_utc, publisher_name, title FROM news
  WHERE date >= DATE '2025-01-01' AND array_has(tickers, 'AAPL') ORDER BY published_utc;
  Per-ticker sentiment: SELECT x['ticker'], x['sentiment'], count(*) FROM
  (SELECT unnest(insights) AS x FROM news WHERE date >= DATE '2025-01-01') GROUP BY 1, 2;
  Join to prices on ticker and date for news-vs-return studies.
- `tickers` (REST API): one row per ticker, active or delisted: ticker, name, market (stocks,
  crypto, fx, indices), type (CS common stock, ETF, ADRC, PFD, WARRANT, ...; stocks only),
  active, primary_exchange (XNAS, XNYS, ARCX, ...), locale, currency_symbol, currency_name,
  base_currency_symbol, base_currency_name, cik, composite_figi, share_class_figi, source_feed,
  delisted_utc, last_updated_utc. It is a current snapshot, not a history: `date` is the day it
  was fetched, so join on ticker only and do not filter it on `date`.
  No options, futures, sector, market cap or description.
  SELECT s.ticker, t.name, s.close FROM stocks_day s JOIN tickers t ON s.ticker = t.ticker
  WHERE s.date = DATE '2025-06-02' AND t.type = 'CS' ORDER BY s.volume DESC;
  Find a ticker by name: find_tickers {"query":"nvidia"}, or SELECT ticker, name FROM tickers WHERE active AND name ILIKE '%nvidia%';

## Where the data lives
- list_datasets.storage says `local` (a directory) or `cloud` (a bucket, e.g. gs://...).
  A cloud lake is shared: other machines may be syncing into it, so new days can appear
  between calls. Queries always see complete days only.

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

## Matrices, 3D, text, machine learning
- More SQL functions: vec_*, mat_*, eigenvalues, eigenvectors, svd_*, pca_*, cov_matrix, plane_fit,
  surface_fit, sentiment_score, stems, softmax, kmeans, auc, ... Search: guide {"topic":"functions","search":"eigen"}.
  Complete, tested examples by task: guide {"topic":"recipes"}.
  A vector is a list, a matrix a list of rows. Eigenvalues of a return covariance matrix:
  SELECT eigenvalues(cov_matrix(array_agg([a, b]))) FROM (SELECT date,
    max(CASE WHEN ticker='SPY' THEN r END) a, max(CASE WHEN ticker='TLT' THEN r END) b FROM (
    SELECT ticker, date, close/lag(close) OVER (PARTITION BY ticker ORDER BY window_start)-1 r
    FROM stocks_day WHERE ticker IN ('SPY','TLT') AND date >= DATE '2025-01-01') GROUP BY date);
- Models: train_model (linear, logistic, boost, neural, kmeans) learns from a query and saves the
  model; predict applies it to a query, or predict('name', [f1, f2]) in SQL; list_models shows them.
  The last days are kept for testing. A target that looks ahead must come from lead(...); set
  gap_days to the days it looks ahead. Features may only use the past. Report the test metrics, not
  the training metrics, next to the baseline: most models of daily returns are barely better.

## Market views and analysis
- market_overview: gainers, losers, most active, unusual volume for one day.
- screen: tickers matching conditions on one day, e.g.
  {"conditions":["rsi(close, 14) < 30","close > sma(close, 200)"],"sort":"rsi(close, 14)"}
  Conditions use columns, indicator calls, numbers, + - * /, comparisons, AND/OR/NOT.
- analyze_tickers: return, volatility, Sharpe, drawdown, beta vs SPY, correlations.
  Returns are fractions (0.12 = +12%), price-only (unadjusted).

## Downloading / backfilling
- list_remote_datasets: what exists upstream.
- find_gaps: missing days per local table (holes and the tail up to today).
- sync_plan (dry run) -> sync_start (background job) -> sync_status.
- backfill_start: fill every gap in local tables (or chosen ones) in the background.
- Downloads are capped by config (mcp.max_sync_gb) and may be disabled (mcp.allow_sync).
- Flat files for a trading day appear ~11:00 ET the next day.
- Plans limit datasets and history (HTTP 403 "not entitled"). doctor with probe_access=true
  shows exactly what the plan includes and makes sync plans skip the rest (outside_plan).
- News: sync_start {"dataset":"news","from":"2016-06-01"}. It comes from the REST API, so
  download sizes are unknown in advance (plans show 0 GiB); the last 3 days are always
  re-fetched because articles keep arriving.
- Tickers, splits, dividends, statements, ratios and most Benzinga tables: sync_start
  {"dataset":"splits"} (no dates). backfill_start then refreshes them at most once a day,
  replacing the whole table. Their `date` is the day fetched: never filter on it.
- HTTP 403 on these means that the plan does not include them: say so, and do not retry.

## Live data (WebSocket)
- A live consumer writes minute bars (stocks_minute, crypto_minute, forex_minute) and index
  values (us_indices_values) for TODAY into the same tables, every live.flush_secs (default
  15 min). Feeds marked `delayed` in live_status.available_feeds lag 15 more minutes (plan).
- live_status: is it running (here, or as the systemd service massive-live), per-feed rows,
  last write, errors. live_start / live_stop control a consumer inside this server; for 24/7
  ingestion the user runs `massive live install-service` instead.
- Live rows have no `transactions` and may miss minutes around reconnects: the next day's
  flat file (backfill) replaces the whole day with the complete record.
- For "latest price" questions: query the table for today's date, ORDER BY window_start DESC.

## Exporting to a folder (external drive)
- export_plan {"dir":"/mnt/usb/data","tables":["stocks_day"],"from":"2024-01-01"} -> what
  would be copied; export_start (same args) -> background job; export_status to follow it;
  export_cancel to stop. The folder must already exist: ask the user for the path.
- The folder becomes a self-contained Parquet lake (Hive layout + manifest) readable by
  DuckDB/Polars/Spark, or by massive. export_start refuses if it does not fit: see per_table.
  To work from the copy the user runs `massive storage use DIR` and restarts the client. Re-running skips days already there.
- To save just a query result instead, use query with `export` (one file in the exports dir).
- Disabled when mcp.allow_export = false.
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
