//! Data discovery, SQL and bars (structured input/output).

use massive_core::analytics::{quote_ident, summary_sql, BarsQuery};
use rmcp::handler::server::common::schema_for_output;
use rmcp::handler::server::wrapper::{Json, Parameters};
use rmcp::model::CallToolResult;
use rmcp::schemars::{self, JsonSchema};
use rmcp::{tool, tool_router};
use serde::{Deserialize, Serialize};

use super::parse_date;
use crate::server::MassiveServer;
use crate::types::{compact_result, specs_to_calls, table_summary, Column, IndicatorSpec, Table};

#[derive(Debug, Serialize, JsonSchema)]
pub struct TableSummary {
    pub name: String,
    /// Upstream source: a flat-files prefix (e.g. `us_stocks_sip/day_aggs_v1`)
    /// or `rest/v2/reference/news` for news from the REST API.
    pub source: Option<String>,
    pub columns: Vec<Column>,
    pub files: usize,
    pub rows: u64,
    pub parquet_bytes: u64,
    /// First local date (YYYY-MM-DD), if any.
    pub first_date: Option<String>,
    pub last_date: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct UnavailableTable {
    pub name: String,
    pub error: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ListDatasetsOutput {
    /// Where the lake lives.
    pub storage: StorageInfo,
    pub tables: Vec<TableSummary>,
    /// Tables present on disk that could not be loaded (other tables still work).
    pub unavailable: Vec<UnavailableTable>,
    /// Hint when the lake is empty.
    pub hint: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct StorageInfo {
    /// `local` (a directory) or `cloud` (a bucket shared by every machine
    /// configured with it; new days appear as other machines sync them).
    pub kind: String,
    /// Directory path or bucket URL (e.g. `gs://bucket/prefix`).
    pub location: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DescribeTableArgs {
    /// Table name from list_datasets, e.g. `stocks_day`.
    pub table: String,
    /// Number of sample rows from the latest date (default 5).
    #[schemars(range(min = 0, max = 50))]
    pub sample_rows: Option<usize>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct DescribeTableOutput {
    pub table: String,
    pub columns: Vec<Column>,
    pub sample: Table,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct QueryArgs {
    /// One read-only SQL SELECT (DataFusion dialect). Filter on `date` for speed.
    /// Indicators are window functions, e.g. `rsi(close, 14) OVER (PARTITION BY ticker ORDER BY window_start)`.
    pub sql: String,
    /// Max rows returned inline (default and upper limit from config, usually 200).
    pub max_rows: Option<usize>,
    /// Return one aggregate row instead: `rows` plus per-column min/max/mean
    /// (and last value when there is a `window_start` column) over ALL rows.
    pub summary: Option<bool>,
    /// Instead of returning rows, write the FULL result to this file name in the
    /// exports dir (.parquet, .csv or .json). The absolute path is returned.
    pub export: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct QueryOutput {
    /// `rows`, `summary` or `export`.
    pub mode: String,
    /// Result rows (absent when exported).
    pub result: Option<Table>,
    /// Absolute path of the exported file, when `export` was set.
    pub export_path: Option<String>,
    /// Suggestions, e.g. how to get the rest of a truncated result.
    pub next_steps: Vec<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetBarsArgs {
    /// Aggregate table: e.g. `stocks_day`, `stocks_minute`, `options_day`, `crypto_minute`.
    pub table: String,
    /// Tickers, e.g. `["AAPL", "MSFT"]`; `BTC-USD` works in crypto tables. Empty = all
    /// (slow and large: prefer `screen` or `market_overview`).
    #[serde(default)]
    pub tickers: Vec<String>,
    /// First day: YYYY-MM-DD, or an age such as `30d`, `6m`, `1y`. Indicators still warm up
    /// on earlier data. Without `from` and `to` you get the most recent bars that fit.
    pub from: Option<String>,
    /// Inclusive end date YYYY-MM-DD.
    pub to: Option<String>,
    /// Indicators to compute per ticker, e.g.
    /// `[{"name":"rsi","params":{"period":14}}, {"name":"macd","outputs":["histogram"]}]`.
    #[serde(default)]
    pub indicators: Vec<IndicatorSpec>,
    /// Include open/high/low/close/volume (default true).
    pub ohlcv: Option<bool>,
    /// One row per ticker (rows, first/last time, last value, min/max/mean of
    /// every column) instead of every bar. Much smaller.
    pub summary: Option<bool>,
    /// Max rows returned (default and upper limit from config).
    pub max_rows: Option<usize>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct GetBarsOutput {
    /// `rows` or `summary` (one row per ticker).
    pub mode: String,
    /// The SQL that was executed (reuse/modify it with the query tool).
    pub sql: String,
    pub result: Table,
    /// Suggestions, e.g. how to get the rest of a truncated result.
    pub next_steps: Vec<String>,
}

#[tool_router(router = data_router, vis = "pub(crate)")]
impl MassiveServer {
    #[tool(
        annotations(title = "List local tables", read_only_hint = true, open_world_hint = false),
        description = "List the lake's tables with columns, row/file counts, size, date coverage and \
        upstream source, and where the lake lives (local directory or cloud bucket). Start here."
    )]
    async fn list_datasets(&self) -> Result<Json<ListDatasetsOutput>, String> {
        let engine = self.engine().await?;
        let tables = engine.tables().await.map_err(|e| massive_core::errors::message(&e))?;
        let unavailable: Vec<UnavailableTable> = engine
            .broken_tables()
            .iter()
            .map(|(name, error)| UnavailableTable { name: name.clone(), error: error.clone() })
            .collect();
        let hint = tables.is_empty().then(|| {
            "No local data yet. Use list_remote_datasets, then sync_plan / sync_start.".to_string()
        });
        let lake = engine.lake().clone();
        let storage = StorageInfo {
            kind: if lake.is_remote() { "cloud" } else { "local" }.into(),
            location: lake.location(),
        };
        let sources: std::collections::HashMap<String, String> = {
            let (l2, names): (_, Vec<String>) =
                (lake.clone(), tables.iter().map(|t| t.name.clone()).collect());
            tokio::task::spawn_blocking(move || {
                names
                    .into_iter()
                    .filter_map(|n| Some((n.clone(), l2.load_table_meta(&n)?.prefix)))
                    .collect()
            })
            .await
            .unwrap_or_default()
        };
        let tables = tables
            .into_iter()
            .map(|t| TableSummary {
                source: sources.get(&t.name).cloned(),
                columns: t
                    .columns
                    .into_iter()
                    .map(|(name, data_type)| Column { name, data_type })
                    .collect(),
                files: t.coverage.files,
                rows: t.coverage.rows,
                parquet_bytes: t.coverage.parquet_bytes,
                first_date: t.coverage.first_date.map(|d| d.to_string()),
                last_date: t.coverage.last_date.map(|d| d.to_string()),
                name: t.name,
            })
            .collect();
        Ok(Json(ListDatasetsOutput { storage, tables, unavailable, hint }))
    }

    #[tool(
        annotations(title = "Describe a table", read_only_hint = true, open_world_hint = false),

        description = "Show a table's columns and sample rows from its latest date.",
        output_schema = schema_for_output::<DescribeTableOutput>()
    )]
    async fn describe_table(
        &self,
        Parameters(a): Parameters<DescribeTableArgs>,
    ) -> Result<CallToolResult, String> {
        let engine = self.engine().await?;
        if !engine.table_names().contains(&a.table) {
            return Err(format!(
                "unknown table `{}`; available: {}",
                a.table,
                engine.table_names().join(", ")
            ));
        }
        let cols = engine.columns(&a.table).await.map_err(|e| massive_core::errors::message(&e))?;
        let n = a.sample_rows.unwrap_or(5).min(50);
        let t = quote_ident(&a.table);
        // the latest day from the manifest: a subquery would list every file
        let day = match engine.days(&a.table).last() {
            Some(d) => format!("DATE '{d}'"),
            None => format!("(SELECT max(date) FROM {t})"),
        };
        let sql = format!("SELECT * FROM {t} WHERE date = {day} LIMIT {n}");
        let r =
            engine.query(&sql, n.max(1)).await.map_err(|e| massive_core::errors::message(&e))?;
        let out = DescribeTableOutput {
            table: a.table,
            columns: cols.into_iter().map(|(name, data_type)| Column { name, data_type }).collect(),
            sample: Table::from_result(&r).map_err(|e| massive_core::errors::message(&e))?,
        };
        let types: Vec<String> =
            out.columns.iter().map(|c| format!("{}: {}", c.name, c.data_type)).collect();
        let summary = format!("{} columns: {}\nsample (latest date):", out.table, types.join(", "));
        compact_result(&out, &summary, Some(&out.sample))
    }

    #[tool(
        annotations(title = "Run SQL", read_only_hint = true, open_world_hint = false),

        description = "Run read-only DataFusion SQL over the lake. Text output is CSV. Always filter \
        on `date`, e.g. `SELECT ticker, close FROM stocks_day WHERE ticker = 'AAPL' AND date >= DATE \
        '2026-01-01' ORDER BY date`. Indicators are window functions (see the guide tool). Results are capped (max_rows); \
        set `summary` for per-column min/max/mean/last over ALL rows, or `export` to write the \
        full result to a file.",
        output_schema = schema_for_output::<QueryOutput>()
    )]
    async fn query(&self, Parameters(a): Parameters<QueryArgs>) -> Result<CallToolResult, String> {
        let engine = self.engine().await?;
        if let Some(name) = a.export.as_deref() {
            let file = std::path::Path::new(name)
                .file_name()
                .ok_or_else(|| "invalid export file name".to_string())?;
            let path = engine.lake().exports_dir().join(file);
            engine.export(&a.sql, &path).await.map_err(|e| massive_core::errors::message(&e))?;
            let out = QueryOutput {
                mode: "export".into(),
                result: None,
                export_path: Some(path.display().to_string()),
                next_steps: vec![],
            };
            return compact_result(&out, &format!("exported to {}", path.display()), None);
        }
        let max = self.row_cap(a.max_rows);
        let (mode, sql) = if a.summary.unwrap_or(false) {
            let fields = result_fields(&engine, &a.sql).await?;
            let order = fields.iter().find(|(n, _)| n == "window_start").map(|(n, _)| n.as_str());
            ("summary", summary_sql(&a.sql, &fields, None, order))
        } else {
            ("rows", a.sql.clone())
        };
        let r = engine.query(&sql, max).await.map_err(|e| massive_core::errors::message(&e))?;
        let table = Table::from_result(&r).map_err(|e| massive_core::errors::message(&e))?;
        let summary = format!("{mode}: {}", table_summary(&table));
        let next_steps = truncated_steps(&table);
        let out =
            QueryOutput { mode: mode.into(), result: Some(table), export_path: None, next_steps };
        compact_result(&out, &summary, out.result.as_ref())
    }

    #[tool(
        annotations(title = "Bars with indicators", read_only_hint = true, open_world_hint = false),

        description = "OHLCV bars for tickers with technical indicators computed per ticker \
        (structured specs, validated). Text output is CSV plus the SQL used. Set `summary` for \
        one row per ticker (rows, last values, min/max/mean of every column) instead of bars.",
        output_schema = schema_for_output::<GetBarsOutput>()
    )]
    async fn get_bars(
        &self,
        Parameters(a): Parameters<GetBarsArgs>,
    ) -> Result<CallToolResult, String> {
        let engine = self.engine().await?;
        let mut q = BarsQuery::new(&a.table);
        q.tickers = a.tickers;
        q.from = a.from.as_deref().map(|s| parse_date("from", s)).transpose()?;
        q.to = a.to.as_deref().map(|s| parse_date("to", s)).transpose()?;
        q.indicators = specs_to_calls(&a.indicators)?;
        q.ohlcv = a.ohlcv.unwrap_or(true);
        let summary_mode = a.summary.unwrap_or(false);
        let max = self.row_cap(a.max_rows);
        // the newest bars that fit, not the oldest
        let days = if a.table.contains("minute") { 1 } else { max / q.tickers.len().max(1) };
        let recent = !summary_mode && q.default_to_recent(&engine, days.max(1));
        let bars_sql = q.to_sql().map_err(|e| massive_core::errors::message(&e))?;
        let sql = if summary_mode {
            let fields = result_fields(&engine, &bars_sql).await?;
            summary_sql(&bars_sql, &fields, Some("ticker"), Some("window_start"))
        } else {
            bars_sql
        };
        let r = engine.query(&sql, max).await.map_err(|e| massive_core::errors::message(&e))?;
        let table = Table::from_result(&r).map_err(|e| massive_core::errors::message(&e))?;
        let mode = if summary_mode { "summary" } else { "rows" };
        // The SQL is in structuredContent; echo it in text only for raw rows
        // (where an agent may want to adapt it), not in the compact summary.
        let text = if summary_mode {
            format!("summary per ticker: {}", table_summary(&table))
        } else {
            format!("rows: {}\nsql: {sql}", table_summary(&table))
        };
        let mut next_steps = truncated_steps(&table);
        if let (true, Some(from)) = (recent, q.from) {
            next_steps.push(format!(
                "No dates given: showing the latest days, from {from}. Set `from` for more \
                 history, with `summary: true` if it is long."
            ));
        }
        if table.row_count == 0 {
            let days = engine.days(&a.table);
            let covers = match (days.first(), days.last()) {
                (Some(x), Some(y)) => format!("`{}` covers {x} to {y}", a.table),
                _ => format!("`{}` has no data", a.table),
            };
            next_steps.push(format!(
                "No bars. {covers}. Check the symbol with find_tickers and the dates with \
                 find_gaps."
            ));
        }
        let mut text = text;
        for n in &next_steps {
            text.push_str(&format!("\nnote: {n}"));
        }
        let out = GetBarsOutput { mode: mode.into(), sql, result: table, next_steps };
        compact_result(&out, &text, Some(&out.result))
    }
}

fn truncated_steps(t: &Table) -> Vec<String> {
    if !t.truncated {
        return vec![];
    }
    vec![format!(
        "Only the first {} rows are shown: aggregate in SQL, set `summary: true` for \
         statistics over all rows, or `export` the full result to a file.",
        t.row_count
    )]
}

/// Output columns (name, type) of a query without running it.
async fn result_fields(
    engine: &massive_core::Engine,
    sql: &str,
) -> Result<Vec<(String, massive_core::datafusion::arrow::datatypes::DataType)>, String> {
    let df = engine.dataframe(sql).await.map_err(|e| massive_core::errors::message(&e))?;
    Ok(df.schema().fields().iter().map(|f| (f.name().clone(), f.data_type().clone())).collect())
}
