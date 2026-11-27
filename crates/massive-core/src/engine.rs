//! DataFusion query engine over the Parquet lake.
//!
//! - Every `lake/<table>` directory is registered as a Hive-partitioned listing
//!   table (`year`, `month`, `date` partition columns -> file pruning).
//! - All `massive-ta` indicators are registered as window functions.
//! - SQL is read-only (no DDL/DML/statements), time-limited and memory-bounded.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::ListingOptions;
use datafusion::execution::cache::cache_manager::CacheManagerConfig;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{col, DataFrame, SQLOptions, SessionConfig, SessionContext};
use futures::StreamExt;
use serde::Serialize;

use crate::config::Config;
use crate::lake::{Lake, TableCoverage};

/// Output formats for exports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum ExportFormat {
    Parquet,
    Csv,
    Json,
}

impl ExportFormat {
    pub fn from_path(p: &Path) -> Result<Self> {
        match p.extension().and_then(|e| e.to_str()).map(|e| e.to_ascii_lowercase()).as_deref() {
            Some("parquet") => Ok(Self::Parquet),
            Some("csv") => Ok(Self::Csv),
            Some("json") | Some("jsonl") | Some("ndjson") => Ok(Self::Json),
            _ => bail!(
                "cannot infer export format from {} (use .parquet, .csv or .json)",
                p.display()
            ),
        }
    }
}

/// A bounded query result.
#[derive(Debug, Clone)]
pub struct QueryResult {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
    pub rows: usize,
    /// True if more rows existed beyond the cap.
    pub truncated: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct TableInfo {
    pub name: String,
    pub columns: Vec<(String, String)>,
    #[serde(flatten)]
    pub coverage: TableCoverage,
}

#[derive(Clone)]
pub struct Engine {
    ctx: SessionContext,
    lake: Lake,
    timeout: Duration,
    tables: Vec<String>,
    /// Tables that failed to register: (name, error). Others stay usable.
    broken: Vec<(String, String)>,
}

impl Engine {
    pub async fn new(cfg: &Config) -> Result<Self> {
        Self::open(
            Lake::new(cfg.ensure_data_dir()?),
            cfg.query.memory_limit_mb,
            Duration::from_secs(cfg.query.timeout_secs.max(1)),
        )
        .await
    }

    pub async fn open(lake: Lake, memory_limit_mb: usize, timeout: Duration) -> Result<Self> {
        // No file-listing cache: syncs add files to existing tables while a
        // long-running server (MCP) keeps its session; new days must be visible.
        let mut rt = RuntimeEnvBuilder::new()
            .with_cache_manager(CacheManagerConfig::default().with_list_files_cache_limit(0));
        if memory_limit_mb > 0 {
            let bytes = memory_limit_mb
                .checked_mul(1024 * 1024)
                .ok_or_else(|| anyhow!("query.memory_limit_mb {memory_limit_mb} is too large"))?;
            rt = rt.with_memory_limit(bytes, 1.0);
        }
        let mut config = SessionConfig::new()
            .with_information_schema(true)
            .with_collect_statistics(true)
            .with_target_partitions(
                std::thread::available_parallelism().map(|n| n.get()).unwrap_or(8),
            );
        {
            let pq = &mut config.options_mut().execution.parquet;
            pq.pushdown_filters = true; // evaluate filters during decode (late materialisation)
            pq.reorder_filters = true; // cheapest/most selective predicates first
            pq.enable_page_index = true;
            pq.bloom_filter_on_read = true;
        }
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_runtime_env(rt.build_arc()?)
            .with_default_features()
            .build();
        let ctx = SessionContext::new_with_state(state);
        massive_ta::register_all(&ctx);

        let mut engine = Self { ctx, lake, timeout, tables: vec![], broken: vec![] };
        engine.refresh().await?;
        Ok(engine)
    }

    /// (Re-)register all tables found on disk (call after a sync).
    pub async fn refresh(&mut self) -> Result<()> {
        for t in std::mem::take(&mut self.tables) {
            let _ = self.ctx.deregister_table(t.as_str());
        }
        self.broken.clear();
        // Each table independently: one bad table (e.g. conflicting file
        // schemas) must not make every other table unqueryable.
        for table in self.lake.tables() {
            match self.register(&table).await {
                Ok(()) => self.tables.push(table),
                Err(e) => {
                    tracing::warn!("table {table} unavailable: {e:#}");
                    self.broken.push((table, format!("{e:#}")));
                }
            }
        }
        Ok(())
    }

    async fn register(&self, table: &str) -> Result<()> {
        let dir = self.lake.table_dir(table);
        let mut opts = ListingOptions::new(Arc::new(ParquetFormat::default()))
            .with_file_extension(".parquet")
            .with_table_partition_cols(vec![
                ("year".into(), DataType::Int32),
                ("month".into(), DataType::Int32),
                ("date".into(), DataType::Date32),
            ]);
        // Files sorted by (ticker, ts) let window functions / ORDER BY skip re-sorting.
        if let Some(meta) = self.lake.load_table_meta(table) {
            if meta.sort_known && !meta.sorted_by.is_empty() {
                let order =
                    meta.sorted_by.iter().map(|c| col(c.as_str()).sort(true, false)).collect();
                opts = opts.with_file_sort_order(vec![order]);
            }
        }
        self.ctx
            .register_listing_table(table, dir_url(&dir)?, opts, None, None)
            .await
            .with_context(|| format!("registering table {table}"))?;
        Ok(())
    }

    /// Whether the set of tables on disk differs from the registered set.
    pub fn needs_refresh(&self) -> bool {
        let mut known: Vec<String> =
            self.tables.iter().chain(self.broken.iter().map(|(t, _)| t)).cloned().collect();
        known.sort();
        self.lake.tables() != known
    }

    /// Refresh only if the set of tables on disk changed. Returns true if refreshed.
    pub async fn refresh_if_changed(&mut self) -> Result<bool> {
        if !self.needs_refresh() {
            return Ok(false);
        }
        self.refresh().await?;
        Ok(true)
    }

    /// Tables that could not be registered, with the reason.
    pub fn broken_tables(&self) -> &[(String, String)] {
        &self.broken
    }

    pub fn context(&self) -> &SessionContext {
        &self.ctx
    }
    pub fn lake(&self) -> &Lake {
        &self.lake
    }
    pub fn table_names(&self) -> &[String] {
        &self.tables
    }

    pub async fn tables(&self) -> Result<Vec<TableInfo>> {
        let manifest = self.lake.load_manifest()?;
        let mut out = vec![];
        for name in &self.tables {
            out.push(TableInfo {
                name: name.clone(),
                columns: self.columns(name).await?,
                coverage: manifest.coverage(name),
            });
        }
        Ok(out)
    }

    pub async fn columns(&self, table: &str) -> Result<Vec<(String, String)>> {
        let provider = self.ctx.table_provider(table).await.map_err(|_| {
            anyhow!("unknown table `{table}`; available: {}", self.tables.join(", "))
        })?;
        Ok(provider
            .schema()
            .fields()
            .iter()
            .map(|f| (f.name().clone(), f.data_type().to_string()))
            .collect())
    }

    /// Plan read-only SQL.
    pub async fn dataframe(&self, sql: &str) -> Result<DataFrame> {
        let opts = SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false)
            .with_allow_statements(false);
        Ok(self.ctx.sql_with_options(sql, opts).await?)
    }

    /// Run read-only SQL, returning at most `max_rows` rows.
    pub async fn query(&self, sql: &str, max_rows: usize) -> Result<QueryResult> {
        let fut = async {
            let df = self.dataframe(sql).await?;
            let schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
            let mut stream = df.execute_stream().await?;
            let mut batches = vec![];
            let mut rows = 0usize;
            let mut truncated = false;
            while let Some(batch) = stream.next().await {
                let batch = batch?;
                let take = batch.num_rows().min(max_rows - rows);
                if take > 0 {
                    batches.push(batch.slice(0, take));
                    rows += take;
                }
                if take < batch.num_rows() {
                    truncated = true;
                    break;
                }
                if rows >= max_rows {
                    // Truncated only if a further non-empty batch exists.
                    while let Some(next) = stream.next().await {
                        if next?.num_rows() > 0 {
                            truncated = true;
                            break;
                        }
                    }
                    break;
                }
            }
            Ok::<_, anyhow::Error>(QueryResult { schema, batches, rows, truncated })
        };
        tokio::time::timeout(self.timeout, fut)
            .await
            .map_err(|_| anyhow!("query exceeded {}s timeout", self.timeout.as_secs()))?
    }

    /// Run read-only SQL and write the full result to `path` (format from extension).
    pub async fn export(&self, sql: &str, path: &Path) -> Result<PathBuf> {
        let format = ExportFormat::from_path(path)?;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let df = self.dataframe(sql).await?;
        let target = path.to_string_lossy().to_string();
        let opts = DataFrameWriteOptions::new().with_single_file_output(true);
        let fut = async {
            match format {
                ExportFormat::Parquet => df.write_parquet(&target, opts, None).await,
                ExportFormat::Csv => df.write_csv(&target, opts, None).await,
                ExportFormat::Json => df.write_json(&target, opts, None).await,
            }
        };
        // Exports may be large: allow 10x the interactive timeout.
        tokio::time::timeout(self.timeout * 10, fut)
            .await
            .map_err(|_| anyhow!("export exceeded timeout"))??;
        Ok(path.to_path_buf())
    }
}

/// Listing-table URL for a local directory (handles Windows drive letters).
fn dir_url(dir: &Path) -> Result<String> {
    std::fs::create_dir_all(dir)?;
    let abs = dir.canonicalize()?;
    let mut s = abs.to_string_lossy().replace('\\', "/");
    // canonicalize on Windows yields \\?\C:\...
    if let Some(stripped) = s.strip_prefix("//?/") {
        s = stripped.to_string();
    }
    if !s.starts_with('/') {
        s.insert(0, '/');
    }
    if !s.ends_with('/') {
        s.push('/');
    }
    Ok(format!("file://{s}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{catalog, convert};
    use chrono::NaiveDate;
    use flate2::write::GzEncoder;
    use std::io::Write;

    async fn sample_engine() -> (tempfile::TempDir, Engine) {
        let dir = tempfile::tempdir().unwrap();
        let lake = Lake::new(dir.path());
        let ds = catalog::resolve("stocks_day").unwrap();
        for (day, base) in [(2, 100.0), (3, 101.0), (6, 103.0)] {
            let date = NaiveDate::from_ymd_opt(2025, 1, day).unwrap();
            let ts = date.and_hms_opt(5, 0, 0).unwrap().and_utc().timestamp_nanos_opt().unwrap();
            let src = dir.path().join(format!("{day}.csv.gz"));
            let mut e =
                GzEncoder::new(std::fs::File::create(&src).unwrap(), flate2::Compression::fast());
            write!(
                e,
                "ticker,volume,open,close,high,low,window_start,transactions\n\
                 AAPL,1000,{base},{base},{h},{l},{ts},5\nMSFT,2000,{b2},{b2},{b2},{b2},{ts},6\n",
                h = base + 1.0,
                l = base - 1.0,
                b2 = base * 4.0
            )
            .unwrap();
            e.finish().unwrap();
            convert::convert_file(
                &ds,
                &src,
                &lake.parquet_path("stocks_day", date),
                &Default::default(),
            )
            .unwrap();
        }
        let meta = crate::lake::TableMeta {
            prefix: ds.prefix.clone(),
            sorted_by: vec!["ticker".into(), "window_start".into()],
            columns: Default::default(),
            sort_known: true,
        };
        lake.save_table_meta("stocks_day", &meta).unwrap();
        let engine = Engine::open(lake, 512, Duration::from_secs(30)).await.unwrap();
        (dir, engine)
    }

    #[tokio::test]
    async fn queries_partitions_and_indicators() {
        let (_d, e) = sample_engine().await;
        assert_eq!(e.table_names(), ["stocks_day"]);
        let r = e
            .query(
                "SELECT ticker, date, close, sma(close, 2) OVER (PARTITION BY ticker ORDER BY window_start) AS s \
                 FROM stocks_day WHERE ticker = 'AAPL' AND date >= DATE '2025-01-03' ORDER BY date",
                100,
            )
            .await
            .unwrap();
        assert_eq!(r.rows, 2);
        assert!(!r.truncated);
    }

    #[tokio::test]
    async fn caps_rows_and_rejects_writes() {
        let (dir, e) = sample_engine().await;
        let r = e.query("SELECT * FROM stocks_day", 4).await.unwrap();
        assert_eq!(r.rows, 4);
        assert!(r.truncated);
        assert!(e.query("CREATE TABLE x AS SELECT 1", 10).await.is_err());
        assert!(e.query("COPY stocks_day TO '/tmp/x.csv'", 10).await.is_err());
        assert!(e.query("SET datafusion.execution.batch_size = 1", 10).await.is_err());

        let out = dir.path().join("exports").join("aapl.parquet");
        e.export("SELECT * FROM stocks_day WHERE ticker='AAPL'", &out).await.unwrap();
        assert!(out.exists());
    }

    #[tokio::test]
    async fn declared_sort_order_avoids_full_sort() {
        let (_d, e) = sample_engine().await;
        let sql = "SELECT ticker, sma(close, 2) OVER (PARTITION BY ticker ORDER BY window_start) \
                   FROM stocks_day WHERE date = DATE '2025-01-02'";
        let plan = e.query(&format!("EXPLAIN {sql}"), 100).await.unwrap();
        let text = crate::format::render(&plan.batches, crate::format::TextFormat::Csv).unwrap();
        let physical = text.split("physical_plan").nth(1).unwrap_or(&text);
        assert!(!physical.contains("SortExec"), "{physical}");
        // and results are still correct
        let r = e.query(sql, 100).await.unwrap();
        assert_eq!(r.rows, 2);
    }

    #[tokio::test]
    async fn bars_sql_executes() {
        let (_d, e) = sample_engine().await;
        let mut q = crate::analytics::BarsQuery::new("stocks_day")
            .with_compact(&["sma(close, 2)".into(), "bbands(close, 2)".into()])
            .unwrap();
        q.tickers = vec!["AAPL".into()];
        q.from = NaiveDate::from_ymd_opt(2025, 1, 3);
        let r = e.query(&q.to_sql().unwrap(), 100).await.unwrap();
        assert_eq!(r.rows, 2);
        assert!(r.schema.field_with_name("sma_2").is_ok());
        assert!(r.schema.field_with_name("bbands_upper_2").is_ok());
        assert!(r.schema.field_with_name("date").is_err());
    }

    #[tokio::test]
    async fn broken_table_does_not_hide_others_and_new_days_are_visible() {
        let (dir, mut e) = sample_engine().await;
        let lake = Lake::new(dir.path());
        // a junk file in another table
        let bad = lake.table_dir("aaa_bad").join("year=2025/month=01/date=2025-01-02");
        std::fs::create_dir_all(&bad).unwrap();
        std::fs::write(bad.join("data.parquet"), b"not parquet").unwrap();
        e.refresh().await.unwrap();
        assert_eq!(e.table_names(), ["stocks_day"]);
        assert_eq!(e.broken_tables().len(), 1);
        assert!(!e.needs_refresh());

        // add a new day to an existing table: visible without re-registration
        let before = e.query("SELECT count(*) FROM stocks_day", 10).await.unwrap();
        let src_day = lake.parquet_path("stocks_day", NaiveDate::from_ymd_opt(2025, 1, 6).unwrap());
        let new_day = lake.parquet_path("stocks_day", NaiveDate::from_ymd_opt(2025, 1, 7).unwrap());
        std::fs::create_dir_all(new_day.parent().unwrap()).unwrap();
        std::fs::copy(&src_day, &new_day).unwrap();
        let after = e.query("SELECT count(*) FROM stocks_day", 10).await.unwrap();
        let n = |r: &QueryResult| {
            crate::format::render(&r.batches, crate::format::TextFormat::Csv).unwrap()
        };
        assert_ne!(n(&before), n(&after), "new day not visible");
    }

    #[tokio::test]
    async fn summary_handles_comments_self_joins_and_types() {
        let (_d, e) = sample_engine().await;
        for sql in [
            "SELECT * FROM stocks_day -- trailing comment",
            "SELECT a.close, b.close FROM stocks_day a JOIN stocks_day b ON a.ticker = b.ticker AND a.date = b.date;",
            "SELECT ticker, close > 100 AS up, close FROM stocks_day",
        ] {
            let df = e.dataframe(sql.trim_end_matches(';')).await.unwrap();
            let fields: Vec<_> = df
                .schema()
                .fields()
                .iter()
                .map(|f| (f.name().clone(), f.data_type().clone()))
                .collect();
            let summary = crate::analytics::summary_sql(sql, &fields, None, None);
            let r = e.query(&summary, 10).await.unwrap_or_else(|err| panic!("{sql}: {err:#}"));
            assert_eq!(r.rows, 1, "{sql}");
        }
    }

    #[tokio::test]
    async fn columns_unknown_table_errors() {
        let (_d, e) = sample_engine().await;
        assert!(e.columns("nope").await.is_err());
        let cols = e.columns("stocks_day").await.unwrap();
        assert!(cols.iter().any(|(n, _)| n == "date"));
    }
}
