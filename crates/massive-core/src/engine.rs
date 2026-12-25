//! DataFusion query engine over the Parquet lake.
//!
//! - Every `lake/<table>` directory is registered as a Hive-partitioned listing
//!   table (`year`, `month`, `date` partition columns -> file pruning).
//! - All `massive-ta` indicators are registered as window functions.
//! - SQL is read-only (no DDL/DML/statements), time-limited and memory-bounded.
//! - A remote lake (`storage.url`) is read through [`CommittedFiles`], so
//!   queries see exactly the days the manifest has committed.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::cache::cache_manager::CacheManagerConfig;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{col, DataFrame, SQLOptions, SessionConfig, SessionContext};
use futures::StreamExt;
use serde::Serialize;

use crate::config::Config;
use crate::lake::{Lake, TableCoverage};
use crate::remote::CommittedFiles;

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

impl QueryResult {
    /// The first `n` rows.
    pub fn head(mut self, n: usize) -> Self {
        let mut left = n;
        for b in &mut self.batches {
            *b = b.slice(0, b.num_rows().min(left));
            left -= b.num_rows();
        }
        self.batches.retain(|b| b.num_rows() > 0);
        self.truncated |= self.rows > n;
        self.rows = self.rows.min(n);
        self
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct TableInfo {
    pub name: String,
    pub columns: Vec<(String, String)>,
    #[serde(flatten)]
    pub coverage: TableCoverage,
}

/// Memory for Parquet footers, so that later queries need not read them again.
const METADATA_CACHE: usize = 256 << 20;
/// Files of a cloud lake read at once.
const REMOTE_PARTITIONS: usize = 32;

#[derive(Clone)]
pub struct Engine {
    ctx: SessionContext,
    lake: Lake,
    timeout: Duration,
    tables: Vec<String>,
    /// Tables that failed to register: (name, error). Others stay usable.
    broken: Vec<(String, String)>,
    /// What each registration was based on; a change re-registers the table.
    fingerprint: Fingerprint,
    /// Days with data per table (from the manifest), oldest first.
    days: std::collections::BTreeMap<String, Vec<chrono::NaiveDate>>,
    /// Remote lakes: the store queries read through (its visible file set
    /// follows the manifest).
    committed: Option<Arc<CommittedFiles>>,
    /// Saved models, for `predict`.
    pub(crate) models: massive_ml::Store,
}

/// Registration inputs that can change under a running server: the table
/// set, each table's `_table.json` (sort order, columns), and — to retry
/// broken tables after a repair or sync, and (remote lakes) to see newly
/// committed days — a stamp of the manifest.
#[derive(Clone, Default, PartialEq, Debug)]
struct Fingerprint {
    tables: std::collections::BTreeMap<String, Option<String>>,
    manifest: Option<String>,
}

impl Fingerprint {
    fn current(lake: &Lake) -> Self {
        let manifest = lake.manifest_stamp();
        let names = lake.tables();
        let tables = if lake.is_remote() {
            let metas = lake.load_table_metas(&names);
            names
                .into_iter()
                .zip(metas)
                .map(|(t, m)| (t, m.and_then(|m| serde_json::to_string(&m).ok())))
                .collect()
        } else {
            names
                .into_iter()
                .map(|t| {
                    let meta = std::fs::read_to_string(lake.table_meta_path(&t)).ok();
                    (t, meta)
                })
                .collect()
        };
        Self { tables, manifest }
    }
}

/// Folder for the temporary data of large queries. Each query removes its own;
/// what a killed process left behind goes after two days.
fn spill_dir(root: &std::path::Path) -> Option<std::path::PathBuf> {
    let dir = root.join("spill");
    std::fs::create_dir_all(&dir).ok()?;
    for e in std::fs::read_dir(&dir).ok()?.flatten() {
        let age = e.metadata().and_then(|m| m.modified()).ok().and_then(|t| t.elapsed().ok());
        if age.is_some_and(|a| a > Duration::from_secs(2 * 86_400)) {
            let _ = std::fs::remove_dir_all(e.path());
        }
    }
    Some(dir)
}

impl Engine {
    pub async fn new(cfg: &Config) -> Result<Self> {
        Self::open_with(
            Lake::for_config(cfg, cfg.ensure_data_dir()?)?,
            cfg.query.memory_limit_mb,
            Duration::from_secs(cfg.query.timeout_secs.max(1)),
            cfg.storage.cache_mb.saturating_mul(1 << 20),
        )
        .await
    }

    pub async fn open(lake: Lake, memory_limit_mb: usize, timeout: Duration) -> Result<Self> {
        Self::open_with(lake, memory_limit_mb, timeout, 0).await
    }

    /// `cache_bytes`: disk cache for a cloud lake's files (0 = none).
    pub async fn open_with(
        lake: Lake,
        memory_limit_mb: usize,
        timeout: Duration,
        cache_bytes: u64,
    ) -> Result<Self> {
        // No file-listing cache: syncs add files to existing tables while a
        // long-running server (MCP) keeps its session; new days must be visible.
        let mut rt = RuntimeEnvBuilder::new().with_cache_manager(
            CacheManagerConfig::default()
                .with_list_files_cache_limit(0)
                // footers of a table's whole history (the default is 50 MB)
                .with_metadata_cache_limit(METADATA_CACHE),
        );
        // Large sorts and joins go to disk: not to /tmp, which is often small.
        if let Some(dir) = spill_dir(lake.root()) {
            rt = rt.with_disk_manager_builder(
                DiskManagerBuilder::default().with_mode(DiskManagerMode::Directories(vec![dir])),
            );
        }
        if memory_limit_mb > 0 {
            let bytes = memory_limit_mb
                .checked_mul(1024 * 1024)
                .ok_or_else(|| anyhow!("query.memory_limit_mb {memory_limit_mb} is too large"))?;
            rt = rt.with_memory_limit(bytes, 1.0);
        }
        let cpus = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(8);
        // Each partition reads its files one after another. In a bucket that
        // is mostly waiting, so read more of them at once than there are CPUs.
        let partitions = if lake.is_remote() { cpus.max(REMOTE_PARTITIONS) } else { cpus };
        let mut config = SessionConfig::new()
            .with_information_schema(true)
            .with_collect_statistics(true)
            .with_target_partitions(partitions);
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
        let models = massive_ml::Store::new(lake.root().join("models"));
        massive_ml::sql::register_all(&ctx, models.clone());
        let committed = match lake.remote() {
            Some(r) => {
                let cache = crate::cache::FileCache::open(lake.root(), &r.url(), cache_bytes);
                let cf = CommittedFiles::new(r.fresh_store()?, r.path("lake")).with_cache(cache);
                let cf = Arc::new(cf);
                ctx.register_object_store(r.base_url(), cf.clone());
                Some(cf)
            }
            None => None,
        };

        let mut engine = Self {
            ctx,
            lake,
            timeout,
            tables: vec![],
            broken: vec![],
            fingerprint: Fingerprint::default(),
            days: Default::default(),
            committed,
            models,
        };
        engine.refresh().await?;
        Ok(engine)
    }

    /// (Re-)register every table found on disk.
    pub async fn refresh(&mut self) -> Result<()> {
        self.fingerprint = Fingerprint::default();
        self.refresh_if_changed().await?;
        Ok(())
    }

    /// Build a table's provider (lists files, infers the schema) without
    /// touching the session, so the swap below is instant.
    ///
    /// The schema is read from the newest day only (`latest`): reading every
    /// file's footer costs one request per file on a bucket (minutes for a
    /// big lake), and a table's column types are pinned by `_table.json`, so
    /// all its days agree.
    async fn provider(
        &self,
        table: &str,
        meta: Option<crate::lake::TableMeta>,
        latest: Option<chrono::NaiveDate>,
    ) -> Result<Arc<ListingTable>> {
        let mut opts = ListingOptions::new(Arc::new(ParquetFormat::default()))
            .with_file_extension(".parquet")
            .with_table_partition_cols(vec![
                ("year".into(), DataType::Int32),
                ("month".into(), DataType::Int32),
                ("date".into(), DataType::Date32),
            ]);
        // Files sorted by (ticker, ts) let window functions / ORDER BY skip re-sorting.
        if let Some(meta) = meta {
            if meta.sort_known && !meta.sorted_by.is_empty() {
                let order =
                    meta.sorted_by.iter().map(|c| col(c.as_str()).sort(true, false)).collect();
                opts = opts.with_file_sort_order(vec![order]);
            }
        }
        let url = match self.lake.remote() {
            Some(r) => ListingTableUrl::parse(format!("{}/lake/{table}/", r.url()))?,
            None => ListingTableUrl::parse(dir_path(&self.lake.table_dir(table))?)?,
        };
        let sample = match latest {
            Some(d) => {
                let rel = Lake::partition_rel(table, d);
                match self.lake.remote() {
                    Some(r) => ListingTableUrl::parse(format!("{}/{rel}/", r.url()))?,
                    None => ListingTableUrl::parse(dir_path(&self.lake.partition_dir(table, d))?)?,
                }
            }
            None => url.clone(),
        };
        let schema = numbers_as_numbers(opts.infer_schema(&self.ctx.state(), &sample).await?);
        let config = ListingTableConfig::new(url).with_listing_options(opts).with_schema(schema);
        Ok(Arc::new(ListingTable::try_new(config)?))
    }

    /// Whether anything registration depends on changed on disk.
    pub fn needs_refresh(&self) -> bool {
        if self.lake.is_remote() {
            // one HEAD request; every remote change goes through the manifest
            return self.lake.manifest_stamp() != self.fingerprint.manifest;
        }
        Fingerprint::current(&self.lake) != self.fingerprint
    }

    /// Re-register what changed: new or removed tables, tables whose
    /// `_table.json` changed (e.g. a sync found unsorted data — the engine
    /// must stop trusting the old order), and broken tables after the lake
    /// changed. Unchanged tables are untouched. Returns true if anything was
    /// re-registered.
    pub async fn refresh_if_changed(&mut self) -> Result<bool> {
        let now = Fingerprint::current(&self.lake);
        if now == self.fingerprint {
            return Ok(false);
        }
        let m = self.lake.load_manifest()?;
        if let Some(cf) = &self.committed {
            let remote = self.lake.remote().expect("committed files imply a remote lake");
            cf.set_visible(
                m.tables
                    .iter()
                    .flat_map(|(t, days)| {
                        days.iter().flat_map(move |(d, e)| {
                            let dir = Lake::partition_rel(t, *d);
                            // the entry has the total size of its files
                            let known = e.files.len() == 1 && e.parquet_bytes > 0;
                            let size = known.then_some(e.parquet_bytes);
                            e.files.iter().map(move |f| (format!("{dir}/{f}"), size))
                        })
                    })
                    .map(|(rel, size)| (remote.path(&rel), size.filter(|n| *n > 0))),
            );
        }
        let old = std::mem::replace(&mut self.fingerprint, now.clone());
        let manifest_changed = old.manifest != now.manifest;
        // removed tables
        for t in old.tables.keys().filter(|t| !now.tables.contains_key(*t)) {
            let _ = self.ctx.deregister_table(t.as_str());
        }
        let was_broken: std::collections::HashSet<String> =
            self.broken.iter().map(|(t, _)| t.clone()).collect();
        let mut tables = vec![];
        let mut broken = vec![];
        let mut todo = vec![];
        for (t, meta) in &now.tables {
            let unchanged = old.tables.get(t) == Some(meta);
            let retry_broken = was_broken.contains(t) && manifest_changed;
            if unchanged && !retry_broken {
                if was_broken.contains(t) {
                    broken.extend(self.broken.iter().filter(|(b, _)| b == t).cloned());
                } else {
                    tables.push(t.clone());
                }
                continue;
            }
            todo.push(t.clone());
        }
        // Build the changed tables' providers concurrently (each lists and
        // reads a little from storage), then swap them in.
        let latest = |t: &str| {
            m.tables
                .get(t)
                .and_then(|days| days.iter().rev().find(|(_, e)| e.rows > 0).map(|(d, _)| *d))
        };
        // as read for the fingerprint just now
        let metas = todo
            .iter()
            .map(|t| now.tables.get(t)?.as_deref().and_then(|j| serde_json::from_str(j).ok()));
        let built = futures::future::join_all(
            todo.iter().zip(metas).map(|(t, meta)| self.provider(t, meta, latest(t))),
        )
        .await;
        for (t, p) in todo.into_iter().zip(built) {
            // Each table independently: one bad table (e.g. conflicting file
            // schemas) must not make every other table unqueryable.
            match p {
                Ok(p) => {
                    let _ = self.ctx.deregister_table(t.as_str());
                    self.ctx
                        .register_table(t.as_str(), p)
                        .with_context(|| format!("registering table {t}"))?;
                    tables.push(t);
                }
                Err(e) => {
                    tracing::warn!("table {t} unavailable: {e:#}");
                    let _ = self.ctx.deregister_table(t.as_str());
                    broken.push((t, format!("{e:#}")));
                }
            }
        }
        self.tables = tables;
        self.broken = broken;
        self.days = m
            .tables
            .iter()
            .map(|(t, days)| {
                (t.clone(), days.iter().filter(|(_, e)| e.rows > 0).map(|(d, _)| *d).collect())
            })
            .collect();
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
    /// Days of `table` that have data, oldest first (from the manifest: no
    /// query needed).
    pub fn days(&self, table: &str) -> &[chrono::NaiveDate] {
        self.days.get(table).map_or(&[], Vec::as_slice)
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
        self.ctx
            .sql_with_options(sql, opts)
            .await
            .map_err(|e| crate::errors::with_tables(e.into(), self.table_names()))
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
        tokio::time::timeout(self.timeout, fut).await.map_err(|_| {
            anyhow!(
                "query exceeded the {}s timeout. Read less: filter on `date` (e.g. `date >= \
                     DATE '2026-01-01'`; `--from` for bars and analyze) and `ticker`. Or allow \
                     more time: massive config set query.timeout_secs {}",
                self.timeout.as_secs(),
                self.timeout.as_secs() * 5
            )
        })?
    }

    /// Run read-only SQL and write the full result to `path` (format from extension).
    pub async fn export(&self, sql: &str, path: &Path) -> Result<PathBuf> {
        let format = ExportFormat::from_path(path)?;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("can't create {}", parent.display()))?;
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

/// Tables whose first file was empty store prices as text (see
/// [`crate::catalog::is_numeric_column`]): read them as numbers.
fn numbers_as_numbers(schema: SchemaRef) -> SchemaRef {
    use datafusion::arrow::datatypes::{DataType, Schema};
    let text = |t: &DataType| matches!(t, DataType::Utf8 | DataType::Utf8View);
    let fix = |f: &Arc<datafusion::arrow::datatypes::Field>| {
        if text(f.data_type()) && crate::catalog::is_numeric_column(f.name()) {
            Arc::new(f.as_ref().clone().with_data_type(DataType::Float64))
        } else {
            f.clone()
        }
    };
    let fields: Vec<_> = schema.fields().iter().map(fix).collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// Absolute directory path with a trailing separator, for
/// [`ListingTableUrl::parse`] (which percent-encodes it and handles Windows
/// drive letters and UNC shares).
fn dir_path(dir: &Path) -> Result<String> {
    std::fs::create_dir_all(dir)?;
    let mut s = std::path::absolute(dir)?.to_string_lossy().into_owned();
    if !s.ends_with(std::path::MAIN_SEPARATOR) {
        s.push(std::path::MAIN_SEPARATOR);
    }
    Ok(s)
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
        let root = dir.path().to_path_buf();
        (dir, sample_engine_at(&root).await)
    }

    async fn sample_engine_at(root: &Path) -> Engine {
        let lake = Lake::new(root);
        std::fs::create_dir_all(root).unwrap();
        let dir = root;
        let ds = catalog::resolve("stocks_day").unwrap();
        for (day, base) in [(2, 100.0), (3, 101.0), (6, 103.0)] {
            let date = NaiveDate::from_ymd_opt(2025, 1, day).unwrap();
            let ts = date.and_hms_opt(5, 0, 0).unwrap().and_utc().timestamp_nanos_opt().unwrap();
            let src = dir.join(format!("{day}.csv.gz"));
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
        Engine::open(lake, 512, Duration::from_secs(30)).await.unwrap()
    }

    #[tokio::test]
    async fn paths_with_url_special_characters_work() {
        let dir = tempfile::tempdir().unwrap();
        let e = sample_engine_at(&dir.path().join("C# data %41 x")).await;
        assert!(e.broken_tables().is_empty(), "{:?}", e.broken_tables());
        let r = e.query("SELECT count(*) FROM stocks_day", 10).await.unwrap();
        assert_eq!(
            r.batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .unwrap()
                .value(0),
            6
        );
    }

    #[tokio::test]
    async fn a_changed_sort_order_is_picked_up_by_a_running_engine() {
        let (_d, mut e) = sample_engine().await;
        async fn sort_order(e: &Engine) -> usize {
            let p = e.context().table_provider("stocks_day").await.unwrap();
            p.downcast_ref::<ListingTable>().unwrap().options().file_sort_order.len()
        }
        assert_eq!(sort_order(&e).await, 1);
        assert!(!e.needs_refresh());
        // a sync found unsorted data and cleared the order on disk
        let mut meta = e.lake().load_table_meta("stocks_day").unwrap();
        meta.sorted_by.clear();
        e.lake().save_table_meta("stocks_day", &meta).unwrap();
        assert!(e.needs_refresh());
        assert!(e.refresh_if_changed().await.unwrap());
        assert_eq!(sort_order(&e).await, 0, "the old order must no longer be trusted");
        assert!(!e.refresh_if_changed().await.unwrap());
        assert_eq!(e.table_names(), ["stocks_day"]);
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
