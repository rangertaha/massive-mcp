//! Sync orchestration: plan (list + diff manifest) then run with bounded concurrency.
//!
//! ```text
//! plan:  list S3 keys in range -> drop days whose manifest etag matches -> size estimate
//! run:   for each file, concurrently (download_jobs):
//!            download to tmp/ -> convert (convert_jobs, blocking pool) -> commit manifest
//! ```
//! Progress is reported through the [`Progress`] trait so the CLI (progress bars)
//! and the MCP server (job status) share the same engine.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::Arc;

use anyhow::{Context, Result};
use chrono::{NaiveDate, Utc};
use futures::{stream, StreamExt};
use serde::Serialize;
use tokio::sync::Semaphore;

use crate::catalog::Dataset;
use crate::config::Config;
use crate::convert;
use crate::flatfiles::{FlatFiles, RemoteFile};
use crate::lake::{Lake, ManifestEntry};

#[derive(Debug, Clone)]
pub struct SyncRequest {
    pub dataset: Dataset,
    pub from: NaiveDate,
    pub to: NaiveDate,
    /// Re-download even if the manifest says the day is current.
    pub force: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct SyncPlan {
    /// Days in `files` that are here already and are only fetched again
    /// because they may have changed.
    pub refresh: Vec<NaiveDate>,
    pub table: String,
    pub prefix: String,
    pub from: NaiveDate,
    pub to: NaiveDate,
    #[serde(skip)]
    pub files: Vec<RemoteFile>,
    pub files_to_fetch: usize,
    pub files_up_to_date: usize,
    pub download_bytes: u64,
    /// Days skipped because the account's plan can't read them (from the
    /// cached `massive doctor --access` probe).
    pub outside_plan: usize,
    /// Explanation when days were skipped for plan reasons.
    pub access_note: Option<String>,
    /// All dates available remotely in the range (sorted).
    #[serde(skip)]
    pub remote_dates: Vec<NaiveDate>,
}

#[derive(Debug, Clone)]
pub enum SyncEvent {
    FileStarted { date: NaiveDate, size: u64 },
    BytesDownloaded(u64),
    FileDone { date: NaiveDate, rows: u64 },
    FileFailed { date: NaiveDate, error: String },
}

pub trait Progress: Send + Sync {
    fn event(&self, event: SyncEvent);
}

/// Progress sink that ignores events.
pub struct NoProgress;
impl Progress for NoProgress {
    fn event(&self, _: SyncEvent) {}
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct SyncReport {
    pub files_ok: usize,
    pub files_failed: usize,
    pub rows: u64,
    pub parquet_bytes: u64,
    pub errors: Vec<String>,
}

#[derive(Clone)]
pub struct Syncer {
    ff: FlatFiles,
    lake: Lake,
    download_jobs: usize,
    convert_jobs: usize,
    retries: u32,
    part_rows: usize,
    /// Set to stop in-flight conversions (see [`Syncer::cancel_handle`]).
    cancel: Arc<AtomicBool>,
    /// REST client for datasets without flat files (news, tickers).
    rest: Option<crate::news::Rest>,
}

impl Syncer {
    pub fn new(cfg: &Config) -> Result<Self> {
        let mut s = Self::with_parts(
            FlatFiles::new(cfg)?,
            Lake::for_config(cfg, cfg.ensure_data_dir()?)?,
            cfg.download.s3_jobs.max(1),
            cfg.convert_jobs().max(1),
        );
        s.retries = cfg.download.retries;
        s.rest = Some(crate::news::Rest::new(cfg)?);
        Ok(s)
    }

    pub fn with_parts(
        ff: FlatFiles,
        lake: Lake,
        download_jobs: usize,
        convert_jobs: usize,
    ) -> Self {
        Self {
            ff,
            lake,
            download_jobs: download_jobs.max(1),
            convert_jobs: convert_jobs.max(1),
            retries: 5,
            part_rows: convert::ConvertOptions::default().part_rows,
            cancel: Arc::new(AtomicBool::new(false)),
            rest: None,
        }
    }

    /// Flag that stops this syncer's in-flight downloads/conversions when set
    /// (used to cancel MCP jobs). Clones of the syncer share it.
    pub fn cancel_handle(&self) -> Arc<AtomicBool> {
        self.cancel.clone()
    }

    /// A copy with its own cancel flag (one per independently cancellable job).
    pub fn independent(&self) -> Self {
        Self { cancel: Arc::new(AtomicBool::new(false)), ..self.clone() }
    }

    pub fn flat_files(&self) -> &FlatFiles {
        &self.ff
    }

    pub async fn plan(&self, req: &SyncRequest) -> Result<SyncPlan> {
        if crate::news::is_rest(&req.dataset.prefix) {
            return self.plan_rest(req);
        }
        if crate::tickers::is_snapshot(&req.dataset.prefix) {
            return self.plan_snapshot(req, Utc::now().date_naive());
        }
        let mut remote = self.ff.list_range(&req.dataset.prefix, req.from, req.to).await?;
        // Skip what the plan can't read (known from a cached access probe).
        let (mut outside_plan, mut access_note) = (0, None);
        if let Some(report) = crate::access::load(&self.lake) {
            let today = Utc::now().date_naive();
            match report.first_readable(&req.dataset.prefix, today) {
                Some(crate::access::FirstReadable::Never) => {
                    outside_plan = remote.len();
                    remote.clear();
                    access_note =
                        Some(format!("{} is not included in your Massive plan (per `massive doctor --access`; re-run it after changing plans)", req.dataset.table));
                }
                Some(crate::access::FirstReadable::From(first)) => {
                    let before = remote.len();
                    remote.retain(|f| f.date >= first);
                    outside_plan = before - remote.len();
                    if outside_plan > 0 {
                        access_note = Some(format!(
                            "your plan's history for {} starts {first}; {outside_plan} earlier day(s) skipped (re-run `massive doctor --access` after changing plans)",
                            req.dataset.table
                        ));
                    }
                }
                None => {}
            }
        }
        let manifest = self.lake.load_manifest()?;
        let total = remote.len();
        let remote_dates: Vec<NaiveDate> = remote.iter().map(|f| f.date).collect();
        let files: Vec<RemoteFile> = remote
            .into_iter()
            .filter(|f| {
                req.force
                    || !matches!(
                        manifest.get(&req.dataset.table, f.date),
                        Some(e) if e.etag == f.etag && e.remote_size == f.size
                            && self.lake.entry_installed(&req.dataset.table, f.date, e)
                    )
            })
            .collect();
        Ok(SyncPlan {
            refresh: vec![],
            table: req.dataset.table.clone(),
            prefix: req.dataset.prefix.clone(),
            from: req.from,
            to: req.to,
            files_to_fetch: files.len(),
            files_up_to_date: total - files.len(),
            download_bytes: files.iter().map(|f| f.size).sum(),
            files,
            outside_plan,
            access_note,
            remote_dates,
        })
    }

    /// Plan for a REST dataset: one "file" per day. Days already synced are
    /// skipped (even empty ones) unless recent, when articles may still arrive.
    fn plan_rest(&self, req: &SyncRequest) -> Result<SyncPlan> {
        let today = Utc::now().date_naive();
        let manifest = self.lake.load_manifest()?;
        let days: Vec<NaiveDate> =
            req.from.iter_days().take_while(|d| *d <= req.to.min(today)).collect();
        let files: Vec<RemoteFile> = days
            .iter()
            .filter(|d| {
                req.force
                    || crate::news::is_recent(**d, today)
                    || manifest.get(&req.dataset.table, **d).is_none()
            })
            .map(|d| RemoteFile {
                key: format!("{}/{d}", req.dataset.prefix),
                date: *d,
                size: 0,
                etag: None,
            })
            .collect();
        let here = |f: &&RemoteFile| manifest.get(&req.dataset.table, f.date).is_some();
        let refresh = files.iter().filter(here).map(|f| f.date).collect();
        Ok(SyncPlan {
            refresh,
            table: req.dataset.table.clone(),
            prefix: req.dataset.prefix.clone(),
            from: req.from,
            to: req.to,
            files_to_fetch: files.len(),
            files_up_to_date: days.len() - files.len(),
            download_bytes: 0,
            files,
            outside_plan: 0,
            access_note: None,
            remote_dates: days,
        })
    }

    /// Plan for a snapshot dataset: today's, unless already fetched. There is
    /// no history, so the requested range is ignored.
    fn plan_snapshot(&self, req: &SyncRequest, today: NaiveDate) -> Result<SyncPlan> {
        let manifest = self.lake.load_manifest()?;
        let fetch = req.force || manifest.get(&req.dataset.table, today).is_none();
        let file = RemoteFile {
            key: format!("{}/{today}", req.dataset.prefix),
            date: today,
            size: 0,
            etag: None,
        };
        Ok(SyncPlan {
            refresh: vec![],
            table: req.dataset.table.clone(),
            prefix: req.dataset.prefix.clone(),
            from: today,
            to: today,
            files_to_fetch: fetch as usize,
            files_up_to_date: !fetch as usize,
            download_bytes: 0,
            files: if fetch { vec![file] } else { vec![] },
            outside_plan: 0,
            access_note: None,
            remote_dates: vec![today],
        })
    }

    /// Fetch today's snapshot and replace the table with it.
    async fn sync_snapshot(
        &self,
        ds: &Dataset,
        file: &RemoteFile,
        staging: &std::path::Path,
        progress: &dyn Progress,
    ) -> Result<ManifestEntry> {
        let rest = self.rest.as_ref().context("no REST client configured")?;
        if let Some(t) = crate::rest_tables::find(&ds.prefix) {
            return self.sync_rest_table(t, rest, ds, file, staging, progress).await;
        }
        let (rows, bytes) =
            crate::tickers::fetch(rest, &|n| progress.event(SyncEvent::BytesDownloaded(n))).await?;
        anyhow::ensure!(!self.cancel.load(AtomicOrdering::Relaxed), "cancelled");
        let (lake, ds, date, staging) =
            (self.lake.clone(), ds.clone(), file.date, staging.to_path_buf());
        tokio::task::spawn_blocking(move || {
            crate::tickers::commit(&lake, &ds, date, rows, bytes, &staging)
        })
        .await
        .context("tickers commit panicked")?
    }

    /// Fetch and commit a snapshot or a day of a table in [`crate::rest_tables`].
    async fn sync_rest_table(
        &self,
        table: &'static crate::rest_tables::Table,
        rest: &crate::news::Rest,
        ds: &Dataset,
        file: &RemoteFile,
        staging: &std::path::Path,
        progress: &dyn Progress,
    ) -> Result<ManifestEntry> {
        let on_bytes = |n| progress.event(SyncEvent::BytesDownloaded(n));
        let (batch, bytes) = table.fetch(rest, file.date, &on_bytes).await?;
        anyhow::ensure!(!self.cancel.load(AtomicOrdering::Relaxed), "cancelled");
        let (lake, ds, date, staging) =
            (self.lake.clone(), ds.clone(), file.date, staging.to_path_buf());
        tokio::task::spawn_blocking(move || table.commit(&lake, &ds, date, &batch, bytes, &staging))
            .await
            .context("commit panicked")?
    }

    /// Fetch and commit one day of a REST dataset.
    async fn sync_rest_day(
        &self,
        ds: &Dataset,
        file: &RemoteFile,
        staging: &std::path::Path,
        progress: &dyn Progress,
    ) -> Result<ManifestEntry> {
        let rest = self.rest.as_ref().context("no REST client configured")?;
        if let Some(t) = crate::rest_tables::find(&ds.prefix) {
            return self.sync_rest_table(t, rest, ds, file, staging, progress).await;
        }
        let (articles, bytes) =
            rest.day(file.date, &|n| progress.event(SyncEvent::BytesDownloaded(n))).await?;
        anyhow::ensure!(!self.cancel.load(AtomicOrdering::Relaxed), "cancelled");
        let (lake, ds, date, staging) =
            (self.lake.clone(), ds.clone(), file.date, staging.to_path_buf());
        tokio::task::spawn_blocking(move || {
            crate::news::commit_day(&lake, &ds, date, articles, bytes, &staging)
        })
        .await
        .context("news commit panicked")?
    }

    pub async fn run(
        &self,
        ds: &Dataset,
        plan: &SyncPlan,
        progress: Arc<dyn Progress>,
    ) -> Result<SyncReport> {
        let tmp = self.lake.tmp_dir().join(&ds.table);
        std::fs::create_dir_all(&tmp).with_context(|| format!("creating {}", tmp.display()))?;
        remove_stale_files(&tmp, std::time::Duration::from_secs(24 * 3600));
        if self.lake.is_remote() {
            // delete replaced files past their grace period and uploads of crashed runs
            let (lake, table) = (self.lake.clone(), ds.table.clone());
            match tokio::task::spawn_blocking(move || lake.collect_garbage(&[table])).await? {
                Ok(gc) if gc.failed > 0 => tracing::warn!(
                    "cleanup: {} object(s) could not be deleted: {}",
                    gc.failed,
                    gc.error.unwrap_or_default()
                ),
                Ok(_) => {}
                Err(e) => tracing::warn!("cleanup of {}: {e:#}", self.lake.location()),
            }
        }
        let cpu = Arc::new(Semaphore::new(self.convert_jobs));

        let results: Vec<(NaiveDate, Result<ManifestEntry>)> = stream::iter(plan.files.clone())
            .map(|file| {
                let (this, ds, tmp, cpu, progress) =
                    (self.clone(), ds.clone(), tmp.clone(), cpu.clone(), progress.clone());
                async move {
                    let date = file.date;
                    if this.cancel.load(AtomicOrdering::Relaxed) {
                        // don't start new files once cancelled
                        return (date, Err(anyhow::anyhow!("cancelled")));
                    }
                    let r = this.sync_one(&ds, &file, &tmp, cpu, progress.as_ref()).await;
                    match &r {
                        Ok(e) => progress.event(SyncEvent::FileDone { date, rows: e.rows }),
                        Err(e) => progress
                            .event(SyncEvent::FileFailed { date, error: summarize_error(e) }),
                    }
                    (date, r)
                }
            })
            .buffer_unordered(self.download_jobs)
            .collect()
            .await;

        let mut report = SyncReport::default();
        for (date, r) in results {
            match r {
                Ok(e) => {
                    report.files_ok += 1;
                    report.rows += e.rows;
                    report.parquet_bytes += e.parquet_bytes;
                }
                Err(e) => {
                    report.files_failed += 1;
                    report.errors.push(format!("{date}: {}", summarize_error(&e)));
                }
            }
        }
        Ok(report)
    }

    async fn sync_one(
        &self,
        ds: &Dataset,
        file: &RemoteFile,
        tmp: &std::path::Path,
        cpu: Arc<Semaphore>,
        progress: &dyn Progress,
    ) -> Result<ManifestEntry> {
        progress.event(SyncEvent::FileStarted { date: file.date, size: file.size });
        // Part files are written to a unique staging dir (same filesystem as
        // the lake), then swapped into the partition in one rename.
        let staging = crate::lake::unique_tmp(&tmp.join(format!("{}", file.date)));
        let result = if crate::news::is_rest(&ds.prefix) {
            self.sync_rest_day(ds, file, &staging, progress).await
        } else if crate::tickers::is_snapshot(&ds.prefix) {
            self.sync_snapshot(ds, file, &staging, progress).await
        } else {
            self.stream_and_convert(ds, file, &staging, cpu, progress).await
        };
        let _ = tokio::fs::remove_dir_all(&staging).await;
        result
    }

    /// CPU slots for a file: one per ~256 MiB compressed, up to all of them —
    /// a 13 GiB quotes day gets every core, a 300 KB daily file one.
    fn slots_for(&self, size: u64) -> usize {
        (size.div_ceil(256 << 20) as usize).clamp(1, self.convert_jobs)
    }

    /// S3 stream -> gunzip -> parallel CSV parse -> Parquet parts. No temp CSV
    /// file; memory is bounded by the chunk pipeline, not the file size.
    async fn stream_and_convert(
        &self,
        ds: &Dataset,
        file: &RemoteFile,
        staging: &std::path::Path,
        cpu: Arc<Semaphore>,
        progress: &dyn Progress,
    ) -> Result<ManifestEntry> {
        let slots = self.slots_for(file.size);
        let permits = cpu.acquire_many_owned(slots as u32).await?;

        let (tx, rx) = tokio::sync::mpsc::channel::<u64>(1024);
        let stream = self.ff.stream(file, self.retries).map(move |chunk| {
            if let Ok(b) = &chunk {
                let _ = tx.try_send(b.len() as u64);
            }
            chunk
        });
        let lake = self.lake.clone();
        let (ds, staging, file) = (ds.clone(), staging.to_path_buf(), file.clone());
        let (part_rows, cancel) = (self.part_rows, self.cancel.clone());
        let task = tokio::task::spawn_blocking(move || -> Result<ManifestEntry> {
            // CPU slots are held until the conversion really ends, even if the
            // async side is aborted.
            let _permits = permits;
            // Staging is removed on every exit path of the conversion itself
            // (error, cancel, or the async side being dropped); after a
            // successful install the path no longer exists.
            struct Cleanup(std::path::PathBuf);
            impl Drop for Cleanup {
                fn drop(&mut self) {
                    let _ = std::fs::remove_dir_all(&self.0);
                }
            }
            let _cleanup = Cleanup(staging.clone());
            let check_prefix = |meta: Option<&crate::lake::TableMeta>| -> Result<()> {
                if let Some(m) = meta {
                    anyhow::ensure!(
                        m.prefix == ds.prefix,
                        "table `{}` holds `{}`, not `{}`; refusing to mix datasets",
                        ds.table,
                        m.prefix,
                        ds.prefix
                    );
                }
                Ok(())
            };
            let stored = {
                let meta = lake.read_table_meta(&ds.table)?;
                check_prefix(meta.as_ref())?;
                meta.map(|m| m.columns).unwrap_or_default()
            };
            // Settle column types atomically: the first file of a new table
            // fixes them; concurrent files (and machines) adopt them instead
            // of inferring their own.
            let mut resolve = |proposed: &BTreeMap<String, String>| {
                let stored = lake.update_table_meta(&ds.table, |existing| {
                    check_prefix(existing)?;
                    let mut meta = existing.cloned().unwrap_or(crate::lake::TableMeta {
                        prefix: ds.prefix.clone(),
                        sorted_by: vec![],
                        columns: Default::default(),
                        sort_known: false,
                    });
                    let before = meta.columns.clone();
                    for (k, v) in proposed {
                        meta.columns.entry(k.clone()).or_insert_with(|| v.clone());
                    }
                    Ok((meta.columns != before || existing.is_none()).then_some(meta))
                })?;
                Ok(stored.context("table meta vanished")?.columns)
            };
            let reader =
                tokio_util::io::SyncIoBridge::new(tokio_util::io::StreamReader::new(stream));
            let input = convert::maybe_gunzip(reader)?;
            let opts = convert::ConvertOptions { threads: slots, part_rows };
            let stats = convert::convert_reader_with(
                &ds,
                input,
                &staging,
                &stored,
                &mut resolve,
                opts,
                Some(&cancel),
            )
            .with_context(|| format!("converting {}", file.key))?;
            anyhow::ensure!(!cancel.load(AtomicOrdering::Relaxed), "cancelled");

            // Update the declared sort order BEFORE the day becomes visible:
            // the engine must never trust an order this file doesn't have.
            lake.update_table_meta(&ds.table, |current| {
                let mut meta = current.cloned().context("table meta vanished")?;
                check_prefix(Some(&meta))?;
                let before = meta.clone();
                if !meta.sort_known {
                    meta.sorted_by = stats.sorted_by.clone();
                    meta.sort_known = true;
                } else if meta.sorted_by != stats.sorted_by {
                    meta.sorted_by.clear();
                }
                Ok((meta != before).then_some(meta))
            })?;

            let entry = ManifestEntry {
                key: file.key.clone(),
                etag: file.etag.clone(),
                remote_size: file.size,
                rows: stats.rows,
                parquet_bytes: stats.parquet_bytes,
                converted_at: Utc::now(),
                files: vec![],
            };
            lake.commit_day(&staging, &ds.table, file.date, entry)
        });
        // Forward download progress while the blocking task runs.
        let mut rx = rx;
        let forward = async {
            while let Some(n) = rx.recv().await {
                progress.event(SyncEvent::BytesDownloaded(n));
            }
        };
        let (result, ()) = tokio::join!(task, forward);
        result.context("conversion task panicked")?
    }
}

/// Delete leftovers of crashed/killed runs (never files another live sync may
/// be writing: only those untouched for `age`).
fn remove_stale_files(dir: &std::path::Path, age: std::time::Duration) {
    let Ok(rd) = std::fs::read_dir(dir) else { return };
    for e in rd.flatten() {
        let old = e
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|el| el > age);
        if old {
            let p = e.path();
            let _ = if p.is_dir() { std::fs::remove_dir_all(&p) } else { std::fs::remove_file(&p) };
        }
    }
}

/// One-line, human-sized description of a sync error. S3 errors nest the same
/// message several times; HTTP 403 usually means the plan doesn't cover the file.
pub fn summarize_error(e: &anyhow::Error) -> String {
    let full = format!("{e:#}");
    if full.contains("403 Forbidden") || full.contains("AccessDenied") {
        return "access denied (HTTP 403): plan may not cover this dataset/date, \
                or the file is not available yet; retry with backfill"
            .into();
    }
    if full.contains("404 Not Found") || full.contains("NoSuchKey") {
        return "not found (HTTP 404)".into();
    }
    let first = full.split(": Error performing").next().unwrap_or(&full);
    let mut out: String = first.chars().take(240).collect();
    if first.chars().count() > 240 {
        out.push_str("...");
    }
    out
}

impl SyncPlan {
    /// Days that would be fetched (missing locally or changed upstream).
    pub fn missing_dates(&self) -> Vec<NaiveDate> {
        self.files.iter().map(|f| f.date).collect()
    }

    /// Missing days collapsed into ranges of consecutive available files,
    /// e.g. `[(2025-01-02, 2025-01-10), (2025-03-04, 2025-03-04)]`.
    pub fn missing_ranges(&self) -> Vec<(NaiveDate, NaiveDate)> {
        // Consecutive = adjacent in the remote listing, so weekends/holidays
        // (which have no file) don't split a range.
        let mut out: Vec<(NaiveDate, NaiveDate)> = vec![];
        let mut prev_idx: Option<usize> = None;
        for f in self.files.iter().filter(|f| !self.refresh.contains(&f.date)) {
            let idx = self.remote_dates.binary_search(&f.date).unwrap_or(usize::MAX);
            match (out.last_mut(), prev_idx) {
                (Some(last), Some(p)) if idx == p + 1 => last.1 = f.date,
                _ => out.push((f.date, f.date)),
            }
            prev_idx = Some(idx);
        }
        out
    }
}

/// Datasets already present in the lake, with their first local date.
/// Used by backfill to re-scan each table's history for holes.
pub fn local_datasets(lake: &Lake) -> Result<Vec<(Dataset, Option<NaiveDate>)>> {
    let manifest = lake.load_manifest()?;
    let mut out = vec![];
    for table in manifest.tables.keys() {
        let prefix = match lake.load_table_meta(table) {
            Some(m) => m.prefix,
            None => match crate::catalog::known().into_iter().find(|d| &d.table == table) {
                Some(d) => d.prefix,
                None => continue,
            },
        };
        let mut ds = crate::catalog::resolve(&prefix)?;
        ds.table = table.clone();
        out.push((ds, manifest.coverage(table).first_date));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog;
    use flate2::write::GzEncoder;
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjPath;
    use object_store::{ObjectStoreExt, PutPayload};
    use std::io::Write;

    fn gz(body: &str) -> Vec<u8> {
        let mut e = GzEncoder::new(Vec::new(), flate2::Compression::fast());
        e.write_all(body.as_bytes()).unwrap();
        e.finish().unwrap()
    }

    #[test]
    fn summarizes_s3_errors() {
        let e = anyhow::anyhow!(
            "GET k: Error performing GET https://x in 66ms - Server returned non-2xx status code: \
             403 Forbidden: <Error><Code>AccessDenied</Code></Error>: Error performing GET ..."
        );
        assert!(summarize_error(&e).starts_with("access denied (HTTP 403)"));
        let e = anyhow::anyhow!("disk full: Error performing write");
        assert_eq!(summarize_error(&e), "disk full");
    }

    #[test]
    fn tickers_are_fetched_once_a_day() {
        let dir = tempfile::tempdir().unwrap();
        let lake = Lake::new(dir.path());
        let store = Arc::new(object_store::memory::InMemory::new());
        let syncer = Syncer::with_parts(FlatFiles::from_store(store), lake.clone(), 1, 1);
        let ds = crate::catalog::resolve("tickers").unwrap();
        let day = |d| NaiveDate::from_ymd_opt(2026, 12, d).unwrap();
        // the requested range doesn't matter: there is only a current snapshot
        let mut req = SyncRequest { dataset: ds.clone(), from: day(1), to: day(5), force: false };
        assert_eq!(syncer.plan_snapshot(&req, day(20)).unwrap().missing_dates(), [day(20)]);

        let row = crate::tickers::Ticker { ticker: "AAPL".into(), ..Default::default() };
        crate::tickers::commit(&lake, &ds, day(20), vec![row], 1, &dir.path().join("s")).unwrap();
        let plan = syncer.plan_snapshot(&req, day(20)).unwrap();
        assert_eq!((plan.files_to_fetch, plan.files_up_to_date), (0, 1));
        assert_eq!(syncer.plan_snapshot(&req, day(21)).unwrap().files_to_fetch, 1);
        req.force = true;
        assert_eq!(syncer.plan_snapshot(&req, day(20)).unwrap().files_to_fetch, 1);
    }

    #[tokio::test]
    async fn plan_run_and_skip_on_resync() {
        let mem = Arc::new(InMemory::new());
        for (d, close) in [("2025-01-02", 10.0), ("2025-01-03", 11.0)] {
            let body = format!(
                "ticker,volume,open,close,high,low,window_start,transactions\nAAPL,1,1,{close},1,1,1735828800000000000,1\n"
            );
            mem.put(
                &ObjPath::from(format!("us_stocks_sip/day_aggs_v1/2025/01/{d}.csv.gz")),
                PutPayload::from(gz(&body)),
            )
            .await
            .unwrap();
        }
        let dir = tempfile::tempdir().unwrap();
        let syncer = Syncer::with_parts(FlatFiles::from_store(mem), Lake::new(dir.path()), 4, 2);
        let req = SyncRequest {
            dataset: catalog::resolve("stocks_day").unwrap(),
            from: NaiveDate::from_ymd_opt(2025, 1, 1).unwrap(),
            to: NaiveDate::from_ymd_opt(2025, 1, 31).unwrap(),
            force: false,
        };
        let plan = syncer.plan(&req).await.unwrap();
        assert_eq!(plan.files_to_fetch, 2);
        let report = syncer.run(&req.dataset, &plan, Arc::new(NoProgress)).await.unwrap();
        assert_eq!(report.files_ok, 2, "{:?}", report.errors);
        assert_eq!(report.rows, 2);

        let again = syncer.plan(&req).await.unwrap();
        assert_eq!(again.files_to_fetch, 0);
        assert_eq!(again.files_up_to_date, 2);

        // a hole (deleted local file) is detected and backfilled
        let lake = Lake::new(dir.path());
        let d2 = NaiveDate::from_ymd_opt(2025, 1, 2).unwrap();
        std::fs::remove_dir_all(lake.partition_dir("stocks_day", d2)).unwrap();
        let gaps = syncer.plan(&req).await.unwrap();
        assert_eq!(gaps.missing_dates(), vec![d2]);
        assert_eq!(gaps.missing_ranges(), vec![(d2, d2)]);
        // fetched again because it may have changed: not a gap
        let again = SyncPlan { refresh: vec![d2], ..gaps.clone() };
        assert!(again.missing_ranges().is_empty());
        let local = local_datasets(&lake).unwrap();
        assert_eq!(local.len(), 1);
        assert_eq!(local[0].0.table, "stocks_day");
        assert_eq!(local[0].1, Some(d2));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_syncers_keep_every_manifest_entry() {
        let mem = Arc::new(InMemory::new());
        let days = 60u64;
        for (prefix, base) in
            [("us_stocks_sip/day_aggs_v1", 10.0), ("us_options_opra/day_aggs_v1", 1.0)]
        {
            for d in 0..days {
                let date = NaiveDate::from_ymd_opt(2024, 1, 1).unwrap() + chrono::Days::new(d);
                let body = format!(
                    "ticker,volume,open,close,high,low,window_start,transactions\nX,1,1,{base},1,1,1735828800000000000,1\n"
                );
                let key = format!("{prefix}/{}/{date}.csv.gz", date.format("%Y/%m"));
                mem.put(&ObjPath::from(key), PutPayload::from(gz(&body))).await.unwrap();
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let run = |table: &'static str| {
            // separate Syncer + Lake per task, like separate jobs/processes
            let s =
                Syncer::with_parts(FlatFiles::from_store(mem.clone()), Lake::new(dir.path()), 8, 4);
            tokio::spawn(async move {
                let req = SyncRequest {
                    dataset: catalog::resolve(table).unwrap(),
                    from: NaiveDate::from_ymd_opt(2024, 1, 1).unwrap(),
                    to: NaiveDate::from_ymd_opt(2024, 12, 31).unwrap(),
                    force: false,
                };
                let plan = s.plan(&req).await.unwrap();
                s.run(&req.dataset, &plan, Arc::new(NoProgress)).await.unwrap()
            })
        };
        let (a, b) = (run("stocks_day"), run("options_day"));
        let (ra, rb) = (a.await.unwrap(), b.await.unwrap());
        assert_eq!((ra.files_failed, rb.files_failed), (0, 0), "{:?} {:?}", ra.errors, rb.errors);
        let m = Lake::new(dir.path()).load_manifest().unwrap();
        assert_eq!(m.coverage("stocks_day").files, days as usize);
        assert_eq!(m.coverage("options_day").files, days as usize);
        // nothing left behind in tmp/
        for t in ["stocks_day", "options_day"] {
            let left = std::fs::read_dir(Lake::new(dir.path()).tmp_dir().join(t)).unwrap().count();
            assert_eq!(left, 0);
        }
    }

    async fn put_day(mem: &InMemory, prefix: &str, d: NaiveDate, body: &str) {
        let key = format!("{prefix}/{}/{d}.csv.gz", d.format("%Y/%m"));
        mem.put(&ObjPath::from(key), PutPayload::from(gz(body))).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_first_sync_agrees_on_column_types() {
        // Regression: each file of a new table inferred its own types
        // (`exchange` numeric on odd days, empty on even days).
        let mem = Arc::new(InMemory::new());
        let prefix = "global_crypto/trades_v1";
        let start = NaiveDate::from_ymd_opt(2025, 1, 1).unwrap();
        for d in 0..8u64 {
            let ex = if d % 2 == 0 { "4" } else { "" };
            let body = format!(
                "ticker,exchange,price,participant_timestamp\nX:A,{ex},1.5,1735828800000000000\n"
            );
            put_day(&mem, prefix, start + chrono::Days::new(d), &body).await;
        }
        let dir = tempfile::tempdir().unwrap();
        let syncer = Syncer::with_parts(FlatFiles::from_store(mem), Lake::new(dir.path()), 8, 8);
        let req = SyncRequest {
            dataset: catalog::resolve(prefix).unwrap(),
            from: start,
            to: start + chrono::Days::new(7),
            force: false,
        };
        let plan = syncer.plan(&req).await.unwrap();
        let rep = syncer.run(&req.dataset, &plan, Arc::new(NoProgress)).await.unwrap();
        assert_eq!(rep.files_ok, 8, "{:?}", rep.errors);
        // every Parquet file has the same type for `exchange`
        let mut types = std::collections::BTreeSet::new();
        for e in walkdir(dir.path().join("lake")) {
            let f = std::fs::File::open(&e).unwrap();
            let b =
                datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                    f,
                )
                .unwrap();
            types.insert(b.schema().field_with_name("exchange").unwrap().data_type().to_string());
        }
        assert_eq!(types.len(), 1, "types differ across days: {types:?}");
        let meta = Lake::new(dir.path()).read_table_meta("crypto_trades").unwrap().unwrap();
        assert!(meta.sort_known);
    }

    fn walkdir(p: std::path::PathBuf) -> Vec<std::path::PathBuf> {
        let mut out = vec![];
        for e in std::fs::read_dir(p).unwrap().flatten() {
            if e.path().is_dir() {
                out.extend(walkdir(e.path()));
            } else if e.path().extension().is_some_and(|x| x == "parquet") {
                out.push(e.path());
            }
        }
        out
    }

    #[tokio::test]
    async fn cancelled_syncer_installs_nothing() {
        let mem = Arc::new(InMemory::new());
        let d = NaiveDate::from_ymd_opt(2025, 1, 2).unwrap();
        put_day(&mem, "us_stocks_sip/day_aggs_v1", d,
            "ticker,volume,open,close,high,low,window_start,transactions\nAAPL,1,1,1,1,1,1735828800000000000,1\n").await;
        let dir = tempfile::tempdir().unwrap();
        let syncer = Syncer::with_parts(FlatFiles::from_store(mem), Lake::new(dir.path()), 2, 2);
        let req = SyncRequest {
            dataset: catalog::resolve("stocks_day").unwrap(),
            from: d,
            to: d,
            force: false,
        };
        let plan = syncer.plan(&req).await.unwrap();
        syncer.cancel_handle().store(true, AtomicOrdering::SeqCst);
        let rep = syncer.run(&req.dataset, &plan, Arc::new(NoProgress)).await.unwrap();
        assert_eq!(rep.files_ok, 0);
        assert!(!Lake::new(dir.path()).has_partition("stocks_day", d));
        // an independent copy is not cancelled
        assert!(!syncer.independent().cancel_handle().load(AtomicOrdering::SeqCst));
    }

    #[tokio::test]
    async fn refuses_to_mix_prefixes_in_one_table() {
        let mem = Arc::new(InMemory::new());
        let d = NaiveDate::from_ymd_opt(2025, 1, 2).unwrap();
        let body = "ticker,volume,open,close,high,low,window_start,transactions\nAAPL,1,1,1,1,1,1735828800000000000,1\n";
        put_day(&mem, "us_stocks_sip/day_aggs_v1", d, body).await;
        put_day(&mem, "other/day_aggs_v1", d, body).await;
        let dir = tempfile::tempdir().unwrap();
        let syncer = Syncer::with_parts(FlatFiles::from_store(mem), Lake::new(dir.path()), 2, 2);
        let mut ds = catalog::resolve("stocks_day").unwrap();
        let req = SyncRequest { dataset: ds.clone(), from: d, to: d, force: false };
        let plan = syncer.plan(&req).await.unwrap();
        assert_eq!(syncer.run(&ds, &plan, Arc::new(NoProgress)).await.unwrap().files_ok, 1);
        ds.prefix = "other/day_aggs_v1".into();
        let req = SyncRequest { dataset: ds.clone(), from: d, to: d, force: true };
        let plan = syncer.plan(&req).await.unwrap();
        let rep = syncer.run(&ds, &plan, Arc::new(NoProgress)).await.unwrap();
        assert_eq!(rep.files_failed, 1);
        assert!(rep.errors[0].contains("refusing to mix"), "{:?}", rep.errors);
    }
}
