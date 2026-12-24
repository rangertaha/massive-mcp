//! Export tables (or a date range of them) from the lake, local or in a
//! bucket, into a directory, e.g. on an external drive.
//!
//! The result is itself a complete local lake (`lake/`, `state/manifest.json`)
//! in the standard Hive layout: readable by DuckDB, Polars, Spark or pandas,
//! and usable as a `data_dir` (`massive --data-dir <dir> query ...`).
//!
//! Days already exported from the same source are skipped, so an
//! interrupted or repeated export continues where it stopped. Each day is
//! written to the target's `tmp/` and moved into place in one rename, and
//! recorded in the target manifest after that: the target never claims a day
//! it doesn't fully hold.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;

use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use serde::Serialize;

use crate::lake::{Lake, ManifestEntry};

#[derive(Debug, Clone, Default)]
pub struct ExportRequest {
    /// Target directory (must exist: an unmounted drive must not silently
    /// become a folder on the system disk).
    pub dir: PathBuf,
    /// Tables to export (empty = all).
    pub tables: Vec<String>,
    /// First and last day (inclusive); `None` = unbounded.
    pub from: Option<NaiveDate>,
    pub to: Option<NaiveDate>,
}

/// What an export will copy (or did).
#[derive(Debug, Clone, Default, Serialize)]
pub struct ExportPlan {
    pub tables: Vec<String>,
    /// Days to copy.
    pub days: usize,
    /// Their Parquet size.
    pub bytes: u64,
    /// Days already in the target from the same source.
    pub up_to_date: usize,
    /// What to copy per table: (table, days, bytes), largest first.
    pub per_table: Vec<(String, usize, u64)>,
    /// Free space where the target is, if known.
    pub free_bytes: Option<u64>,
    #[serde(skip)]
    work: Vec<(String, NaiveDate, ManifestEntry)>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ExportReport {
    pub days: usize,
    pub files: usize,
    pub bytes: u64,
    pub up_to_date: usize,
    pub failed: usize,
    pub errors: Vec<String>,
}

fn same(a: &ManifestEntry, b: &ManifestEntry) -> bool {
    a.key == b.key && a.etag == b.etag && a.remote_size == b.remote_size && a.rows == b.rows
}

fn check_target(lake: &Lake, dir: &Path) -> Result<()> {
    if !dir.is_dir() {
        bail!(
            "{} does not exist. If it is on an external drive, is the drive mounted? \
             Otherwise create it first (mkdir -p {})",
            dir.display(),
            dir.display()
        );
    }
    let canon = |p: &Path| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
    if !lake.is_remote() && canon(dir) == canon(lake.root()) {
        bail!("{} is the lake itself", dir.display());
    }
    Ok(())
}

/// Free bytes on the drive holding `dir`, if known.
pub fn free_space(dir: &std::path::Path) -> Option<u64> {
    fs4::available_space(dir).ok()
}

impl ExportPlan {
    /// Bytes missing on the target drive (0 = it fits). Keeps 1 GiB free, or
    /// 1% if that is less.
    pub fn short_by(&self) -> u64 {
        let reserve = (self.bytes / 100).min(1 << 30);
        self.free_bytes.map_or(0, |free| (self.bytes + reserve).saturating_sub(free))
    }
}

/// What [`export`] would copy. Read-only.
pub fn plan(lake: &Lake, req: &ExportRequest) -> Result<ExportPlan> {
    check_target(lake, &req.dir)?;
    let m = lake.load_manifest()?;
    for t in &req.tables {
        anyhow::ensure!(
            m.tables.contains_key(t),
            "unknown table `{t}`; tables: {}",
            m.tables.keys().cloned().collect::<Vec<_>>().join(", ")
        );
    }
    let have = Lake::new(&req.dir).load_manifest()?;
    let mut p = ExportPlan::default();
    for (table, days) in &m.tables {
        if !req.tables.is_empty() && !req.tables.contains(table) {
            continue;
        }
        p.tables.push(table.clone());
        let before = (p.days, p.bytes);
        for (date, e) in days {
            if req.from.is_some_and(|f| *date < f) || req.to.is_some_and(|t| *date > t) {
                continue;
            }
            if have.get(table, *date).is_some_and(|h| same(h, e)) {
                p.up_to_date += 1;
            } else {
                p.days += 1;
                p.bytes += e.parquet_bytes;
                p.work.push((table.clone(), *date, e.clone()));
            }
        }
        if p.days > before.0 {
            p.per_table.push((table.clone(), p.days - before.0, p.bytes - before.1));
        }
    }
    p.per_table.sort_by_key(|t| std::cmp::Reverse(t.2));
    p.free_bytes = free_space(&req.dir);
    Ok(p)
}

/// Copy what `plan` lists into `req.dir` with `jobs` days in parallel.
/// `progress` gets each day's bytes; `cancel` stops it between days.
pub fn export(
    lake: &Lake,
    req: &ExportRequest,
    plan: &ExportPlan,
    jobs: usize,
    progress: &(dyn Fn(u64) + Sync),
    cancel: &AtomicBool,
) -> Result<ExportReport> {
    check_target(lake, &req.dir)?;
    let gib = |b: u64| b as f64 / (1u64 << 30) as f64;
    anyhow::ensure!(
        plan.short_by() == 0,
        "not enough space in {}: {:.1} GiB to copy, {:.1} GiB free. Choose tables or a date \
         range (largest: {})",
        req.dir.display(),
        gib(plan.bytes),
        gib(plan.free_bytes.unwrap_or(0)),
        plan.per_table
            .iter()
            .take(3)
            .map(|(t, _, b)| format!("{t} {:.1} GiB", gib(*b)))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let dst = Lake::new(&req.dir);
    // what the Massive plan can read: `backfill` on the copy skips the rest
    if crate::access::load(&dst).is_none() {
        if let Some(a) = crate::access::load(lake) {
            let _ = crate::access::save(&dst, &a);
        }
    }
    for t in &plan.tables {
        if let Some(meta) = lake.read_table_meta(t)? {
            dst.save_table_meta(t, &meta)?;
        }
    }
    let next = AtomicUsize::new(0);
    let report = Mutex::new(ExportReport { up_to_date: plan.up_to_date, ..Default::default() });
    std::thread::scope(|s| {
        for _ in 0..jobs.clamp(1, 32).min(plan.work.len().max(1)) {
            s.spawn(|| loop {
                if cancel.load(Ordering::Relaxed) {
                    break;
                }
                let i = next.fetch_add(1, Ordering::Relaxed);
                let Some((table, date, e)) = plan.work.get(i) else { break };
                match copy_day(lake, &dst, table, *date, e) {
                    Ok(files) => {
                        let mut r = report.lock().unwrap();
                        r.days += 1;
                        r.files += files;
                        r.bytes += e.parquet_bytes;
                        progress(e.parquet_bytes);
                    }
                    Err(err) => {
                        let mut r = report.lock().unwrap();
                        r.failed += 1;
                        if r.errors.len() < 20 {
                            r.errors.push(format!("{table} {date}: {err:#}"));
                        }
                    }
                }
            });
        }
    });
    let r = report.into_inner().unwrap();
    if cancel.load(Ordering::Relaxed) {
        bail!("cancelled after {} day(s); run again to continue", r.days);
    }
    Ok(r)
}

/// Copy one day's files into `dst` (staged, then renamed into place) and
/// record it. Returns the number of files.
fn copy_day(
    src: &Lake,
    dst: &Lake,
    table: &str,
    date: NaiveDate,
    e: &ManifestEntry,
) -> Result<usize> {
    let staging = crate::lake::unique_tmp(&dst.tmp_dir().join(table).join(date.to_string()));
    std::fs::create_dir_all(&staging)?;
    let r = (|| {
        let mut n = 0;
        match src.remote() {
            Some(remote) => {
                let dir = Lake::partition_rel(table, date);
                for f in &e.files {
                    remote.download(&format!("{dir}/{f}"), &staging.join(f))?;
                    n += 1;
                }
            }
            None => {
                let dir = src.partition_dir(table, date);
                if let Ok(rd) = std::fs::read_dir(&dir) {
                    for f in rd
                        .flatten()
                        .filter(|f| f.path().extension().is_some_and(|x| x == "parquet"))
                    {
                        std::fs::copy(f.path(), staging.join(f.file_name()))
                            .with_context(|| format!("copying {}", f.path().display()))?;
                        n += 1;
                    }
                }
            }
        }
        anyhow::ensure!(n > 0 || e.rows == 0, "no files found for this day");
        // durable before it becomes visible (Windows only flushes a handle
        // opened for writing)
        for f in std::fs::read_dir(&staging)?.flatten() {
            std::fs::OpenOptions::new().write(true).open(f.path())?.sync_all()?;
        }
        let mut entry = e.clone();
        entry.files.clear();
        dst.commit_day(&staging, table, date, entry)?;
        Ok(n)
    })();
    let _ = std::fs::remove_dir_all(&staging);
    r
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(rows: u64) -> ManifestEntry {
        ManifestEntry {
            key: "k".into(),
            etag: Some("e".into()),
            remote_size: 1,
            rows,
            parquet_bytes: 3,
            converted_at: chrono::Utc::now(),
            files: vec![],
        }
    }

    #[test]
    fn exports_a_range_and_resumes() {
        let src_dir = tempfile::tempdir().unwrap();
        let src = Lake::new(src_dir.path());
        let d = |day| NaiveDate::from_ymd_opt(2025, 1, day).unwrap();
        for day in 1..=5 {
            let p = src.partition_dir("t", d(day));
            std::fs::create_dir_all(&p).unwrap();
            std::fs::write(p.join("part-00000.parquet"), b"abc").unwrap();
            src.update_manifest(|m| m.insert("t", d(day), entry(1))).unwrap();
        }
        let out = tempfile::tempdir().unwrap();
        let req = ExportRequest {
            dir: out.path().into(),
            tables: vec!["t".into()],
            from: Some(d(2)),
            to: Some(d(4)),
        };
        let p = plan(&src, &req).unwrap();
        assert_eq!((p.days, p.bytes), (3, 9));
        let no = AtomicBool::new(false);
        let r = export(&src, &req, &p, 2, &|_| {}, &no).unwrap();
        assert_eq!((r.days, r.files, r.failed), (3, 3, 0), "{:?}", r.errors);
        let dst = Lake::new(out.path());
        assert!(dst.has_partition("t", d(2)) && dst.has_partition("t", d(4)));
        assert!(!dst.has_partition("t", d(1)) && !dst.has_partition("t", d(5)));
        assert_eq!(dst.load_manifest().unwrap().coverage("t").files, 3);
        // too little space is noticed before anything is written
        let full = ExportPlan { free_bytes: Some(1), ..p };
        let err = export(&src, &req, &full, 2, &|_| {}, &no).unwrap_err().to_string();
        assert!(err.contains("not enough space") && err.contains("largest: t"), "{err}");
        // nothing left to do the second time
        let again = plan(&src, &req).unwrap();
        assert_eq!((again.days, again.up_to_date), (0, 3));
    }

    #[test]
    fn refuses_a_missing_target_and_the_lake_itself() {
        let src_dir = tempfile::tempdir().unwrap();
        let src = Lake::new(src_dir.path());
        let req = ExportRequest { dir: src_dir.path().join("nope"), ..Default::default() };
        assert!(plan(&src, &req).unwrap_err().to_string().contains("does not exist"));
        let req = ExportRequest { dir: src_dir.path().into(), ..Default::default() };
        assert!(plan(&src, &req).unwrap_err().to_string().contains("is the lake itself"));
    }
}
