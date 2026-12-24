//! Lake integrity checks: manifest vs. files on disk.
//!
//! - **missing**: in the manifest, but the day's partition has no Parquet file
//! - **unreadable**: a Parquet file whose footer can't be read (truncated/corrupt)
//! - **row_mismatch**: footer row count differs from the manifest (deep mode)
//! - **orphan**: a partition on disk that the manifest doesn't know
//! - **stale_tmp**: leftover staging data under `tmp/`
//!
//! Every issue except `stale_tmp` is repaired by re-downloading that day
//! (see `massive verify --repair`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use anyhow::Result;
use chrono::NaiveDate;
use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
use serde::Serialize;

use crate::lake::Lake;

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum IssueKind {
    Missing,
    Unreadable,
    RowMismatch,
    Orphan,
    StaleTmp,
    /// Cloud: uploaded less than a day ago and not committed, as while another
    /// sync is running. Not a problem.
    Uploading,
}

#[derive(Debug, Clone, Serialize)]
pub struct Issue {
    pub kind: IssueKind,
    pub table: String,
    pub date: Option<NaiveDate>,
    pub detail: String,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct VerifyReport {
    pub tables: usize,
    pub days: usize,
    pub files: usize,
    pub rows: u64,
    pub issues: Vec<Issue>,
    /// A cloud lake: orphans are leftover uploads to delete, not lost days.
    #[serde(skip)]
    pub cloud: bool,
}

impl VerifyReport {
    pub fn ok(&self) -> bool {
        self.problems() == 0
    }

    /// Issues that need attention.
    pub fn problems(&self) -> usize {
        self.issues.iter().filter(|i| i.kind != IssueKind::Uploading).count()
    }

    /// Cloud: tables with leftover uploads, which
    /// [`Lake::collect_garbage`] deletes.
    pub fn leftovers(&self) -> BTreeSet<String> {
        let orphans = self.issues.iter().filter(|i| self.cloud && i.kind == IssueKind::Orphan);
        orphans.map(|i| i.table.clone()).collect()
    }

    /// Days to re-download per table to fix the issues found.
    pub fn repairable(&self) -> BTreeMap<String, BTreeSet<NaiveDate>> {
        let redownload = |k| match k {
            IssueKind::Missing | IssueKind::Unreadable | IssueKind::RowMismatch => true,
            IssueKind::Orphan => !self.cloud,
            IssueKind::StaleTmp | IssueKind::Uploading => false,
        };
        let mut out: BTreeMap<String, BTreeSet<NaiveDate>> = BTreeMap::new();
        for i in &self.issues {
            if let (Some(d), true) = (i.date, redownload(i.kind)) {
                out.entry(i.table.clone()).or_default().insert(d);
            }
        }
        out
    }
}

fn parquet_files(dir: &Path) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(dir)
        .map(|rd| {
            rd.flatten()
                .map(|e| e.path())
                .filter(|p| p.extension().is_some_and(|x| x == "parquet"))
                .collect()
        })
        .unwrap_or_default();
    v.sort();
    v
}

/// Partition dates on disk for a table (`year=*/month=*/date=*`).
fn disk_dates(lake: &Lake, table: &str) -> BTreeSet<NaiveDate> {
    let mut out = BTreeSet::new();
    let walk = |p: &Path| {
        std::fs::read_dir(p)
            .map(|rd| rd.flatten().map(|e| e.path()).collect::<Vec<_>>())
            .unwrap_or_default()
    };
    for y in walk(&lake.table_dir(table)) {
        for m in walk(&y) {
            for d in walk(&m) {
                let name = d.file_name().and_then(|n| n.to_str()).unwrap_or("");
                if let Some(date) = name.strip_prefix("date=").and_then(|s| s.parse().ok()) {
                    if !parquet_files(&d).is_empty() {
                        out.insert(date);
                    }
                }
            }
        }
    }
    out
}

/// Check the lake. `deep` reads every Parquet footer (row counts, readability);
/// otherwise only presence is checked (fast).
pub fn verify(lake: &Lake, deep: bool) -> Result<VerifyReport> {
    verify_with(lake, deep, &[], &|_, _| {})
}

/// [`verify`] for some tables (none = all; cloud lakes only, a local lake is
/// always checked whole). `progress` gets (days checked, days in total).
pub fn verify_with(
    lake: &Lake,
    deep: bool,
    tables: &[String],
    progress: &(dyn Fn(usize, usize) + Sync),
) -> Result<VerifyReport> {
    if lake.is_remote() {
        return verify_remote(lake, deep, tables, progress);
    }
    let manifest = lake.load_manifest()?;
    let mut r = VerifyReport::default();
    let mut tables: BTreeSet<String> = manifest.tables.keys().cloned().collect();
    tables.extend(lake.tables());
    r.tables = tables.len();
    for table in &tables {
        let entries = manifest.tables.get(table).cloned().unwrap_or_default();
        for (date, entry) in &entries {
            r.days += 1;
            if entry.rows == 0 {
                continue; // an empty day (e.g. no news) has no files
            }
            let files = parquet_files(&lake.partition_dir(table, *date));
            if files.is_empty() {
                r.issues.push(Issue {
                    kind: IssueKind::Missing,
                    table: table.clone(),
                    date: Some(*date),
                    detail: "in the manifest but no Parquet file on disk".into(),
                });
                continue;
            }
            r.files += files.len();
            if !deep {
                r.rows += entry.rows;
                continue;
            }
            let mut rows = 0u64;
            let mut bad = None;
            for f in &files {
                match std::fs::File::open(f)
                    .map_err(anyhow::Error::from)
                    .and_then(|h| Ok(SerializedFileReader::new(h)?))
                {
                    Ok(reader) => rows += reader.metadata().file_metadata().num_rows() as u64,
                    Err(e) => {
                        bad = Some(format!(
                            "{}: {e}",
                            f.file_name().unwrap_or_default().to_string_lossy()
                        ));
                        break;
                    }
                }
            }
            r.rows += rows;
            if let Some(detail) = bad {
                r.issues.push(Issue {
                    kind: IssueKind::Unreadable,
                    table: table.clone(),
                    date: Some(*date),
                    detail,
                });
            } else if rows != entry.rows {
                r.issues.push(Issue {
                    kind: IssueKind::RowMismatch,
                    table: table.clone(),
                    date: Some(*date),
                    detail: format!("{rows} rows on disk, manifest says {}", entry.rows),
                });
            }
        }
        for date in disk_dates(lake, table) {
            if !entries.contains_key(&date) {
                r.issues.push(Issue {
                    kind: IssueKind::Orphan,
                    table: table.clone(),
                    date: Some(date),
                    detail: "on disk but not in the manifest".into(),
                });
            }
        }
    }
    // leftovers of interrupted runs (normal while a sync is running)
    if let Ok(rd) = std::fs::read_dir(lake.tmp_dir()) {
        for t in rd.flatten() {
            let n = std::fs::read_dir(t.path()).map(|x| x.count()).unwrap_or(0);
            if n > 0 {
                r.issues.push(Issue {
                    kind: IssueKind::StaleTmp,
                    table: t.file_name().to_string_lossy().into_owned(),
                    date: None,
                    detail: format!("{n} staging item(s) in tmp/ (normal only while a sync runs)"),
                });
            }
        }
    }
    r.issues.sort_by(|a, b| (a.kind, &a.table, a.date).cmp(&(b.kind, &b.table, b.date)));
    Ok(r)
}

/// [`verify`] for a lake in object storage: every file the manifest commits
/// must exist with a readable footer (deep); uncommitted uploads are orphans
/// (normal briefly while a sync uploads; removed by the next sync after a day).
fn verify_remote(
    lake: &Lake,
    deep: bool,
    only: &[String],
    progress: &(dyn Fn(usize, usize) + Sync),
) -> Result<VerifyReport> {
    let remote = lake.remote().expect("remote lake");
    let wanted = |t: &str| only.is_empty() || only.iter().any(|o| o == t);
    // list before reading the manifest: a day committed in between is not
    // reported as an orphan
    let mut objects: BTreeMap<String, (u64, chrono::DateTime<chrono::Utc>)> = BTreeMap::new();
    let prefixes: Vec<String> = match only {
        [] => vec!["lake".into()],
        tables => tables.iter().map(|t| format!("lake/{t}")).collect(),
    };
    for o in prefixes.iter().map(|p| remote.list(p)).collect::<Result<Vec<_>>>()?.concat() {
        if o.location.extension() == Some("parquet") {
            if let Some(rel) = remote.rel(&o.location) {
                objects.insert(rel, (o.size, o.last_modified));
            }
        }
    }
    let manifest = lake.load_manifest()?;
    let referenced = manifest.referenced_paths();
    let mut r = VerifyReport { cloud: true, ..Default::default() };
    let mut days = vec![];
    for (table, entries) in manifest.tables.iter().filter(|(t, _)| wanted(t)) {
        r.tables += 1;
        days.extend(entries.iter().map(|(date, e)| (table, *date, e)));
    }
    r.days = days.len();

    // One day: (files, rows, issue).
    let check = |(table, date, entry): &(&String, NaiveDate, &crate::lake::ManifestEntry)| {
        let issue =
            |kind, detail| Issue { kind, table: table.to_string(), date: Some(*date), detail };
        if entry.rows == 0 {
            return (0, 0, None); // an empty day (e.g. no news) has no files
        }
        if entry.files.is_empty() {
            let i = issue(IssueKind::Missing, "manifest lists no files".to_string());
            return (0, 0, Some(i));
        }
        let dir = Lake::partition_rel(table, *date);
        let rels: Vec<String> = entry.files.iter().map(|f| format!("{dir}/{f}")).collect();
        let missing = rels.iter().filter(|p| !objects.contains_key(*p)).count();
        if missing > 0 {
            let detail = format!("{missing} of {} file(s) missing", rels.len());
            return (0, 0, Some(issue(IssueKind::Missing, detail)));
        }
        // queries rely on the sizes in the manifest
        let stored: u64 = rels.iter().map(|p| objects[p].0).sum();
        if entry.parquet_bytes > 0 && stored != entry.parquet_bytes {
            let detail =
                format!("{stored} bytes in storage, manifest says {}", entry.parquet_bytes);
            return (rels.len(), entry.rows, Some(issue(IssueKind::Unreadable, detail)));
        }
        if !deep {
            return (rels.len(), entry.rows, None);
        }
        let mut rows = 0u64;
        for (rel, f) in rels.iter().zip(&entry.files) {
            match remote.parquet_rows(rel, objects[rel].0) {
                Ok(n) => rows += n,
                Err(e) => {
                    let i = issue(IssueKind::Unreadable, format!("{f}: {e:#}"));
                    return (rels.len(), rows, Some(i));
                }
            }
        }
        let bad = (rows != entry.rows).then(|| {
            let detail = format!("{rows} rows in storage, manifest says {}", entry.rows);
            issue(IssueKind::RowMismatch, detail)
        });
        (rels.len(), rows, bad)
    };
    // Checking a file is one small request, i.e. almost only waiting.
    let next = std::sync::atomic::AtomicUsize::new(0);
    let done = std::sync::Mutex::new((0usize, &mut r));
    std::thread::scope(|s| {
        for _ in 0..if deep { VERIFY_JOBS } else { 1 } {
            s.spawn(|| loop {
                let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let Some(day) = days.get(i) else { break };
                let (files, rows, issue) = check(day);
                let mut d = done.lock().unwrap();
                d.0 += 1;
                d.1.files += files;
                d.1.rows += rows;
                d.1.issues.extend(issue);
                progress(d.0, days.len());
            });
        }
    });

    // uploads nothing references, per day: (files, any less than a day old)
    let mut orphans: BTreeMap<(String, Option<NaiveDate>), (usize, bool)> = BTreeMap::new();
    let now = chrono::Utc::now();
    let day = chrono::Duration::from_std(crate::remote::ORPHAN_AGE)?;
    for (rel, (_, modified)) in objects.iter().filter(|(p, _)| !referenced.contains(*p)) {
        let table = rel.split('/').nth(1).unwrap_or_default().to_string();
        let date = rel.split('/').find_map(|p| p.strip_prefix("date=")?.parse().ok());
        let o = orphans.entry((table, date)).or_default();
        o.0 += 1;
        o.1 |= now - *modified <= day;
    }
    for ((table, date), (n, recent)) in orphans {
        let (kind, detail) = if recent {
            (
                IssueKind::Uploading,
                format!("{n} file(s) not committed yet: a sync is running, or was interrupted"),
            )
        } else {
            (
                IssueKind::Orphan,
                format!("{n} leftover upload(s); harmless, deleted by the next sync or --repair"),
            )
        };
        r.issues.push(Issue { kind, table, date, detail });
    }
    r.issues.sort_by(|a, b| (a.kind, &a.table, a.date).cmp(&(b.kind, &b.table, b.date)));
    Ok(r)
}

/// Files checked at once by a deep check of a cloud lake.
const VERIFY_JOBS: usize = 32;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lake::{Lake, ManifestEntry};

    fn entry(rows: u64) -> ManifestEntry {
        ManifestEntry {
            key: "k".into(),
            etag: None,
            remote_size: 1,
            rows,
            parquet_bytes: 1,
            converted_at: chrono::Utc::now(),
            files: vec![],
        }
    }

    #[test]
    fn finds_missing_corrupt_mismatched_and_orphans() {
        let dir = tempfile::tempdir().unwrap();
        let lake = Lake::new(dir.path());
        let ds = crate::catalog::resolve("stocks_day").unwrap();
        let src = dir.path().join("x.csv");
        std::fs::write(
            &src,
            "ticker,volume,open,close,high,low,window_start,transactions\nA,1,1,1,1,1,1735828800000000000,1\nB,1,1,1,1,1,1735828800000000000,1\n",
        )
        .unwrap();
        let d = |n| NaiveDate::from_ymd_opt(2025, 1, n).unwrap();
        // good day (2 rows), mismatched day (manifest says 5), missing day, corrupt day, orphan day
        for day in [2, 3, 6, 7] {
            crate::convert::convert_file(
                &ds,
                &src,
                &lake.parquet_path("stocks_day", d(day)),
                &Default::default(),
            )
            .unwrap();
        }
        std::fs::write(lake.parquet_path("stocks_day", d(6)), b"not parquet").unwrap();
        let mut m = crate::lake::Manifest::default();
        m.insert("stocks_day", d(2), entry(2));
        m.insert("stocks_day", d(3), entry(5));
        m.insert("stocks_day", d(4), entry(2));
        m.insert("stocks_day", d(6), entry(2));
        lake.save_manifest(&m).unwrap();

        let fast = verify(&lake, false).unwrap();
        let kinds: Vec<_> =
            fast.issues.iter().map(|i| (i.kind, i.date.unwrap().day0() + 1)).collect();
        assert_eq!(kinds, [(IssueKind::Missing, 4), (IssueKind::Orphan, 7)]);

        let deep = verify(&lake, true).unwrap();
        let kinds: Vec<_> =
            deep.issues.iter().map(|i| (i.kind, i.date.unwrap().day0() + 1)).collect();
        assert_eq!(
            kinds,
            [
                (IssueKind::Missing, 4),
                (IssueKind::Unreadable, 6),
                (IssueKind::RowMismatch, 3),
                (IssueKind::Orphan, 7)
            ]
        );
        let fix = deep.repairable();
        assert_eq!(fix["stocks_day"].len(), 4);
    }

    use chrono::Datelike;
}
