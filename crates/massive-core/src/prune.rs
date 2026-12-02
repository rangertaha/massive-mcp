//! Free disk space: delete data you no longer need.
//!
//! Always (safe): leftovers of interrupted runs under `tmp/` (older than an
//! hour, so a running sync's staging is never touched) and empty directories.
//! On request: whole tables, days before a cutoff (retention), orphan
//! partitions (on disk but not in the manifest), and query exports.
//!
//! Days are removed from the manifest first (one locked update), then their
//! files: an interruption leaves at worst orphan files, which the next prune
//! (`--orphans`) or `verify` finds — never a manifest entry claiming data that
//! is gone.
//!
//! Remote lakes (`storage.url`): removed days and tables become manifest
//! garbage and their objects are deleted once no running query can still be
//! reading them (see [`crate::remote::GC_GRACE`]); orphans are uploads no
//! manifest entry references. `path` of a remote item is its object URL.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result};
use chrono::NaiveDate;
use serde::Serialize;

use crate::lake::Lake;

/// Temp items younger than this may belong to a running sync.
const TMP_MIN_AGE: Duration = Duration::from_secs(3600);

#[derive(Debug, Clone, Default)]
pub struct PruneRequest {
    /// Delete these tables entirely.
    pub drop_tables: Vec<String>,
    /// Delete days strictly before this date ...
    pub before: Option<NaiveDate>,
    /// ... in these tables (empty = every table).
    pub tables: Vec<String>,
    /// Delete partitions that are on disk but not in the manifest.
    pub orphans: bool,
    /// Delete everything in `exports/`.
    pub exports: bool,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum PruneKind {
    Table,
    Day,
    Orphan,
    Export,
    Temp,
}

#[derive(Debug, Clone, Serialize)]
pub struct PruneItem {
    pub kind: PruneKind,
    pub table: Option<String>,
    pub date: Option<NaiveDate>,
    pub path: PathBuf,
    pub bytes: u64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct PrunePlan {
    pub items: Vec<PruneItem>,
    pub bytes: u64,
}

impl PrunePlan {
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// (count, bytes) per kind.
    pub fn by_kind(&self) -> BTreeMap<PruneKind, (usize, u64)> {
        let mut m: BTreeMap<PruneKind, (usize, u64)> = BTreeMap::new();
        for i in &self.items {
            let e = m.entry(i.kind).or_default();
            e.0 += 1;
            e.1 += i.bytes;
        }
        m
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct PruneReport {
    pub removed: usize,
    pub bytes: u64,
    pub empty_dirs: usize,
    /// Paths that could not be removed (e.g. open on Windows), with the error.
    pub errors: Vec<(PathBuf, String)>,
    /// Remote lakes: removed files still in their grace period (deleted by a
    /// later sync or prune).
    pub pending: usize,
}

/// Total size of a file or directory tree.
pub fn size_of(p: &Path) -> u64 {
    let Ok(md) = std::fs::symlink_metadata(p) else { return 0 };
    if !md.is_dir() {
        return md.len();
    }
    std::fs::read_dir(p).map(|rd| rd.flatten().map(|e| size_of(&e.path())).sum()).unwrap_or(0)
}

fn children(p: &Path) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> =
        std::fs::read_dir(p).map(|rd| rd.flatten().map(|e| e.path()).collect()).unwrap_or_default();
    v.sort();
    v
}

/// Partition directories on disk: date -> dir.
fn disk_partitions(lake: &Lake, table: &str) -> BTreeMap<NaiveDate, PathBuf> {
    let mut out = BTreeMap::new();
    for y in children(&lake.table_dir(table)).into_iter().filter(|p| p.is_dir()) {
        for m in children(&y).into_iter().filter(|p| p.is_dir()) {
            for d in children(&m) {
                let name = d.file_name().and_then(|n| n.to_str()).unwrap_or("");
                if let Some(date) = name.strip_prefix("date=").and_then(|s| s.parse().ok()) {
                    out.insert(date, d);
                }
            }
        }
    }
    out
}

/// Every table known to the manifest or present on disk.
fn all_tables(lake: &Lake, manifest: &crate::lake::Manifest) -> BTreeSet<String> {
    let mut t: BTreeSet<String> = manifest.tables.keys().cloned().collect();
    t.extend(
        children(&lake.lake_dir())
            .into_iter()
            .filter(|p| p.is_dir())
            .filter_map(|p| p.file_name().and_then(|n| n.to_str()).map(String::from)),
    );
    t
}

/// Whether no file in the directory changed in the last hour.
fn day_settled(dir: &Path, now: SystemTime) -> bool {
    children(dir).iter().all(|f| old_enough(f, now))
}

fn old_enough(p: &Path, now: SystemTime) -> bool {
    std::fs::symlink_metadata(p)
        .and_then(|m| m.modified())
        .map(|t| now.duration_since(t).unwrap_or_default() >= TMP_MIN_AGE)
        .unwrap_or(false)
}

/// What a prune would delete. Read-only.
pub fn plan(lake: &Lake, req: &PruneRequest) -> Result<PrunePlan> {
    let manifest = lake.load_manifest()?;
    let known = all_tables(lake, &manifest);
    for t in req.drop_tables.iter().chain(&req.tables) {
        anyhow::ensure!(
            known.contains(t),
            "unknown table `{t}`; local tables: {}",
            if known.is_empty() {
                "(none)".to_string()
            } else {
                known.iter().cloned().collect::<Vec<_>>().join(", ")
            }
        );
    }
    let now = SystemTime::now();
    let mut items = vec![];
    let dropped: BTreeSet<&String> = req.drop_tables.iter().collect();
    for t in &dropped {
        let dir = lake.table_dir(t);
        items.push(PruneItem {
            kind: PruneKind::Table,
            table: Some((*t).clone()),
            date: None,
            bytes: size_of(&dir),
            path: dir,
        });
    }
    if let Some(remote) = lake.remote() {
        for item in &mut items {
            let t = item.table.as_deref().unwrap_or_default();
            item.path = PathBuf::from(format!("{}/lake/{t}", remote.url()));
            item.bytes = manifest.coverage(t).parquet_bytes;
        }
        remote_days_and_orphans(lake, &manifest, req, &dropped, &mut items)?;
    }
    for t in known.iter().filter(|t| !dropped.contains(t) && !lake.is_remote()) {
        let on_disk = disk_partitions(lake, t);
        let entries = manifest.tables.get(t);
        if let Some(cut) = req.before {
            if req.tables.is_empty() || req.tables.contains(t) {
                let days: BTreeSet<NaiveDate> = on_disk
                    .keys()
                    .copied()
                    .chain(entries.into_iter().flat_map(|e| e.keys().copied()))
                    .filter(|d| *d < cut)
                    .collect();
                for d in days {
                    let path = lake.partition_dir(t, d);
                    items.push(PruneItem {
                        kind: PruneKind::Day,
                        table: Some(t.clone()),
                        date: Some(d),
                        bytes: size_of(&path),
                        path,
                    });
                }
            }
        }
        if req.orphans {
            for (d, path) in &on_disk {
                let pruned_already = req.before.is_some_and(|c| *d < c)
                    && (req.tables.is_empty() || req.tables.contains(t));
                // a sync installs a day before recording it in the manifest:
                // leave recently touched days alone
                if !pruned_already
                    && !entries.is_some_and(|e| e.contains_key(d))
                    && day_settled(path, now)
                {
                    items.push(PruneItem {
                        kind: PruneKind::Orphan,
                        table: Some(t.clone()),
                        date: Some(*d),
                        bytes: size_of(path),
                        path: path.clone(),
                    });
                }
            }
        }
    }
    if req.exports {
        for p in children(&lake.exports_dir()) {
            items.push(PruneItem {
                kind: PruneKind::Export,
                table: None,
                date: None,
                bytes: size_of(&p),
                path: p,
            });
        }
    }
    for t in children(&lake.tmp_dir()) {
        let inner = if t.is_dir() { children(&t) } else { vec![t.clone()] };
        for p in inner.into_iter().filter(|p| old_enough(p, now)) {
            items.push(PruneItem {
                kind: PruneKind::Temp,
                table: None,
                date: None,
                bytes: size_of(&p),
                path: p,
            });
        }
    }
    let bytes = items.iter().map(|i| i.bytes).sum();
    Ok(PrunePlan { items, bytes })
}

/// Remote part of [`plan`]: days before the cutoff come from the manifest,
/// orphans from listing the bucket.
fn remote_days_and_orphans(
    lake: &Lake,
    manifest: &crate::lake::Manifest,
    req: &PruneRequest,
    dropped: &BTreeSet<&String>,
    items: &mut Vec<PruneItem>,
) -> Result<()> {
    let remote = lake.remote().expect("remote lake");
    if let Some(cut) = req.before {
        for (t, days) in &manifest.tables {
            if dropped.contains(t) || !(req.tables.is_empty() || req.tables.contains(t)) {
                continue;
            }
            for (d, e) in days.range(..cut) {
                items.push(PruneItem {
                    kind: PruneKind::Day,
                    table: Some(t.clone()),
                    date: Some(*d),
                    path: PathBuf::from(format!("{}/{}", remote.url(), Lake::partition_rel(t, *d))),
                    bytes: e.parquet_bytes,
                });
            }
        }
    }
    if req.orphans {
        // list before re-reading the manifest: a day committed in between is
        // referenced, not orphaned; recent uploads may be a sync in progress
        let listed = remote.list("lake")?;
        let referenced = lake.load_manifest()?.referenced_paths();
        let min_age = chrono::Duration::from_std(TMP_MIN_AGE)?;
        let now = chrono::Utc::now();
        for o in listed {
            let Some(rel) = remote.rel(&o.location) else { continue };
            if o.location.extension() != Some("parquet")
                || referenced.contains(&rel)
                || now - o.last_modified < min_age
            {
                continue;
            }
            let table = rel.split('/').nth(1).map(String::from);
            if table.as_ref().is_some_and(|t| dropped.contains(t)) {
                continue;
            }
            items.push(PruneItem {
                kind: PruneKind::Orphan,
                date: rel.split('/').find_map(|p| p.strip_prefix("date=")?.parse().ok()),
                table,
                path: PathBuf::from(format!("{}/{rel}", remote.url())),
                bytes: o.size,
            });
        }
    }
    Ok(())
}

fn remove(p: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(p) {
        Ok(m) if m.is_dir() => std::fs::remove_dir_all(p),
        Ok(_) => std::fs::remove_file(p),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Remove empty `year=`/`month=` directories (and empty tables) under `lake/`.
fn remove_empty_dirs(lake: &Lake) -> usize {
    fn walk(p: &Path, depth: usize, n: &mut usize) -> bool {
        // returns whether `p` is (now) empty
        let mut empty = true;
        for c in children(p) {
            if c.is_dir() {
                if depth < 3 && walk(&c, depth + 1, n) {
                    if std::fs::remove_dir(&c).is_ok() {
                        *n += 1;
                    } else {
                        empty = false;
                    }
                } else {
                    empty = false;
                }
            } else {
                empty = false;
            }
        }
        empty
    }
    let mut n = 0;
    for t in children(&lake.lake_dir()).into_iter().filter(|p| p.is_dir()) {
        walk(&t, 1, &mut n);
    }
    n
}

/// Delete what `plan` lists.
pub fn apply(lake: &Lake, plan: &PrunePlan) -> Result<PruneReport> {
    // 1. forget the data in the manifest (one locked update)
    let drop: BTreeSet<&str> = plan
        .items
        .iter()
        .filter(|i| i.kind == PruneKind::Table)
        .filter_map(|i| i.table.as_deref())
        .collect();
    let days: Vec<(&str, NaiveDate)> = plan
        .items
        .iter()
        .filter(|i| i.kind == PruneKind::Day)
        .filter_map(|i| Some((i.table.as_deref()?, i.date?)))
        .collect();
    if !drop.is_empty() || !days.is_empty() {
        let now = chrono::Utc::now();
        lake.update_manifest(|m| {
            for t in &drop {
                m.remove_table(t, now);
            }
            for (t, d) in &days {
                m.remove_day(t, *d, now);
            }
        })
        .context("updating the manifest")?;
    }
    // 2. delete the files
    let mut r = PruneReport::default();
    if let Some(remote) = lake.remote() {
        let mut orphans = vec![];
        for i in &plan.items {
            match i.kind {
                // in the manifest's garbage now; deleted after the grace period
                PruneKind::Table | PruneKind::Day => {
                    r.removed += 1;
                    r.bytes += i.bytes;
                }
                PruneKind::Orphan => {
                    let url = i.path.to_string_lossy();
                    let rel = url.strip_prefix(&format!("{}/", remote.url())).unwrap_or(&url);
                    orphans.push((i, remote.path(rel)));
                }
                PruneKind::Export | PruneKind::Temp => match remove(&i.path) {
                    Ok(()) => {
                        r.removed += 1;
                        r.bytes += i.bytes;
                    }
                    Err(e) => r.errors.push((i.path.clone(), e.to_string())),
                },
            }
        }
        let (failed, err) = remote.delete(orphans.iter().map(|(_, p)| p.clone()).collect());
        if failed == 0 {
            r.removed += orphans.len();
            r.bytes += orphans.iter().map(|(i, _)| i.bytes).sum::<u64>();
        } else {
            r.errors.push((PathBuf::from(remote.url()), err.unwrap_or_default()));
        }
        let gc = lake.collect_garbage(&[]).context("deleting replaced files")?;
        r.pending = gc.pending;
        if let Some(e) = gc.error {
            r.errors.push((PathBuf::from(remote.url()), e));
        }
        return Ok(r);
    }
    for i in &plan.items {
        match remove(&i.path) {
            Ok(()) => {
                r.removed += 1;
                r.bytes += i.bytes;
            }
            Err(e) => r.errors.push((i.path.clone(), e.to_string())),
        }
    }
    r.empty_dirs = remove_empty_dirs(lake);
    Ok(r)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lake::{Manifest, ManifestEntry};

    fn entry() -> ManifestEntry {
        ManifestEntry {
            key: "k".into(),
            etag: None,
            remote_size: 1,
            rows: 1,
            parquet_bytes: 1,
            converted_at: chrono::Utc::now(),
            files: vec![],
        }
    }

    fn day(lake: &Lake, t: &str, d: NaiveDate) {
        let p = lake.partition_dir(t, d);
        std::fs::create_dir_all(&p).unwrap();
        std::fs::write(p.join("part-00000.parquet"), vec![0u8; 100]).unwrap();
    }

    #[test]
    fn retention_drop_orphans_exports() {
        let dir = tempfile::tempdir().unwrap();
        let lake = Lake::new(dir.path());
        let d = |m, n| NaiveDate::from_ymd_opt(2025, m, n).unwrap();
        let mut m = Manifest::default();
        for (t, dd) in
            [("a", d(1, 2)), ("a", d(2, 3)), ("a", d(3, 3)), ("b", d(1, 2)), ("c", d(1, 2))]
        {
            day(&lake, t, dd);
            m.insert(t, dd, entry());
        }
        day(&lake, "b", d(5, 1)); // orphan (written two hours ago)
        let part = lake.partition_dir("b", d(5, 1)).join("part-00000.parquet");
        std::fs::File::options()
            .write(true)
            .open(&part)
            .unwrap()
            .set_modified(SystemTime::now() - Duration::from_secs(7200))
            .unwrap();
        day(&lake, "b", d(5, 2)); // a just-installed day a sync hasn't recorded yet
        lake.save_manifest(&m).unwrap();
        std::fs::create_dir_all(lake.exports_dir()).unwrap();
        std::fs::write(lake.exports_dir().join("x.csv"), b"12345").unwrap();
        // a fresh temp item (a running sync) is never touched
        std::fs::create_dir_all(lake.tmp_dir().join("a")).unwrap();
        std::fs::write(lake.tmp_dir().join("a").join("busy"), b"x").unwrap();

        // default: nothing but old temp files
        assert!(plan(&lake, &PruneRequest::default()).unwrap().is_empty());
        assert!(plan(
            &lake,
            &PruneRequest { drop_tables: vec!["zz".into()], ..Default::default() }
        )
        .is_err());

        let req = PruneRequest {
            drop_tables: vec!["c".into()],
            before: Some(d(3, 1)),
            tables: vec!["a".into()],
            orphans: true,
            exports: true,
        };
        let p = plan(&lake, &req).unwrap();
        let k = p.by_kind();
        assert_eq!(k[&PruneKind::Table].0, 1);
        assert_eq!(k[&PruneKind::Day], (2, 200));
        assert_eq!(k[&PruneKind::Orphan], (1, 100));
        assert_eq!(k[&PruneKind::Export], (1, 5));
        let r = apply(&lake, &p).unwrap();
        assert!(r.errors.is_empty());
        assert_eq!(r.bytes, p.bytes);

        let m = lake.load_manifest().unwrap();
        assert_eq!(m.tables["a"].keys().copied().collect::<Vec<_>>(), [d(3, 3)]);
        assert!(m.tables.contains_key("b") && !m.tables.contains_key("c"));
        assert!(!lake.table_dir("c").exists());
        assert!(
            !lake.table_dir("a").join("year=2025").join("month=01").exists(),
            "empty dirs removed"
        );
        assert!(lake.has_partition("a", d(3, 3)) && lake.has_partition("b", d(1, 2)));
        assert!(!lake.partition_dir("b", d(5, 1)).exists());
        assert!(lake.has_partition("b", d(5, 2)), "recent unrecorded day is left alone");
        assert!(lake.tmp_dir().join("a").join("busy").exists());
        let v = crate::verify::verify(&lake, false).unwrap();
        use crate::verify::IssueKind;
        assert!(
            v.issues.iter().all(|i| i.kind == IssueKind::StaleTmp
                || (i.kind == IssueKind::Orphan && i.date == Some(d(5, 2)))),
            "{:?}",
            v.issues
        );
    }
}
