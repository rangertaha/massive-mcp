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
    for t in known.iter().filter(|t| !dropped.contains(t)) {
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
        lake.update_manifest(|m| {
            for t in &drop {
                m.tables.remove(*t);
            }
            for (t, d) in &days {
                if let Some(e) = m.tables.get_mut(*t) {
                    e.remove(d);
                    if e.is_empty() {
                        m.tables.remove(*t);
                    }
                }
            }
        })
        .context("updating the manifest")?;
    }
    // 2. delete the files
    let mut r = PruneReport::default();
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
