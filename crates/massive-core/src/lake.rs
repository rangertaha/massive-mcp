//! On-disk Parquet lake layout and sync manifest.
//!
//! ```text
//! <data_dir>/lake/<table>/year=YYYY/month=MM/date=YYYY-MM-DD/part-NNNNN.parquet
//! <data_dir>/state/manifest.json
//! <data_dir>/tmp/        (staging dirs for in-flight days; stale ones removed after 24h)
//! <data_dir>/exports/    (spilled query results)
//! ```

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use chrono::{DateTime, Datelike, NaiveDate, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone)]
pub struct Lake {
    root: PathBuf,
}

impl Lake {
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self { root: data_dir.into() }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }
    pub fn lake_dir(&self) -> PathBuf {
        self.root.join("lake")
    }
    pub fn table_dir(&self, table: &str) -> PathBuf {
        self.lake_dir().join(table)
    }
    pub fn tmp_dir(&self) -> PathBuf {
        self.root.join("tmp")
    }
    pub fn exports_dir(&self) -> PathBuf {
        self.root.join("exports")
    }
    pub fn manifest_path(&self) -> PathBuf {
        self.root.join("state").join("manifest.json")
    }

    /// `lake/<table>/year=YYYY/month=MM/date=YYYY-MM-DD/` — one day's files
    /// (`part-NNNNN.parquet`; older lakes have a single `data.parquet`).
    pub fn partition_dir(&self, table: &str, date: NaiveDate) -> PathBuf {
        self.table_dir(table)
            .join(format!("year={}", date.year()))
            .join(format!("month={:02}", date.month()))
            .join(format!("date={date}"))
    }

    /// Single-file path inside a partition (legacy layout; used by tests/tools).
    pub fn parquet_path(&self, table: &str, date: NaiveDate) -> PathBuf {
        self.partition_dir(table, date).join("data.parquet")
    }

    /// Whether a day has at least one Parquet file.
    pub fn has_partition(&self, table: &str, date: NaiveDate) -> bool {
        std::fs::read_dir(self.partition_dir(table, date)).is_ok_and(|rd| {
            rd.flatten().any(|e| e.path().extension().is_some_and(|x| x == "parquet"))
        })
    }

    /// Replace a day's partition directory with `staging` (a fully written
    /// directory of part files on the same filesystem, normally under `tmp/`)
    /// using two renames: readers see the old set of files or the new one,
    /// never a mix — though for an instant the day may be absent. On failure
    /// the previous version is put back (or the error says where it is).
    pub fn install_partition(&self, staging: &Path, table: &str, date: NaiveDate) -> Result<()> {
        let dest = self.partition_dir(table, date);
        if let Some(parent) = dest.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let old = if dest.exists() {
            let old = unique_tmp(&self.tmp_dir().join(table).join(format!("old-{date}")));
            std::fs::create_dir_all(old.parent().unwrap())?;
            std::fs::rename(&dest, &old)
                .with_context(|| format!("moving aside {}", dest.display()))?;
            Some(old)
        } else {
            None
        };
        if let Err(e) = std::fs::rename(staging, &dest) {
            if let Some(old) = &old {
                if let Err(back) = std::fs::rename(old, &dest) {
                    return Err(e).with_context(|| {
                        format!(
                            "installing {}; restoring the previous version also failed ({back}); \
                             it is at {}",
                            dest.display(),
                            old.display()
                        )
                    });
                }
            }
            return Err(e).with_context(|| format!("installing {}", dest.display()));
        }
        if let Some(old) = old {
            let _ = std::fs::remove_dir_all(old);
        }
        Ok(())
    }

    /// Tables present on disk (directories under `lake/` containing at least one parquet file).
    pub fn tables(&self) -> Vec<String> {
        let Ok(rd) = std::fs::read_dir(self.lake_dir()) else { return vec![] };
        let mut out: Vec<String> = rd
            .filter_map(|e| e.ok())
            .filter(|e| e.path().is_dir() && has_parquet(&e.path()))
            .filter_map(|e| e.file_name().into_string().ok())
            .collect();
        out.sort();
        out
    }

    pub fn table_meta_path(&self, table: &str) -> PathBuf {
        self.table_dir(table).join(TABLE_META)
    }

    /// Table metadata; `None` if missing or unreadable (callers that only
    /// optimise, like the engine, treat that as "no declared order").
    pub fn load_table_meta(&self, table: &str) -> Option<TableMeta> {
        self.read_table_meta(table).ok().flatten()
    }

    /// Table metadata; `Ok(None)` if missing, an error if present but corrupt
    /// (writers must not silently replace it with defaults).
    pub fn read_table_meta(&self, table: &str) -> Result<Option<TableMeta>> {
        let p = self.table_meta_path(table);
        match std::fs::read_to_string(&p) {
            Ok(s) => Ok(Some(
                serde_json::from_str(&s).with_context(|| format!("parsing {}", p.display()))?,
            )),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e).with_context(|| format!("reading {}", p.display())),
        }
    }

    pub fn save_table_meta(&self, table: &str, meta: &TableMeta) -> Result<()> {
        write_atomic(&self.table_meta_path(table), &serde_json::to_vec_pretty(meta)?)
    }

    pub fn manifest_lock_path(&self) -> PathBuf {
        self.root.join("state").join("manifest.lock")
    }

    /// Read-modify-write the manifest under an exclusive cross-process lock,
    /// so concurrent syncs (threads, MCP jobs, separate CLI processes) never
    /// lose each other's entries. Blocking: call from a blocking context.
    pub fn update_manifest(&self, f: impl FnOnce(&mut Manifest)) -> Result<()> {
        let _lock = FileLock::acquire(&self.manifest_lock_path())?;
        let mut m = self.load_manifest()?;
        f(&mut m);
        self.save_manifest(&m)
    }

    pub fn load_manifest(&self) -> Result<Manifest> {
        let p = self.manifest_path();
        if !p.exists() {
            // An interrupted replace (Windows: target removed, rename failed)
            // leaves the complete new manifest in its temp file: use it
            // rather than an empty manifest, which would re-download all.
            if let Some(m) = recover_tmp(&p) {
                tracing::warn!("{} was missing; recovered it from a temp copy", p.display());
                return Ok(m);
            }
            return Ok(Manifest::default());
        }
        let s = std::fs::read_to_string(&p)?;
        serde_json::from_str(&s).with_context(|| format!("parsing {}", p.display()))
    }

    pub fn save_manifest(&self, m: &Manifest) -> Result<()> {
        let p = self.manifest_path();
        write_atomic(&p, serde_json::to_vec_pretty(m)?.as_slice())
    }
}

fn has_parquet(dir: &Path) -> bool {
    let Ok(rd) = std::fs::read_dir(dir) else { return false };
    rd.filter_map(|e| e.ok()).any(|e| {
        let p = e.path();
        if p.is_dir() {
            has_parquet(&p)
        } else {
            p.extension().is_some_and(|x| x == "parquet")
        }
    })
}

/// A temp path next to `path` that no other writer (thread or process) uses:
/// `<name>.<pid>-<counter>-<nanos>.tmp`. Ends in `.tmp` so listings ignore it.
pub fn unique_tmp(path: &Path) -> PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    let name = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    path.with_file_name(format!("{name}.{}-{n}-{nanos}.tmp", std::process::id()))
}

/// Newest parseable `<manifest>.<…>.tmp` left next to a missing manifest.
fn recover_tmp(path: &Path) -> Option<Manifest> {
    let name = path.file_name()?.to_str()?.to_string();
    let mut tmps: Vec<(std::time::SystemTime, PathBuf)> = std::fs::read_dir(path.parent()?)
        .ok()?
        .flatten()
        .filter(|e| {
            let n = e.file_name().to_string_lossy().into_owned();
            n.starts_with(&format!("{name}.")) && n.ends_with(".tmp")
        })
        .filter_map(|e| Some((e.metadata().ok()?.modified().ok()?, e.path())))
        .collect();
    tmps.sort();
    tmps.into_iter().rev().find_map(|(_, p)| {
        let m = serde_json::from_str(&std::fs::read_to_string(&p).ok()?).ok()?;
        let _ = std::fs::rename(&p, path);
        Some(m)
    })
}

/// Write to a unique temp file next to `path`, then rename it over `path`.
pub fn write_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = unique_tmp(path);
    if let Err(e) = std::fs::write(&tmp, bytes) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e).with_context(|| format!("writing {}", tmp.display()));
    }
    replace_file(&tmp, path)
}

/// Move `from` onto `to`, replacing it. Never deletes `to` unless `from`
/// exists and a plain rename failed (Windows: target locked / exists).
pub fn replace_file(from: &Path, to: &Path) -> Result<()> {
    if let Some(parent) = to.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let ctx = || format!("renaming {} -> {}", from.display(), to.display());
    match std::fs::rename(from, to) {
        Ok(()) => Ok(()),
        Err(e) if !from.exists() => Err(e).with_context(ctx),
        Err(e) if cfg!(windows) && to.exists() => {
            tracing::debug!("rename failed ({e}); replacing {}", to.display());
            std::fs::remove_file(to).with_context(ctx)?;
            std::fs::rename(from, to).with_context(ctx)
        }
        Err(e) => Err(e).with_context(ctx),
    }
}

/// Exclusive cross-process lock on a file (released on drop). Blocks until acquired.
pub struct FileLock {
    _file: std::fs::File,
}

impl FileLock {
    pub fn acquire(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path)
            .with_context(|| format!("opening lock {}", path.display()))?;
        file.lock().with_context(|| format!("locking {}", path.display()))?;
        Ok(Self { _file: file })
    }
}

/// Per-table metadata file name (ignored by the Parquet listing).
pub const TABLE_META: &str = "_table.json";

/// Physical properties of a table's files, used by the engine for optimisation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TableMeta {
    pub prefix: String,
    /// Every file is sorted ascending (nulls last) by these columns.
    pub sorted_by: Vec<String>,
    /// CSV column types fixed by the first converted file (`name -> type tag`:
    /// `int64`, `float64`, `utf8`, `bool`), so later days parse identically.
    #[serde(default)]
    pub columns: BTreeMap<String, String>,
    /// False until the first file has been written, i.e. `sorted_by` is not
    /// yet known (a new table must not inherit an empty or guessed order).
    #[serde(default = "default_true")]
    pub sort_known: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ManifestEntry {
    pub key: String,
    pub etag: Option<String>,
    pub remote_size: u64,
    pub rows: u64,
    pub parquet_bytes: u64,
    pub converted_at: DateTime<Utc>,
}

/// `table -> date -> entry`
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Manifest {
    pub tables: BTreeMap<String, BTreeMap<NaiveDate, ManifestEntry>>,
}

impl Manifest {
    pub fn get(&self, table: &str, date: NaiveDate) -> Option<&ManifestEntry> {
        self.tables.get(table)?.get(&date)
    }
    pub fn insert(&mut self, table: &str, date: NaiveDate, e: ManifestEntry) {
        self.tables.entry(table.into()).or_default().insert(date, e);
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct TableCoverage {
    pub table: String,
    pub files: usize,
    pub rows: u64,
    pub parquet_bytes: u64,
    pub first_date: Option<NaiveDate>,
    pub last_date: Option<NaiveDate>,
}

impl Manifest {
    pub fn coverage(&self, table: &str) -> TableCoverage {
        let entries = self.tables.get(table);
        TableCoverage {
            table: table.into(),
            files: entries.map_or(0, |e| e.len()),
            rows: entries.map_or(0, |e| e.values().map(|x| x.rows).sum()),
            parquet_bytes: entries.map_or(0, |e| e.values().map(|x| x.parquet_bytes).sum()),
            first_date: entries.and_then(|e| e.keys().next().copied()),
            last_date: entries.and_then(|e| e.keys().next_back().copied()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_manifest_is_recovered_from_its_temp_copy() {
        let dir = tempfile::tempdir().unwrap();
        let lake = Lake::new(dir.path());
        let d = NaiveDate::from_ymd_opt(2025, 1, 2).unwrap();
        let mut m = Manifest::default();
        m.insert(
            "t",
            d,
            ManifestEntry {
                key: "k".into(),
                etag: None,
                remote_size: 1,
                rows: 7,
                parquet_bytes: 1,
                converted_at: Utc::now(),
            },
        );
        let tmp = unique_tmp(&lake.manifest_path());
        std::fs::create_dir_all(tmp.parent().unwrap()).unwrap();
        std::fs::write(&tmp, serde_json::to_vec(&m).unwrap()).unwrap();
        assert_eq!(lake.load_manifest().unwrap().get("t", d).unwrap().rows, 7);
        assert!(lake.manifest_path().exists() && !tmp.exists());
    }

    #[test]
    fn concurrent_manifest_updates_lose_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let root = root.clone();
                std::thread::spawn(move || {
                    // a separate Lake per thread, like separate syncers/processes
                    let lake = Lake::new(&root);
                    for d in 0..25 {
                        let date =
                            NaiveDate::from_ymd_opt(2025, 1, 1).unwrap() + chrono::Days::new(d);
                        lake.update_manifest(|m| {
                            m.insert(
                                &format!("t{t}"),
                                date,
                                ManifestEntry {
                                    key: "k".into(),
                                    etag: None,
                                    remote_size: 1,
                                    rows: 1,
                                    parquet_bytes: 1,
                                    converted_at: Utc::now(),
                                },
                            )
                        })
                        .unwrap();
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        let m = Lake::new(&root).load_manifest().unwrap();
        for t in 0..8 {
            assert_eq!(m.coverage(&format!("t{t}")).files, 25);
        }
    }

    #[test]
    fn replace_file_never_deletes_target_when_source_missing() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("manifest.json");
        std::fs::write(&target, "keep").unwrap();
        assert!(replace_file(&dir.path().join("gone.tmp"), &target).is_err());
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "keep");
    }

    #[test]
    fn layout_and_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let lake = Lake::new(dir.path());
        let d = NaiveDate::from_ymd_opt(2025, 3, 7).unwrap();
        let p = lake.parquet_path("stocks_day", d);
        assert!(
            p.ends_with(Path::new("stocks_day/year=2025/month=03/date=2025-03-07/data.parquet"))
        );

        let mut m = Manifest::default();
        m.insert(
            "stocks_day",
            d,
            ManifestEntry {
                key: "k".into(),
                etag: Some("e".into()),
                remote_size: 1,
                rows: 10,
                parquet_bytes: 5,
                converted_at: Utc::now(),
            },
        );
        lake.save_manifest(&m).unwrap();
        lake.save_manifest(&m).unwrap(); // overwrite works
        let back = lake.load_manifest().unwrap();
        assert_eq!(back.coverage("stocks_day").rows, 10);
        assert_eq!(back.coverage("stocks_day").first_date, Some(d));
    }
}
