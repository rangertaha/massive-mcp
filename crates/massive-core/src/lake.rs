//! On-disk Parquet lake layout and sync manifest.
//!
//! ```text
//! <data_dir>/lake/<table>/year=YYYY/month=MM/date=YYYY-MM-DD/part-NNNNN.parquet
//! <data_dir>/state/manifest.json
//! <data_dir>/tmp/        (staging dirs for in-flight days; stale ones removed after 24h)
//! <data_dir>/exports/    (spilled query results)
//! ```
//!
//! With `storage.url` set, `lake/` and the manifest live in a bucket instead
//! (same table layout below the URL; the manifest is one file per table,
//! `state/manifest/<table>.json`) and the data dir keeps only `tmp/`,
//! `exports/` and local caches. See [`crate::remote`] for how writes commit.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use anyhow::{Context, Result};
use chrono::{DateTime, Datelike, NaiveDate, Utc};
use serde::{Deserialize, Serialize};

pub use crate::remote::Garbage;
use crate::remote::{Remote, GC_GRACE, ORPHAN_AGE};

#[derive(Debug, Clone)]
pub struct Lake {
    root: PathBuf,
    /// Where tables and the manifest live when not under `root`.
    remote: Option<Remote>,
    /// Remote: the pre-sharding single-file manifest has been checked for
    /// (and migrated) by this lake handle.
    migrated: Arc<AtomicBool>,
}

/// Remote lakes keep one manifest file per table, so a commit rewrites only
/// its own table's file (small) and only same-table writers contend.
const SHARD_DIR: &str = "state/manifest";
/// Pre-sharding remote manifest; migrated into shards on first use.
const LEGACY_MANIFEST_REL: &str = "state/manifest.json";

fn shard_rel(table: &str) -> String {
    format!("{SHARD_DIR}/{table}.json")
}

/// One table's part of a remote manifest.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct TableShard {
    #[serde(default)]
    days: BTreeMap<NaiveDate, ManifestEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    garbage: Vec<Garbage>,
}

/// The table a garbage path (`lake/<table>/...`) belongs to.
fn garbage_table(path: &str) -> String {
    path.split('/').nth(1).unwrap_or_default().to_string()
}

fn split_manifest(m: Manifest) -> BTreeMap<String, TableShard> {
    let mut out: BTreeMap<String, TableShard> =
        m.tables.into_iter().map(|(t, days)| (t, TableShard { days, garbage: vec![] })).collect();
    for g in m.garbage {
        out.entry(garbage_table(&g.path)).or_default().garbage.push(g);
    }
    out
}

fn join_shards<'a>(shards: impl IntoIterator<Item = (&'a String, &'a TableShard)>) -> Manifest {
    let mut m = Manifest::default();
    for (t, s) in shards {
        if !s.days.is_empty() {
            m.tables.insert(t.clone(), s.days.clone());
        }
        m.garbage.extend(s.garbage.iter().cloned());
    }
    m
}

impl Lake {
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self { root: data_dir.into(), remote: None, migrated: Default::default() }
    }

    /// The lake `cfg` describes, with `data_dir` as its local working dir
    /// (and its home, unless `storage.url` puts the data in a bucket).
    pub fn for_config(cfg: &crate::Config, data_dir: impl Into<PathBuf>) -> Result<Self> {
        let lake = Self::new(data_dir);
        Ok(match cfg.storage_spec() {
            Some(spec) => lake.with_remote(Remote::open(&spec)?),
            None => lake,
        })
    }

    /// Keep tables and the manifest in `remote`.
    pub fn with_remote(mut self, remote: Remote) -> Self {
        self.remote = Some(remote);
        self
    }

    pub fn remote(&self) -> Option<&Remote> {
        self.remote.as_ref()
    }

    pub fn is_remote(&self) -> bool {
        self.remote.is_some()
    }

    /// Where the data lives, for messages: a URL or the local lake dir.
    pub fn location(&self) -> String {
        match &self.remote {
            Some(r) => r.url(),
            None => self.lake_dir().display().to_string(),
        }
    }

    /// `lake/<table>/year=YYYY/month=MM/date=D`, relative to a remote root.
    pub fn partition_rel(table: &str, date: NaiveDate) -> String {
        format!("lake/{table}/year={}/month={:02}/date={date}", date.year(), date.month())
    }

    fn table_meta_rel(table: &str) -> String {
        format!("lake/{table}/{TABLE_META}")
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

    /// Whether a day has at least one Parquet file (remote: committed files).
    pub fn has_partition(&self, table: &str, date: NaiveDate) -> bool {
        if self.remote.is_some() {
            return self.load_manifest().is_ok_and(|m| {
                m.get(table, date).is_some_and(|e| self.entry_installed(table, date, e))
            });
        }
        std::fs::read_dir(self.partition_dir(table, date)).is_ok_and(|rd| {
            rd.flatten().any(|e| e.path().extension().is_some_and(|x| x == "parquet"))
        })
    }

    /// Whether the files a manifest entry describes are in place. Remote
    /// entries list their files (the manifest is the commit), local ones are
    /// checked on disk.
    pub fn entry_installed(&self, table: &str, date: NaiveDate, e: &ManifestEntry) -> bool {
        match &self.remote {
            Some(_) => !e.files.is_empty(),
            None => self.has_partition(table, date),
        }
    }

    /// Make a converted day (`staging`: a directory of part files) visible
    /// and record it in the manifest. Local: swap the partition directory in,
    /// then record. Remote: upload under fresh names, then commit them in the
    /// manifest; the replaced version becomes garbage.
    pub fn commit_day(
        &self,
        staging: &Path,
        table: &str,
        date: NaiveDate,
        entry: ManifestEntry,
    ) -> Result<ManifestEntry> {
        // also when copied from another lake
        let snapshot = crate::tickers::is_snapshot_entry(&entry);
        self.commit(staging, table, date, entry, snapshot)
    }

    /// `only_day`: `date` becomes the table's only day. Cloud lakes switch
    /// over in one step. In a local lake, a reader may see both days for the
    /// instant between the install and the removal.
    fn commit(
        &self,
        staging: &Path,
        table: &str,
        date: NaiveDate,
        mut entry: ManifestEntry,
        only_day: bool,
    ) -> Result<ManifestEntry> {
        let Some(remote) = &self.remote else {
            self.install_partition(staging, table, date)?;
            entry.files.clear();
            let mut replaced = vec![];
            self.update_manifest(|m| {
                if only_day {
                    let days = m.tables.get(table).into_iter().flat_map(|d| d.keys());
                    replaced = days.filter(|d| **d != date).copied().collect();
                    for d in &replaced {
                        m.remove_day(table, *d, Utc::now());
                    }
                }
                m.insert(table, date, entry.clone())
            })?;
            for d in replaced {
                let dir = self.partition_dir(table, d);
                match std::fs::remove_dir_all(&dir) {
                    Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                        return Err(e).with_context(|| format!("removing {}", dir.display()))
                    }
                    _ => {}
                }
            }
            return Ok(entry);
        };
        let mut parts: Vec<PathBuf> = std::fs::read_dir(staging)
            .with_context(|| format!("reading {}", staging.display()))?
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().is_some_and(|x| x == "parquet"))
            .collect();
        parts.sort();
        let dir = Self::partition_rel(table, date);
        let run = crate::remote::run_id();
        let mut uploaded = vec![];
        let mut names = vec![];
        for p in &parts {
            let name = format!("{run}-{}", p.file_name().unwrap_or_default().to_string_lossy());
            let rel = format!("{dir}/{name}");
            if let Err(e) = remote.upload(p, &rel) {
                remote.delete(uploaded);
                return Err(e);
            }
            uploaded.push(remote.path(&rel));
            names.push(name);
        }
        entry.files = names;
        let now = Utc::now();
        // only this table's manifest file is rewritten
        let committed = self.update_shard(remote, table, |s| {
            if let Some(prev) = s.days.get(&date) {
                let replaced: Vec<Garbage> = prev
                    .files
                    .iter()
                    .filter(|f| !entry.files.contains(f))
                    .map(|f| Garbage { path: format!("{dir}/{f}"), since: now })
                    .collect();
                s.garbage.extend(replaced);
            }
            if only_day {
                for (d, old) in std::mem::take(&mut s.days) {
                    if d != date {
                        let dir = Self::partition_rel(table, d);
                        s.garbage.extend(
                            old.files
                                .iter()
                                .map(|f| Garbage { path: format!("{dir}/{f}"), since: now }),
                        );
                    }
                }
            }
            s.days.insert(date, entry.clone());
        });
        if let Err(e) = committed {
            remote.delete(uploaded);
            return Err(e);
        }
        Ok(entry)
    }

    /// Add part files (a directory of `*.parquet` in `staging`) to a day,
    /// for live ingestion. Only days without a complete source are appended
    /// to: if the day is already backed by a flat file (its entry's key does
    /// not start with `key_prefix`), nothing is written and `Ok(false)` is
    /// returned. A later flat-file sync replaces the live parts as usual.
    pub fn append_day(
        &self,
        staging: &Path,
        table: &str,
        date: NaiveDate,
        rows: u64,
        key_prefix: &str,
    ) -> Result<bool> {
        let mut parts: Vec<(PathBuf, u64)> = std::fs::read_dir(staging)
            .with_context(|| format!("reading {}", staging.display()))?
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().is_some_and(|x| x == "parquet"))
            .map(|p| {
                let n = std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0);
                (p, n)
            })
            .collect();
        parts.sort();
        if parts.is_empty() {
            return Ok(true);
        }
        let bytes: u64 = parts.iter().map(|(_, n)| n).sum();
        let live = |e: Option<&ManifestEntry>| e.is_none_or(|e| e.key.starts_with(key_prefix));
        if !live(self.load_manifest()?.get(table, date)) {
            return Ok(false);
        }
        let run = crate::remote::run_id();
        let names: Vec<String> = parts
            .iter()
            .map(|(p, _)| format!("{run}-{}", p.file_name().unwrap_or_default().to_string_lossy()))
            .collect();
        let now = Utc::now();
        let accepted = std::cell::Cell::new(true);
        let add = |e: Option<&mut ManifestEntry>| -> Option<ManifestEntry> {
            match e {
                None => Some(ManifestEntry {
                    key: format!("{key_prefix}{table}/{date}"),
                    etag: None,
                    remote_size: 0,
                    rows,
                    parquet_bytes: bytes,
                    converted_at: now,
                    files: names.clone(),
                }),
                Some(e) if !e.key.starts_with(key_prefix) => {
                    accepted.set(false);
                    None
                }
                // a retried write that had landed: already added
                Some(e) if e.files.contains(&names[0]) => None,
                Some(e) => {
                    e.files.extend(names.iter().cloned());
                    e.rows += rows;
                    e.parquet_bytes += bytes;
                    e.converted_at = now;
                    None
                }
            }
        };
        match &self.remote {
            Some(remote) => {
                let dir = Self::partition_rel(table, date);
                let mut uploaded = vec![];
                for ((p, _), name) in parts.iter().zip(&names) {
                    let rel = format!("{dir}/{name}");
                    if let Err(e) = remote.upload(p, &rel) {
                        remote.delete(uploaded);
                        return Err(e);
                    }
                    uploaded.push(remote.path(&rel));
                }
                let r = self.update_shard(remote, table, |s| {
                    accepted.set(true);
                    if let Some(new) = add(s.days.get_mut(&date)) {
                        s.days.insert(date, new);
                    }
                });
                if r.is_err() || !accepted.get() {
                    remote.delete(uploaded);
                }
                r?;
            }
            None => {
                let dir = self.partition_dir(table, date);
                std::fs::create_dir_all(&dir)?;
                for ((p, _), name) in parts.iter().zip(&names) {
                    std::fs::rename(p, dir.join(name)).with_context(|| {
                        format!("moving {} into {}", p.display(), dir.display())
                    })?;
                }
                self.update_manifest(|m| {
                    accepted.set(true);
                    let entry = m.tables.get_mut(table).and_then(|d| d.get_mut(&date));
                    if let Some(new) = add(entry) {
                        m.insert(table, date, new);
                    }
                    // local entries list no files: the directory is the truth
                    if let Some(e) = m.tables.get_mut(table).and_then(|d| d.get_mut(&date)) {
                        e.files.clear();
                    }
                })?;
                if !accepted.get() {
                    // a flat file was installed meanwhile: take ours back out
                    for name in &names {
                        let _ = std::fs::remove_file(dir.join(name));
                    }
                }
            }
        }
        Ok(accepted.get())
    }

    /// Remote lakes: delete garbage older than [`GC_GRACE`] and, in `tables`
    /// (all if empty), uploads no manifest references that are older than
    /// [`ORPHAN_AGE`] (crashed runs). Local lakes: nothing to do.
    pub fn collect_garbage(&self, tables: &[String]) -> Result<GcReport> {
        let Some(remote) = &self.remote else { return Ok(GcReport::default()) };
        let mut r = GcReport::default();
        let now = Utc::now();
        let grace = chrono::Duration::from_std(GC_GRACE)?;
        let orphan_age = chrono::Duration::from_std(ORPHAN_AGE)?;

        // 1. orphans: list first, then read the manifest, so a day committed
        //    in between is seen as referenced.
        let tables: Vec<String> = if tables.is_empty() {
            let mut t: Vec<String> = self.load_manifest()?.tables.keys().cloned().collect();
            t.extend(self.remote_table_dirs()?);
            t.sort();
            t.dedup();
            t
        } else {
            tables.to_vec()
        };
        let mut listed = vec![];
        for t in &tables {
            listed.extend(remote.list(&format!("lake/{t}"))?);
        }
        let m = self.load_manifest()?;
        let referenced = m.referenced_paths();
        let orphans: Vec<_> = listed
            .into_iter()
            .filter(|o| o.location.extension() == Some("parquet"))
            .filter(|o| now - o.last_modified > orphan_age)
            .filter(|o| remote.rel(&o.location).is_some_and(|rel| !referenced.contains(&rel)))
            .collect();
        r.orphans = orphans.len();
        r.bytes += orphans.iter().map(|o| o.size).sum::<u64>();
        let (failed, err) = remote.delete(orphans.into_iter().map(|o| o.location).collect());
        r.failed += failed;
        r.error = r.error.or(err);

        // 2. garbage past its grace period
        let due: Vec<Garbage> =
            m.garbage.iter().filter(|g| now - g.since > grace).cloned().collect();
        r.pending = m.garbage.len() - due.len();
        if !due.is_empty() {
            let (failed, err) = remote.delete(due.iter().map(|g| remote.path(&g.path)).collect());
            r.failed += failed;
            r.error = r.error.or(err);
            if failed == 0 {
                self.update_manifest(|m| m.garbage.retain(|g| !due.contains(g)))?;
                r.deleted = due.len();
            }
        }
        Ok(r)
    }

    /// Table directories in the bucket (`lake/<table>/`).
    fn remote_table_dirs(&self) -> Result<Vec<String>> {
        let Some(remote) = &self.remote else { return Ok(vec![]) };
        let (store, prefix) = (remote.store().clone(), remote.path("lake"));
        let r = remote.block(async move { store.list_with_delimiter(Some(&prefix)).await })?;
        Ok(r.common_prefixes.iter().filter_map(|p| p.filename().map(String::from)).collect())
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

    /// Tables present on disk (directories under `lake/` containing at least
    /// one parquet file); remote: tables with committed days.
    pub fn tables(&self) -> Vec<String> {
        if self.remote.is_some() {
            return match self.load_manifest() {
                Ok(m) => m
                    .tables
                    .iter()
                    .filter(|(_, days)| days.values().any(|e| !e.files.is_empty()))
                    .map(|(t, _)| t.clone())
                    .collect(),
                Err(e) => {
                    tracing::warn!("listing tables in {}: {e:#}", self.location());
                    vec![]
                }
            };
        }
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
        if let Some(r) = &self.remote {
            return Ok(r.get_json(&Self::table_meta_rel(table))?.map(|(m, _)| m));
        }
        let p = self.table_meta_path(table);
        match std::fs::read_to_string(&p) {
            Ok(s) => Ok(Some(
                serde_json::from_str(&s).with_context(|| format!("parsing {}", p.display()))?,
            )),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e).with_context(|| format!("reading {}", p.display())),
        }
    }

    /// [`Lake::load_table_meta`] for several tables (remote: fetched in parallel).
    pub fn load_table_metas(&self, tables: &[String]) -> Vec<Option<TableMeta>> {
        match &self.remote {
            Some(r) => r
                .get_json_many::<TableMeta>(
                    tables.iter().map(|t| Self::table_meta_rel(t)).collect(),
                )
                .map(|v| v.into_iter().map(|x| x.map(|(m, _)| m)).collect())
                .unwrap_or_else(|e| {
                    tracing::warn!("reading table metadata: {e:#}");
                    vec![None; tables.len()]
                }),
            None => tables.iter().map(|t| self.load_table_meta(t)).collect(),
        }
    }

    pub fn save_table_meta(&self, table: &str, meta: &TableMeta) -> Result<()> {
        if let Some(r) = &self.remote {
            return r.put_json(&Self::table_meta_rel(table), meta);
        }
        write_atomic(&self.table_meta_path(table), &serde_json::to_vec_pretty(meta)?)
    }

    pub fn manifest_lock_path(&self) -> PathBuf {
        self.root.join("state").join("manifest.lock")
    }

    /// Read-modify-write a table's metadata atomically: `f` gets the current
    /// value and returns the new one, or `None` to keep it. Local: under the
    /// manifest lock. Remote: compare-and-swap, so `f` may run more than once.
    /// Returns the metadata as stored afterwards.
    pub fn update_table_meta(
        &self,
        table: &str,
        mut f: impl FnMut(Option<&TableMeta>) -> Result<Option<TableMeta>>,
    ) -> Result<Option<TableMeta>> {
        if let Some(r) = &self.remote {
            return r.update_json(&Self::table_meta_rel(table), f);
        }
        let _lock = FileLock::acquire(&self.manifest_lock_path())?;
        let current = self.read_table_meta(table)?;
        match f(current.as_ref())? {
            Some(new) => {
                self.save_table_meta(table, &new)?;
                Ok(Some(new))
            }
            None => Ok(current),
        }
    }

    /// Read-modify-write the manifest atomically, so concurrent syncs
    /// (threads, MCP jobs, separate CLI processes, other machines sharing a
    /// bucket) never lose each other's entries. Local: under an exclusive
    /// cross-process lock. Remote: compare-and-swap, so `f` may run more than
    /// once. Blocking: call from a blocking context.
    pub fn update_manifest(&self, mut f: impl FnMut(&mut Manifest)) -> Result<()> {
        if let Some(r) = &self.remote {
            // Apply `f` to the whole manifest, then write back each table
            // file it changed, each conditionally. A conflict re-reads and
            // re-applies `f` (callers keep it idempotent).
            for attempt in 0..crate::remote::CAS_ATTEMPTS {
                let shards = self.shards(r)?;
                let mut m = join_shards(shards.iter().map(|(t, (s, _))| (t, s)));
                f(&mut m);
                let mut new = split_manifest(m);
                let tables: BTreeSet<String> = shards.keys().chain(new.keys()).cloned().collect();
                let mut conflict = false;
                for t in tables {
                    let nv = new.remove(&t).unwrap_or_default();
                    let old = shards.get(&t);
                    if old.map_or(nv == TableShard::default(), |(o, _)| *o == nv) {
                        continue;
                    }
                    if !r.put_json_cas(&shard_rel(&t), &nv, old.map(|(_, v)| v.clone()))? {
                        conflict = true;
                        break;
                    }
                }
                if !conflict {
                    return Ok(());
                }
                crate::remote::conflict_backoff(attempt);
            }
            anyhow::bail!("updating the manifest in {}: too many conflicts", r.url());
        }
        let _lock = FileLock::acquire(&self.manifest_lock_path())?;
        let mut m = self.load_manifest()?;
        f(&mut m);
        self.save_manifest(&m)
    }

    /// A value that changes whenever the manifest does (cheap: a HEAD
    /// request or a file stat).
    pub fn manifest_stamp(&self) -> Option<String> {
        match &self.remote {
            // one LIST of the table files; any commit changes some ETag
            Some(r) => match self.migrate_legacy(r).and_then(|()| r.list(SHARD_DIR)) {
                Ok(objs) => {
                    use std::hash::{Hash, Hasher};
                    let mut h = std::collections::hash_map::DefaultHasher::new();
                    let mut keys: Vec<_> = objs
                        .iter()
                        .map(|o| (o.location.to_string(), o.e_tag.clone(), o.size))
                        .collect();
                    keys.sort();
                    keys.hash(&mut h);
                    Some(format!("{:x}", h.finish()))
                }
                Err(e) => {
                    tracing::warn!("checking {}: {e:#}", r.url());
                    None
                }
            },
            None => std::fs::metadata(self.manifest_path())
                .and_then(|m| m.modified())
                .ok()
                .map(|t| format!("{t:?}")),
        }
    }

    pub fn load_manifest(&self) -> Result<Manifest> {
        if let Some(r) = &self.remote {
            let shards = self.shards_cached(r)?;
            return Ok(join_shards(shards.iter()));
        }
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
        if let Some(r) = &self.remote {
            for (t, s) in split_manifest(m.clone()) {
                r.put_json(&shard_rel(&t), &s)?;
            }
            return Ok(());
        }
        let p = self.manifest_path();
        write_atomic(&p, serde_json::to_vec_pretty(m)?.as_slice())
    }
}

impl Lake {
    /// Every table file of a remote manifest, with its version.
    fn shards(
        &self,
        r: &Remote,
    ) -> Result<BTreeMap<String, (TableShard, object_store::UpdateVersion)>> {
        self.migrate_legacy(r)?;
        let tables: Vec<String> = r
            .list(SHARD_DIR)?
            .iter()
            .filter_map(|o| o.location.filename()?.strip_suffix(".json").map(String::from))
            .collect();
        let got = r.get_json_many::<TableShard>(tables.iter().map(|t| shard_rel(t)).collect())?;
        Ok(tables.into_iter().zip(got).filter_map(|(t, s)| Some((t, s?))).collect())
    }

    /// Every table file of a remote manifest, for reading: files whose ETag
    /// is unchanged come from the local cache, so a big lake's manifest (many
    /// MB) isn't downloaded for every command. Writers use [`Self::shards`],
    /// which reads the versions their conditional writes need.
    fn shards_cached(&self, r: &Remote) -> Result<BTreeMap<String, TableShard>> {
        #[derive(Serialize, Deserialize)]
        struct Cached {
            etag: String,
            shard: TableShard,
        }
        self.migrate_legacy(r)?;
        let dir = crate::cache::dir_for(&self.root, &r.url()).join("manifest");
        let (mut out, mut stale) = (BTreeMap::new(), vec![]);
        for o in r.list(SHARD_DIR)? {
            let Some(t) = o.location.filename().and_then(|f| f.strip_suffix(".json")) else {
                continue;
            };
            let hit = std::fs::read(dir.join(format!("{t}.json")))
                .ok()
                .and_then(|b| serde_json::from_slice::<Cached>(&b).ok())
                .filter(|c| o.e_tag.as_ref() == Some(&c.etag));
            match hit {
                Some(c) => drop(out.insert(t.to_string(), c.shard)),
                None => stale.push(t.to_string()),
            }
        }
        let got = r.get_json_many::<TableShard>(stale.iter().map(|t| shard_rel(t)).collect())?;
        for (t, s) in stale.into_iter().zip(got) {
            let Some((shard, version)) = s else { continue };
            let shard = match version.e_tag {
                Some(etag) => {
                    let c = Cached { etag, shard };
                    if let Ok(b) = serde_json::to_vec(&c) {
                        let _ = crate::cache::write(&dir.join(format!("{t}.json")), &b);
                    }
                    c.shard
                }
                None => shard,
            };
            out.insert(t, shard);
        }
        Ok(out)
    }

    /// Read-modify-write one table's manifest file (compare-and-swap).
    fn update_shard(
        &self,
        r: &Remote,
        table: &str,
        mut f: impl FnMut(&mut TableShard),
    ) -> Result<()> {
        self.migrate_legacy(r)?;
        r.update_json::<TableShard, _>(&shard_rel(table), |cur| {
            let mut s = cur.cloned().unwrap_or_default();
            f(&mut s);
            Ok((cur != Some(&s)).then_some(s))
        })?;
        Ok(())
    }

    /// Split a pre-sharding `state/manifest.json` into table files (merging
    /// with any that exist: those are newer), then delete it. Checked once
    /// per lake handle.
    fn migrate_legacy(&self, r: &Remote) -> Result<()> {
        if self.migrated.load(Ordering::Acquire) {
            return Ok(());
        }
        if let Some((legacy, _)) = r.get_json::<Manifest>(LEGACY_MANIFEST_REL)? {
            tracing::info!("splitting {}/{LEGACY_MANIFEST_REL} into per-table files", r.url());
            for (t, old) in split_manifest(legacy) {
                r.update_json::<TableShard, _>(&shard_rel(&t), |cur| {
                    let mut s = cur.cloned().unwrap_or_default();
                    for (d, e) in &old.days {
                        s.days.entry(*d).or_insert_with(|| e.clone());
                    }
                    for g in &old.garbage {
                        if !s.garbage.contains(g) {
                            s.garbage.push(g.clone());
                        }
                    }
                    Ok((cur != Some(&s)).then_some(s))
                })?;
            }
            let (failed, err) = r.delete(vec![r.path(LEGACY_MANIFEST_REL)]);
            anyhow::ensure!(
                failed == 0,
                "deleting the migrated {LEGACY_MANIFEST_REL}: {}",
                err.unwrap_or_default()
            );
        }
        self.migrated.store(true, Ordering::Release);
        Ok(())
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

    /// Like [`FileLock::acquire`], but `None` instead of waiting if another
    /// process (or handle) holds it.
    pub fn try_acquire(path: &Path) -> Result<Option<Self>> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path)
            .with_context(|| format!("opening lock {}", path.display()))?;
        match file.try_lock() {
            Ok(()) => Ok(Some(Self { _file: file })),
            Err(std::fs::TryLockError::WouldBlock) => Ok(None),
            Err(std::fs::TryLockError::Error(e)) => {
                Err(e).with_context(|| format!("locking {}", path.display()))
            }
        }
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
    /// Remote lakes: the day's part files (names inside the partition
    /// directory). Listing them here is what makes them visible.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<String>,
}

/// `table -> date -> entry`
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Manifest {
    pub tables: BTreeMap<String, BTreeMap<NaiveDate, ManifestEntry>>,
    /// Remote lakes: files no longer referenced, deleted after a grace period.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub garbage: Vec<Garbage>,
}

impl Manifest {
    pub fn get(&self, table: &str, date: NaiveDate) -> Option<&ManifestEntry> {
        self.tables.get(table)?.get(&date)
    }
    pub fn insert(&mut self, table: &str, date: NaiveDate, e: ManifestEntry) {
        self.tables.entry(table.into()).or_default().insert(date, e);
    }

    /// Remote lakes: every file path (relative to the root) the manifest
    /// references, committed or awaiting deletion.
    pub fn referenced_paths(&self) -> HashSet<String> {
        let mut out: HashSet<String> = self.garbage.iter().map(|g| g.path.clone()).collect();
        for (table, days) in &self.tables {
            for (date, e) in days {
                let dir = Lake::partition_rel(table, *date);
                out.extend(e.files.iter().map(|f| format!("{dir}/{f}")));
            }
        }
        out
    }

    /// Remove a day; its files (remote) become garbage.
    pub fn remove_day(&mut self, table: &str, date: NaiveDate, now: DateTime<Utc>) {
        let Some(days) = self.tables.get_mut(table) else { return };
        if let Some(e) = days.remove(&date) {
            let dir = Lake::partition_rel(table, date);
            self.garbage
                .extend(e.files.iter().map(|f| Garbage { path: format!("{dir}/{f}"), since: now }));
        }
        if days.is_empty() {
            self.tables.remove(table);
        }
    }

    /// Remove a table; its files (remote) become garbage.
    pub fn remove_table(&mut self, table: &str, now: DateTime<Utc>) {
        let dates: Vec<NaiveDate> =
            self.tables.get(table).map(|d| d.keys().copied().collect()).unwrap_or_default();
        for d in dates {
            self.remove_day(table, d, now);
        }
        self.tables.remove(table);
    }
}

/// What [`Lake::collect_garbage`] did.
#[derive(Debug, Clone, Default, Serialize)]
pub struct GcReport {
    /// Replaced/pruned files deleted after their grace period.
    pub deleted: usize,
    /// Replaced/pruned files still in their grace period.
    pub pending: usize,
    /// Uploads of crashed runs deleted.
    pub orphans: usize,
    /// Bytes of orphans deleted (garbage sizes are not tracked).
    pub bytes: u64,
    pub failed: usize,
    pub error: Option<String>,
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
                files: vec![],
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
                                    files: vec![],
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
                files: vec![],
            },
        );
        lake.save_manifest(&m).unwrap();
        lake.save_manifest(&m).unwrap(); // overwrite works
        let back = lake.load_manifest().unwrap();
        assert_eq!(back.coverage("stocks_day").rows, 10);
        assert_eq!(back.coverage("stocks_day").first_date, Some(d));
    }
}
