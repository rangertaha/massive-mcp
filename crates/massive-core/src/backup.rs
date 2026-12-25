//! Incremental mirroring of the lake to/from another directory (e.g. an external drive).
//!
//! Used by `massive backup`, `massive restore` and `massive storage move`.
//!
//! - Copies `lake/`, `state/` and `models/` (never `tmp/`; `exports/` optionally).
//! - A file is copied when the destination is missing or differs in size or
//!   modification time; mtimes are preserved so re-runs are cheap.
//! - Each file is written to `*.partial` then renamed. The manifest is read
//!   (under the lake lock) before anything is copied and written last, so a
//!   backup — even one taken during a sync — never claims data it lacks.
//! - A day's partition is replaced as a whole in the lake, so inside each
//!   `date=` directory the destination keeps exactly the source's part files
//!   (stale parts would otherwise be read together with the new ones).

use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use chrono::Utc;
use serde::{Deserialize, Serialize};

use crate::lake::replace_file;

pub const MARKER: &str = "massive-backup.json";

#[derive(Debug, Clone, Default)]
pub struct MirrorOptions {
    /// Also mirror `exports/`.
    pub include_exports: bool,
    /// Delete destination files that no longer exist in the source (within mirrored dirs).
    pub delete: bool,
    /// Only report what would change.
    pub dry_run: bool,
    /// Allow `delete` to remove more than half of the destination's files.
    pub force: bool,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct MirrorReport {
    pub copied: usize,
    pub skipped: usize,
    pub deleted: usize,
    pub bytes_copied: u64,
    pub total_files: usize,
    pub total_bytes: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct Marker {
    source: String,
    completed_at: chrono::DateTime<Utc>,
    files: usize,
    bytes: u64,
}

/// What makes up the data in `root`. Models only if there are any, so that
/// `delete` with a source from before models existed doesn't remove them.
fn data_dirs(root: &Path) -> Vec<&'static str> {
    let mut dirs = vec!["lake", "state"];
    if root.join("models").is_dir() {
        dirs.push("models");
    }
    dirs
}

/// Files under `root/<dir>` relative to `root`.
fn walk(root: &Path, dirs: &[&str]) -> Result<Vec<PathBuf>> {
    fn rec(base: &Path, dir: &Path, out: &mut Vec<PathBuf>) -> io::Result<()> {
        for e in fs::read_dir(dir)? {
            let e = e?;
            let p = e.path();
            if e.file_type()?.is_dir() {
                rec(base, &p, out)?;
            } else {
                let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
                if !(name.ends_with(".tmp") || name.ends_with(".partial")) {
                    out.push(p.strip_prefix(base).expect("under base").to_path_buf());
                }
            }
        }
        Ok(())
    }
    let mut out = vec![];
    for d in dirs {
        let p = root.join(d);
        if p.is_dir() {
            rec(root, &p, &mut out).with_context(|| format!("reading {}", p.display()))?;
        }
    }
    out.sort();
    Ok(out)
}

fn same(src: &fs::Metadata, dst: &Path) -> bool {
    let Ok(d) = fs::metadata(dst) else { return false };
    d.len() == src.len()
        && match (src.modified(), d.modified()) {
            // FAT/exFAT have 2s mtime resolution.
            (Ok(a), Ok(b)) => {
                let diff = if a > b { a.duration_since(b) } else { b.duration_since(a) };
                diff.map(|d| d.as_secs() <= 2).unwrap_or(false)
            }
            _ => false,
        }
}

fn copy_file(src: &Path, dst: &Path, meta: &fs::Metadata) -> Result<()> {
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent)?;
    }
    let partial = dst.with_extension(format!(
        "{}.partial",
        dst.extension().and_then(|e| e.to_str()).unwrap_or("")
    ));
    {
        let mut r = File::open(src)?;
        let mut w = File::create(&partial)?;
        io::copy(&mut r, &mut w)?;
        if let Ok(m) = meta.modified() {
            let _ = w.set_modified(m);
        }
        w.sync_all()?;
    }
    replace_file(&partial, dst)
}

/// Mirror `src` data dir into `dst`. `on_bytes` is called as data is copied.
pub fn mirror(
    src: &Path,
    dst: &Path,
    opts: &MirrorOptions,
    on_bytes: &dyn Fn(u64),
) -> Result<MirrorReport> {
    anyhow::ensure!(src.is_dir(), "source {} does not exist", src.display());
    // An empty or wrong source (e.g. an unmounted drive's empty mount point)
    // must never be mirrored: with `delete` it would wipe a good backup.
    anyhow::ensure!(
        src.join("state").join("manifest.json").is_file(),
        "{} is not a massive data dir (no state/manifest.json); refusing to mirror it",
        src.display()
    );
    let (sa, da) = (std::path::absolute(src)?, std::path::absolute(dst)?);
    anyhow::ensure!(
        !da.starts_with(&sa) && !sa.starts_with(&da),
        "source and destination must not contain each other"
    );
    let mut dirs = data_dirs(src);
    if opts.include_exports {
        dirs.push("exports");
    }
    // Snapshot the manifest first; files listed after it are a superset.
    let manifest_rel = Path::new("state").join("manifest.json");
    let manifest = {
        let _lock = crate::lake::FileLock::acquire(&src.join("state").join("manifest.lock"))?;
        fs::read(src.join(&manifest_rel)).context("reading the manifest")?
    };
    let lock_rel = Path::new("state").join("manifest.lock");
    let files: Vec<PathBuf> =
        walk(src, &dirs)?.into_iter().filter(|p| *p != manifest_rel && *p != lock_rel).collect();

    let mut report = MirrorReport::default();
    for rel in &files {
        let s = src.join(rel);
        let d = dst.join(rel);
        let meta = fs::metadata(&s)?;
        report.total_files += 1;
        report.total_bytes += meta.len();
        if same(&meta, &d) {
            report.skipped += 1;
            continue;
        }
        if !opts.dry_run {
            copy_file(&s, &d, &meta).with_context(|| format!("copying {}", rel.display()))?;
        }
        report.copied += 1;
        report.bytes_copied += meta.len();
        on_bytes(meta.len());
    }

    // Stale part files inside days the source has (always, not only --delete).
    let keep: std::collections::HashSet<&PathBuf> = files.iter().collect();
    let day_dirs: std::collections::HashSet<&Path> = files
        .iter()
        .filter_map(|f| f.parent())
        .filter(|d| d.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.starts_with("date=")))
        .collect();
    if dst.join("lake").is_dir() {
        for rel in walk(dst, &["lake"])? {
            let in_mirrored_day = rel.parent().is_some_and(|d| day_dirs.contains(d));
            if in_mirrored_day && !keep.contains(&rel) {
                if !opts.dry_run {
                    fs::remove_file(dst.join(&rel))
                        .with_context(|| format!("removing stale {}", rel.display()))?;
                }
                report.deleted += 1;
            }
        }
    }

    if opts.delete && dst.is_dir() {
        let existing: Vec<PathBuf> = walk(dst, &dirs)?
            .into_iter()
            .filter(|p| *p != manifest_rel && *p != lock_rel)
            .collect();
        let doomed = existing.iter().filter(|r| !keep.contains(r)).count();
        anyhow::ensure!(
            opts.force || doomed * 2 <= existing.len(),
            "--delete would remove {doomed} of {} files at {}; refusing (pass --force if intended)",
            existing.len(),
            dst.display()
        );
        for rel in existing {
            if !keep.contains(&rel) {
                if !opts.dry_run {
                    fs::remove_file(dst.join(&rel))?;
                }
                report.deleted += 1;
            }
        }
    }

    // the manifest snapshot, last
    report.total_files += 1;
    report.total_bytes += manifest.len() as u64;
    if fs::read(dst.join(&manifest_rel)).ok().as_deref() == Some(&manifest[..]) {
        report.skipped += 1;
    } else {
        if !opts.dry_run {
            crate::lake::write_atomic(&dst.join(&manifest_rel), &manifest)?;
        }
        report.copied += 1;
        report.bytes_copied += manifest.len() as u64;
        on_bytes(manifest.len() as u64);
    }

    if !opts.dry_run {
        let marker = Marker {
            source: sa.to_string_lossy().into(),
            completed_at: Utc::now(),
            files: report.total_files,
            bytes: report.total_bytes,
        };
        crate::lake::write_atomic(&dst.join(MARKER), &serde_json::to_vec_pretty(&marker)?)?;
    }
    Ok(report)
}

/// (files, bytes) stored under the lake and state dirs.
pub fn usage(root: &Path) -> Result<(usize, u64)> {
    let files = walk(root, &data_dirs(root))?;
    let mut bytes = 0;
    for f in &files {
        bytes += fs::metadata(root.join(f))?.len();
    }
    Ok((files.len(), bytes))
}

/// Bytes the mirror would need to copy (for progress bars).
pub fn plan_bytes(src: &Path, dst: &Path, opts: &MirrorOptions) -> Result<u64> {
    let dry = MirrorOptions { dry_run: true, ..opts.clone() };
    Ok(mirror(src, dst, &dry, &|_| {})?.bytes_copied)
}

/// Check that `dst` holds a complete copy of `src` (same file set and sizes).
pub fn verify(src: &Path, dst: &Path) -> Result<()> {
    let dirs = data_dirs(src);
    let lock = Path::new("state").join("manifest.lock");
    let a: Vec<PathBuf> = walk(src, &dirs)?.into_iter().filter(|p| *p != lock).collect();
    let b: std::collections::HashSet<_> = walk(dst, &dirs)?.into_iter().collect();
    for rel in &a {
        anyhow::ensure!(b.contains(rel), "missing in destination: {}", rel.display());
        let (x, y) = (fs::metadata(src.join(rel))?.len(), fs::metadata(dst.join(rel))?.len());
        anyhow::ensure!(x == y, "size mismatch: {}", rel.display());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(root: &Path, rel: &str, body: &str) {
        let p = root.join(rel);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(p, body).unwrap();
    }

    #[test]
    fn incremental_mirror_with_delete() {
        let s = tempfile::tempdir().unwrap();
        let d = tempfile::tempdir().unwrap();
        put(s.path(), "lake/t/date=2025-01-02/data.parquet", "aaaa");
        put(s.path(), "state/manifest.json", "{}");
        put(s.path(), "tmp/t/x.csv.gz", "ignored");
        let dst = d.path().join("backup");

        let r = mirror(s.path(), &dst, &MirrorOptions::default(), &|_| {}).unwrap();
        assert_eq!((r.copied, r.skipped), (2, 0));
        assert!(!dst.join("tmp").exists());
        assert!(dst.join(MARKER).exists());

        let r = mirror(s.path(), &dst, &MirrorOptions::default(), &|_| {}).unwrap();
        assert_eq!((r.copied, r.skipped), (0, 2));

        put(dst.as_path(), "lake/t/date=1999-01-01/data.parquet", "stale");
        let r =
            mirror(s.path(), &dst, &MirrorOptions { delete: true, ..Default::default() }, &|_| {})
                .unwrap();
        assert_eq!(r.deleted, 1);
        verify(s.path(), &dst).unwrap();
    }

    #[test]
    fn resynced_day_keeps_no_stale_parts() {
        let s = tempfile::tempdir().unwrap();
        let d = tempfile::tempdir().unwrap();
        let day = "lake/t/year=2025/month=01/date=2025-01-02";
        put(s.path(), &format!("{day}/part-00000.parquet"), "a");
        put(s.path(), &format!("{day}/part-00001.parquet"), "b");
        put(s.path(), "state/manifest.json", "{}");
        let dst = d.path().join("backup");
        mirror(s.path(), &dst, &MirrorOptions::default(), &|_| {}).unwrap();
        // the day is re-synced into a single part; a day only the backup has stays
        fs::remove_file(s.path().join(format!("{day}/part-00001.parquet"))).unwrap();
        put(dst.as_path(), "lake/t/year=2024/month=12/date=2024-12-31/part-00000.parquet", "x");
        let r = mirror(s.path(), &dst, &MirrorOptions::default(), &|_| {}).unwrap();
        assert_eq!(r.deleted, 1);
        assert!(!dst.join(format!("{day}/part-00001.parquet")).exists());
        assert!(dst.join("lake/t/year=2024/month=12/date=2024-12-31/part-00000.parquet").exists());
        verify(s.path(), &dst).unwrap();
    }

    #[test]
    fn refuses_empty_source_and_mass_delete() {
        let good = tempfile::tempdir().unwrap();
        for d in 0..4 {
            put(good.path(), &format!("lake/t/date=2025-01-0{}/data.parquet", d + 1), "x");
        }
        put(good.path(), "state/manifest.json", "{}");
        let bk = tempfile::tempdir().unwrap();
        mirror(good.path(), bk.path(), &MirrorOptions::default(), &|_| {}).unwrap();

        // empty "data dir" (unmounted drive) must not be mirrored over the backup
        let empty = tempfile::tempdir().unwrap();
        let o = MirrorOptions { delete: true, ..Default::default() };
        assert!(mirror(empty.path(), bk.path(), &o, &|_| {}).is_err());

        // a real but mostly-empty lake: refuses to delete >50% without force
        let small = tempfile::tempdir().unwrap();
        put(small.path(), "lake/t/date=2025-01-01/data.parquet", "x");
        put(small.path(), "state/manifest.json", "{}");
        let err = mirror(small.path(), bk.path(), &o, &|_| {}).unwrap_err().to_string();
        assert!(err.contains("--force"), "{err}");
        assert_eq!(walk(bk.path(), &["lake"]).unwrap().len(), 4);
        let forced = MirrorOptions { delete: true, force: true, ..Default::default() };
        mirror(small.path(), bk.path(), &forced, &|_| {}).unwrap();
        assert_eq!(walk(bk.path(), &["lake"]).unwrap().len(), 1);
    }

    /// Models are only on this computer: a move must take them along.
    #[test]
    fn models_are_copied() {
        let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        put(a.path(), "state/manifest.json", "{}");
        put(a.path(), "models/m.json", "1");
        mirror(a.path(), b.path(), &MirrorOptions::default(), &|_| {}).unwrap();
        verify(a.path(), b.path()).unwrap();
        fs::remove_file(b.path().join("models/m.json")).unwrap();
        assert!(verify(a.path(), b.path()).is_err());
        // a source from before there were models doesn't delete any
        put(b.path(), "models/n.json", "1");
        fs::remove_dir_all(a.path().join("models")).unwrap();
        let o = MirrorOptions { delete: true, force: true, ..Default::default() };
        mirror(a.path(), b.path(), &o, &|_| {}).unwrap();
        assert!(b.path().join("models/n.json").exists());
    }

    #[test]
    fn refuses_nested_destination() {
        let s = tempfile::tempdir().unwrap();
        fs::create_dir_all(s.path().join("lake")).unwrap();
        assert!(mirror(
            s.path(),
            &s.path().join("lake/backup"),
            &MirrorOptions::default(),
            &|_| {}
        )
        .is_err());
    }
}
