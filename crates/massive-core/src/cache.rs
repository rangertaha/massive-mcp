//! On-disk cache of what queries read from a cloud lake, under the work
//! dir's `cache/`.
//!
//! Files in a cloud lake are never rewritten (each upload gets a new name),
//! so a cached copy can't go stale. Kept are whole small files (a day of daily
//! bars) and the footers of large ones, because fetching them costs a round
//! trip per file, and the columns read from large files. Once the cache
//! exceeds its limit, the oldest columns go first, then the oldest rest. Any
//! cache failure falls back to the bucket.

use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;

/// Files up to this size are fetched and kept whole.
pub const SMALL_FILE: u64 = 1 << 20;
/// Reads within this many bytes of a larger file's end (its footer) are kept.
pub const FOOTER: u64 = 1 << 20;
/// Largest piece of a larger file that is kept.
pub const DATA: u64 = 32 << 20;
/// Marks pieces of large files, which are dropped first.
const DATA_MARK: &str = ".data-";

/// What an entry holds.
#[derive(Debug, Clone)]
pub enum Part {
    Whole,
    Footer(Range<u64>),
    Columns(Range<u64>),
}

#[derive(Debug, Clone)]
pub struct FileCache {
    dir: PathBuf,
    limit: u64,
    /// Bytes added since the last trim.
    added: Arc<AtomicU64>,
}

impl FileCache {
    /// Open the cache for the lake at `url`, trimming it to `limit` bytes in
    /// the background. `None` if `limit` is 0.
    pub fn open(work_dir: &Path, url: &str, limit: u64) -> Option<Self> {
        if limit == 0 {
            return None;
        }
        let dir = dir_for(work_dir, url).join("files");
        let d = dir.clone();
        std::thread::spawn(move || trim(&d, limit));
        Some(Self { dir, limit, added: Arc::default() })
    }

    fn entry(&self, location: &str, part: &Part) -> PathBuf {
        // the last component is unique per upload; the rest gives the table
        // and day, which keeps directories small
        let mut p = self.dir.join(location.replace(':', "_"));
        let (mark, r) = match part {
            Part::Whole => return p,
            Part::Footer(r) => (".footer-", r),
            Part::Columns(r) => (DATA_MARK, r),
        };
        p.as_mut_os_string().push(format!("{mark}{}-{}", r.start, r.end));
        p
    }

    pub async fn get(&self, location: &str, part: &Part, len: u64) -> Option<Bytes> {
        let b = tokio::fs::read(self.entry(location, part)).await.ok()?;
        (b.len() as u64 == len).then(|| b.into())
    }

    pub async fn put(&self, location: &str, part: &Part, data: &Bytes) {
        let (path, data) = (self.entry(location, part), data.clone());
        self.count(data.len() as u64);
        let _ = tokio::task::spawn_blocking(move || write(&path, &data)).await;
    }

    /// Keep a piece of a large file, without making the query wait.
    pub fn put_later(&self, location: &str, part: &Part, data: &Bytes) {
        let (path, data) = (self.entry(location, part), data.clone());
        self.count(data.len() as u64);
        tokio::task::spawn_blocking(move || write(&path, &data));
    }

    /// Trim after every tenth of the limit, so that a large scan can't fill
    /// the disk.
    fn count(&self, n: u64) {
        let step = (self.limit / 10).max(1);
        if self.added.fetch_add(n, Ordering::Relaxed) + n >= step {
            self.added.store(0, Ordering::Relaxed);
            let (dir, limit) = (self.dir.clone(), self.limit);
            std::thread::spawn(move || trim(&dir, limit));
        }
    }
}

/// Cache directory of one lake (several may share a work dir).
pub fn dir_for(work_dir: &Path, url: &str) -> PathBuf {
    let name: String =
        url.chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '_' }).collect();
    work_dir.join("cache").join(name)
}

/// Write without fsync (a cache may lose entries, and `get` checks the
/// length), but atomically, so readers never see half an entry.
pub fn write(path: &Path, data: &[u8]) -> std::io::Result<()> {
    if let Some(p) = path.parent() {
        std::fs::create_dir_all(p)?;
    }
    let tmp = crate::lake::unique_tmp(path);
    let r = std::fs::write(&tmp, data).and_then(|()| std::fs::rename(&tmp, path));
    if r.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    r
}

/// Delete the oldest entries until the cache is at 80% of `limit`. One at a
/// time: two that both start from the full size would delete twice as much.
fn trim(dir: &Path, limit: u64) {
    static ONE: Mutex<()> = Mutex::new(());
    let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
    // (not data, time, size, path): sorts in the order of removal
    type Entry = (bool, std::time::SystemTime, u64, PathBuf);
    fn walk(d: &Path, out: &mut Vec<Entry>) {
        for e in std::fs::read_dir(d).into_iter().flatten().flatten() {
            match e.metadata() {
                Ok(m) if m.is_dir() => walk(&e.path(), out),
                Ok(m) => {
                    let keep = !e.file_name().to_string_lossy().contains(DATA_MARK);
                    let time = m.modified().unwrap_or(std::time::UNIX_EPOCH);
                    out.push((keep, time, m.len(), e.path()))
                }
                Err(_) => {}
            }
        }
    }
    let mut files = vec![];
    walk(dir, &mut files);
    let mut total: u64 = files.iter().map(|f| f.2).sum();
    if total <= limit {
        return;
    }
    files.sort();
    for (_, _, size, path) in files {
        if total <= limit / 5 * 4 {
            break;
        }
        // another process may have deleted it already
        match std::fs::remove_file(path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {}
            _ => total -= size,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn keeps_entries_and_trims_the_oldest() {
        let dir = tempfile::tempdir().unwrap();
        let c = FileCache::open(dir.path(), "gs://b/lake", 1000).unwrap();
        let (a, b) = (Bytes::from(vec![1u8; 600]), Bytes::from(vec![2u8; 600]));
        c.put("lake/t/date=1/a.parquet", &Part::Whole, &a).await;
        assert_eq!(c.get("lake/t/date=1/a.parquet", &Part::Whole, 600).await, Some(a));
        // a damaged entry is not used
        assert_eq!(c.get("lake/t/date=1/a.parquet", &Part::Whole, 601).await, None);
        assert_eq!(c.get("lake/t/date=1/a.parquet", &Part::Columns(0..600), 600).await, None);
        std::thread::sleep(std::time::Duration::from_millis(20));
        c.put("lake/t/date=2/b.parquet", &Part::Whole, &b).await;
        trim(&c.dir, 1000);
        assert_eq!(c.get("lake/t/date=1/a.parquet", &Part::Whole, 600).await, None);
        assert_eq!(c.get("lake/t/date=2/b.parquet", &Part::Whole, 600).await, Some(b.clone()));
        // pieces of large files go first, even if they are newer
        std::thread::sleep(std::time::Duration::from_millis(20));
        c.put("lake/t/date=3/c.parquet", &Part::Columns(5..605), &b).await;
        trim(&c.dir, 1000);
        assert_eq!(c.get("lake/t/date=3/c.parquet", &Part::Columns(5..605), 600).await, None);
        assert_eq!(c.get("lake/t/date=2/b.parquet", &Part::Whole, 600).await, Some(b.clone()));
        // footers are kept like whole files
        c.put("lake/t/date=3/c.parquet", &Part::Footer(5..305), &b.slice(..300)).await;
        trim(&c.dir, 1000);
        assert!(c.get("lake/t/date=3/c.parquet", &Part::Footer(5..305), 300).await.is_some());
        assert!(FileCache::open(dir.path(), "gs://b/lake", 0).is_none());
    }
}
