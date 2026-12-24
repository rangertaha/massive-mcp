//! Massive Flat Files: S3-compatible bucket of daily `*.csv.gz` objects.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use bytes::Bytes;
use chrono::{Datelike, NaiveDate};
use futures::stream::BoxStream;
use futures::StreamExt;
use futures::TryStreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as ObjPath;
use object_store::{GetOptions, GetRange, ObjectStore, RetryConfig};

use crate::config::Config;

#[derive(Debug, Clone)]
pub struct RemoteFile {
    pub key: String,
    pub date: NaiveDate,
    pub size: u64,
    pub etag: Option<String>,
}

#[derive(Clone)]
pub struct FlatFiles {
    store: Arc<dyn ObjectStore>,
}

impl FlatFiles {
    pub fn new(cfg: &Config) -> Result<Self> {
        // `file:///path` (or a bare `file:` path) serves flat files from a local
        // directory laid out like the bucket — for mirrors/archives and offline tests.
        if let Some(path) = cfg.s3_endpoint.strip_prefix("file://") {
            let dir = std::path::Path::new(path);
            anyhow::ensure!(dir.is_dir(), "flat files directory {} does not exist", dir.display());
            let store = object_store::local::LocalFileSystem::new_with_prefix(dir)
                .with_context(|| format!("opening {}", dir.display()))?;
            return Ok(Self { store: Arc::new(store) });
        }
        let access = cfg.s3_access_key.clone().context(
            "Flat Files S3 access key missing: set MASSIVE_S3_ACCESS_KEY or `massive config set s3_access_key ...`",
        )?;
        let secret = cfg.s3_secret_key.clone().context(
            "Flat Files S3 secret key missing: set MASSIVE_S3_SECRET_KEY or `massive config set s3_secret_key ...`",
        )?;
        let retry = RetryConfig {
            max_retries: cfg.download.retries as usize,
            retry_timeout: Duration::from_secs(300),
            ..Default::default()
        };
        let store = AmazonS3Builder::new()
            .with_endpoint(&cfg.s3_endpoint)
            .with_bucket_name(&cfg.s3_bucket)
            .with_region("us-east-1")
            .with_access_key_id(access)
            .with_secret_access_key(secret)
            .with_virtual_hosted_style_request(false)
            .with_retry(retry)
            .build()
            .context("building S3 client")?;
        Ok(Self { store: Arc::new(store) })
    }

    /// Construct from any object store (used by tests with an in-memory/local store).
    pub fn from_store(store: Arc<dyn ObjectStore>) -> Self {
        Self { store }
    }

    /// List daily files under `prefix` whose date is within `[from, to]`.
    pub async fn list_range(
        &self,
        prefix: &str,
        from: NaiveDate,
        to: NaiveDate,
    ) -> Result<Vec<RemoteFile>> {
        let mut out = Vec::new();
        for year in from.year()..=to.year() {
            let p = ObjPath::from(format!("{prefix}/{year}"));
            let metas: Vec<_> = self
                .store
                .list(Some(&p))
                .try_collect()
                .await
                .with_context(|| format!("listing s3://{p}"))?;
            for m in metas {
                let key = m.location.to_string();
                if let Some(date) = date_from_key(&key) {
                    if date >= from && date <= to {
                        out.push(RemoteFile { key, date, size: m.size, etag: m.e_tag });
                    }
                }
            }
        }
        out.sort_by_key(|f| f.date);
        Ok(out)
    }

    /// Discover dataset prefixes (`<root>/<dataset>`) in the bucket.
    pub async fn discover(&self) -> Result<Vec<String>> {
        let roots = self.store.list_with_delimiter(None).await.context("listing bucket")?;
        let mut out = BTreeSet::new();
        for root in roots.common_prefixes {
            let sub = self.store.list_with_delimiter(Some(&root)).await?;
            for p in sub.common_prefixes {
                // Some roots nest one more level (e.g. venue); include year-less children only.
                let s = p.to_string();
                let last = s.rsplit('/').next().unwrap_or("");
                if last.chars().all(|c| c.is_ascii_digit()) {
                    out.insert(root.to_string());
                } else {
                    out.insert(s);
                }
            }
        }
        Ok(out.into_iter().collect())
    }

    /// Years available under a dataset prefix (`<prefix>/YYYY/`), ascending.
    pub async fn years(&self, prefix: &str) -> Result<Vec<i32>> {
        let p = ObjPath::from(format!("{prefix}/"));
        let res = self
            .store
            .list_with_delimiter(Some(&p))
            .await
            .with_context(|| format!("listing {prefix}"))?;
        let mut years: Vec<i32> = res
            .common_prefixes
            .iter()
            .filter_map(|cp| cp.filename().and_then(|y| y.parse().ok()))
            .collect();
        years.sort_unstable();
        Ok(years)
    }

    /// All daily files of one year of a dataset, sorted by date.
    pub async fn files_in_year(&self, prefix: &str, year: i32) -> Result<Vec<RemoteFile>> {
        let d = |m, day| NaiveDate::from_ymd_opt(year, m, day).expect("valid date");
        self.list_range(prefix, d(1, 1), d(12, 31)).await
    }

    /// Whether the credentials may read `key`: a 1-byte ranged GET.
    /// `Ok(false)` for "access denied" (HTTP 403); other failures are errors.
    pub async fn can_read(&self, key: &str) -> Result<bool> {
        let opts = GetOptions { range: Some(GetRange::Bounded(0..1)), ..Default::default() };
        match self.store.get_opts(&ObjPath::from(key), opts).await {
            Ok(r) => {
                r.bytes().await.with_context(|| format!("reading {key}"))?;
                Ok(true)
            }
            Err(e) if is_access_denied(&e) => Ok(false),
            Err(e) => Err(e).with_context(|| format!("GET {key}")),
        }
    }

    /// Cheap connectivity/credentials check: list the bucket root.
    pub async fn ping(&self) -> Result<std::time::Duration> {
        let t = std::time::Instant::now();
        self.store.list_with_delimiter(None).await.context("listing the bucket")?;
        Ok(t.elapsed())
    }

    /// Stream an object's bytes, resuming after connection failures with a
    /// ranged GET from the last received byte. Each request is pinned to the
    /// listed ETag (`If-Match`), so a resumed stream can never splice two
    /// versions of a file. Gives up after `retries` consecutive failures
    /// without progress.
    pub fn stream(
        &self,
        file: &RemoteFile,
        retries: u32,
    ) -> BoxStream<'static, std::io::Result<Bytes>> {
        struct State {
            store: Arc<dyn ObjectStore>,
            path: ObjPath,
            etag: Option<String>,
            size: u64,
            offset: u64,
            inner: Option<BoxStream<'static, object_store::Result<Bytes>>>,
            failures: u32,
            retries: u32,
            done: bool,
        }
        fn io(e: impl std::fmt::Display) -> std::io::Error {
            std::io::Error::other(e.to_string())
        }
        impl State {
            /// Record a failure; Some(error) if we should give up.
            async fn fail(&mut self, e: String) -> Option<std::io::Error> {
                self.inner = None;
                self.failures += 1;
                // refused or missing: asking again won't help
                let e_lc = e.to_ascii_lowercase();
                let hopeless = ["necessary privileges", "403", "forbidden", "not found", "404"];
                if self.failures > self.retries || hopeless.iter().any(|h| e_lc.contains(h)) {
                    self.done = true;
                    return Some(io(format!("{e} (after {} attempt(s))", self.failures)));
                }
                let backoff = Duration::from_millis(250 * 2u64.pow(self.failures.min(6)));
                tracing::warn!(
                    "{}: {e}; resuming at byte {} in {backoff:?}",
                    self.path,
                    self.offset
                );
                tokio::time::sleep(backoff).await;
                None
            }
        }
        let state = State {
            store: self.store.clone(),
            path: ObjPath::from(file.key.as_str()),
            etag: file.etag.clone(),
            size: file.size,
            offset: 0,
            inner: None,
            failures: 0,
            retries,
            done: false,
        };
        futures::stream::unfold(state, |mut st| async move {
            loop {
                if st.done {
                    return None;
                }
                if st.inner.is_none() {
                    if st.offset > 0 && st.offset >= st.size {
                        return None;
                    }
                    let opts = GetOptions {
                        range: (st.offset > 0).then_some(GetRange::Offset(st.offset)),
                        if_match: st.etag.clone(),
                        ..Default::default()
                    };
                    match st.store.get_opts(&st.path, opts).await {
                        Ok(r) => st.inner = Some(r.into_stream()),
                        Err(e @ object_store::Error::Precondition { .. }) => {
                            st.done = true;
                            return Some((
                                Err(io(format!("{e}: file changed upstream; re-run"))),
                                st,
                            ));
                        }
                        Err(e) => match st.fail(format!("GET {}: {e}", st.path)).await {
                            Some(err) => return Some((Err(err), st)),
                            None => continue,
                        },
                    }
                }
                match st.inner.as_mut().expect("inner set").next().await {
                    Some(Ok(b)) => {
                        st.offset += b.len() as u64;
                        st.failures = 0;
                        return Some((Ok(b), st));
                    }
                    Some(Err(e)) => match st.fail(format!("reading {}: {e}", st.path)).await {
                        Some(err) => return Some((Err(err), st)),
                        None => continue,
                    },
                    None => {
                        st.inner = None;
                        if st.offset < st.size {
                            let msg =
                                format!("{} ended at byte {} of {}", st.path, st.offset, st.size);
                            match st.fail(msg).await {
                                Some(err) => return Some((Err(err), st)),
                                None => continue,
                            }
                        }
                        return None;
                    }
                }
            }
        })
        .boxed()
    }
}

/// Whether an object store error means "your credentials may not read this"
/// (Massive answers HTTP 403 / AccessDenied for data outside your plan).
/// HTTP 403 (plan doesn't include the file). object_store reports it as
/// `PermissionDenied`; the text fallback matches only the status line and
/// S3 error codes, never bare digits (error texts include elapsed times
/// like "in 1.403s").
pub fn is_access_denied(e: &object_store::Error) -> bool {
    matches!(e, object_store::Error::PermissionDenied { .. }) || {
        let s = e.to_string();
        s.contains("403 Forbidden") || s.contains("<Code>AccessDenied</Code>")
    }
}

/// `us_stocks_sip/day_aggs_v1/2025/11/2025-11-05.csv.gz` -> 2025-11-05
pub fn date_from_key(key: &str) -> Option<NaiveDate> {
    let file = key.rsplit('/').next()?;
    let stem = file.strip_suffix(".csv.gz").or_else(|| file.strip_suffix(".csv"))?;
    NaiveDate::parse_from_str(stem, "%Y-%m-%d").ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use object_store::ObjectStoreExt;
    use object_store::PutPayload;

    /// Object store that fails reads after N bytes on the first request
    /// (simulates a dropped connection mid-download).
    #[derive(Debug)]
    struct Flaky {
        inner: InMemory,
        fail_after: u64,
        tripped: std::sync::atomic::AtomicBool,
    }
    impl std::fmt::Display for Flaky {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "Flaky")
        }
    }
    #[async_trait::async_trait]
    impl ObjectStore for Flaky {
        async fn put_opts(
            &self,
            l: &ObjPath,
            p: PutPayload,
            o: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(l, p, o).await
        }
        async fn put_multipart_opts(
            &self,
            l: &ObjPath,
            o: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(l, o).await
        }
        async fn get_opts(
            &self,
            l: &ObjPath,
            o: GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            use std::sync::atomic::Ordering;
            let first = o.range.is_none() && !self.tripped.swap(true, Ordering::SeqCst);
            let mut r = self.inner.get_opts(l, o).await?;
            if first {
                let limit = self.fail_after;
                let full = r.bytes().await?;
                let head = full.slice(0..limit as usize);
                let s = futures::stream::iter(vec![
                    Ok(head),
                    Err(object_store::Error::Generic {
                        store: "flaky",
                        source: "connection reset".into(),
                    }),
                ]);
                let meta = self.inner.head(l).await?;
                r = object_store::GetResult {
                    payload: object_store::GetResultPayload::Stream(s.boxed()),
                    range: 0..meta.size,
                    meta,
                    attributes: Default::default(),
                    extensions: Default::default(),
                };
            }
            Ok(r)
        }
        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<ObjPath>>,
        ) -> BoxStream<'static, object_store::Result<ObjPath>> {
            self.inner.delete_stream(locations)
        }
        fn list(
            &self,
            p: Option<&ObjPath>,
        ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            self.inner.list(p)
        }
        async fn list_with_delimiter(
            &self,
            p: Option<&ObjPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(p).await
        }
        async fn copy_opts(
            &self,
            from: &ObjPath,
            to: &ObjPath,
            o: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, o).await
        }
    }

    #[tokio::test]
    async fn stream_resumes_after_connection_drop() {
        let inner = InMemory::new();
        let data: Vec<u8> = (0..100_000u32).flat_map(|i| i.to_le_bytes()).collect();
        let key = ObjPath::from("p/x_v1/2025/01/2025-01-02.csv.gz");
        inner.put(&key, PutPayload::from(data.clone())).await.unwrap();
        let meta = inner.head(&key).await.unwrap();
        let flaky = Flaky { inner, fail_after: 123_457, tripped: Default::default() };
        let ff = FlatFiles::from_store(Arc::new(flaky));
        let file = RemoteFile {
            key: key.to_string(),
            date: NaiveDate::from_ymd_opt(2025, 1, 2).unwrap(),
            size: meta.size,
            etag: meta.e_tag,
        };
        let chunks: Vec<_> = ff.stream(&file, 3).collect().await;
        let got: Vec<u8> = chunks.into_iter().flat_map(|c| c.unwrap().to_vec()).collect();
        assert_eq!(got.len(), data.len());
        assert!(got == data, "resumed bytes differ");
    }

    #[test]
    fn parses_dates() {
        assert_eq!(
            date_from_key("us_stocks_sip/trades_v1/2025/11/2025-11-05.csv.gz"),
            NaiveDate::from_ymd_opt(2025, 11, 5)
        );
        assert_eq!(date_from_key("x/2025/11/readme.txt"), None);
    }

    #[tokio::test]
    async fn lists_by_range() {
        let mem = Arc::new(InMemory::new());
        for d in ["2024/12/2024-12-31", "2025/01/2025-01-02", "2025/01/2025-01-03"] {
            mem.put(&ObjPath::from(format!("p/x_v1/{d}.csv.gz")), PutPayload::from_static(b"a"))
                .await
                .unwrap();
        }
        let ff = FlatFiles::from_store(mem);
        let files = ff
            .list_range(
                "p/x_v1",
                NaiveDate::from_ymd_opt(2024, 12, 31).unwrap(),
                NaiveDate::from_ymd_opt(2025, 1, 2).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(files.len(), 2);
        assert_eq!(ff.discover().await.unwrap(), vec!["p/x_v1".to_string()]);
    }
}
