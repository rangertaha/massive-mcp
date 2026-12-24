//! Cloud object storage (S3 and S3-compatible, GCS, Azure) as the lake's home.
//!
//! When `storage.url` is set, the Parquet files, table metadata and the sync
//! manifest live in a bucket; the local data dir only keeps staging (`tmp/`),
//! exports and caches. Object stores have no directory rename and no locks,
//! so a remote lake uses a different commit protocol than a local one:
//!
//! ```text
//! <url>/lake/<table>/_table.json                                   compare-and-swap
//! <url>/lake/<table>/year=YYYY/month=MM/date=D/<run>-part-NNNNN.parquet  immutable
//! <url>/state/manifest/<table>.json                                compare-and-swap
//! ```
//!
//! - **Write**: a sync uploads a day's part files under names no other writer
//!   uses (`<run>` is unique per conversion), then commits them by adding the
//!   file names to the manifest with a conditional PUT (`If-Match` on the
//!   ETag). A lost race re-reads and retries, so any number of machines can
//!   sync into the same bucket.
//! - **Read**: the query engine only sees files the manifest lists
//!   ([`CommittedFiles`]), so half-uploaded days and replaced versions are
//!   invisible.
//! - **Delete**: replaced or pruned files are not deleted at once (a running
//!   query may still read them) but moved to the manifest's `garbage` list and
//!   removed once older than [`GC_GRACE`]. Uploads of crashed runs (never
//!   committed) are removed after [`ORPHAN_AGE`].
//!
//! The rest of the crate is synchronous around the lake, so this module runs
//! its async object-store calls on a small dedicated runtime and blocks on
//! them ([`Remote::block`]), which works from any thread, inside or outside a
//! Tokio runtime.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::future::Future;
use std::ops::Range;
use std::path::Path;
use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path as ObjPath;
use object_store::{
    GetOptions, GetRange, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    UpdateVersion,
};
use serde::de::DeserializeOwned;
use serde::Serialize;
use url::Url;

/// Replaced files stay readable this long (queries planned before the
/// replacement may still read them).
pub const GC_GRACE: Duration = Duration::from_secs(3600);
/// Uncommitted uploads older than this belong to crashed runs.
pub const ORPHAN_AGE: Duration = Duration::from_secs(24 * 3600);
/// Conditional-update attempts before giving up (each conflict means another
/// writer committed; contention is per commit, not per day).
pub const CAS_ATTEMPTS: u32 = 200;
/// Retries of network failures within one read-modify-write.
const TRANSIENT_RETRIES: u32 = 6;

/// A stored JSON object that doesn't parse: retrying won't help.
fn is_parse_error(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.is::<serde_json::Error>())
}

/// Settings for a remote lake (`[storage]` in the config).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StorageSpec {
    /// `s3://bucket/prefix`, `gs://bucket/prefix`, `az://container/prefix`, ...
    pub url: String,
    /// Extra object_store options (`aws_region`, `aws_endpoint`,
    /// `google_service_account`, `azure_storage_account_name`, ...).
    /// Credentials are also read from the usual environment variables.
    pub options: BTreeMap<String, String>,
}

/// A lake root in an object store.
#[derive(Clone)]
pub struct Remote {
    store: Arc<dyn ObjectStore>,
    /// `scheme://bucket` — what DataFusion registers the store under.
    base: Url,
    /// Path of the lake root inside the bucket (may be empty).
    root: ObjPath,
    spec: Option<StorageSpec>,
}

impl fmt::Debug for Remote {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Remote({})", self.url())
    }
}

fn runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .thread_name("massive-remote")
            .enable_all()
            .build()
            .expect("starting the object-store runtime")
    })
}

/// Parse `url` into (`scheme://bucket`, path inside the bucket).
fn split_url(url: &str) -> Result<(Url, ObjPath)> {
    let u = Url::parse(url.trim_end_matches('/'))
        .with_context(|| format!("storage.url `{url}` is not a URL (e.g. s3://bucket/massive)"))?;
    let (scheme, path) = object_store::ObjectStoreScheme::parse(&u)
        .map_err(|e| anyhow!("storage.url `{url}`: {e}"))?;
    use object_store::ObjectStoreScheme as S;
    match scheme {
        S::AmazonS3 | S::GoogleCloudStorage | S::MicrosoftAzure => {}
        S::Local => bail!(
            "storage.url `{url}`: for a local directory set data_dir instead \
             (local disks don't support the conditional writes a shared lake needs)"
        ),
        other => {
            bail!("storage.url `{url}`: unsupported storage {other:?} (use s3://, gs:// or az://)")
        }
    }
    let base = Url::parse(&u[..url::Position::BeforePath])?;
    Ok((base, ObjPath::parse(path)?))
}

impl Remote {
    /// Connect to the bucket described by `spec`. Credentials come from
    /// `spec.options` and the environment (`AWS_*`, `GOOGLE_*`, `AZURE_*`).
    pub fn open(spec: &StorageSpec) -> Result<Self> {
        let (base, root) = split_url(&spec.url)?;
        let store = build_store(spec)?;
        Ok(Self { store, base, root, spec: Some(spec.clone()) })
    }

    /// A lake in an existing store (tests: `InMemory`). `url` names it, e.g.
    /// `memory://test/lake-root` is not parsed by object_store, so pass the
    /// base and root explicitly.
    pub fn from_store(store: Arc<dyn ObjectStore>, base: &str, root: &str) -> Result<Self> {
        Ok(Self { store, base: Url::parse(base)?, root: ObjPath::parse(root)?, spec: None })
    }

    /// `scheme://bucket/root`, for messages.
    pub fn url(&self) -> String {
        let base = self.base.as_str().trim_end_matches('/');
        if self.root.as_ref().is_empty() {
            base.to_string()
        } else {
            format!("{base}/{}", self.root)
        }
    }

    pub fn base_url(&self) -> &Url {
        &self.base
    }

    /// A new client for the same bucket (the query engine uses its own, so
    /// its connections live on its runtime).
    pub fn fresh_store(&self) -> Result<Arc<dyn ObjectStore>> {
        match &self.spec {
            Some(spec) => build_store(spec),
            None => Ok(self.store.clone()),
        }
    }

    /// Object path for `rel` (`/`-separated, relative to the lake root).
    pub fn path(&self, rel: &str) -> ObjPath {
        let mut p = self.root.clone();
        for part in rel.split('/').filter(|s| !s.is_empty()) {
            p = p.join(part);
        }
        p
    }

    /// `rel` of an object path under the root (inverse of [`Remote::path`]).
    pub fn rel(&self, p: &ObjPath) -> Option<String> {
        let parts: Vec<_> = p.prefix_match(&self.root)?.map(|s| s.as_ref().to_string()).collect();
        Some(parts.join("/"))
    }

    /// Run an object-store future to completion from synchronous code.
    pub fn block<F>(&self, f: F) -> F::Output
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        // Wait on a plain channel, not the task's JoinHandle: polling a
        // JoinHandle from inside a Tokio task counts against that task's
        // cooperative budget, which never refills while we block, so after
        // ~128 calls the handle would report "not ready" forever (busy loop).
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        runtime().spawn(async move {
            let _ = tx.send(f.await);
        });
        rx.recv().expect("object-store task panicked")
    }

    /// Read a JSON object and its version; `None` if it doesn't exist.
    /// Network failures are retried; a value that doesn't parse is an error.
    pub fn get_json<T: DeserializeOwned + Send + 'static>(
        &self,
        rel: &str,
    ) -> Result<Option<(T, UpdateVersion)>> {
        Ok(self.get_json_many(vec![rel.to_string()])?.pop().flatten())
    }

    /// [`Remote::get_json`] for several objects at once (fetched in parallel).
    pub fn get_json_many<T: DeserializeOwned + Send + 'static>(
        &self,
        rels: Vec<String>,
    ) -> Result<Vec<Option<(T, UpdateVersion)>>> {
        let mut tries = 0u32;
        loop {
            let (store, url) = (self.store.clone(), self.url());
            let paths: Vec<(ObjPath, String)> =
                rels.iter().map(|r| (self.path(r), format!("{url}/{r}"))).collect();
            let r = self.block(async move {
                let gets = paths.into_iter().map(|(path, shown)| {
                    let store = store.clone();
                    async move { read_json::<T>(&store, &path, &shown).await }
                });
                futures::stream::iter(gets).buffered(16).collect::<Vec<_>>().await
            });
            match r.into_iter().collect::<Result<Vec<_>>>() {
                Ok(v) => return Ok(v),
                Err(e) if tries < TRANSIENT_RETRIES && !is_parse_error(&e) => {
                    tries += 1;
                    tracing::warn!("{e:#}; retrying");
                    std::thread::sleep(Duration::from_secs(2u64.pow(tries)));
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Overwrite a JSON object unconditionally.
    pub fn put_json<T: Serialize>(&self, rel: &str, v: &T) -> Result<()> {
        let body = serde_json::to_vec(v)?;
        let (store, path) = (self.store.clone(), self.path(rel));
        let shown = format!("{}/{rel}", self.url());
        self.block(async move {
            store
                .put(&path, PutPayload::from(body))
                .await
                .with_context(|| format!("writing {shown}"))
        })?;
        Ok(())
    }

    /// Write a JSON object only if it is still at version `prev` (`None`:
    /// only if it doesn't exist). `Ok(false)` if another writer got there
    /// first. Network failures are retried; a retried write that had in fact
    /// landed reports a conflict, which callers resolve by re-reading.
    pub fn put_json_cas<T: Serialize>(
        &self,
        rel: &str,
        v: &T,
        prev: Option<UpdateVersion>,
    ) -> Result<bool> {
        let shown = format!("{}/{rel}", self.url());
        let body = Bytes::from(serde_json::to_vec(v)?);
        let mut tries = 0u32;
        loop {
            let mode = match &prev {
                Some(version) => PutMode::Update(version.clone()),
                None => PutMode::Create,
            };
            let (store, path, body) = (self.store.clone(), self.path(rel), body.clone());
            let r = self.block(async move {
                store.put_opts(&path, PutPayload::from(body), PutOptions::from(mode)).await
            });
            match r {
                Ok(_) => return Ok(true),
                Err(object_store::Error::Precondition { .. })
                | Err(object_store::Error::AlreadyExists { .. }) => return Ok(false),
                Err(e @ object_store::Error::NotImplemented { .. })
                | Err(e @ object_store::Error::NotSupported { .. }) => {
                    return Err(anyhow!(e)).with_context(|| {
                        format!(
                            "writing {shown}: this storage does not support conditional writes, \
                             which a shared lake needs (S3: set storage.options.aws_conditional_put = \"etag\")"
                        )
                    });
                }
                Err(e) if tries < TRANSIENT_RETRIES => {
                    tries += 1;
                    tracing::warn!("writing {shown}: {e}; retrying");
                    std::thread::sleep(Duration::from_secs(2u64.pow(tries)));
                }
                Err(e) => return Err(anyhow!(e)).with_context(|| format!("writing {shown}")),
            }
        }
    }

    /// Read-modify-write a JSON object atomically: `f` gets the current value
    /// (`None` if absent) and returns the new one, or `None` to leave it
    /// unchanged. Retried on conflicts, so `f` must be repeatable (and, since
    /// a timed-out write may have landed, idempotent). Returns the value as
    /// stored afterwards.
    pub fn update_json<T, F>(&self, rel: &str, mut f: F) -> Result<Option<T>>
    where
        T: Serialize + DeserializeOwned + Clone + Send + 'static,
        F: FnMut(Option<&T>) -> Result<Option<T>>,
    {
        for attempt in 0..CAS_ATTEMPTS {
            let current = self.get_json::<T>(rel)?;
            let Some(new) = f(current.as_ref().map(|(v, _)| v))? else {
                return Ok(current.map(|(v, _)| v));
            };
            if self.put_json_cas(rel, &new, current.map(|(_, v)| v))? {
                return Ok(Some(new));
            }
            conflict_backoff(attempt);
        }
        bail!(
            "writing {}/{rel}: gave up after {CAS_ATTEMPTS} conflicting concurrent updates",
            self.url()
        )
    }

    /// ETag of an object (cheap change detection); `None` if absent.
    pub fn etag(&self, rel: &str) -> Result<Option<String>> {
        let (store, path) = (self.store.clone(), self.path(rel));
        self.block(async move {
            match store.head(&path).await {
                Ok(m) => Ok(Some(m.e_tag.unwrap_or_else(|| m.last_modified.to_rfc3339()))),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(anyhow!(e)),
            }
        })
    }

    /// Upload a local file (multipart above `PART_SIZE`). Returns its size.
    /// At most `MAX_UPLOADS` files upload at once process-wide, each with
    /// `PART_CONCURRENCY` parts in flight, so many parallel syncs can't
    /// open more connections than the uplink can serve (connects then time
    /// out). A failed upload is aborted and retried.
    pub fn upload(&self, local: &Path, rel: &str) -> Result<u64> {
        let (store, path, local) = (self.store.clone(), self.path(rel), local.to_path_buf());
        let shown = format!("{}/{rel}", self.url());
        self.block(async move {
            let mut attempt = 0u32;
            loop {
                let r = {
                    let _slot = upload_slots().acquire().await?;
                    upload_once(&store, &path, &local).await
                };
                match r {
                    Ok(n) => return Ok(n),
                    Err(e) if attempt + 1 < UPLOAD_ATTEMPTS => {
                        attempt += 1;
                        tracing::warn!("uploading {shown} (attempt {attempt}): {e:#}; retrying");
                        tokio::time::sleep(Duration::from_secs(2u64.pow(attempt + 1))).await;
                    }
                    Err(e) => return Err(e.context(format!("uploading {shown}"))),
                }
            }
        })
    }

    /// Download an object to a local file (streamed; retried on failure).
    pub fn download(&self, rel: &str, local: &Path) -> Result<u64> {
        let shown = format!("{}/{rel}", self.url());
        let mut tries = 0u32;
        loop {
            let (store, path, local2) = (self.store.clone(), self.path(rel), local.to_path_buf());
            let r = self.block(async move {
                use tokio::io::AsyncWriteExt;
                let mut out = tokio::fs::File::create(&local2).await?;
                let mut s = store.get(&path).await?.into_stream();
                let mut n = 0u64;
                while let Some(chunk) = s.next().await {
                    let chunk = chunk?;
                    n += chunk.len() as u64;
                    out.write_all(&chunk).await?;
                }
                out.flush().await?;
                Ok::<_, anyhow::Error>(n)
            });
            match r {
                Ok(n) => return Ok(n),
                Err(e) if tries < TRANSIENT_RETRIES => {
                    tries += 1;
                    tracing::warn!("downloading {shown}: {e:#}; retrying");
                    std::thread::sleep(Duration::from_secs(2u64.pow(tries)));
                }
                Err(e) => return Err(e.context(format!("downloading {shown}"))),
            }
        }
    }

    /// Every object under `rel` (recursively).
    pub fn list(&self, rel: &str) -> Result<Vec<ObjectMeta>> {
        let (store, path) = (self.store.clone(), self.path(rel));
        let shown = format!("{}/{rel}", self.url());
        self.block(async move {
            store
                .list(Some(&path))
                .try_collect::<Vec<_>>()
                .await
                .with_context(|| format!("listing {shown}"))
        })
    }

    /// Delete objects (missing ones are fine). Returns how many failed, with
    /// the first error.
    pub fn delete(&self, paths: Vec<ObjPath>) -> (usize, Option<String>) {
        if paths.is_empty() {
            return (0, None);
        }
        let store = self.store.clone();
        self.block(async move {
            let s = futures::stream::iter(paths.into_iter().map(Ok)).boxed();
            let results: Vec<_> = store.delete_stream(s).collect().await;
            let mut failed = 0;
            let mut first = None;
            for r in results {
                match r {
                    Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                    Err(e) => {
                        failed += 1;
                        first.get_or_insert_with(|| e.to_string());
                    }
                }
            }
            (failed, first)
        })
    }

    /// Parquet footer row count of an object (deep verify): reads only the
    /// footer, so a truncated or corrupt file is an error.
    pub fn parquet_rows(&self, rel: &str, size: u64) -> Result<u64> {
        use datafusion::parquet::file::metadata::ParquetMetaDataReader;
        let (store, path) = (self.store.clone(), self.path(rel));
        self.block(async move {
            anyhow::ensure!(size >= 12, "{size} bytes: too small for Parquet");
            // most footers fit in the first read
            let start = size.saturating_sub(64 << 10);
            let tail = store.get_range(&path, start..size).await?;
            anyhow::ensure!(tail.len() as u64 == size - start, "short read");
            let end = tail.len() - 8;
            anyhow::ensure!(&tail[end + 4..] == b"PAR1", "no Parquet footer");
            let len = u32::from_le_bytes(tail[end..end + 4].try_into().unwrap()) as u64;
            anyhow::ensure!(len + 12 <= size, "footer length {len} exceeds the file");
            let meta = if len as usize <= end {
                tail.slice(end - len as usize..end)
            } else {
                store.get_range(&path, size - 8 - len..size - 8).await?
            };
            let m = ParquetMetaDataReader::decode_metadata(&meta)?;
            Ok(m.file_metadata().num_rows() as u64)
        })
    }

    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }
}

/// Multipart part size.
const PART_SIZE: usize = 16 << 20;
/// Parts in flight per upload.
const PART_CONCURRENCY: usize = 2;
/// Files uploading at once, process-wide.
const MAX_UPLOADS: usize = 8;
/// Tries per file.
const UPLOAD_ATTEMPTS: u32 = 4;

fn upload_slots() -> &'static tokio::sync::Semaphore {
    static SLOTS: OnceLock<tokio::sync::Semaphore> = OnceLock::new();
    SLOTS.get_or_init(|| tokio::sync::Semaphore::new(MAX_UPLOADS))
}

async fn upload_once(store: &Arc<dyn ObjectStore>, path: &ObjPath, local: &Path) -> Result<u64> {
    use tokio::io::AsyncWriteExt;
    let mut src = tokio::fs::File::open(local)
        .await
        .with_context(|| format!("opening {}", local.display()))?;
    let mut dst =
        object_store::buffered::BufWriter::with_capacity(store.clone(), path.clone(), PART_SIZE)
            .with_max_concurrency(PART_CONCURRENCY);
    let r = async {
        let n = tokio::io::copy(&mut src, &mut dst).await?;
        dst.shutdown().await?;
        Ok::<_, std::io::Error>(n)
    }
    .await;
    match r {
        Ok(n) => Ok(n),
        Err(e) => {
            // don't leave a half-finished multipart upload behind (best effort)
            let _ = dst.abort().await;
            Err(anyhow!(e))
        }
    }
}

/// Sleep a little after losing a compare-and-swap race (jittered, growing).
pub fn conflict_backoff(attempt: u32) {
    let ms = 5 + (attempt as u64).min(20) * 10 + jitter() % 50;
    std::thread::sleep(Duration::from_millis(ms));
}

async fn read_json<T: DeserializeOwned>(
    store: &Arc<dyn ObjectStore>,
    path: &ObjPath,
    shown: &str,
) -> Result<Option<(T, UpdateVersion)>> {
    let r = match store.get_opts(path, GetOptions::default()).await {
        Ok(r) => r,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(e) => return Err(anyhow!(e).context(format!("reading {shown}"))),
    };
    let version = UpdateVersion { e_tag: r.meta.e_tag.clone(), version: r.meta.version.clone() };
    let bytes = r.bytes().await.with_context(|| format!("reading {shown}"))?;
    let v = serde_json::from_slice(&bytes).with_context(|| format!("parsing {shown}"))?;
    Ok(Some((v, version)))
}

fn jitter() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0)
}

/// A name no other writer uses: `<unix-ms hex>-<pid hex>-<counter>-<nanos hex>`.
pub fn run_id() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let now =
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    format!(
        "{:x}-{:x}-{}-{:x}",
        now.as_millis(),
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed),
        now.subsec_nanos()
    )
}

fn build_store(spec: &StorageSpec) -> Result<Arc<dyn ObjectStore>> {
    let (base, _) = split_url(&spec.url)?;
    let u = Url::parse(spec.url.trim_end_matches('/'))?;
    let (scheme, _) = object_store::ObjectStoreScheme::parse(&u)?;
    use object_store::ObjectStoreScheme as S;
    macro_rules! build {
        ($b:ty) => {{
            // Generous timeouts: big parts on a slow uplink, and connects
            // queued behind busy connections. Options below can override.
            let client = object_store::ClientOptions::new()
                .with_connect_timeout(Duration::from_secs(30))
                .with_timeout(Duration::from_secs(600));
            let retry = object_store::RetryConfig {
                max_retries: 10,
                retry_timeout: Duration::from_secs(900),
                ..Default::default()
            };
            let mut b = <$b>::from_env()
                .with_url(base.as_str())
                .with_client_options(client)
                .with_retry(retry);
            for (k, v) in &spec.options {
                let key = k.to_ascii_lowercase().parse().map_err(|_| {
                    anyhow!("storage.options: unknown option `{k}` for {}", base.scheme())
                })?;
                b = b.with_config(key, v);
            }
            Arc::new(b.build().with_context(|| format!("connecting to {}", spec.url))?)
                as Arc<dyn ObjectStore>
        }};
    }
    Ok(match scheme {
        S::AmazonS3 => build!(object_store::aws::AmazonS3Builder),
        S::GoogleCloudStorage => build!(object_store::gcp::GoogleCloudStorageBuilder),
        S::MicrosoftAzure => build!(object_store::azure::MicrosoftAzureBuilder),
        other => bail!("unsupported storage {other:?}"),
    })
}

/// Whether an option name holds a secret (masked in `config show`).
pub fn is_secret_option(k: &str) -> bool {
    let k = k.to_ascii_lowercase();
    ["secret", "token", "password", "key", "sas", "credential"]
        .iter()
        .any(|s| k.contains(s) && !k.ends_with("_id") && !k.contains("key_id"))
}

/// What [`push`] did.
#[derive(Debug, Clone, Default, Serialize)]
pub struct PushReport {
    pub days: usize,
    pub bytes: u64,
    /// Already in the bucket (same source file).
    pub skipped: usize,
    /// In the local manifest but without files on disk.
    pub missing: usize,
}

/// Copy a local lake into a remote one, day by day through the normal commit
/// protocol (safe while others use the bucket; resumable: days already there
/// from the same source file are skipped). `progress` gets each day's bytes.
pub fn push(
    local: &crate::lake::Lake,
    dst: &crate::lake::Lake,
    jobs: usize,
    progress: &(dyn Fn(u64) + Sync),
) -> Result<PushReport> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;
    anyhow::ensure!(!local.is_remote() && dst.is_remote(), "push copies a local lake to storage");
    let m = local.load_manifest()?;
    let have = dst.load_manifest()?;
    let mut work = vec![];
    let mut report = PushReport::default();
    for (table, days) in &m.tables {
        if let Some(meta) = local.read_table_meta(table)? {
            dst.update_table_meta(table, |cur| {
                let Some(cur) = cur else { return Ok(Some(meta.clone())) };
                anyhow::ensure!(
                    cur.prefix == meta.prefix,
                    "table `{table}` in {} holds `{}`, not `{}`",
                    dst.location(),
                    cur.prefix,
                    meta.prefix
                );
                for (col, ty) in &meta.columns {
                    if let Some(other) = cur.columns.get(col).filter(|o| *o != ty) {
                        bail!(
                            "table `{table}`: column `{col}` is {ty} locally but {other} in {}",
                            dst.location()
                        );
                    }
                }
                let mut new = cur.clone();
                for (col, ty) in &meta.columns {
                    new.columns.entry(col.clone()).or_insert_with(|| ty.clone());
                }
                if !meta.sort_known || (new.sort_known && new.sorted_by != meta.sorted_by) {
                    new.sorted_by.clear();
                }
                Ok((new != *cur).then_some(new))
            })?;
        }
        for (date, e) in days {
            let there = have.get(table, *date).is_some_and(|d| {
                d.etag == e.etag && d.remote_size == e.remote_size && !d.files.is_empty()
            });
            if there {
                report.skipped += 1;
            } else if !local.has_partition(table, *date) {
                report.missing += 1;
            } else {
                work.push((table.clone(), *date, e.clone()));
            }
        }
    }
    let next = AtomicUsize::new(0);
    let out = Mutex::new((report, None::<anyhow::Error>));
    std::thread::scope(|s| {
        for _ in 0..jobs.clamp(1, 64).min(work.len().max(1)) {
            s.spawn(|| loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                let Some((table, date, e)) = work.get(i) else { break };
                if out.lock().unwrap().1.is_some() {
                    break;
                }
                let dir = local.partition_dir(table, *date);
                match dst.commit_day(&dir, table, *date, e.clone()) {
                    Ok(_) => {
                        let mut o = out.lock().unwrap();
                        o.0.days += 1;
                        o.0.bytes += e.parquet_bytes;
                        progress(e.parquet_bytes);
                    }
                    Err(err) => {
                        let mut o = out.lock().unwrap();
                        o.1.get_or_insert(err.context(format!("{table} {date}")));
                    }
                }
            });
        }
    });
    let (report, err) = out.into_inner().unwrap();
    match err {
        Some(e) => Err(e),
        None => Ok(report),
    }
}

/// A file the manifest no longer references, deletable after [`GC_GRACE`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Garbage {
    /// Path relative to the lake root.
    pub path: String,
    pub since: DateTime<Utc>,
}

/// The object store the query engine reads through: lists under the lake
/// show only committed files (see the module docs). Everything else passes
/// through.
#[derive(Debug)]
pub struct CommittedFiles {
    inner: Arc<dyn ObjectStore>,
    lake_prefix: ObjPath,
    /// Committed files, with the size if the manifest tells it.
    visible: Arc<RwLock<BTreeMap<String, Option<u64>>>>,
    cache: Option<crate::cache::FileCache>,
    /// Sizes seen in listings (the engine always lists before it reads).
    sizes: Arc<RwLock<HashMap<ObjPath, u64>>>,
}

impl CommittedFiles {
    pub fn new(inner: Arc<dyn ObjectStore>, lake_prefix: ObjPath) -> Self {
        Self {
            inner,
            lake_prefix,
            visible: Default::default(),
            cache: None,
            sizes: Default::default(),
        }
    }

    /// Keep small files and footers in `cache`.
    pub fn with_cache(mut self, cache: Option<crate::cache::FileCache>) -> Self {
        self.cache = cache;
        self
    }

    /// `ranges` of a file through the cache; `None` if they aren't cacheable.
    async fn cached(
        &self,
        l: &ObjPath,
        ranges: &[Range<u64>],
    ) -> Option<object_store::Result<Vec<Bytes>>> {
        use crate::cache::{Part, FOOTER, SMALL_FILE};
        let cache = self.cache.as_ref()?;
        let size = *self.sizes.read().unwrap().get(l)?;
        if ranges.iter().any(|r| r.start > r.end || r.end > size) {
            return None; // let the store report it
        }
        let fetch = |range: Range<u64>, part: Part| async move {
            let len = range.end - range.start;
            if let Some(b) = cache.get(l.as_ref(), &part, len).await {
                return Ok(b);
            }
            let b = self.inner.get_ranges(l, &[range]).await?.pop().unwrap_or_default();
            if b.len() as u64 == len {
                cache.put(l.as_ref(), &part, &b).await;
            }
            Ok::<_, object_store::Error>(b)
        };
        if size <= SMALL_FILE {
            let whole = match fetch(0..size, Part::Whole).await {
                Ok(b) if b.len() as u64 == size => b,
                Ok(_) => return None,
                Err(e) => return Some(Err(e)),
            };
            return Some(Ok(ranges
                .iter()
                .map(|r| whole.slice(r.start as usize..r.end as usize))
                .collect()));
        }
        if ranges.iter().all(|r| r.start >= size.saturating_sub(FOOTER)) {
            let reads = ranges.iter().map(|r| fetch(r.clone(), Part::Footer(r.clone())));
            return Some(futures::future::try_join_all(reads).await);
        }
        // columns of a large file, so that asking again is quick
        if ranges.iter().any(|r| r.end - r.start > crate::cache::DATA) {
            return None;
        }
        let parts: Vec<Part> = ranges.iter().cloned().map(Part::Columns).collect();
        let gets =
            ranges.iter().zip(&parts).map(|(r, p)| cache.get(l.as_ref(), p, r.end - r.start));
        let mut have = futures::future::join_all(gets).await;
        let missing: Vec<usize> = (0..ranges.len()).filter(|i| have[*i].is_none()).collect();
        if !missing.is_empty() {
            // in one call, so that the store can join neighbouring ranges
            let want: Vec<Range<u64>> = missing.iter().map(|i| ranges[*i].clone()).collect();
            let got = match self.inner.get_ranges(l, &want).await {
                Ok(g) if g.len() == want.len() => g,
                Ok(_) => return None,
                Err(e) => return Some(Err(e)),
            };
            for (i, b) in missing.into_iter().zip(got) {
                cache.put_later(l.as_ref(), &parts[i], &b);
                have[i] = Some(b);
            }
        }
        Some(Ok(have.into_iter().flatten().collect()))
    }

    /// The committed files under `prefix`, from the manifest alone. `None`
    /// if it doesn't tell everything a listing would.
    fn list_manifest(&self, prefix: Option<&ObjPath>) -> Option<Vec<ObjectMeta>> {
        let p = prefix.filter(|p| p.prefix_match(&self.lake_prefix).is_some())?;
        let start = format!("{p}/");
        let visible = self.visible.read().unwrap();
        let mut out = vec![];
        for (k, size) in visible.range(start.clone()..).take_while(|(k, _)| k.starts_with(&start)) {
            out.push(ObjectMeta {
                location: ObjPath::parse(k).ok()?,
                // files are never rewritten, so any fixed time will do
                last_modified: Default::default(),
                size: (*size)?,
                e_tag: None,
                version: None,
            });
        }
        let mut sizes = self.sizes.write().unwrap();
        sizes.extend(out.iter().map(|m| (m.location.clone(), m.size)));
        Some(out)
    }

    /// Replace the set of visible files (after re-reading the manifest).
    pub fn set_visible(&self, files: impl IntoIterator<Item = (ObjPath, Option<u64>)>) {
        let files: BTreeMap<String, Option<u64>> =
            files.into_iter().map(|(p, n)| (p.to_string(), n)).collect();
        self.sizes.write().unwrap().retain(|p, _| files.contains_key(p.as_ref()));
        *self.visible.write().unwrap() = files;
    }

    fn keep(&self, m: &ObjectMeta) -> bool {
        m.location.prefix_match(&self.lake_prefix).is_none()
            || self.visible.read().unwrap().contains_key(m.location.as_ref())
    }
}

impl fmt::Display for CommittedFiles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CommittedFiles({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for CommittedFiles {
    async fn put_opts(
        &self,
        l: &ObjPath,
        p: PutPayload,
        o: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(l, p, o).await
    }
    async fn put_multipart_opts(
        &self,
        l: &ObjPath,
        o: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(l, o).await
    }
    async fn get_opts(&self, l: &ObjPath, o: GetOptions) -> object_store::Result<GetResult> {
        let size = self.sizes.read().unwrap().get(l).copied();
        let range = match (&o.range, size) {
            (Some(GetRange::Bounded(r)), Some(n)) => Some(r.start..r.end.min(n)),
            (Some(GetRange::Suffix(k)), Some(n)) => Some(n.saturating_sub(*k)..n),
            _ => None,
        };
        let plain = GetOptions { range: o.range.clone(), ..Default::default() };
        if let (Some(r), Some(size), false, true) =
            (range, size, o.head, format!("{o:?}") == format!("{plain:?}"))
        {
            if let Some(got) = self.cached(l, std::slice::from_ref(&r)).await {
                let b = got?.pop().unwrap_or_default();
                return Ok(GetResult {
                    payload: GetResultPayload::Stream(
                        futures::stream::once(async move { Ok(b) }).boxed(),
                    ),
                    meta: ObjectMeta {
                        location: l.clone(),
                        last_modified: Default::default(),
                        size,
                        e_tag: None,
                        version: None,
                    },
                    range: r,
                    attributes: Default::default(),
                    extensions: Default::default(),
                });
            }
        }
        self.inner.get_opts(l, o).await
    }
    async fn get_ranges(
        &self,
        l: &ObjPath,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        match self.cached(l, ranges).await {
            Some(r) => r,
            None => self.inner.get_ranges(l, ranges).await,
        }
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjPath>> {
        self.inner.delete_stream(locations)
    }
    fn list(&self, p: Option<&ObjPath>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        if let Some(files) = self.list_manifest(p) {
            return futures::stream::iter(files.into_iter().map(Ok)).boxed();
        }
        let (prefix, visible) = (self.lake_prefix.clone(), self.visible.clone());
        let sizes = self.sizes.clone();
        self.inner
            .list(p)
            .try_filter(move |m| {
                let keep = m.location.prefix_match(&prefix).is_none()
                    || visible.read().unwrap().contains_key(m.location.as_ref());
                if keep {
                    sizes.write().unwrap().insert(m.location.clone(), m.size);
                }
                futures::future::ready(keep)
            })
            .boxed()
    }
    async fn list_with_delimiter(&self, p: Option<&ObjPath>) -> object_store::Result<ListResult> {
        if let (Some(files), Some(p)) = (self.list_manifest(p), p) {
            let mut r = ListResult {
                common_prefixes: vec![],
                objects: vec![],
                extensions: Default::default(),
            };
            for m in files {
                let mut rest = m.location.prefix_match(p).expect("listed by prefix");
                let first = rest.next();
                match (first, rest.next()) {
                    (Some(dir), Some(_)) => {
                        let dir = p.clone().join(dir);
                        // the files are in order
                        if r.common_prefixes.last() != Some(&dir) {
                            r.common_prefixes.push(dir);
                        }
                    }
                    _ => {
                        drop(rest);
                        r.objects.push(m);
                    }
                }
            }
            return Ok(r);
        }
        let mut r = self.inner.list_with_delimiter(p).await?;
        r.objects.retain(|m| self.keep(m));
        let mut sizes = self.sizes.write().unwrap();
        sizes.extend(r.objects.iter().map(|m| (m.location.clone(), m.size)));
        drop(sizes);
        Ok(r)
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

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    fn remote() -> Remote {
        Remote::from_store(Arc::new(InMemory::new()), "s3://bucket", "root/lake-x").unwrap()
    }

    #[test]
    fn urls_split_into_bucket_and_root() {
        let (base, root) = split_url("s3://my-bucket/a/b/").unwrap();
        assert_eq!(base.as_str(), "s3://my-bucket");
        assert_eq!(root.as_ref(), "a/b");
        // domain-named GCS buckets contain dots
        let (base, root) = split_url("gs://finint.cybint.io/massive").unwrap();
        assert_eq!((base.as_str(), root.as_ref()), ("gs://finint.cybint.io", "massive"));
        let (base, root) = split_url("gs://b").unwrap();
        assert_eq!((base.as_str(), root.as_ref()), ("gs://b", ""));
        assert!(split_url("file:///tmp/x").is_err());
        assert!(split_url("not a url").is_err());
    }

    #[test]
    fn paths_round_trip() {
        let r = remote();
        let p = r.path("lake/t/_table.json");
        assert_eq!(p.as_ref(), "root/lake-x/lake/t/_table.json");
        assert_eq!(r.rel(&p).unwrap(), "lake/t/_table.json");
        assert_eq!(r.url(), "s3://bucket/root/lake-x");
    }

    #[test]
    fn concurrent_updates_lose_nothing() {
        let r = remote();
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let r = r.clone();
                std::thread::spawn(move || {
                    for i in 0..10 {
                        r.update_json::<Vec<String>, _>("state/x.json", |cur| {
                            let mut v = cur.cloned().unwrap_or_default();
                            v.push(format!("{t}-{i}"));
                            Ok(Some(v))
                        })
                        .unwrap();
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        let (v, _) = r.get_json::<Vec<String>>("state/x.json").unwrap().unwrap();
        assert_eq!(v.len(), 80);
    }

    #[tokio::test]
    async fn blocking_calls_work_inside_a_runtime() {
        // the crate calls the lake synchronously from async code
        let r = remote();
        r.put_json("a.json", &vec![1, 2, 3]).unwrap();
        let (v, _) = r.get_json::<Vec<i32>>("a.json").unwrap().unwrap();
        assert_eq!(v, vec![1, 2, 3]);
        assert!(r.etag("a.json").unwrap().is_some());
        assert!(r.etag("b.json").unwrap().is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn many_blocking_calls_from_one_task_do_not_spin() {
        // regression: waiting on JoinHandles exhausted the task's coop budget
        // after ~128 calls and then busy-looped forever
        let r = remote();
        r.put_json("a.json", &1).unwrap();
        let t = std::time::Instant::now();
        for _ in 0..1000 {
            assert!(r.etag("a.json").unwrap().is_some());
        }
        assert!(t.elapsed() < std::time::Duration::from_secs(30));
    }

    #[tokio::test]
    async fn committed_files_hides_uncommitted_objects() {
        let mem: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for p in ["r/lake/t/date=1/a.parquet", "r/lake/t/date=1/b.parquet", "r/other.txt"] {
            mem.put(&ObjPath::from(p), PutPayload::from_static(b"x")).await.unwrap();
        }
        let cf = CommittedFiles::new(mem, ObjPath::from("r/lake"));
        cf.set_visible([(ObjPath::from("r/lake/t/date=1/a.parquet"), None)]);
        let all: Vec<String> =
            cf.list(None).map_ok(|m| m.location.to_string()).try_collect().await.unwrap();
        assert_eq!(all.len(), 2);
        assert!(all.contains(&"r/lake/t/date=1/a.parquet".to_string()));
        assert!(all.contains(&"r/other.txt".to_string()));
        let d = cf.list_with_delimiter(Some(&ObjPath::from("r/lake/t/date=1"))).await.unwrap();
        assert_eq!(d.objects.len(), 1);
    }

    #[tokio::test]
    async fn listings_come_from_the_manifest_when_it_knows_the_sizes() {
        // an empty bucket: nothing below can come from it
        let cf = CommittedFiles::new(Arc::new(InMemory::new()), ObjPath::from("r/lake"));
        let files =
            ["t/date=1/a.parquet", "t/date=1/b.parquet", "t/date=2/c.parquet", "t2/date=1/d"];
        let path = |f: &str| ObjPath::from(format!("r/lake/{f}"));
        cf.set_visible(files.map(|f| (path(f), Some(7))));
        let list = |p: &str| cf.list(Some(&path(p))).try_collect::<Vec<_>>();
        let t = list("t").await.unwrap();
        assert_eq!(t.len(), 3, "not those of t2");
        assert!(t.iter().all(|m| m.size == 7));
        let d = cf.list_with_delimiter(Some(&path("t"))).await.unwrap();
        assert_eq!(d.common_prefixes, [path("t/date=1"), path("t/date=2")]);
        assert!(d.objects.is_empty());
        let d = cf.list_with_delimiter(Some(&path("t/date=1"))).await.unwrap();
        assert_eq!((d.objects.len(), d.common_prefixes.len()), (2, 0));
        // one unknown size: ask the bucket
        cf.set_visible([(path(files[0]), Some(7)), (path(files[1]), None)]);
        assert!(list("t").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn columns_of_large_files_are_read_once() {
        let mem = Arc::new(InMemory::new());
        let p = ObjPath::from("r/lake/t/date=1/a.parquet");
        let data: Vec<u8> = (0..3_000_000u32).map(|i| (i % 251) as u8).collect();
        mem.put(&p, PutPayload::from(data.clone())).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let cache = crate::cache::FileCache::open(dir.path(), "s3://b", 1 << 30);
        let cf = CommittedFiles::new(mem.clone(), ObjPath::from("r/lake")).with_cache(cache);
        cf.set_visible([(p.clone(), Some(data.len() as u64))]);
        let _: Vec<_> = cf.list(Some(&ObjPath::from("r/lake/t"))).try_collect().await.unwrap();
        let (a, b, c) = (10..1000, 5000..9000, 20_000..20_001);
        cf.get_ranges(&p, &[a.clone(), b.clone()]).await.unwrap();
        for _ in 0..200 {
            let found = walk(dir.path());
            if found == 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        // one range is new, two come from the cache, in the order asked for
        let got = cf.get_ranges(&p, &[b.clone(), c.clone(), a.clone()]).await.unwrap();
        for (g, r) in got.iter().zip([&b, &c, &a]) {
            assert_eq!(&g[..], &data[r.start as usize..r.end as usize]);
        }
        mem.delete(&p).await.unwrap();
        assert!(cf.get_ranges(&p, &[a, b]).await.is_ok(), "cached");
        assert!(cf.get_ranges(&p, std::slice::from_ref(&(40_000..40_001))).await.is_err());
    }

    fn walk(d: &std::path::Path) -> usize {
        let e = std::fs::read_dir(d).into_iter().flatten().flatten();
        let tmp = |p: &std::path::Path| p.to_string_lossy().contains("tmp-");
        e.map(|e| if e.path().is_dir() { walk(&e.path()) } else { usize::from(!tmp(&e.path())) })
            .sum()
    }
}
