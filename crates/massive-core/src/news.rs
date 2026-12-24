//! News articles from the REST API (`/v2/reference/news`), which has no flat
//! files. Exposed as the dataset `news` (prefix [`PREFIX`]), so `sync`,
//! `backfill`, `verify` and the MCP tools treat it like any other table:
//! one partition per publication day (UTC), committed through the lake.
//!
//! A day is fetched with one query (`published_utc` in `[day, day+1)`,
//! oldest first) and its pages followed via `next_url`. Requests share one
//! rate limiter (`download.rest_rps`). Recent days are re-fetched on every
//! sync for [`REFRESH_DAYS`], since articles keep arriving after the fact.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use chrono::{DateTime, NaiveDate, Utc};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::basic::{Compression, ZstdLevel};
use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
use serde::Deserialize;

use crate::catalog::Dataset;
use crate::config::Config;
use crate::lake::{Lake, ManifestEntry, TableMeta};

/// Dataset prefix of the news table (not an S3 prefix: served by REST).
pub const PREFIX: &str = "rest/v2/reference/news";
/// Days before today that are re-fetched even if already synced.
pub const REFRESH_DAYS: i64 = 3;
/// Articles per page (the API's maximum).
const PAGE_LIMIT: usize = 1000;

/// Whether a dataset is served by the REST API rather than flat files.
pub fn is_rest(prefix: &str) -> bool {
    prefix.starts_with("rest/")
        || crate::rest_tables::find(prefix).is_some_and(|t| !t.is_snapshot())
}

/// Whether a synced day may still change (re-fetched on every sync).
pub fn is_recent(date: NaiveDate, today: NaiveDate) -> bool {
    (today - date).num_days() < REFRESH_DAYS
}

/// The news table's columns. `tickers` and `keywords` are lists: filter
/// with `array_has(tickers, 'AAPL')`.
pub fn schema() -> SchemaRef {
    use DataType::*;
    let s = |n: &str| Field::new(n, Utf8, true);
    let list = |n: &str| Field::new(n, List(Arc::new(Field::new("item", Utf8, true))), true);
    let insight = Fields::from(vec![s("ticker"), s("sentiment"), s("sentiment_reasoning")]);
    Arc::new(Schema::new(vec![
        Field::new("id", Utf8, false),
        Field::new("published_utc", crate::convert::ts_type(), false),
        s("title"),
        s("author"),
        s("description"),
        s("article_url"),
        s("amp_url"),
        s("image_url"),
        s("publisher_name"),
        s("publisher_homepage_url"),
        list("tickers"),
        list("keywords"),
        Field::new("insights", List(Arc::new(Field::new("item", Struct(insight), true))), true),
    ]))
}

#[derive(Debug, Clone, Deserialize)]
pub struct Article {
    pub id: String,
    pub published_utc: DateTime<Utc>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub author: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub article_url: Option<String>,
    #[serde(default)]
    pub amp_url: Option<String>,
    #[serde(default)]
    pub image_url: Option<String>,
    #[serde(default)]
    pub publisher: Option<Publisher>,
    #[serde(default)]
    pub tickers: Vec<String>,
    #[serde(default)]
    pub keywords: Vec<String>,
    #[serde(default)]
    pub insights: Vec<Insight>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct Publisher {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub homepage_url: Option<String>,
}

#[derive(Debug, Clone, Deserialize, serde::Serialize)]
pub struct Insight {
    #[serde(default)]
    pub ticker: Option<String>,
    #[serde(default)]
    pub sentiment: Option<String>,
    #[serde(default)]
    pub sentiment_reasoning: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Page {
    #[serde(default)]
    results: Vec<Article>,
    #[serde(default)]
    next_url: Option<String>,
}

/// Rows in publication order, one per article id.
pub fn to_batch(mut articles: Vec<Article>) -> Result<RecordBatch> {
    articles.sort_by(|a, b| (a.published_utc, &a.id).cmp(&(b.published_utc, &b.id)));
    articles.dedup_by(|a, b| a.id == b.id);
    let rows: Vec<serde_json::Value> = articles
        .into_iter()
        .map(|a| {
            let p = a.publisher.unwrap_or_default();
            serde_json::json!({
                "id": a.id,
                "published_utc": a.published_utc.to_rfc3339(),
                "title": a.title,
                "author": a.author,
                "description": a.description,
                "article_url": a.article_url,
                "amp_url": a.amp_url,
                "image_url": a.image_url,
                "publisher_name": p.name,
                "publisher_homepage_url": p.homepage_url,
                "tickers": a.tickers,
                "keywords": a.keywords,
                "insights": a.insights,
            })
        })
        .collect();
    let schema = schema();
    let mut decoder = datafusion::arrow::json::ReaderBuilder::new(schema.clone())
        .with_batch_size(rows.len().max(1))
        .build_decoder()?;
    decoder.serialize(&rows)?;
    Ok(decoder.flush()?.unwrap_or_else(|| RecordBatch::new_empty(schema)))
}

/// Write one batch as a zstd Parquet file (fsynced). Returns its size.
pub fn write_parquet_file(batch: &RecordBatch, path: &std::path::Path) -> Result<u64> {
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let file =
        std::fs::File::create(path).with_context(|| format!("creating {}", path.display()))?;
    let mut w = ArrowWriter::try_new(file, batch.schema(), Some(props))?;
    w.write(batch)?;
    w.close()?;
    std::fs::OpenOptions::new().write(true).open(path)?.sync_all()?;
    Ok(std::fs::metadata(path)?.len())
}

/// Write one day's articles as a partition and record it (blocking). An
/// empty day is recorded too, so it isn't fetched again.
pub fn commit_day(
    lake: &Lake,
    ds: &Dataset,
    date: NaiveDate,
    articles: Vec<Article>,
    response_bytes: u64,
    staging: &std::path::Path,
) -> Result<ManifestEntry> {
    lake.update_table_meta(&ds.table, |cur| match cur {
        Some(m) if m.prefix != ds.prefix => {
            bail!("table `{}` holds `{}`, not news; refusing to mix datasets", ds.table, m.prefix)
        }
        Some(_) => Ok(None),
        None => Ok(Some(TableMeta {
            prefix: ds.prefix.clone(),
            sorted_by: vec!["published_utc".into()],
            columns: Default::default(),
            sort_known: true,
        })),
    })?;
    std::fs::create_dir_all(staging)?;
    let batch = to_batch(articles)?;
    let rows = batch.num_rows() as u64;
    let parquet_bytes =
        if rows > 0 { write_parquet_file(&batch, &staging.join("part-00000.parquet"))? } else { 0 };
    let entry = ManifestEntry {
        key: format!("{PREFIX}/{date}"),
        etag: None,
        remote_size: response_bytes,
        rows,
        parquet_bytes,
        converted_at: Utc::now(),
        files: vec![],
    };
    lake.commit_day(staging, &ds.table, date, entry)
}

/// Client for the REST API: bearer auth, shared rate limit, retries.
#[derive(Clone)]
pub struct Rest {
    client: reqwest::Client,
    base: String,
    key: Option<String>,
    limiter: Arc<Limiter>,
    retries: u32,
}

struct Limiter {
    interval: Duration,
    next: tokio::sync::Mutex<tokio::time::Instant>,
}

impl Limiter {
    async fn wait(&self) {
        let at = {
            let mut next = self.next.lock().await;
            let at = (*next).max(tokio::time::Instant::now());
            *next = at + self.interval;
            at
        };
        tokio::time::sleep_until(at).await;
    }
}

impl Rest {
    pub fn new(cfg: &Config) -> Result<Self> {
        let rps = cfg.download.rest_rps.max(0.01);
        Ok(Self {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(60))
                .connect_timeout(Duration::from_secs(30))
                .build()?,
            base: cfg.rest_base_url.trim_end_matches('/').to_string(),
            key: cfg.api_key.clone(),
            limiter: Arc::new(Limiter {
                interval: Duration::from_secs_f64(1.0 / rps),
                next: tokio::sync::Mutex::new(tokio::time::Instant::now()),
            }),
            retries: cfg.download.retries.max(1),
        })
    }

    /// Absolute URL of an API path.
    pub(crate) fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    /// GET a page of `what` (rate limited; 429 / 5xx / network errors retried
    /// with backoff). Returns the page and its size in bytes.
    pub(crate) async fn get<T: serde::de::DeserializeOwned>(
        &self,
        url: &str,
        what: &str,
    ) -> Result<(T, u64)> {
        let key = self.key.as_deref().ok_or_else(|| {
            anyhow!("{what} needs the REST API key: set api_key (or MASSIVE_API_KEY)")
        })?;
        let mut attempt = 0;
        loop {
            self.limiter.wait().await;
            let wait = match self.client.get(url).bearer_auth(key).send().await {
                Ok(r) if r.status().is_success() => {
                    let body =
                        r.bytes().await.with_context(|| format!("reading {what} response"))?;
                    let page: T = serde_json::from_slice(&body)
                        .with_context(|| format!("parsing {what} response"))?;
                    return Ok((page, body.len() as u64));
                }
                Ok(r) if r.status().as_u16() == 403 => {
                    bail!("your Massive plan doesn't include `{what}` (HTTP 403)")
                }
                Ok(r) if r.status().as_u16() == 401 => {
                    bail!("{what}: the API refused your key (HTTP 401); check api_key")
                }
                Ok(r) if r.status().as_u16() == 429 || r.status().is_server_error() => {
                    let after = r
                        .headers()
                        .get("retry-after")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.parse::<u64>().ok());
                    let e = anyhow!("{what}: HTTP {}", r.status());
                    (after.map(Duration::from_secs), e)
                }
                Ok(r) => bail!("{what}: HTTP {} for {}", r.status(), redact(url)),
                Err(e) => (None, anyhow!(e).context(format!("{what} request"))),
            };
            attempt += 1;
            if attempt >= self.retries {
                return Err(wait.1.context(format!("giving up after {attempt} tries")));
            }
            let backoff = wait.0.unwrap_or(Duration::from_secs(2u64.pow(attempt.min(6))));
            tokio::time::sleep(backoff).await;
        }
    }

    /// Every article published on `date` (UTC). `on_bytes` gets each page's size.
    pub async fn day(
        &self,
        date: NaiveDate,
        on_bytes: &(dyn Fn(u64) + Sync),
    ) -> Result<(Vec<Article>, u64)> {
        let next_day = date.succ_opt().context("date out of range")?;
        let mut url = self.url(&format!(
            "/v2/reference/news?published_utc.gte={date}T00:00:00Z&published_utc.lt={next_day}T00:00:00Z\
             &order=asc&sort=published_utc&limit={PAGE_LIMIT}"
        ));
        let (mut out, mut bytes) = (vec![], 0);
        loop {
            let (page, n): (Page, u64) = self.get(&url, "news").await?;
            on_bytes(n);
            bytes += n;
            out.extend(page.results);
            match page.next_url {
                Some(next) if !next.is_empty() => url = next,
                _ => return Ok((out, bytes)),
            }
        }
    }
}

/// A URL without any query-string key, for messages.
fn redact(url: &str) -> String {
    url.split("apiKey=").next().unwrap_or(url).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn article(id: &str, ts: &str, tickers: &[&str]) -> Article {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "published_utc": ts,
            "title": format!("title {id}"),
            "publisher": {"name": "Pub", "homepage_url": "https://p"},
            "tickers": tickers,
            "keywords": ["k"],
            "insights": [{"ticker": tickers.first(), "sentiment": "positive", "sentiment_reasoning": "r"}],
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn a_day_of_news_is_queryable() {
        let dir = tempfile::tempdir().unwrap();
        let lake = Lake::new(dir.path());
        let ds = crate::catalog::resolve("news").unwrap();
        let d = NaiveDate::from_ymd_opt(2024, 5, 1).unwrap();
        let articles = vec![
            article("b", "2024-05-01T15:00:00Z", &["AAPL", "MSFT"]),
            article("a", "2024-05-01T09:30:00Z", &["AAPL"]),
            article("a", "2024-05-01T09:30:00Z", &["AAPL"]), // duplicate across pages
            article("c", "2024-05-01T20:00:00Z", &["TSLA"]),
        ];
        let e = commit_day(&lake, &ds, d, articles, 123, &dir.path().join("stage")).unwrap();
        assert_eq!(e.rows, 3);
        // an empty day is recorded, with no files
        let d2 = d.succ_opt().unwrap();
        let empty = commit_day(&lake, &ds, d2, vec![], 10, &dir.path().join("stage2")).unwrap();
        assert_eq!(empty.rows, 0);
        assert!(lake.load_manifest().unwrap().get("news", d2).is_some());

        let engine = crate::Engine::open(lake, 0, Duration::from_secs(30)).await.unwrap();
        let r = engine
            .query(
                "SELECT id, publisher_name, date FROM news \
                 WHERE array_has(tickers, 'AAPL') ORDER BY published_utc",
                10,
            )
            .await
            .unwrap();
        let out =
            datafusion::arrow::util::pretty::pretty_format_batches(&r.batches).unwrap().to_string();
        assert_eq!(r.rows, 2, "{out}");
        assert!(out.find("| a ").unwrap() < out.find("| b ").unwrap(), "{out}");
        // per-ticker sentiment: unnest the insights list
        let r = engine
            .query(
                "SELECT count(*) AS n FROM (SELECT unnest(insights) AS x FROM news) \
                 WHERE x['sentiment'] = 'positive'",
                5,
            )
            .await
            .unwrap();
        let n = r.batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(n, 3);
    }

    #[test]
    fn recent_days_are_refreshed() {
        let today = NaiveDate::from_ymd_opt(2026, 12, 2).unwrap();
        assert!(is_recent(today, today));
        assert!(is_recent(today - chrono::Days::new(2), today));
        assert!(!is_recent(today - chrono::Days::new(3), today));
    }
}
