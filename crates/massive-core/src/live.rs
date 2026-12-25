//! Live ingestion: WebSocket feeds written into the lake's tables.
//!
//! Each feed holds one connection to its market's cluster (real-time or
//! 15-minute delayed, per `live.delayed`), authenticates, subscribes to all
//! symbols and turns events into rows shaped like the flat files of the
//! same table (`stocks_minute`, `crypto_minute`, `forex_minute`,
//! `us_indices_values`). Rows are buffered and written every
//! `live.flush_secs` (or at `live.max_buffer_rows`) as extra part files of
//! the day ([`Lake::append_day`]), partitioned like the flat files: US
//! markets by US/Eastern trading day, crypto and forex by UTC day.
//!
//! Live data only fills days that have no flat file yet. When the next
//! day's flat file is synced (backfill), it replaces the live parts: the
//! complete, corrected record wins.
//!
//! One consumer per machine ([`LOCK_FILE`]); status in [`STATUS_FILE`] so the
//! CLI, the MCP server and systemd see the same thing. Disconnects reconnect
//! with backoff; rows missed while disconnected come with the flat file.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Datelike, NaiveDate, TimeZone, Utc, Weekday};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::{lexsort_to_indices, take_record_batch, SortColumn};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;

use crate::catalog::{self, Dataset};
use crate::config::Config;
use crate::lake::{Lake, TableMeta};

/// Manifest key prefix of days written live (replaced by flat files).
pub const KEY_PREFIX: &str = "live/";
/// One live consumer per data dir.
pub const LOCK_FILE: &str = "state/live.lock";
/// Last status, rewritten every few seconds by the running consumer.
pub const STATUS_FILE: &str = "state/live-status.json";

/// How a feed's day partitions are cut.
#[derive(Debug, Clone, Copy, PartialEq)]
enum DayZone {
    /// US/Eastern trading day (stocks, indices), like the flat files.
    Eastern,
    Utc,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Shape {
    /// ticker, volume, open, close, high, low, window_start, transactions
    Bars,
    /// ticker, value, timestamp
    Values,
}

/// A supported feed.
#[derive(Debug, Clone, Copy)]
pub struct FeedSpec {
    /// Name used in config and tools.
    pub name: &'static str,
    /// Cluster path: `stocks`, `crypto`, `forex`, `indices`.
    pub market: &'static str,
    /// Subscription, e.g. `AM.*`.
    pub params: &'static str,
    /// Event type carrying the rows.
    pub event: &'static str,
    /// Flat-files dataset (table) the rows belong to.
    pub dataset: &'static str,
    zone: DayZone,
    shape: Shape,
    pub description: &'static str,
}

pub const FEEDS: &[FeedSpec] = &[
    FeedSpec {
        name: "stocks_minute",
        market: "stocks",
        params: "AM.*",
        event: "AM",
        dataset: "stocks_minute",
        zone: DayZone::Eastern,
        shape: Shape::Bars,
        description: "minute bars of every US stock (table stocks_minute)",
    },
    FeedSpec {
        name: "crypto_minute",
        market: "crypto",
        params: "XA.*",
        event: "XA",
        dataset: "crypto_minute",
        zone: DayZone::Utc,
        shape: Shape::Bars,
        description: "minute bars of every crypto pair (table crypto_minute)",
    },
    FeedSpec {
        name: "forex_minute",
        market: "forex",
        params: "CA.*",
        event: "CA",
        dataset: "forex_minute",
        zone: DayZone::Utc,
        shape: Shape::Bars,
        description: "minute bars of every currency pair (table forex_minute)",
    },
    FeedSpec {
        name: "indices_values",
        market: "indices",
        // `V.I:*` is accepted but delivers nothing; `V.*` is every index
        params: "V.*",
        event: "V",
        dataset: "us_indices/values_v1",
        zone: DayZone::Eastern,
        shape: Shape::Values,
        description: "index values, about once a second per index (table us_indices_values)",
    },
];

pub fn feed(name: &str) -> Result<FeedSpec> {
    FEEDS.iter().copied().find(|f| f.name == name).with_context(|| {
        format!(
            "unknown live feed `{name}`; feeds: {}",
            FEEDS.iter().map(|f| f.name).collect::<Vec<_>>().join(", ")
        )
    })
}

/// US/Eastern calendar date of a UTC instant (US DST rules since 2007).
pub fn eastern_date(t: DateTime<Utc>) -> NaiveDate {
    let y = t.year();
    let nth_sunday = |month: u32, n: u32| {
        let first = NaiveDate::from_ymd_opt(y, month, 1).unwrap();
        let offset = (7 - first.weekday().num_days_from_sunday()) % 7;
        first + chrono::Days::new((offset + 7 * (n - 1)) as u64)
    };
    // DST: 2:00 local on the 2nd Sunday of March (07:00 UTC) to 2:00 local
    // on the 1st Sunday of November (06:00 UTC).
    let start = Utc.from_utc_datetime(&nth_sunday(3, 2).and_hms_opt(7, 0, 0).unwrap());
    let end = Utc.from_utc_datetime(&nth_sunday(11, 1).and_hms_opt(6, 0, 0).unwrap());
    let hours = if t >= start && t < end { 4 } else { 5 };
    debug_assert_eq!(nth_sunday(3, 2).weekday(), Weekday::Sun);
    (t - chrono::Duration::hours(hours)).date_naive()
}

/// One buffered event, compactly: a 15-minute buffer of index values is
/// millions of rows.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub ticker: Box<str>,
    /// Epoch nanoseconds (bar start, or the value's time).
    pub ts: i64,
    /// Bars: volume, open, close, high, low. Values: value, then unused.
    pub vals: [f64; 5],
}

/// One event as a row of the feed's table.
fn to_row(f: &FeedSpec, m: &Value) -> Option<Row> {
    let num = |k: &str| m.get(k).and_then(Value::as_f64).unwrap_or(f64::NAN);
    match f.shape {
        Shape::Bars => {
            // `X:BTC-USD`, `C:EUR-USD`: as in the flat files
            let ticker = match f.market {
                "crypto" => format!("X:{}", m.get("pair")?.as_str()?.replace('/', "-")),
                "forex" => format!("C:{}", m.get("pair")?.as_str()?.replace('/', "-")),
                _ => m.get("sym")?.as_str()?.to_string(),
            };
            Some(Row {
                ticker: ticker.into(),
                ts: m.get("s")?.as_i64()?.checked_mul(1_000_000)?,
                vals: [num("v"), num("o"), num("c"), num("h"), num("l")],
            })
        }
        Shape::Values => Some(Row {
            ticker: m.get("T")?.as_str()?.into(),
            ts: m.get("t")?.as_i64()?.checked_mul(1_000_000)?,
            vals: [num("val"), f64::NAN, f64::NAN, f64::NAN, f64::NAN],
        }),
    }
}

fn canonical(shape: Shape) -> Vec<(&'static str, DataType)> {
    use DataType::*;
    match shape {
        Shape::Bars => vec![
            ("ticker", Utf8),
            ("volume", Float64),
            ("open", Float64),
            ("close", Float64),
            ("high", Float64),
            ("low", Float64),
            ("window_start", crate::convert::ts_type()),
            ("transactions", Int64),
        ],
        Shape::Values => {
            vec![("ticker", Utf8), ("value", Float64), ("timestamp", crate::convert::ts_type())]
        }
    }
}

/// The Parquet schema live parts of a table must have: the types its
/// flat files have (explicit schema, else the types fixed in `_table.json`),
/// so both kinds of files read as one table.
fn target_schema(ds: &Dataset, meta: Option<&TableMeta>, shape: Shape) -> SchemaRef {
    let fields = canonical(shape)
        .into_iter()
        .map(|(name, default)| {
            let t = if Dataset::is_ts_column(name) {
                crate::convert::ts_type()
            } else if let Some(f) =
                ds.csv_schema.as_ref().and_then(|s| s.field_with_name(name).ok())
            {
                f.data_type().clone()
            } else if let Some(tag) = meta.and_then(|m| m.columns.get(name)) {
                crate::convert::tag_type(tag)
            } else {
                default
            };
            Field::new(name, t, true)
        })
        .collect::<Vec<_>>();
    Arc::new(Schema::new(fields))
}

/// Rows as a batch of `schema` (numbers cast to the table's types, e.g.
/// Utf8 where a table's flat files have text columns), sorted by
/// (ticker, time) like the flat files: the engine relies on it.
fn to_batch(schema: &SchemaRef, shape: Shape, rows: &[Row]) -> Result<RecordBatch> {
    use datafusion::arrow::array::{
        new_null_array, ArrayRef, Float64Array, StringArray, TimestampNanosecondArray,
    };
    use datafusion::arrow::compute::cast;
    let slot = |name: &str| -> Option<usize> {
        match (shape, name) {
            (Shape::Bars, "volume") => Some(0),
            (Shape::Bars, "open") => Some(1),
            (Shape::Bars, "close") => Some(2),
            (Shape::Bars, "high") => Some(3),
            (Shape::Bars, "low") => Some(4),
            (Shape::Values, "value") => Some(0),
            _ => None,
        }
    };
    let mut cols: Vec<ArrayRef> = vec![];
    for f in schema.fields() {
        let col: ArrayRef = if f.name() == "ticker" {
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| &*r.ticker)))
        } else if Dataset::is_ts_column(f.name()) {
            Arc::new(
                TimestampNanosecondArray::from_iter_values(rows.iter().map(|r| r.ts))
                    .with_timezone("UTC"),
            )
        } else if let Some(i) = slot(f.name()) {
            let v: Float64Array =
                rows.iter().map(|r| Some(r.vals[i]).filter(|x| !x.is_nan())).collect();
            Arc::new(v)
        } else {
            new_null_array(f.data_type(), rows.len())
        };
        cols.push(if col.data_type() == f.data_type() { col } else { cast(&col, f.data_type())? });
    }
    let batch = RecordBatch::try_new(schema.clone(), cols)?;
    let ts_col = canonical(shape).into_iter().find(|(n, _)| Dataset::is_ts_column(n)).unwrap().0;
    let sort = ["ticker", ts_col]
        .iter()
        .map(|c| SortColumn { values: batch.column_by_name(c).unwrap().clone(), options: None })
        .collect::<Vec<_>>();
    let idx = lexsort_to_indices(&sort, None)?;
    Ok(take_record_batch(&batch, &idx)?)
}

/// Feed health, as reported in [`LiveStatus`].
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FeedStatus {
    pub feed: String,
    pub url: String,
    pub table: String,
    pub connected: bool,
    pub messages: u64,
    pub rows_buffered: u64,
    pub rows_written: u64,
    /// Rows dropped because their day already has the flat file.
    pub rows_skipped: u64,
    pub reconnects: u64,
    pub last_event: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
}

/// Snapshot of a running consumer (also written to [`STATUS_FILE`]).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LiveStatus {
    pub pid: u32,
    pub started: Option<DateTime<Utc>>,
    pub updated: Option<DateTime<Utc>>,
    pub flush_secs: u64,
    pub last_flush: Option<DateTime<Utc>>,
    pub next_flush: Option<DateTime<Utc>>,
    pub files_written: u64,
    pub last_flush_error: Option<String>,
    /// Where rows go: bucket URL or local lake dir.
    pub lake: String,
    pub feeds: Vec<FeedStatus>,
}

impl LiveStatus {
    /// The status file of a data dir; `None` if no consumer ever ran.
    pub fn read(lake: &Lake) -> Option<Self> {
        let s = std::fs::read_to_string(lake.root().join(STATUS_FILE)).ok()?;
        serde_json::from_str(&s).ok()
    }

    /// Whether the consumer that wrote this is still running (it holds the lock).
    pub fn is_running(lake: &Lake) -> bool {
        matches!(crate::lake::FileLock::try_acquire(&lake.root().join(LOCK_FILE)), Ok(None))
    }
}

#[derive(Default)]
struct FeedCounters {
    connected: std::sync::atomic::AtomicBool,
    messages: AtomicU64,
    rows_written: AtomicU64,
    rows_skipped: AtomicU64,
    reconnects: AtomicU64,
    /// Reconnects in a row that brought no data.
    quiet: std::sync::atomic::AtomicU32,
    last_event: Mutex<Option<DateTime<Utc>>>,
    last_error: Mutex<Option<String>>,
}

/// Rows of one feed and day.
type Batch = ((usize, NaiveDate), Vec<Row>);

/// Rows waiting to be written, per (feed index, day).
type Buffer = Mutex<HashMap<(usize, NaiveDate), Vec<Row>>>;

/// Without data for this long, a connection that still answers pings is
/// replaced. Doubles each time it doesn't help, as closed markets are quiet too.
const QUIET: Duration = Duration::from_secs(15 * 60);

fn quiet_limit(base: Duration, fruitless: u32) -> Duration {
    base * 2u32.pow(fruitless.min(4))
}

/// A running consumer: feeds, buffer, flusher.
pub struct Live {
    lake: Lake,
    feeds: Vec<FeedSpec>,
    urls: Vec<String>,
    key: String,
    flush_every: Duration,
    max_rows: usize,
    quiet_after: Duration,
    buffer: Buffer,
    buffered: AtomicU64,
    counters: Vec<FeedCounters>,
    status: Mutex<LiveStatus>,
}

impl Live {
    /// Prepare a consumer for `feeds` (empty: `live.feeds` from the config).
    pub fn new(cfg: &Config, lake: Lake, feeds: &[String]) -> Result<Arc<Self>> {
        let key = cfg.api_key.clone().context("live feeds need the API key: set api_key")?;
        let names = if feeds.is_empty() { cfg.live.feeds.clone() } else { feeds.to_vec() };
        anyhow::ensure!(!names.is_empty(), "no live feeds selected");
        let feeds: Vec<FeedSpec> = names.iter().map(|n| feed(n)).collect::<Result<_>>()?;
        let urls = feeds
            .iter()
            .map(|f| {
                let base = if cfg.live.delayed.iter().any(|m| m == f.market) {
                    &cfg.live.delayed_url
                } else {
                    &cfg.live.realtime_url
                };
                format!("{}/{}", base.trim_end_matches('/'), f.market)
            })
            .collect::<Vec<_>>();
        let status = LiveStatus {
            pid: std::process::id(),
            started: Some(Utc::now()),
            flush_secs: cfg.live.flush_secs,
            lake: lake.location(),
            ..Default::default()
        };
        Ok(Arc::new(Self {
            lake,
            counters: feeds.iter().map(|_| FeedCounters::default()).collect(),
            feeds,
            urls,
            key,
            flush_every: Duration::from_secs(cfg.live.flush_secs.max(10)),
            max_rows: cfg.live.max_buffer_rows.max(1000),
            quiet_after: QUIET,
            buffer: Default::default(),
            buffered: AtomicU64::new(0),
            status: Mutex::new(status),
        }))
    }

    /// Run until `stop` turns true, then write what is buffered and return.
    /// Fails at once if another consumer runs on this data dir.
    pub async fn run(self: Arc<Self>, mut stop: watch::Receiver<bool>) -> Result<()> {
        let lock_path = self.lake.root().join(LOCK_FILE);
        let Some(_lock) = crate::lake::FileLock::try_acquire(&lock_path)? else {
            bail!(
                "a live consumer is already running for {} (systemd service massive-live, \
                 or another `massive live run`); see `massive live status`",
                self.lake.root().display()
            );
        };
        let mut tasks = vec![];
        for i in 0..self.feeds.len() {
            let (this, stop) = (self.clone(), stop.clone());
            tasks.push(tokio::spawn(async move { this.feed_loop(i, stop).await }));
        }
        let mut next_flush = tokio::time::Instant::now() + self.flush_every;
        self.set_next_flush(next_flush);
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        loop {
            tokio::select! {
                _ = stop.changed() => if *stop.borrow() { break },
                _ = tick.tick() => {
                    let full = self.buffered.load(Ordering::Relaxed) as usize >= self.max_rows;
                    if full || tokio::time::Instant::now() >= next_flush {
                        self.clone().flush().await;
                        next_flush = tokio::time::Instant::now() + self.flush_every;
                        self.set_next_flush(next_flush);
                    }
                    self.write_status();
                }
            }
        }
        for t in tasks {
            let _ = t.await;
        }
        // the last chance to save what is buffered
        for wait in [0, 2, 10] {
            tokio::time::sleep(Duration::from_secs(wait)).await;
            self.clone().flush().await;
            if self.buffer.lock().unwrap().is_empty() {
                break;
            }
        }
        self.write_status();
        Ok(())
    }

    fn set_next_flush(&self, at: tokio::time::Instant) {
        let left = at.saturating_duration_since(tokio::time::Instant::now());
        self.status.lock().unwrap().next_flush =
            Some(Utc::now() + chrono::Duration::from_std(left).unwrap_or_default());
    }

    /// Current status.
    pub fn status(&self) -> LiveStatus {
        let mut s = self.status.lock().unwrap().clone();
        s.updated = Some(Utc::now());
        let buffered: HashMap<usize, u64> = {
            let b = self.buffer.lock().unwrap();
            let mut m = HashMap::new();
            for ((i, _), rows) in b.iter() {
                *m.entry(*i).or_default() += rows.len() as u64;
            }
            m
        };
        s.feeds = self
            .feeds
            .iter()
            .enumerate()
            .map(|(i, f)| {
                let c = &self.counters[i];
                FeedStatus {
                    feed: f.name.into(),
                    url: self.urls[i].clone(),
                    table: catalog::resolve(f.dataset).map(|d| d.table).unwrap_or_default(),
                    connected: c.connected.load(Ordering::Relaxed),
                    messages: c.messages.load(Ordering::Relaxed),
                    rows_buffered: buffered.get(&i).copied().unwrap_or(0),
                    rows_written: c.rows_written.load(Ordering::Relaxed),
                    rows_skipped: c.rows_skipped.load(Ordering::Relaxed),
                    reconnects: c.reconnects.load(Ordering::Relaxed),
                    last_event: *c.last_event.lock().unwrap(),
                    last_error: c.last_error.lock().unwrap().clone(),
                }
            })
            .collect();
        s
    }

    fn write_status(&self) {
        let s = self.status();
        if let Ok(body) = serde_json::to_vec_pretty(&s) {
            let _ = crate::lake::write_atomic(&self.lake.root().join(STATUS_FILE), &body);
        }
    }

    /// One feed: connect, authenticate, subscribe, read; reconnect on failure.
    async fn feed_loop(self: Arc<Self>, i: usize, mut stop: watch::Receiver<bool>) {
        let mut backoff = Duration::from_secs(1);
        loop {
            if *stop.borrow() {
                return;
            }
            let started = tokio::time::Instant::now();
            let r = tokio::select! {
                r = self.session(i) => r,
                _ = stop.changed() => return,
            };
            let c = &self.counters[i];
            c.connected.store(false, Ordering::Relaxed);
            if let Err(e) = r {
                tracing::warn!("live {}: {e:#}", self.feeds[i].name);
                *c.last_error.lock().unwrap() = Some(format!("{e:#}"));
            }
            if started.elapsed() > Duration::from_secs(60) {
                backoff = Duration::from_secs(1); // was healthy for a while
            }
            c.reconnects.fetch_add(1, Ordering::Relaxed);
            tokio::select! {
                _ = tokio::time::sleep(backoff) => {}
                _ = stop.changed() => return,
            }
            backoff = (backoff * 2).min(Duration::from_secs(120));
        }
    }

    async fn session(&self, i: usize) -> Result<()> {
        let (f, url, c) = (&self.feeds[i], &self.urls[i], &self.counters[i]);
        let (mut ws, _) = tokio::time::timeout(
            Duration::from_secs(20),
            tokio_tungstenite::connect_async(url.as_str()),
        )
        .await
        .context("connect timed out")?
        .with_context(|| format!("connecting to {url}"))?;
        ws.send(Message::text(json!({"action": "auth", "params": self.key}).to_string())).await?;
        let mut subscribed = false;
        // A silent connection is a dead one: markets send something (at least
        // status) well within this, crypto and forex continuously.
        let idle = Duration::from_secs(if f.market == "stocks" { 600 } else { 180 });
        let mut last_data = tokio::time::Instant::now();
        let quiet = quiet_limit(self.quiet_after, c.quiet.load(Ordering::Relaxed));
        loop {
            if last_data.elapsed() >= quiet {
                c.quiet.fetch_add(1, Ordering::Relaxed);
                bail!("connected, but no data for {} min", quiet.as_secs() / 60);
            }
            let wait = idle.min(quiet.saturating_sub(last_data.elapsed()));
            let msg = match tokio::time::timeout(wait, ws.next()).await {
                Err(_) if wait < idle => continue,
                Err(_) => bail!("no data for {}s", idle.as_secs()),
                Ok(None) => bail!("connection closed"),
                Ok(Some(m)) => m?,
            };
            let text = match msg {
                Message::Text(t) => t,
                Message::Close(frame) => bail!("closed by server: {frame:?}"),
                _ => continue,
            };
            let Ok(Value::Array(events)) = serde_json::from_str::<Value>(&text) else { continue };
            let mut rows: Vec<(NaiveDate, Row)> = vec![];
            for m in &events {
                let ev = m.get("ev").and_then(Value::as_str).unwrap_or_default();
                if ev == "status" {
                    let status = m.get("status").and_then(Value::as_str).unwrap_or_default();
                    let text = m.get("message").and_then(Value::as_str).unwrap_or_default();
                    match status {
                        "auth_success" => {
                            ws.send(Message::text(
                                json!({"action": "subscribe", "params": f.params}).to_string(),
                            ))
                            .await?;
                        }
                        "auth_failed" => bail!("authentication failed: {text}"),
                        "success" if text.starts_with("subscribed") => {
                            subscribed = true;
                            c.connected.store(true, Ordering::Relaxed);
                            *c.last_error.lock().unwrap() = None;
                        }
                        "error" => {
                            // e.g. no real-time access: the plan needs the delayed cluster
                            *c.last_error.lock().unwrap() = Some(text.to_string());
                            if !subscribed {
                                bail!(
                                    "{text} (set live.delayed to read {} from the delayed cluster)",
                                    f.market
                                );
                            }
                        }
                        _ => {}
                    }
                    continue;
                }
                if ev != f.event {
                    continue;
                }
                if let Some(row) = to_row(f, m) {
                    let t = DateTime::<Utc>::from_timestamp_nanos(row.ts);
                    let day = match f.zone {
                        DayZone::Eastern => eastern_date(t),
                        DayZone::Utc => t.date_naive(),
                    };
                    rows.push((day, row));
                }
            }
            c.messages.fetch_add(events.len() as u64, Ordering::Relaxed);
            if !rows.is_empty() {
                last_data = tokio::time::Instant::now();
                c.quiet.store(0, Ordering::Relaxed);
                *c.last_event.lock().unwrap() = Some(Utc::now());
                self.buffered.fetch_add(rows.len() as u64, Ordering::Relaxed);
                let mut b = self.buffer.lock().unwrap();
                for (day, row) in rows {
                    b.entry((i, day)).or_default().push(row);
                }
            }
        }
    }

    /// Write everything buffered: one part file per (feed, day). What can't be
    /// written goes back to the buffer for the next time.
    async fn flush(self: Arc<Self>) {
        let batches: Vec<Batch> = {
            let mut b = self.buffer.lock().unwrap();
            self.buffered.store(0, Ordering::Relaxed);
            std::mem::take(&mut *b).into_iter().collect()
        };
        if batches.is_empty() {
            self.status.lock().unwrap().last_flush = Some(Utc::now());
            return;
        }
        let this = self.clone();
        let r = tokio::task::spawn_blocking(move || this.write(batches)).await;
        let r = r.map(|(files, failed, err)| {
            self.keep(failed);
            (files, err)
        });
        let mut s = self.status.lock().unwrap();
        s.last_flush = Some(Utc::now());
        match r {
            Ok((files, err)) => {
                s.files_written += files;
                s.last_flush_error = err.map(|e| format!("{e:#}"));
            }
            Err(e) => s.last_flush_error = Some(format!("flush panicked: {e}")),
        }
    }

    /// Put rows that could not be written back, before newer ones. During a
    /// long outage the buffer stops at four times its usual limit.
    fn keep(&self, failed: Vec<Batch>) {
        for ((i, day), mut rows) in failed {
            let n = rows.len();
            if self.buffered.load(Ordering::Relaxed) as usize + n > 4 * self.max_rows {
                tracing::error!("live {} {day}: {n} rows lost: buffer full", self.feeds[i].name);
                self.counters[i].rows_skipped.fetch_add(n as u64, Ordering::Relaxed);
                continue;
            }
            self.buffered.fetch_add(n as u64, Ordering::Relaxed);
            let mut b = self.buffer.lock().unwrap();
            let newer = b.entry((i, day)).or_default();
            rows.append(newer);
            *newer = rows;
        }
    }

    /// Files written, batches that could not be, and the first error.
    fn write(&self, batches: Vec<Batch>) -> (u64, Vec<Batch>, Option<anyhow::Error>) {
        let mut by_feed: BTreeMap<usize, Vec<(NaiveDate, Vec<Row>)>> = BTreeMap::new();
        for ((i, day), rows) in batches {
            by_feed.entry(i).or_default().push((day, rows));
        }
        let mut files = 0;
        let mut first_err = None;
        let mut failed = vec![];
        for (i, days) in by_feed {
            let f = &self.feeds[i];
            let table = catalog::resolve(f.dataset)
                .and_then(|ds| Ok((self.ensure_meta(&ds, f.shape)?, ds)));
            let (meta, ds) = match table {
                Ok(t) => t,
                Err(e) => {
                    tracing::warn!("live {}: {e:#}", f.name);
                    first_err.get_or_insert(e);
                    failed.extend(days.into_iter().map(|(day, rows)| ((i, day), rows)));
                    continue;
                }
            };
            let schema = target_schema(&ds, Some(&meta), f.shape);
            for (day, rows) in days {
                let n = rows.len() as u64;
                match self.write_day(&ds, &schema, f.shape, day, &rows) {
                    Ok(true) => {
                        files += 1;
                        self.counters[i].rows_written.fetch_add(n, Ordering::Relaxed);
                    }
                    Ok(false) => {
                        self.counters[i].rows_skipped.fetch_add(n, Ordering::Relaxed);
                    }
                    Err(e) => {
                        tracing::warn!("live {} {day}: {e:#}", f.name);
                        first_err.get_or_insert(e.context(format!("{} {day}", ds.table)));
                        failed.push(((i, day), rows));
                    }
                }
            }
        }
        (files, failed, first_err)
    }

    fn write_day(
        &self,
        ds: &Dataset,
        schema: &SchemaRef,
        shape: Shape,
        day: NaiveDate,
        rows: &[Row],
    ) -> Result<bool> {
        // one directory per write, removed after: tmp/live stays empty
        let staging = crate::lake::unique_tmp(
            &self.lake.tmp_dir().join("live").join(format!("{}-{day}", ds.table)),
        );
        std::fs::create_dir_all(&staging)?;
        let r = (|| {
            let batch = to_batch(schema, shape, rows)?;
            let n = batch.num_rows() as u64;
            crate::news::write_parquet_file(&batch, &staging.join("part-00000.parquet"))?;
            self.lake.append_day(&staging, &ds.table, day, n, KEY_PREFIX)
        })();
        let _ = std::fs::remove_dir_all(&staging);
        r
    }

    /// The table's metadata, created for a table that has no flat files yet.
    fn ensure_meta(&self, ds: &Dataset, shape: Shape) -> Result<TableMeta> {
        let schema = target_schema(ds, None, shape);
        let m = self.lake.update_table_meta(&ds.table, |cur| match cur {
            Some(m) if m.prefix != ds.prefix => bail!(
                "table `{}` holds `{}`, not `{}`; refusing to mix datasets",
                ds.table,
                m.prefix,
                ds.prefix
            ),
            Some(_) => Ok(None),
            None => Ok(Some(TableMeta {
                prefix: ds.prefix.clone(),
                sorted_by: match shape {
                    Shape::Bars => vec!["ticker".into(), "window_start".into()],
                    Shape::Values => vec![],
                },
                // CSV types the flat files must then use too (timestamps are
                // epoch integers in the CSV)
                columns: schema
                    .fields()
                    .iter()
                    .map(|f| {
                        let tag = if Dataset::is_ts_column(f.name()) {
                            "int64"
                        } else {
                            crate::convert::type_tag(f.data_type())
                        };
                        (f.name().clone(), tag.to_string())
                    })
                    .collect(),
                sort_known: true,
            })),
        })?;
        m.context("table meta vanished")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eastern_dates_follow_dst() {
        let at = |s: &str| s.parse::<DateTime<Utc>>().unwrap();
        // winter (EST, -5): 01:00 UTC is the previous evening
        assert_eq!(eastern_date(at("2026-01-15T04:59:00Z")).to_string(), "2026-01-14");
        assert_eq!(eastern_date(at("2026-01-15T05:00:00Z")).to_string(), "2026-01-15");
        // summer (EDT, -4)
        assert_eq!(eastern_date(at("2026-07-01T03:59:00Z")).to_string(), "2026-06-30");
        assert_eq!(eastern_date(at("2026-07-01T04:00:00Z")).to_string(), "2026-07-01");
        // a stocks day ends 20:00 ET = 01:00 UTC next day (as in the flat files)
        assert_eq!(eastern_date(at("2026-11-25T01:00:00Z")).to_string(), "2026-11-24");
        // DST switches: 2026-03-08 07:00 UTC and 2026-11-01 06:00 UTC
        assert_eq!(eastern_date(at("2026-03-08T04:30:00Z")).to_string(), "2026-03-07");
        assert_eq!(eastern_date(at("2026-11-01T04:30:00Z")).to_string(), "2026-11-01");
    }

    #[test]
    fn events_become_flat_file_rows() {
        let f = feed("crypto_minute").unwrap();
        let m = json!({"ev":"XA","pair":"BTC-USD","o":1.0,"c":2.0,"h":3.0,"l":0.5,"v":10.0,"s":1735689600000i64});
        let row = to_row(&f, &m).unwrap();
        assert_eq!(row.ts, 1_735_689_600_000_000_000);
        assert_eq!((&*row.ticker, row.vals[0], row.vals[2]), ("X:BTC-USD", 10.0, 2.0));
        let f = feed("forex_minute").unwrap();
        let row = to_row(&f, &json!({"ev":"CA","pair":"EUR/USD","o":1.1,"s":1})).unwrap();
        assert_eq!(&*row.ticker, "C:EUR-USD");
        assert!(row.vals[0].is_nan(), "missing volume is null, not 0");
        let f = feed("indices_values").unwrap();
        let row = to_row(&f, &json!({"ev":"V","T":"I:SPX","val":5000.5,"t":2})).unwrap();
        assert_eq!((&*row.ticker, row.vals[0], row.ts), ("I:SPX", 5000.5, 2_000_000));
        assert!(to_row(&f, &json!({"ev":"V"})).is_none());
    }

    #[tokio::test]
    async fn live_parts_append_and_yield_to_flat_files() {
        let dir = tempfile::tempdir().unwrap();
        let lake = Lake::new(dir.path());
        let cfg = Config { api_key: Some("k".into()), ..Default::default() };
        let live = Live::new(&cfg, lake.clone(), &["crypto_minute".into()]).unwrap();
        let day = NaiveDate::from_ymd_opt(2025, 1, 1).unwrap();
        let bar = |t: &str, s: i64, c: f64| {
            to_row(
                &live.feeds[0],
                &json!({"ev":"XA","pair":t,"o":c,"c":c,"h":c,"l":c,"v":1.0,"s":s}),
            )
            .unwrap()
        };
        let s0 = 1_735_689_600_000i64; // 2025-01-01T00:00Z
                                       // two flushes for the same day: two part files, one table
        let write = |rows| {
            let (_, failed, err) = live.write(vec![((0, day), rows)]);
            assert!(failed.is_empty() && err.is_none(), "{err:?}");
        };
        write(vec![bar("ETH-USD", s0, 3.0), bar("BTC-USD", s0, 1.0)]);
        write(vec![bar("BTC-USD", s0 + 60_000, 2.0)]);
        let e = lake.load_manifest().unwrap().get("crypto_minute", day).cloned().unwrap();
        assert!(e.key.starts_with(KEY_PREFIX));
        assert_eq!(e.rows, 3);
        let engine = crate::Engine::open(lake.clone(), 0, Duration::from_secs(30)).await.unwrap();
        let r = engine
            .query("SELECT ticker, close FROM crypto_minute ORDER BY ticker, window_start", 10)
            .await
            .unwrap();
        assert_eq!(r.rows, 3);
        // once the day has its flat file, live rows for it are dropped
        lake.update_manifest(|m| {
            let mut e = m.get("crypto_minute", day).unwrap().clone();
            e.key = "global_crypto/minute_aggs_v1/2025/01/2025-01-01.csv.gz".into();
            m.insert("crypto_minute", day, e);
        })
        .unwrap();
        write(vec![bar("BTC-USD", s0 + 120_000, 9.0)]);
        assert_eq!(live.counters[0].rows_skipped.load(Ordering::Relaxed), 1);
        assert_eq!(lake.load_manifest().unwrap().get("crypto_minute", day).unwrap().rows, 3);
    }

    /// A failed write (a full disk, a bucket that is down) loses nothing.
    #[tokio::test]
    async fn rows_that_cannot_be_written_are_kept() {
        let dir = tempfile::tempdir().unwrap();
        let lake = Lake::new(dir.path());
        let cfg = Config { api_key: Some("k".into()), ..Default::default() };
        let live = Live::new(&cfg, lake.clone(), &["crypto_minute".into()]).unwrap();
        let day = NaiveDate::from_ymd_opt(2025, 1, 1).unwrap();
        let add = |s: i64| {
            let e = json!({"ev":"XA","pair":"BTC-USD","o":1.0,"c":1.0,"h":1.0,"l":1.0,"v":1.0,
                           "s": 1_735_689_600_000i64 + s});
            let row = to_row(&live.feeds[0], &e).unwrap();
            live.buffer.lock().unwrap().entry((0, day)).or_default().push(row);
            live.buffered.fetch_add(1, Ordering::Relaxed);
        };
        // the table's folder can't be made while a file is in its place
        let in_the_way = lake.table_meta_path("crypto_minute").parent().unwrap().to_path_buf();
        std::fs::create_dir_all(in_the_way.parent().unwrap()).unwrap();
        std::fs::write(&in_the_way, "").unwrap();
        add(0);
        live.clone().flush().await;
        let s = live.status();
        assert!(s.last_flush_error.is_some());
        assert_eq!((s.feeds[0].rows_buffered, s.feeds[0].rows_written), (1, 0));
        add(60_000);
        std::fs::remove_file(&in_the_way).unwrap();
        live.clone().flush().await;
        let s = live.status();
        assert_eq!((s.last_flush_error, s.feeds[0].rows_buffered), (None, 0));
        assert_eq!(s.feeds[0].rows_written, 2);
        assert_eq!(lake.load_manifest().unwrap().get("crypto_minute", day).unwrap().rows, 2);
    }

    /// Pings alone don't make a connection healthy.
    #[tokio::test]
    async fn a_feed_that_only_pings_is_replaced() {
        let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", server.local_addr().unwrap());
        tokio::spawn(async move {
            let (s, _) = server.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(s).await.unwrap();
            while ws.send(Message::Ping(Default::default())).await.is_ok() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            api_key: Some("k".into()),
            live: crate::config::LiveConfig {
                realtime_url: url.clone(),
                delayed_url: url,
                ..Default::default()
            },
            ..Default::default()
        };
        let mut live = Live::new(&cfg, Lake::new(dir.path()), &["crypto_minute".into()]).unwrap();
        Arc::get_mut(&mut live).unwrap().quiet_after = Duration::from_millis(300);
        let r = tokio::time::timeout(Duration::from_secs(20), live.session(0)).await.unwrap();
        assert!(r.unwrap_err().to_string().contains("no data"));
        assert_eq!(live.counters[0].quiet.load(Ordering::Relaxed), 1);
        assert_eq!(quiet_limit(QUIET, 0).as_secs(), 900);
        assert_eq!(quiet_limit(QUIET, 99).as_secs(), 4 * 3600);
    }
}
