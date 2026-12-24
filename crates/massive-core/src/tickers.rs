//! Ticker reference data from the REST API (`/v3/reference/tickers`): names,
//! types, exchanges and identifiers. Exposed as the dataset `tickers`.
//!
//! Unlike the other tables this is a snapshot, not a history: it holds one
//! row per ticker and one partition, dated the day it was fetched. A refresh
//! replaces the whole table, so it can be joined on `ticker` alone. `sync`
//! and `backfill` refresh it at most once per day (UTC).

use anyhow::{bail, ensure, Context, Result};
use chrono::{DateTime, NaiveDate, Utc};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use crate::catalog::Dataset;
use crate::lake::{Lake, ManifestEntry, TableMeta};
use crate::news::Rest;

/// Dataset prefix of the tickers table (not an S3 prefix). It must not start
/// with `rest/`: releases up to 0.0.4 fetch news for every such prefix.
pub const PREFIX: &str = "reference/tickers";
/// Markets fetched: those with price tables in the lake.
const MARKETS: [&str; 4] = ["stocks", "crypto", "fx", "indices"];
/// Tickers per page (the API's maximum).
const PAGE_LIMIT: usize = 1000;

/// Whether a dataset is a snapshot: replaced as a whole, with no history.
pub fn is_snapshot(prefix: &str) -> bool {
    prefix == PREFIX || crate::rest_tables::find(prefix).is_some_and(|t| t.is_snapshot())
}

/// Whether a manifest entry is a snapshot (so its day replaces all others).
pub fn is_snapshot_entry(e: &ManifestEntry) -> bool {
    e.key.rsplit_once('/').is_some_and(|(prefix, _)| is_snapshot(prefix))
}

/// The tickers table's columns.
pub fn schema() -> SchemaRef {
    let s = |n: &str| Field::new(n, DataType::Utf8, true);
    let ts = |n: &str| Field::new(n, crate::convert::ts_type(), true);
    Arc::new(Schema::new(vec![
        Field::new("ticker", DataType::Utf8, false),
        s("name"),
        s("market"),
        s("type"),
        Field::new("active", DataType::Boolean, true),
        s("primary_exchange"),
        s("locale"),
        s("currency_symbol"),
        s("currency_name"),
        s("base_currency_symbol"),
        s("base_currency_name"),
        s("cik"),
        s("composite_figi"),
        s("share_class_figi"),
        s("source_feed"),
        ts("delisted_utc"),
        ts("last_updated_utc"),
    ]))
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct Ticker {
    pub ticker: String,
    pub name: Option<String>,
    pub market: Option<String>,
    pub r#type: Option<String>,
    pub active: Option<bool>,
    pub primary_exchange: Option<String>,
    pub locale: Option<String>,
    pub currency_symbol: Option<String>,
    pub currency_name: Option<String>,
    pub base_currency_symbol: Option<String>,
    pub base_currency_name: Option<String>,
    pub cik: Option<String>,
    pub composite_figi: Option<String>,
    pub share_class_figi: Option<String>,
    pub source_feed: Option<String>,
    pub delisted_utc: Option<DateTime<Utc>>,
    pub last_updated_utc: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize)]
struct Page {
    #[serde(default)]
    results: Vec<Ticker>,
    #[serde(default)]
    next_url: Option<String>,
}

/// The API says `X:BTCUSD`, the price tables `X:BTC-USD`: use the latter, so
/// that joins on `ticker` work.
fn dash_pair(t: &mut Ticker) {
    if !matches!(t.market.as_deref(), Some("crypto" | "fx")) {
        return;
    }
    let Some((prefix, pair)) = t.ticker.split_once(':') else { return };
    let quote = t.currency_symbol.as_deref().unwrap_or_default().to_ascii_uppercase();
    if let Some(base) = pair.strip_suffix(quote.as_str()) {
        if !quote.is_empty() && !base.is_empty() && !base.ends_with('-') {
            t.ticker = format!("{prefix}:{base}-{quote}");
        }
    }
}

/// Rows sorted by ticker, one per ticker: the active listing wins, then the
/// most recently delisted one.
pub fn to_batch(mut rows: Vec<Ticker>) -> Result<RecordBatch> {
    rows.iter_mut().for_each(dash_pair);
    rows.sort_by(|a, b| {
        a.ticker
            .cmp(&b.ticker)
            .then(b.active.cmp(&a.active))
            .then(b.delisted_utc.cmp(&a.delisted_utc))
    });
    rows.dedup_by(|a, b| a.ticker == b.ticker);
    let schema = schema();
    let mut decoder = datafusion::arrow::json::ReaderBuilder::new(schema.clone())
        .with_batch_size(rows.len().max(1))
        .build_decoder()?;
    decoder.serialize(&rows)?;
    Ok(decoder.flush()?.unwrap_or_else(|| RecordBatch::new_empty(schema)))
}

/// Replace the table with a new snapshot dated `date` (blocking).
pub fn commit(
    lake: &Lake,
    ds: &Dataset,
    date: NaiveDate,
    rows: Vec<Ticker>,
    response_bytes: u64,
    staging: &std::path::Path,
) -> Result<ManifestEntry> {
    ensure!(!rows.is_empty(), "tickers: the API returned none; keeping the current table");
    lake.update_table_meta(&ds.table, |cur| match cur {
        Some(m) if m.prefix != ds.prefix => {
            bail!(
                "table `{}` holds `{}`, not tickers; refusing to mix datasets",
                ds.table,
                m.prefix
            )
        }
        Some(_) => Ok(None),
        None => Ok(Some(TableMeta {
            prefix: ds.prefix.clone(),
            sorted_by: vec!["ticker".into()],
            columns: Default::default(),
            sort_known: true,
        })),
    })?;
    std::fs::create_dir_all(staging)?;
    let batch = to_batch(rows)?;
    let parquet_bytes =
        crate::news::write_parquet_file(&batch, &staging.join("part-00000.parquet"))?;
    let entry = ManifestEntry {
        key: format!("{PREFIX}/{date}"),
        etag: None,
        remote_size: response_bytes,
        rows: batch.num_rows() as u64,
        parquet_bytes,
        converted_at: Utc::now(),
        files: vec![],
    };
    lake.commit_day(staging, &ds.table, date, entry)
}

/// SQL finding tickers by symbol or words of the name: exact symbol first,
/// then symbols starting with the text, then names; active before delisted,
/// common stocks and ETFs before warrants and the like.
pub fn search_sql(text: &str, market: Option<&str>, active_only: bool) -> Result<String> {
    use crate::analytics::sql_str;
    let text = text.trim();
    ensure!(!text.is_empty(), "nothing to search for");
    let like = |s: &str| s.replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_");
    let sym = text.to_ascii_uppercase();
    let sym_bare = sym.replace(['-', '/'], "");
    let bare = "replace(regexp_replace(ticker, '^[A-Z]:', ''), '-', '')";
    let words: Vec<String> = text
        .split_whitespace()
        .map(|w| format!("name ILIKE {}", sql_str(&format!("%{}%", like(w)))))
        .collect();
    let starts = format!("upper({bare}) LIKE {}", sql_str(&format!("{}%", like(&sym_bare))));
    let mut wh = vec![format!(
        "(upper(ticker) = {s} OR {starts} OR ({w}))",
        s = sql_str(&sym),
        w = words.join(" AND ")
    )];
    if let Some(m) = market.map(|m| m.trim().to_ascii_lowercase()).filter(|m| !m.is_empty()) {
        let m = match m.as_str() {
            "stocks" | "stock" | "etf" | "etfs" => "stocks",
            "crypto" => "crypto",
            "fx" | "forex" => "fx",
            "indices" | "index" => "indices",
            _ => anyhow::bail!("unknown market `{m}`; use stocks, crypto, fx or indices"),
        };
        wh.push(format!("market = {}", sql_str(m)));
    }
    if active_only {
        wh.push("active".into());
    }
    Ok(format!(
        "SELECT ticker, name, market, type, active, primary_exchange, \
                CAST(delisted_utc AS DATE) AS delisted \
         FROM tickers WHERE {} \
         ORDER BY upper(ticker) = {s} OR upper({bare}) = {b} DESC, active DESC, \
                  CASE WHEN type IN ('CS', 'ETF', 'ADRC') THEN 0 ELSE 1 END, \
                  {starts} DESC, length(name), ticker",
        wh.join(" AND "),
        s = sql_str(&sym),
        b = sql_str(&sym_bare)
    ))
}

/// Every ticker, active and delisted, of the lake's markets. Any failed page
/// fails the whole fetch, so a partial list never replaces a complete one.
/// `on_bytes` gets each page's size.
pub async fn fetch(rest: &Rest, on_bytes: &(dyn Fn(u64) + Sync)) -> Result<(Vec<Ticker>, u64)> {
    let (mut out, mut bytes) = (vec![], 0);
    for market in MARKETS {
        let before = out.len();
        for active in [true, false] {
            let mut url = rest.url(&format!(
                "/v3/reference/tickers?market={market}&active={active}\
                 &order=asc&sort=ticker&limit={PAGE_LIMIT}"
            ));
            loop {
                let (page, n): (Page, u64) = rest
                    .get(&url, "tickers")
                    .await
                    .with_context(|| format!("listing {market} tickers"))?;
                on_bytes(n);
                bytes += n;
                out.extend(page.results);
                match page.next_url {
                    Some(next) if !next.is_empty() => url = next,
                    _ => break,
                }
            }
        }
        ensure!(out.len() > before, "tickers: the API returned none for market `{market}`");
    }
    Ok((out, bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::util::pretty::pretty_format_batches;

    fn ticker(t: &str, name: &str, active: bool, delisted: Option<&str>) -> Ticker {
        serde_json::from_value(serde_json::json!({
            "ticker": t, "name": name, "market": "stocks", "type": "CS",
            "active": active, "delisted_utc": delisted, "unknown_field": 1,
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn a_refresh_replaces_the_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let lake = Lake::new(dir.path());
        let ds = crate::catalog::resolve("tickers").unwrap();
        let d1 = NaiveDate::from_ymd_opt(2026, 12, 1).unwrap();
        let d2 = d1.succ_opt().unwrap();
        let old = vec![ticker("META", "Facebook", true, None), ticker("GONE", "Gone", true, None)];
        commit(&lake, &ds, d1, old, 1, &dir.path().join("s1")).unwrap();
        let new = vec![
            ticker("META", "Old Meta ETF", false, Some("2022-01-31T00:00:00Z")),
            ticker("META", "Meta Platforms", true, None),
            ticker("AAPL", "Apple Inc.", true, None),
        ];
        let e = commit(&lake, &ds, d2, new.clone(), 1, &dir.path().join("s2")).unwrap();
        assert_eq!(e.rows, 2, "one row per ticker");
        // an empty answer must not wipe the table
        assert!(commit(&lake, &ds, d2, vec![], 1, &dir.path().join("s3")).is_err());

        let m = lake.load_manifest().unwrap();
        assert!(m.get("tickers", d1).is_none());
        assert!(!lake.partition_dir("tickers", d1).exists());
        let engine =
            crate::Engine::open(lake, 0, std::time::Duration::from_secs(30)).await.unwrap();
        let r = engine
            .query("SELECT ticker, name, active, date FROM tickers ORDER BY ticker", 10)
            .await
            .unwrap();
        let out = pretty_format_batches(&r.batches).unwrap().to_string();
        assert_eq!(r.rows, 2, "{out}");
        assert!(out.contains("Meta Platforms") && out.contains("2026-12-02"), "{out}");
        for (text, n) in [("aapl", 1), ("meta plat", 1), ("ap", 1), ("100%", 0), ("o'x", 0)] {
            let r = engine.query(&search_sql(text, Some("stocks"), true).unwrap(), 10).await;
            assert_eq!(r.unwrap().rows, n, "{text}");
        }
    }

    #[test]
    fn exporting_again_replaces_the_snapshot_on_the_drive() {
        use crate::export::{self, ExportRequest};
        let (dir, drive) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let lake = Lake::new(dir.path());
        let ds = crate::catalog::resolve("tickers").unwrap();
        let req = ExportRequest {
            dir: drive.path().into(),
            tables: vec!["tickers".into()],
            from: None,
            to: None,
        };
        let no = std::sync::atomic::AtomicBool::new(false);
        for day in [1, 2] {
            let d = NaiveDate::from_ymd_opt(2026, 12, day).unwrap();
            let rows = vec![ticker("META", "Meta", true, None)];
            commit(&lake, &ds, d, rows, 1, &dir.path().join("s")).unwrap();
            let plan = export::plan(&lake, &req).unwrap();
            let r = export::export(&lake, &req, &plan, 1, &|_| {}, &no).unwrap();
            assert_eq!((r.days, r.failed), (1, 0), "{:?}", r.errors);
            let copy = Lake::new(drive.path());
            let days = copy.load_manifest().unwrap().tables["tickers"].keys().copied().collect();
            assert_eq!(Vec::<NaiveDate>::from_iter::<Vec<_>>(days), [d]);
            let on_disk = std::fs::read_dir(copy.partition_dir("tickers", d).parent().unwrap());
            assert_eq!(on_disk.unwrap().count(), 1);
        }
    }

    #[test]
    fn pairs_are_named_as_in_the_price_tables() {
        for (market, t, quote, want) in [
            ("crypto", "X:BTCUSD", "USD", "X:BTC-USD"),
            ("fx", "C:EURUSD", "USD", "C:EUR-USD"),
            ("fx", "C:EURUSD", "", "C:EURUSD"),
            ("stocks", "MUSD", "usd", "MUSD"),
        ] {
            let mut x = Ticker {
                ticker: t.into(),
                market: Some(market.into()),
                currency_symbol: Some(quote.into()),
                ..Default::default()
            };
            dash_pair(&mut x);
            assert_eq!(x.ticker, want);
        }
    }

    #[test]
    fn the_prefix_is_not_taken_for_news() {
        assert!(is_snapshot(PREFIX));
        assert!(!crate::news::is_rest(PREFIX));
        assert!(!is_snapshot(crate::news::PREFIX));
    }
}
