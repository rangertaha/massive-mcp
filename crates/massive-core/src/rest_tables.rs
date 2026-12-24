//! Tables from the REST API that need no code of their own: splits,
//! dividends, financial statements, Benzinga and ETF Global. Each is an
//! entry in [`TABLES`]: where it comes from, and its columns.
//!
//! Two kinds:
//! - a snapshot (no `day`): the whole history, fetched at most once a day,
//!   replaces the table. Older rows change too (a split changes the
//!   adjustment factors before it; ratings are corrected).
//! - by day: one partition per value of the `day` column, like `news`.
//!
//! In both, `date` is the partition: the day fetched, or the day itself. A
//! column that the API calls `date` is `event_date` here.

use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher, RandomState};
use std::path::Path;
use std::sync::Arc;

use anyhow::{bail, ensure, Context, Result};
use chrono::{DateTime, NaiveDate, NaiveDateTime, SecondsFormat, Utc};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::{
    concat_batches, lexsort_to_indices, take_record_batch, SortColumn,
};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::catalog::Dataset;
use crate::lake::{Lake, ManifestEntry, TableMeta};
use crate::news::Rest;

/// Not `rest/`: releases up to 0.0.4 fetch news for every such prefix.
const PREFIX: &str = "reference/";

#[derive(Debug)]
pub struct Table {
    pub name: &'static str,
    path: &'static str,
    pub doc: &'static str,
    /// Column with the day of a row; empty for a snapshot.
    day: &'static str,
    /// Column that identifies a row, if any.
    id: &'static str,
    sort: &'static str,
    limit: usize,
    /// Columns the rows are sorted by, for fast filters.
    order: &'static str,
    columns: &'static str,
}

pub const TABLES: &[Table] = include!("rest_tables_list.rs");

/// The table of a dataset prefix.
pub fn find(prefix: &str) -> Option<&'static Table> {
    let name = prefix.strip_prefix(PREFIX)?;
    TABLES.iter().find(|t| t.name == name)
}

/// The dataset called `name`.
pub fn dataset(name: &str) -> Option<Dataset> {
    let bare = name.strip_prefix(PREFIX).unwrap_or(name);
    let t = TABLES.iter().find(|t| t.name == bare)?;
    let prefix = format!("{PREFIX}{}", t.name);
    Some(Dataset { table: t.name.into(), prefix, csv_schema: None, sort: false })
}

#[derive(Deserialize)]
struct Page {
    #[serde(default)]
    results: Vec<Map<String, Value>>,
    #[serde(default)]
    next_url: Option<String>,
}

impl Table {
    /// Replaced as a whole, with no history.
    pub fn is_snapshot(&self) -> bool {
        self.day.is_empty()
    }

    /// (column, type letter)
    fn columns(&self) -> impl Iterator<Item = (&'static str, &'static str)> {
        self.columns.split_whitespace().map(|c| c.split_once(':').unwrap_or((c, "")))
    }

    pub fn schema(&self) -> SchemaRef {
        let list = |t| DataType::List(Arc::new(Field::new("item", t, true)));
        let pair = Fields::from(vec![
            Field::new("key", DataType::Utf8, true),
            Field::new("value", DataType::Float64, true),
        ]);
        let ty = |k: &str| match k {
            "f" => DataType::Float64,
            "i" => DataType::Int64,
            "d" => DataType::Date32,
            "t" => crate::convert::ts_type(),
            "l" => list(DataType::Utf8),
            "k" => list(DataType::Struct(pair.clone())),
            _ => DataType::Utf8,
        };
        Arc::new(Schema::new(
            self.columns().map(|(n, k)| Field::new(n, ty(k), true)).collect::<Vec<_>>(),
        ))
    }

    fn url(&self, rest: &Rest, date: NaiveDate) -> String {
        let mut q = format!("{}?limit={}&sort={}", self.path, self.limit, self.sort);
        if !self.is_snapshot() {
            let next = date.succ_opt().unwrap_or(date);
            let time = if self.columns().any(|c| c == (self.day, "t")) { "T00:00:00Z" } else { "" };
            q += &format!("&{0}.gte={date}{time}&{0}.lt={next}{time}", self.day);
        }
        rest.url(&q)
    }

    /// The rows of `date` (by day), or all of them (snapshot), and the bytes
    /// received. A failed page fails the whole fetch, so a partial answer
    /// never replaces a complete one.
    pub async fn fetch(
        &self,
        rest: &Rest,
        date: NaiveDate,
        on_bytes: &(dyn Fn(u64) + Sync),
    ) -> Result<(RecordBatch, u64)> {
        let mut rows = Rows::new(self);
        let (mut url, mut bytes) = (self.url(rest, date), 0);
        loop {
            let (page, n): (Page, u64) = rest.get(&url, self.name).await?;
            on_bytes(n);
            bytes += n;
            rows.add(page.results)?;
            match page.next_url {
                Some(next) if !next.is_empty() && next != url => url = next,
                _ => return Ok((rows.finish()?, bytes)),
            }
        }
    }

    /// Store what [`Table::fetch`] returned (blocking).
    pub fn commit(
        &self,
        lake: &Lake,
        ds: &Dataset,
        date: NaiveDate,
        batch: &RecordBatch,
        response_bytes: u64,
        staging: &Path,
    ) -> Result<ManifestEntry> {
        let rows = batch.num_rows() as u64;
        ensure!(
            rows > 0 || !self.is_snapshot(),
            "{}: the API returned no rows; keeping the current table",
            self.name
        );
        lake.update_table_meta(&ds.table, |cur| match cur {
            Some(m) if m.prefix != ds.prefix => {
                bail!("table `{}` holds `{}`; refusing to mix datasets", ds.table, m.prefix)
            }
            Some(_) => Ok(None),
            None => Ok(Some(TableMeta {
                prefix: ds.prefix.clone(),
                // sorted, but not declared: some rows have no ticker
                sorted_by: vec![],
                columns: Default::default(),
                sort_known: true,
            })),
        })?;
        std::fs::create_dir_all(staging)?;
        let file = staging.join("part-00000.parquet");
        let parquet_bytes =
            if rows > 0 { crate::news::write_parquet_file(batch, &file)? } else { 0 };
        let entry = ManifestEntry {
            key: format!("{}/{date}", ds.prefix),
            etag: None,
            remote_size: response_bytes,
            rows,
            parquet_bytes,
            converted_at: Utc::now(),
            files: vec![],
        };
        lake.commit_day(staging, &ds.table, date, entry)
    }
}

/// Rows of a table, converted page by page to keep memory low.
struct Rows {
    table: &'static Table,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    /// Ids seen: a row can move to a later page while the pages are read.
    seen: HashSet<u64>,
    hash: RandomState,
    /// Per column: values, and those of another type than documented.
    odd: HashMap<&'static str, (usize, usize)>,
}

impl Rows {
    fn new(table: &Table) -> Self {
        let table = TABLES.iter().find(|t| t.name == table.name).expect("a listed table");
        Self {
            schema: table.schema(),
            table,
            batches: vec![],
            seen: HashSet::new(),
            hash: RandomState::new(),
            odd: HashMap::new(),
        }
    }

    fn add(&mut self, mut rows: Vec<Map<String, Value>>) -> Result<()> {
        for r in &mut rows {
            if let Some(d) = r.remove("date") {
                r.insert("event_date".into(), d);
            }
        }
        if !self.table.id.is_empty() {
            rows.retain(|r| match r.get(self.table.id) {
                None | Some(Value::Null) => true,
                Some(id) => self.seen.insert(self.hash.hash_one(id.to_string())),
            });
        }
        for (name, kind) in self.table.columns() {
            let (n, bad) = self.odd.entry(name).or_default();
            for v in rows.iter_mut().filter_map(|r| r.get_mut(name)).filter(|v| !v.is_null()) {
                *n += 1;
                *v = convert(v, kind).unwrap_or_else(|| {
                    *bad += 1;
                    Value::Null
                });
            }
        }
        if rows.is_empty() {
            return Ok(());
        }
        let mut decoder = datafusion::arrow::json::ReaderBuilder::new(self.schema.clone())
            .with_batch_size(rows.len())
            .build_decoder()?;
        decoder.serialize(&rows).with_context(|| format!("reading {}", self.table.name))?;
        self.batches.extend(decoder.flush()?);
        Ok(())
    }

    fn finish(self) -> Result<RecordBatch> {
        for (column, (n, bad)) in &self.odd {
            let what = format!("{}.{column}: {bad} of {n} values", self.table.name);
            ensure!(
                bad * 100 <= *n,
                "{what} aren't of the documented type; the API may have changed"
            );
            if *bad > 0 {
                tracing::warn!("{what} aren't of the documented type and were left empty");
            }
        }
        let all = concat_batches(&self.schema, &self.batches)?;
        let by: Vec<SortColumn> = self
            .table
            .order
            .split_whitespace()
            .filter_map(|c| all.column_by_name(c))
            .map(|c| SortColumn { values: c.clone(), options: None })
            .collect();
        if all.num_rows() == 0 {
            return Ok(all);
        }
        Ok(take_record_batch(&all, &lexsort_to_indices(&by, None)?)?)
    }
}

/// `v` as the type `kind`; None if it can't be.
fn convert(v: &Value, kind: &str) -> Option<Value> {
    let number = |v: &Value| match v {
        Value::String(s) => s.trim().parse().ok(),
        v => v.as_f64(),
    };
    let text = |v: &Value| match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(_) | Value::Bool(_) => Some(v.to_string()),
        _ => None,
    };
    Some(match kind {
        "f" => number(v)?.into(),
        "i" => match v.as_i64() {
            Some(i) => i.into(),
            None => {
                number(v).filter(|x| x.fract() == 0.0 && x.abs() < 9e15).map(|x| x as i64)?.into()
            }
        },
        "d" => v.as_str()?.get(..10)?.parse::<NaiveDate>().ok()?.to_string().into(),
        "t" => {
            let s = v.as_str()?;
            let t = DateTime::parse_from_rfc3339(s).map(|t| t.to_utc()).ok().or_else(|| {
                let t = s.replace(' ', "T").parse::<NaiveDateTime>().ok();
                let day = || s.parse::<NaiveDate>().ok()?.and_hms_opt(0, 0, 0);
                Some(t.or_else(day)?.and_utc())
            })?;
            t.to_rfc3339_opts(SecondsFormat::AutoSi, true).into()
        }
        "l" => Value::Array(
            v.as_array()?.iter().map(|x| text(x).map(Value::from)).collect::<Option<_>>()?,
        ),
        "k" => {
            let pair = |x: &Value| {
                let value = x.get("value").and_then(number);
                Some(serde_json::json!({"key": text(x.get("key")?)?, "value": value}))
            };
            // the documentation has both forms: [{"key": "us", "value": 1}] and {"us": 1}
            Value::Array(match v {
                Value::Object(m) => m
                    .iter()
                    .map(|(k, v)| serde_json::json!({"key": k, "value": number(v)}))
                    .collect(),
                v => v.as_array()?.iter().map(pair).collect::<Option<_>>()?,
            })
        }
        _ => text(v)?.into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn table(name: &str) -> &'static Table {
        TABLES.iter().find(|t| t.name == name).unwrap()
    }

    fn rows(v: Value) -> Vec<Map<String, Value>> {
        serde_json::from_value(v).unwrap()
    }

    fn batch(name: &str, v: Value) -> RecordBatch {
        let mut r = Rows::new(table(name));
        r.add(rows(v)).unwrap();
        r.finish().unwrap()
    }

    /// The examples of the API documentation fit the tables, completely.
    #[test]
    fn documented_examples_load() {
        let all: Map<String, Value> =
            serde_json::from_str(include_str!("../tests/rest_examples.json")).unwrap();
        for t in TABLES {
            let ex = rows(all[t.name].clone());
            let b = batch(t.name, all[t.name].clone());
            assert_eq!(b.num_rows(), ex.len(), "{}", t.name);
            let given: HashSet<String> = ex
                .iter()
                .flat_map(|r| r.iter().filter(|(_, v)| !v.is_null()).map(|(k, _)| k))
                .map(|k| if k == "date" { "event_date".into() } else { k.clone() })
                .collect();
            for c in &given {
                let col = b.column_by_name(c).unwrap_or_else(|| panic!("{}.{c}", t.name));
                assert!(col.null_count() < b.num_rows(), "{}.{c} was lost", t.name);
            }
            assert!(b.column_by_name("date").is_none(), "clashes with the partition");
            for c in t.order.split_whitespace().chain([t.day, t.id]).filter(|c| !c.is_empty()) {
                assert!(b.column_by_name(c).is_some(), "{}.{c}", t.name);
            }
        }
    }

    #[test]
    fn names_resolve_and_do_not_clash() {
        for t in TABLES {
            for name in [t.name.to_string(), format!("reference/{}", t.name)] {
                let ds = crate::catalog::resolve(&name).unwrap();
                assert_eq!((ds.table.as_str(), find(&ds.prefix).unwrap().name), (t.name, t.name));
                assert_eq!(crate::tickers::is_snapshot(&ds.prefix), t.is_snapshot());
                assert_eq!(crate::news::is_rest(&ds.prefix), !t.is_snapshot());
            }
        }
        assert!(find("reference/tickers").is_none());
    }

    #[test]
    fn odd_values() {
        // numbers as text, a whole number with a fraction part, repeated rows
        let row = json!({"id": "a", "ticker": "X", "cash_amount": "0.5", "frequency": 4.0,
                         "ex_dividend_date": "2026-01-02T00:00:00Z"});
        let other = json!({"id": "b", "ticker": "A", "cash_amount": 1, "pay_date": null});
        let b = batch("dividends", json!([row, other, row]));
        assert_eq!(b.num_rows(), 2);
        assert_eq!(b.column_by_name("frequency").unwrap().null_count(), 1);
        assert_eq!(b.column_by_name("ex_dividend_date").unwrap().null_count(), 1);
        assert_eq!(b.column_by_name("cash_amount").unwrap().null_count(), 0);
        let list = json!([{"composite_ticker": "A", "sector_exposure": [{"key": "energy", "value": 0.2}]}]);
        let map = json!([{"composite_ticker": "A", "sector_exposure": {"energy": 0.2}}]);
        assert_eq!(batch("etf_profiles", list), batch("etf_profiles", map));
        // one bad value is left out, a changed column is an error
        let mut r = Rows::new(table("ratios"));
        let good = |i| json!({"ticker": format!("T{i}"), "price": 1.5});
        r.add(rows((0..200).map(good).collect())).unwrap();
        r.add(rows(json!([{"ticker": "Y", "price": "n/a"}]))).unwrap();
        assert_eq!(r.finish().unwrap().num_rows(), 201);
        let mut r = Rows::new(table("ratios"));
        r.add(rows(json!([{"ticker": "Y", "price": {"usd": 1}}]))).unwrap();
        assert!(r.finish().unwrap_err().to_string().contains("ratios.price"));
    }

    /// Pages are followed, a table by day asks for its day, and refreshing a
    /// snapshot replaces it. The adjusted price needs no look at the factors.
    #[tokio::test]
    async fn fetch_commit_and_query() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", server.local_addr().unwrap());
        let next = format!("{base}/stocks/v1/splits?cursor=2");
        let asked = Arc::new(std::sync::Mutex::new(vec![]));
        let log = asked.clone();
        tokio::spawn(async move {
            loop {
                let (mut s, _) = server.accept().await.unwrap();
                let mut buf = [0; 4096];
                let n = s.read(&mut buf).await.unwrap();
                let line = String::from_utf8_lossy(&buf[..n]).lines().next().unwrap().to_string();
                let split = |id: &str, day: &str, to: u32| {
                    json!({"id": id, "ticker": "X", "execution_date": day,
                           "split_from": 1, "split_to": to})
                };
                let body = if line.contains("cursor=2") {
                    json!({"results": [split("b", "2025-01-03", 5)]})
                } else if line.contains("splits") {
                    json!({"results": [split("a", "2025-01-06", 2)], "next_url": next})
                } else {
                    json!({"results": []})
                }
                .to_string();
                log.lock().unwrap().push(line);
                let head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    body.len()
                );
                s.write_all((head + &body).as_bytes()).await.unwrap();
            }
        });
        let cfg =
            crate::Config { rest_base_url: base, api_key: Some("k".into()), ..Default::default() };
        let rest = Rest::new(&cfg).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let lake = Lake::new(dir.path());
        let day = |d| NaiveDate::from_ymd_opt(2026, 12, d).unwrap();
        let t = table("splits");
        let ds = dataset("splits").unwrap();
        for d in [1, 2] {
            let (b, bytes) = t.fetch(&rest, day(d), &|_| {}).await.unwrap();
            assert!(b.num_rows() == 2 && bytes > 0);
            t.commit(&lake, &ds, day(d), &b, bytes, &dir.path().join("s")).unwrap();
        }
        let empty = RecordBatch::new_empty(t.schema());
        assert!(t.commit(&lake, &ds, day(3), &empty, 1, &dir.path().join("s")).is_err());
        let m = lake.load_manifest().unwrap();
        assert_eq!(m.tables["splits"].keys().copied().collect::<Vec<_>>(), [day(2)]);

        let etf = table("etf_fund_flows");
        let ds = dataset("etf_fund_flows").unwrap();
        let (b, n) = etf.fetch(&rest, day(4), &|_| {}).await.unwrap();
        // a day without data is recorded, and not asked for again
        assert_eq!(etf.commit(&lake, &ds, day(4), &b, n, &dir.path().join("s")).unwrap().rows, 0);
        let last = asked.lock().unwrap().last().unwrap().clone();
        assert!(
            last.contains("processed_date.gte=2026-12-04&processed_date.lt=2026-12-05"),
            "{last}"
        );

        let engine =
            crate::Engine::open(lake, 0, std::time::Duration::from_secs(30)).await.unwrap();
        let q = "SELECT p.d, p.c * coalesce(exp(sum(ln(s.split_from / s.split_to))), 1) AS adj \
                 FROM (VALUES (DATE '2025-01-02', 100.0), (DATE '2025-01-03', 20.0), \
                              (DATE '2025-01-06', 10.0)) p(d, c) \
                 LEFT JOIN splits s ON s.ticker = 'X' AND s.execution_date > p.d \
                 GROUP BY p.d, p.c HAVING abs(adj - 10) < 1e-9";
        assert_eq!(engine.query(q, 10).await.unwrap().rows, 3);
    }
}
