//! Catalog of Massive flat-file datasets.
//!
//! Known datasets have explicit CSV schemas (verified against the Massive docs).
//! Any other S3 prefix (e.g. `global_crypto/minute_aggs_v1`, discovered with
//! `massive datasets --remote`) can be synced too; its schema is inferred and
//! columns ending in `timestamp` / named `window_start` are treated as epoch times.

use std::sync::Arc;

use anyhow::{bail, Result};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};

#[derive(Debug, Clone)]
pub struct Dataset {
    /// SQL table name, e.g. `stocks_minute`.
    pub table: String,
    /// S3 key prefix without trailing slash, e.g. `us_stocks_sip/minute_aggs_v1`.
    pub prefix: String,
    /// Explicit CSV schema, or `None` to infer.
    pub csv_schema: Option<SchemaRef>,
    /// Sort rows by (ticker, first timestamp column) before writing Parquet.
    /// Enabled for aggregates; trades/quotes are written in file order.
    pub sort: bool,
}

impl Dataset {
    /// Is `name` an integer epoch column we should convert to a timestamp?
    pub fn is_ts_column(name: &str) -> bool {
        name == "window_start" || name.ends_with("_timestamp") || name == "timestamp"
    }
}

fn f(name: &str, t: DataType) -> Field {
    Field::new(name, t, true)
}

fn agg_schema() -> SchemaRef {
    use DataType::*;
    Arc::new(Schema::new(vec![
        f("ticker", Utf8),
        f("volume", Float64),
        f("open", Float64),
        f("close", Float64),
        f("high", Float64),
        f("low", Float64),
        f("window_start", Int64),
        f("transactions", Int64),
    ]))
}

fn stock_trades_schema() -> SchemaRef {
    use DataType::*;
    Arc::new(Schema::new(vec![
        f("ticker", Utf8),
        f("conditions", Utf8),
        f("correction", Int64),
        f("exchange", Int64),
        f("id", Utf8),
        f("participant_timestamp", Int64),
        f("price", Float64),
        f("sequence_number", Int64),
        f("sip_timestamp", Int64),
        f("size", Float64),
        f("tape", Int64),
        f("trf_id", Int64),
        f("trf_timestamp", Int64),
    ]))
}

/// (table, prefix, explicit schema?, sort?)
type Known = (&'static str, &'static str, Option<fn() -> SchemaRef>, bool);

const KNOWN: &[Known] = &[
    ("stocks_day", "us_stocks_sip/day_aggs_v1", Some(agg_schema), true),
    ("stocks_minute", "us_stocks_sip/minute_aggs_v1", Some(agg_schema), true),
    ("stocks_trades", "us_stocks_sip/trades_v1", Some(stock_trades_schema), false),
    // Quote column order is not pinned down in the docs: infer from the header.
    ("stocks_quotes", "us_stocks_sip/quotes_v1", None, false),
    ("options_day", "us_options_opra/day_aggs_v1", Some(agg_schema), true),
    ("options_minute", "us_options_opra/minute_aggs_v1", Some(agg_schema), true),
    ("options_trades", "us_options_opra/trades_v1", None, false),
    ("options_quotes", "us_options_opra/quotes_v1", None, false),
    ("crypto_day", "global_crypto/day_aggs_v1", None, true),
    ("crypto_minute", "global_crypto/minute_aggs_v1", None, true),
    ("crypto_trades", "global_crypto/trades_v1", None, false),
    ("forex_day", "global_forex/day_aggs_v1", None, true),
    ("forex_minute", "global_forex/minute_aggs_v1", None, true),
    ("forex_quotes", "global_forex/quotes_v1", None, false),
    ("indices_day", "us_indices/day_aggs_v1", None, true),
    ("indices_minute", "us_indices/minute_aggs_v1", None, true),
    // Not a flat file: fetched from the REST API (see `news`).
    ("news", crate::news::PREFIX, None, false),
    // Also from the REST API: one snapshot, replaced on refresh (see `tickers`).
    ("tickers", crate::tickers::PREFIX, None, false),
];

/// Columns that hold numbers in every dataset, whatever a file's first rows
/// suggest: an empty first file must not turn prices into text.
pub fn is_numeric_column(name: &str) -> bool {
    matches!(
        name,
        "open"
            | "high"
            | "low"
            | "close"
            | "volume"
            | "value"
            | "price"
            | "size"
            | "bid_price"
            | "bid_size"
            | "ask_price"
            | "ask_size"
            | "dollar_volume"
            | "settlement_price"
            // trades and quotes: often empty at the start of a file
            | "correction"
            | "exchange"
            | "ask_exchange"
            | "bid_exchange"
            | "tape"
            | "trf_id"
            | "sequence_number"
            | "report_sequence"
    )
}

/// All datasets with a friendly name.
pub fn known() -> Vec<Dataset> {
    let rest =
        crate::rest_tables::TABLES.iter().filter_map(|t| crate::rest_tables::dataset(t.name));
    KNOWN.iter().map(|k| from_known(*k)).chain(rest).collect()
}

fn from_known((table, prefix, schema, sort): Known) -> Dataset {
    Dataset { table: table.into(), prefix: prefix.into(), csv_schema: schema.map(|s| s()), sort }
}

/// Derive a SQL table name from a raw prefix: `global_crypto/trades_v1` -> `global_crypto_trades`.
pub fn table_for_prefix(prefix: &str) -> String {
    let p = prefix.trim_matches('/');
    let mut name: String = p
        .split('/')
        .map(|seg| seg.strip_suffix("_v1").unwrap_or(seg))
        .collect::<Vec<_>>()
        .join("_");
    name = name.chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '_' }).collect();
    name.to_ascii_lowercase()
}

/// Prefix of a futures table: `us_futures_cme_trades` -> `us_futures_cme/trades_v1`.
fn futures_prefix(table: &str) -> Option<String> {
    let (exchange, kind) = table.strip_prefix("us_futures_")?.split_once('_')?;
    (["cbot", "cme", "comex", "nymex"].contains(&exchange)
        && ["trades", "quotes", "minute_aggs", "session_aggs"].contains(&kind))
    .then(|| format!("us_futures_{exchange}/{kind}_v1"))
}

/// Resolve a user-supplied dataset: either a known table name or a raw S3 prefix.
pub fn resolve(name_or_prefix: &str) -> Result<Dataset> {
    let s = name_or_prefix.trim().trim_matches('/');
    if let Some(k) = KNOWN.iter().find(|k| k.0 == s || k.1 == s) {
        return Ok(from_known(*k));
    }
    if let Some(ds) = crate::rest_tables::dataset(s) {
        return Ok(ds);
    }
    if let Some(prefix) = futures_prefix(s) {
        return Ok(Dataset {
            table: s.into(),
            sort: prefix.contains("aggs"),
            prefix,
            csv_schema: None,
        });
    }
    if s.contains('/') {
        let lower = s.to_ascii_lowercase();
        let table = table_for_prefix(s);
        // A raw prefix must not land in a built-in table holding other data
        // (e.g. `stocks/day` -> `stocks_day`).
        if let Some(k) = KNOWN.iter().find(|k| k.0 == table) {
            bail!(
                "prefix `{s}` would map to table `{table}`, which holds `{}`; use `{}` for that dataset",
                k.1,
                k.0
            );
        }
        return Ok(Dataset {
            table,
            prefix: s.into(),
            csv_schema: None,
            sort: lower.contains("aggs"),
        });
    }
    bail!(
        "unknown dataset `{s}`. Use one of: {} — or a raw S3 prefix like `global_crypto/minute_aggs_v1` (see `massive datasets --remote`)",
        known().iter().map(|d| d.table.as_str()).collect::<Vec<_>>().join(", ")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_names_and_prefixes() {
        assert_eq!(resolve("stocks_day").unwrap().prefix, "us_stocks_sip/day_aggs_v1");
        assert_eq!(resolve("us_stocks_sip/minute_aggs_v1/").unwrap().table, "stocks_minute");
        let d = resolve("global_futures/cme/minute_aggs_v1").unwrap();
        assert_eq!(d.table, "global_futures_cme_minute_aggs");
        assert!(d.sort);
        for t in ["trades", "quotes", "minute_aggs", "session_aggs"] {
            let d = resolve(&format!("us_futures_cme_{t}")).unwrap();
            let raw = resolve(&format!("us_futures_cme/{t}_v1")).unwrap();
            assert_eq!((d.table, d.prefix, d.sort), (raw.table, raw.prefix, raw.sort));
        }
        assert!(resolve("us_futures_lse_trades").is_err());
        assert!(resolve("nope").is_err());
        // a raw prefix can't be smuggled into a built-in table
        assert!(resolve("stocks/day").is_err());
    }
}
