# Datasets

Massive publishes one gzip CSV per dataset per trading day in its Flat Files
bucket. Each dataset becomes one table in your lake.

## Built-in names

| Table | Flat Files prefix | Content |
|---|---|---|
| `stocks_day` | `us_stocks_sip/day_aggs_v1` | Daily OHLCV bars, all US stocks |
| `stocks_minute` | `us_stocks_sip/minute_aggs_v1` | Minute bars |
| `stocks_trades` | `us_stocks_sip/trades_v1` | Every trade (≈3 GiB gzip per day) |
| `stocks_quotes` | `us_stocks_sip/quotes_v1` | NBBO quotes (≈14 GiB gzip per day) |
| `options_day` | `us_options_opra/day_aggs_v1` | Daily bars, every option contract |
| `options_minute` | `us_options_opra/minute_aggs_v1` | Minute bars |
| `options_trades` | `us_options_opra/trades_v1` | Option trades |
| `options_quotes` | `us_options_opra/quotes_v1` | Option quotes |
| `crypto_day`, `crypto_minute`, `crypto_trades` | `global_crypto/…` | Crypto bars and trades |
| `forex_day`, `forex_minute`, `forex_quotes` | `global_forex/…` | Forex bars and quotes |
| `indices_day`, `indices_minute` | `us_indices/…` | Index bars |

`massive datasets --known` prints this list.

## Anything else in the bucket

`massive datasets --remote` lists every prefix in the bucket, including
futures (CME, CBOT, COMEX, NYMEX: minute and session bars, trades, quotes) and
index values. Sync any of them by prefix; the table name is derived from it:

```sh
massive sync us_futures_cme/minute_aggs_v1 --from 2025-01-01
# -> table us_futures_cme_minute_aggs
```

## Columns

Aggregate tables (`*_day`, `*_minute`):

| Column | Type | Notes |
|---|---|---|
| `ticker` | string | `AAPL`, `O:SPY250117C00500000`, `X:BTCUSD`, `C:EURUSD`, `I:SPX` |
| `open`, `high`, `low`, `close`, `volume` | double | Prices are **unadjusted** for splits and dividends |
| `window_start` | timestamp (ns, UTC) | Start of the bar; daily bars start 05:00 UTC (midnight US/Eastern) |
| `transactions` | integer | Number of trades in the bar |
| `year`, `month`, `date` | partition columns | `date` is a `DATE`; filter on it |

Trades and quotes tables keep Massive's columns (`price`, `size`,
`exchange`, `conditions`, `sip_timestamp`, `participant_timestamp`, …). Column
types are taken from Massive's documented schema, or inferred from the first
file and then fixed for the table, so later days always parse the same way.
Every epoch column becomes a UTC nanosecond timestamp.

Use `massive query "DESCRIBE stocks_day"` or the MCP `describe_table` tool to
see a table's exact columns.

## Availability

A trading day's files appear at about 11:00 ET the next day. Weekends and
market holidays have no file.
