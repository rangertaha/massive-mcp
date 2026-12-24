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
| `news` | REST API (`/v2/reference/news`) | News articles since 2016, see below |
| `tickers` | REST API (`/v3/reference/tickers`) | Ticker names, types and exchanges, see below |
| `splits`, `dividends` | REST API (`/stocks/v1/…`) | Splits and dividends, to adjust prices, see below |
| `income_statements`, `balance_sheets`, `cash_flow_statements`, `ratios` | REST API (`/stocks/financials/v1/…`) | [Financials](#financials-benzinga-and-etf-global) |
| `benzinga_*` | REST API (`/benzinga/…`) | News, ratings, insights, earnings, guidance, calls, analysts, firms, bull and bear cases |
| `etf_*` | REST API (`/etf-global/v1/…`) | ETF holdings, fund flows, analytics, profiles and taxonomies |
| `us_futures_{cbot,cme,comex,nymex}_{trades,quotes,minute_aggs,session_aggs}` | `us_futures_…/…` | Futures, per exchange |

`massive datasets --known` prints this list.

## News

News has no flat files; `news` is fetched from the REST API with your
`api_key`, one partition per publication day (UTC), and otherwise works like
any other table:

```sh
massive sync news --from 2016-06-01        # full history (~1 GB, about an hour)
massive backfill news                      # catch up to today
```

```sql
SELECT published_utc, publisher_name, title
FROM news
WHERE date >= '2024-05-01' AND array_has(tickers, 'AAPL')
ORDER BY published_utc;

-- per-ticker sentiment
SELECT x['ticker'] AS ticker, x['sentiment'] AS sentiment, count(*) AS n
FROM (SELECT unnest(insights) AS x FROM news WHERE date >= '2025-01-01')
GROUP BY 1, 2 ORDER BY n DESC;
```

Columns: `id`, `published_utc`, `title`, `author`, `description`,
`article_url`, `amp_url`, `image_url`, `publisher_name`,
`publisher_homepage_url`, `tickers` and `keywords` (lists), `insights` (list
of `{ticker, sentiment, sentiment_reasoning}`). Requests are rate-limited by
`download.rest_rps`. The last three days are fetched again on every sync,
because articles keep arriving after the fact.

## Tickers

`tickers` holds one row per ticker: what the symbol is, rather than what it
traded at. It covers stocks (including ETFs), crypto, forex and indices, both
active and delisted, and is fetched from the REST API with your `api_key`:

```sh
massive sync tickers          # no dates: there is no history
massive backfill              # refreshes it too, at most once a day (UTC)
```

```sql
-- find a ticker by company name
SELECT ticker, name, type FROM tickers WHERE active AND name ILIKE '%nvidia%';

-- add names to prices, common stocks only
SELECT s.ticker, t.name, s.close, s.volume
FROM stocks_day s JOIN tickers t ON s.ticker = t.ticker
WHERE s.date = '2025-06-02' AND t.type = 'CS'
ORDER BY s.volume DESC LIMIT 10;
```

It is a snapshot: every refresh replaces the whole table, and `date` is the
day it was fetched. Join on `ticker` only. Names are today's, so a symbol that
was reused shows its current owner on old prices too.

Columns: `ticker`, `name`, `market` (`stocks`, `crypto`, `fx`, `indices`),
`type` (`CS` common stock, `ETF`, `ADRC`, `PFD`, `WARRANT`, …; stocks only),
`active`, `primary_exchange` (`XNAS`, `XNYS`, `ARCX`, …), `locale`,
`currency_symbol`, `currency_name`, `base_currency_symbol`,
`base_currency_name`, `cik`, `composite_figi`, `share_class_figi`,
`source_feed`, `delisted_utc`, `last_updated_utc`. Options, futures, sectors,
market caps and descriptions are not included.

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
| `ticker` | string | `AAPL`, `O:SPY250117C00500000`, `X:BTC-USD`, `C:EUR-USD`, `I:SPX` |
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

## Splits and dividends

```sh
massive sync splits           # no dates: always the whole history
massive sync dividends        # about 4 minutes
massive backfill              # refreshes both, at most once a day (UTC)
```

Like `tickers`, both are snapshots: `date` is the day they were fetched. The
day of the event is `execution_date` or `ex_dividend_date`, and both tables
also hold announced events in the future.

Prices in the lake are **unadjusted**, so a 10:1 split looks like a loss of
90%. Prices adjusted for splits:

```sql
SELECT p.date, p.close,
       p.close * coalesce(exp(sum(ln(s.split_from / s.split_to))), 1) AS adjusted
FROM stocks_day p
LEFT JOIN splits s ON s.ticker = p.ticker AND s.execution_date > p.date
                  AND s.execution_date <= current_date()
WHERE p.ticker = 'NVDA' AND p.date BETWEEN DATE '2024-06-03' AND DATE '2024-06-14'
GROUP BY p.date, p.close ORDER BY p.date;
```

Total daily returns, with splits and dividends:

```sql
SELECT p.date, (p.close + coalesce(d.cash, 0)) * coalesce(s.ratio, 1)
               / lag(p.close) OVER (ORDER BY p.date) - 1 AS total_return
FROM stocks_day p
LEFT JOIN (SELECT ex_dividend_date AS day, sum(cash_amount) AS cash FROM dividends
           WHERE ticker = 'AAPL' AND currency = 'USD' GROUP BY 1) d ON d.day = p.date
LEFT JOIN (SELECT execution_date AS day, exp(sum(ln(split_to / split_from))) AS ratio FROM splits
           WHERE ticker = 'AAPL' GROUP BY 1) s ON s.day = p.date
WHERE p.ticker = 'AAPL' AND p.date >= DATE '2025-01-01'
ORDER BY p.date;
```

`historical_adjustment_factor` is the publisher's own factor: multiply prices
before the event by the factor of the next event. The two agree, except for a few
tickers with two events on one day. A symbol that was reused
has the events of all its owners.

## Financials, Benzinga and ETF Global

These need a plan or add-on that includes them. Without it, a sync stops with
`HTTP 403`. Their columns follow the
[API documentation](https://massive.com/docs/rest/quickstart).

| Table | `--from` | Rows |
|---|---|---|
| `income_statements`, `balance_sheets`, `cash_flow_statements` | no | One per company, period and `timeframe` |
| `ratios` | no | One per ticker, current values only |
| `benzinga_ratings`, `benzinga_insights`, `benzinga_earnings`, `benzinga_guidance`, `benzinga_calls`, `benzinga_bulls_bears`, `benzinga_analysts`, `benzinga_firms` | no | Whole history, replaced on refresh |
| `benzinga_news` | yes | By publication day |
| `etf_constituents`, `etf_fund_flows`, `etf_analytics`, `etf_profiles`, `etf_taxonomies` | yes | By `processed_date` |

```sh
massive sync income_statements
massive sync etf_constituents --from 2026-12-01
```

```sql
-- revenue by quarter; a company can have several tickers
SELECT period_end, filing_date, revenue FROM income_statements
WHERE array_has(tickers, 'AAPL') AND timeframe = 'quarterly' ORDER BY period_end DESC LIMIT 8;

-- which ETFs hold NVDA, by weight
SELECT composite_ticker, weight, market_value FROM etf_constituents
WHERE date = DATE '2026-12-01' AND constituent_ticker = 'NVDA' ORDER BY weight DESC LIMIT 20;
```

- Statements appear with a delay: in a backtest, use `filing_date`, not
  `period_end`, for when a number was known.
- A field that the API calls `date` is the column `event_date`; `date` is the
  partition.
- Not included: Benzinga call transcripts and consensus ratings (the latter
  only exist per ticker; compute them from `benzinga_ratings`).

## Trades and quotes

Trades and quotes for stocks, options and futures are flat files and sync like
bars, if your plan includes them. They are large: a day of stock quotes or
option quotes is many gigabytes. Look at the size first:

```sh
massive sync stocks_trades --from 2026-12-01 --to 2026-12-01 --dry-run
massive sync us_futures_cme_trades --from 2026-12-01 --to 2026-12-01
```

`conditions` and `indicators` are text, such as `12,37`: use
`array_has(string_to_array(conditions, ','), '37')`. AI agents may only
download them with `mcp.allow_tick_data = true`.
