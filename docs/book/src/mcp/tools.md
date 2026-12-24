# MCP tools

All tools take structured JSON arguments and return structured JSON
(`structuredContent`, with a published output schema). Every tool is
annotated (title; read-only / idempotent / open-world hints), and results
include `warnings` and `next_steps` where an answer may be empty, partial or
truncated. See also [prompts and resources](agents.md). Tabular results are
also returned as compact **CSV text**, which is what agents usually read —
about 40% fewer tokens than JSON rows. Errors are returned as tool errors the
agent can act on, e.g. *"unknown indicator `rsx`; did you mean: rsi"*.

Arguments are forgiving, since models fill in schemas differently: `symbol` or
`ticker` works for `tickers`, numbers and lists may arrive as text, indicators
may be written `"rsi(close, 14)"`, and dates may be `today`, `yesterday` or an
age such as `30d`, `6m`, `1y`. An argument that can't be placed is an error
naming the valid ones; it is never ignored.

## Data

| Tool | Arguments | Returns |
|---|---|---|
| `list_datasets` | — | Local tables: columns, rows, files, size, first/last date; tables that failed to load |
| `describe_table` | `table`, `sample_rows` (≤50) | Column names/types and sample rows from the latest date |
| `find_tickers` | `query`, `market`, `include_delisted`, `limit` | Tickers by symbol or name, best match first (needs the `tickers` table) |
| `guide` | `topic`, `search` | The [resources](agents.md) as a tool, for clients that can't read resources |
| `query` | `sql`, `max_rows`, `summary`, `export` | Rows (CSV text), or a per-column summary, or an exported file path |
| `get_bars` | `table`, `tickers`, `from`, `to`, `indicators`, `ohlcv`, `summary`, `max_rows` | OHLCV + indicators per ticker, plus the SQL used. Without dates: the most recent bars |

`summary: true` returns aggregates over **all** rows instead of raw rows —
`rows`, and per column `min`/`max`/`mean`/`last` (per ticker for
`get_bars`). A week of minute bars for three tickers with three indicators
summarizes to about 460 tokens.

`export: "result.parquet"` (or `.csv`, `.json`) writes the full result into
the lake's `exports/` directory and returns the path.

### Indicator specs (`get_bars`, `build_indicator_sql`)

```json
{"name": "bbands",
 "inputs":  {"values": "close"},
 "params":  {"period": 20, "nbdevup": 2},
 "outputs": ["upper", "lower"],
 "alias":   "bb"}
```

Only `name` is required. Inputs default to the same-named column (`values`
→ `close`). Input expressions may use column names, numbers, `+ - * /` and
parentheses only.

## Indicators

| Tool | Arguments | Returns |
|---|---|---|
| `list_indicators` | `group`, `search` | Matching indicators with their SQL function names; counts per group |
| `describe_indicator` | `name` | Inputs (with default columns), parameters and defaults, outputs, SQL signatures, example SQL and spec |
| `build_indicator_sql` | `indicators`, `partition_by`, `order_by`, `table` | Exact SQL expressions to embed in a query |
| `compute_indicator` | `name`, `inputs` (arrays), `params` | Output series and last values for data you pass in (no table needed) |

## Models and Polars

| Tool | Arguments | Returns |
|---|---|---|
| `train_model` | `name`, `kind`, `sql`, `target`, `features`, `test_share`, `gap_days`, settings per kind, `replace` | Metrics on training and on unseen days, importance of each feature; saves the [model](../guide/models.md) |
| `list_models` | `name` | Saved models with their features, metrics and training query |
| `predict` | `model`, `sql`, `max_rows` | The query's rows with a `prediction` column |
| `delete_model` | `name` | |
| `polars_query` | `lake_sql`, `sql`, `max_rows` | [Polars](../guide/polars.md) SQL on the result of a query |

`guide` with topic `functions` lists the SQL functions for statistics,
matrices, calculus, text and machine learning.

## Market and analysis

| Tool | Arguments | Returns |
|---|---|---|
| `market_overview` | `table`, `date`, `top`, `min_price`, `min_volume` | Top gainers, losers, most active (dollar volume), unusual volume (vs 20-day average) for one day |
| `screen` | `conditions`, `table`, `date`, `sort`, `descending`, `min_price`, `min_volume`, `limit` | Tickers meeting every condition on the day, with one column per indicator, plus the SQL used |
| `analyze_tickers` | `tickers`, `from`, `to`, `table`, `benchmark`, `periods_per_year` | Return, annualized return, volatility, Sharpe, max drawdown with dates, best and worst day, beta, correlation matrix, notes (such as split-like moves) |

`screen` conditions are strings such as `"rsi(close, 14) < 30"` or
`"close > sma(close, 200) AND volume > 1e6"`. They are parsed, not pasted
into SQL: only columns, indicator calls, numbers, `+ - * /`, comparisons and
`AND`/`OR`/`NOT` are accepted.

## Downloads

| Tool | Arguments | Returns |
|---|---|---|
| `list_remote_datasets` | — | Every dataset in the bucket, and whether it exists locally |
| `find_gaps` | `datasets`, `from`, `to` | Missing days per table as date ranges, with download size |
| `sync_plan` | `dataset`, `from`, `to`, `force` | Dry run: files and GiB to download, whether it fits the cap |
| `sync_start` | `dataset`, `from`, `to`, `force` | Starts a background job (`tickers` needs no `from`) |
| `backfill_start` | `datasets`, `from`, `to` | Background jobs filling every gap in local tables |
| `sync_status` | `job_id` (optional) | Progress: files, bytes, rows, errors |
| `sync_cancel` | `job_id` | Cancels a job; finished days are kept |

Plans carry `outside_plan` and `access_note` when days were skipped because
the account's Massive plan can't read them (known after `doctor` with
`probe_access`).

## Health

| Tool | Arguments | Returns |
|---|---|---|
| `doctor` | `probe_access` | Status of config, keys, connectivity, data dir, disk, lake; per dataset whether the plan has full, limited (from a date) or no access |
| `verify_lake` | `deep` | Integrity issues (missing, unreadable, row mismatch, orphan, temp files) with a repair hint. Read-only |
