# MCP tools

All tools take structured JSON arguments and return structured JSON
(`structuredContent`, with a published output schema). Tabular results are
also returned as compact **CSV text**, which is what agents usually read —
about 40% fewer tokens than JSON rows. Errors are returned as tool errors the
agent can act on, e.g. *"unknown indicator `rsx`; did you mean: rsi"*.

## Data

| Tool | Arguments | Returns |
|---|---|---|
| `list_datasets` | — | Local tables: columns, rows, files, size, first/last date; tables that failed to load |
| `describe_table` | `table`, `sample_rows` (≤50) | Column names/types and sample rows from the latest date |
| `query` | `sql`, `max_rows`, `summary`, `export` | Rows (CSV text), or a per-column summary, or an exported file path |
| `get_bars` | `table`, `tickers`, `from`, `to`, `indicators`, `ohlcv`, `summary`, `max_rows` | OHLCV + indicators per ticker, plus the SQL used |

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

## Downloads

| Tool | Arguments | Returns |
|---|---|---|
| `list_remote_datasets` | — | Every dataset in the bucket, and whether it exists locally |
| `find_gaps` | `datasets`, `from`, `to` | Missing days per table as date ranges, with download size |
| `sync_plan` | `dataset`, `from`, `to`, `force` | Dry run: files and GiB to download, whether it fits the cap |
| `sync_start` | `dataset`, `from`, `to`, `force` | Starts a background job |
| `backfill_start` | `datasets`, `from`, `to` | Background jobs filling every gap in local tables |
| `sync_status` | `job_id` (optional) | Progress: files, bytes, rows, errors |
| `sync_cancel` | `job_id` | Cancels a job; finished days are kept |
