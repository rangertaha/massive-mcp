# massive — design

A single Rust binary that downloads market data from [Massive](https://massive.com)
(formerly Polygon.io) into a local, Hive-partitioned Parquet lake and queries it
with Apache DataFusion — from the CLI or as an MCP server for LLM agents.

Targets: **Linux, macOS and Windows** (x86_64 and arm64; Windows x86_64).

## Decisions

| Topic | Decision |
|---|---|
| Language / engine | Rust, `datafusion`, `rmcp` (MCP SDK), `object_store` (S3), `reqwest` + rustls |
| Data sources | Flat Files (S3, bulk history) + REST (reference data, splits, dividends, gap fill) |
| Asset classes | All: stocks, options, crypto, forex, indices, futures |
| Granularity | Day aggs, minute aggs, trades, quotes |
| Download scope | Explicit dataset + date range per sync, full files (no ticker filter) |
| Storage | Hive-partitioned Parquet, zstd, sorted by `(ticker, ts)` |
| Concurrency | Per-source limits: S3 fetches, REST token bucket, CPU conversion pool |
| Indicators | tamcp catalog ported to pure Rust (307); one DataFusion UDWF per output; builder for safe SQL; see INDICATORS.md |
| Adjustments | Store raw; splits/dividends from REST; adjust at query time |
| MCP transport | stdio |
| MCP tools | structured JSON in/out (output schemas), resources for agent context, SQL, bars+indicators, gap detection, async downloads/backfill (guarded) |
| Packaging | One binary `massive` (`sync`, `query`, `mcp`, ...) in a cargo workspace |
| Config | Layered: defaults < user config < `./massive.toml` < env; auto-created on first run; `config set` edits one key, keeps comments |
| Data dir | Platform data dir, overridable; may live on an external drive (refuses to run if unmounted) |
| Backup | `backup` / `restore` incremental mirror; `storage move` copy + verify + switch |
| Performance | sorted files + declared sort order, bloom filter on ticker, page index, filter pushdown, mimalloc, LTO |
| Polars | Not embedded (see below); lake is directly readable by Polars/DuckDB |
| CLI output | Fits 80-column terminals |
| Query limits | Row cap (default 1000) + spill to file, 60s timeout, memory pool limit |
| Delivery | Vertical slice first |

## Massive endpoints (verified 2026-11 against docs)

- Flat Files: S3-compatible, endpoint `https://files.massive.com`, bucket `flatfiles`,
  SigV4, keys from dashboard. Key layout: `<prefix>/YYYY/MM/YYYY-MM-DD.csv.gz`.
  - `us_stocks_sip/{day_aggs_v1,minute_aggs_v1,trades_v1,quotes_v1}`
  - `us_options_opra/{day_aggs_v1,minute_aggs_v1,trades_v1,quotes_v1}`
  - `global_crypto/…`, `global_forex/…`, `us_indices/…`, futures: **discover via ListObjects**
    (`massive datasets --remote`) rather than hardcode.
  - New day available ~11:00 ET next day.
- REST: `https://api.massive.com`, `Authorization: Bearer <key>`.
  - `/v3/reference/tickers`, `/stocks/v1/splits`, `/stocks/v1/dividends`.
- Timestamps: docs conflict (seconds vs nanoseconds). Samples suggest ns. The converter
  **detects the unit by magnitude** per file and normalises to `Timestamp(ns, UTC)`.

## Layout

```
crates/
  massive-core/     config, catalog, flat-file + REST clients, ingest, lake, query engine
  massive-ta/       core primitives, indicators/<group>.rs, registry, sql (UDWFs), builder
  massive-mcp/      rmcp server (tools)
  massive-cli/      clap binary `massive`
```

### Lake

```
<data_dir>/
  lake/<table>/year=YYYY/month=MM/date=YYYY-MM-DD/part-NNNNN.parquet
  ref/tickers.parquet, ref/splits.parquet, ref/dividends.parquet
  state/manifest.json     # per-file: s3 etag, size, rows, converted_at
  jobs/                   # MCP async job logs
  exports/                # spilled query results
```

Each table dir also holds `_table.json` (`prefix`, `sorted_by`). The engine
declares that order to DataFusion so `PARTITION BY ticker ORDER BY window_start`
needs no full re-sort.

Writes go to `*.parquet.tmp` then atomic rename (works on Windows when the target
does not exist; on re-sync we remove-then-rename). Resumable: a day is skipped if the
manifest etag matches.

Each dataset is registered in DataFusion as a `ListingTable` with partition columns
`year, month, date`, so `WHERE date >= '2025-01-01'` prunes files. Table names:
`stocks_day`, `stocks_minute`, `stocks_trades`, `stocks_quotes`, `options_day`, ...

### Ingest pipeline

```
plan    list S3 keys in range, diff manifest (etag/size + partition exists)
per file (up to s3_jobs at once), holding CPU slots = clamp(size/256MiB, 1, convert_jobs):
  S3 GET stream (resumes with Range + If-Match on errors)
    -> gunzip (zlib-rs) -> chunker (4 MiB, cut at '\n')
    -> N parser threads (CSV -> Arrow; schema by header name; ts units from sample)
    -> writer thread (re-order; sortedness check; part-NNNNN.parquet <= 32M rows)
  staging dir in tmp/ -> atomic swap into the partition dir
  -> _table.json + manifest under a cross-process file lock
```
Aggregates are sorted by (ticker, ts) in memory (small). Trades/quotes keep
file order; if that order is already (ticker, ts) it is detected for free and
declared to the engine. No temp CSV is ever written, so disk use is the
Parquet output only.

REST client: token bucket (plan-configurable req/s), retries with jittered backoff on
429/5xx, cursor pagination via `next_url`.

### Indicators (`massive-ta`)

- `core.rs`: O(n) primitives (rolling sum/extrema/variance, EMA/RMA, ATR, linreg).
- `indicators/<group>.rs`: plain `fn(&[&[f64]], &[f64]) -> Vec<f64>` per indicator
  plus one `ind!` registry line. No dependencies without the `sql` feature.
- `sql.rs`: one generic `WindowUDFImpl` instantiated per indicator output.
  Names colliding with DataFusion built-ins get `ta_` (e.g. `ta_max`); every
  function also has a `ta_` alias.
- `builder.rs`: validated construction of calls (only identifiers, numbers and
  arithmetic in inputs) used by the CLI, `BarsQuery` and the MCP tools.

### Adjustments (planned)

Prices are unadjusted. Planned: splits/dividends from the REST API into
`ref/` tables, and adjusted views (`stocks_day_adj`, …) that multiply OHLC by
a cumulative factor (volume by the inverse).

### MCP tools (stdio)

20 tools in five groups, all with structured JSON input/output and published
output schemas; tabular results are also returned as compact CSV text.

| Group | Tools |
|---|---|
| data | `list_datasets`, `describe_table`, `query` (rows / `summary` / `export`), `get_bars` |
| indicators | `list_indicators`, `describe_indicator`, `build_indicator_sql`, `compute_indicator` |
| insights | `market_overview`, `screen`, `analyze_tickers` |
| downloads | `list_remote_datasets`, `find_gaps`, `sync_plan`, `sync_start`, `backfill_start`, `sync_status`, `sync_cancel` |
| health | `doctor` (setup, connectivity, plan access), `verify_lake` |

Agent context: server instructions with a live snapshot (tables, date
ranges, plan access, download guards), resources `massive://guide`,
`massive://schema`, `massive://indicators`, `massive://access`, the template
`massive://table/{name}`, and prompts `market_brief`, `research_tickers`,
`data_health`. Tools carry annotations (read-only / open-world hints);
results carry `warnings` / `next_steps`. Guards: read-only SQL, row cap,
timeouts, `mcp.allow_sync`, `mcp.max_sync_gb` (across running jobs),
`mcp.sync_allowlist`, `mcp.allow_tick_data`. Details: docs site → MCP → Tools.

### CLI

```
massive config show|path|init|set
massive datasets [--known | --remote]
massive sync <dataset> --from D [--to D] [--dry-run] [--force] [--jobs N]
massive backfill [datasets…] [--from D] [--to D] [--dry-run]
massive query "<sql>" [-f table|csv|json] [-l N] [-o file]
massive bars <tickers…> [-t table] [-i "rsi(close,14)"]…
massive indicators [name] [-g group] [-s text]
massive market [--date D] [-n N];  massive screen "<cond>"… [--sort E]
massive analyze <tickers…> [--from D] [--benchmark SPY]
massive doctor [--access];  massive verify [--deep] [--repair]
massive prune [--before D | --keep N] [-t T] [--drop T] [--exports] [--orphans]
massive backup|restore <dir>;  massive storage show|move <dir>
massive mcp
```

Full reference: docs site → Reference → CLI (generated from `--help`).

## Why not Polars inside the binary

DataFusion already is the engine. Embedding Polars too would mean two Arrow
implementations (polars-arrow vs arrow-rs) with conversion at every boundary,
a much larger build, and a second SQL dialect. Instead the lake is standard
Hive-partitioned Parquet that Polars reads natively (`pl.scan_parquet(...,
hive_partitioning=True)`). Revisit if a Polars-only feature is needed.

## Live data (WebSocket worker) — planned

`massive stream <cluster> <channels...>` (and an MCP `stream_*` control) runs a
long-lived worker:

```
wss://socket.massive.com/<stocks|options|crypto|forex|indices>
  auth -> subscribe (T.*, Q.AAPL, AM.*, ...)
  -> decode JSON events into Arrow builders per channel
  -> flush every N seconds / M rows to
     lake/<table>_live/year=/month=/date=/part-<epoch>-<seq>.parquet
  -> nightly: compact small parts into one sorted file per day, and drop live
     days once the official flat file for that day has been synced
```

- Same lake, same engine: live tables are just more listing tables; a view
  `UNION ALL`s history and live for "up to now" queries.
- An in-memory `MemTable` ring buffer (last few minutes) can be registered
  for sub-flush-interval freshness when the worker runs inside `massive mcp`.
- Reconnect with backoff; gaps are recorded so a REST backfill can fill them.

## Status and roadmap

Done:
- Flat Files ingest for every asset class and granularity: streaming,
  resumable, parallel, part files, sortedness detection, concurrency-safe
  manifest, backfill and gap detection.
- DataFusion engine with partition pruning, declared sort order, bloom
  filters; read-only SQL with limits.
- 307 indicators (tamcp catalog), SQL window functions, validated builder.
- MCP server (20 tools, resources, guarded background jobs).
- Backup/restore/storage move; layered config; Linux/macOS/Windows releases;
  docs site; unit tests in CI, end-to-end tests on real data locally.

Next:
1. `massive doctor`: credentials, connectivity, disk space, and which
   datasets/date ranges the account's plan can access; plan-aware sync.
2. REST API: reference data, splits/dividends, adjusted views, intraday
   (today) bars.
3. Query scaling: bounded indicator warm-up in `get_bars`, compaction of daily
   tables into yearly files, single computation for multi-output indicators.
4. WebSocket live worker + compaction (see above).
