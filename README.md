# massive

Download market data from [Massive](https://massive.com) (formerly Polygon.io)
into a local Parquet lake and query it at full speed with
[Apache DataFusion](https://datafusion.apache.org) — from a CLI, or from LLM
agents over MCP.

- **Bulk history** from Massive Flat Files (S3): streamed straight into
  Parquet (no temp CSV files), parsed on all cores, resumable after network
  drops — including multi-GB trades/quotes days.
- **Hive-partitioned Parquet** (zstd, sorted, bloom filters, page index).
- **307 technical indicators** (the [tamcp](https://github.com/rangertaha/tamcp)
  catalog, ported to Rust) as SQL window functions:
  `rsi(close, 14) OVER (PARTITION BY ticker ORDER BY window_start)`.
  See [docs/INDICATORS.md](docs/INDICATORS.md).
- **Backfill**: detect and fill missing days, catch tables up to today.
- **MCP server** (stdio) with structured JSON input/output, agent context
  resources, SQL, bars + indicators, and guarded background downloads.
- **External drives**: run the lake from one, back it up to one.
- Linux, macOS and Windows. One binary: `massive`.

**Documentation: https://rangertaha.github.io/massive-mcp/**

## Install

```sh
cargo install --path crates/massive-cli     # needs Rust 1.95 (rust-toolchain.toml)
```

## Configure

The first run creates a commented user config. Add your keys from
<https://massive.com/dashboard/keys>:

```sh
massive config set --user s3_access_key  YOUR_S3_ACCESS_KEY
massive config set --user s3_secret_key  YOUR_S3_SECRET_KEY
massive config set --user api_key        YOUR_REST_API_KEY
```

Configs are layered; each layer overrides only the keys it sets:

| Priority | Source |
|---|---|
| 1 (low) | built-in defaults |
| 2 | user: `~/.config/massive/config.toml` (Linux), `~/Library/Application Support/massive/config.toml` (macOS), `%APPDATA%\massive\config.toml` (Windows) |
| 3 | local: `./massive.toml` (create with `massive config init`) |
| 4 (high) | env: `MASSIVE_API_KEY`, `MASSIVE_S3_ACCESS_KEY`, `MASSIVE_S3_SECRET_KEY`, `MASSIVE_DATA_DIR` |

`MASSIVE_CONFIG=<file>` replaces layers 2–3. `massive config path` shows the
active files; `massive config show` the merged result (secrets masked).

## Use

```sh
massive datasets --known                     # built-in catalog
massive datasets --remote                    # everything in the bucket
massive sync stocks_day --from 2020-01-01 --dry-run
massive sync stocks_day --from 2020-01-01
massive sync stocks_minute --from 2025-01-01 --jobs 16
massive datasets                             # local tables + coverage
massive backfill --dry-run                   # missing days per local table
massive backfill                             # fill holes, catch up to today

massive query "SELECT ticker, count(*) FROM stocks_day
               WHERE date >= DATE '2025-01-01' GROUP BY 1 ORDER BY 2 DESC LIMIT 10"
massive query -o aapl.parquet "SELECT * FROM stocks_minute WHERE ticker='AAPL'"
massive bars AAPL MSFT --from 2025-06-01 -i "rsi(close,14)" -i "bbands(close,20)"
massive indicators -g momentum               # catalog (by group / -s search)
massive indicators stochrsi                  # inputs, params, outputs, SQL
```

Concurrency: `download.s3_jobs` files in flight (default 8; `--jobs` per run)
and `download.convert_jobs` CPU slots (default: CPU count). Each file takes
slots by size (one per ~256 MiB compressed), so a 13 GiB quotes day uses all
cores while many small daily files run side by side. Big days are written as
several `part-NNNNN.parquet` files (≤32M rows each) so queries read them in
parallel:

```sh
massive config set download.s3_jobs 16
massive config set download.s3_jobs ""       # empty value = unset (default)
```

Several `massive` processes (CLI, MCP server, jobs) can sync into the same lake
at once: the manifest is updated under a cross-process file lock.

Always filter on `date` — it is the partition column, so DataFusion skips
whole files. Timestamps are UTC `Timestamp(ns)`. Prices are unadjusted.

### External drives

```sh
massive storage move /mnt/usb/massive        # copy, verify, switch data_dir
massive backup  /media/backup/massive        # incremental mirror
massive backup  E:\massive --delete          # also prune removed files
massive restore /media/backup/massive
massive storage show
```

An explicitly configured data dir (`data_dir`, `MASSIVE_DATA_DIR`,
`--data-dir`) is never created implicitly: if the drive is not mounted,
commands fail instead of writing into the empty mount point on the wrong disk.
Create a new one with `mkdir`, or use `storage move`. `backup` refuses to
mirror a directory that is not a lake, and `--delete` refuses to remove more
than half of the backup unless `--force` is given.

## MCP (Claude Code / Claude Desktop)

```sh
claude mcp add massive -- massive mcp
```

Every tool takes structured JSON and returns structured JSON with a published
output schema; errors come back as tool errors the agent can act on
(e.g. "unknown indicator `rsx`; did you mean: rsi").

| Group | Tools |
|---|---|
| data | `list_datasets`, `describe_table`, `query`, `get_bars` |
| indicators | `list_indicators`, `describe_indicator`, `build_indicator_sql`, `compute_indicator` |
| download | `list_remote_datasets`, `find_gaps`, `sync_plan`, `sync_start`, `backfill_start`, `sync_status`, `sync_cancel` |

Agent context: short server instructions plus resources `massive://guide`
(conventions, examples), `massive://schema` (live tables) and
`massive://indicators` (catalog).

Example `get_bars` call:

```json
{"table": "stocks_day", "tickers": ["AAPL"], "from": "2025-01-01",
 "indicators": [{"name": "rsi", "params": {"period": 14}},
                {"name": "bbands", "params": {"period": 20}, "outputs": ["upper", "lower"]},
                {"name": "supertrend"}]}
```

Agent downloads are guarded by config: `mcp.allow_sync`, `mcp.max_sync_gb`
(default 50, counted across running jobs), `mcp.sync_allowlist`, and
`mcp.allow_tick_data` (default false: trades/quotes are GBs per day).

Token-efficient output: tabular tools return CSV as text (about 40% fewer
tokens than JSON rows) and the typed JSON as `structuredContent`. Results are
capped at `query.max_rows` (default 200). `summary: true` on `query` /
`get_bars` returns min/max/mean/last per column (per ticker for `get_bars`)
over all rows instead — e.g. ~460 tokens for a week of minute bars of three
tickers with three indicators. `export` writes full results to a file.

## Reading the lake from other tools

The lake is plain Hive-partitioned Parquet, so Polars, DuckDB, pandas and
Spark read it directly:

```python
import polars as pl
df = pl.scan_parquet("~/.local/share/massive/lake/stocks_day/**/*.parquet",  # see `massive storage show`
                     hive_partitioning=True)
df.filter(pl.col("ticker") == "AAPL").collect()
```

## Releasing

Bump `version` in the root `Cargo.toml`, commit, then tag:

```sh
git tag v0.1.0 && git push origin v0.1.0
```

`.github/workflows/release.yml` checks the tag matches the version, runs
clippy and tests, builds `massive` for `x86_64-unknown-linux-gnu`,
`aarch64-unknown-linux-gnu`, `x86_64-pc-windows-msvc`, `aarch64-apple-darwin`
and `x86_64-apple-darwin` (macOS 11+), smoke-tests each
binary, and publishes a GitHub release with `.tar.gz` / `.zip` archives and
`SHA256SUMS.txt`. Tags like `v0.2.0-rc.1` become pre-releases. Re-run for an
existing tag from the Actions tab (workflow_dispatch).

## Layout

```
crates/
  massive-core/   config, catalog, flat files, convert, lake, sync, engine, backup
  massive-ta/     307 indicators (pure Rust), registry, SQL UDWFs, builder
  massive-mcp/    MCP server, one module per tool group
  massive-cli/    the `massive` binary, one module per subcommand
docs/DESIGN.md    decisions and roadmap
```

Add an indicator: see [docs/INDICATORS.md](docs/INDICATORS.md#adding-an-indicator).

## License

GPL-3.0-or-later
