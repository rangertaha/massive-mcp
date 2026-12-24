# Using the CLI

Task-oriented recipes. Every command prints its options with `--help`; the
full text is in the [CLI reference](../reference/cli.md).

## Conventions

- **Output goes to stdout, logs and progress to stderr** — pipe results
  safely: `massive query -f csv "…" > out.csv`.
- **Exit code** is `0` on success and `1` on any error (a failed query, a day
  that failed to download), so scripts can check it.
- **Global options**: `--data-dir <dir>` (use another lake for one command),
  `--log debug` (or `RUST_LOG=massive_core=debug`) for detailed logs.
- `query` prints at most 100 rows by default (`-l 0` for all, `-l N` for N);
  a note on stderr says when rows were cut off.
- Output fits 80-column terminals; wide query results are best viewed with
  `-f csv` or exported.

## First-time setup

```sh
massive config set --user s3_access_key  YOUR_ACCESS_KEY_ID
massive config set --user s3_secret_key  YOUR_SECRET_ACCESS_KEY
massive config set --user api_key        YOUR_API_KEY
massive doctor --access                   # keys, disk, lake, and what your plan includes
```

`doctor` prints one line per check (`[ ok ]`, `[warn]`, `[FAIL]`) and exits
non-zero if any check fails. `--access` probes every dataset (about 10
seconds) and caches which datasets and history your plan can read; `sync` and
`backfill` then skip days outside the plan instead of failing on them.

## Build up history

```sh
massive sync stocks_day    --from 2022-01-01 --dry-run   # how much?
massive sync stocks_day    --from 2022-01-01             # daily bars
massive sync stocks_minute --from 2025-06-01 --jobs 16   # minute bars, more parallel
massive datasets                                         # coverage per table
```

## Stay current (daily)

```sh
massive backfill            # fills holes and catches every table up to today
```

Schedule it after Massive publishes (about 11:00 ET):

```sh
# crontab -e   (12:00 New York time, Monday-Friday)
CRON_TZ=America/New_York
0 12 * * 1-5  /usr/local/bin/massive backfill -y >> ~/massive-backfill.log 2>&1
```

On Windows, create a Task Scheduler task running `massive.exe backfill -y`.

## Explore

```sh
massive query "DESCRIBE stocks_day"
massive query "SELECT max(date) FROM stocks_day"
massive query -f csv -l 0 "SELECT DISTINCT ticker FROM stocks_day WHERE date = DATE '2026-11-25'" | tail -n +2 | wc -l
```

## Market overview

```sh
massive market                    # latest day in stocks_day
massive market --date 2026-11-25 -n 5 --min-volume 1e6
massive market -t crypto_day --min-price 0
```

Four lists: top gainers and losers (change vs the previous close), most
active (dollar volume) and unusual volume (volume ÷ its prior 20-day
average). `--min-price` (default 1) and `--min-volume` (default 100 000)
leave out penny stocks and illiquid names.

## Screens

```sh
# oversold names in an uptrend, most oversold first
massive screen "rsi(close,14) < 30" "close > sma(close,200)" --sort "rsi(close,14)"

# MACD crossing up with heavy volume, on a given day
massive screen "macd_histogram(close) > 0" "volume > 2 * 1e6" --date 2026-11-25

# see the SQL it runs (to adapt with `massive query`)
massive screen "cci(high,low,close,20) < -100" --show-sql
```

Every condition must hold. A condition may use the table's columns,
indicator calls (see `massive indicators`), numbers, `+ - * /`, comparisons
and `AND`/`OR`/`NOT`. Each indicator adds a column to the output. Indicators
warm up on enough earlier history automatically (about twice the longest
period), so the dates you need must be in the lake.

For anything else, write SQL: `massive query - < screens/oversold.sql`.

## Compare tickers

```sh
massive analyze AAPL MSFT NVDA --from 2025-01-01
massive analyze X:BTC-USD X:ETH-USD -t crypto_day --periods-per-year 365 --benchmark none
massive analyze AAPL --json       # every statistic, machine-readable
```

Per ticker: total and annualized return, annualized volatility, Sharpe
(zero risk-free rate), maximum drawdown, and beta against `--benchmark`
(default `SPY`, which must be in the same table). Two or more tickers also
get a correlation matrix of daily returns. Prices are unadjusted, so a
split shows up as a huge one-day move; `analyze` flags such days in a note.

## Charts and research

```sh
# bars + indicators for a few tickers
massive bars AAPL MSFT NVDA --from 2026-06-01 \
  -i "rsi(close,14)" -i "macd(close)" -i "bbands(close,20)" -f csv > tech.csv

# minute bars for one day
massive bars AAPL -t stocks_minute --from 2026-11-24 --to 2026-11-24 \
  -i "vwap(high,low,close,volume)" -f csv > aapl_intraday.csv
```

## Export for other tools

```sh
massive query -o aapl.parquet "SELECT * FROM stocks_day WHERE ticker = 'AAPL'"
massive query -o week.csv     "SELECT * FROM stocks_minute WHERE date >= DATE '2026-11-17'"
```

Or point Polars/DuckDB at the lake directly — see
[Querying with SQL](querying.md#other-tools).

## Indicators

```sh
massive indicators -g volatility        # browse a group
massive indicators -s "moving average"  # search
massive indicators supertrend           # inputs, params, outputs, SQL
```

## Check the lake

```sh
massive verify            # fast: every recorded day has its files
massive verify --deep     # also read every Parquet footer and compare row counts
massive verify --repair   # re-download missing or damaged days, delete leftover uploads
```

`verify` reports days that are in the manifest without files, unreadable
(corrupt or truncated) files, row-count mismatches, partitions the manifest
doesn't know (orphans), and leftovers of interrupted runs in `tmp/`. It exits
non-zero when it finds a problem. Run it after copying a lake by hand or
after a disk scare.

## Free disk space

```sh
massive prune                          # leftovers of interrupted runs only
massive prune --keep 730 --dry-run     # what keeping two years would free
massive prune --before 2024-01-01 -t stocks_minute
massive prune --drop options_minute    # delete a whole table
massive prune --exports --orphans      # query exports, untracked days
```

`prune` always shows what it will delete and asks first (`-y` skips the
question, `--dry-run` only shows). Without flags it removes only temp
leftovers older than an hour, never a running sync's files. Pruned days are
removed from the manifest too, so `backfill` won't download them again; it
only fills holes after a table's first local day.

## Manage storage

```sh
massive storage show
massive storage move /mnt/big/massive    # move the lake, switch config
massive backup /media/usb/massive        # incremental backup
```

## Use a separate lake per project

```sh
mkdir -p research && cd research
massive config init                      # creates ./massive.toml
massive config set data_dir ./data && mkdir -p data
massive sync crypto_day --from 2024-01-01   # lands in ./data, keys from your user config
```
