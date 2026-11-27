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
massive datasets --remote | head          # proves the keys work
```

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

## Screens

```sh
# biggest gainers on a day
massive query "SELECT ticker, round(100 * (close / open - 1), 2) AS pct
               FROM stocks_day WHERE date = DATE '2026-11-25' AND volume > 1e6
               ORDER BY pct DESC LIMIT 10"

# oversold large caps: RSI(14) < 30 on the latest day
massive query "SELECT ticker, close, rsi FROM (
                 SELECT ticker, date, close, volume,
                        rsi(close, 14) OVER (PARTITION BY ticker ORDER BY window_start) AS rsi
                 FROM stocks_day WHERE date >= DATE '2026-06-01')
               WHERE date = DATE '2026-11-25' AND rsi < 30 AND volume > 5e6
               ORDER BY rsi"
```

Keep long queries in files: `massive query - < screens/oversold.sql`.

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
