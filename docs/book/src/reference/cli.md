# CLI reference

<!-- Captured from `massive --help` / `massive <command> --help`. Regenerate with `make cli-docs`. -->

## massive

```text
CLI for downloading Massive market data and querying it with DataFusion

Usage: massive [OPTIONS] <COMMAND>

Commands:
  config      Show or edit configuration
  datasets    List datasets (local tables, known datasets, or remote bucket
              prefixes)
  sync        Download flat files for a dataset and date range into the lake
  backfill    Fill missing days and catch up local tables to today
  query       Run read-only SQL against the lake
  bars        OHLCV bars with indicators for one or more tickers
  indicators  List technical indicators (SQL window functions)
  market      Market overview for a day: gainers, losers, most active, unusual
              volume
  screen      Screen the whole market by indicator conditions
  analyze     Returns, volatility, drawdown, beta and correlation for tickers
  doctor      Check keys, connectivity, storage, lake and plan access
  prune       Free disk space: delete old days, tables, exports, leftovers
  verify      Check the lake's integrity (and --repair it)
  backup      Mirror the lake to a backup dir (e.g. external drive)
  restore     Restore the lake from a backup dir
  storage     Show or move the data dir (e.g. onto an external drive)
  mcp         Run the MCP server on stdio
  help        Print this message or the help of the given subcommand(s)

Options:
      --data-dir <DATA_DIR>  Override the lake directory (MASSIVE_DATA_DIR is
                             read via the config)
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -h, --help                 Print help
  -V, --version              Print version
```

## massive config

```text
Show or edit configuration

Usage: massive config [OPTIONS] <COMMAND>

Commands:
  show  Print the effective configuration (secrets masked)
  path  List config files in precedence order (last wins)
  init  Create ./massive.toml (overrides the user config)
  set   Set a key, e.g. `massive config set download.s3_jobs 16` ("" unsets)
  help  Print this message or the help of the given subcommand(s)

Options:
      --data-dir <DATA_DIR>  Override the lake directory (MASSIVE_DATA_DIR is
                             read via the config)
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -h, --help                 Print help
```

## massive datasets

```text
List datasets (local tables, known datasets, or remote bucket prefixes)

Usage: massive datasets [OPTIONS]

Options:
      --data-dir <DATA_DIR>  Override the lake directory (MASSIVE_DATA_DIR is
                             read via the config)
      --remote               List prefixes available in the remote flat-files
                             bucket
      --known                List the built-in dataset catalog
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -h, --help                 Print help
```

## massive sync

```text
Download flat files for a dataset and date range into the lake

Usage: massive sync [OPTIONS] --from <FROM> <DATASET>

Arguments:
  <DATASET>  Dataset table name (see `massive datasets --known`) or raw S3
             prefix

Options:
      --data-dir <DATA_DIR>
          Override the lake directory (MASSIVE_DATA_DIR is read via the config)
      --from <FROM>
          Start date (inclusive), YYYY-MM-DD
      --log <LOG>
          Log level filter (also RUST_LOG), e.g. `info`, `massive_core=debug`
          [default: warn]
      --to <TO>
          End date (inclusive), default today
      --dry-run
          Only show what would be downloaded
      --force
          Re-download days already present
  -y, --yes
          Don't ask for confirmation
      --jobs <JOBS>
          Concurrent downloads (default from config)
      --convert-jobs <CONVERT_JOBS>
          Concurrent conversions (default: CPU count)
  -h, --help
          Print help
```

## massive backfill

```text
Fill missing days and catch up local tables to today

Usage: massive backfill [OPTIONS] [DATASETS]...

Arguments:
  [DATASETS]...  Datasets to backfill (default: every local table)

Options:
      --data-dir <DATA_DIR>  Override the lake directory (MASSIVE_DATA_DIR is
                             read via the config)
      --from <FROM>          Start date (default: each table's first local date)
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
      --to <TO>              End date (default: today)
      --dry-run              Only report gaps; download nothing
  -y, --yes                  Don't ask for confirmation
      --jobs <JOBS>          Concurrent downloads (default: download.s3_jobs)
  -h, --help                 Print help
```

## massive query

```text
Run read-only SQL against the lake

Usage: massive query [OPTIONS] <SQL>

Arguments:
  <SQL>  SQL to run; reads stdin if `-`

Options:
      --data-dir <DATA_DIR>  Override the lake directory (MASSIVE_DATA_DIR is
                             read via the config)
  -f, --format <FORMAT>      Output format: table, csv, json [default: table]
  -l, --limit <LIMIT>        Max rows to print (0 = unlimited) [default: 100]
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -o, --out <OUT>            Write the full result to a file (.parquet, .csv,
                             .json) instead of printing
  -h, --help                 Print help
```

## massive bars

```text
OHLCV bars with indicators for one or more tickers

Usage: massive bars [OPTIONS] <TICKERS>...

Arguments:
  <TICKERS>...  Tickers, e.g. AAPL MSFT

Options:
      --data-dir <DATA_DIR>     Override the lake directory (MASSIVE_DATA_DIR is
                                read via the config)
  -t, --table <TABLE>           Aggregate table [default: stocks_day]
      --from <FROM>             
      --log <LOG>               Log level filter (also RUST_LOG), e.g. `info`,
                                `massive_core=debug` [default: warn]
      --to <TO>                 
  -i, --indicator <INDICATORS>  Indicator expressions, e.g. -i "rsi(close,14)"
                                -i "sma(close,50)"
  -f, --format <FORMAT>         [default: table]
  -l, --limit <LIMIT>           Max rows to print (0 = unlimited) [default: 0]
  -h, --help                    Print help
```

## massive indicators

```text
List technical indicators (SQL window functions)

Usage: massive indicators [OPTIONS] [NAME]

Arguments:
  [NAME]  Show details for one indicator (inputs, params, outputs, SQL)

Options:
      --data-dir <DATA_DIR>  Override the lake directory (MASSIVE_DATA_DIR is
                             read via the config)
  -g, --group <GROUP>        Filter by group (overlap, momentum, volatility,
                             volume, trend, statistic, price, cycle, operator,
                             candlestick)
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -s, --search <SEARCH>      Substring search on name or description
  -h, --help                 Print help
```

## massive market

```text
Market overview for a day: gainers, losers, most active, unusual volume

Usage: massive market [OPTIONS]

Options:
      --data-dir <DATA_DIR>
          Override the lake directory (MASSIVE_DATA_DIR is read via the config)
      --date <DATE>
          Day to report (default: latest in the table)
      --log <LOG>
          Log level filter (also RUST_LOG), e.g. `info`, `massive_core=debug`
          [default: warn]
  -t, --table <TABLE>
          Daily aggregate table [default: stocks_day]
  -n, --top <TOP>
          Rows per list [default: 10]
      --min-price <MIN_PRICE>
          Ignore tickers below this price [default: 1]
      --min-volume <MIN_VOLUME>
          Ignore tickers below this volume [default: 100000]
  -f, --format <FORMAT>
          [default: table]
  -h, --help
          Print help
```

## massive screen

```text
Screen the whole market by indicator conditions

Usage: massive screen [OPTIONS] <CONDITIONS>...

Arguments:
  <CONDITIONS>...  Conditions that must all hold, e.g. "rsi(close,14) < 30"
                   "close > sma(close,200)". Columns, indicators, numbers, + - *
                   /, comparisons, AND/OR/NOT

Options:
      --data-dir <DATA_DIR>
          Override the lake directory (MASSIVE_DATA_DIR is read via the config)
      --date <DATE>
          Day to screen (default: latest in the table)
      --log <LOG>
          Log level filter (also RUST_LOG), e.g. `info`, `massive_core=debug`
          [default: warn]
  -t, --table <TABLE>
          [default: stocks_day]
      --sort <SORT>
          Sort by a column or indicator, e.g. "rsi(close,14)"
      --desc
          Sort descending
  -n, --limit <LIMIT>
          Max rows [default: 50]
      --min-price <MIN_PRICE>
          [default: 1]
      --min-volume <MIN_VOLUME>
          [default: 100000]
  -f, --format <FORMAT>
          [default: table]
      --show-sql
          Print the generated SQL
  -h, --help
          Print help
```

## massive analyze

```text
Returns, volatility, drawdown, beta and correlation for tickers

Usage: massive analyze [OPTIONS] <TICKERS>...

Arguments:
  <TICKERS>...  Tickers, e.g. AAPL MSFT NVDA

Options:
      --data-dir <DATA_DIR>
          Override the lake directory (MASSIVE_DATA_DIR is read via the config)
      --from <FROM>
          
      --log <LOG>
          Log level filter (also RUST_LOG), e.g. `info`, `massive_core=debug`
          [default: warn]
      --to <TO>
          
  -t, --table <TABLE>
          Daily table to use [default: stocks_day]
      --benchmark <BENCHMARK>
          Benchmark for beta ("none" to skip) [default: SPY]
      --periods-per-year <PERIODS_PER_YEAR>
          Bars per year for annualizing (252 stocks, 365 crypto) [default: 252]
      --json
          Print the full result as JSON
  -h, --help
          Print help
```

## massive doctor

```text
Check keys, connectivity, storage, lake and plan access

Usage: massive doctor [OPTIONS]

Options:
      --access               Also check which datasets and date ranges your plan
                             can read (about 15 small requests per dataset); the
                             result is cached and used by sync
      --data-dir <DATA_DIR>  Override the lake directory (MASSIVE_DATA_DIR is
                             read via the config)
      --json                 Print the full report as JSON
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -h, --help                 Print help
```

## massive verify

```text
Check the lake's integrity (and --repair it)

Usage: massive verify [OPTIONS]

Options:
      --data-dir <DATA_DIR>  Override the lake directory (MASSIVE_DATA_DIR is
                             read via the config)
      --deep                 Read every Parquet footer (row counts, corruption).
                             Slower
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
      --repair               Re-download every day with a problem
  -y, --yes                  Don't ask before repairing
  -h, --help                 Print help
```

## massive prune

```text
Free disk space: delete old days, tables, exports, leftovers

Usage: massive prune [OPTIONS]

Options:
      --before <BEFORE>      Delete days before this date (YYYY-MM-DD)
      --data-dir <DATA_DIR>  Override the lake directory (MASSIVE_DATA_DIR is
                             read via the config)
      --keep <DAYS>          Keep only the last N days (calendar days, counted
                             from today)
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -t, --table <TABLE>        Limit --before/--keep to this table (repeatable;
                             default: all tables)
      --drop <TABLE>         Delete a whole table (repeatable)
      --orphans              Delete days on disk that the manifest doesn't know
                             (see `verify`)
      --exports              Delete query exports (the exports/ dir)
      --dry-run              Show what would be deleted, delete nothing
  -y, --yes                  Don't ask for confirmation
  -h, --help                 Print help
```

## massive backup

```text
Mirror the lake to a backup dir (e.g. external drive)

Usage: massive backup [OPTIONS] <DIR>

Arguments:
  <DIR>  Directory on the backup drive, e.g. /mnt/usb/massive or E:\massive

Options:
      --data-dir <DATA_DIR>  Override the lake directory (MASSIVE_DATA_DIR is
                             read via the config)
      --delete               Delete files at the target that are gone from the
                             source
      --exports              Include exported query results
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
      --dry-run              Show what would be copied
      --force                backup: allow --delete to remove more than half of
                             the target's files. restore: allow restoring into a
                             lake that already has data
  -h, --help                 Print help
```

## massive restore

```text
Restore the lake from a backup dir

Usage: massive restore [OPTIONS] <DIR>

Arguments:
  <DIR>  Directory on the backup drive, e.g. /mnt/usb/massive or E:\massive

Options:
      --data-dir <DATA_DIR>  Override the lake directory (MASSIVE_DATA_DIR is
                             read via the config)
      --delete               Delete files at the target that are gone from the
                             source
      --exports              Include exported query results
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
      --dry-run              Show what would be copied
      --force                backup: allow --delete to remove more than half of
                             the target's files. restore: allow restoring into a
                             lake that already has data
  -h, --help                 Print help
```

## massive storage

```text
Show or move the data dir (e.g. onto an external drive)

Usage: massive storage [OPTIONS] <COMMAND>

Commands:
  show  Show the data dir, its size and whether it is available
  move  Copy the lake to DIR, verify it, and make DIR the data dir
  help  Print this message or the help of the given subcommand(s)

Options:
      --data-dir <DATA_DIR>  Override the lake directory (MASSIVE_DATA_DIR is
                             read via the config)
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -h, --help                 Print help
```

## massive mcp

```text
Run the MCP server on stdio

Usage: massive mcp [OPTIONS]

Options:
      --data-dir <DATA_DIR>  Override the lake directory (MASSIVE_DATA_DIR is
                             read via the config)
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -h, --help                 Print help
```

## massive config set

```text
Set a key, e.g. `massive config set download.s3_jobs 16` ("" unsets)

Usage: massive config set [OPTIONS] <KEY> <VALUE>

Arguments:
  <KEY>    Dotted key, e.g. `s3_access_key` or `download.s3_jobs`
  <VALUE>  

Options:
      --data-dir <DATA_DIR>  Override the lake directory (MASSIVE_DATA_DIR is
                             read via the config)
      --local                Write to ./massive.toml (default: local if it
                             exists)
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
      --user                 Write to the user config
  -h, --help                 Print help
```

## massive storage move

```text
Copy the lake to DIR, verify it, and make DIR the data dir

Usage: massive storage move [OPTIONS] <DIR>

Arguments:
  <DIR>  New data dir, e.g. /mnt/external/massive

Options:
      --data-dir <DATA_DIR>  Override the lake directory (MASSIVE_DATA_DIR is
                             read via the config)
      --local                Write the new data_dir to ./massive.toml instead of
                             the default
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -h, --help                 Print help
```
