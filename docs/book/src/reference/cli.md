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
  polars      Load a query result into Polars and run Polars SQL on it
  bars        OHLCV bars with indicators for one or more tickers
  tickers     Find a ticker by symbol or company, fund, coin or index name
  indicators  List technical indicators (SQL window functions)
  market      Market overview for a day: gainers, losers, most active, unusual
              volume
  screen      Screen the whole market by indicator conditions
  analyze     Returns, volatility, drawdown, beta and correlation for tickers
  model       Train, list, show, run and delete models (regression, trees,
              neural networks)
  functions   SQL functions for statistics, time series, matrices, 3D, text and
              models
  doctor      Check keys, connectivity, storage, lake and plan access
  prune       Free disk space: delete old days, tables, exports, leftovers
  verify      Check the lake's integrity (and --repair it)
  export      Copy tables (or a date range) to a folder, e.g. an external drive
  backup      Mirror the lake to a backup dir (e.g. external drive)
  restore     Restore the lake from a backup dir
  storage     Show, switch, move (e.g. onto an external drive) or push the lake
              to cloud storage
  live        Live WebSocket feeds into the lake (run, status, systemd service)
  mcp         Run the MCP server on stdio
  help        Print this message or the help of the given subcommand(s)

Options:
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -h, --help                 Print help
  -V, --version              Print version

Examples:
  massive datasets                          what is in the lake
  massive tickers nvidia                    find a symbol by name
  massive bars AAPL --from 6m -i "rsi(close,14)"
  massive screen "rsi(close,14) < 30"
  massive backfill                          catch up to today
  massive export /mnt/usb/lake --use        copy to a drive and use it

Dates are YYYY-MM-DD, today, yesterday, or an age such as 30d, 6m, 1y.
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
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -h, --help                 Print help
```

## massive datasets

```text
List datasets (local tables, known datasets, or remote bucket prefixes)

Usage: massive datasets [OPTIONS]

Options:
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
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

Usage: massive sync [OPTIONS] <DATASET>

Arguments:
  <DATASET>  Dataset table name (see `massive datasets --known`) or raw S3
             prefix

Options:
      --data-dir <DATA_DIR>
          Use the lake in this folder, e.g. on an external drive, instead of the
          configured one (also MASSIVE_DATA_DIR)
      --from <FROM>
          Start date (inclusive), YYYY-MM-DD. Not needed for `tickers`, which
          has no history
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
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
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
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
  -f, --format <FORMAT>      table (fits 80 columns, numbers rounded); csv, json
                             or arrow (exact) [default: table]
  -l, --limit <LIMIT>        Max rows to print (0 = unlimited) [default: 100]
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -o, --out <OUT>            Write the full result to a file (.parquet, .csv,
                             .json) instead of printing
  -h, --help                 Print help
```

## massive polars

```text
Load a query result into Polars and run Polars SQL on it

Usage: massive polars [OPTIONS] <LAKE_SQL> <SQL>

Arguments:
  <LAKE_SQL>  Query on the lake; its result is loaded into memory
  <SQL>       Polars SQL on that result, the table `lake`

Options:
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
  -f, --format <FORMAT>      [default: table]
  -l, --limit <LIMIT>        Max rows to print (0 = unlimited) [default: 100]
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -h, --help                 Print help

Example:
  massive polars "SELECT ticker, close FROM stocks_day
      WHERE date = DATE '2026-12-01'" \
    "SELECT COUNT(*) AS n, AVG(close) AS mean FROM lake"
From Python: massive query -f arrow --limit 0 "..." gives a stream for
polars.read_ipc_stream().
```

## massive bars

```text
OHLCV bars with indicators for one or more tickers

Usage: massive bars [OPTIONS] <TICKERS>...

Arguments:
  <TICKERS>...  Tickers, e.g. AAPL MSFT

Options:
      --data-dir <DATA_DIR>     Use the lake in this folder, e.g. on an external
                                drive, instead of the configured one (also
                                MASSIVE_DATA_DIR)
  -t, --table <TABLE>           Aggregate table [default: stocks_day]
      --from <FROM>             First day: YYYY-MM-DD, or an age such as 30d,
                                6m, 1y. Without --from and --to: the latest 60
                                days (minute tables: the latest day)
      --log <LOG>               Log level filter (also RUST_LOG), e.g. `info`,
                                `massive_core=debug` [default: warn]
      --to <TO>                 Last day
  -i, --indicator <INDICATORS>  Indicator expressions, e.g. -i "rsi(close,14)"
                                -i "sma(close,50)"
  -f, --format <FORMAT>         [default: table]
  -l, --limit <LIMIT>           Max rows to print (0 = unlimited) [default: 0]
  -h, --help                    Print help
```

## massive tickers

```text
Find a ticker by symbol or company, fund, coin or index name

Usage: massive tickers [OPTIONS] <QUERY>...

Arguments:
  <QUERY>...  Symbol or words from the name

Options:
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
  -m, --market <MARKET>      Only stocks (includes ETFs), crypto, fx or indices
      --delisted             Also show delisted tickers
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -f, --format <FORMAT>      [default: table]
  -n, --limit <LIMIT>        Max rows [default: 20]
  -h, --help                 Print help

Examples:
  massive tickers nvidia
  massive tickers gold etf
  massive tickers bitcoin --market crypto
```

## massive functions

```text
SQL functions for statistics, time series, matrices, 3D, text and models

Usage: massive functions [OPTIONS] [WORD]

Arguments:
  [WORD]  Only functions whose name, group or description has this word

Options:
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -h, --help                 Print help
```

## massive model

```text
Train, list, show, run and delete models (regression, trees, neural networks)

Usage: massive model [OPTIONS] <COMMAND>

Commands:
  train    Train a model on a query and save it
  list     List saved models
  show     Show one model: features, metrics and training query
  predict  Run a model on every row of a query
  delete   Delete a model
  help     Print this message or the help of the given subcommand(s)

Options:
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -h, --help                 Print help
```

## massive model train

```text
Train a model on a query and save it

Usage: massive model train [OPTIONS] <NAME> <SQL>

Arguments:
  <NAME>  Name to save it under: a-z, 0-9, _ and -
  <SQL>   One SELECT with a date column, the features and the target

Options:
      --data-dir <DATA_DIR>
          Use the lake in this folder, e.g. on an external drive, instead of the
          configured one (also MASSIVE_DATA_DIR)
  -k, --kind <KIND>
          linear, logistic, boost, neural or kmeans [default: linear]
      --log <LOG>
          Log level filter (also RUST_LOG), e.g. `info`, `massive_core=debug`
          [default: warn]
  -t, --target <TARGET>
          Column to predict (not for kmeans)
  -f, --features <FEATURES>
          Feature columns, comma-separated [default: every other number]
      --regression
          Predict a value even if the target is only 0 and 1
      --test-share <TEST_SHARE>
          Share of the days, at the end, kept for testing [default: 0.2]
      --gap-days <GAP_DAYS>
          Days left out between training and test: at least the days the target
          looks ahead [default: 1]
      --lambda <LAMBDA>
          Penalty on large weights [default: 0.001]
      --learning-rate <LEARNING_RATE>
          Step size (boost, neural) [default: 0.1 and 0.003]
      --epochs <EPOCHS>
          Passes over the data (neural) [default: 50]
      --hidden <HIDDEN>
          Neurons per hidden layer (neural) [default: 16,8]
      --trees <TREES>
          Number of trees (boost) [default: 100]
      --depth <DEPTH>
          Depth of a tree (boost) [default: 3]
      --clusters <CLUSTERS>
          Number of clusters (kmeans) [default: 4]
      --seed <SEED>
          Same seed, same model [default: 1]
      --replace
          Overwrite a model of the same name
  -h, --help
          Print help

Example: will SPY rise tomorrow?
  massive model train spy-up --kind boost --target up "
    SELECT * FROM (SELECT date, rsi(close, 14) OVER w AS rsi,
      roc(close, 5) OVER w AS roc5,
      CASE WHEN lead(close) OVER w > close THEN 1 ELSE 0 END AS up
      FROM stocks_day WHERE ticker = 'SPY'
      WINDOW w AS (PARTITION BY ticker ORDER BY window_start))"
Features may only use the past; the target looks ahead with lead().
```

## massive model list

```text
List saved models

Usage: massive model list [OPTIONS]

Options:
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -h, --help                 Print help
```

## massive model show

```text
Show one model: features, metrics and training query

Usage: massive model show [OPTIONS] <NAME>

Arguments:
  <NAME>  

Options:
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
      --json                 The whole model as JSON
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -h, --help                 Print help
```

## massive model predict

```text
Run a model on every row of a query

Usage: massive model predict [OPTIONS] <NAME> <SQL>

Arguments:
  <NAME>  
  <SQL>   One SELECT that returns the model's features

Options:
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
  -o, --format <FORMAT>      [default: table]
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -n, --limit <LIMIT>        Max rows [default: 50]
  -h, --help                 Print help
```

## massive model delete

```text
Delete a model

Usage: massive model delete [OPTIONS] <NAME>

Arguments:
  <NAME>  

Options:
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -h, --help                 Print help
```

## massive indicators

```text
List technical indicators (SQL window functions)

Usage: massive indicators [OPTIONS] [NAME]

Arguments:
  [NAME]  Show details for one indicator (inputs, params, outputs, SQL)

Options:
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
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
          Use the lake in this folder, e.g. on an external drive, instead of the
          configured one (also MASSIVE_DATA_DIR)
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
          Use the lake in this folder, e.g. on an external drive, instead of the
          configured one (also MASSIVE_DATA_DIR)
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
          Use the lake in this folder, e.g. on an external drive, instead of the
          configured one (also MASSIVE_DATA_DIR)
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
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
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
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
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
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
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
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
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
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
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
Show, switch, move (e.g. onto an external drive) or push the lake to cloud
storage

Usage: massive storage [OPTIONS] <COMMAND>

Commands:
  show  Show where the lake is, its size and whether it is available
  use   Switch to another lake: a folder (e.g. on an external drive) or a bucket
  move  Copy the lake to DIR, verify it, and make DIR the data dir
  push  Copy the local lake into cloud storage and keep the lake there
  help  Print this message or the help of the given subcommand(s)

Options:
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -h, --help                 Print help
```

## massive mcp

```text
Run the MCP server on stdio

Usage: massive mcp [OPTIONS]

Options:
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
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
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
      --local                Write to ./massive.toml (default: local if it
                             exists)
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
      --user                 Write to the user config
  -h, --help                 Print help
```

## massive storage use

```text
Switch to another lake: a folder (e.g. on an external drive) or a bucket

Usage: massive storage use [OPTIONS] <TARGET>

Arguments:
  <TARGET>  Folder holding a lake (from `massive export` or `backup`), an empty
            folder to start a new one in, or s3://, gs://, az:// URL

Options:
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -h, --help                 Print help
```

## massive storage move

```text
Copy the lake to DIR, verify it, and make DIR the data dir

Usage: massive storage move [OPTIONS] <DIR>

Arguments:
  <DIR>  New data dir, e.g. /mnt/external/massive

Options:
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
      --local                Write the new data_dir to ./massive.toml instead of
                             the default
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -h, --help                 Print help
```

## massive storage push

```text
Copy the local lake into cloud storage and keep the lake there

Usage: massive storage push [OPTIONS] <URL>

Arguments:
  <URL>  Bucket URL: s3://bucket/prefix, gs://bucket/prefix or
         az://container/prefix. Options (region, endpoint, credentials) come
         from [storage.options] and the AWS_* / GOOGLE_* / AZURE_* environment
         variables

Options:
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
      --jobs <JOBS>          Parallel uploads (days at a time) [default: 8]
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
      --no-switch            Only copy; don't set storage.url in the config
      --local                Write storage.url to ./massive.toml instead of the
                             default
  -h, --help                 Print help
```

## massive export

```text
Copy tables (or a date range) to a folder, e.g. an external drive

Usage: massive export [OPTIONS] <DIR>

Arguments:
  <DIR>  Target directory, e.g. /mnt/usb/market-data or E:\market-data. Must
         exist. It becomes a self-contained lake (Hive-partitioned Parquet)

Options:
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
      --table <TABLE>        Table to export (repeatable; default: all)
      --from <FROM>          First day (inclusive), YYYY-MM-DD
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
      --to <TO>              Last day (inclusive), YYYY-MM-DD
      --jobs <JOBS>          Days copied in parallel [default: 8]
      --dry-run              Only show what would be copied
      --use                  Then use the copy as the lake (like `massive
                             storage use DIR`)
  -h, --help                 Print help
```

## massive live

```text
Live WebSocket feeds into the lake (run, status, systemd service)

Usage: massive live [OPTIONS] <COMMAND>

Commands:
  run                Ingest live feeds into the lake until stopped (Ctrl-C /
                     SIGTERM), writing buffered rows every live.flush_secs. This
                     is what the systemd service runs
  status             Show the running consumer's status (feeds, rows, last
                     write)
  feeds              List the supported feeds
  install-service    Install, enable and start the systemd user service
                     `massive-live`
  uninstall-service  Stop, disable and remove the systemd user service
  help               Print this message or the help of the given subcommand(s)

Options:
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -h, --help                 Print help
```

## massive live run

```text
Ingest live feeds into the lake until stopped (Ctrl-C / SIGTERM), writing
buffered rows every live.flush_secs. This is what the systemd service runs

Usage: massive live run [OPTIONS]

Options:
      --data-dir <DATA_DIR>
          Use the lake in this folder, e.g. on an external drive, instead of the
          configured one (also MASSIVE_DATA_DIR)
      --feed <FEED>
          Feed to ingest (repeatable; default: live.feeds from the config)
      --flush-secs <FLUSH_SECS>
          Write buffered rows this often, in seconds (default: live.flush_secs)
      --log <LOG>
          Log level filter (also RUST_LOG), e.g. `info`, `massive_core=debug`
          [default: warn]
  -h, --help
          Print help
```

## massive live install-service

```text
Install, enable and start the systemd user service `massive-live`

Usage: massive live install-service [OPTIONS]

Options:
      --data-dir <DATA_DIR>  Use the lake in this folder, e.g. on an external
                             drive, instead of the configured one (also
                             MASSIVE_DATA_DIR)
      --no-start             Only write and enable the unit; don't start it now
      --log <LOG>            Log level filter (also RUST_LOG), e.g. `info`,
                             `massive_core=debug` [default: warn]
  -h, --help                 Print help
```
