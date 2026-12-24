# Polars and Python

[Polars](https://docs.polars.io/) works with the lake in three ways. In each,
massive reads the lake, so it works the same for a folder, a drive and a
bucket, and only complete days are read.

## Python

```python
import subprocess
import polars as pl

def lake(sql: str) -> pl.DataFrame:
    cmd = ["massive", "query", "-f", "arrow", "--limit", "0", sql]
    out = subprocess.run(cmd, check=True, stdout=subprocess.PIPE).stdout
    return pl.read_ipc_stream(out)

bars = lake("""
    SELECT ticker, date, close, rsi(close, 14) OVER w AS rsi
    FROM stocks_day
    WHERE ticker IN ('AAPL', 'MSFT') AND date >= DATE '2026-01-01'
    WINDOW w AS (PARTITION BY ticker ORDER BY window_start)
""")
bars.group_by("ticker").agg(pl.col("close").mean())
```

`-f arrow` is an [Arrow IPC stream](https://arrow.apache.org/docs/format/Columnar.html),
which pandas and DuckDB can read through `pyarrow` too. Filter and aggregate
in the query: only the result has to fit into memory.

A lake in a folder can also be scanned without massive:

```python
pl.scan_parquet("~/.local/share/massive/lake/stocks_day/**/*.parquet",
                hive_partitioning=True)
```

## Command line

Polars SQL on the result of a query, which is the table `lake`:

```sh
massive polars "SELECT ticker, close FROM stocks_day WHERE date = DATE '2026-12-01'" \
  "SELECT COUNT(*) AS n, AVG(close) AS mean FROM lake"
```

MCP agents have the same as `polars_query`.

## Rust

The `massive-polars` crate turns a query into a `DataFrame`:

```rust,ignore
let bars = massive_polars::query(&engine, "SELECT ticker, close FROM stocks_day \
    WHERE date = DATE '2026-12-01'").await?;
let mean = bars.lazy().group_by([col("ticker")]).agg([col("close").mean()]).collect()?;
```
