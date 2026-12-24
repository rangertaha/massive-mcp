# Querying with SQL

```sh
massive query "<SQL>" [-f table|csv|json|arrow] [-l LIMIT] [-o out.parquet|out.csv|out.json]
massive query - < query.sql
```

The lake is queried with [Apache DataFusion](https://datafusion.apache.org/user-guide/sql/index.html)
SQL. Queries are **read-only**: DDL, DML, `COPY` and `SET` are rejected.

## Make queries fast

1. **Filter on `date`.** It's the partition column; other days' files are
   never opened.
   ```sql
   SELECT count(*) FROM stocks_day
   WHERE date BETWEEN DATE '2025-01-01' AND DATE '2025-03-31'
   ```
2. **Filter on `ticker`.** Files are sorted by `(ticker, window_start)` with
   page statistics and a ticker bloom filter, so most data is skipped.
3. **Aggregate in SQL** rather than exporting raw rows.

Typical timings on a 4-core machine: one ticker's week of minute bars with
four indicators in about 0.1 s; RSI for every ticker over two years of daily
bars in about 1 s; five indicators over 14M minute bars in about 2 s.

## Examples

```sql
-- top movers on a day
SELECT ticker, close / open - 1 AS ret
FROM stocks_day WHERE date = DATE '2025-06-02'
ORDER BY ret DESC LIMIT 10;

-- intraday VWAP per ticker and day
SELECT ticker, date, sum(close * volume) / sum(volume) AS vwap
FROM stocks_minute
WHERE ticker IN ('AAPL', 'MSFT') AND date >= DATE '2025-06-01'
GROUP BY ticker, date ORDER BY ticker, date;

-- golden crosses (50/200-day SMA): compute the averages, then compare
-- with the previous bar (window functions can't be nested directly)
SELECT ticker, date FROM (
  SELECT ticker, date, s50, s200,
         lag(s50)  OVER (PARTITION BY ticker ORDER BY window_start) AS p50,
         lag(s200) OVER (PARTITION BY ticker ORDER BY window_start) AS p200
  FROM (SELECT ticker, date, window_start,
               sma(close, 50)  OVER w AS s50,
               sma(close, 200) OVER w AS s200
        FROM stocks_day
        WINDOW w AS (PARTITION BY ticker ORDER BY window_start)))
WHERE s50 > s200 AND p50 <= p200 AND date >= DATE '2025-06-01'
ORDER BY date, ticker;
```

## Output

- `-f table` (default), `-f csv`, `-f json` (one object per line), `-f arrow`
  (binary, for [Polars and Python](polars.md)).
- `-l N` limits printed rows (default 100; `0` = all).
- `-o file.parquet|csv|json` writes the full result to a file.

## Limits

| Setting | Default |
|---|---|
| `query.timeout_secs` | 60 (exports: 10×) |
| `query.memory_limit_mb` | 4096 |
| `query.max_rows` | 200 (MCP results) |

## Other tools

The lake is plain Hive-partitioned Parquet, so other tools read it directly:

```python
import polars as pl
df = pl.scan_parquet("~/.local/share/massive/lake/stocks_day/**/*.parquet",
                     hive_partitioning=True)
```

DuckDB: `SELECT * FROM read_parquet('~/.local/share/massive/lake/stocks_day/**/*.parquet', hive_partitioning=1)`.
