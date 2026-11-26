# Lake layout

```text
<data_dir>/
  lake/
    <table>/
      _table.json                       source prefix, sort order, fixed column types
      year=YYYY/month=MM/date=YYYY-MM-DD/
        part-00000.parquet              ≤ 32M rows per part
        part-00001.parquet
  state/
    manifest.json                       per table and day: S3 key, ETag, size, rows
    manifest.lock                       cross-process lock for manifest updates
  tmp/                                  staging for days being written (stale ones removed after 24h)
  exports/                              files written by `query --out` / MCP `export`
```

- **Partitioning**: `year`, `month` (integers) and `date` (`DATE`) are
  partition columns, so date filters prune whole directories.
- **Files**: zstd-compressed Parquet with page-level statistics, page index,
  and a bloom filter on `ticker`. Aggregates are sorted by
  `(ticker, window_start)`; trades and quotes keep Massive's order, which is
  declared sorted when it already is.
- **Atomicity**: a day is written into `tmp/` and swapped into place with a
  single rename.
- The layout is standard Hive-style Parquet, readable by Polars, DuckDB,
  pandas/pyarrow and Spark.
