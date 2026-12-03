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

## In cloud storage

With `storage.url` set, the same layout sits under the URL. The data dir
keeps only `tmp/`, `exports/` and caches.

```text
gs://bucket/prefix/
  lake/<table>/_table.json                          updated with conditional writes
  lake/<table>/year=YYYY/month=MM/date=YYYY-MM-DD/
    <run-id>-part-00000.parquet                     never overwritten
  state/manifest/<table>.json                       the commit point, one file per table
                                                    (conditional writes)
```

- A table's manifest file only changes when that table does, so commits stay
  small and only syncs of the same table compete. A bucket written by an
  older version (single `state/manifest.json`) is split automatically on
  first use.
- Each manifest entry lists its day's files (`files`). Only listed files are
  part of the table. Other readers, such as DuckDB or Spark, should read the
  file list from the manifest rather than list the directories, which can hold
  uploads that were never committed or old versions waiting to be deleted.
- `garbage` in the manifest lists replaced or pruned files with the time they
  were removed. They are deleted after an hour.
