# Downloading and backfill

## sync

```sh
massive sync <dataset> --from YYYY-MM-DD [--to YYYY-MM-DD] [--dry-run] [--force] [-y]
```

- Only days that are **missing or changed upstream** (ETag/size) are
  downloaded; re-running a sync is cheap.
- `--dry-run` prints how many files and bytes would be fetched.
- Downloads above 10 GiB ask for confirmation unless `-y` is given.
- `--force` re-downloads days you already have.
- `tickers`, `splits`, `dividends` and most [financial and Benzinga tables](datasets.md#financials-benzinga-and-etf-global)
  take no dates: a sync replaces the whole table.

## backfill

```sh
massive backfill --dry-run        # missing days per local table, as date ranges
massive backfill                  # fetch them, for every local table
massive backfill stocks_day --from 2020-01-01
```

Backfill re-plans every local table from its first local date (or `--from`)
to today, so it both **fills holes** (failed or deleted days) and **catches
up** to the latest available day. Run it daily from cron or Task Scheduler.

## How a file is processed

```text
S3 GET (streamed, resumable) -> gunzip -> CSV chunks -> N parser threads
   -> ordered writer -> part-00000.parquet, part-00001.parquet, ...
   -> staged in tmp/, then swapped into the day's partition in one rename
```

- **No temporary CSV files.** A 14 GiB quotes day needs no scratch space
  beyond its Parquet output.
- **Resumable.** If the connection drops, the download resumes from the last
  byte received (pinned to the file's ETag, so two versions can never be mixed).
- **Parallel.** Each file reserves CPU slots by size (one per ~256 MiB
  compressed): a huge quotes day uses every core, small daily files run side
  by side.
- **Atomic.** Readers see a day's old files or new files, never a mix.
- **Safe with concurrent syncs.** CLI runs and MCP jobs can sync into the same
  lake at the same time; the manifest is updated under a cross-process lock.

## Concurrency settings

| Setting | Default | Meaning |
|---|---|---|
| `download.s3_jobs` / `--jobs` | 8 | Files in flight |
| `download.convert_jobs` / `--convert-jobs` | CPU count | CPU slots for parsing |
| `download.retries` | 5 | Consecutive failures before a file gives up |

## Errors

- **`access denied (HTTP 403)`** — your Massive plan doesn't include that
  dataset or date range, or the file isn't published yet. Run
  `massive doctor --access` once: it records what your plan includes, and
  from then on `sync` and `backfill` skip the days outside it (with a note
  saying how many) instead of failing on them. History windows roll forward
  a day at a time; re-run it after you change plans.
- Failed days are simply missing; nothing partial is ever left in the lake.
  `massive backfill` retries them.
