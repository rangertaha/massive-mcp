# Storage and backups

## Where the lake lives

```sh
massive storage show            # data dir, availability, files, size
```

Default: `~/.local/share/massive` (Linux), `~/Library/Application Support/massive`
(macOS), `%LOCALAPPDATA%\massive` (Windows). Override with `data_dir` in the
config, `MASSIVE_DATA_DIR`, or `--data-dir`. The last two also override a
configured `storage.url`.

```sh
massive storage use /mnt/usb/market-data     # switch to a lake on a drive
massive storage use gs://my-bucket/massive   # ... or in a bucket
```

`use` checks that the target holds a lake (or is empty, to start one) and
prints where the previous one was. It copies nothing. Restart the MCP client
and `massive live` afterwards: running processes keep the old lake.

## Cloud storage (GCS, S3, Azure)

The lake can live in a bucket instead of on a local disk. The tables, table
metadata and the sync manifest are then in the bucket, and any number of
machines can sync into it and query it at the same time.

```toml
[storage]
url = "gs://my-bucket/massive"        # or s3://bucket/prefix, az://container/prefix
# options.google_service_account = "/path/key.json"
```

`MASSIVE_STORAGE_URL` overrides `storage.url`. `storage.options` takes any
[object_store](https://docs.rs/object_store) option, for example `aws_region`,
`aws_endpoint` (for S3-compatible services such as R2 or MinIO), or
`google_service_account`. Credentials are also read from the usual environment
variables (`GOOGLE_*`, `AWS_*`, `AZURE_*`). Google application-default
credentials and VM service accounts work without any options.

**Google Cloud Storage:** the account needs object create, get, list and
delete rights on the bucket (`roles/storage.objectAdmin` granted on the
bucket is enough). Put the bucket in the region where you run queries:
queries read Parquet directly from the bucket.

```sh
massive storage push gs://my-bucket/massive   # copy the local lake up and switch to it
massive storage show                          # tables, days, size in the bucket
massive doctor                                # checks reads, writes and conditional updates
```

`push` can be resumed: days already in the bucket are skipped. With
`--no-switch` it only copies.

The local data dir is still used for download staging, exports and caches,
so it needs free space for the largest day you sync. Small files, Parquet
footers and the manifest are cached there, up to `storage.cache_mb`
(default 4096, 0 = off), so repeated queries make few requests. Only files that
never change are cached, so the cache is never out of date.

### How it stays consistent

Object stores can't rename directories or hold locks, so a cloud lake commits
changes through the manifest:

- A sync uploads a day's Parquet files under names no other writer uses, then
  adds them to its table's manifest file (`state/manifest/<table>.json`)
  with a conditional write (generation
  match on GCS, ETag on S3 and Azure). If another machine committed first,
  the sync re-reads the manifest and retries.
- Queries only see files the manifest lists, so half-uploaded days and
  uploads from crashed runs are invisible.
- A re-downloaded or pruned day's old files are not deleted right away,
  because a running query may still be reading them. They are deleted an hour
  later by the next sync or prune. Uploads that were never committed are
  deleted after a day.

`backup`, `restore` and `storage move` work on local lakes only. To copy a
bucket to a drive, use `massive export`; to protect the bucket itself, use your
provider's object versioning or replication.

## Moving the lake (e.g. to an external drive)

```sh
massive storage move /mnt/external/massive       # Linux
massive storage move E:\massive                  # Windows
```

This copies the lake, verifies the copy, and switches `data_dir` to the new
location. The old copy is left in place for you to delete.

An explicitly configured data dir is **never created implicitly**: if the
drive isn't mounted, commands stop with an error instead of writing into the
empty mount point on your system disk. To start a new lake in a new place,
create the directory first (`mkdir -p …`).

## Exporting to a folder or external drive

```sh
massive export /mnt/usb/market-data                              # everything
massive export /mnt/usb/market-data --table stocks_day --from 2024-01-01
massive export E:\market-data --table news --dry-run              # what would be copied
```

`export` copies tables, optionally limited to a date range, from the lake
(local or in a bucket) into an existing folder. The folder becomes a
self-contained lake in the standard Hive layout, readable by DuckDB, Polars,
Spark or pandas, or by massive itself:

```sh
massive --data-dir /mnt/usb/market-data query "SELECT count(*) FROM stocks_day"
```

To keep working from the copy, switch to it:

```sh
massive export /mnt/usb/market-data --use        # copy, then switch
massive storage use /mnt/usb/market-data         # or switch later
```

The drive is then the lake: queries, `sync`, `backfill` and the MCP server
read and write there. Changes made on it are not copied back to the original.
If the drive isn't mounted, commands stop with an error.

Before copying, `export` compares the size with the free space and refuses if
it doesn't fit. `--dry-run` lists the size of every table.

Running it again only copies days that are new or changed, so it also works
as an incremental copy. Each day is staged and moved into place in one step,
so an unplugged drive never leaves a half-written day behind. Agents can do
the same through the MCP tools `export_plan`, `export_start`, `export_status`
and `export_cancel`; set `mcp.allow_export = false` to turn that off.

## Backups

```sh
massive backup  /media/backup/massive            # incremental mirror
massive backup  /media/backup/massive --delete   # also remove files deleted locally
massive restore /media/backup/massive            # into an empty data dir
massive restore /media/backup/massive --force    # overwrite a lake that has data
```

- Only changed files are copied (size + modification time), so repeated
  backups are fast.
- The manifest is copied last, so an interrupted backup never claims days it
  doesn't contain.
- `backup` refuses to mirror a directory that isn't a lake, and `--delete`
  refuses to remove more than half of the backup unless `--force` is given —
  an unmounted or empty source can't wipe a good backup.
- `--dry-run` shows what would be copied; `--exports` includes exported
  query results.
