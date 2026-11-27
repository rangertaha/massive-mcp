# Storage and backups

## Where the lake lives

```sh
massive storage show            # data dir, availability, files, size
```

Default: `~/.local/share/massive` (Linux), `~/Library/Application Support/massive`
(macOS), `%LOCALAPPDATA%\massive` (Windows). Override with `data_dir` in the
config, `MASSIVE_DATA_DIR`, or `--data-dir`.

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
