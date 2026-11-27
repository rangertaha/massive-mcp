# Downloading from Rust

`massive_core::Syncer` plans and runs downloads — the same streaming,
resumable, parallel pipeline as `massive sync` — and reports progress
through a trait you implement.

```rust,ignore
{{#include ../../../../crates/massive-core/examples/sync_plan.rs}}
```

Key API:

| Item | What it does |
|---|---|
| `catalog::resolve(name_or_prefix)` | A `Dataset` (table name, S3 prefix, schema) |
| `Syncer::plan(&SyncRequest)` | Files to fetch, bytes, missing date ranges — no download |
| `Syncer::run(&dataset, &plan, progress)` | Download + convert; returns a `SyncReport` |
| `sync::Progress` | `fn event(&self, SyncEvent)`: started, bytes, done, failed |
| `sync::local_datasets(&lake)` | Local tables with their first date (for backfill) |
| `backup::mirror(src, dst, opts, on_bytes)` | Incremental backup / restore |

Runs are safe alongside the CLI and MCP server: days are installed
atomically and the manifest is updated under a cross-process lock.
