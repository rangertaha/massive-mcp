# Using the Rust library

Everything the CLI does is available as Rust crates:

| Crate | Use it for |
|---|---|
| `massive-ta` | 307 technical indicators on `f64` slices; as DataFusion SQL window functions; a validated SQL builder |
| `massive-core` | Config, the Flat Files client, sync/backfill, the Parquet lake, the DataFusion query engine, backups |
| `massive-mcp` | Embedding the MCP server |

## Add the dependency

The crates are not on crates.io yet; depend on the Git repository, pinned to
a release tag:

```toml
[dependencies]
massive-ta   = { git = "https://github.com/rangertaha/massive-mcp", tag = "v0.0.1" }
massive-core = { git = "https://github.com/rangertaha/massive-mcp", tag = "v0.0.1" }
tokio  = { version = "1", features = ["full"] }   # massive-core is async
anyhow = "1"
```

`massive-ta` without DataFusion (pure computation, no dependencies):

```toml
massive-ta = { git = "https://github.com/rangertaha/massive-mcp", tag = "v0.0.1", default-features = false }
```

The workspace pins Rust 1.95 (`rust-toolchain.toml`); use the same or newer.

## Runnable examples

Every snippet in this section is a complete program in the repository,
compiled by the test suite:

```sh
cargo run -p massive-ta   --example compute          # indicators on arrays
cargo run -p massive-ta   --example builder          # validated SQL
cargo run -p massive-ta   --example datafusion_sql   # indicators in your DataFusion
cargo run -p massive-core --example query_lake       # query your lake
cargo run -p massive-core --example sync_plan        # plan downloads (add -- --run to download)
```

## API reference

Full rustdoc for every public type and function:
[massive_core](../api/massive_core/index.html) ·
[massive_ta](../api/massive_ta/index.html) ·
[massive_mcp](../api/massive_mcp/index.html)
