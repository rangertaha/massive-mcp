# Building and testing

```sh
git clone https://github.com/rangertaha/massive-mcp
cd massive-mcp
cargo build                      # debug
cargo build --release            # optimized (thin LTO, mimalloc)
cargo test                       # all crates
cargo clippy --all-targets -- -D warnings
cargo fmt
```

The toolchain is pinned in `rust-toolchain.toml` (Rust 1.95).

## Workspace

| Crate | Role |
|---|---|
| `massive-core` | Config, dataset catalog, Flat Files client, streaming CSV→Parquet converter, lake and manifest, sync/backfill, backup, DataFusion engine |
| `massive-ta` | 307 indicators in pure Rust, registry, SQL window functions, SQL builder |
| `massive-mcp` | MCP server: one module per tool group, agent context resources |
| `massive-cli` | The `massive` binary: one module per subcommand |

## Useful test commands

```sh
cargo test -p massive-ta                          # indicators, SQL layer, builder
cargo test -p massive-core sync                   # sync, including concurrency tests
UPDATE_DOCS=1 cargo test -p massive-ta docs       # regenerate the indicator catalog page
cargo test --release -p massive-core bench_parallel -- --ignored --nocapture   # parse throughput
```

## Documentation

This site is an [mdBook](https://rust-lang.github.io/mdBook/) in `docs/book`:

```sh
cargo install mdbook --version 0.4.40 --locked
mdbook serve docs/book --open
```

The indicator catalog page is generated from the code; a test fails if it is
out of date. The CLI reference is captured from `--help`.
