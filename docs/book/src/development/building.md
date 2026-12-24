# Building and testing

Common tasks are in the top-level `Makefile`; `make` lists them:

```sh
make            # help: all targets, grouped
make check      # formatting, clippy, unit tests (what CI runs)
make e2e        # end-to-end tests on real data (your credentials)
make docs       # build this site;  make docs-serve for live preview
make catalog    # regenerate the indicator catalog page
make cli-docs   # regenerate the CLI reference from --help
```

Or with cargo directly:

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
| `massive-ml` | SQL functions for statistics, matrices, calculus, text and machine learning; models |
| `massive-polars` | Query results as Polars DataFrames, Polars SQL |
| `massive-mcp` | MCP server: one module per tool group, agent context resources |
| `massive-cli` | The `massive` binary: one module per subcommand |

## Unit tests vs end-to-end tests

**Unit tests** — `cargo test` — need no network or credentials. They are what
GitHub Actions runs (CI and releases) on Linux, macOS and Windows: indicator
math, SQL layer, converter, sync engine (with an in-memory object store),
engine, config, plus CLI and MCP checks that don't need market data.

**End-to-end tests** run the real `massive` binary and MCP server against
**real Massive data with your credentials**. They are `#[ignore]`d so CI skips
them; run them locally after cloning:

```sh
git clone https://github.com/rangertaha/massive-mcp && cd massive-mcp
massive config set --user s3_access_key <ACCESS_KEY_ID>   # or MASSIVE_S3_* env vars
massive config set --user s3_secret_key <SECRET_ACCESS_KEY>
scripts/e2e.sh                     # or: cargo test -p massive-cli -- --ignored
```

Each test uses a temporary lake (`MASSIVE_DATA_DIR`), so your real lake is
never touched. About 100 MB is downloaded. Covered, in
`crates/massive-cli/tests/`:

- `cli_e2e.rs` — a real week of daily bars (sync, dry run, idempotent re-sync,
  data sanity), indicators checked against recomputation from the real
  closes, backfill of a deleted day plus newer days, a minute-bar day, a
  crypto trades day (multi-threaded streaming, timestamp units, sort
  detection), backup/restore and the unmounted-drive guards, output formats
  and exports.
- `mcp_e2e.rs` — the MCP server over stdio JSON-RPC on the same real data:
  output schemas, resources, queries (MCP results equal CLI results), row
  cap, summaries, `get_bars` indicators, and a background backfill job whose
  new days the running server then sees.

**Analysis tests** (`analysis_e2e.rs`) run on **your configured lake**, local
or in a bucket, and only read it. They ask what mathematicians, technical
analysts and traders ask, for every indicator and every read-only tool, and
in workflows of several steps. Expected values are recomputed from raw prices
or follow from identities such as put-call parity. They need the days from
January to September 2026; a case whose table is missing is skipped and listed.

```sh
make e2e-analysis
```

## Useful test commands

```sh
cargo test -p massive-ta                          # indicators, SQL layer, builder
cargo test -p massive-core sync                   # sync, including concurrency tests
UPDATE_DOCS=1 cargo test -p massive-ta docs       # regenerate the indicator catalog page
scripts/e2e.sh                                    # end-to-end tests on real data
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
