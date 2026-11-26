# massive

**massive** downloads market data from [Massive](https://massive.com)
(formerly Polygon.io) into a local [Parquet](https://parquet.apache.org) lake
and queries it at full speed with [Apache DataFusion](https://datafusion.apache.org)
— from a command line, or from AI agents over the
[Model Context Protocol](https://modelcontextprotocol.io) (MCP).

```sh
massive sync stocks_day --from 2024-01-01
massive bars AAPL MSFT -i "rsi(close,14)" -i "bbands(close,20)"
massive query "SELECT ticker, rsi(close, 14) OVER (PARTITION BY ticker ORDER BY window_start) FROM stocks_day"
```

## Features

- **Bulk history from Massive Flat Files** — every asset class (stocks,
  options, futures, indices, crypto, forex), day and minute bars, trades and
  quotes. Files are streamed straight into Parquet (no temporary CSV), parsed
  on all cores, and resumed after network drops — including 14 GiB quote days.
- **A fast, local lake** — Hive-partitioned by date, zstd-compressed, sorted
  by ticker and time, with bloom filters and page indexes. Filtering on a date
  or ticker skips everything else.
- **307 technical indicators as SQL** — the
  [tamcp](https://github.com/rangertaha/tamcp) catalog ported to pure Rust:
  moving averages, oscillators, volatility, volume, Hilbert-transform cycles,
  61 candlestick patterns. Use them as window functions in any query.
- **Backfill** — detect missing days per table and fetch only those.
- **An MCP server for agents** — structured JSON in and out, compact CSV text
  to save tokens, summaries instead of raw rows, built-in usage guidance, and
  guarded background downloads.
- **External drives** — run the lake from one, back it up to another.
- **One binary** for Linux, macOS and Windows.

## How it fits together

```text
 Massive Flat Files (S3)          massive sync / backfill
 ───────────────────────  ──────────────────────────────────►  Parquet lake
                                                                (your disk)
                                                                     │
          massive query / bars  ◄── DataFusion SQL + indicators ─────┤
          AI agent (MCP)        ◄── massive mcp ─────────────────────┘
```

Start with [Install](getting-started/install.md), then the
[Quick start](getting-started/quickstart.md).
