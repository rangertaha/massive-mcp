# Agent context and tips

## What the agent is told

On connect, the server sends short instructions: the workflow
(`list_datasets` → download if needed → `get_bars` or `query`), to always
filter on `date`, that timestamps are UTC and prices unadjusted, and that
indicators are per-ticker window functions.

They end with a **snapshot of this lake**, so the agent can act without
listing anything first:

```text
State at connect (call list_datasets for live numbers):
- stocks_day: 2025-01-02..2026-11-25, 482 days, 19405412 rows
Plan access (checked 2026-11-27; details massive://access): not in plan: us_stocks_sip/{quotes,trades}, ... Limited history: from 2021-11-26: us_stocks_sip/{day_aggs,minute_aggs}; ...
Downloads: allowed, up to 50 GiB per request across running jobs; tick data (trades/quotes) not allowed.
Row cap per result: 200.
```

Resources hold the detail and can be read on demand:

| Resource | Content |
|---|---|
| `massive://guide` | Data model, performance rules, indicator usage with examples, download workflow |
| `massive://schema` | Live list of local tables, columns and date coverage |
| `massive://indicators` | Every indicator SQL function with its signature |
| `massive://functions` | SQL functions for statistics, tests, matrices, calculus, probability, text and models |
| `massive://recipes` | Complete queries for common analyses, each run by the test suite |
| `massive://access` | Which datasets and date ranges the user's plan includes |
| `massive://table/{name}` | One table (template): columns, coverage, five sample rows |

## What the data covers

Agents are told, in the connect instructions, the `massive://guide`
resource and `list_remote_datasets` (a `coverage` note plus `asset_class` and
`market` per dataset):

- Stocks, options, indices and futures are **US markets only**; futures
  include global underlyings traded on CME, CBOT, NYMEX and COMEX.
- Crypto and forex are **global**.
- There is no non-US exchange data (LSE, TSE, FTSE 100, Nikkei 225, ...).
  For other markets the agent offers US-listed ADRs, country ETFs (EWJ, FXI,
  EWG, VGK, ...), currency pairs or futures, and says that they are proxies.

## Built-in prompts

Clients that support MCP prompts (e.g. as slash commands) offer six
ready-made workflows. Each tells the agent which tools to call, in what
order, and how to present the answer:

| Prompt | Arguments | Does |
|---|---|---|
| `market_brief` | `date`, `table` | Market overview plus oversold / overbought RSI screens for one day |
| `research_tickers` | `tickers` (comma-separated), `from` | `analyze_tickers` plus latest technicals (RSI, SMA 50/200, MACD) per ticker |
| `find_ideas` | `idea` (plain words) | Turns the idea into `screen` conditions, then compares the best matches |
| `analyze_question` | `question` (plain words) | Finds a similar recipe and the functions, builds the query in steps, tests whether the answer could be chance |
| `build_model` | `goal` (plain words) | Simple model first, then trees; judged on unseen days against a baseline |
| `data_health` | — | `doctor`, `verify_lake`, `find_gaps`, and what to fix |

## Structured results

- Every tool has an input schema (with ranges and limits, e.g. `top` ≤ 100)
  and an output schema. Statuses and kinds are enums (`ok` / `warn` /
  `fail`, `full` / `limited` / `none`, `missing` / `orphan` / …).
- Tools carry MCP **annotations**: a title, and whether they are read-only,
  idempotent, or reach the network. Clients can auto-approve the read-only
  ones and ask before downloads.
- Results explain themselves: `warnings` say why a result may be empty or
  incomplete (too little history for an indicator, missing days), and
  `next_steps` say what to do (narrow a truncated query, export it, loosen a
  screen, re-probe plan access).
- Errors are tool errors with the fix in the message, e.g. *"no data for
  2026-11-22 in `stocks_day` (not a trading day, or not downloaded); the
  latest earlier day is 2026-11-20"*.

## Prompts that work well

- *"Which tickers had the highest 14-day RSI on the last trading day?"*
- *"Show AAPL and MSFT daily bars since June with RSI, MACD histogram and
  Bollinger bands — summary only."*
- *"Find gaps in my stocks_minute table and backfill them."*
- *"Find days where SPY closed below its lower Bollinger band and NVDA made
  a bullish engulfing pattern."*

## Keeping token use low

- Ask for a **summary** when the question is about levels or trends, not
  individual bars.
- Filter by **date and ticker** in SQL; aggregate before returning.
- Keep `query.max_rows` modest (default 200); use `export` for large results
  and analyze the file with another tool.
