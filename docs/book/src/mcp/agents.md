# Agent context and tips

## What the agent is told

On connect, the server sends short instructions: the workflow
(`list_datasets` → download if needed → `get_bars` or `query`), to always
filter on `date`, that timestamps are UTC and prices unadjusted, and that
indicators are per-ticker window functions.

Three resources hold the detail and can be read on demand:

| Resource | Content |
|---|---|
| `massive://guide` | Data model, performance rules, indicator usage with examples, download workflow |
| `massive://schema` | Live list of local tables, columns and date coverage |
| `massive://indicators` | Every indicator SQL function with its signature |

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
