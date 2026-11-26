# Quick start

## 1. Download some data

```sh
massive datasets --known                              # built-in dataset names
massive sync stocks_day --from 2025-01-01 --dry-run   # what would be fetched
massive sync stocks_day --from 2025-01-01             # ~1 year of daily bars, ~100 MB
massive datasets                                      # what you have locally
```

## 2. Query it

```sh
massive query "SELECT ticker, close, volume
               FROM stocks_day
               WHERE date = DATE '2025-06-02' ORDER BY volume DESC LIMIT 5"
```

Always filter on `date` when you can — it's the partition column, so
DataFusion skips every other day's files.

## 3. Add indicators

```sh
massive bars AAPL --from 2025-06-01 -i "rsi(close,14)" -i "sma(close,50)"
```

or in SQL:

```sql
SELECT ticker, window_start, close,
       rsi(close, 14)          OVER w AS rsi14,
       bbands_upper(close, 20) OVER w AS bb_upper,
       atr(high, low, close)   OVER w AS atr14
FROM stocks_day
WHERE ticker = 'AAPL'
WINDOW w AS (PARTITION BY ticker ORDER BY window_start)
```

## 4. Keep it current

```sh
massive backfill            # fill holes and catch every local table up to today
```

## 5. Connect an AI agent

```sh
claude mcp add massive -- massive mcp
```

See [MCP setup](../mcp/setup.md).
