# Technical indicators

massive ships **307 indicators** — the [tamcp](https://github.com/rangertaha/tamcp)
catalog ported to pure Rust — as **420 SQL window functions**. The full list
with inputs, parameters and defaults is in the
[indicator catalog](../reference/indicator-catalog.md).

## In SQL

```sql
SELECT ticker, window_start, close,
       rsi(close, 14)            OVER w AS rsi14,
       macd_histogram(close)     OVER w AS macd_hist,
       bbands_upper(close, 20)   OVER w AS bb_up,
       atr(high, low, close, 14) OVER w AS atr14,
       cdlengulfing(open, high, low, close) OVER w AS engulfing
FROM stocks_day
WHERE ticker = 'AAPL'
WINDOW w AS (PARTITION BY ticker ORDER BY window_start)
```

- **Always** use `OVER (PARTITION BY ticker ORDER BY window_start)` (or a
  named `WINDOW`): an indicator is computed per instrument, in time order.
- **Arguments**: the series inputs first (columns, or arithmetic such as
  `(high + low) / 2`), then numeric parameters in order. Trailing parameters
  can be omitted to use defaults: `rsi(close)` = `rsi(close, 14)`.
- **Multi-output indicators** have one function per output:
  `bbands_upper/_middle/_lower`, `macd_macd/_signal/_histogram`,
  `stoch_k/_d`, `ichimoku_tenkan/…`.
- **Name clashes**: `ta_max`, `ta_min`, `ta_median`, `ta_stddev` (SQL's own
  `max`, `min`, … keep working). Every indicator also answers to `ta_<name>`.
- **Candlestick patterns** (`cdl*`) return `100` (bullish), `-100` (bearish)
  or `0`.
- Missing values and warm-up bars are `NULL`.
- Window-length parameters (`period`, `fast_period`, `window`, …) must be
  whole numbers ≥ 1 in `massive bars` and the MCP tools.

## Warm-up and date filters

Indicators need history before the first bar you want. Filter dates in an
**outer** query, so the indicator still sees earlier bars:

```sql
SELECT * FROM (
  SELECT ticker, date, close, sma(close, 200) OVER w AS sma200
  FROM stocks_day WHERE ticker = 'AAPL'
  WINDOW w AS (PARTITION BY ticker ORDER BY window_start))
WHERE date >= DATE '2025-06-01'
```

`massive bars` and the MCP `get_bars` tool do this for you.

## From the CLI

```sh
massive indicators                     # catalog by group
massive indicators -g momentum         # one group
massive indicators -s "moving average" # search
massive indicators stochrsi            # inputs, params, outputs, SQL signature

massive bars AAPL MSFT --from 2025-06-01 \
  -i "rsi(close,14)" -i "bbands(close,20)" -i "supertrend(high,low,close)"
```

`-i` takes the compact `name(args)` form; a multi-output indicator given
without an output (`bbands(...)`) expands to all of its outputs.

## From Rust

```rust
// plain computation (no DataFusion needed: default-features = false)
let rsi = massive_ta::lookup("rsi").unwrap();
let out = rsi.run(&[&closes], &[14.0]); // Vec of output series

// validated SQL
use massive_ta::builder::{Call, Window};
let call = Call::new("bbands")?.param("period", 20.0)?.output("upper")?;
let select = call.select(&Window::default());
// bbands_upper(close, 20) OVER (PARTITION BY ticker ORDER BY window_start) AS "bbands_upper_20"
```

## Accuracy

Indicators follow TA-Lib / textbook definitions; known differences (mostly
early values) are listed in
[Indicator conventions and differences](../reference/indicator-notes.md).
Core indicators are checked against an independent reference implementation
on real market data in the test suite.
