# Statistics, machine learning and models

Besides [technical indicators](indicators.md), SQL has functions for
descriptive statistics, time series, matrices and eigenvalues, 3D geometry,
calculus, probability, statistical tests, option pricing, text and
sentiment, and machine learning. `massive functions` lists them,
`massive functions eigen` searches, and the
[function catalog](../reference/function-catalog.md) has them all.

A vector is a list, `[1, 2, 3]`; a matrix is a list of rows,
`[[1, 2], [3, 4]]`. `array_agg` turns query rows into either:

```sql
-- one line per ticker: distribution of its daily returns
SELECT ticker, describe(r)['stddev'] AS sd, skewness(r) AS skew, excess_kurtosis(r) AS kurt
FROM (SELECT ticker, close / lag(close) OVER (PARTITION BY ticker ORDER BY window_start) - 1 AS r
      FROM stocks_day WHERE ticker IN ('SPY', 'TLT') AND date >= DATE '2025-01-01')
GROUP BY ticker;

-- share of variance that each principal component of three funds explains
SELECT pca_variance(array_agg([a, b, c])) FROM (
  SELECT date, max(CASE WHEN ticker = 'SPY' THEN r END) AS a,
               max(CASE WHEN ticker = 'TLT' THEN r END) AS b,
               max(CASE WHEN ticker = 'GLD' THEN r END) AS c
  FROM (SELECT ticker, date, close / lag(close) OVER (PARTITION BY ticker ORDER BY window_start) - 1 AS r
        FROM stocks_day WHERE ticker IN ('SPY', 'TLT', 'GLD') AND date >= DATE '2025-01-01')
  GROUP BY date);

-- calculus on formulas
SELECT deriv('x^2 * ln(x)', 2), integral_of('exp(-x^2)', 0, 'Infinity'::double);
```

A result that doesn't exist (the inverse of a singular matrix, the logarithm
of a negative mean) is NULL. The sentiment functions use a word list for
English finance news. They are quick and explainable (`sentiment_words`
shows why), but they don't understand context.

## Filling gaps in a series

There is no gap-filling `date_bin`. Join a calendar instead, then fill:

```sql
SELECT d.day, locf(s.close) OVER (ORDER BY d.day) AS close
FROM (SELECT unnest(generate_series(DATE '2026-09-01', DATE '2026-09-30', INTERVAL '1 day')) AS day) d
LEFT JOIN (SELECT date, close FROM stocks_day
           WHERE ticker = 'SPY' AND date BETWEEN DATE '2026-09-01' AND DATE '2026-09-30') s
  ON s.date = CAST(d.day AS DATE)
ORDER BY d.day;
```

## Models

| Kind | What it is | Target |
|---|---|---|
| `linear` | Linear regression, ridge with `--lambda` | a number |
| `logistic` | Logistic regression | 0 or 1 |
| `boost` | Gradient-boosted trees | a number, or 0 or 1 |
| `neural` | Neural network (ReLU layers, Adam) | a number, or 0 or 1 |
| `kmeans` | Clusters | none |

Train on a query, look at the result, then use the model:

```sh
massive model train spy-move --kind boost --target next_size "
  SELECT * FROM (
    SELECT date, abs(r) AS size, rsi,
           lead(abs(r)) OVER (ORDER BY date) AS next_size
    FROM (SELECT date, rsi(close, 14) OVER w AS rsi, close / lag(close) OVER w - 1 AS r
          FROM stocks_day WHERE ticker = 'SPY'
          WINDOW w AS (PARTITION BY ticker ORDER BY window_start)))"
massive model list
massive model show spy-move
massive model predict spy-move "SELECT 0.01 AS size, 45.0 AS rsi"
massive query "SELECT predict('spy-move', [0.01, 45.0])"
```

- **Testing.** The last fifth of the days (`--test-share`) is never learned
  from. The metrics under `test` are the ones to trust. For a classifier,
  compare `accuracy` with `baseline_accuracy`.
- **No look-ahead.** Features may only use the past. The target looks ahead
  with `lead()`; set `--gap-days` to at least the number of days it does.
- **Reproducible.** The same rows, settings and `--seed` give the same model.
- **Files.** A model is one JSON file in the `models` folder of the
  [data directory](configuration.md), with its features, settings, training
  query and metrics. Copy the file to use it on another computer. With a lake
  in a bucket, models stay on this computer.
- **Limits.** 500,000 rows, in memory, on the CPU. For larger networks,
  [load the data into Python](polars.md).

MCP agents have the same as `train_model`, `list_models`, `predict` and
`delete_model`.
