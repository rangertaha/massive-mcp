# Analysis recipes

Complete queries for the `query` tool. Copy one, then change tickers and dates.
Every recipe is run against a real lake in the test suite.

How to build your own:

1. Pick tables and days (list_datasets). Always filter on `date`.
2. Get one value per row first: a return, an indicator, a flag. Window functions need
   `PARTITION BY ticker ORDER BY window_start`, and can't be nested: use a subquery per step.
3. Then summarise: `GROUP BY ticker` with an aggregate (`stddev`, `skewness`, `describe`), or
   turn rows into a vector with `array_agg(x ORDER BY date)`, or into a matrix with
   `array_agg([a, b] ORDER BY date)`, for functions that take `x[]` or `a[][]`.
4. Search for a function: guide {"topic": "functions", "search": "eigen"}. An error message
   shows the right arguments.
5. Check the answer: count the rows used, look for NULL (no result exists), and remember that
   prices are unadjusted, so a split looks like a huge return. Date - date is a number of days.

## Distribution and risk of daily returns
```sql
SELECT ticker, d['count'] AS days, d['stddev'] * sqrt(252) AS volatility, d['skewness'] AS skew,
       d['kurtosis'] AS fat_tails, d['p01'] AS worst_1pct, d['outliers'] AS outliers
FROM (SELECT ticker, describe(r) AS d
      FROM (SELECT ticker, close / lag(close) OVER (PARTITION BY ticker ORDER BY window_start) - 1 AS r
            FROM stocks_day WHERE ticker IN ('SPY', 'QQQ', 'TLT') AND date >= DATE '2026-01-02')
      GROUP BY ticker)
ORDER BY ticker
```

## Prices adjusted for splits
Needs table `splits`. Without this, a split looks like a huge loss.
```sql
SELECT p.date, p.close, p.close * coalesce(exp(sum(ln(s.split_from / s.split_to))), 1) AS adjusted
FROM stocks_day p
LEFT JOIN splits s ON s.ticker = p.ticker AND s.execution_date > p.date AND s.execution_date <= current_date()
WHERE p.ticker = 'NVDA' AND p.date BETWEEN DATE '2024-06-03' AND DATE '2024-06-14'
GROUP BY p.date, p.close ORDER BY p.date
```

## Total return with splits and dividends
Needs tables `splits` and `dividends`.
```sql
SELECT count(*) AS days, exp(sum(ln(1 + r))) - 1 AS total_return, exp(sum(ln(1 + price_only))) - 1 AS price_return
FROM (SELECT (p.close + coalesce(d.cash, 0)) * coalesce(s.ratio, 1) / lag(p.close) OVER (ORDER BY p.date) - 1 AS r,
             p.close / lag(p.close) OVER (ORDER BY p.date) - 1 AS price_only
      FROM stocks_day p
      LEFT JOIN (SELECT ex_dividend_date AS day, sum(cash_amount) AS cash FROM dividends
                 WHERE ticker = 'KO' AND currency = 'USD' GROUP BY 1) d ON d.day = p.date
      LEFT JOIN (SELECT execution_date AS day, exp(sum(ln(split_to / split_from))) AS ratio FROM splits
                 WHERE ticker = 'KO' GROUP BY 1) s ON s.day = p.date
      WHERE p.ticker = 'KO' AND p.date BETWEEN DATE '2026-01-02' AND DATE '2026-09-16')
```

## Is a column fit for use? Missing, constant, skewed, outliers
```sql
SELECT missing_share(close) AS missing, is_constant(close) AS constant, zero_share(volume) AS no_volume,
       skewness(ln(volume)) AS skew_log_volume, outlier_count(ln(volume), 3) AS far_out
FROM stocks_day WHERE date = DATE '2026-09-16'
```

## Common factors: eigenvalues and principal components
```sql
SELECT eigenvalues(corr_matrix(m)) AS eigenvalues, pca_variance(m) AS share_of_variance,
       eigenvector(corr_matrix(m)) AS first_factor
FROM (SELECT array_agg([a, b, c] ORDER BY date) AS m FROM (
  SELECT date, max(CASE WHEN ticker = 'SPY' THEN r END) AS a, max(CASE WHEN ticker = 'QQQ' THEN r END) AS b,
         max(CASE WHEN ticker = 'TLT' THEN r END) AS c
  FROM (SELECT ticker, date, close / lag(close) OVER (PARTITION BY ticker ORDER BY window_start) - 1 AS r
        FROM stocks_day WHERE ticker IN ('SPY', 'QQQ', 'TLT') AND date >= DATE '2026-01-02')
  GROUP BY date))
```

## Portfolio weights with the least variance
```sql
SELECT min_variance_weights(c) AS weights_spy_tlt_gld,
       sqrt(252 * portfolio_variance(min_variance_weights(c), c)) AS volatility
FROM (SELECT cov_matrix(array_agg([a, b, c])) AS c FROM (
  SELECT date, max(CASE WHEN ticker = 'SPY' THEN r END) AS a, max(CASE WHEN ticker = 'TLT' THEN r END) AS b,
         max(CASE WHEN ticker = 'GLD' THEN r END) AS c
  FROM (SELECT ticker, date, close / lag(close) OVER (PARTITION BY ticker ORDER BY window_start) - 1 AS r
        FROM stocks_day WHERE ticker IN ('SPY', 'TLT', 'GLD') AND date >= DATE '2026-01-02')
  GROUP BY date))
```

## Pairs: is the spread of two stocks stationary?
A `dickey_fuller` value below -2.86 suggests that the spread returns to its mean.
```sql
SELECT dickey_fuller(array_agg(spread ORDER BY date)) AS unit_root,
       autocorrelation(array_agg(spread ORDER BY date), 3) AS acf
FROM (SELECT date, ln(max(CASE WHEN ticker = 'KO' THEN close END))
                 - ln(max(CASE WHEN ticker = 'PEP' THEN close END)) AS spread
      FROM stocks_day WHERE ticker IN ('KO', 'PEP') AND date >= DATE '2026-01-02' GROUP BY date)
```

## Tests: is the mean return different from 0, and is there autocorrelation?
```sql
SELECT t_test(x) AS t_and_p, ljung_box(x, 10) AS q_and_p, mean_interval(x, 0.95) AS mean_95
FROM (SELECT array_agg(r ORDER BY date) AS x FROM (
  SELECT date, close / lag(close) OVER (ORDER BY window_start) - 1 AS r
  FROM stocks_day WHERE ticker = 'SPY' AND date >= DATE '2026-01-02') WHERE r IS NOT NULL)
```

## Longest run of days above a moving average
```sql
SELECT ticker, max(days) AS longest_run FROM (
  SELECT ticker, state_count(close > s) OVER (PARTITION BY ticker ORDER BY window_start) AS days
  FROM (SELECT ticker, window_start, close, sma(close, 20) OVER (PARTITION BY ticker ORDER BY window_start) AS s
        FROM stocks_day WHERE ticker IN ('SPY', 'NVDA') AND date >= DATE '2026-01-02'))
GROUP BY ticker ORDER BY ticker
```

## Implied volatility and greeks from option prices
`O:SPY261218C00650000` = underlying, expiry (yymmdd), C or P, strike x 1000.
```sql
SELECT cp, k, close, iv, bs_greeks(s, k, y, 0.035, iv, cp) AS delta_gamma_vega_theta_rho
FROM (SELECT *, implied_volatility(close, s, k, y, 0.035, cp) AS iv
      FROM (SELECT CASE substr(o.ticker, length(o.ticker) - 8, 1) WHEN 'C' THEN 'call' ELSE 'put' END AS cp,
                   CAST(substr(o.ticker, length(o.ticker) - 7) AS DOUBLE) / 1000 AS k, o.close, o.volume, u.close AS s,
                   (DATE '2026-12-18' - DATE '2026-09-16') / 365.0 AS y
            FROM options_day o, (SELECT close FROM stocks_day WHERE date = DATE '2026-09-16' AND ticker = 'SPY') u
            WHERE o.date = DATE '2026-09-16' AND o.ticker LIKE 'O:SPY261218%'))
WHERE iv IS NOT NULL ORDER BY volume DESC LIMIT 10
```

## News: tone, and the words behind it
```sql
SELECT published_utc, title, sentiment_score(title) AS score, sentiment_words(title) AS words
FROM news WHERE date BETWEEN DATE '2026-09-14' AND DATE '2026-09-16' AND array_has(tickers, 'NVDA')
ORDER BY abs(sentiment_score(title)) DESC LIMIT 10
```

## Forecast and trend
A forecast continues the recent pattern. It is not a prediction of the market.
```sql
SELECT holt_winters(array_agg(close ORDER BY date), 5) AS next_5,
       polyfit(array_agg(i ORDER BY date), array_agg(close ORDER BY date), 1)[2] AS trend_per_day
FROM (SELECT date, close, CAST(row_number() OVER (ORDER BY date) AS DOUBLE) AS i
      FROM stocks_day WHERE ticker = 'SPY' AND date >= DATE '2026-06-01')
```

## Calculus on a formula
Variables are x, y, z (or t).
```sql
SELECT deriv('x^2 * ln(x)', 2) AS slope, integral_of('exp(-x^2 / 2) / sqrt(2 * pi)', -1.96, 1.96) AS p95,
       find_root('x^3 - 2', 0, 2) AS root, gradient_at('x^2 * y', [1, 2]) AS gradient
```

## Groups of similar days
```sql
SELECT kmeans(array_agg([r, v]), 3) AS centres_return_and_range
FROM (SELECT close / lag(close) OVER (ORDER BY window_start) - 1 AS r, (high - low) / close AS v
      FROM stocks_day WHERE ticker = 'SPY' AND date >= DATE '2026-01-02')
```

## Train a model
Not a query: call train_model, then predict. Features use the past, `lead` makes the target.
```json
{"name": "spy-move", "kind": "boost", "target": "next_size", "gap_days": 1,
 "sql": "SELECT * FROM (SELECT date, abs(r) AS size, rsi, lead(abs(r)) OVER (ORDER BY date) AS next_size FROM (SELECT date, rsi(close, 14) OVER w AS rsi, close / lag(close) OVER w - 1 AS r FROM stocks_day WHERE ticker = 'SPY' WINDOW w AS (PARTITION BY ticker ORDER BY window_start)))"}
```
Report the metrics of the test days. An `r2` near 0, or an `auc` near 0.5, means that the model found nothing.
