# Indicators

`massive-ta` ports the indicator catalog of
[tamcp](https://github.com/rangertaha/tamcp) to pure Rust: **307 indicators**,
exposed as **420 SQL window functions** (one per output of multi-output
indicators), as a Rust API, and as MCP tools.

## Using them

| Where | How |
|---|---|
| SQL | `rsi(close, 14) OVER (PARTITION BY ticker ORDER BY window_start)` |
| Multi-output | `bbands_upper(close, 20)`, `macd_histogram(close)`, `stoch_k(high, low, close)` |
| Name clashes | `ta_max`, `ta_min`, `ta_median`, `ta_stddev` (DataFusion built-ins keep their names); every function also answers to `ta_<name>` |
| CLI | `massive indicators [-g GROUP] [-s TEXT]`, `massive indicators <name>`, `massive bars AAPL -i "rsi(close,14)" -i "bbands(close,20)"` |
| MCP | `get_bars` (structured specs), `build_indicator_sql`, `compute_indicator`, `describe_indicator`, `list_indicators`, resource `massive://indicators` |
| Rust | `massive_ta::lookup("rsi")?.run(&[&close], &[14.0])`, `massive_ta::builder::Call::new("rsi")?.param("period", 14.0)?` |

Arguments are the series inputs (columns or arithmetic expressions such as
`(high + low) / 2`), then numeric parameters in order. Omitted trailing
parameters take defaults. Moving-average-type parameters are TA-Lib codes:
0=SMA 1=EMA 2=WMA 3=DEMA 4=TEMA 5=TRIMA 6=KAMA 7=MAMA (falls back to SMA) 8=T3.

Candlestick patterns (`cdl*`) return 100 (bullish), -100 (bearish) or 0.

## Groups

| Group | Count |
|---|---|
| momentum | 88 |
| candlestick | 61 |
| overlap | 47 |
| volume | 34 |
| volatility | 23 |
| statistic | 21 |
| price | 10 |
| trend | 9 |
| cycle | 7 |
| operator | 7 |

Not ported (23): the 15 `math` functions and `add`/`sub`/`mult`/`div` (use
DataFusion's own SQL functions and operators), and the model-fitting tools
`garch`, `bsts`, `hmm`, `lstm`.

Names are tamcp's directory names (e.g. `macdhist`, `minusdi`), which are
mostly the TA-Lib names; tamcp's registered aliases like `macd_hist` are not
registered.

## Conventions (all indicators)

- Missing values are `NULL` in SQL / `NaN` in Rust; outputs have the input length.
- Warm-up bars are `NULL` (tamcp returns `0`).
- Division by zero yields `NULL` (tamcp usually returns `0`), except where 0 is
  the meaningful value (e.g. money-flow volume on a zero-range bar).
- A `NULL` or ±inf input (e.g. `close / volume` with zero volume) never poisons
  the rest of a series: rolling windows containing it are `NULL`; recursive
  filters skip the bar and keep state (or restart).
- Every parameter is clamped to ±1,000,000 (`core::MAX_PERIOD`); the builder and
  MCP reject larger values. Parameters must be constants: a column whose value
  varies within a partition is an error.
- Rolling sums, variance, WMA and linear regression are O(n) and numerically
  stable (values are re-centred and sums recomputed every window length).
- No panics on empty, short or gappy input (enforced by tests over every indicator).

## Deliberate differences from tamcp

Chained smoothers start on the first *valid* value of their input instead of
tamcp's zero-filled warm-up. Steady-state values match; the first valid bar is
later and early values differ. Affected: stoch, stochrsi, tsi, smi, qqe, tdi,
rmi, tii, wt, rvi, stc, every `*signal` variant, aoacc, kst, coppock, dpo,
inertia, macdzl, macdv, massi, ulcer, retzscore, thermo, gd, hma, zlhma, cksp,
chandexit, hilo, mama (seeded with the price), efi, eom, tmf, kvo, fve,
cmfsignal, mfisignal, mfismooth, adxsignal, cybercycle.

Bugs fixed rather than copied (from tamcp, or found in the bug hunt):
- `reflex`: slope sign reversed (`(filt[t-n] - filt[t]) / n`, as Ehlers).
- `gaussian`: 4-pole coefficient `2^(1/4) - 1` (was the 2-pole `√2 - 1`).
- `hma` / `zlhma`: final WMA over `floor(√n)` bars (was rounded).
- `sar` / `sarext`: follow TA-Lib's `TA_SAR` (stop clamped to the current and
  previous bar on reversals; extreme point initialised from bar 1).
- `ultosc`: periods sorted so the shortest always has weight 4 (as TA-Lib).
- `decycler`: Ehlers' `0.707·2π/P` (period 4 used to diverge).
- `mfisignal` / `mfismooth`: no money flow at all gives `NULL`, like `mfi`.
- `cmo`: tamcp applies Wilder averaging to a *sum*; the port follows TA-Lib.
  (`vidya` keeps a private copy of tamcp's CMO to match tamcp's VIDYA.)
- `gd`: tamcp's second EMA is seeded from zero padding.
- `ichimoku`: negative displacement would index out of range; it is clamped.
- `mfi`: no flow at all gives `NULL` instead of 100.

Kept as in tamcp:
- **Look-ahead**: `fcb` and `fractal` mark bar *k* using bars *k+1* and *k+2*.
  `ichimoku` chikou is `close[t + displacement]`. Don't use these for backtests.
- `rsi` returns 50 on a perfectly flat window (tamcp: 0).
- `linearregintercept` uses x = 1..period (TA-Lib's intercept minus the slope).
- `skew` / `kurtosis` use population moments.
- `macdfix` is `macd(12, 26, signal)`; `macd` seeds the fast EMA at its own index.
- `obv` starts at the first bar's volume (as TA-Lib).
- ATR-family stops seed ATR at index `period` from TR[1..=period] (as tamcp).
- `htphasor` returns first-stage I1/Q1; `httrendmode` uses tamcp's heuristic.
- `cdlgravestonedoji`, `cdlstalledpattern`, `cdladvanceblock` emit -100;
  `cdlhikkake` signals the bar after the false break (no ±200 confirmation).
- `pvr`: unchanged close counts as "down".

Known differences from TA-Lib that remain (inherited from tamcp):
- ADX family (`adx`, `dx`, `plusdi`, `minusdi`, `plusdm`, `minusdm`,
  `adxsignal`, `csi`): textbook Wilder seeding (mean of n values); TA-Lib seeds
  with n-1 values plus one step. Early values differ (a few %), converging later.
- `adosc`: EMAs seeded differently from TA-Lib (converge within ~100 bars).
- `httrendline`, `htdcphase`, `htsine`: simplified Hilbert pipeline (no
  TA-Lib lag compensation; trendline averaging differs; earlier first value).
- `fve`: tamcp's formula (`close - previous typical price`, unscaled cutoff),
  not Katsanos' original.
- `trange`: bar 0 is `high - low` (TA-Lib: NULL).
- `beta`: regression of `a` on `b`; TA-Lib's BETA divides by var(first input).
- `cdl3linestrike` sign inverted vs TA-Lib; `cdlgapsidesidewhite` bearish case
  needs a black 2nd bar; `cdlbreakaway` closes inside bar 2's body.
- `kvopct` ignores `signal_period`; `thermo` uses the absolute value;
  `crsi` percent rank uses period-1 values with `<`; `kdj` uses 0 on flat ranges.
- Periods of 0, negative or fractional are treated as `max(1, floor(p))`.

## Verification

- 150 unit tests in `massive-ta`, including value tests per group, a harness
  that runs every indicator on synthetic, short, empty and gappy data, and
  regression tests for every bug-hunt finding (huge periods, inf inputs,
  injection attempts, formula fixes).
- An independent bug hunt compared ~120 indicators against textbook/TA-Lib
  reference implementations and stress-tested all 307.
- Every SQL function is planned and executed through DataFusion in tests.
- On real AAPL daily bars (477 bars, 2025-01-02..2026-11-25), SMA, EMA, RSI,
  stddev, Bollinger, MACD/signal and ATR matched an independent Python
  reference to ≤ 1.6e-13 relative error with identical warm-up.

## Adding an indicator

1. Write `fn name(i: &[&[f64]], p: &[f64]) -> Vec<f64>` (or `Vec<Vec<f64>>` for
   several outputs) in `crates/massive-ta/src/indicators/<group>.rs`, using the
   O(n) primitives in `core.rs`.
2. Add one line to that file's `ALL`:
   `ind!(name, "group", "Description", [close], [(period, 14)])`
   or `... => [out1, out2]` for multi-output.
3. `cargo test -p massive-ta`: the harness checks naming, lengths, NaN
   handling and SQL execution automatically.
