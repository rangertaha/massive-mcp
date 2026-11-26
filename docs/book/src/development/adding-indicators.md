# Adding an indicator

Indicators live in `crates/massive-ta/src/indicators/<group>.rs`.

1. Write the function. It receives the input series and the parameters
   (defaults already applied) and returns one series per output, each the
   length of the input. Use `NaN` for missing values and warm-up:

   ```rust
   fn myosc(i: &[&[f64]], p: &[f64]) -> Vec<f64> {
       let n = period(p[0]);
       let fast = crate::core::ema(i[0], n);
       let slow = crate::core::sma(i[0], n * 2);
       zip2(&fast, &slow, |a, b| a - b)
   }
   ```

   Prefer the O(n), NaN-aware primitives in `core.rs` (`sma`, `ema`, `rma`,
   `wma`, `rolling_sum`, `highest`, `lowest`, `stddev`, `linreg`, `atr`, …).

2. Register it with one line in the file's `ALL` array:

   ```rust
   ind!(myosc, "momentum", "EMA minus double-length SMA", [values], [(period, 10)]),
   // several outputs:
   ind!(mybands, "volatility", "…", [high, low, close], [(period, 20)] => [upper, lower]),
   ```

3. Run `cargo test -p massive-ta`. The test harness automatically checks the
   new indicator for naming, output lengths, NaN and short-input handling, and
   that it plans and runs as SQL. Add a value test for the indicator itself.

4. Regenerate the docs catalog: `UPDATE_DOCS=1 cargo test -p massive-ta docs`.

The indicator is then available in SQL, `massive bars`, `massive indicators`
and every MCP indicator tool — no other changes needed.
