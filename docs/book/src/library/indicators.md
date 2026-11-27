# Computing indicators

`massive-ta` works on plain time-ordered `f64` slices; `NaN` marks missing
values and warm-up. Look indicators up by name, inspect their inputs,
parameters and outputs, and run them.

```rust,ignore
{{#include ../../../../crates/massive-ta/examples/compute.rs}}
```

Key API:

| Item | What it gives you |
|---|---|
| `massive_ta::lookup(name)` | `Option<&IndicatorDef>` (case-insensitive) |
| `massive_ta::registry()` | All indicators, sorted by name |
| `massive_ta::suggest(name, n)` | "Did you mean" candidates |
| `IndicatorDef::run(inputs, params)` | `Vec<Vec<f64>>` — one series per output |
| `def.inputs` / `def.params` / `def.outputs` | Names (and parameter defaults) |
| `massive_ta::core::*` | O(n) primitives: `sma`, `ema`, `rma`, `wma`, `stddev`, `highest`, `lowest`, `linreg`, `atr`, … |

## Building SQL safely

The builder turns structured input into SQL and rejects anything that isn't
an indicator call on columns and arithmetic — use it whenever indicator
choices come from users or agents.

```rust,ignore
{{#include ../../../../crates/massive-ta/examples/builder.rs}}
```
