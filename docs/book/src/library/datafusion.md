# Indicators in your own DataFusion

`massive_ta::register_all(&ctx)` adds all 420 indicator window functions to
any DataFusion `SessionContext` — use them over your own Parquet, CSV, or
in-memory data.

```rust,ignore
{{#include ../../../../crates/massive-ta/examples/datafusion_sql.rs}}
```

Notes:

- Partition by instrument and order by time:
  `OVER (PARTITION BY ticker ORDER BY ts)`.
- Inputs may be any numeric type; `NULL`, `NaN` and `±inf` are treated as
  missing.
- Parameters must be constants (a column that varies within a partition is
  an error).
- `massive_ta::sql::functions()` lists every SQL function with its signature.
