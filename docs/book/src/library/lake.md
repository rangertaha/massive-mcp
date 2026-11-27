# Querying the lake

`massive_core::Engine` is the query engine the CLI and MCP server use: it
registers every table in your lake (with partition pruning and declared sort
order) and all indicator functions, and runs read-only SQL with a row cap,
timeout and memory limit.

```rust,ignore
{{#include ../../../../crates/massive-core/examples/query_lake.rs}}
```

Key API:

| Item | What it does |
|---|---|
| `Config::load()` | Layered config, exactly like the CLI |
| `Engine::new(&cfg)` / `Engine::open(lake, mem_mb, timeout)` | Open the lake |
| `engine.query(sql, max_rows)` | `QueryResult { schema, batches, rows, truncated }` |
| `engine.dataframe(sql)` | A DataFusion `DataFrame` for further processing |
| `engine.export(sql, path)` | Full result to `.parquet` / `.csv` / `.json` |
| `engine.tables()` | Tables with columns and date coverage |
| `analytics::BarsQuery` | Bars + indicators → SQL, with correct warm-up |
| `format::render(batches, TextFormat)` | Table / CSV / JSON text |
