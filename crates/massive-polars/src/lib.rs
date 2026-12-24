//! Query results as Polars DataFrames, and Polars SQL on them.
//!
//! DataFusion reads the lake (local or in a bucket) and Polars continues
//! from there:
//!
//! ```no_run
//! # async fn f() -> anyhow::Result<()> {
//! use polars::prelude::*;
//!
//! let engine = massive_core::Engine::new(&massive_core::Config::load()?).await?;
//! let bars = massive_polars::query(
//!     &engine,
//!     "SELECT ticker, date, close FROM stocks_day WHERE date >= DATE '2026-01-01'",
//! )
//! .await?;
//! let mean = bars.lazy().group_by([col("ticker")]).agg([col("close").mean()]).collect()?;
//! # Ok(()) }
//! ```

use std::io::Cursor;

use anyhow::{anyhow, ensure, Result};
use massive_core::datafusion::arrow::ipc::reader::StreamReader;
use massive_core::format::arrow_stream;
use massive_core::{Engine, QueryResult};
pub use polars;
use polars::prelude::*;
use polars::sql::SQLContext;

/// Most rows [`query`] loads into memory.
pub const MAX_ROWS: usize = 20_000_000;
/// Name of the loaded rows in Polars SQL.
pub const TABLE: &str = "lake";

/// A query result as a DataFrame.
pub fn to_polars(r: &QueryResult) -> Result<DataFrame> {
    let bytes = arrow_stream(r)?;
    IpcStreamReader::new(Cursor::new(bytes))
        .finish()
        .map_err(|e| anyhow!("can't convert to Polars: {e}"))
}

/// A DataFrame as a query result, e.g. to print or export it.
pub fn from_polars(mut df: DataFrame) -> Result<QueryResult> {
    let mut bytes = vec![];
    IpcStreamWriter::new(&mut bytes)
        .with_compat_level(CompatLevel::oldest())
        .finish(&mut df)
        .map_err(|e| anyhow!("can't convert from Polars: {e}"))?;
    let r = StreamReader::try_new(Cursor::new(bytes), None)?;
    let schema = r.schema();
    let batches = r.collect::<Result<Vec<_>, _>>()?;
    let rows = batches.iter().map(|b| b.num_rows()).sum();
    Ok(QueryResult { schema, batches, rows, truncated: false })
}

/// Run a query on the lake and load the result.
pub async fn query(engine: &Engine, sql: &str) -> Result<DataFrame> {
    let r = engine.query(sql, MAX_ROWS).await?;
    ensure!(!r.truncated, "more than {MAX_ROWS} rows: select fewer days, tickers or columns");
    to_polars(&r)
}

/// Load the result of `lake_sql` (DataFusion) as table `lake`, then run
/// `polars_sql` on it.
pub async fn sql(engine: &Engine, lake_sql: &str, polars_sql: &str) -> Result<QueryResult> {
    let df = query(engine, lake_sql).await?;
    let q = polars_sql.trim().trim_end_matches(';').to_string();
    let run = move || {
        let mut ctx = SQLContext::new();
        ctx.register(TABLE, df.lazy());
        ctx.execute(&q)?.collect()
    };
    let out = tokio::task::spawn_blocking(run).await?;
    from_polars(out.map_err(|e| anyhow!("Polars: {e}"))?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use massive_core::lake::Lake;

    async fn engine(dir: &std::path::Path) -> Engine {
        Engine::open(Lake::new(dir), 0, std::time::Duration::from_secs(60)).await.unwrap()
    }

    const ROWS: &str = "SELECT CASE WHEN i % 2 = 0 THEN 'A' ELSE 'B' END AS ticker, \
         DATE '2026-01-01' + CAST(i AS INT) AS date, \
         TIMESTAMP '2026-01-01T05:00:00Z' AS t, CAST(i AS DOUBLE) AS close, \
         CASE WHEN i = 3 THEN NULL ELSE i END AS volume, [i, i + 1] AS pair \
         FROM generate_series(1, 10) AS g(i)";

    #[tokio::test]
    async fn round_trip_keeps_values_and_types() {
        let dir = tempfile::tempdir().unwrap();
        let e = engine(dir.path()).await;
        let r = e.query(ROWS, 100).await.unwrap();
        let df = to_polars(&r).unwrap();
        assert_eq!(df.shape(), (10, 6));
        assert_eq!(df.column("volume").unwrap().null_count(), 1);
        assert_eq!(df.column("date").unwrap().dtype(), &DataType::Date);
        let back = from_polars(df).unwrap();
        let csv = |r: &QueryResult| {
            use massive_core::format::{render, TextFormat};
            render(&r.batches, TextFormat::Json).unwrap()
        };
        assert_eq!(csv(&r), csv(&back));
        // no rows still have columns
        let none = e.query(&format!("SELECT * FROM ({ROWS}) WHERE close < 0"), 9).await.unwrap();
        assert_eq!(to_polars(&none).unwrap().shape(), (0, 6));
    }

    #[tokio::test]
    async fn both_engines_agree() {
        let dir = tempfile::tempdir().unwrap();
        let e = engine(dir.path()).await;
        let q = "SELECT ticker, SUM(close) AS s, AVG(volume) AS m FROM lake GROUP BY ticker \
                 ORDER BY ticker;";
        let p = sql(&e, ROWS, q).await.unwrap();
        let d = e.query(&q.replace("lake", &format!("({ROWS})")), 9).await.unwrap();
        let col = |r: &QueryResult, i: usize| format!("{:?}", r.batches[0].column(i));
        assert_eq!((col(&p, 1), col(&p, 2)), (col(&d, 1), col(&d, 2)));
    }

    #[tokio::test]
    async fn polars_sql_cannot_read_files() {
        let dir = tempfile::tempdir().unwrap();
        let e = engine(dir.path()).await;
        let f = dir.path().join("secret");
        std::fs::write(&f, "a,b\n1,2\n").unwrap();
        for read in ["read_csv", "read_parquet", "read_ipc", "read_json"] {
            let q = format!("SELECT * FROM {read}('{}')", f.display());
            assert!(sql(&e, "SELECT 1 AS x", &q).await.is_err(), "{read}");
        }
        let m =
            format!("{:#}", sql(&e, "SELECT 1 AS x", "SELECT nope FROM lake").await.unwrap_err());
        assert!(m.contains("nope"), "{m}");
    }
}
