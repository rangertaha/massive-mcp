//! Use the indicators as SQL window functions in your own DataFusion session.
//!
//! Run: `cargo run -p massive-ta --example datafusion_sql`

use std::sync::Arc;

use datafusion::arrow::array::{Float64Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::SessionContext;

#[tokio::main]
async fn main() -> datafusion::error::Result<()> {
    let ctx = SessionContext::new();
    // Registers all 420 indicator window functions (rsi, sma, bbands_upper, ...).
    massive_ta::register_all(&ctx);

    // Any table works: Parquet, CSV, or in-memory batches. Here: two tickers.
    let schema = Arc::new(Schema::new(vec![
        Field::new("ticker", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("close", DataType::Float64, false),
    ]));
    let (mut t, mut ts, mut c) = (vec![], vec![], vec![]);
    for (ticker, base) in [("AAA", 50.0), ("BBB", 200.0)] {
        for i in 0..40 {
            t.push(ticker);
            ts.push(i as i64);
            c.push(base + (i as f64 * 0.4).sin() * base * 0.03 + i as f64 * 0.2);
        }
    }
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(t)),
            Arc::new(Int64Array::from(ts)),
            Arc::new(Float64Array::from(c)),
        ],
    )?;
    ctx.register_batch("prices", batch)?;

    // Indicators are computed per partition (ticker), in ORDER BY order.
    let df = ctx
        .sql(
            "SELECT ticker, ts, close,
                    rsi(close, 14)          OVER w AS rsi14,
                    bbands_upper(close, 20) OVER w AS bb_upper,
                    ta_max(close, 10)       OVER w AS high10
             FROM prices
             WINDOW w AS (PARTITION BY ticker ORDER BY ts)
             ORDER BY ticker, ts DESC
             LIMIT 6",
        )
        .await?;
    df.show().await?;
    Ok(())
}
