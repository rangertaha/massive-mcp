//! Query your local lake from Rust: raw SQL, and OHLCV bars with indicators.
//!
//! Uses the same config and data directory as the `massive` CLI.
//! Run: `cargo run -p massive-core --example query_lake`

use massive_core::analytics::BarsQuery;
use massive_core::format::{render, TextFormat};
use massive_core::{Config, Engine};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Same layered config as the CLI (user config, ./massive.toml, env vars).
    let cfg = Config::load()?;
    // Registers every table in the lake plus all indicator SQL functions.
    let engine = Engine::new(&cfg).await?;
    println!("tables: {:?}", engine.table_names());

    // Coverage per table comes from the sync manifest (cheap, no scan).
    for t in engine.tables().await? {
        println!(
            "{:<16} {:>12} rows  {:?} .. {:?}",
            t.name, t.coverage.rows, t.coverage.first_date, t.coverage.last_date
        );
    }

    // Read-only SQL with a row cap; `truncated` tells you if more rows exist.
    let r = engine
        .query(
            "SELECT ticker, count(*) AS days, avg(close) AS avg_close
             FROM stocks_day
             WHERE ticker IN ('AAPL', 'MSFT') AND date >= DATE '2025-01-01'
             GROUP BY ticker ORDER BY ticker",
            100,
        )
        .await?;
    println!("{}", render(&r.batches, TextFormat::Table)?);

    // Bars + indicators without writing SQL. Indicators warm up on earlier
    // history; `from` only trims the rows returned.
    let mut bars = BarsQuery::new("stocks_day")
        .with_compact(&["rsi(close, 14)".into(), "bbands(close, 20)".into()])?;
    bars.tickers = vec!["AAPL".into()];
    bars.from = chrono::NaiveDate::from_ymd_opt(2026, 11, 18);
    let r = engine.query(&bars.to_sql()?, 10).await?;
    println!("{}", render(&r.batches, TextFormat::Csv)?);

    // Full results to a file (Parquet/CSV/JSON by extension).
    let out = engine.lake().exports_dir().join("aapl_2025.parquet");
    engine.export("SELECT * FROM stocks_day WHERE ticker = 'AAPL'", &out).await?;
    println!("wrote {}", out.display());
    Ok(())
}
