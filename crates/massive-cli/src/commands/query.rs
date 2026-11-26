use std::path::PathBuf;

use anyhow::Result;
use chrono::NaiveDate;
use clap::Args;
use massive_core::analytics::BarsQuery;
use massive_core::format::{render, TextFormat};
use massive_core::{Config, Engine};

use super::parse_date;

#[derive(Args)]
pub struct QueryArgs {
    /// SQL to run; reads stdin if `-`.
    sql: String,
    /// Output format: table, csv, json.
    #[arg(short, long, default_value = "table")]
    format: TextFormat,
    /// Max rows to print (0 = unlimited).
    #[arg(short, long, default_value_t = 100)]
    limit: usize,
    /// Write the full result to a file (.parquet, .csv, .json) instead of printing.
    #[arg(short, long)]
    out: Option<PathBuf>,
}

#[derive(Args)]
pub struct BarsArgs {
    /// Tickers, e.g. AAPL MSFT.
    #[arg(required = true)]
    tickers: Vec<String>,
    /// Aggregate table.
    #[arg(short, long, default_value = "stocks_day")]
    table: String,
    #[arg(long, value_parser = parse_date)]
    from: Option<NaiveDate>,
    #[arg(long, value_parser = parse_date)]
    to: Option<NaiveDate>,
    /// Indicator expressions, e.g. -i "rsi(close,14)" -i "sma(close,50)".
    #[arg(short, long = "indicator")]
    indicators: Vec<String>,
    #[arg(short, long, default_value = "table")]
    format: TextFormat,
    /// Max rows to print (0 = unlimited).
    #[arg(short, long, default_value_t = 0)]
    limit: usize,
}

pub async fn run(a: QueryArgs, cfg: &Config) -> Result<()> {
    let sql = if a.sql == "-" { std::io::read_to_string(std::io::stdin())? } else { a.sql };
    let engine = Engine::new(cfg).await?;
    if let Some(out) = a.out {
        engine.export(&sql, &out).await?;
        eprintln!("wrote {}", out.display());
        return Ok(());
    }
    print_query(&engine, &sql, a.limit, a.format).await
}

pub async fn run_bars(a: BarsArgs, cfg: &Config) -> Result<()> {
    let mut q = BarsQuery::new(&a.table).with_compact(&a.indicators)?;
    q.tickers = a.tickers;
    q.from = a.from;
    q.to = a.to;
    let sql = q.to_sql()?;
    tracing::debug!(%sql, "bars");
    let engine = Engine::new(cfg).await?;
    print_query(&engine, &sql, a.limit, a.format).await
}

async fn print_query(engine: &Engine, sql: &str, limit: usize, format: TextFormat) -> Result<()> {
    let max = if limit == 0 { usize::MAX } else { limit };
    let r = engine.query(sql, max).await?;
    print!("{}", render(&r.batches, format)?);
    if format == TextFormat::Table {
        println!();
    }
    if r.truncated {
        eprintln!("({} rows shown; more available — raise --limit or use --out)", r.rows);
    }
    Ok(())
}
