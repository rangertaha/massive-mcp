use std::path::PathBuf;

use anyhow::Result;
use chrono::NaiveDate;
use clap::Args;
use massive_core::analytics::BarsQuery;
use massive_core::format::TextFormat;
use massive_core::{Config, Engine, QueryResult};

use super::{note, parse_date, print_rows};

#[derive(Args)]
pub struct QueryArgs {
    /// SQL to run; reads stdin if `-`.
    #[arg(allow_hyphen_values = true)]
    sql: String,
    /// table (fits 80 columns, numbers rounded); csv, json or arrow (exact).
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
#[command(after_help = "Example:
  massive polars \"SELECT ticker, close FROM stocks_day
      WHERE date = DATE '2026-12-01'\" \\
    \"SELECT COUNT(*) AS n, AVG(close) AS mean FROM lake\"
From Python: massive query -f arrow --limit 0 \"...\" gives a stream for
polars.read_ipc_stream().")]
pub struct PolarsArgs {
    /// Query on the lake; its result is loaded into memory.
    lake_sql: String,
    /// Polars SQL on that result, the table `lake`.
    sql: String,
    #[arg(short, long, default_value = "table")]
    format: TextFormat,
    /// Max rows to print (0 = unlimited).
    #[arg(short, long, default_value_t = 100)]
    limit: usize,
}

pub async fn run_polars(a: PolarsArgs, cfg: &Config) -> Result<()> {
    let engine = Engine::new(cfg).await?;
    let r = massive_polars::sql(&engine, &a.lake_sql, &a.sql).await?;
    print_result(&r.head(if a.limit == 0 { usize::MAX } else { a.limit }), a.format)
}

#[derive(Args)]
pub struct BarsArgs {
    /// Tickers, e.g. AAPL MSFT.
    #[arg(required = true)]
    tickers: Vec<String>,
    /// Aggregate table.
    #[arg(short, long, default_value = "stocks_day")]
    table: String,
    /// First day: YYYY-MM-DD, or an age such as 30d, 6m, 1y. Without --from
    /// and --to: the latest 60 days (minute tables: the latest day).
    #[arg(long, value_parser = parse_date)]
    from: Option<NaiveDate>,
    /// Last day.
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
    print_result(&fetch(&engine, &sql, a.limit).await?, a.format)
}

pub async fn run_bars(a: BarsArgs, cfg: &Config) -> Result<()> {
    let mut q = BarsQuery::new(&a.table).with_compact(&a.indicators)?;
    q.tickers = a.tickers;
    q.from = a.from;
    q.to = a.to;
    q.to_sql()?; // report mistakes before opening the lake
    let engine = Engine::new(cfg).await?;
    let recent = q.default_to_recent(&engine, if a.table.contains("minute") { 1 } else { 60 });
    let sql = q.to_sql()?;
    tracing::debug!(%sql, "bars");
    let r = fetch(&engine, &sql, a.limit).await?;
    if r.rows == 0 {
        let days = engine.days(&a.table);
        let covers = match (days.first(), days.last()) {
            (Some(x), Some(y)) => format!("it covers {x} to {y}"),
            _ => "it is empty".into(),
        };
        let names = q.tickers.join(" ");
        anyhow::bail!(
            "no bars for {names} in `{}`; {covers}. To look up a symbol: massive tickers NAME",
            a.table
        );
    }
    print_result(&r, a.format)?;
    if let (true, Some(from)) = (recent, q.from) {
        note(&format!("(from {from}; use --from for more history)"));
    }
    Ok(())
}

async fn fetch(engine: &Engine, sql: &str, limit: usize) -> Result<QueryResult> {
    engine.query(sql, if limit == 0 { usize::MAX } else { limit }).await
}

fn print_result(r: &QueryResult, format: TextFormat) -> Result<()> {
    if format == TextFormat::Arrow {
        use std::io::{IsTerminal, Write};
        let mut out = std::io::stdout();
        anyhow::ensure!(!out.is_terminal(), "arrow is binary: send it to a file or a program");
        out.write_all(&massive_core::format::arrow_stream(r)?)?;
    } else {
        print_rows(&r.batches, format)?;
    }
    if r.truncated {
        eprintln!("(first {} rows; for more use --limit N, or --limit 0 for all)", r.rows);
    }
    Ok(())
}
