use anyhow::Result;
use chrono::NaiveDate;
use clap::Args;
use massive_core::format::{render, TextFormat};
use massive_core::screens::{self, MarketRequest, ScreenRequest};
use massive_core::{Config, Engine};

use super::parse_date;

#[derive(Args)]
pub struct MarketArgs {
    /// Day to report (default: latest in the table).
    #[arg(long, value_parser = parse_date)]
    date: Option<NaiveDate>,
    /// Daily aggregate table.
    #[arg(short, long, default_value = "stocks_day")]
    table: String,
    /// Rows per list.
    #[arg(short = 'n', long, default_value_t = 10)]
    top: usize,
    /// Ignore tickers below this price.
    #[arg(long, default_value_t = 1.0)]
    min_price: f64,
    /// Ignore tickers below this volume.
    #[arg(long, default_value_t = 100_000.0)]
    min_volume: f64,
    #[arg(short, long, default_value = "table")]
    format: TextFormat,
}

#[derive(Args)]
pub struct ScreenArgs {
    /// Conditions that must all hold, e.g. "rsi(close,14) < 30"
    /// "close > sma(close,200)". Columns, indicators, numbers, + - * /,
    /// comparisons, AND/OR/NOT.
    #[arg(required = true)]
    conditions: Vec<String>,
    /// Day to screen (default: latest in the table).
    #[arg(long, value_parser = parse_date)]
    date: Option<NaiveDate>,
    #[arg(short, long, default_value = "stocks_day")]
    table: String,
    /// Sort by a column or indicator, e.g. "rsi(close,14)".
    #[arg(long)]
    sort: Option<String>,
    /// Sort descending.
    #[arg(long)]
    desc: bool,
    /// Max rows.
    #[arg(short = 'n', long, default_value_t = 50)]
    limit: usize,
    #[arg(long, default_value_t = 1.0)]
    min_price: f64,
    #[arg(long, default_value_t = 100_000.0)]
    min_volume: f64,
    #[arg(short, long, default_value = "table")]
    format: TextFormat,
    /// Print the generated SQL.
    #[arg(long)]
    show_sql: bool,
}

pub async fn run_market(a: MarketArgs, cfg: &Config) -> Result<()> {
    let engine = Engine::new(cfg).await?;
    let req = MarketRequest {
        table: a.table,
        date: a.date,
        top: a.top,
        min_price: a.min_price,
        min_volume: a.min_volume,
    };
    let m = screens::market_overview(&engine, &req).await?;
    println!("market {} vs {} ({})", m.date, m.prev_date, req.table);
    for w in &m.warnings {
        eprintln!("warning: {w}");
    }
    for (title, r) in [
        ("Top gainers", &m.gainers),
        ("Top losers", &m.losers),
        ("Most active (dollar volume)", &m.most_active),
        ("Unusual volume (vs 20-day avg)", &m.unusual_volume),
    ] {
        println!("\n{title}");
        print!("{}", render(&r.batches, a.format)?);
        if a.format == TextFormat::Table {
            println!();
        }
    }
    Ok(())
}

pub async fn run_screen(a: ScreenArgs, cfg: &Config) -> Result<()> {
    let engine = Engine::new(cfg).await?;
    let req = ScreenRequest {
        table: a.table,
        date: a.date,
        conditions: a.conditions,
        min_price: a.min_price,
        min_volume: a.min_volume,
        sort: a.sort,
        descending: a.desc,
        limit: a.limit,
    };
    let (s, r) = screens::screen(&engine, &req).await?;
    if a.show_sql {
        eprintln!("{}\n", s.sql);
    }
    for w in &s.warnings {
        eprintln!("warning: {w}");
    }
    eprintln!("{} match(es) on {}", r.rows, s.date);
    if r.rows == 0 {
        return Ok(());
    }
    print!("{}", render(&r.batches, a.format)?);
    if a.format == TextFormat::Table {
        println!();
    }
    Ok(())
}
