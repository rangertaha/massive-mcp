use anyhow::Result;
use chrono::NaiveDate;
use clap::Args;
use massive_core::analysis::{self, AnalyzeRequest};
use massive_core::{Config, Engine};

use super::parse_date;

#[derive(Args)]
pub struct AnalyzeArgs {
    /// Tickers, e.g. AAPL MSFT NVDA.
    #[arg(required = true)]
    tickers: Vec<String>,
    #[arg(long, value_parser = parse_date)]
    from: Option<NaiveDate>,
    #[arg(long, value_parser = parse_date)]
    to: Option<NaiveDate>,
    /// Daily table to use.
    #[arg(short, long, default_value = "stocks_day")]
    table: String,
    /// Benchmark for beta ("none" to skip).
    #[arg(long, default_value = "SPY")]
    benchmark: String,
    /// Bars per year for annualizing (252 stocks, 365 crypto).
    #[arg(long, default_value_t = 252.0)]
    periods_per_year: f64,
    /// Print the full result as JSON.
    #[arg(long)]
    json: bool,
}

fn pct(x: Option<f64>) -> String {
    x.map(|v| format!("{:+.1}%", v * 100.0)).unwrap_or_else(|| "-".into())
}

fn num(x: Option<f64>) -> String {
    x.map(|v| format!("{v:.2}")).unwrap_or_else(|| "-".into())
}

pub async fn run(a: AnalyzeArgs, cfg: &Config) -> Result<()> {
    let engine = Engine::new(cfg).await?;
    let req = AnalyzeRequest {
        table: a.table,
        tickers: a.tickers,
        from: a.from,
        to: a.to,
        benchmark: (!a.benchmark.eq_ignore_ascii_case("none"))
            .then(|| a.benchmark.to_ascii_uppercase()),
        periods_per_year: a.periods_per_year,
    };
    let r = analysis::analyze(&engine, &req).await?;
    if a.json {
        println!("{}", serde_json::to_string_pretty(&r)?);
        return Ok(());
    }
    // 80 columns
    println!(
        "{:<8} {:>9} {:>8} {:>7} {:>6} {:>8} {:>5}  {:<21}",
        "ticker", "return", "annual", "vol", "sharpe", "max dd", "beta", "period"
    );
    for s in &r.stats {
        println!(
            "{:<8} {:>9} {:>8} {:>7} {:>6} {:>8} {:>5}  {} {}",
            s.ticker,
            pct(Some(s.total_return)),
            pct(s.annualized_return),
            s.volatility.map(|v| format!("{:.1}%", v * 100.0)).unwrap_or_else(|| "-".into()),
            num(s.sharpe),
            pct(Some(s.max_drawdown)),
            num(s.beta),
            s.first_date,
            s.last_date
        );
    }
    if r.tickers.len() >= 2 {
        let shown: Vec<&String> = r.tickers.iter().take(8).collect();
        println!("\ncorrelation of daily returns");
        print!("{:<8}", "");
        for t in &shown {
            print!(" {:>7}", t.chars().take(7).collect::<String>());
        }
        println!();
        for (i, t) in shown.iter().enumerate() {
            print!("{:<8}", t.chars().take(8).collect::<String>());
            for j in 0..shown.len() {
                print!(" {:>7}", num(r.correlation[i][j]));
            }
            println!();
        }
    }
    if let Some(b) = &r.benchmark {
        println!("\nbeta vs {b}; returns are price-only (unadjusted, no dividends)");
    }
    for n in &r.notes {
        println!("note: {n}");
    }
    Ok(())
}
