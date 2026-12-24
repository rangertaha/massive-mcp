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
    // 80 columns; the period only where the tickers leave room for it
    let w = r.tickers.iter().map(|t| t.len()).max().unwrap_or(0).max(8);
    let period = |s: &analysis::TickerStats| format!("{} {}", s.first_date, s.last_date);
    println!(
        "{:<w$} {:>8} {:>8} {:>7} {:>6} {:>7} {:>5}{}",
        "ticker",
        "return",
        "annual",
        "vol",
        "sharpe",
        "max dd",
        "beta",
        if w <= 11 { "  period" } else { "" }
    );
    for s in &r.stats {
        println!(
            "{:<w$} {:>8} {:>8} {:>7} {:>6} {:>7} {:>5}{}",
            s.ticker,
            pct(Some(s.total_return)),
            pct(s.annualized_return),
            s.volatility.map(|v| format!("{:.1}%", v * 100.0)).unwrap_or_else(|| "-".into()),
            num(s.sharpe),
            pct(Some(s.max_drawdown)),
            num(s.beta),
            if w <= 11 { format!("  {}", period(s)) } else { String::new() }
        );
    }
    if let (true, Some(s)) = (w > 11, r.stats.first()) {
        println!("period: {}", period(s));
    }
    if r.tickers.len() >= 2 {
        let label =
            |t: &str| t.split_once(':').map_or(t, |x| x.1).chars().take(8).collect::<String>();
        let shown: Vec<String> = r.tickers.iter().take(7).map(|t| label(t)).collect();
        println!("\ncorrelation of daily returns");
        print!("{:<8}", "");
        for t in &shown {
            print!(" {t:>8}");
        }
        println!();
        for (i, t) in shown.iter().enumerate() {
            print!("{t:<8}");
            for j in 0..shown.len() {
                print!(" {:>8}", num(r.correlation[i][j]));
            }
            println!();
        }
        if r.tickers.len() > shown.len() {
            println!("({} more with --json)", r.tickers.len() - shown.len());
        }
    }
    if let Some(b) = &r.benchmark {
        println!("\nbeta vs {b}; returns are price-only (unadjusted, no dividends)");
    }
    for n in &r.notes {
        super::note(&format!("note: {n}"));
    }
    Ok(())
}
