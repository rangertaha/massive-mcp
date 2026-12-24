use anyhow::Result;
use clap::Args;
use massive_core::format::TextFormat;
use massive_core::{tickers, Config, Engine};

#[derive(Args)]
#[command(after_help = "Examples:
  massive tickers nvidia
  massive tickers gold etf
  massive tickers bitcoin --market crypto")]
pub struct TickersArgs {
    /// Symbol or words from the name.
    #[arg(required = true)]
    query: Vec<String>,
    /// Only stocks (includes ETFs), crypto, fx or indices.
    #[arg(short, long)]
    market: Option<String>,
    /// Also show delisted tickers.
    #[arg(long)]
    delisted: bool,
    #[arg(short, long, default_value = "table")]
    format: TextFormat,
    /// Max rows.
    #[arg(short = 'n', long, default_value_t = 20)]
    limit: usize,
}

pub async fn run(a: TickersArgs, cfg: &Config) -> Result<()> {
    let sql = tickers::search_sql(&a.query.join(" "), a.market.as_deref(), !a.delisted)?;
    let engine = Engine::new(cfg).await?;
    anyhow::ensure!(
        engine.table_names().iter().any(|t| t == "tickers"),
        "the ticker list isn't downloaded yet (a few MB); get it with: massive sync tickers"
    );
    let r = engine.query(&sql, a.limit.max(1)).await?;
    if r.rows == 0 {
        eprintln!("no match{}", if a.delisted { "" } else { "; try --delisted" });
        return Ok(());
    }
    super::print_rows(&r.batches, a.format)?;
    if r.truncated {
        eprintln!("(first {} shown; raise --limit for more)", r.rows);
    }
    Ok(())
}
