//! `massive` — download Massive market data into a Parquet lake and query it with DataFusion.

mod commands;
mod progress;

use std::process::ExitCode;

use anyhow::Result;
use clap::{Parser, Subcommand};
use massive_core::Config;

// mimalloc is markedly faster than the system allocators (glibc / Windows HeapAlloc)
// for DataFusion's many short-lived Arrow buffers.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const EXAMPLES: &str = "Examples:
  massive datasets                          what is in the lake
  massive tickers nvidia                    find a symbol by name
  massive bars AAPL --from 6m -i \"rsi(close,14)\"
  massive screen \"rsi(close,14) < 30\"
  massive backfill                          catch up to today
  massive export /mnt/usb/lake --use        copy to a drive and use it

Dates are YYYY-MM-DD, today, yesterday, or an age such as 30d, 6m, 1y.";

#[derive(Parser)]
#[command(name = "massive", version, about, long_about = None, max_term_width = 80, after_help = EXAMPLES)]
struct Cli {
    /// Use the lake in this folder, e.g. on an external drive, instead of the
    /// configured one (also MASSIVE_DATA_DIR).
    #[arg(long, global = true)]
    data_dir: Option<std::path::PathBuf>,

    /// Log level filter (also RUST_LOG), e.g. `info`, `massive_core=debug`.
    #[arg(long, global = true, default_value = "warn")]
    log: String,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Show or edit configuration.
    #[command(subcommand)]
    Config(commands::config::ConfigCmd),
    /// List datasets (local tables, known datasets, or remote bucket prefixes).
    Datasets(commands::datasets::DatasetsArgs),
    /// Download flat files for a dataset and date range into the lake.
    Sync(commands::sync::SyncArgs),
    /// Fill missing days and catch up local tables to today.
    Backfill(commands::backfill::BackfillArgs),
    /// Run read-only SQL against the lake.
    Query(commands::query::QueryArgs),
    /// Load a query result into Polars and run Polars SQL on it.
    Polars(commands::query::PolarsArgs),
    /// OHLCV bars with indicators for one or more tickers.
    Bars(commands::query::BarsArgs),
    /// Find a ticker by symbol or company, fund, coin or index name.
    Tickers(commands::tickers::TickersArgs),
    /// List technical indicators (SQL window functions).
    Indicators(commands::indicators::IndicatorsArgs),
    /// Market overview for a day: gainers, losers, most active, unusual volume.
    Market(commands::market::MarketArgs),
    /// Screen the whole market by indicator conditions.
    Screen(commands::market::ScreenArgs),
    /// Returns, volatility, drawdown, beta and correlation for tickers.
    Analyze(commands::analyze::AnalyzeArgs),
    /// Train, list, show, run and delete models (regression, trees, neural networks).
    #[command(subcommand)]
    Model(commands::model::ModelCmd),
    /// SQL functions for statistics, time series, matrices, 3D, text and models.
    Functions(commands::model::FunctionsArgs),
    /// Check keys, connectivity, storage, lake and plan access.
    Doctor(commands::doctor::DoctorArgs),
    /// Free disk space: delete old days, tables, exports, leftovers.
    Prune(commands::prune::PruneArgs),
    /// Check the lake's integrity (and --repair it).
    Verify(commands::verify::VerifyArgs),
    /// Copy tables (or a date range) to a folder, e.g. an external drive.
    Export(commands::export::ExportArgs),
    /// Mirror the lake to a backup dir (e.g. external drive).
    Backup(commands::storage::MirrorArgs),
    /// Restore the lake from a backup dir.
    Restore(commands::storage::MirrorArgs),
    /// Show, switch, move (e.g. onto an external drive) or push the lake to cloud storage.
    #[command(subcommand)]
    Storage(commands::storage::StorageCmd),
    /// Live WebSocket feeds into the lake (run, status, systemd service).
    #[command(subcommand)]
    Live(commands::live::LiveCmd),
    /// Run the MCP server on stdio.
    Mcp,
}

fn init_logging(level: &str) {
    use std::io::IsTerminal;
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(level));
    // Logs always go to stderr: stdout carries MCP protocol / query output.
    let log = tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr);
    if std::io::stderr().is_terminal() {
        log.without_time().with_target(false).init();
    } else {
        log.with_ansi(false).init();
    }
}

fn fail(message: &str) {
    use massive_core::format::{wrap, WIDTH};
    eprintln!("{}", wrap(&format!("error: {message}"), WIDTH, 2));
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(c) => c,
        // help and version
        Err(e) if !e.use_stderr() => e.exit(),
        Err(e) => {
            let text = e.render().to_string();
            fail(text.trim().trim_start_matches("error: "));
            return ExitCode::from(2);
        }
    };
    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            fail(&massive_core::errors::message(&e));
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<()> {
    init_logging(&cli.log);

    // A broken config must not lock the user out of fixing it with `config`.
    let data_dir_overridden = cli.data_dir.is_some()
        || std::env::var_os(massive_core::config::ENV_DATA_DIR).is_some_and(|v| !v.is_empty());
    let mut cfg = match Config::load() {
        Ok(c) => c,
        Err(e) if matches!(cli.command, Command::Config(_)) => {
            eprintln!("warning: config not loaded ({e:#}); using defaults");
            Config::default()
        }
        Err(e) => return Err(e),
    };
    if let Some(d) = cli.data_dir {
        cfg.use_data_dir(d);
    }

    match cli.command {
        Command::Config(c) => commands::config::run(c, &cfg),
        Command::Datasets(a) => commands::datasets::run(a, &cfg).await,
        Command::Sync(a) => commands::sync::run(a, &cfg).await,
        Command::Backfill(a) => commands::backfill::run(a, &cfg).await,
        Command::Query(a) => commands::query::run(a, &cfg).await,
        Command::Polars(a) => commands::query::run_polars(a, &cfg).await,
        Command::Bars(a) => commands::query::run_bars(a, &cfg).await,
        Command::Tickers(a) => commands::tickers::run(a, &cfg).await,
        Command::Indicators(a) => commands::indicators::run(a),
        Command::Market(a) => commands::market::run_market(a, &cfg).await,
        Command::Screen(a) => commands::market::run_screen(a, &cfg).await,
        Command::Analyze(a) => commands::analyze::run(a, &cfg).await,
        Command::Model(c) => commands::model::run(c, &cfg).await,
        Command::Functions(a) => commands::model::functions(a),
        Command::Doctor(a) => commands::doctor::run(a, &cfg).await,
        Command::Verify(a) => commands::verify::run(a, &cfg).await,
        Command::Prune(a) => commands::prune::run(a, &cfg),
        Command::Export(a) => commands::export::run(a, &cfg),
        Command::Backup(a) => commands::storage::backup(a, &cfg),
        Command::Restore(a) => commands::storage::restore(a, &cfg),
        Command::Storage(c) => commands::storage::storage(c, &cfg, data_dir_overridden),
        Command::Live(c) => commands::live::run(c, &cfg).await,
        Command::Mcp => massive_mcp::serve_stdio(cfg).await,
    }
}
