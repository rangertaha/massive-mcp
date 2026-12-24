use std::io::Write;
use std::sync::Arc;

use anyhow::Result;
use chrono::NaiveDate;
use clap::Args;
use massive_core::{catalog, tickers, Config, SyncRequest, Syncer};

use super::{human_bytes, parse_date};
use crate::progress::BarProgress;

#[derive(Args)]
pub struct SyncArgs {
    /// Dataset table name (see `massive datasets --known`) or raw S3 prefix.
    dataset: String,
    /// Start date (inclusive), YYYY-MM-DD. Not needed for `tickers`, which
    /// has no history.
    #[arg(long, value_parser = parse_date)]
    from: Option<NaiveDate>,
    /// End date (inclusive), default today.
    #[arg(long, value_parser = parse_date)]
    to: Option<NaiveDate>,
    /// Only show what would be downloaded.
    #[arg(long)]
    dry_run: bool,
    /// Re-download days already present.
    #[arg(long)]
    force: bool,
    /// Don't ask for confirmation.
    #[arg(short, long)]
    yes: bool,
    /// Concurrent downloads (default from config).
    #[arg(long)]
    jobs: Option<usize>,
    /// Concurrent conversions (default: CPU count).
    #[arg(long)]
    convert_jobs: Option<usize>,
}

/// Ask for confirmation above this size.
const CONFIRM_BYTES: u64 = 10 * 1024 * 1024 * 1024;

/// Confirm large downloads interactively. Returns false if the user declines.
pub fn confirm(bytes: u64) -> Result<bool> {
    if bytes <= CONFIRM_BYTES {
        return Ok(true);
    }
    confirm_prompt(&format!("Download {}?", human_bytes(bytes)))
}

/// Ask a yes/no question on stderr; false unless the user answers yes.
pub fn confirm_prompt(question: &str) -> Result<bool> {
    eprint!("{question} [y/N] ");
    std::io::stderr().flush()?;
    let mut line = String::new();
    std::io::stdin().read_line(&mut line)?;
    let ok = matches!(line.trim(), "y" | "Y" | "yes");
    if !ok {
        eprintln!("aborted");
    }
    Ok(ok)
}

pub async fn run(a: SyncArgs, cfg: &Config) -> Result<()> {
    let mut cfg = cfg.clone();
    if let Some(j) = a.jobs {
        cfg.download.s3_jobs = j;
    }
    if let Some(j) = a.convert_jobs {
        cfg.download.convert_jobs = j;
    }
    let dataset = catalog::resolve(&a.dataset)?;
    let to = a.to.unwrap_or_else(|| chrono::Utc::now().date_naive());
    let from = match a.from {
        Some(d) => d,
        None if tickers::is_snapshot(&dataset.prefix) => to,
        None => anyhow::bail!(
            "say from when: massive sync {} --from 2026-01-01 (or an age like 30d)",
            dataset.table
        ),
    };
    let req = SyncRequest { dataset, from, to, force: a.force };
    anyhow::ensure!(
        req.from <= req.to,
        "the first day ({}) is after the last day ({})",
        req.from,
        req.to
    );

    let syncer = Syncer::new(&cfg)?;
    let plan = syncer.plan(&req).await?;
    eprintln!("dataset:  {} ({})", plan.table, plan.prefix);
    eprintln!("range:    {} .. {}", plan.from, plan.to);
    eprintln!("files:    {} to fetch, {} up to date", plan.files_to_fetch, plan.files_up_to_date);
    if massive_core::news::is_rest(&plan.prefix) || tickers::is_snapshot(&plan.prefix) {
        eprintln!("download: from the REST API (size known once fetched)");
    } else {
        eprintln!("download: {}", human_bytes(plan.download_bytes));
    }
    if let Some(note) = &plan.access_note {
        super::note(&format!("note:     {note}"));
    }
    if a.dry_run || plan.files_to_fetch == 0 {
        return Ok(());
    }
    if !a.yes && !confirm(plan.download_bytes)? {
        return Ok(());
    }

    let bars = Arc::new(BarProgress::new(plan.download_bytes, plan.files_to_fetch as u64));
    let report = syncer.run(&req.dataset, &plan, bars.clone()).await?;
    bars.finish();
    eprintln!(
        "done: {} ok, {} failed, {} rows, {}",
        report.files_ok,
        report.files_failed,
        report.rows,
        human_bytes(report.parquet_bytes)
    );
    for e in &report.errors {
        super::note(&format!("  {e}"));
    }
    if report.files_failed > 0 {
        anyhow::bail!("{} file(s) failed; re-run to retry", report.files_failed);
    }
    Ok(())
}
