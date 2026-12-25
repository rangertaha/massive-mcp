//! Fill holes and catch up local tables to the latest available day.

use std::sync::Arc;

use anyhow::Result;
use chrono::NaiveDate;
use clap::Args;
use massive_core::lake::Lake;
use massive_core::sync::local_datasets;
use massive_core::{catalog, tickers, Config, SyncRequest, Syncer};

use super::{human_bytes, parse_date};
use crate::progress::BarProgress;

#[derive(Args)]
pub struct BackfillArgs {
    /// Datasets to backfill (default: every local table).
    datasets: Vec<String>,
    /// Start date (default: each table's first local date).
    #[arg(long, value_parser = parse_date)]
    from: Option<NaiveDate>,
    /// End date (default: today).
    #[arg(long, value_parser = parse_date)]
    to: Option<NaiveDate>,
    /// Only report gaps; download nothing.
    #[arg(long)]
    dry_run: bool,
    /// Don't ask for confirmation.
    #[arg(short, long)]
    yes: bool,
    /// Concurrent downloads (default: download.s3_jobs).
    #[arg(long)]
    jobs: Option<usize>,
}

pub async fn run(a: BackfillArgs, cfg: &Config) -> Result<()> {
    let mut cfg = cfg.clone();
    if let Some(j) = a.jobs {
        cfg.download.s3_jobs = j;
    }
    let syncer = Syncer::new(&cfg)?;
    let lake = Lake::for_config(&cfg, cfg.data_dir())?;
    let local = local_datasets(&lake)?;
    let targets: Vec<_> = if a.datasets.is_empty() {
        local
    } else {
        let mut v = vec![];
        for name in &a.datasets {
            let ds = catalog::resolve(name)?;
            let first = local.iter().find(|(d, _)| d.table == ds.table).and_then(|(_, f)| *f);
            v.push((ds, first));
        }
        v
    };
    anyhow::ensure!(!targets.is_empty(), "no local tables; use `massive sync` first");

    let to = a.to.unwrap_or_else(|| chrono::Utc::now().date_naive());
    let mut plans = vec![];
    let mut total = 0u64;
    for (ds, first) in targets {
        let snapshot = tickers::is_snapshot(&ds.prefix).then_some(to);
        let Some(from) = a.from.or(first).or(snapshot) else {
            eprintln!("{}: no local data; pass --from", ds.table);
            continue;
        };
        let req = SyncRequest { dataset: ds.clone(), from, to, force: false };
        let plan = syncer.plan(&req).await?;
        println!(
            "{:<20} {} file(s) missing, {}",
            ds.table,
            plan.files_to_fetch - plan.refresh.len(),
            human_bytes(plan.download_bytes)
        );
        if !plan.refresh.is_empty() {
            println!("    {} recent day(s) to refresh", plan.refresh.len());
        }
        for (x, y) in plan.missing_ranges().iter().take(10) {
            if x == y {
                println!("    {x}");
            } else {
                println!("    {x} .. {y}");
            }
        }
        let extra = plan.missing_ranges().len().saturating_sub(10);
        if extra > 0 {
            println!("    ... {extra} more range(s)");
        }
        if let Some(note) = &plan.access_note {
            super::note(&format!("    note: {note}"));
        }
        total += plan.download_bytes;
        plans.push((ds, plan));
    }
    anyhow::ensure!(
        !plans.is_empty(),
        "nothing to backfill: none of the tables has local data; pass --from"
    );
    if a.dry_run || plans.iter().all(|(_, p)| p.files_to_fetch == 0) {
        return Ok(());
    }
    if !a.yes && !super::sync::confirm(total)? {
        return Ok(());
    }
    let mut failed = 0;
    for (ds, plan) in plans.into_iter().filter(|(_, p)| p.files_to_fetch > 0) {
        eprintln!("backfill {}", ds.table);
        let bars = Arc::new(BarProgress::new(plan.download_bytes, plan.files_to_fetch as u64));
        let report = syncer.run(&ds, &plan, bars.clone()).await?;
        bars.finish();
        eprintln!("  {} ok, {} failed, {} rows", report.files_ok, report.files_failed, report.rows);
        failed += report.files_failed;
    }
    anyhow::ensure!(failed == 0, "{failed} file(s) failed; re-run to retry");
    Ok(())
}
