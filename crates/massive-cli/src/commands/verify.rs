use std::sync::Arc;

use anyhow::Result;
use clap::Args;
use massive_core::lake::Lake;
use massive_core::verify::{self, IssueKind};
use massive_core::{catalog, Config, SyncRequest, Syncer};

use crate::progress::BarProgress;

#[derive(Args)]
pub struct VerifyArgs {
    /// Read every Parquet footer (row counts, corruption). Slower.
    #[arg(long)]
    deep: bool,
    /// Re-download every day with a problem.
    #[arg(long)]
    repair: bool,
    /// Don't ask before repairing.
    #[arg(short, long)]
    yes: bool,
}

pub async fn run(a: VerifyArgs, cfg: &Config) -> Result<()> {
    let lake = Lake::for_config(cfg, cfg.ensure_data_dir()?)?;
    let deep = a.deep || a.repair;
    let r = verify::verify(&lake, deep)?;
    println!(
        "{} tables, {} days, {} files, {} rows{}",
        r.tables,
        r.days,
        r.files,
        r.rows,
        if deep { "" } else { " (fast check; --deep reads every file)" }
    );
    if r.ok() {
        println!("no problems found");
        return Ok(());
    }
    for i in r.issues.iter().take(40) {
        let date = i.date.map(|d| d.to_string()).unwrap_or_default();
        println!(
            "  {:<12} {:<16} {:<10} {}",
            format!("{:?}", i.kind).to_lowercase(),
            i.table,
            date,
            i.detail
        );
    }
    if r.issues.len() > 40 {
        println!("  ... {} more", r.issues.len() - 40);
    }
    let fix = r.repairable();
    if !a.repair {
        if !fix.is_empty() {
            println!("repair with: massive verify --repair");
        }
        anyhow::bail!("{} problem(s) found", r.issues.len());
    }
    if fix.is_empty() {
        println!("nothing repairable (only temporary files)");
        return Ok(());
    }
    let days: usize = fix.values().map(|d| d.len()).sum();
    if !a.yes && !super::sync::confirm_prompt(&format!("Re-download {days} day(s)?"))? {
        return Ok(());
    }
    let syncer = Syncer::new(cfg)?;
    for (table, dates) in &fix {
        let prefix = match lake.read_table_meta(table)? {
            Some(m) => m.prefix,
            None => catalog::resolve(table)?.prefix,
        };
        let mut ds = catalog::resolve(&prefix)?;
        ds.table = table.clone();
        let req = SyncRequest {
            dataset: ds.clone(),
            from: *dates.iter().next().unwrap(),
            to: *dates.iter().next_back().unwrap(),
            force: true,
        };
        let mut plan = syncer.plan(&req).await?;
        plan.files.retain(|f| dates.contains(&f.date));
        plan.files_to_fetch = plan.files.len();
        plan.download_bytes = plan.files.iter().map(|f| f.size).sum();
        eprintln!("repair {table}: {} day(s)", plan.files_to_fetch);
        let bars = Arc::new(BarProgress::new(plan.download_bytes, plan.files_to_fetch as u64));
        let rep = syncer.run(&ds, &plan, bars.clone()).await?;
        bars.finish();
        eprintln!("  {} ok, {} failed", rep.files_ok, rep.files_failed);
    }
    let after = verify::verify(&lake, true)?;
    let left = after.issues.iter().filter(|i| i.kind != IssueKind::StaleTmp).count();
    anyhow::ensure!(left == 0, "{left} problem(s) remain");
    println!("repaired; no problems found");
    Ok(())
}
