use std::sync::Arc;

use anyhow::Result;
use clap::Args;
use indicatif::{ProgressBar, ProgressStyle};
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
    let check = |tables: &[String]| {
        let pb = if deep { ProgressBar::no_length() } else { ProgressBar::hidden() };
        pb.set_style(
            ProgressStyle::with_template("check {bar:24.cyan/blue} {pos}/{len} days {eta}")
                .unwrap()
                .progress_chars("=> "),
        );
        let r = verify::verify_with(&lake, deep, tables, &|done, total| {
            pb.set_length(total as u64);
            pb.set_position(done as u64);
        });
        pb.finish_and_clear();
        r
    };
    let r = check(&[])?;
    println!(
        "{} tables, {} days, {} files, {} rows{}",
        r.tables,
        r.days,
        r.files,
        r.rows,
        if deep { "" } else { " (fast check; --deep reads every file)" }
    );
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
    if r.ok() {
        println!("no problems found");
        return Ok(());
    }
    let (fix, leftovers) = (r.repairable(), r.leftovers());
    if !a.repair {
        if !fix.is_empty() || !leftovers.is_empty() {
            println!("repair with: massive verify --repair");
        }
        anyhow::bail!("{} problem(s) found", r.problems());
    }
    if !leftovers.is_empty() {
        let tables: Vec<String> = leftovers.into_iter().collect();
        let gc = lake.collect_garbage(&tables)?;
        println!("deleted {} leftover upload(s)", gc.orphans.saturating_sub(gc.failed));
        anyhow::ensure!(gc.failed == 0, "{}", gc.error.unwrap_or_default());
        if fix.is_empty() {
            return Ok(());
        }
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
    let after = check(&fix.keys().cloned().collect::<Vec<_>>())?;
    let left = after.issues.iter().filter(|i| i.kind != IssueKind::StaleTmp);
    let left = left.filter(|i| i.kind != IssueKind::Uploading).count();
    anyhow::ensure!(left == 0, "{left} problem(s) remain");
    println!("repaired; no problems found");
    Ok(())
}
