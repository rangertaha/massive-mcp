use anyhow::Result;
use chrono::{Days, Local, NaiveDate};
use clap::Args;

use massive_core::lake::Lake;
use massive_core::prune::{self, PruneKind, PruneRequest};
use massive_core::Config;

use super::{human_bytes, parse_date};

#[derive(Args)]
pub struct PruneArgs {
    /// Delete days before this date (YYYY-MM-DD).
    #[arg(long, value_parser = parse_date, conflicts_with = "keep")]
    before: Option<NaiveDate>,
    /// Keep only the last N days (calendar days, counted from today).
    #[arg(long, value_name = "DAYS")]
    keep: Option<u64>,
    /// Limit --before/--keep to this table (repeatable; default: all tables).
    #[arg(short, long = "table", value_name = "TABLE")]
    tables: Vec<String>,
    /// Delete a whole table (repeatable).
    #[arg(long = "drop", value_name = "TABLE")]
    drop_tables: Vec<String>,
    /// Delete days on disk that the manifest doesn't know (see `verify`).
    #[arg(long)]
    orphans: bool,
    /// Delete query exports (the exports/ dir).
    #[arg(long)]
    exports: bool,
    /// Show what would be deleted, delete nothing.
    #[arg(long)]
    dry_run: bool,
    /// Don't ask for confirmation.
    #[arg(short, long)]
    yes: bool,
}

fn label(k: PruneKind) -> &'static str {
    match k {
        PruneKind::Table => "tables",
        PruneKind::Day => "days",
        PruneKind::Orphan => "orphan days",
        PruneKind::Export => "exports",
        PruneKind::Temp => "temp leftovers",
    }
}

pub fn run(a: PruneArgs, cfg: &Config) -> Result<()> {
    let dir = cfg.data_dir();
    anyhow::ensure!(dir.is_dir(), "data dir {} does not exist", dir.display());
    let lake = Lake::for_config(cfg, dir)?;
    anyhow::ensure!(a.keep != Some(0), "--keep must be at least 1 day");
    let before = match (a.before, a.keep) {
        (Some(d), _) => Some(d),
        (None, Some(n)) => Some(Local::now().date_naive() - Days::new(n.saturating_sub(1))),
        _ => None,
    };
    anyhow::ensure!(
        a.tables.is_empty() || before.is_some(),
        "--table limits --before/--keep; to delete a whole table use --drop"
    );
    let req = PruneRequest {
        drop_tables: a.drop_tables,
        before,
        tables: a.tables,
        orphans: a.orphans,
        exports: a.exports,
    };
    let plan = prune::plan(&lake, &req)?;
    if plan.is_empty() {
        println!("nothing to prune");
        return Ok(());
    }
    for (kind, (n, bytes)) in plan.by_kind() {
        println!("{:<16} {n:>6}  {:>10}", label(kind), human_bytes(bytes));
    }
    for i in plan.items.iter().filter(|i| i.kind == PruneKind::Table) {
        println!("  drop {}", i.table.as_deref().unwrap_or_default());
    }
    if let Some(d) = before {
        let n = plan.items.iter().filter(|i| i.kind == PruneKind::Day).count();
        if n > 0 {
            println!("  days before {d}");
        }
    }
    println!("{:<16} {:>6}  {:>10}", "total", plan.items.len(), human_bytes(plan.bytes));
    if a.dry_run {
        return Ok(());
    }
    if !a.yes && !super::sync::confirm_prompt(&format!("Delete {}?", human_bytes(plan.bytes)))? {
        return Ok(());
    }
    let r = prune::apply(&lake, &plan)?;
    println!(
        "freed {} ({} item(s), {} empty dir(s))",
        human_bytes(r.bytes),
        r.removed,
        r.empty_dirs
    );
    if r.pending > 0 {
        println!(
            "{} file(s) in {} are deleted after an hour (queries may still read them); \
             the next sync or prune removes them",
            r.pending,
            lake.location()
        );
    }
    for (p, e) in r.errors.iter().take(10) {
        eprintln!("  could not remove {}: {e}", p.display());
    }
    anyhow::ensure!(r.errors.is_empty(), "{} item(s) could not be removed", r.errors.len());
    Ok(())
}
