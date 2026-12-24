//! `massive export`: copy tables (or a date range) to a directory.

use std::path::PathBuf;
use std::sync::atomic::AtomicBool;

use anyhow::Result;
use chrono::NaiveDate;
use clap::Args;
use indicatif::{ProgressBar, ProgressStyle};
use massive_core::export::{self, ExportRequest};
use massive_core::lake::Lake;
use massive_core::Config;

use super::{human_bytes, parse_date};

#[derive(Args)]
pub struct ExportArgs {
    /// Target directory, e.g. /mnt/usb/market-data or E:\market-data. Must
    /// exist. It becomes a self-contained lake (Hive-partitioned Parquet).
    dir: PathBuf,
    /// Table to export (repeatable; default: all).
    #[arg(long = "table", value_name = "TABLE")]
    tables: Vec<String>,
    /// First day (inclusive), YYYY-MM-DD.
    #[arg(long, value_parser = parse_date)]
    from: Option<NaiveDate>,
    /// Last day (inclusive), YYYY-MM-DD.
    #[arg(long, value_parser = parse_date)]
    to: Option<NaiveDate>,
    /// Days copied in parallel.
    #[arg(long, default_value_t = 8)]
    jobs: usize,
    /// Only show what would be copied.
    #[arg(long)]
    dry_run: bool,
    /// Then use the copy as the lake (like `massive storage use DIR`).
    #[arg(long = "use")]
    switch: bool,
}

pub fn run(a: ExportArgs, cfg: &Config) -> Result<()> {
    if a.switch && !a.dry_run {
        super::storage::ensure_switchable()?;
    }
    let lake = Lake::for_config(cfg, cfg.ensure_data_dir()?)?;
    let req = ExportRequest { dir: a.dir, tables: a.tables, from: a.from, to: a.to };
    let plan = export::plan(&lake, &req)?;
    eprintln!("export {}", lake.location());
    eprintln!("    -> {}", req.dir.display());
    eprintln!(
        "{} day(s), {} to copy; {} already there",
        plan.days,
        human_bytes(plan.bytes),
        plan.up_to_date
    );
    for (t, days, bytes) in &plan.per_table {
        eprintln!("  {t:<30} {days:>6} day(s) {:>10}", human_bytes(*bytes));
    }
    if let Some(free) = plan.free_bytes {
        eprintln!("{} free on the target", human_bytes(free));
    }
    if a.dry_run {
        if plan.short_by() > 0 {
            eprintln!("does not fit: {} short", human_bytes(plan.short_by()));
        }
        return Ok(());
    }
    if plan.days == 0 {
        return if a.switch {
            super::storage::use_lake(&req.dir.to_string_lossy())
        } else {
            Ok(())
        };
    }
    let pb = ProgressBar::new(plan.bytes);
    pb.set_style(
        ProgressStyle::with_template(
            "copy {bar:24.cyan/blue} {bytes}/{total_bytes} {binary_bytes_per_sec}",
        )
        .unwrap()
        .progress_chars("=> "),
    );
    let r = export::export(&lake, &req, &plan, a.jobs, &|n| pb.inc(n), &AtomicBool::new(false));
    pb.finish_and_clear();
    let r = r?;
    eprintln!("copied {} day(s), {} file(s), {}", r.days, r.files, human_bytes(r.bytes));
    for e in &r.errors {
        eprintln!("  {e}");
    }
    anyhow::ensure!(r.failed == 0, "{} day(s) failed; run again to retry them", r.failed);
    if a.switch {
        return super::storage::use_lake(&req.dir.to_string_lossy());
    }
    let dir = req.dir.display();
    eprintln!("query it once:   massive --data-dir {dir} query \"...\"");
    eprintln!("always use it:   massive storage use {dir}");
    Ok(())
}
