//! Plan (and optionally run) a download from Rust, with your own progress
//! handling, and list gaps in local tables.
//!
//! Plan only:  `cargo run -p massive-core --example sync_plan`
//! Download:   `cargo run -p massive-core --example sync_plan -- --run`

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use chrono::{Days, Utc};
use massive_core::sync::{local_datasets, Progress, SyncEvent};
use massive_core::{catalog, Config, SyncRequest, Syncer};

/// Receive progress events: plug in a progress bar, logging, metrics, ...
#[derive(Default)]
struct Printer {
    bytes: AtomicU64,
}

impl Progress for Printer {
    fn event(&self, e: SyncEvent) {
        match e {
            SyncEvent::BytesDownloaded(n) => {
                self.bytes.fetch_add(n, Ordering::Relaxed);
            }
            SyncEvent::FileDone { date, rows } => println!("  {date}: {rows} rows"),
            SyncEvent::FileFailed { date, error } => println!("  {date}: FAILED {error}"),
            SyncEvent::FileStarted { .. } => {}
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cfg = Config::load()?;
    let syncer = Syncer::new(&cfg)?; // needs Flat Files keys in the config

    // A request = dataset (table name or S3 prefix) + date range.
    let today = Utc::now().date_naive();
    let req = SyncRequest {
        dataset: catalog::resolve("stocks_day")?,
        from: today - Days::new(14),
        to: today,
        force: false, // only days that are missing or changed upstream
    };
    let plan = syncer.plan(&req).await?;
    println!(
        "{}: {} file(s) to fetch ({} bytes), {} up to date",
        plan.table, plan.files_to_fetch, plan.download_bytes, plan.files_up_to_date
    );
    for (from, to) in plan.missing_ranges() {
        println!("  missing {from} .. {to}");
    }

    if std::env::args().any(|a| a == "--run") && plan.files_to_fetch > 0 {
        let progress = Arc::new(Printer::default());
        let report = syncer.run(&req.dataset, &plan, progress.clone()).await?;
        println!(
            "done: {} ok, {} failed, {} rows, {} bytes downloaded",
            report.files_ok,
            report.files_failed,
            report.rows,
            progress.bytes.load(Ordering::Relaxed)
        );
    }

    // Gaps across every local table (what `massive backfill --dry-run` shows).
    let lake = massive_core::lake::Lake::for_config(&cfg, cfg.data_dir())?;
    for (ds, first) in local_datasets(&lake)? {
        let Some(from) = first else { continue };
        let plan = syncer
            .plan(&SyncRequest { dataset: ds.clone(), from, to: today, force: false })
            .await?;
        println!("{:<16} {} missing day(s)", ds.table, plan.files_to_fetch);
    }
    Ok(())
}
