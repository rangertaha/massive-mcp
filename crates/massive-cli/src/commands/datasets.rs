use anyhow::Result;
use clap::Args;
use massive_core::{catalog, Config, Engine, Syncer};

use super::human_bytes;

#[derive(Args)]
pub struct DatasetsArgs {
    /// List prefixes available in the remote flat-files bucket.
    #[arg(long)]
    remote: bool,
    /// List the built-in dataset catalog.
    #[arg(long, conflicts_with = "remote")]
    known: bool,
}

pub async fn run(a: DatasetsArgs, cfg: &Config) -> Result<()> {
    if a.remote {
        let syncer = Syncer::new(cfg)?;
        let known = catalog::known();
        for p in syncer.flat_files().discover().await? {
            let table = known
                .iter()
                .find(|d| d.prefix == p)
                .map(|d| d.table.clone())
                .unwrap_or_else(|| catalog::table_for_prefix(&p));
            println!("{p:<44} {table}");
        }
        return Ok(());
    }
    if a.known {
        for d in catalog::known() {
            println!("{:<18} {}", d.table, d.prefix);
        }
        return Ok(());
    }
    let engine = Engine::new(cfg).await?;
    let tables = engine.tables().await?;
    if tables.is_empty() {
        println!("no local data in {}", cfg.data_dir().display());
        println!("try: massive sync stocks_day --from 2025-01-01");
        return Ok(());
    }
    // 72 columns wide.
    println!(
        "{:<18} {:>5} {:>13} {:>9} {:<10} {:<10}",
        "table", "files", "rows", "size", "first", "last"
    );
    for t in tables {
        let c = t.coverage;
        let d =
            |x: Option<chrono::NaiveDate>| x.map(|d| d.to_string()).unwrap_or_else(|| "-".into());
        println!(
            "{:<18} {:>5} {:>13} {:>9} {:<10} {:<10}",
            t.name,
            c.files,
            c.rows,
            human_bytes(c.parquet_bytes),
            d(c.first_date),
            d(c.last_date)
        );
    }
    Ok(())
}
