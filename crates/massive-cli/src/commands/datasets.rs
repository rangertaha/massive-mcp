use anyhow::Result;
use clap::Args;
use massive_core::{catalog, Config, Engine, Syncer};

use super::{human_bytes, short_count, thousands};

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
        println!("no data in {}", engine.lake().location());
        println!("try: massive sync stocks_day --from 2025-01-01");
        return Ok(());
    }
    let w = tables.iter().map(|t| t.name.len()).max().unwrap_or(0).max(5);
    println!("{:<w$} {:>6} {:>8} {:>9}  {:<10}  last", "table", "days", "rows", "size", "first");
    let date = |x: Option<chrono::NaiveDate>| x.map_or("-".to_string(), |d| d.to_string());
    let (n, mut rows, mut bytes) = (tables.len(), 0, 0);
    for t in tables {
        let c = t.coverage;
        rows += c.rows;
        bytes += c.parquet_bytes;
        println!(
            "{:<w$} {:>6} {:>8} {:>9}  {:<10}  {:<10}",
            t.name,
            thousands(c.files as u64),
            short_count(c.rows),
            human_bytes(c.parquet_bytes),
            date(c.first_date),
            date(c.last_date)
        );
    }
    println!(
        "\n{n} tables, {} rows, {}\n{}",
        thousands(rows),
        human_bytes(bytes),
        engine.lake().location()
    );
    Ok(())
}
