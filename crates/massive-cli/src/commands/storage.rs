//! Backups and storage location (e.g. external drives).

use std::path::PathBuf;

use anyhow::Result;
use clap::{Args, Subcommand};
use indicatif::{ProgressBar, ProgressStyle};
use massive_core::backup::{self, MirrorOptions, MirrorReport};
use massive_core::Config;

use super::human_bytes;

#[derive(Args)]
pub struct MirrorArgs {
    /// Directory on the backup drive, e.g. /mnt/usb/massive or E:\massive.
    dir: PathBuf,
    /// Delete files at the target that are gone from the source.
    #[arg(long)]
    delete: bool,
    /// Include exported query results.
    #[arg(long)]
    exports: bool,
    /// Show what would be copied.
    #[arg(long)]
    dry_run: bool,
    /// backup: allow --delete to remove more than half of the target's files.
    /// restore: allow restoring into a lake that already has data.
    #[arg(long)]
    force: bool,
}

#[derive(Subcommand)]
pub enum StorageCmd {
    /// Show where the lake is, its size and whether it is available.
    Show,
    /// Copy the lake to DIR, verify it, and make DIR the data dir.
    Move(MoveArgs),
    /// Copy the local lake into cloud storage and keep the lake there.
    Push(PushArgs),
}

#[derive(Args)]
pub struct PushArgs {
    /// Bucket URL: s3://bucket/prefix, gs://bucket/prefix or az://container/prefix.
    /// Options (region, endpoint, credentials) come from [storage.options] and
    /// the AWS_* / GOOGLE_* / AZURE_* environment variables.
    url: String,
    /// Parallel uploads (days at a time).
    #[arg(long, default_value_t = 8)]
    jobs: usize,
    /// Only copy; don't set storage.url in the config.
    #[arg(long)]
    no_switch: bool,
    /// Write storage.url to ./massive.toml instead of the default.
    #[arg(long)]
    local: bool,
}

#[derive(Args)]
pub struct MoveArgs {
    /// New data dir, e.g. /mnt/external/massive.
    dir: PathBuf,
    /// Write the new data_dir to ./massive.toml instead of the default.
    #[arg(long)]
    local: bool,
}

fn opts(a: &MirrorArgs) -> MirrorOptions {
    MirrorOptions {
        include_exports: a.exports,
        delete: a.delete,
        dry_run: a.dry_run,
        force: a.force,
    }
}

fn run_mirror(
    src: &std::path::Path,
    dst: &std::path::Path,
    o: &MirrorOptions,
) -> Result<MirrorReport> {
    let total = backup::plan_bytes(src, dst, o)?;
    let pb = ProgressBar::new(total);
    pb.set_style(
        ProgressStyle::with_template(
            "copy {bar:24.cyan/blue} {bytes}/{total_bytes} {binary_bytes_per_sec}",
        )
        .unwrap()
        .progress_chars("=> "),
    );
    let r = backup::mirror(src, dst, o, &|n| pb.inc(n));
    pb.finish_and_clear();
    let r = r?;
    let verb = if o.dry_run { "would copy" } else { "copied" };
    eprintln!("{verb} {} file(s), {}", r.copied, human_bytes(r.bytes_copied));
    eprintln!("unchanged {} file(s); deleted {}", r.skipped, r.deleted);
    Ok(r)
}

/// Backup, restore and move copy directories; a bucket has its own tools
/// (versioning, replication) for that.
fn ensure_local_lake(cfg: &Config, what: &str) -> Result<()> {
    if let Some(spec) = cfg.storage_spec() {
        anyhow::bail!(
            "the lake is in {} (storage.url); `{what}` works on a local lake. Use the \
             provider's versioning or replication to back up a bucket",
            spec.url
        );
    }
    Ok(())
}

pub fn backup(a: MirrorArgs, cfg: &Config) -> Result<()> {
    ensure_local_lake(cfg, "backup")?;
    let src = cfg.data_dir();
    eprintln!("backup {}", src.display());
    eprintln!("    -> {}", a.dir.display());
    run_mirror(&src, &a.dir, &opts(&a))?;
    Ok(())
}

pub fn restore(a: MirrorArgs, cfg: &Config) -> Result<()> {
    ensure_local_lake(cfg, "restore")?;
    anyhow::ensure!(
        a.dir.join(backup::MARKER).exists(),
        "{} is not a massive backup (no {})",
        a.dir.display(),
        backup::MARKER
    );
    let dst = cfg.ensure_data_dir()?;
    // Restoring over a lake that has data would replace its (newer) manifest
    // with the backup's.
    anyhow::ensure!(
        a.force || !dst.join("state").join("manifest.json").exists(),
        "{} already contains a lake; restore into an empty data dir, or pass --force \
         to overwrite it with the backup's state",
        dst.display()
    );
    eprintln!("restore {}", a.dir.display());
    eprintln!("     -> {}", dst.display());
    run_mirror(&a.dir, &dst, &opts(&a))?;
    Ok(())
}

/// `data_dir_overridden`: the data dir came from `--data-dir` or
/// `MASSIVE_DATA_DIR`, so changing the config file would have no effect.
pub fn storage(cmd: StorageCmd, cfg: &Config, data_dir_overridden: bool) -> Result<()> {
    match cmd {
        StorageCmd::Show => {
            if let Some(spec) = cfg.storage_spec() {
                let lake = massive_core::lake::Lake::for_config(cfg, cfg.data_dir())?;
                let m = lake.load_manifest()?;
                let (mut days, mut bytes) = (0, 0);
                for t in m.tables.keys() {
                    let c = m.coverage(t);
                    days += c.files;
                    bytes += c.parquet_bytes;
                }
                println!("storage:   {}", spec.url);
                println!("tables:    {}", m.tables.len());
                println!("days:      {days}");
                println!("size:      {}", human_bytes(bytes));
                println!("pending:   {} replaced file(s) awaiting deletion", m.garbage.len());
                println!("work dir:  {} (staging, exports, caches)", cfg.data_dir().display());
                return Ok(());
            }
            let dir = cfg.data_dir();
            println!("data dir:  {}", dir.display());
            println!("available: {}", dir.is_dir());
            if dir.is_dir() {
                let (files, bytes) = backup::usage(&dir)?;
                println!("files:     {files}");
                println!("size:      {}", human_bytes(bytes));
            }
        }
        StorageCmd::Push(p) => push(p, cfg)?,
        StorageCmd::Move(m) => {
            ensure_local_lake(cfg, "storage move")?;
            anyhow::ensure!(
                !data_dir_overridden,
                "the data dir is set by --data-dir or MASSIVE_DATA_DIR, which override the \
                 config file; move the data yourself (massive backup <dir>) and update that \
                 setting instead"
            );
            let src = cfg.data_dir();
            let o = MirrorOptions::default();
            eprintln!("move {}", src.display());
            eprintln!("  -> {}", m.dir.display());
            if src.join("state").join("manifest.json").is_file() {
                run_mirror(&src, &m.dir, &o)?;
                backup::verify(&src, &m.dir)?;
                eprintln!("verified copy");
            } else {
                std::fs::create_dir_all(&m.dir)?;
            }
            let path = if m.local { Config::local_path() } else { Config::default_write_target() };
            let abs = std::path::absolute(&m.dir)?;
            Config::set_in_file(&path, "data_dir", &abs.to_string_lossy())?;
            eprintln!("data_dir = {}", abs.display());
            eprintln!("saved in   {}", path.display());
            if src.join("state").join("manifest.json").is_file() {
                eprintln!("old data left in place; remove it when ready:");
                eprintln!("  {}", src.display());
            }
        }
    }
    Ok(())
}

fn push(p: PushArgs, cfg: &Config) -> Result<()> {
    use massive_core::lake::Lake;
    use massive_core::remote::{self, Remote, StorageSpec};
    anyhow::ensure!(
        cfg.storage_spec().is_none_or(|s| s.url != p.url),
        "the lake is already in {}",
        p.url
    );
    let dir = cfg.data_dir();
    let local = Lake::new(&dir);
    let spec = StorageSpec { url: p.url.clone(), options: cfg.storage.options.clone() };
    let dst = Lake::new(&dir).with_remote(Remote::open(&spec)?);
    let total: u64 = {
        let m = local.load_manifest()?;
        m.tables.keys().map(|t| m.coverage(t).parquet_bytes).sum()
    };
    eprintln!("push {}", local.location());
    eprintln!("  -> {}", dst.location());
    let pb = ProgressBar::new(total);
    pb.set_style(
        ProgressStyle::with_template(
            "upload {bar:24.cyan/blue} {bytes}/{total_bytes} {binary_bytes_per_sec}",
        )
        .unwrap()
        .progress_chars("=> "),
    );
    let r = remote::push(&local, &dst, p.jobs, &|n| pb.inc(n));
    pb.finish_and_clear();
    let r = r?;
    eprintln!("uploaded {} day(s), {}; {} already there", r.days, human_bytes(r.bytes), r.skipped);
    if r.missing > 0 {
        eprintln!(
            "{} day(s) in the manifest have no files locally (run `massive verify`)",
            r.missing
        );
    }
    if p.no_switch {
        return Ok(());
    }
    let path = if p.local { Config::local_path() } else { Config::default_write_target() };
    Config::set_in_file(&path, "storage.url", &p.url)?;
    eprintln!("storage.url = {}", p.url);
    eprintln!("saved in      {}", path.display());
    eprintln!("the local copy in {} is no longer used; remove it when ready", local.location());
    Ok(())
}
