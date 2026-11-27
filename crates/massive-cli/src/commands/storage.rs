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
    /// Show the data dir, its size and whether it is available.
    Show,
    /// Copy the lake to DIR, verify it, and make DIR the data dir.
    Move(MoveArgs),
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

pub fn backup(a: MirrorArgs, cfg: &Config) -> Result<()> {
    let src = cfg.data_dir();
    eprintln!("backup {}", src.display());
    eprintln!("    -> {}", a.dir.display());
    run_mirror(&src, &a.dir, &opts(&a))?;
    Ok(())
}

pub fn restore(a: MirrorArgs, cfg: &Config) -> Result<()> {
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
            let dir = cfg.data_dir();
            println!("data dir:  {}", dir.display());
            println!("available: {}", dir.is_dir());
            if dir.is_dir() {
                let (files, bytes) = backup::usage(&dir)?;
                println!("files:     {files}");
                println!("size:      {}", human_bytes(bytes));
            }
        }
        StorageCmd::Move(m) => {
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
