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
    /// Switch to another lake: a folder (e.g. on an external drive) or a bucket.
    Use {
        /// Folder holding a lake (from `massive export` or `backup`), an empty
        /// folder to start a new one in, or s3://, gs://, az:// URL.
        target: String,
    },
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
            "the lake is in {} (storage.url); `{what}` works on a local lake. To copy it to a \
             drive: massive export DIR (add --use to switch to the copy)",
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
                if let Some(free) = massive_core::export::free_space(&dir) {
                    println!("free:      {}", human_bytes(free));
                }
            }
        }
        StorageCmd::Use { target } => {
            anyhow::ensure!(
                !data_dir_overridden,
                "--data-dir or MASSIVE_DATA_DIR selects the lake here; leave it out"
            );
            use_lake(&target)?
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

/// Fails when environment variables select the lake: they would override the
/// config file that [`use_lake`] edits.
pub fn ensure_switchable() -> Result<()> {
    for v in [massive_core::config::ENV_DATA_DIR, "MASSIVE_STORAGE_URL"] {
        anyhow::ensure!(
            std::env::var_os(v).is_none_or(|x| x.is_empty()),
            "{v} is set and overrides the config file; unset it first"
        );
    }
    Ok(())
}

/// Point the configuration at another lake, after checking it can be used.
pub fn use_lake(target: &str) -> Result<()> {
    use massive_core::lake::Lake;
    ensure_switchable()?;
    let old = Config::load()?;
    let mut new = old.clone();
    if target.contains("://") {
        new.storage.url = target.trim_end_matches('/').to_string();
        // while the lake was a folder, data_dir was that folder: a bucket
        // must not need its drive as a work dir
        if old.storage_spec().is_none() {
            new.data_dir = None;
        }
    } else {
        let dir = std::path::absolute(target)?;
        anyhow::ensure!(
            dir.is_dir(),
            "{} does not exist. If it is on an external drive, is the drive mounted? To start a \
             new lake there, create the folder first",
            dir.display()
        );
        let has_lake = dir.join("state").join("manifest.json").is_file();
        let empty = std::fs::read_dir(&dir)?.next().is_none();
        anyhow::ensure!(
            has_lake || empty,
            "{} has files but no lake in it. Copy one there with `massive export {}`, or choose \
             an empty folder",
            dir.display(),
            dir.display()
        );
        new.use_data_dir(dir);
    }
    let lake = Lake::for_config(&new, new.data_dir())?;
    let tables = lake.load_manifest()?.tables.len();
    let was = Lake::for_config(&old, old.data_dir()).map(|l| l.location());

    let path = Config::default_write_target();
    let dir = new.data_dir.as_ref().map(|d| d.to_string_lossy().into_owned()).unwrap_or_default();
    Config::set_in_file(&path, "data_dir", &dir)?;
    Config::set_in_file(&path, "storage.url", &new.storage.url)?;
    let now = Config::load()?;
    anyhow::ensure!(
        now.storage.url == new.storage.url && now.data_dir() == new.data_dir(),
        "saved in {}, but another config file or a MASSIVE_* variable still selects a different \
         lake (see `massive config show`)",
        path.display()
    );
    eprintln!("now using  {} ({tables} tables)", lake.location());
    match was {
        Ok(was) if was != lake.location() => eprintln!("before     {was} (unchanged)"),
        _ => {}
    }
    eprintln!("saved in   {}", path.display());
    eprintln!("restart your AI app and `massive live` if they are running: they keep the old lake");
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
