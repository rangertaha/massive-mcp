//! `massive live`: ingest WebSocket feeds into the lake, and manage the
//! systemd user service that runs it.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::{Args, Subcommand};
use massive_core::lake::Lake;
use massive_core::live::{self, Live, LiveStatus};
use massive_core::Config;

pub const SERVICE: &str = "massive-live";

#[derive(Subcommand)]
pub enum LiveCmd {
    /// Ingest live feeds into the lake until stopped (Ctrl-C / SIGTERM),
    /// writing buffered rows every live.flush_secs. This is what the
    /// systemd service runs.
    Run(RunArgs),
    /// Show the running consumer's status (feeds, rows, last write).
    Status,
    /// List the supported feeds.
    Feeds,
    /// Install, enable and start the systemd user service `massive-live`.
    InstallService(InstallArgs),
    /// Stop, disable and remove the systemd user service.
    UninstallService,
}

#[derive(Args)]
pub struct RunArgs {
    /// Feed to ingest (repeatable; default: live.feeds from the config).
    #[arg(long = "feed", value_name = "FEED")]
    feeds: Vec<String>,
    /// Write buffered rows this often, in seconds (default: live.flush_secs).
    #[arg(long)]
    flush_secs: Option<u64>,
}

#[derive(Args)]
pub struct InstallArgs {
    /// Only write and enable the unit; don't start it now.
    #[arg(long)]
    no_start: bool,
}

pub async fn run(cmd: LiveCmd, cfg: &Config) -> Result<()> {
    match cmd {
        LiveCmd::Run(a) => run_live(a, cfg).await,
        LiveCmd::Status => status(cfg),
        LiveCmd::Feeds => {
            for f in live::FEEDS {
                let cluster = if cfg.live.delayed.iter().any(|m| m == f.market) {
                    "delayed"
                } else {
                    "real-time"
                };
                println!("{:<16} {:<10} {:<9} {}", f.name, f.params, cluster, f.description);
            }
            Ok(())
        }
        LiveCmd::InstallService(a) => install_service(a, cfg),
        LiveCmd::UninstallService => uninstall_service(),
    }
}

async fn run_live(a: RunArgs, cfg: &Config) -> Result<()> {
    let mut cfg = cfg.clone();
    if let Some(s) = a.flush_secs {
        cfg.live.flush_secs = s.max(10);
    }
    let lake = Lake::for_config(&cfg, cfg.ensure_data_dir()?)?;
    let consumer = Live::new(&cfg, lake, &a.feeds)?;
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    // Ctrl-C or SIGTERM (systemctl stop): write what is buffered, then exit.
    tokio::spawn(async move {
        shutdown_signal().await;
        eprintln!("stopping: writing buffered rows ...");
        let _ = stop_tx.send(true);
    });
    let s = consumer.status();
    eprintln!("live -> {} (writes every {}s)", s.lake, cfg.live.flush_secs);
    for f in &s.feeds {
        eprintln!("  {:<16} {}", f.feed, f.url);
    }
    // a status line per minute (journalctl --user -u massive-live)
    let reporter = {
        let c = consumer.clone();
        tokio::spawn(async move {
            let mut t = tokio::time::interval(Duration::from_secs(60));
            t.tick().await;
            loop {
                t.tick().await;
                eprintln!("{}", summary(&c.status()));
            }
        })
    };
    let r = consumer.clone().run(stop_rx).await;
    reporter.abort();
    eprintln!("{}", summary(&consumer.status()));
    r
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

fn summary(s: &LiveStatus) -> String {
    let feeds: Vec<String> = s
        .feeds
        .iter()
        .map(|f| {
            format!(
                "{}{} {} written {} buffered",
                f.feed,
                if f.connected { "" } else { " (disconnected)" },
                f.rows_written,
                f.rows_buffered
            )
        })
        .collect();
    let err = s
        .last_flush_error
        .as_deref()
        .map(|e| format!("; last write failed: {e}"))
        .unwrap_or_default();
    format!("{}{err}", feeds.join(" | "))
}

fn status(cfg: &Config) -> Result<()> {
    let lake = Lake::new(cfg.data_dir());
    let running = LiveStatus::is_running(&lake);
    let Some(s) = LiveStatus::read(&lake) else {
        println!("no live feed has run here");
        println!("start one with: massive live run (or: massive live install-service)");
        return Ok(());
    };
    println!(
        "running:    {}{}",
        running,
        if running { format!(" (pid {})", s.pid) } else { String::new() }
    );
    println!("lake:       {}", s.lake);
    let fmt = |t: Option<chrono::DateTime<chrono::Utc>>| {
        t.map(|t| t.format("%Y-%m-%d %H:%M:%S UTC").to_string()).unwrap_or_else(|| "-".into())
    };
    println!("updated:    {}", fmt(s.updated));
    println!("last write: {}", fmt(s.last_flush));
    println!("next write: {}", fmt(s.next_flush));
    println!("files:      {}", s.files_written);
    if let Some(e) = &s.last_flush_error {
        println!("last error: {e}");
    }
    println!();
    println!(
        "{:<14} {:<4} {:>11} {:>8} {:>7} {:>6}  last data (UTC)",
        "feed", "conn", "written", "buffered", "skipped", "reconn"
    );
    for f in &s.feeds {
        println!(
            "{:<14} {:<4} {:>11} {:>8} {:>7} {:>6}  {}",
            f.feed,
            if f.connected { "yes" } else { "no" },
            f.rows_written,
            f.rows_buffered,
            f.rows_skipped,
            f.reconnects,
            f.last_event.map_or("-".into(), |t| t.format("%m-%d %H:%M:%S").to_string())
        );
        if let Some(e) = &f.last_error {
            println!("  {}: {e}", f.feed);
        }
    }
    Ok(())
}

fn unit_path() -> Result<PathBuf> {
    let base = dirs::config_dir().context("no config dir")?;
    Ok(base.join("systemd").join("user").join(format!("{SERVICE}.service")))
}

fn systemctl(args: &[&str]) -> Result<()> {
    let st = std::process::Command::new("systemctl")
        .arg("--user")
        .args(args)
        .status()
        .context("running systemctl (is systemd available?)")?;
    anyhow::ensure!(st.success(), "systemctl --user {} failed", args.join(" "));
    Ok(())
}

fn install_service(a: InstallArgs, cfg: &Config) -> Result<()> {
    anyhow::ensure!(cfg!(target_os = "linux"), "systemd services are Linux only");
    anyhow::ensure!(cfg.api_key.is_some(), "set api_key first (massive config set api_key ...)");
    let exe = std::env::current_exe()?.canonicalize()?;
    let mut env = String::new();
    // pin the config this install used, if it isn't the default lookup
    if let Some(p) = std::env::var_os(massive_core::config::ENV_CONFIG) {
        env.push_str(&format!(
            "Environment={}={}\n",
            massive_core::config::ENV_CONFIG,
            std::path::absolute(PathBuf::from(p))?.display()
        ));
    }
    if let Some(d) = &cfg.data_dir {
        env.push_str(&format!(
            "Environment={}={}\n",
            massive_core::config::ENV_DATA_DIR,
            d.display()
        ));
    }
    let unit = format!(
        "# Installed by `massive live install-service`; remove with `massive live uninstall-service`.\n\
         [Unit]\n\
         Description=massive: live market data (WebSocket) into the lake\n\
         Wants=network-online.target\n\
         After=network-online.target\n\
         \n\
         [Service]\n\
         ExecStart={exe} live run\n\
         {env}\
         Restart=always\n\
         RestartSec=15\n\
         # time to write buffered rows on stop\n\
         TimeoutStopSec=180\n\
         KillSignal=SIGTERM\n\
         Nice=5\n\
         \n\
         [Install]\n\
         WantedBy=default.target\n",
        exe = exe.display()
    );
    let path = unit_path()?;
    std::fs::create_dir_all(path.parent().unwrap())?;
    std::fs::write(&path, unit)?;
    eprintln!("wrote {}", path.display());
    systemctl(&["daemon-reload"])?;
    if a.no_start {
        systemctl(&["enable", SERVICE])?;
    } else {
        systemctl(&["enable", "--now", SERVICE])?;
    }
    eprintln!("service {SERVICE} enabled{}", if a.no_start { "" } else { " and started" });
    eprintln!("  status:  massive live status   (or systemctl --user status {SERVICE})");
    eprintln!("  logs:    journalctl --user -u {SERVICE} -f");
    let linger = std::process::Command::new("loginctl")
        .args(["show-user", &whoami(), "-p", "Linger", "--value"])
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim() == "yes")
        .unwrap_or(false);
    if !linger {
        eprintln!(
            "note: user services stop when you log out. To keep it running (and start at boot):\n  \
             loginctl enable-linger {}",
            whoami()
        );
    }
    Ok(())
}

fn uninstall_service() -> Result<()> {
    let path = unit_path()?;
    let _ = systemctl(&["disable", "--now", SERVICE]);
    if path.exists() {
        std::fs::remove_file(&path)?;
        eprintln!("removed {}", path.display());
    }
    systemctl(&["daemon-reload"])?;
    Ok(())
}

fn whoami() -> String {
    std::env::var("USER").unwrap_or_else(|_| "$USER".into())
}
