use anyhow::Result;
use clap::{Args, Subcommand};
use massive_core::config::Scope;
use massive_core::Config;

#[derive(Subcommand)]
pub enum ConfigCmd {
    /// Print the effective configuration (secrets masked).
    Show,
    /// List config files in precedence order (last wins).
    Path,
    /// Create ./massive.toml (overrides the user config).
    Init,
    /// Set a key, e.g. `massive config set download.s3_jobs 16` ("" unsets).
    Set(SetArgs),
}

#[derive(Args)]
pub struct SetArgs {
    /// Dotted key, e.g. `s3_access_key` or `download.s3_jobs`.
    key: String,
    value: String,
    /// Write to ./massive.toml (default: local if it exists).
    #[arg(long, conflicts_with = "user")]
    local: bool,
    /// Write to the user config.
    #[arg(long)]
    user: bool,
}

pub fn run(cmd: ConfigCmd, effective: &Config) -> Result<()> {
    match cmd {
        ConfigCmd::Show => {
            for l in Config::layers() {
                let state = if l.exists { "" } else { " (absent)" };
                println!("# {:?}: {}{state}", l.scope, l.path.display());
            }
            println!("# data dir: {}", effective.data_dir().display());
            print!("{}", toml::to_string_pretty(&effective.redacted())?);
        }
        ConfigCmd::Path => {
            for l in Config::layers() {
                let mark = if l.exists { "*" } else { " " };
                println!("{mark} {:<8} {}", format!("{:?}", l.scope), l.path.display());
            }
        }
        ConfigCmd::Init => {
            let p = Config::local_path();
            if Config::init_local(&p)? {
                println!("created {}", p.display());
            } else {
                println!("{} already exists", p.display());
            }
        }
        ConfigCmd::Set(a) => {
            let layers = Config::layers();
            let path = if a.local {
                anyhow::ensure!(
                    layers.iter().any(|l| l.scope == Scope::Local),
                    "MASSIVE_CONFIG is set; local config is disabled"
                );
                Config::local_path()
            } else if a.user {
                layers[0].path.clone()
            } else {
                Config::default_write_target()
            };
            Config::set_in_file(&path, &a.key, &a.value)?;
            let verb = if a.value.trim().is_empty() { "unset" } else { "set" };
            println!("{verb} {} in {}", a.key, path.display());
        }
    }
    Ok(())
}
