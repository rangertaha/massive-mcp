use anyhow::Result;
use clap::Args;
use massive_core::access::Access;
use massive_core::doctor::{self, DoctorOptions, Status};
use massive_core::Config;

#[derive(Args)]
pub struct DoctorArgs {
    /// Also check which datasets and date ranges your plan can read (about
    /// 15 small requests per dataset); the result is cached and used by sync.
    #[arg(long)]
    access: bool,
    /// Print the full report as JSON.
    #[arg(long)]
    json: bool,
}

fn mark(s: Status) -> &'static str {
    match s {
        Status::Ok => "[ ok ]",
        Status::Warn => "[warn]",
        Status::Fail => "[FAIL]",
    }
}

pub async fn run(a: DoctorArgs, cfg: &Config) -> Result<()> {
    if a.access {
        eprintln!("checking plan access for every dataset (this takes a minute)...");
    }
    let r = doctor::run(cfg, DoctorOptions { probe_access: a.access }).await;
    if a.json {
        println!("{}", serde_json::to_string_pretty(&r)?);
    } else {
        for c in &r.checks {
            let line = format!("{} {:<22} {}", mark(c.status), c.name, c.detail);
            println!("{}", massive_core::format::wrap(&line, 80, 30));
        }
        if let (Some(acc), true) = (&r.access, a.access) {
            println!("\nplan access (as of {}):", acc.checked_at.format("%Y-%m-%d"));
            for d in &acc.datasets {
                let what = match &d.access {
                    Access::Full => format!(
                        "full     {}..",
                        d.first_file.map(|x| x.to_string()).unwrap_or_default()
                    ),
                    Access::Window { first_readable, .. } => format!("limited  {first_readable}.."),
                    Access::None => "none     not in your plan".into(),
                    Access::Empty => "empty".into(),
                    Access::Unknown { error } => {
                        format!("unknown  {}", error.chars().take(30).collect::<String>())
                    }
                };
                println!("  {:<36} {what}", d.prefix);
            }
        }
    }
    anyhow::ensure!(r.worst() != Status::Fail, "some checks failed");
    Ok(())
}
