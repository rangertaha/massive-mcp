//! `massive doctor`: one-shot health check of configuration, credentials,
//! connectivity, storage, lake integrity and the plan's data access.

use std::time::Duration;

use serde::Serialize;

use crate::access::{self, Access, AccessReport};
use crate::config::Config;
use crate::flatfiles::FlatFiles;
use crate::lake::Lake;

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Ok,
    Warn,
    Fail,
}

#[derive(Debug, Clone, Serialize)]
pub struct Check {
    pub name: String,
    pub status: Status,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct DoctorReport {
    pub checks: Vec<Check>,
    /// Plan access per dataset (fresh with `probe_access`, else cached).
    pub access: Option<AccessReport>,
    /// Whether `access` was probed just now (vs. read from the cache).
    pub access_probed: bool,
}

impl DoctorReport {
    pub fn worst(&self) -> Status {
        let s: Vec<Status> = self.checks.iter().map(|c| c.status).collect();
        if s.contains(&Status::Fail) {
            Status::Fail
        } else if s.contains(&Status::Warn) {
            Status::Warn
        } else {
            Status::Ok
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct DoctorOptions {
    /// Probe which datasets / date ranges the plan can read (≈15 requests per
    /// dataset) and cache the result for plan-aware syncing.
    pub probe_access: bool,
}

/// Connect to the bucket and prove it takes the conditional writes a shared
/// lake commits with (create, then update by ETag, then delete a probe).
fn check_storage(
    spec: &crate::remote::StorageSpec,
    dir: std::path::PathBuf,
) -> anyhow::Result<(Lake, String)> {
    use anyhow::Context;
    let remote = crate::remote::Remote::open(spec)?;
    let probe = format!("state/.doctor-{}.json", crate::remote::run_id());
    for n in 0..2u32 {
        remote
            .update_json::<u32, _>(&probe, |_| Ok(Some(n)))
            .with_context(|| format!("writing a test object to {}", remote.url()))?;
    }
    remote.delete(vec![remote.path(&probe)]);
    let detail = format!("{} (read, write and conditional update ok)", remote.url());
    Ok((Lake::new(dir).with_remote(remote), detail))
}

fn check(name: &str, status: Status, detail: impl Into<String>) -> Check {
    Check { name: name.into(), status, detail: detail.into() }
}

fn gib(b: u64) -> f64 {
    b as f64 / (1u64 << 30) as f64
}

async fn rest_check(cfg: &Config) -> Check {
    let Some(key) = cfg.api_key.as_deref() else {
        return check("rest api key", Status::Warn, "not set (only needed for REST features)");
    };
    let url = format!("{}/v3/reference/tickers?limit=1", cfg.rest_base_url.trim_end_matches('/'));
    let client = match reqwest::Client::builder().timeout(Duration::from_secs(20)).build() {
        Ok(c) => c,
        Err(e) => return check("rest api key", Status::Fail, e.to_string()),
    };
    match client.get(&url).bearer_auth(key).send().await {
        Ok(r) if r.status().is_success() => check("rest api key", Status::Ok, "valid"),
        Ok(r) if r.status().as_u16() == 401 => {
            check("rest api key", Status::Fail, "rejected (HTTP 401): check api_key")
        }
        Ok(r) => check("rest api key", Status::Warn, format!("HTTP {} from {url}", r.status())),
        Err(e) => {
            check("rest api key", Status::Fail, format!("cannot reach {}: {e}", cfg.rest_base_url))
        }
    }
}

/// Summary line for an access report.
pub fn access_summary(r: &AccessReport) -> (Status, String) {
    let count = |f: fn(&Access) -> bool| r.datasets.iter().filter(|d| f(&d.access)).count();
    let full = count(|a| matches!(a, Access::Full));
    let window = count(|a| matches!(a, Access::Window { .. }));
    let none = count(|a| matches!(a, Access::None));
    let unknown = count(|a| matches!(a, Access::Unknown { .. }));
    let status = if unknown > 0 { Status::Warn } else { Status::Ok };
    (
        status,
        format!(
            "{} datasets: {full} full history, {window} limited history, {none} not in plan{} \
             (checked {})",
            r.datasets.len(),
            if unknown > 0 { format!(", {unknown} unknown") } else { String::new() },
            r.checked_at.format("%Y-%m-%d %H:%M UTC")
        ),
    )
}

pub async fn run(cfg: &Config, opts: DoctorOptions) -> DoctorReport {
    let mut checks = vec![];

    let files: Vec<String> = Config::layers()
        .iter()
        .filter(|l| l.exists)
        .map(|l| l.path.display().to_string())
        .collect();
    checks.push(check(
        "config",
        Status::Ok,
        if files.is_empty() { "defaults only".to_string() } else { files.join(", ") },
    ));

    let local = cfg.s3_endpoint.starts_with("file://");
    let keys = cfg.s3_access_key.is_some() && cfg.s3_secret_key.is_some();
    checks.push(match (local, keys) {
        (true, _) => check("flat files keys", Status::Ok, "not needed (local file:// endpoint)"),
        (false, true) => check("flat files keys", Status::Ok, "set"),
        (false, false) => check(
            "flat files keys",
            Status::Fail,
            "missing: massive config set --user s3_access_key/s3_secret_key",
        ),
    });
    checks.push(rest_check(cfg).await);

    let (ff, ff_error) = if local || keys {
        match FlatFiles::new(cfg) {
            Ok(ff) => (Some(ff), None),
            Err(e) => (None, Some(format!("{e:#}"))),
        }
    } else {
        (None, Some("skipped: no credentials".to_string()))
    };
    match &ff {
        Some(ff) => checks.push(match ff.ping().await {
            Ok(t) => check(
                "flat files connection",
                Status::Ok,
                format!("{} ({} ms)", cfg.s3_endpoint, t.as_millis()),
            ),
            Err(e) => {
                check("flat files connection", Status::Fail, crate::sync::summarize_error(&e))
            }
        }),
        None => {
            checks.push(check("flat files connection", Status::Fail, ff_error.unwrap_or_default()))
        }
    }

    let data_dir = cfg.ensure_data_dir();
    match &data_dir {
        Ok(dir) => {
            let probe = dir.join(".massive-write-test");
            let writable = std::fs::write(&probe, b"ok").and_then(|_| std::fs::remove_file(&probe));
            checks.push(match writable {
                Ok(()) => check("data dir", Status::Ok, dir.display().to_string()),
                Err(e) => check(
                    "data dir",
                    Status::Fail,
                    format!("{} is not writable: {e}", dir.display()),
                ),
            });
            if let (Ok(free), Ok(total)) = (fs4::available_space(dir), fs4::total_space(dir)) {
                let low = free < 10 << 30 || (total > 0 && free * 20 < total);
                checks.push(check(
                    "disk space",
                    if low { Status::Warn } else { Status::Ok },
                    format!(
                        "{:.0} GiB free of {:.0} GiB{}",
                        gib(free),
                        gib(total),
                        if low { " — low" } else { "" }
                    ),
                ));
            }
            let lake = match cfg.storage_spec() {
                None => Some(Lake::new(dir)),
                Some(spec) => {
                    let dir = dir.clone();
                    let r = tokio::task::spawn_blocking(move || check_storage(&spec, dir))
                        .await
                        .map_err(anyhow::Error::from)
                        .and_then(|r| r);
                    match r {
                        Ok((lake, detail)) => {
                            checks.push(check("cloud storage", Status::Ok, detail));
                            Some(lake)
                        }
                        Err(e) => {
                            checks.push(check("cloud storage", Status::Fail, format!("{e:#}")));
                            None
                        }
                    }
                }
            };
            let verified = match lake {
                Some(lake) => {
                    tokio::task::spawn_blocking(move || crate::verify::verify(&lake, false))
                        .await
                        .map_err(anyhow::Error::from)
                        .and_then(|r| r)
                }
                None => Err(anyhow::anyhow!("cloud storage unavailable")),
            };
            checks.push(match verified {
                Ok(r) if r.ok() => check(
                    "lake",
                    Status::Ok,
                    format!("{} tables, {} days, {} files", r.tables, r.days, r.files),
                ),
                Ok(r) => check(
                    "lake",
                    Status::Warn,
                    format!("{} issue(s) in {} days; run `massive verify`", r.issues.len(), r.days),
                ),
                Err(e) => check("lake", Status::Fail, format!("{e:#}")),
            });
        }
        Err(e) => checks.push(check("data dir", Status::Fail, format!("{e:#}"))),
    }

    // Plan access: probe now, or report the cached probe.
    let lake = data_dir.as_ref().ok().map(Lake::new);
    let mut access_report = lake.as_ref().and_then(access::load);
    let mut probed = false;
    if opts.probe_access {
        match (&ff, &lake) {
            (Some(ff), Some(lake)) => match ff.discover().await {
                Ok(prefixes) => {
                    let r = access::probe(ff, &prefixes, cfg.download.s3_jobs.max(1)).await;
                    if let Err(e) = access::save(lake, &r) {
                        checks.push(check(
                            "plan access",
                            Status::Warn,
                            format!("not cached: {e:#}"),
                        ));
                    }
                    access_report = Some(r);
                    probed = true;
                }
                Err(e) => checks.push(check(
                    "plan access",
                    Status::Fail,
                    crate::sync::summarize_error(&e),
                )),
            },
            _ => {
                checks.push(check("plan access", Status::Fail, "needs credentials and a data dir"))
            }
        }
    }
    match &access_report {
        Some(r) => {
            let (status, detail) = access_summary(r);
            checks.push(check("plan access", status, detail));
        }
        None if !opts.probe_access => checks.push(check(
            "plan access",
            Status::Warn,
            "unknown; run `massive doctor --access` to check what your plan includes",
        )),
        None => {}
    }

    DoctorReport { checks, access: access_report, access_probed: probed }
}
