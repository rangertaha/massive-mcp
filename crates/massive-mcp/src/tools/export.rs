//! Export tools: copy tables (or a date range) from the lake to a folder,
//! e.g. an external drive, as a background job. Guarded by `mcp.allow_export`.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use massive_core::export::{self, ExportReport, ExportRequest};

/// Final counts of an export.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct ExportResult {
    pub days: usize,
    pub files: usize,
    pub bytes: u64,
    /// Days skipped because the folder already had them.
    pub up_to_date: usize,
    pub failed: usize,
    /// First errors (re-run export_start to retry failed days).
    pub errors: Vec<String>,
}

impl From<ExportReport> for ExportResult {
    fn from(r: ExportReport) -> Self {
        Self {
            days: r.days,
            files: r.files,
            bytes: r.bytes,
            up_to_date: r.up_to_date,
            failed: r.failed,
            errors: r.errors,
        }
    }
}
use rmcp::handler::server::wrapper::{Json, Parameters};
use rmcp::schemars::{self, JsonSchema};
use rmcp::{tool, tool_router};
use serde::{Deserialize, Serialize};

use super::parse_date;
use super::sync::gib;
use crate::jobs::JobState;
use crate::server::MassiveServer;

fn e<E: std::fmt::Display>(err: E) -> String {
    format!("{err:#}")
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ExportArgs {
    /// Absolute path of an EXISTING directory to copy into, e.g.
    /// `/mnt/usb/market-data` or `E:\\market-data`. It becomes a self-contained
    /// lake (Hive-partitioned Parquet + manifest) that DuckDB, Polars, Spark or
    /// massive itself (`--data-dir`) can read. Never created implicitly: ask the
    /// user for the path and make sure the drive is mounted.
    pub dir: String,
    /// Tables to export (names from list_datasets); empty = all tables.
    #[serde(default)]
    pub tables: Vec<String>,
    /// First day YYYY-MM-DD (inclusive); omit for the beginning.
    pub from: Option<String>,
    /// Last day YYYY-MM-DD (inclusive); omit for the latest.
    pub to: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ExportPlanOutput {
    pub dir: String,
    /// Where the data comes from: a local directory or a bucket URL.
    pub source: String,
    pub tables: Vec<String>,
    /// Days that would be copied.
    pub days: usize,
    /// Their size in GiB (Parquet, copied as is).
    pub gib: f64,
    /// Free space on the target drive in GiB, if known.
    pub free_gib: Option<f64>,
    /// Whether it fits (export_start refuses otherwise).
    pub fits: bool,
    /// What each table adds, largest first.
    pub per_table: Vec<TableExport>,
    /// Days already in the target from an earlier export (skipped).
    pub up_to_date: usize,
    pub next_steps: Vec<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct TableExport {
    pub table: String,
    pub days: usize,
    pub gib: f64,
}

#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct ExportStatus {
    pub id: String,
    pub dir: String,
    pub state: JobState,
    /// RFC 3339 start time.
    pub started: String,
    pub days_total: usize,
    pub days_done: usize,
    pub bytes_total: u64,
    pub bytes_done: u64,
    /// Final counts once finished.
    pub report: Option<ExportResult>,
    pub error: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ExportJobsOutput {
    pub jobs: Vec<ExportStatus>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ExportJobArgs {
    /// Job id from export_start; omit in export_status to list all export jobs.
    pub job_id: Option<String>,
}

pub struct ExportJob {
    id: String,
    dir: String,
    started: DateTime<Utc>,
    days_total: usize,
    bytes_total: u64,
    days_done: AtomicUsize,
    bytes_done: AtomicU64,
    state: Mutex<JobState>,
    report: Mutex<Option<ExportResult>>,
    error: Mutex<Option<String>>,
    cancel: Arc<AtomicBool>,
}

impl ExportJob {
    fn status(&self) -> ExportStatus {
        ExportStatus {
            id: self.id.clone(),
            dir: self.dir.clone(),
            state: *self.state.lock().unwrap(),
            started: self.started.to_rfc3339(),
            days_total: self.days_total,
            days_done: self.days_done.load(Ordering::Relaxed),
            bytes_total: self.bytes_total,
            bytes_done: self.bytes_done.load(Ordering::Relaxed),
            report: self.report.lock().unwrap().clone(),
            error: self.error.lock().unwrap().clone(),
        }
    }
}

/// Export jobs of this server.
#[derive(Clone, Default)]
pub struct ExportJobs {
    jobs: Arc<Mutex<BTreeMap<String, Arc<ExportJob>>>>,
    next: Arc<AtomicU64>,
}

impl MassiveServer {
    fn export_request(&self, a: &ExportArgs) -> Result<ExportRequest, String> {
        if !self.cfg.mcp.allow_export {
            return Err(
                "exports to folders are disabled for agents (mcp.allow_export = false)".into()
            );
        }
        let dir = PathBuf::from(a.dir.trim());
        if !dir.is_absolute() {
            return Err(format!("`dir` must be an absolute path, got `{}`", a.dir));
        }
        Ok(ExportRequest {
            dir,
            tables: a.tables.clone(),
            from: a.from.as_deref().map(|s| parse_date("from", s)).transpose()?,
            to: a.to.as_deref().map(|s| parse_date("to", s)).transpose()?,
        })
    }
}

#[tool_router(router = export_router, vis = "pub(crate)")]
impl MassiveServer {
    #[tool(
        annotations(title = "Plan an export", read_only_hint = true, open_world_hint = false),
        description = "Dry run of export_start: how many days and GiB would be copied from the lake \
        (local or cloud) into a folder such as an external drive, and how many are already there."
    )]
    async fn export_plan(
        &self,
        Parameters(a): Parameters<ExportArgs>,
    ) -> Result<Json<ExportPlanOutput>, String> {
        let req = self.export_request(&a)?;
        let lake = self.engine().await?.lake().clone();
        let source = lake.location();
        let r2 = req.clone();
        let plan = tokio::task::spawn_blocking(move || export::plan(&lake, &r2))
            .await
            .map_err(e)?
            .map_err(e)?;
        let next_steps = if plan.short_by() > 0 {
            vec![format!(
                "It does not fit: {} GiB short. Choose fewer tables or a date range (see \
                 per_table), or another drive.",
                gib(plan.short_by())
            )]
        } else if plan.days == 0 {
            vec!["Nothing to copy: the folder is up to date.".into()]
        } else {
            vec!["Call export_start with the same arguments, then poll export_status.".into()]
        };
        Ok(Json(ExportPlanOutput {
            dir: req.dir.display().to_string(),
            source,
            tables: plan.tables.clone(),
            days: plan.days,
            gib: gib(plan.bytes),
            free_gib: plan.free_bytes.map(gib),
            fits: plan.short_by() == 0,
            per_table: plan
                .per_table
                .iter()
                .map(|(t, days, b)| TableExport { table: t.clone(), days: *days, gib: gib(*b) })
                .collect(),
            up_to_date: plan.up_to_date,
            next_steps,
        }))
    }

    #[tool(
        annotations(
            title = "Export to a folder",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        ),
        description = "Copy tables (optionally a date range) from the lake into an existing folder, \
        e.g. an external drive, in the background. The folder becomes a self-contained Parquet lake; \
        this server keeps using its own lake (to switch, the user runs `massive storage use DIR` and \
        restarts the client). \
        Re-running continues where it stopped (days already copied are skipped). Returns a job id: \
        poll export_status."
    )]
    async fn export_start(
        &self,
        Parameters(a): Parameters<ExportArgs>,
    ) -> Result<Json<ExportStatus>, String> {
        let req = self.export_request(&a)?;
        let lake = self.engine().await?.lake().clone();
        let (l2, r2) = (lake.clone(), req.clone());
        let plan = tokio::task::spawn_blocking(move || export::plan(&l2, &r2))
            .await
            .map_err(e)?
            .map_err(e)?;
        if plan.short_by() > 0 {
            return Err(format!(
                "not enough space in {}: {} GiB to copy, {} GiB short. Call export_plan for the \
                 size of each table, then choose tables or a date range",
                req.dir.display(),
                gib(plan.bytes),
                gib(plan.short_by())
            ));
        }
        let n = self.exports.next.fetch_add(1, Ordering::Relaxed) + 1;
        let job = Arc::new(ExportJob {
            id: format!("export-{n}"),
            dir: req.dir.display().to_string(),
            started: Utc::now(),
            days_total: plan.days,
            bytes_total: plan.bytes,
            days_done: AtomicUsize::new(0),
            bytes_done: AtomicU64::new(0),
            state: Mutex::new(JobState::Running),
            report: Mutex::new(None),
            error: Mutex::new(None),
            cancel: Arc::new(AtomicBool::new(false)),
        });
        {
            let mut jobs = self.exports.jobs.lock().unwrap();
            if let Some(j) = jobs
                .values()
                .find(|j| j.dir == job.dir && *j.state.lock().unwrap() == JobState::Running)
            {
                return Err(format!("export {} into {} is already running", j.id, j.dir));
            }
            jobs.insert(job.id.clone(), job.clone());
        }
        let j2 = job.clone();
        tokio::task::spawn_blocking(move || {
            let progress = |b: u64| {
                j2.days_done.fetch_add(1, Ordering::Relaxed);
                j2.bytes_done.fetch_add(b, Ordering::Relaxed);
            };
            let r = export::export(&lake, &req, &plan, 8, &progress, &j2.cancel);
            let mut st = j2.state.lock().unwrap();
            match r {
                Ok(rep) => {
                    *st = if rep.failed == 0 { JobState::Done } else { JobState::Failed };
                    *j2.report.lock().unwrap() = Some(rep.into());
                }
                Err(err) => {
                    *st = if j2.cancel.load(Ordering::Relaxed) {
                        JobState::Cancelled
                    } else {
                        JobState::Failed
                    };
                    *j2.error.lock().unwrap() = Some(format!("{err:#}"));
                }
            }
        });
        Ok(Json(job.status()))
    }

    #[tool(
        annotations(title = "Export job status", read_only_hint = true, open_world_hint = false),
        description = "Progress of an export job (days and bytes copied, final report), or of all \
        export jobs when job_id is omitted."
    )]
    async fn export_status(
        &self,
        Parameters(a): Parameters<ExportJobArgs>,
    ) -> Result<Json<ExportJobsOutput>, String> {
        let jobs = self.exports.jobs.lock().unwrap();
        let out: Vec<ExportStatus> = match &a.job_id {
            Some(id) => vec![jobs.get(id).ok_or_else(|| format!("no export job `{id}`"))?.status()],
            None => jobs.values().map(|j| j.status()).collect(),
        };
        Ok(Json(ExportJobsOutput { jobs: out }))
    }

    #[tool(
        annotations(
            title = "Cancel an export",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        ),
        description = "Stop an export job after the days in progress. Days already copied stay; \
        export_start with the same arguments continues later."
    )]
    async fn export_cancel(
        &self,
        Parameters(a): Parameters<ExportJobArgs>,
    ) -> Result<Json<ExportJobsOutput>, String> {
        let id = a.job_id.ok_or("job_id is required")?;
        let jobs = self.exports.jobs.lock().unwrap();
        let job = jobs.get(&id).ok_or_else(|| format!("no export job `{id}`"))?;
        job.cancel.store(true, Ordering::Relaxed);
        Ok(Json(ExportJobsOutput { jobs: vec![job.status()] }))
    }
}
