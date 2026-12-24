//! Health checks: `doctor` (setup, connectivity, plan access) and
//! `verify_lake` (integrity of the local data).

use massive_core::access::Access;
use massive_core::doctor::{self, DoctorOptions};
use massive_core::lake::Lake;
use rmcp::handler::server::wrapper::{Json, Parameters};
use rmcp::schemars::{self, JsonSchema};
use rmcp::{tool, tool_router};
use serde::{Deserialize, Serialize};

use crate::server::MassiveServer;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DoctorArgs {
    /// Probe which datasets and date ranges the user's Massive plan can read
    /// (~15 tiny requests per dataset, ~10 s total). The result is cached and
    /// makes sync plans skip days outside the plan. Default false: report the
    /// cached result.
    pub probe_access: Option<bool>,
}

#[derive(Debug, Clone, Copy, Serialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum CheckStatus {
    Ok,
    Warn,
    Fail,
}

impl From<doctor::Status> for CheckStatus {
    fn from(s: doctor::Status) -> Self {
        match s {
            doctor::Status::Ok => Self::Ok,
            doctor::Status::Warn => Self::Warn,
            doctor::Status::Fail => Self::Fail,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AccessKind {
    /// Every file readable.
    Full,
    /// Readable from `first_readable` on (rolling history window).
    Limited,
    /// Not included in the plan.
    None,
    /// The dataset has no files.
    Empty,
    /// The probe failed; see `error`.
    Unknown,
}

#[derive(Debug, Clone, Copy, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum IssueKindOut {
    /// In the manifest, no file on disk.
    Missing,
    /// A Parquet file that can't be read.
    Unreadable,
    /// Row count differs from the manifest.
    RowMismatch,
    /// On disk, not in the manifest.
    Orphan,
    /// Leftovers of interrupted runs.
    StaleTmp,
    /// Cloud: files being uploaded by a running sync. Not a problem.
    Uploading,
}

impl From<massive_core::verify::IssueKind> for IssueKindOut {
    fn from(k: massive_core::verify::IssueKind) -> Self {
        use massive_core::verify::IssueKind as K;
        match k {
            K::Missing => Self::Missing,
            K::Unreadable => Self::Unreadable,
            K::RowMismatch => Self::RowMismatch,
            K::Orphan => Self::Orphan,
            K::StaleTmp => Self::StaleTmp,
            K::Uploading => Self::Uploading,
        }
    }
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct CheckOut {
    pub name: String,
    pub status: CheckStatus,
    pub detail: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct DatasetAccessOut {
    /// Flat Files prefix, e.g. `us_stocks_sip/day_aggs_v1`.
    pub prefix: String,
    pub access: AccessKind,
    /// First readable day (YYYY-MM-DD) as of the probe, for `full`/`limited`.
    pub first_readable: Option<String>,
    pub last_file: Option<String>,
    pub error: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct DoctorOutput {
    /// Worst status of all checks.
    pub status: CheckStatus,
    pub checks: Vec<CheckOut>,
    /// When plan access was last probed (RFC 3339), if ever.
    pub access_checked_at: Option<String>,
    pub access: Vec<DatasetAccessOut>,
    /// What to do about failed or warning checks.
    pub next_steps: Vec<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct VerifyArgs {
    /// Read every Parquet footer to catch corrupt files and row-count
    /// mismatches (slower). Default false: check presence only.
    pub deep: Option<bool>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct IssueOut {
    pub kind: IssueKindOut,
    pub table: String,
    pub date: Option<String>,
    pub detail: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct VerifyOutput {
    pub ok: bool,
    pub tables: usize,
    pub days: usize,
    pub files: usize,
    pub rows: u64,
    /// First 200 issues.
    pub issues: Vec<IssueOut>,
    pub issue_count: usize,
    /// How to fix: the user can run `massive verify --repair`, or re-sync the
    /// affected dates with `force`.
    pub hint: Option<String>,
}

fn next_steps(r: &doctor::DoctorReport) -> Vec<String> {
    let mut out = vec![];
    for c in r.checks.iter().filter(|c| c.status != doctor::Status::Ok) {
        out.push(match c.name.as_str() {
            "flat files keys" | "flat files connection" => {
                "Flat Files access is broken: ask the user to check s3_access_key / s3_secret_key \
                 (`massive config set --user ...`) and the network."
                    .to_string()
            }
            "rest api key" => "Ask the user to set or fix api_key (REST).".to_string(),
            "lake" => "Call verify_lake {\"deep\": true} to see the integrity issues.".to_string(),
            "disk space" => "Disk is low: the user can run `massive prune` (old days, exports) \
                             or move the lake (`massive storage move <dir>`)."
                .to_string(),
            "plan access" => "Call doctor {\"probe_access\": true} to learn which datasets \
                              and dates the plan includes."
                .to_string(),
            other => format!("{other}: {}", c.detail),
        });
    }
    out.dedup();
    out
}

#[tool_router(router = health_router, vis = "pub(crate)")]
impl MassiveServer {
    #[tool(
        annotations(title = "Check the setup", read_only_hint = true, open_world_hint = true),
        description = "Check the setup: config, API/Flat Files keys, connectivity, data dir, \
        disk space, lake integrity, and which datasets/date ranges the user's Massive plan \
        includes. Use it to explain 403/'not entitled' errors or before planning downloads."
    )]
    async fn doctor(
        &self,
        Parameters(a): Parameters<DoctorArgs>,
    ) -> Result<Json<DoctorOutput>, String> {
        let r =
            doctor::run(&self.cfg, DoctorOptions { probe_access: a.probe_access.unwrap_or(false) })
                .await;
        let access = r
            .access
            .as_ref()
            .map(|acc| {
                acc.datasets
                    .iter()
                    .map(|d| {
                        let (kind, first, error) = match &d.access {
                            Access::Full => (AccessKind::Full, d.first_file, None),
                            Access::Window { first_readable, .. } => {
                                (AccessKind::Limited, Some(*first_readable), None)
                            }
                            Access::None => (AccessKind::None, None, None),
                            Access::Empty => (AccessKind::Empty, None, None),
                            Access::Unknown { error } => {
                                (AccessKind::Unknown, None, Some(error.clone()))
                            }
                        };
                        DatasetAccessOut {
                            prefix: d.prefix.clone(),
                            access: kind,
                            first_readable: first.map(|x| x.to_string()),
                            last_file: d.last_file.map(|x| x.to_string()),
                            error,
                        }
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok(Json(DoctorOutput {
            status: r.worst().into(),
            next_steps: next_steps(&r),
            checks: r
                .checks
                .iter()
                .map(|c| CheckOut {
                    name: c.name.clone(),
                    status: c.status.into(),
                    detail: c.detail.clone(),
                })
                .collect(),
            access_checked_at: r.access.as_ref().map(|a| a.checked_at.to_rfc3339()),
            access,
        }))
    }

    #[tool(
        annotations(title = "Verify the lake", read_only_hint = true, open_world_hint = false),
        description = "Check the lake's integrity (read-only): manifest entries without \
        files, unreadable Parquet, row-count mismatches (deep), orphan partitions and leftover \
        temp files."
    )]
    async fn verify_lake(
        &self,
        Parameters(a): Parameters<VerifyArgs>,
    ) -> Result<Json<VerifyOutput>, String> {
        let lake = Lake::for_config(&self.cfg, self.cfg.data_dir())
            .map_err(|e| massive_core::errors::message(&e))?;
        let deep = a.deep.unwrap_or(false);
        let r = tokio::task::spawn_blocking(move || massive_core::verify::verify(&lake, deep))
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| massive_core::errors::message(&e))?;
        let leftovers = (!r.leftovers().is_empty()).then(|| {
            "Leftover uploads don't affect queries; the next sync deletes them.".to_string()
        });
        let hint = (!r.repairable().is_empty()).then(|| {
            "Re-download the affected days: ask the user to run `massive verify --repair`, or \
             sync_start those dates with force=true."
                .to_string()
        });
        Ok(Json(VerifyOutput {
            ok: r.ok(),
            tables: r.tables,
            days: r.days,
            files: r.files,
            rows: r.rows,
            issue_count: r.problems(),
            issues: r
                .issues
                .iter()
                .take(200)
                .map(|i| IssueOut {
                    kind: i.kind.into(),
                    table: i.table.clone(),
                    date: i.date.map(|d| d.to_string()),
                    detail: i.detail.clone(),
                })
                .collect(),
            hint: hint.or(leftovers),
        }))
    }
}
