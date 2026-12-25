//! Download / backfill tools (structured I/O). Jobs run in the background and
//! are guarded by config: `mcp.allow_sync`, `mcp.max_sync_gb`, `mcp.sync_allowlist`.

use std::sync::Arc;

use chrono::NaiveDate;
use massive_core::catalog::{self, Dataset};
use massive_core::sync::{local_datasets, Progress, SyncPlan};
use massive_core::{tickers, SyncRequest, Syncer};
use rmcp::handler::server::wrapper::{Json, Parameters};
use rmcp::schemars::{self, JsonSchema};
use rmcp::{tool, tool_router};
use serde::{Deserialize, Serialize};

use super::parse_date;
use crate::jobs::{JobState, JobStatus};
use crate::server::MassiveServer;

const GIB: f64 = 1024.0 * 1024.0 * 1024.0;

fn e<E: std::fmt::Display>(err: E) -> String {
    format!("{err:#}")
}

/// The agent download cap in bytes (non-finite or negative config = 0).
fn cap_bytes(gb: f64) -> u64 {
    if gb.is_finite() && gb > 0.0 {
        (gb * GIB).min(u64::MAX as f64) as u64
    } else {
        0
    }
}

pub(crate) fn gib(bytes: u64) -> f64 {
    (bytes as f64 / GIB * 1000.0).round() / 1000.0
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct SyncArgs {
    /// Dataset: table name (`stocks_day`, `stocks_minute`, `options_day`, ..., or `news`
    /// for news articles, `tickers` for ticker names and types) or raw S3 prefix from list_remote_datasets
    /// (e.g. `us_futures_cme/minute_aggs_v1`).
    pub dataset: String,
    /// Start date YYYY-MM-DD (inclusive). Required, except for `tickers`, which has no history.
    pub from: Option<String>,
    /// End date YYYY-MM-DD (inclusive, default today).
    pub to: Option<String>,
    /// Re-download days already present.
    #[serde(default)]
    pub force: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct DateRange {
    pub from: String,
    pub to: String,
    /// Number of daily files in the range.
    pub days: usize,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct PlanOutput {
    pub table: String,
    pub prefix: String,
    pub from: String,
    pub to: String,
    pub files_to_fetch: usize,
    pub files_up_to_date: usize,
    /// Days already here that are fetched again because they may have changed
    /// (recent news); not a gap.
    pub refresh_days: usize,
    pub download_gib: f64,
    /// Missing (or changed) days grouped into consecutive ranges.
    pub missing: Vec<DateRange>,
    /// The configured cap for agent-started downloads.
    pub max_sync_gib: f64,
    pub within_cap: bool,
    /// Days skipped because the account's plan can't read them (known from
    /// the cached access probe; run the `doctor` tool with probe_access).
    pub outside_plan: usize,
    pub access_note: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum AssetClass {
    Stocks,
    Options,
    Indices,
    Futures,
    Crypto,
    Forex,
    News,
    /// Ticker names, types and exchanges.
    Reference,
    Other,
}

#[derive(Debug, Clone, Copy, Serialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Market {
    /// US exchanges / US-listed instruments only.
    Us,
    /// Worldwide (crypto, forex).
    Global,
    Other,
}

/// Asset class and market of a Flat Files prefix, e.g. `us_stocks_sip/day_aggs_v1`.
pub(crate) fn classify(prefix: &str) -> (AssetClass, Market) {
    let root = prefix.split('/').next().unwrap_or(prefix);
    let market = if root.starts_with("us_") {
        Market::Us
    } else if root.starts_with("global_") {
        Market::Global
    } else {
        Market::Other
    };
    let class = [
        ("stocks", AssetClass::Stocks),
        ("options", AssetClass::Options),
        ("indices", AssetClass::Indices),
        ("futures", AssetClass::Futures),
        ("crypto", AssetClass::Crypto),
        ("forex", AssetClass::Forex),
    ]
    .into_iter()
    .find(|(k, _)| root.contains(k))
    .map_or(AssetClass::Other, |(_, c)| c);
    (class, market)
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct RemoteDataset {
    pub prefix: String,
    pub table: String,
    pub asset_class: AssetClass,
    /// `us`: US exchanges only; `global`: worldwide.
    pub market: Market,
    /// Whether this table already exists locally.
    pub local: bool,
    /// `flat_files` (daily files, size known in advance) or `rest_api`
    /// (fetched page by page: news, tickers).
    pub source: Source,
}

#[derive(Debug, Clone, Copy, Serialize, JsonSchema, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    FlatFiles,
    RestApi,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct RemoteDatasetsOutput {
    pub datasets: Vec<RemoteDataset>,
    /// What the catalog does and doesn't cover (read before telling a user
    /// that data for some market exists or doesn't).
    pub coverage: String,
}

pub(crate) const COVERAGE: &str = "Stocks, options, indices and futures are US markets only \
(futures include global underlyings traded on CME/CBOT/NYMEX/COMEX); crypto and forex are \
global. No non-US exchange listings or indices (e.g. LSE, TSE, FTSE 100, Nikkei 225, DAX): \
for those, use US-listed ADRs or country ETFs (EWJ, FXI, EWG, EWU, VGK, INDA), currency \
pairs or futures as proxies, and tell the user they are proxies.";

#[derive(Debug, Deserialize, JsonSchema)]
pub struct GapsArgs {
    /// Datasets/tables to check (default: every local table).
    #[serde(default)]
    pub datasets: Vec<String>,
    /// Start of the range (default: each table's first local date).
    pub from: Option<String>,
    /// End of the range (default: today).
    pub to: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct GapsOutput {
    pub tables: Vec<PlanOutput>,
    pub total_files_to_fetch: usize,
    pub total_download_gib: f64,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct StartOutput {
    /// Started job ids (poll with sync_status).
    pub jobs: Vec<JobStatus>,
    /// Tables already complete (nothing to do).
    pub up_to_date: Vec<String>,
    /// Tables skipped with the reason (cap, allowlist, already running).
    pub skipped: Vec<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct JobArgs {
    /// Job id from sync_start / backfill_start. Omit in sync_status to list all jobs.
    pub job_id: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct JobsOutput {
    pub jobs: Vec<JobStatus>,
}

fn plan_output(p: &SyncPlan, cap_gib: f64) -> PlanOutput {
    let pos = |d: NaiveDate| p.remote_dates.binary_search(&d).unwrap_or(0);
    PlanOutput {
        table: p.table.clone(),
        prefix: p.prefix.clone(),
        from: p.from.to_string(),
        to: p.to.to_string(),
        files_to_fetch: p.files_to_fetch,
        files_up_to_date: p.files_up_to_date,
        refresh_days: p.refresh.len(),
        download_gib: gib(p.download_bytes),
        outside_plan: p.outside_plan,
        access_note: p.access_note.clone(),
        missing: p
            .missing_ranges()
            .into_iter()
            .map(|(a, b)| DateRange {
                from: a.to_string(),
                to: b.to_string(),
                days: pos(b) - pos(a) + 1,
            })
            .collect(),
        max_sync_gib: cap_gib,
        within_cap: p.download_bytes <= cap_bytes(cap_gib),
    }
}

impl MassiveServer {
    fn today() -> NaiveDate {
        chrono::Utc::now().date_naive()
    }

    fn check_allowed(&self, ds: &Dataset) -> Result<(), String> {
        let m = &self.cfg.mcp;
        if !m.allow_sync {
            return Err("downloads are disabled for agents (mcp.allow_sync = false)".into());
        }
        let tick = ds.prefix.contains("trades") || ds.prefix.contains("quotes");
        if tick && !m.allow_tick_data {
            return Err(format!(
                "`{}` is tick data (GBs per day); agents may only download it when \
                 mcp.allow_tick_data = true. Ask the user, or use aggregates instead",
                ds.table
            ));
        }
        if !m.sync_allowlist.is_empty()
            && !m.sync_allowlist.iter().any(|x| *x == ds.table || *x == ds.prefix)
        {
            return Err(format!(
                "`{}` is not in mcp.sync_allowlist ({})",
                ds.table,
                m.sync_allowlist.join(", ")
            ));
        }
        Ok(())
    }

    /// Plans for the requested datasets (or all local ones) over a range.
    async fn gap_plans(
        &self,
        syncer: &Syncer,
        datasets: &[String],
        from: Option<NaiveDate>,
        to: Option<NaiveDate>,
    ) -> Result<Vec<(Dataset, SyncPlan)>, String> {
        let lake = self.engine().await?.lake().clone();
        let local = local_datasets(&lake).map_err(e)?;
        let targets: Vec<(Dataset, Option<NaiveDate>)> = if datasets.is_empty() {
            local
        } else {
            datasets
                .iter()
                .map(|name| {
                    let ds = catalog::resolve(name).map_err(e)?;
                    let first =
                        local.iter().find(|(d, _)| d.table == ds.table).and_then(|(_, f)| *f);
                    Ok((ds, first))
                })
                .collect::<Result<_, String>>()?
        };
        let to = to.unwrap_or_else(Self::today);
        let mut out = vec![];
        for (ds, first) in targets {
            let snapshot = tickers::is_snapshot(&ds.prefix).then_some(to);
            let Some(from) = from.or(first).or(snapshot) else {
                return Err(format!("`{}` has no local data; give `from`", ds.table));
            };
            let req = SyncRequest { dataset: ds.clone(), from, to, force: false };
            out.push((ds, syncer.plan(&req).await.map_err(e)?));
        }
        Ok(out)
    }

    /// Start one background job; returns its status.
    fn spawn_job(&self, syncer: Syncer, ds: Dataset, plan: SyncPlan) -> Result<JobStatus, String> {
        let job = self
            .jobs
            .create_if_idle(plan)
            .map_err(|j| format!("{}: job {} is already running", ds.table, j.id))?;
        *job.cancel_flag.lock().unwrap() = Some(syncer.cancel_handle());
        let (job2, this) = (job.clone(), self.clone());
        tokio::spawn(async move {
            let progress: Arc<dyn Progress> = job2.counters.clone();
            let result = syncer.run(&ds, &job2.plan, progress).await;
            {
                let mut st = job2.state.lock().unwrap();
                if *st == JobState::Cancelling {
                    *st = JobState::Cancelled;
                    if let Ok(report) = result {
                        *job2.report.lock().unwrap() = Some(report);
                    }
                } else {
                    match result {
                        Ok(report) => {
                            *st = if report.files_failed == 0 {
                                JobState::Done
                            } else {
                                JobState::Failed
                            };
                            *job2.report.lock().unwrap() = Some(report);
                        }
                        Err(err) => {
                            *st = JobState::Failed;
                            *job2.error.lock().unwrap() = Some(format!("{err:#}"));
                        }
                    }
                }
            }
            this.refresh_engine().await;
        });
        Ok(job.status())
    }

    /// Start jobs for plans, applying allowlist, running-job and total size cap checks.
    fn start_plans(&self, syncer: &Syncer, plans: Vec<(Dataset, SyncPlan)>) -> StartOutput {
        let mut out = StartOutput { jobs: vec![], up_to_date: vec![], skipped: vec![] };
        // One start at a time: the cap check and the job insert must not
        // interleave with another call's.
        let _guard = self.start_lock.lock().unwrap_or_else(|e| e.into_inner());
        // The cap is global: bytes still pending in running jobs count too.
        let cap_bytes = cap_bytes(self.cfg.mcp.max_sync_gb);
        let mut budget = cap_bytes as i128 - self.jobs.pending_bytes() as i128;
        for (ds, plan) in plans {
            if plan.files_to_fetch == 0 {
                match &plan.access_note {
                    Some(note) if plan.outside_plan > 0 => {
                        out.skipped.push(format!("{}: {note}", ds.table))
                    }
                    _ => out.up_to_date.push(ds.table),
                }
                continue;
            }
            if let Err(msg) = self.check_allowed(&ds) {
                out.skipped.push(format!("{}: {msg}", ds.table));
                continue;
            }
            let size = plan.download_bytes as i128;
            if size > budget {
                out.skipped.push(format!(
                    "{}: {:.3} GiB exceeds remaining cap {:.3} GiB (mcp.max_sync_gb, minus running jobs); narrow the range",
                    ds.table,
                    gib(plan.download_bytes),
                    gib(budget.max(0) as u64)
                ));
                continue;
            }
            match self.spawn_job(syncer.independent(), ds, plan) {
                Ok(status) => {
                    budget -= size;
                    out.jobs.push(status);
                }
                Err(msg) => out.skipped.push(msg),
            }
        }
        out
    }
}

#[tool_router(router = sync_router, vis = "pub(crate)")]
impl MassiveServer {
    #[tool(
        annotations(title = "List remote datasets", read_only_hint = true, open_world_hint = true),
        description = "List datasets available to download (Massive flat files, plus `news` and `tickers` from the REST API) and whether each exists locally. \
        Stocks, options, indices and futures are US markets only; crypto and forex are global. There is no \
        non-US exchange data: use US-listed ADRs/ETFs as proxies for other markets."
    )]
    async fn list_remote_datasets(&self) -> Result<Json<RemoteDatasetsOutput>, String> {
        let syncer = Syncer::new(&self.cfg).map_err(e)?;
        let local = self.engine().await?.lake().tables();
        let known = catalog::known();
        let datasets = syncer
            .flat_files()
            .discover()
            .await
            .map_err(e)?
            .into_iter()
            .map(|prefix| {
                let table = known
                    .iter()
                    .find(|d| d.prefix == prefix)
                    .map(|d| d.table.clone())
                    .unwrap_or_else(|| catalog::table_for_prefix(&prefix));
                let (asset_class, market) = classify(&prefix);
                RemoteDataset {
                    local: local.contains(&table),
                    asset_class,
                    market,
                    prefix,
                    table,
                    source: Source::FlatFiles,
                }
            })
            .chain(std::iter::once(RemoteDataset {
                local: local.iter().any(|t| t == "news"),
                asset_class: AssetClass::News,
                market: Market::Us,
                prefix: massive_core::news::PREFIX.into(),
                table: "news".into(),
                source: Source::RestApi,
            }))
            .chain(std::iter::once(RemoteDataset {
                local: local.iter().any(|t| t == "tickers"),
                asset_class: AssetClass::Reference,
                market: Market::Other,
                prefix: tickers::PREFIX.into(),
                table: "tickers".into(),
                source: Source::RestApi,
            }))
            .chain(massive_core::rest_tables::TABLES.iter().map(|t| RemoteDataset {
                local: local.iter().any(|l| l == t.name),
                asset_class: AssetClass::Reference,
                market: Market::Us,
                prefix: format!("reference/{}", t.name),
                table: t.name.into(),
                source: Source::RestApi,
            }))
            .collect();
        Ok(Json(RemoteDatasetsOutput { datasets, coverage: COVERAGE.to_string() }))
    }

    #[tool(
        annotations(title = "Find missing days", read_only_hint = true, open_world_hint = true),
        description = "Find missing days (holes and the tail up to today) in local tables compared with \
        what is available upstream. Use backfill_start to fill them."
    )]
    async fn find_gaps(
        &self,
        Parameters(a): Parameters<GapsArgs>,
    ) -> Result<Json<GapsOutput>, String> {
        let syncer = Syncer::new(&self.cfg).map_err(e)?;
        let from = a.from.as_deref().map(|s| parse_date("from", s)).transpose()?;
        let to = a.to.as_deref().map(|s| parse_date("to", s)).transpose()?;
        let plans = self.gap_plans(&syncer, &a.datasets, from, to).await?;
        let cap = self.cfg.mcp.max_sync_gb;
        let tables: Vec<PlanOutput> = plans.iter().map(|(_, p)| plan_output(p, cap)).collect();
        Ok(Json(GapsOutput {
            total_files_to_fetch: tables.iter().map(|t| t.files_to_fetch).sum(),
            total_download_gib: gib(plans.iter().map(|(_, p)| p.download_bytes).sum()),
            tables,
        }))
    }

    #[tool(
        annotations(title = "Plan a download", read_only_hint = true, open_world_hint = true),
        description = "Dry run for one dataset and date range: files and bytes to download, missing ranges. \
        Call before sync_start."
    )]
    async fn sync_plan(
        &self,
        Parameters(a): Parameters<SyncArgs>,
    ) -> Result<Json<PlanOutput>, String> {
        let req = self.request(&a)?;
        let plan = Syncer::new(&self.cfg).map_err(e)?.plan(&req).await.map_err(e)?;
        Ok(Json(plan_output(&plan, self.cfg.mcp.max_sync_gb)))
    }

    #[tool(
        annotations(
            title = "Start a download",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = true
        ),
        description = "Download one dataset/date range in the background (only missing days unless force). \
        Returns job ids; poll sync_status. Refused above the configured size cap."
    )]
    async fn sync_start(
        &self,
        Parameters(a): Parameters<SyncArgs>,
    ) -> Result<Json<StartOutput>, String> {
        let req = self.request(&a)?;
        self.check_allowed(&req.dataset)?;
        let syncer = Syncer::new(&self.cfg).map_err(e)?;
        let plan = syncer.plan(&req).await.map_err(e)?;
        Ok(Json(self.start_plans(&syncer, vec![(req.dataset, plan)])))
    }

    #[tool(
        annotations(
            title = "Backfill missing days",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = true
        ),
        description = "Backfill: download every missing day for local tables (or the given datasets) from \
        their first local date (or `from`) to today, as background jobs within the size cap."
    )]
    async fn backfill_start(
        &self,
        Parameters(a): Parameters<GapsArgs>,
    ) -> Result<Json<StartOutput>, String> {
        let syncer = Syncer::new(&self.cfg).map_err(e)?;
        let from = a.from.as_deref().map(|s| parse_date("from", s)).transpose()?;
        let to = a.to.as_deref().map(|s| parse_date("to", s)).transpose()?;
        let plans = self.gap_plans(&syncer, &a.datasets, from, to).await?;
        Ok(Json(self.start_plans(&syncer, plans)))
    }

    #[tool(
        annotations(title = "Download job status", read_only_hint = true, open_world_hint = false),
        description = "Status of a download job, or all jobs when job_id is omitted."
    )]
    async fn sync_status(
        &self,
        Parameters(a): Parameters<JobArgs>,
    ) -> Result<Json<JobsOutput>, String> {
        let jobs = match a.job_id.as_deref() {
            Some(id) => vec![self.jobs.get(id).ok_or_else(|| format!("no job `{id}`"))?.status()],
            None => self.jobs.all().iter().map(|j| j.status()).collect(),
        };
        Ok(Json(JobsOutput { jobs }))
    }

    #[tool(
        annotations(
            title = "Cancel a download job",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        ),
        description = "Cancel a running download job. Days already converted are kept."
    )]
    async fn sync_cancel(
        &self,
        Parameters(a): Parameters<JobArgs>,
    ) -> Result<Json<JobsOutput>, String> {
        let id = a.job_id.ok_or("job_id is required")?;
        let job = self.jobs.cancel(&id).ok_or_else(|| format!("no job `{id}`"))?;
        Ok(Json(JobsOutput { jobs: vec![job.status()] }))
    }
}

impl MassiveServer {
    fn request(&self, a: &SyncArgs) -> Result<SyncRequest, String> {
        let dataset = catalog::resolve(&a.dataset).map_err(e)?;
        let to = match a.to.as_deref() {
            Some(s) => parse_date("to", s)?,
            None => Self::today(),
        };
        let from = match a.from.as_deref() {
            Some(s) => parse_date("from", s)?,
            None if tickers::is_snapshot(&dataset.prefix) => to,
            None => return Err(format!("`from` is required for `{}`", dataset.table)),
        };
        if from > to {
            return Err("`from` must be <= `to`".into());
        }
        Ok(SyncRequest { dataset, from, to, force: a.force })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_prefixes() {
        assert_eq!(classify("us_stocks_sip/day_aggs_v1"), (AssetClass::Stocks, Market::Us));
        assert_eq!(classify("us_futures_cme/minute_aggs_v1"), (AssetClass::Futures, Market::Us));
        assert_eq!(classify("global_forex/quotes_v1"), (AssetClass::Forex, Market::Global));
        assert_eq!(classify("global_crypto/trades_v1"), (AssetClass::Crypto, Market::Global));
        assert_eq!(classify("us_indices/values_v1"), (AssetClass::Indices, Market::Us));
        assert_eq!(classify("eu_bonds/x"), (AssetClass::Other, Market::Other));
    }
}
