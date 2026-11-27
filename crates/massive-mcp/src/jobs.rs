//! Background sync jobs started by the agent.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use massive_core::sync::{Progress, SyncEvent, SyncPlan, SyncReport};
use rmcp::schemars::{self, JsonSchema};
use serde::Serialize;
use tokio::task::AbortHandle;

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Running,
    Done,
    Failed,
    Cancelled,
}

#[derive(Default)]
pub struct JobCounters {
    pub bytes: AtomicU64,
    pub files_done: AtomicU64,
    pub files_failed: AtomicU64,
    pub rows: AtomicU64,
    pub last_error: Mutex<Option<String>>,
}

impl Progress for JobCounters {
    fn event(&self, e: SyncEvent) {
        match e {
            SyncEvent::BytesDownloaded(n) => {
                self.bytes.fetch_add(n, Ordering::Relaxed);
            }
            SyncEvent::FileDone { rows, .. } => {
                self.files_done.fetch_add(1, Ordering::Relaxed);
                self.rows.fetch_add(rows, Ordering::Relaxed);
            }
            SyncEvent::FileFailed { date, error } => {
                self.files_failed.fetch_add(1, Ordering::Relaxed);
                *self.last_error.lock().unwrap() = Some(format!("{date}: {error}"));
            }
            SyncEvent::FileStarted { .. } => {}
        }
    }
}

pub struct Job {
    pub id: String,
    pub plan: SyncPlan,
    pub started: DateTime<Utc>,
    pub counters: Arc<JobCounters>,
    pub state: Mutex<JobState>,
    pub report: Mutex<Option<SyncReport>>,
    pub error: Mutex<Option<String>>,
    pub abort: Mutex<Option<AbortHandle>>,
    /// Stops the syncer's in-flight conversions (aborting the task alone
    /// wouldn't stop blocking work already running).
    pub cancel_flag: Mutex<Option<Arc<std::sync::atomic::AtomicBool>>>,
}

#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct JobStatus {
    pub id: String,
    pub table: String,
    pub state: JobState,
    /// RFC 3339 start time.
    pub started: String,
    pub files_total: usize,
    pub files_done: u64,
    pub files_failed: u64,
    pub bytes_downloaded: u64,
    pub bytes_total: u64,
    pub rows: u64,
    pub last_error: Option<String>,
    pub error: Option<String>,
}

impl Job {
    pub fn status(&self) -> JobStatus {
        let c = &self.counters;
        JobStatus {
            id: self.id.clone(),
            table: self.plan.table.clone(),
            state: *self.state.lock().unwrap(),
            started: self.started.to_rfc3339(),
            files_total: self.plan.files_to_fetch,
            files_done: c.files_done.load(Ordering::Relaxed),
            files_failed: c.files_failed.load(Ordering::Relaxed),
            bytes_downloaded: c.bytes.load(Ordering::Relaxed),
            bytes_total: self.plan.download_bytes,
            rows: c.rows.load(Ordering::Relaxed),
            last_error: c.last_error.lock().unwrap().clone(),
            error: self.error.lock().unwrap().clone(),
        }
    }
}

/// Finished jobs kept for sync_status.
const MAX_FINISHED_JOBS: usize = 100;

#[derive(Clone, Default)]
pub struct JobManager {
    jobs: Arc<Mutex<BTreeMap<String, Arc<Job>>>>,
    next: Arc<AtomicU64>,
}

impl JobManager {
    /// Create a job unless one is already running for the same table — checked
    /// and inserted under one lock, so two concurrent calls can't both start.
    pub fn create_if_idle(&self, plan: SyncPlan) -> Result<Arc<Job>, Arc<Job>> {
        let mut jobs = self.jobs.lock().unwrap();
        if let Some(j) = jobs
            .values()
            .find(|j| j.plan.table == plan.table && *j.state.lock().unwrap() == JobState::Running)
        {
            return Err(j.clone());
        }
        // keep the map bounded: drop the oldest finished jobs
        let finished: Vec<String> = jobs
            .values()
            .filter(|j| *j.state.lock().unwrap() != JobState::Running)
            .map(|j| j.id.clone())
            .collect();
        if finished.len() > MAX_FINISHED_JOBS {
            let mut by_age: Vec<(DateTime<Utc>, String)> =
                finished.iter().map(|id| (jobs[id].started, id.clone())).collect();
            by_age.sort();
            for (_, id) in by_age.iter().take(finished.len() - MAX_FINISHED_JOBS) {
                jobs.remove(id);
            }
        }
        let n = self.next.fetch_add(1, Ordering::Relaxed) + 1;
        let job = Arc::new(Job {
            id: format!("sync-{n}"),
            plan,
            started: Utc::now(),
            counters: Arc::new(JobCounters::default()),
            state: Mutex::new(JobState::Running),
            report: Mutex::new(None),
            error: Mutex::new(None),
            abort: Mutex::new(None),
            cancel_flag: Mutex::new(None),
        });
        jobs.insert(job.id.clone(), job.clone());
        Ok(job)
    }

    /// Bytes still to download across running jobs (counts against the cap).
    pub fn pending_bytes(&self) -> u64 {
        self.all()
            .iter()
            .filter(|j| *j.state.lock().unwrap() == JobState::Running)
            .map(|j| j.plan.download_bytes.saturating_sub(j.counters.bytes.load(Ordering::Relaxed)))
            .sum()
    }

    pub fn get(&self, id: &str) -> Option<Arc<Job>> {
        self.jobs.lock().unwrap().get(id).cloned()
    }

    pub fn all(&self) -> Vec<Arc<Job>> {
        self.jobs.lock().unwrap().values().cloned().collect()
    }

    /// True if a running job already targets `table`.
    pub fn running_for(&self, table: &str) -> Option<Arc<Job>> {
        self.all()
            .into_iter()
            .find(|j| j.plan.table == table && *j.state.lock().unwrap() == JobState::Running)
    }

    pub fn cancel(&self, id: &str) -> Option<JobState> {
        let job = self.get(id)?;
        let mut st = job.state.lock().unwrap();
        if *st == JobState::Running {
            if let Some(f) = job.cancel_flag.lock().unwrap().as_ref() {
                f.store(true, Ordering::SeqCst);
            }
            if let Some(h) = job.abort.lock().unwrap().take() {
                h.abort();
            }
            *st = JobState::Cancelled;
        }
        Some(*st)
    }
}
