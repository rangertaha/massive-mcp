//! Live feed tools: start, inspect and stop the WebSocket consumer that
//! writes live rows into the lake. A consumer started outside this server
//! (systemd service `massive-live`, `massive live run`) is reported too.

use std::sync::Arc;

use massive_core::lake::Lake;
use massive_core::live::{self, Live, LiveStatus};
use rmcp::handler::server::wrapper::{Json, Parameters};
use rmcp::schemars::{self, JsonSchema};
use rmcp::{tool, tool_router};
use serde::{Deserialize, Serialize};

use crate::server::MassiveServer;

/// The consumer this server started.
pub struct LiveRun {
    consumer: Arc<Live>,
    stop: tokio::sync::watch::Sender<bool>,
    task: tokio::task::JoinHandle<anyhow::Result<()>>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct LiveStartArgs {
    /// Feeds to ingest (see live_status.available_feeds); empty = the
    /// configured default (live.feeds).
    #[serde(default)]
    pub feeds: Vec<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct FeedInfo {
    pub name: String,
    /// Subscription, e.g. `AM.*`.
    pub subscription: String,
    /// `real-time` or `delayed` (15 minutes), per the plan and live.delayed.
    pub cluster: String,
    pub description: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct FeedState {
    pub feed: String,
    pub table: String,
    pub url: String,
    pub connected: bool,
    pub messages: u64,
    pub rows_written: u64,
    /// Rows waiting for the next write.
    pub rows_buffered: u64,
    /// Rows dropped because their day already has the complete flat file.
    pub rows_skipped: u64,
    pub reconnects: u64,
    /// RFC 3339 time of the last data event.
    pub last_event: Option<String>,
    pub last_error: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct LiveOutput {
    /// Whether a consumer is running for this lake's data dir.
    pub running: bool,
    /// `this_server`, `other_process` (systemd service massive-live or a
    /// `massive live run`), or `none`.
    pub managed_by: String,
    /// Where rows are written (bucket URL or local lake dir).
    pub lake: Option<String>,
    /// Seconds between writes: rows become queryable at most this late
    /// (plus the cluster's delay: 15 min on `delayed` feeds).
    pub flush_secs: Option<u64>,
    pub last_write: Option<String>,
    pub next_write: Option<String>,
    pub files_written: u64,
    pub last_write_error: Option<String>,
    pub feeds: Vec<FeedState>,
    pub available_feeds: Vec<FeedInfo>,
    pub next_steps: Vec<String>,
}

fn rfc(t: Option<chrono::DateTime<chrono::Utc>>) -> Option<String> {
    t.map(|t| t.to_rfc3339())
}

impl MassiveServer {
    fn available_feeds(&self) -> Vec<FeedInfo> {
        live::FEEDS
            .iter()
            .map(|f| FeedInfo {
                name: f.name.into(),
                subscription: f.params.into(),
                cluster: if self.cfg.live.delayed.iter().any(|m| m == f.market) {
                    "delayed"
                } else {
                    "real-time"
                }
                .into(),
                description: f.description.into(),
            })
            .collect()
    }

    fn live_output(&self, s: Option<LiveStatus>, running: bool, managed_by: &str) -> LiveOutput {
        let mut next_steps = vec![];
        match managed_by {
            "none" => next_steps.push(
                "Start with live_start, or ask the user to install the systemd service: \
                 `massive live install-service` (keeps running without Claude)."
                    .into(),
            ),
            "other_process" => next_steps.push(
                "Run by another process (systemd: systemctl --user status massive-live); \
                 live_stop cannot stop it."
                    .into(),
            ),
            _ => {}
        }
        if running {
            next_steps.push(
                "Live rows are in the normal tables (e.g. stocks_minute): query today's date. \
                 The next day's flat file replaces them via backfill."
                    .into(),
            );
        }
        let lake_root = s.as_ref().map(|s| s.lake.clone());
        let s = s.unwrap_or_default();
        LiveOutput {
            running,
            managed_by: managed_by.into(),
            lake: lake_root,
            flush_secs: (s.flush_secs > 0).then_some(s.flush_secs),
            last_write: rfc(s.last_flush),
            next_write: rfc(s.next_flush),
            files_written: s.files_written,
            last_write_error: s.last_flush_error,
            feeds: s
                .feeds
                .into_iter()
                .map(|f| FeedState {
                    feed: f.feed,
                    table: f.table,
                    url: f.url,
                    connected: f.connected,
                    messages: f.messages,
                    rows_written: f.rows_written,
                    rows_buffered: f.rows_buffered,
                    rows_skipped: f.rows_skipped,
                    reconnects: f.reconnects,
                    last_event: rfc(f.last_event),
                    last_error: f.last_error,
                })
                .collect(),
            available_feeds: self.available_feeds(),
            next_steps,
        }
    }

    async fn lake_for_live(&self) -> Result<Lake, String> {
        Ok(self.engine().await?.lake().clone())
    }
}

#[tool_router(router = live_router, vis = "pub(crate)")]
impl MassiveServer {
    #[tool(
        annotations(title = "Live feed status", read_only_hint = true, open_world_hint = false),
        description = "Status of the live WebSocket consumer that writes real-time / delayed market data \
        into the lake (per feed: connected, rows written and buffered, last event, errors), whether it \
        runs in this server or elsewhere (systemd service), and the feeds available."
    )]
    async fn live_status(&self) -> Result<Json<LiveOutput>, String> {
        if let Some(run) = self.live.lock().await.as_ref() {
            if !run.task.is_finished() {
                return Ok(Json(self.live_output(
                    Some(run.consumer.status()),
                    true,
                    "this_server",
                )));
            }
        }
        let lake = self.lake_for_live().await?;
        let running = LiveStatus::is_running(&lake);
        let s = LiveStatus::read(&lake);
        let by = if running { "other_process" } else { "none" };
        Ok(Json(self.live_output(s, running, by)))
    }

    #[tool(
        annotations(
            title = "Start live feeds",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = true
        ),
        description = "Start ingesting live feeds (stock/crypto/forex minute bars, index values) into the \
        lake in the background; rows are written every live.flush_secs. Runs while this MCP server runs; \
        for 24/7 ingestion the user should install the systemd service instead (massive live \
        install-service). Refused if a consumer already runs for this lake on this machine."
    )]
    async fn live_start(
        &self,
        Parameters(a): Parameters<LiveStartArgs>,
    ) -> Result<Json<LiveOutput>, String> {
        if !self.cfg.mcp.allow_live {
            return Err("live feeds are disabled for agents (mcp.allow_live = false)".into());
        }
        let mut slot = self.live.lock().await;
        if slot.as_ref().is_some_and(|r| !r.task.is_finished()) {
            return Err("live feeds already run in this server; see live_status".into());
        }
        let lake = self.lake_for_live().await?;
        if LiveStatus::is_running(&lake) {
            return Err("a live consumer already runs for this lake on this machine (systemd \
                        service massive-live or `massive live run`); see live_status"
                .into());
        }
        let consumer =
            Live::new(&self.cfg, lake, &a.feeds).map_err(|e| massive_core::errors::message(&e))?;
        let (stop, rx) = tokio::sync::watch::channel(false);
        let task = tokio::spawn(consumer.clone().run(rx));
        // surface immediate failures (lock, config) instead of a silent stop
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        if task.is_finished() {
            let r = task.await.map_err(|e| e.to_string())?;
            return Err(format!(
                "live feeds stopped at once: {}",
                r.err().map(|e| massive_core::errors::message(&e)).unwrap_or_default()
            ));
        }
        let out = self.live_output(Some(consumer.status()), true, "this_server");
        *slot = Some(LiveRun { consumer, stop, task });
        Ok(Json(out))
    }

    #[tool(
        annotations(
            title = "Stop live feeds",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        ),
        description = "Stop the live consumer started by live_start: buffered rows are written first. \
        A consumer run by systemd is not stopped (systemctl --user stop massive-live)."
    )]
    async fn live_stop(&self) -> Result<Json<LiveOutput>, String> {
        let Some(run) = self.live.lock().await.take() else {
            let lake = self.lake_for_live().await?;
            if LiveStatus::is_running(&lake) {
                return Err("the live consumer runs in another process (systemd service \
                            massive-live?): ask the user to run `systemctl --user stop massive-live`"
                    .into());
            }
            return Ok(Json(self.live_output(None, false, "none")));
        };
        let _ = run.stop.send(true);
        let r = tokio::time::timeout(std::time::Duration::from_secs(120), run.task).await;
        let status = run.consumer.status();
        match r {
            Ok(Ok(Ok(()))) => Ok(Json(self.live_output(Some(status), false, "none"))),
            Ok(Ok(Err(e))) => Err(format!("stopped with an error: {e:#}")),
            Ok(Err(e)) => Err(format!("live task failed: {e}")),
            Err(_) => Err("still writing buffered rows after 120 s; check live_status".into()),
        }
    }
}
