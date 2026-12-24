//! MCP server (stdio) exposing the massive Parquet lake to LLM agents.
//!
//! All tools take structured JSON input and return structured JSON output
//! (with output schemas). Agent context is provided by the server
//! instructions and the resources in [`context`].
//!
//! Tool groups live in [`tools`], one module (and one rmcp router) each:
//! - `data`:       list_datasets, describe_table, query, get_bars
//! - `indicators`: list_indicators, describe_indicator, build_indicator_sql, compute_indicator
//! - `insights`:   market_overview, screen, analyze_tickers
//! - `sync`:       list_remote_datasets, find_gaps, sync_plan, sync_start,
//!   backfill_start, sync_status, sync_cancel
//! - `health`:     doctor, verify_lake
//!
//! Prompts (guided workflows) live in [`prompts`].
//!
//! Add a group by writing a `#[tool_router(router = x_router)] impl MassiveServer`
//! block in a new module and adding `Self::x_router()` in [`server::MassiveServer::new`].

pub mod args;
mod context;
pub mod jobs;
pub mod prompts;
pub mod server;
pub mod tools;
pub mod types;

use anyhow::Result;
use massive_core::Config;
use rmcp::ServiceExt;

pub use server::MassiveServer;

/// Run the MCP server on stdin/stdout until the client disconnects.
pub async fn serve_stdio(cfg: Config) -> Result<()> {
    let server = MassiveServer::new(cfg).await?;
    let service = server.serve(rmcp::transport::stdio()).await?;
    service.waiting().await?;
    Ok(())
}
