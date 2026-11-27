//! MCP prompts: ready-made workflows that tell the agent which tools to
//! call, in what order, and how to present the result.

use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{PromptMessage, Role};
use rmcp::schemars::{self, JsonSchema};
use rmcp::{prompt, prompt_router};
use serde::Deserialize;

use crate::server::MassiveServer;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct MarketBriefArgs {
    /// Day YYYY-MM-DD (default: latest local day).
    pub date: Option<String>,
    /// Daily table (default stocks_day).
    pub table: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ResearchArgs {
    /// Comma-separated tickers, e.g. "AAPL,MSFT".
    pub tickers: String,
    /// Start date YYYY-MM-DD (default: one year back).
    pub from: Option<String>,
}

fn user(text: String) -> Vec<PromptMessage> {
    vec![PromptMessage::new_text(Role::User, text)]
}

#[prompt_router(vis = "pub(crate)")]
impl MassiveServer {
    /// Summarize one trading day: movers, volume, and oversold/overbought names.
    #[prompt(name = "market_brief")]
    async fn market_brief(&self, Parameters(a): Parameters<MarketBriefArgs>) -> Vec<PromptMessage> {
        let table = a.table.unwrap_or_else(|| "stocks_day".into());
        let date = a.date.map(|d| format!(", \"date\": \"{d}\"")).unwrap_or_default();
        user(format!(
            "Write a short market brief from the local `{table}` data.\n\
             1. Call market_overview {{\"table\": \"{table}\"{date}, \"top\": 10}}.\n\
             2. Call screen twice on the same day: {{\"conditions\": [\"rsi(close, 14) < 30\"], \
                \"sort\": \"rsi(close, 14)\", \"limit\": 10}} (oversold) and \
                {{\"conditions\": [\"rsi(close, 14) > 70\"], \"sort\": \"rsi(close, 14)\", \
                \"descending\": true, \"limit\": 10}} (overbought).\n\
             3. Report: the day, the biggest gainers and losers with % change, the most \
                active names by dollar volume, unusual volume, and the RSI lists. Mention \
                any `warnings` from the results (missing days, too little history).\n\
             If a tool says the table is missing or stale, say so and suggest find_gaps / \
             sync_plan instead of guessing."
        ))
    }

    /// Compare tickers: performance, risk, correlation and the latest technicals.
    #[prompt(name = "research_tickers")]
    async fn research_tickers(
        &self,
        Parameters(a): Parameters<ResearchArgs>,
    ) -> Vec<PromptMessage> {
        let tickers: Vec<String> = a
            .tickers
            .split(|c: char| c == ',' || c.is_whitespace())
            .filter(|t| !t.is_empty())
            .map(|t| format!("\"{}\"", t.to_ascii_uppercase()))
            .collect();
        let from = a.from.map(|d| format!(", \"from\": \"{d}\"")).unwrap_or_default();
        user(format!(
            "Research these tickers: [{t}].\n\
             1. Call analyze_tickers {{\"tickers\": [{t}]{from}}} for returns, volatility, \
                Sharpe, max drawdown, beta vs SPY and correlations.\n\
             2. Call get_bars {{\"table\": \"stocks_day\", \"tickers\": [{t}]{from}, \
                \"summary\": true, \"indicators\": [{{\"name\": \"rsi\"}}, \
                {{\"name\": \"sma\", \"params\": {{\"period\": 50}}}}, \
                {{\"name\": \"sma\", \"params\": {{\"period\": 200}}}}, \
                {{\"name\": \"macd\", \"outputs\": [\"histogram\"]}}]}} for the latest \
                technicals per ticker.\n\
             3. Present a comparison table (return, annualized, volatility, Sharpe, max \
                drawdown, beta, last RSI, close vs SMA50/SMA200) and a few sentences on \
                what stands out. Returns are fractions (0.12 = +12%) and price-only \
                (unadjusted); repeat any split warnings from `notes`.",
            t = tickers.join(", ")
        ))
    }

    /// Check the setup and the local data, and say what to fix.
    #[prompt(name = "data_health")]
    async fn data_health(&self) -> Vec<PromptMessage> {
        user(
            "Check whether this market-data setup is healthy.\n\
             1. Call doctor {} (add \"probe_access\": true if plan access is unknown).\n\
             2. Call verify_lake {\"deep\": true}.\n\
             3. Call find_gaps {} for missing days.\n\
             Report problems first (failed checks, integrity issues, gaps), each with the \
             fix: re-sync with sync_start (or ask the user to run `massive verify --repair`), \
             backfill_start for gaps, or a config change. Note which datasets the plan \
             doesn't include, so missing data there isn't mistaken for a bug."
                .to_string(),
        )
    }
}
