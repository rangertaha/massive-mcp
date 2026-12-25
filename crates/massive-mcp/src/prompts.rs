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
    pub tickers: Option<String>,
    /// Start date YYYY-MM-DD (default: one year back).
    pub from: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct IdeasArgs {
    /// The idea in plain words, e.g. "oversold large caps in an uptrend".
    pub idea: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct AnalyzeArgs {
    /// The question in plain words, e.g. "do oil stocks still follow the oil price?".
    pub question: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ModelArgs {
    /// What to predict or to group, e.g. "size of tomorrow's move of SPY".
    pub goal: Option<String>,
}

/// Some apps run a prompt without asking for its argument.
fn given<'a>(arg: &'a Option<String>, missing: &'a str) -> &'a str {
    arg.as_deref().map(str::trim).filter(|a| !a.is_empty()).unwrap_or(missing)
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
            .unwrap_or_default()
            .split(|c: char| c == ',' || c.is_whitespace())
            .filter(|t| !t.is_empty())
            .map(|t| format!("\"{}\"", t.to_ascii_uppercase()))
            .collect();
        if tickers.is_empty() {
            return user("Ask me which tickers to research, then compare them.".into());
        }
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

    /// Find stocks that match an idea described in plain words.
    #[prompt(name = "find_ideas")]
    async fn find_ideas(&self, Parameters(a): Parameters<IdeasArgs>) -> Vec<PromptMessage> {
        user(format!(
            "Find US stocks matching this idea: {idea}\n\
             1. Turn it into 1-4 conditions on columns and indicators. Use list_indicators \
                {{\"search\": \"...\"}} if unsure of a name. Say which part of the idea the \
                data can't express (there are no fundamentals).\n\
             2. Call screen {{\"conditions\": [...], \"limit\": 25}}. If nothing matches, \
                loosen one condition and say which.\n\
             3. Call analyze_tickers for the best 5-10 with \"from\": \"1y\".\n\
             4. Present a table (ticker, close, the screened values, 1-year return, max \
                drawdown), the exact conditions and day used, and any `warnings`. This is a \
                filter on past prices, not advice.",
            idea = given(&a.idea, "ask me for the idea first")
        ))
    }

    /// Answer a quantitative question with SQL: statistics, tests, matrices, calculus.
    #[prompt(name = "analyze_question")]
    async fn analyze_question(&self, Parameters(a): Parameters<AnalyzeArgs>) -> Vec<PromptMessage> {
        user(format!(
            "Answer this question with the market data: {q}\n\
             1. Say in one sentence what would be measured, and on which tickers and days. Call \
                list_datasets if unsure what there is, find_tickers for names.\n\
             2. Read guide {{\"topic\": \"recipes\", \"search\": \"...\"}} for a similar query, and \
                search guide {{\"topic\": \"functions\", \"search\": \"...\"}} for the statistic.\n\
             3. Build the query in steps (values per row, then the summary) and check each: \
                number of rows, missing values, split-like jumps in unadjusted prices.\n\
             4. Where the answer could be chance, run a test (t_test, corr_test, mann_whitney, \
                ljung_box) and give its p-value. If you tried several variants, say so.\n\
             5. Report the answer first, then the numbers, the period, the number of \
                observations, the final SQL and what the data can't show.",
            q = given(&a.question, "ask me for the question first")
        ))
    }

    /// Train, test and judge a model on market data.
    #[prompt(name = "build_model")]
    async fn build_model(&self, Parameters(a): Parameters<ModelArgs>) -> Vec<PromptMessage> {
        user(format!(
            "Build a model for this goal: {goal}\n\
             1. Define the target (with lead(...) if it is in the future; gap_days = the days it \
                looks ahead) and 3-10 features that only use the past.\n\
             2. Look at the features with describe(...): missing values, constant columns, \
                outliers.\n\
             3. Call train_model with a simple kind first (linear or logistic), then boost with \
                the same sql. Use neural only if boost clearly beats the simple one.\n\
             4. Compare the test metrics with the baseline (r2 0, auc 0.5, baseline_accuracy). A \
                result that is too good (r2 above 0.5 on returns) nearly always means a feature \
                that sees the future: check for it.\n\
             5. Report test metrics, not training metrics, the importance of each feature, the \
                period, and whether the model is any better than the baseline. It is not advice.",
            goal = given(&a.goal, "ask me what to predict first")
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
