//! Finding tickers by name, and the guide as a tool.

use massive_core::tickers;
use rmcp::handler::server::common::schema_for_output;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::CallToolResult;
use rmcp::schemars::{self, JsonSchema};
use rmcp::{tool, tool_router};
use serde::{Deserialize, Serialize};

use crate::context;
use crate::server::MassiveServer;
use crate::types::{compact_result, table_summary, Table};

#[derive(Debug, Deserialize, JsonSchema)]
pub struct FindTickersArgs {
    /// Symbol or words from the name, e.g. `nvidia`, `AAPL`, `gold etf`, `bitcoin`.
    pub query: String,
    /// Only this market: `stocks` (includes ETFs), `crypto`, `fx` or `indices`.
    pub market: Option<String>,
    /// Also return delisted tickers (default false).
    pub include_delisted: Option<bool>,
    /// Max rows (default 20).
    #[schemars(range(min = 1, max = 200))]
    pub limit: Option<usize>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct FindTickersOutput {
    /// Best match first: ticker, name, market, type (CS = common stock, ETF,
    /// ADRC = ADR, ...), active, primary_exchange, delisted.
    pub result: Table,
    pub next_steps: Vec<String>,
}

#[derive(Debug, Clone, Copy, Default, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Topic {
    /// Data model, performance, indicators, downloads, live data, examples.
    #[default]
    Guide,
    /// Every table with its columns and dates.
    Schema,
    /// All indicators with their SQL signatures (long).
    Indicators,
    /// SQL functions for vectors, matrices, eigenvalues, 3D, text, sentiment and
    /// machine learning. Use `search` to get a part of it.
    Functions,
    /// Complete, tested queries for common analyses: risk, principal components, portfolios,
    /// pairs, tests, option greeks, news sentiment, forecasts, models.
    Recipes,
    /// What the user's Massive plan includes.
    Access,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct GuideArgs {
    /// Default `guide`.
    pub topic: Option<Topic>,
    /// Topic `functions` or `recipes`: only entries with one of these words, e.g. `eigen`,
    /// `t test`, `volatility`.
    pub search: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct GuideOutput {
    /// Markdown.
    pub text: String,
}

#[tool_router(router = reference_router, vis = "pub(crate)")]
impl MassiveServer {
    #[tool(
        annotations(title = "Find tickers", read_only_hint = true, open_world_hint = false),
        description = "Find a ticker by company, fund, coin, currency or index name, or check what a \
        symbol is. Use it before get_bars / analyze_tickers when the user gives a name, not a symbol.",
        output_schema = schema_for_output::<FindTickersOutput>()
    )]
    async fn find_tickers(
        &self,
        Parameters(a): Parameters<FindTickersArgs>,
    ) -> Result<CallToolResult, String> {
        let engine = self.engine().await?;
        if !engine.table_names().iter().any(|t| t == "tickers") {
            return Err("the `tickers` table isn't downloaded yet (a few MB): call sync_start \
                        {\"dataset\": \"tickers\"}, wait for sync_status to say done, then retry"
                .into());
        }
        let delisted = a.include_delisted.unwrap_or(false);
        let sql = tickers::search_sql(&a.query, a.market.as_deref(), !delisted)
            .map_err(|e| massive_core::errors::message(&e))?;
        let r = engine
            .query(&sql, self.row_cap(Some(a.limit.unwrap_or(20))))
            .await
            .map_err(|e| massive_core::errors::message(&e))?;
        let result = Table::from_result(&r).map_err(|e| massive_core::errors::message(&e))?;
        let next_steps = if result.row_count > 0 {
            vec![]
        } else if delisted {
            vec!["No match: try fewer or other words of the name.".to_string()]
        } else {
            vec!["No match: try fewer words, or include_delisted: true.".to_string()]
        };
        let mut text = table_summary(&result);
        for n in &next_steps {
            text.push_str(&format!("\n{n}"));
        }
        let out = FindTickersOutput { result, next_steps };
        compact_result(&out, &text, Some(&out.result))
    }

    #[tool(
        annotations(title = "Read the guide", read_only_hint = true, open_world_hint = false),
        description = "How to use this server well: tables, SQL conventions, indicator syntax, \
        examples, downloads. Read it once before writing SQL. The same text as the massive:// \
        resources, for clients that can't read resources.",
        output_schema = schema_for_output::<GuideOutput>()
    )]
    async fn guide(&self, Parameters(a): Parameters<GuideArgs>) -> Result<CallToolResult, String> {
        let text = match a.topic.unwrap_or_default() {
            Topic::Guide => context::guide(),
            Topic::Indicators => context::indicators_catalog(),
            Topic::Schema => context::schema(&self.engine().await?).await,
            Topic::Functions => {
                massive_core::ml::find_functions(a.search.as_deref().unwrap_or_default())
            }
            Topic::Recipes => context::recipes(a.search.as_deref().unwrap_or_default()),
            Topic::Access => context::access_markdown(&self.engine().await?),
        };
        let out = GuideOutput { text };
        compact_result(&out, &out.text, None)
    }
}
