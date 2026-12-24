use std::sync::Arc;

use anyhow::Result;
use massive_core::{Config, Engine};
use rmcp::handler::server::router::prompt::PromptRouter;
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::tool::ToolCallContext;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, Implementation,
    ListResourceTemplatesResult, ListResourcesResult, PaginatedRequestParams,
    ReadResourceRequestParams, ReadResourceResponse, ReadResourceResult, Resource,
    ResourceContents, ResourceTemplate, ServerCapabilities, ServerConfig,
};
use rmcp::service::RequestContext;
use rmcp::{prompt_handler, tool_handler, ErrorData, RoleServer, ServerHandler};
use tokio::sync::RwLock;

use crate::context;
use crate::jobs::JobManager;

#[derive(Clone)]
pub struct MassiveServer {
    pub(crate) cfg: Arc<Config>,
    /// Built in the background after connect (see [`MassiveServer::engine`]).
    pub(crate) engine: Arc<tokio::sync::OnceCell<RwLock<Engine>>>,
    pub(crate) jobs: JobManager,
    /// Serializes job starts (cap check + insert).
    pub(crate) start_lock: Arc<std::sync::Mutex<()>>,
    /// Export-to-folder jobs.
    pub(crate) exports: crate::tools::export::ExportJobs,
    /// Live feeds started by this server.
    pub(crate) live: Arc<tokio::sync::Mutex<Option<crate::tools::live::LiveRun>>>,
    tool_router: ToolRouter<Self>,
    prompt_router: PromptRouter<Self>,
    /// Static guidance plus a snapshot of the lake taken at startup.
    instructions: Arc<String>,
}

impl MassiveServer {
    pub async fn new(cfg: Config) -> Result<Self> {
        // Answer the client's handshake at once: the engine (which lists the
        // lake, possibly a bucket) is built in the background, and the first
        // tool call that needs it waits for it.
        let lake = massive_core::lake::Lake::for_config(&cfg, cfg.ensure_data_dir()?)?;
        let instructions =
            format!("{}\n{}", context::instructions(), context::snapshot(&lake, &cfg).await);
        let server = Self {
            cfg: Arc::new(cfg),
            engine: Arc::default(),
            jobs: JobManager::default(),
            start_lock: Arc::default(),
            exports: Default::default(),
            live: Default::default(),
            tool_router: Self::data_router()
                + Self::indicators_router()
                + Self::insights_router()
                + Self::reference_router()
                + Self::models_router()
                + Self::sync_router()
                + Self::export_router()
                + Self::live_router()
                + Self::health_router(),
            prompt_router: Self::prompt_router(),
            instructions: Arc::new(instructions),
        };
        let warm = server.clone();
        tokio::spawn(async move {
            if let Err(e) = warm.engine_lock().await {
                tracing::warn!("loading the lake: {e}");
            }
        });
        Ok(server)
    }

    /// The engine, built on first use (one build even with concurrent
    /// callers; a failed build is retried by the next call).
    async fn engine_lock(&self) -> Result<&RwLock<Engine>, String> {
        self.engine
            .get_or_try_init(|| async {
                Engine::new(&self.cfg)
                    .await
                    .map(RwLock::new)
                    .map_err(|e| format!("loading the lake: {e:#}"))
            })
            .await
    }

    /// Re-register tables if a sync created new ones.
    pub(crate) async fn refresh_engine(&self) {
        let Ok(engine) = self.engine_lock().await else { return };
        // Cheap check under the read lock; only take the write lock (which
        // waits for in-flight readers) when the set of tables really changed.
        if !engine.read().await.needs_refresh() {
            return;
        }
        let mut e = engine.write().await;
        if let Err(err) = e.refresh_if_changed().await {
            tracing::warn!("engine refresh failed: {err:#}");
        }
    }

    /// A snapshot of the engine to run work on without holding the lock, so a
    /// long query/export never blocks other calls (Engine clones are cheap:
    /// they share the DataFusion session).
    pub(crate) async fn engine(&self) -> Result<Engine, String> {
        let engine = self.engine_lock().await?;
        self.refresh_engine().await;
        Ok(engine.read().await.clone())
    }

    /// Row cap for a call: the agent may ask for fewer, never more, than config.
    pub(crate) fn row_cap(&self, requested: Option<usize>) -> usize {
        let max = self.cfg.query.max_rows.max(1);
        requested.unwrap_or(max).clamp(1, max)
    }
}

#[tool_handler(router = self.tool_router)]
#[prompt_handler(router = self.prompt_router)]
impl ServerHandler for MassiveServer {
    /// Fits the arguments to the tool's schema first (see [`crate::args`]).
    async fn call_tool(
        &self,
        mut request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        if let Some(tool) = self.tool_router.get(&request.name) {
            let args = request.arguments.take().unwrap_or_default();
            match crate::args::fit(&tool.input_schema, args) {
                Ok(a) => request.arguments = Some(a),
                Err(e) => {
                    return Ok(CallToolResult::error(vec![ContentBlock::text(e)]).into());
                }
            }
        }
        self.tool_router.call(ToolCallContext::new(self, request, context)).await
    }

    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_resources()
                .enable_prompts()
                .build(),
        )
        .with_server_info(Implementation::new("massive", env!("CARGO_PKG_VERSION")))
        .with_instructions(self.instructions.as_str())
    }

    async fn list_resource_templates(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourceTemplatesResult, ErrorData> {
        Ok(ListResourceTemplatesResult::with_all_items(vec![ResourceTemplate::new(
            context::URI_TABLE_TEMPLATE,
            "table",
        )
        .with_description("One local table: columns, date coverage and sample rows")
        .with_mime_type("text/markdown")]))
    }

    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, ErrorData> {
        let md = "text/markdown";
        Ok(ListResourcesResult::with_all_items(vec![
            Resource::new(context::URI_GUIDE, "guide")
                .with_description(
                    "How to use this server: data model, performance, indicators, downloads",
                )
                .with_mime_type(md),
            Resource::new(context::URI_SCHEMA, "schema")
                .with_description("Local tables, columns and date coverage (live)")
                .with_mime_type(md),
            Resource::new(context::URI_INDICATORS, "indicators")
                .with_description("All indicator SQL functions with signatures")
                .with_mime_type(md),
            Resource::new(context::URI_FUNCTIONS, "functions")
                .with_description(
                    "SQL functions for statistics, matrices, calculus, probability, text and models",
                )
                .with_mime_type(md),
            Resource::new(context::URI_RECIPES, "recipes")
                .with_description("Complete, tested queries for common analyses")
                .with_mime_type(md),
            Resource::new(context::URI_ACCESS, "access")
                .with_description(
                    "Which datasets and date ranges the user's Massive plan includes (cached probe)",
                )
                .with_mime_type(md),
        ]))
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        let uri = request.uri.as_str();
        let text = match uri {
            context::URI_GUIDE => context::guide(),
            context::URI_SCHEMA => context::schema(&self.engine().await.map_err(internal)?).await,
            context::URI_INDICATORS => context::indicators_catalog(),
            context::URI_FUNCTIONS => massive_core::ml::functions_markdown(),
            context::URI_RECIPES => context::RECIPES.to_string(),
            context::URI_ACCESS => {
                context::access_markdown(&self.engine().await.map_err(internal)?)
            }
            _ if uri.starts_with(context::URI_TABLE_PREFIX) => {
                let name = &uri[context::URI_TABLE_PREFIX.len()..];
                context::table_markdown(&self.engine().await.map_err(internal)?, name)
                    .await
                    .map_err(|e| ErrorData::invalid_params(e, None))?
            }
            _ => return Err(ErrorData::invalid_params(format!("unknown resource `{uri}`"), None)),
        };
        Ok(ReadResourceResult::new(vec![
            ResourceContents::text(text, uri).with_mime_type("text/markdown")
        ])
        .into())
    }
}

fn internal(e: String) -> ErrorData {
    ErrorData::internal_error(e, None)
}
