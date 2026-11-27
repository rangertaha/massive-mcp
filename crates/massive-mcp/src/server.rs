use std::sync::Arc;

use anyhow::Result;
use massive_core::{Config, Engine};
use rmcp::handler::server::router::prompt::PromptRouter;
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::model::{
    Implementation, ListResourceTemplatesResult, ListResourcesResult, PaginatedRequestParams,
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
    pub(crate) engine: Arc<RwLock<Engine>>,
    pub(crate) jobs: JobManager,
    /// Serializes job starts (cap check + insert).
    pub(crate) start_lock: Arc<std::sync::Mutex<()>>,
    tool_router: ToolRouter<Self>,
    prompt_router: PromptRouter<Self>,
    /// Static guidance plus a snapshot of the lake taken at startup.
    instructions: Arc<String>,
}

impl MassiveServer {
    pub async fn new(cfg: Config) -> Result<Self> {
        let engine = Engine::new(&cfg).await?;
        let instructions =
            format!("{}\n{}", context::instructions(), context::snapshot(&engine, &cfg).await);
        Ok(Self {
            cfg: Arc::new(cfg),
            engine: Arc::new(RwLock::new(engine)),
            jobs: JobManager::default(),
            start_lock: Arc::default(),
            tool_router: Self::data_router()
                + Self::indicators_router()
                + Self::insights_router()
                + Self::sync_router()
                + Self::health_router(),
            prompt_router: Self::prompt_router(),
            instructions: Arc::new(instructions),
        })
    }

    /// Re-register tables if a sync created new ones.
    pub(crate) async fn refresh_engine(&self) {
        // Cheap check under the read lock; only take the write lock (which
        // waits for in-flight readers) when the set of tables really changed.
        if !self.engine.read().await.needs_refresh() {
            return;
        }
        let mut e = self.engine.write().await;
        if let Err(err) = e.refresh_if_changed().await {
            tracing::warn!("engine refresh failed: {err:#}");
        }
    }

    /// A snapshot of the engine to run work on without holding the lock, so a
    /// long query/export never blocks other calls (Engine clones are cheap:
    /// they share the DataFusion session).
    pub(crate) async fn engine(&self) -> Engine {
        self.refresh_engine().await;
        self.engine.read().await.clone()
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
            context::URI_SCHEMA => context::schema(&self.engine().await).await,
            context::URI_INDICATORS => context::indicators_catalog(),
            context::URI_ACCESS => context::access_markdown(&self.engine().await),
            _ if uri.starts_with(context::URI_TABLE_PREFIX) => {
                let name = &uri[context::URI_TABLE_PREFIX.len()..];
                context::table_markdown(&self.engine().await, name)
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
