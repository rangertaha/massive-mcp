//! Training, listing and running models.

use massive_core::errors::message;
use massive_core::ml::{Metrics, Model, Spec, TrainRequest};
use rmcp::handler::server::common::schema_for_output;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::CallToolResult;
use rmcp::schemars::{self, JsonSchema};
use rmcp::{tool, tool_router};
use serde::{Deserialize, Serialize};

use crate::server::MassiveServer;
use crate::types::{compact_result, table_summary, Table};

#[derive(Debug, Clone, Copy, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ModelKind {
    /// Linear (ridge) regression.
    Linear,
    /// Logistic regression, for a target of 0 and 1.
    Logistic,
    /// Gradient-boosted trees, for values or 0/1.
    Boost,
    /// Neural network, for values or 0/1.
    Neural,
    /// Clusters; no target.
    Kmeans,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct TrainModelArgs {
    /// Name to save it under: a-z, 0-9, _ and -.
    pub name: String,
    pub kind: ModelKind,
    /// One SELECT with a `date` column, the features and the target, e.g.
    /// `SELECT * FROM (SELECT ticker, date, rsi(close,14) OVER w AS rsi, lead(close) OVER w / close - 1
    /// AS next FROM stocks_day WHERE ticker IN ('SPY','QQQ') AND date >= DATE '2024-01-01'
    /// WINDOW w AS (PARTITION BY ticker ORDER BY window_start))`. At most 500000 rows.
    pub sql: String,
    /// Column to predict. Not for kmeans.
    pub target: Option<String>,
    /// Feature columns (default: every numeric column except the target).
    pub features: Option<Vec<String>>,
    /// Predict the probability of 1 (default: yes if the target is only 0 and 1).
    pub classify: Option<bool>,
    /// Share of the days, at the end, kept for testing (default 0.2).
    #[schemars(range(min = 0, max = 0.9))]
    pub test_share: Option<f64>,
    /// Days left out between training and test (default 1); at least the days the target looks ahead.
    pub gap_days: Option<usize>,
    /// Penalty on large weights (default 0.001).
    pub lambda: Option<f64>,
    /// boost, neural: step size (default 0.1 and 0.003).
    pub learning_rate: Option<f64>,
    /// neural: passes over the data (default 50).
    pub epochs: Option<usize>,
    /// neural: neurons per hidden layer (default [16, 8]).
    pub hidden: Option<Vec<usize>>,
    /// boost: number of trees (default 100).
    pub trees: Option<usize>,
    /// boost: depth of a tree (default 3).
    pub depth: Option<usize>,
    /// kmeans: number of clusters (default 4).
    pub clusters: Option<usize>,
    /// Same seed, same model (default 1).
    pub seed: Option<u64>,
    /// Overwrite a model of the same name (default false).
    pub replace: Option<bool>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ModelInfo {
    pub name: String,
    pub kind: String,
    /// True: predicts the probability of 1.
    pub classifier: bool,
    pub target: Option<String>,
    /// In the order `predict` needs them.
    pub features: Vec<String>,
    /// Share of the influence of each feature.
    pub importance: Vec<f64>,
    pub period: Option<String>,
    pub rows_train: usize,
    pub rows_test: usize,
    pub train_metrics: Metrics,
    /// On days the model has not seen: the ones to report.
    pub test_metrics: Metrics,
    pub created: String,
    /// The query it was trained on.
    pub sql: String,
}

impl From<&Model> for ModelInfo {
    fn from(m: &Model) -> Self {
        Self {
            name: m.name.clone(),
            kind: m.kind.name().into(),
            classifier: m.classifier,
            target: m.target.clone(),
            features: m.features.clone(),
            importance: m.importance.clone(),
            period: m.period.clone(),
            rows_train: m.rows_train,
            rows_test: m.rows_test,
            train_metrics: m.train.clone(),
            test_metrics: m.test.clone(),
            created: m.created.clone(),
            sql: m.sql.clone(),
        }
    }
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct TrainModelOutput {
    pub model: ModelInfo,
    pub notes: Vec<String>,
    pub next_steps: Vec<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ListModelsArgs {
    /// Only this model.
    pub name: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ListModelsOutput {
    pub models: Vec<ModelInfo>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct PredictArgs {
    /// Name of a saved model.
    pub model: String,
    /// One SELECT that returns the model's feature columns (others are kept).
    pub sql: String,
    /// Max rows.
    #[schemars(range(min = 1))]
    pub max_rows: Option<usize>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct PredictOutput {
    /// The query's rows with a `prediction` column.
    pub result: Table,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct PolarsArgs {
    /// Query on the lake (as in the query tool) whose result is loaded into memory:
    /// filter on `date` and select only the columns you need.
    pub lake_sql: String,
    /// Polars SQL on that result, which is the table `lake`, e.g.
    /// `SELECT ticker, AVG(close) AS mean FROM lake GROUP BY ticker`.
    pub sql: String,
    /// Max rows.
    #[schemars(range(min = 1))]
    pub max_rows: Option<usize>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct PolarsOutput {
    pub result: Table,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DeleteModelArgs {
    /// Name of a saved model.
    pub name: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct DeleteModelOutput {
    pub deleted: String,
}

fn summary(m: &ModelInfo) -> String {
    let show =
        |x: &Metrics| x.iter().map(|(k, v)| format!("{k} {v:.4}")).collect::<Vec<_>>().join(", ");
    let test = match m.rows_test {
        0 => "not tested".to_string(),
        n => format!("test ({n} rows): {}", show(&m.test_metrics)),
    };
    format!("{} ({}): {}; features: {}", m.name, m.kind, test, m.features.join(", "))
}

#[tool_router(router = models_router, vis = "pub(crate)")]
impl MassiveServer {
    #[tool(
        annotations(title = "Train a model", read_only_hint = false, destructive_hint = false, open_world_hint = false),
        description = "Train a model on the result of a query and save it: linear, logistic, boosted trees, \
        neural network or clusters. Tested on the last days, which it has not seen. Features may only use \
        the past; make the target with lead(...). Use the saved model with predict.",
        output_schema = schema_for_output::<TrainModelOutput>()
    )]
    async fn train_model(
        &self,
        Parameters(a): Parameters<TrainModelArgs>,
    ) -> Result<CallToolResult, String> {
        let d = Spec::default();
        let req = TrainRequest {
            name: a.name,
            kind: format!("{:?}", a.kind).to_lowercase(),
            sql: a.sql,
            target: a.target,
            features: a.features.unwrap_or_default(),
            classify: a.classify,
            test_share: a.test_share.unwrap_or(0.2),
            gap_days: a.gap_days.unwrap_or(1),
            spec: Spec {
                lambda: a.lambda.unwrap_or(d.lambda),
                epochs: a.epochs.unwrap_or(d.epochs),
                learning_rate: a.learning_rate.unwrap_or(d.learning_rate),
                hidden: a.hidden.unwrap_or(d.hidden),
                trees: a.trees.unwrap_or(d.trees),
                depth: a.depth.unwrap_or(d.depth),
                clusters: a.clusters.unwrap_or(d.clusters),
                seed: a.seed.unwrap_or(d.seed),
            },
            replace: a.replace.unwrap_or(false),
        };
        let t = self.engine().await?.train(&req).await.map_err(|e| message(&e))?;
        let model = ModelInfo::from(&*t.model);
        let mut text = summary(&model);
        for n in &t.notes {
            text.push_str(&format!("\n{n}"));
        }
        let next_steps = vec![format!(
            "predict {{\"model\": \"{}\", \"sql\": ...}} with the columns {}",
            model.name,
            model.features.join(", ")
        )];
        compact_result(&TrainModelOutput { model, notes: t.notes, next_steps }, &text, None)
    }

    #[tool(
        annotations(title = "List models", read_only_hint = true, open_world_hint = false),
        description = "Saved models: features, target, training period, metrics on unseen days, feature \
        importance and the training query.",
        output_schema = schema_for_output::<ListModelsOutput>()
    )]
    async fn list_models(
        &self,
        Parameters(a): Parameters<ListModelsArgs>,
    ) -> Result<CallToolResult, String> {
        let s = self.engine().await?.models();
        let found = match &a.name {
            Some(n) => s.load(n).map(|m| vec![m]),
            None => s.list(),
        };
        let models: Vec<ModelInfo> =
            found.map_err(|e| message(&e))?.iter().map(|m| ModelInfo::from(&**m)).collect();
        let text = match models.len() {
            0 => "no models yet: use train_model".to_string(),
            _ => models.iter().map(summary).collect::<Vec<_>>().join("\n"),
        };
        compact_result(&ListModelsOutput { models }, &text, None)
    }

    #[tool(
        annotations(title = "Predict", read_only_hint = true, open_world_hint = false),
        description = "Run a saved model on every row of a query: a value, the probability of 1, or the \
        cluster number. In the query tool, use predict('model', [feature, ...]) instead.",
        output_schema = schema_for_output::<PredictOutput>()
    )]
    async fn predict(
        &self,
        Parameters(a): Parameters<PredictArgs>,
    ) -> Result<CallToolResult, String> {
        let engine = self.engine().await?;
        let r = async {
            let sql = engine.predict_sql(&a.model, &a.sql)?;
            Table::from_result(&engine.query(&sql, self.row_cap(a.max_rows)).await?)
        };
        let result = r.await.map_err(|e| message(&e))?;
        let text = table_summary(&result);
        let out = PredictOutput { result };
        compact_result(&out, &text, Some(&out.result))
    }

    #[tool(
        annotations(title = "Polars SQL", read_only_hint = true, open_world_hint = false),
        description = "Load a query result into Polars and run Polars SQL on it. Only when the user asks \
        for Polars: the query tool does the same work without loading everything into memory.",
        output_schema = schema_for_output::<PolarsOutput>()
    )]
    async fn polars_query(
        &self,
        Parameters(a): Parameters<PolarsArgs>,
    ) -> Result<CallToolResult, String> {
        let engine = self.engine().await?;
        let r = massive_polars::sql(&engine, &a.lake_sql, &a.sql).await;
        let r = r.map_err(|e| message(&e))?.head(self.row_cap(a.max_rows));
        let result = Table::from_result(&r).map_err(|e| message(&e))?;
        let text = table_summary(&result);
        let out = PolarsOutput { result };
        compact_result(&out, &text, Some(&out.result))
    }

    #[tool(
        annotations(title = "Delete a model", read_only_hint = false, destructive_hint = true, open_world_hint = false),
        description = "Delete a saved model. Only when the user asks for it.",
        output_schema = schema_for_output::<DeleteModelOutput>()
    )]
    async fn delete_model(
        &self,
        Parameters(a): Parameters<DeleteModelArgs>,
    ) -> Result<CallToolResult, String> {
        self.engine().await?.models().delete(&a.name).map_err(|e| message(&e))?;
        let text = format!("deleted {}", a.name);
        compact_result(&DeleteModelOutput { deleted: a.name }, &text, None)
    }
}
