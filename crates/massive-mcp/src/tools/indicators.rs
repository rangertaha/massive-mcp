//! Indicator discovery, SQL building and direct computation (structured I/O).

use std::collections::BTreeMap;

use massive_ta::builder::Window;
use massive_ta::{lookup, registry, IndicatorDef};
use rmcp::handler::server::wrapper::{Json, Parameters};
use rmcp::schemars::{self, JsonSchema};
use rmcp::{tool, tool_router};
use serde::{Deserialize, Serialize};

use crate::server::MassiveServer;
use crate::types::{specs_to_calls, IndicatorSpec};

/// Max values per series accepted by compute_indicator.
const MAX_COMPUTE_LEN: usize = 200_000;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ListIndicatorsArgs {
    /// Filter by group: overlap, momentum, volatility, volume, trend, statistic,
    /// price, cycle, operator, candlestick.
    pub group: Option<String>,
    /// Case-insensitive substring match on name or description.
    pub search: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct IndicatorSummary {
    pub name: String,
    pub group: String,
    pub description: String,
    /// SQL function names (one per output).
    pub sql_functions: Vec<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ListIndicatorsOutput {
    pub count: usize,
    /// Indicator counts per group (whole catalog).
    pub groups: BTreeMap<String, usize>,
    pub indicators: Vec<IndicatorSummary>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DescribeIndicatorArgs {
    /// Indicator name, e.g. `macd`.
    pub name: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct InputInfo {
    pub name: String,
    /// Column used when not specified (null = required).
    pub default_column: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ParamInfo {
    pub name: String,
    pub default: f64,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct DescribeIndicatorOutput {
    pub name: String,
    pub group: String,
    pub description: String,
    pub inputs: Vec<InputInfo>,
    pub params: Vec<ParamInfo>,
    pub outputs: Vec<String>,
    /// SQL signatures, one per output.
    pub sql_signatures: Vec<String>,
    /// A ready-to-run example over `stocks_day`.
    pub example_sql: String,
    /// Example spec for get_bars / build_indicator_sql.
    pub example_spec: serde_json::Value,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct BuildSqlArgs {
    pub indicators: Vec<IndicatorSpec>,
    /// Columns that identify one series (default ["ticker"]).
    pub partition_by: Option<Vec<String>>,
    /// Time column (default "window_start").
    pub order_by: Option<String>,
    /// Table for the example query (default "stocks_day").
    pub table: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct SqlExpression {
    /// Result column name.
    pub column: String,
    /// Function call without OVER, e.g. `rsi(close, 14)`.
    pub expr: String,
    /// Full select item: `expr OVER (...) AS "column"`.
    pub select: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct BuildSqlOutput {
    pub expressions: Vec<SqlExpression>,
    pub window: String,
    pub example_sql: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ComputeArgs {
    /// Indicator name, e.g. `rsi`.
    pub name: String,
    /// Series by input name (see describe_indicator), equal lengths, oldest first,
    /// e.g. `{"values": [1.0, 2.0, ...]}` or `{"high": [...], "low": [...], "close": [...]}`.
    /// `null` entries are treated as missing.
    pub inputs: BTreeMap<String, Vec<Option<f64>>>,
    /// Numeric parameters by name; missing -> defaults.
    #[serde(default)]
    pub params: BTreeMap<String, f64>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ComputeOutput {
    pub name: String,
    /// Parameters used (defaults applied).
    pub params: BTreeMap<String, f64>,
    /// Output series by name; `null` during warm-up / undefined.
    pub outputs: BTreeMap<String, Vec<Option<f64>>>,
    /// Last defined value per output.
    pub last: BTreeMap<String, Option<f64>>,
}

fn find(name: &str) -> Result<&'static IndicatorDef, String> {
    lookup(name).ok_or_else(|| format!("{} (see list_indicators)", massive_ta::unknown(name)))
}

fn sql_names(d: &IndicatorDef) -> Vec<String> {
    if d.is_multi() {
        d.outputs.iter().map(|o| format!("{}_{o}", d.name)).collect()
    } else {
        vec![d.name.to_string()]
    }
}

fn default_column(input: &str) -> Option<String> {
    match input {
        "open" | "high" | "low" | "close" | "volume" => Some(input.to_string()),
        "values" | "a" => Some("close".into()),
        _ => None,
    }
}

#[tool_router(router = indicators_router, vis = "pub(crate)")]
impl MassiveServer {
    #[tool(
        annotations(title = "List indicators", read_only_hint = true, open_world_hint = false),
        description = "List technical indicators (filter by group or search). Each is usable in get_bars \
        specs, as SQL window functions, and via compute_indicator."
    )]
    async fn list_indicators(
        &self,
        Parameters(a): Parameters<ListIndicatorsArgs>,
    ) -> Result<Json<ListIndicatorsOutput>, String> {
        let mut groups = BTreeMap::new();
        for d in registry() {
            *groups.entry(d.group.to_string()).or_insert(0) += 1;
        }
        let search = a.search.map(|s| s.to_ascii_lowercase());
        let indicators: Vec<IndicatorSummary> = registry()
            .iter()
            .filter(|d| a.group.as_deref().is_none_or(|g| g.eq_ignore_ascii_case(d.group)))
            .filter(|d| {
                search.as_deref().is_none_or(|s| {
                    d.name.contains(s) || d.description.to_ascii_lowercase().contains(s)
                })
            })
            .map(|d| IndicatorSummary {
                name: d.name.into(),
                group: d.group.into(),
                description: d.description.into(),
                sql_functions: sql_names(d),
            })
            .collect();
        Ok(Json(ListIndicatorsOutput { count: indicators.len(), groups, indicators }))
    }

    #[tool(
        annotations(
            title = "Describe an indicator",
            read_only_hint = true,
            open_world_hint = false
        ),
        description = "Inputs, parameters (with defaults), outputs, SQL signatures and an example for one indicator."
    )]
    async fn describe_indicator(
        &self,
        Parameters(a): Parameters<DescribeIndicatorArgs>,
    ) -> Result<Json<DescribeIndicatorOutput>, String> {
        let d = find(&a.name)?;
        let spec = IndicatorSpec {
            name: d.name.into(),
            // a second series has no default column: show one
            inputs: d
                .inputs
                .iter()
                .filter(|i| default_column(i).is_none())
                .map(|i| (i.to_string(), "open".to_string()))
                .collect(),
            params: d.params.iter().map(|(n, v)| (n.to_string(), *v)).collect(),
            outputs: vec![],
            alias: None,
        };
        let calls = spec.to_calls().map_err(|e| e.to_string())?;
        let w = Window::default();
        let selects: Vec<String> = calls
            .iter()
            .map(|c| c.try_select(&w))
            .collect::<Result<_, _>>()
            .map_err(|e| e.to_string())?;
        let example_sql = format!(
            "SELECT ticker, window_start, close,\n       {}\nFROM stocks_day\nWHERE ticker = 'AAPL'\nORDER BY window_start",
            selects.join(",\n       ")
        );
        Ok(Json(DescribeIndicatorOutput {
            name: d.name.into(),
            group: d.group.into(),
            description: d.description.into(),
            inputs: d
                .inputs
                .iter()
                .map(|i| InputInfo { name: i.to_string(), default_column: default_column(i) })
                .collect(),
            params: d
                .params
                .iter()
                .map(|(n, v)| ParamInfo { name: n.to_string(), default: *v })
                .collect(),
            outputs: d.outputs.iter().map(|s| s.to_string()).collect(),
            sql_signatures: massive_ta::sql::functions()
                .into_iter()
                .filter(|f| f.def.name == d.name)
                .map(|f| f.signature())
                .collect(),
            example_sql,
            example_spec: serde_json::to_value(&spec).unwrap_or_default(),
        }))
    }

    #[tool(
        annotations(title = "Build indicator SQL", read_only_hint = true, open_world_hint = false),
        description = "Turn structured indicator specs into exact, validated SQL window expressions \
        to embed in your own query."
    )]
    async fn build_indicator_sql(
        &self,
        Parameters(a): Parameters<BuildSqlArgs>,
    ) -> Result<Json<BuildSqlOutput>, String> {
        let partition: Vec<String> = a.partition_by.unwrap_or_else(|| vec!["ticker".into()]);
        let part_refs: Vec<&str> = partition.iter().map(String::as_str).collect();
        let w = Window::new(&part_refs, a.order_by.as_deref().unwrap_or("window_start"))
            .map_err(|e| e.to_string())?;
        let table = a.table.unwrap_or_else(|| "stocks_day".into());
        if !massive_ta::builder::is_ident(&table) {
            return Err(format!("invalid table `{table}`"));
        }
        let calls = specs_to_calls(&a.indicators)?;
        let mut expressions = vec![];
        for c in &calls {
            expressions.push(SqlExpression {
                column: c.column_name(),
                expr: c.try_expr().map_err(|e| e.to_string())?,
                select: c.try_select(&w).map_err(|e| e.to_string())?,
            });
        }
        let cols: Vec<String> = expressions.iter().map(|e| e.select.clone()).collect();
        let mut lead: Vec<String> = w.partition_by.clone();
        lead.push(w.order_by.clone());
        let example_sql = format!(
            "SELECT {}{}\nFROM {table}\nWHERE date >= DATE '2025-01-01'",
            lead.join(", "),
            cols.iter().map(|c| format!(",\n       {c}")).collect::<String>()
        );
        Ok(Json(BuildSqlOutput { expressions, window: w.spec(), example_sql }))
    }

    #[tool(
        annotations(
            title = "Compute an indicator",
            read_only_hint = true,
            open_world_hint = false
        ),
        description = "Compute an indicator on arrays you provide (no table needed), like a TA library call. \
        Returns every output series and its last value."
    )]
    async fn compute_indicator(
        &self,
        Parameters(a): Parameters<ComputeArgs>,
    ) -> Result<Json<ComputeOutput>, String> {
        let d = find(&a.name)?;
        let mut series: Vec<Vec<f64>> = vec![];
        let mut len = None;
        for input in d.inputs {
            let v = a.inputs.get(*input).ok_or_else(|| {
                format!("missing input `{input}`; {} needs: {}", d.name, d.inputs.join(", "))
            })?;
            if v.len() > MAX_COMPUTE_LEN {
                return Err(format!("input `{input}` too long (max {MAX_COMPUTE_LEN})"));
            }
            if *len.get_or_insert(v.len()) != v.len() {
                return Err("all inputs must have the same length".into());
            }
            series.push(v.iter().map(|x| x.unwrap_or(f64::NAN)).collect());
        }
        for k in a.inputs.keys() {
            if !d.inputs.contains(&k.as_str()) {
                return Err(format!(
                    "{} has no input `{k}`; inputs: {}",
                    d.name,
                    d.inputs.join(", ")
                ));
            }
        }
        let mut params: Vec<f64> = d.params.iter().map(|(_, v)| *v).collect();
        for (k, v) in &a.params {
            let i = d.params.iter().position(|(n, _)| n == k).ok_or_else(|| {
                let names: Vec<&str> = d.params.iter().map(|(n, _)| *n).collect();
                format!("{} has no parameter `{k}`; parameters: {}", d.name, names.join(", "))
            })?;
            massive_ta::builder::check_param(k, *v).map_err(|e| e.to_string())?;
            params[i] = *v;
        }
        // CPU-bound: run off the async runtime, bounded by the query timeout.
        let params2 = params.clone();
        let task = tokio::task::spawn_blocking(move || {
            let refs: Vec<&[f64]> = series.iter().map(Vec::as_slice).collect();
            d.run(&refs, &params2)
        });
        let timeout = std::time::Duration::from_secs(self.cfg.query.timeout_secs.max(1));
        let outs = tokio::time::timeout(timeout, task)
            .await
            .map_err(|_| format!("compute_indicator exceeded {}s", timeout.as_secs()))?
            .map_err(|e| format!("indicator failed: {e}"))?;
        let mut outputs = BTreeMap::new();
        let mut last = BTreeMap::new();
        for (name, s) in d.outputs.iter().zip(outs) {
            let v: Vec<Option<f64>> = s.into_iter().map(|x| x.is_finite().then_some(x)).collect();
            last.insert(name.to_string(), v.iter().rev().find_map(|x| *x));
            outputs.insert(name.to_string(), v);
        }
        Ok(Json(ComputeOutput {
            name: d.name.into(),
            params: d.params.iter().map(|(n, _)| n.to_string()).zip(params).collect(),
            outputs,
            last,
        }))
    }
}
