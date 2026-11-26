//! Structured tool inputs/outputs shared by several tools.

use std::collections::BTreeMap;

use massive_core::QueryResult;
use massive_ta::builder::Call;
use rmcp::schemars::{self, JsonSchema};
use serde::{Deserialize, Serialize};

/// A column of a result set or table.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct Column {
    pub name: String,
    /// Arrow data type, e.g. `Float64`, `Utf8`, `Timestamp(ns, "UTC")`, `Date32`.
    #[serde(rename = "type")]
    pub data_type: String,
}

/// Tabular result: rows are JSON objects keyed by column name.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct Table {
    pub columns: Vec<Column>,
    pub rows: Vec<serde_json::Map<String, serde_json::Value>>,
    pub row_count: usize,
    /// More rows existed beyond `max_rows`; refine the query or export.
    pub truncated: bool,
}

impl Table {
    pub fn from_result(r: &QueryResult) -> anyhow::Result<Self> {
        use datafusion_json::*;
        use massive_core::datafusion::arrow::array::RecordBatch;
        use massive_core::datafusion::arrow::datatypes::{Field, Schema};
        // Rows are JSON objects keyed by column name, so duplicate names (e.g.
        // `a.close, b.close` in a self-join) would silently overwrite each
        // other. Make names unique: close, close_2, close_3, ...
        let mut seen = std::collections::HashMap::<String, usize>::new();
        let names: Vec<String> = r
            .schema
            .fields()
            .iter()
            .map(|f| {
                let n = seen.entry(f.name().clone()).or_insert(0);
                *n += 1;
                if *n == 1 {
                    f.name().clone()
                } else {
                    format!("{}_{}", f.name(), n)
                }
            })
            .collect();
        let schema = std::sync::Arc::new(Schema::new(
            r.schema
                .fields()
                .iter()
                .zip(&names)
                .map(|(f, n)| Field::new(n, f.data_type().clone(), true))
                .collect::<Vec<_>>(),
        ));
        let batches: Vec<RecordBatch> = r
            .batches
            .iter()
            .map(|b| RecordBatch::try_new(schema.clone(), b.columns().to_vec()))
            .collect::<Result<_, _>>()?;
        let columns = schema
            .fields()
            .iter()
            .map(|f| Column { name: f.name().clone(), data_type: f.data_type().to_string() })
            .collect();
        let rows = batches_to_rows(&batches)?;
        Ok(Self { columns, row_count: rows.len(), rows, truncated: r.truncated })
    }
}

impl Table {
    /// Compact CSV (header + rows) — about 40% fewer tokens than JSON rows.
    pub fn to_csv(&self) -> String {
        fn cell(v: &serde_json::Value) -> String {
            let s = match v {
                serde_json::Value::Null => return String::new(),
                serde_json::Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            if s.contains([',', '"', '\n', '\r']) {
                format!("\"{}\"", s.replace('"', "\"\""))
            } else {
                s
            }
        }
        let names: Vec<&str> = self.columns.iter().map(|c| c.name.as_str()).collect();
        let mut out = names
            .iter()
            .map(|n| cell(&serde_json::Value::String(n.to_string())))
            .collect::<Vec<_>>()
            .join(",");
        out.push('\n');
        for row in &self.rows {
            let line: Vec<String> =
                names.iter().map(|n| row.get(*n).map(cell).unwrap_or_default()).collect();
            out.push_str(&line.join(","));
            out.push('\n');
        }
        out
    }
}

/// Tool result whose text content is compact (a short summary line plus CSV
/// when there is a table) while `structuredContent` carries the full typed
/// output. Agents typically read the text, so this is what costs tokens.
pub fn compact_result<T: Serialize>(
    out: &T,
    summary: &str,
    table: Option<&Table>,
) -> Result<rmcp::model::CallToolResult, String> {
    let mut text = summary.to_string();
    if let Some(t) = table {
        text.push('\n');
        text.push_str(&t.to_csv());
    }
    let value = serde_json::to_value(out).map_err(|e| e.to_string())?;
    let mut r = rmcp::model::CallToolResult::structured(value);
    r.content = vec![rmcp::model::ContentBlock::text(text)];
    Ok(r)
}

/// One-line description of a table result.
pub fn table_summary(t: &Table) -> String {
    let mut s = format!("{} row(s)", t.row_count);
    if t.truncated {
        s.push_str(" (truncated: aggregate, filter, use summary=true, or export)");
    }
    s
}

mod datafusion_json {
    use massive_core::datafusion::arrow::array::RecordBatch;
    use massive_core::datafusion::arrow::json::{writer::JsonArray, WriterBuilder};

    pub fn batches_to_rows(
        batches: &[RecordBatch],
    ) -> anyhow::Result<Vec<serde_json::Map<String, serde_json::Value>>> {
        let mut buf = Vec::new();
        {
            let mut w =
                WriterBuilder::new().with_explicit_nulls(true).build::<_, JsonArray>(&mut buf);
            for b in batches {
                w.write(b)?;
            }
            w.finish()?;
        }
        if buf.is_empty() {
            return Ok(vec![]);
        }
        Ok(serde_json::from_slice(&buf)?)
    }
}

/// One indicator to compute. Example:
/// `{"name": "bbands", "inputs": {"values": "close"}, "params": {"period": 20}, "outputs": ["upper", "lower"]}`
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct IndicatorSpec {
    /// Indicator name from list_indicators, e.g. `rsi`, `macd`, `bbands`, `cdlhammer`.
    pub name: String,
    /// Map of indicator input -> column or arithmetic expression, e.g.
    /// `{"values": "close"}` or `{"values": "(high + low) / 2"}`.
    /// Defaults: open/high/low/close/volume -> same-named column; values/a -> close.
    #[serde(default)]
    pub inputs: BTreeMap<String, String>,
    /// Numeric parameters by name, e.g. `{"period": 14}`. Missing -> defaults.
    #[serde(default)]
    pub params: BTreeMap<String, f64>,
    /// For multi-output indicators: which outputs to return (default: all).
    #[serde(default)]
    pub outputs: Vec<String>,
    /// Result column name (multi-output: `<alias>_<output>`). Default derived from name + params.
    pub alias: Option<String>,
}

impl IndicatorSpec {
    /// Build validated calls (one per output).
    pub fn to_calls(&self) -> Result<Vec<Call>, massive_ta::builder::Error> {
        let mut c = Call::new(&self.name)?;
        for (k, v) in &self.inputs {
            c = c.input(k, v)?;
        }
        for (k, v) in &self.params {
            c = c.param(k, *v)?;
        }
        if let Some(a) = &self.alias {
            c = c.alias(a)?;
        }
        let outs: Vec<&str> = self.outputs.iter().map(String::as_str).collect();
        c.expand(&outs)
    }
}

/// Parse many specs into calls.
pub fn specs_to_calls(specs: &[IndicatorSpec]) -> Result<Vec<Call>, String> {
    let mut out = vec![];
    for s in specs {
        out.extend(s.to_calls().map_err(|e| format!("indicator `{}`: {e}", s.name))?);
    }
    Ok(out)
}
