//! Render query results as text (shared by the CLI and MCP server).

use anyhow::Result;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::csv::WriterBuilder;
use datafusion::arrow::json::LineDelimitedWriter;
use datafusion::arrow::util::pretty::pretty_format_batches;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TextFormat {
    /// Box-drawn table (human friendly).
    #[default]
    Table,
    /// CSV with header (compact; good for LLMs).
    Csv,
    /// Newline-delimited JSON objects.
    Json,
}

impl std::str::FromStr for TextFormat {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> Result<Self> {
        match s.to_ascii_lowercase().as_str() {
            "table" => Ok(Self::Table),
            "csv" => Ok(Self::Csv),
            "json" | "jsonl" | "ndjson" => Ok(Self::Json),
            _ => anyhow::bail!("unknown format `{s}` (table, csv, json)"),
        }
    }
}

pub fn render(batches: &[RecordBatch], format: TextFormat) -> Result<String> {
    match format {
        TextFormat::Table => Ok(pretty_format_batches(batches)?.to_string()),
        TextFormat::Csv => {
            let mut buf = Vec::new();
            {
                let mut w = WriterBuilder::new().with_header(true).build(&mut buf);
                for b in batches {
                    w.write(b)?;
                }
            }
            // Header is written once per writer, so a single writer across batches is correct.
            Ok(String::from_utf8(buf)?)
        }
        TextFormat::Json => {
            let mut buf = Vec::new();
            {
                let mut w = LineDelimitedWriter::new(&mut buf);
                for b in batches {
                    w.write(b)?;
                }
                w.finish()?;
            }
            Ok(String::from_utf8(buf)?)
        }
    }
}
