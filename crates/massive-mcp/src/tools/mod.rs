//! MCP tool groups. Each module contributes one rmcp `ToolRouter` to `MassiveServer`.
//! Every tool returns `Result<Json<T>, String>`: structured JSON (`T`, with a published
//! output schema) on success, or a tool-level error message the agent can act on.
//! Spell the type out in full: rmcp's `#[tool]` macro detects `Json<T>` syntactically,
//! so a type alias would silently drop the output schema.

pub mod data;
pub mod export;
pub mod health;
pub mod indicators;
pub mod insights;
pub mod live;
pub mod models;
pub mod reference;
pub mod sync;

use chrono::NaiveDate;
pub(crate) fn parse_date(field: &str, s: &str) -> Result<NaiveDate, String> {
    massive_core::input::date(s, chrono::Utc::now().date_naive())
        .map_err(|e| format!("`{field}` can't be `{s}`: {e}"))
}
