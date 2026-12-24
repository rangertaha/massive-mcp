//! Render query results as text (shared by the CLI and MCP server).

use anyhow::Result;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::csv::WriterBuilder;
use datafusion::arrow::json::LineDelimitedWriter;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TextFormat {
    /// Plain table for people: at most [`WIDTH`] columns, numbers rounded.
    #[default]
    Table,
    /// CSV with header (compact; good for LLMs).
    Csv,
    /// Newline-delimited JSON objects.
    Json,
    /// Arrow IPC stream (binary), for Polars, pandas, DuckDB, ...
    Arrow,
}

impl std::str::FromStr for TextFormat {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> Result<Self> {
        match s.to_ascii_lowercase().as_str() {
            "table" => Ok(Self::Table),
            "csv" => Ok(Self::Csv),
            "json" | "jsonl" | "ndjson" => Ok(Self::Json),
            "arrow" | "ipc" => Ok(Self::Arrow),
            _ => anyhow::bail!("use table, csv, json or arrow"),
        }
    }
}

/// The result as an Arrow IPC stream.
pub fn arrow_stream(r: &crate::QueryResult) -> Result<Vec<u8>> {
    let mut w = datafusion::arrow::ipc::writer::StreamWriter::try_new(vec![], &r.schema)?;
    for b in &r.batches {
        // batches may differ from the schema in whether a column can be NULL
        w.write(&RecordBatch::try_new(r.schema.clone(), b.columns().to_vec())?)?;
    }
    Ok(w.into_inner()?)
}

pub fn render(batches: &[RecordBatch], format: TextFormat) -> Result<String> {
    match format {
        TextFormat::Table => Ok(table(batches, WIDTH)?),
        TextFormat::Arrow => anyhow::bail!("arrow is a binary format: use `massive query`"),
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

/// Width assumed for text output.
pub const WIDTH: usize = 80;

/// Break lines longer than `width` at spaces; continuation lines start with
/// `indent` spaces. A word that doesn't fit (a path, a URL) is left whole.
pub fn wrap(text: &str, width: usize, indent: usize) -> String {
    let mut out: Vec<String> = vec![];
    for line in text.lines() {
        let lead = line.len() - line.trim_start().len();
        let mut cur = " ".repeat(lead);
        let mut empty = true;
        for (i, word) in line.trim_start().split(' ').enumerate() {
            let len = cur.chars().count() + usize::from(i > 0) + word.chars().count();
            if !empty && len > width {
                out.push(cur.trim_end().to_string());
                cur = format!("{}{word}", " ".repeat(lead + indent));
            } else {
                if !empty {
                    cur.push(' ');
                }
                cur.push_str(word);
            }
            empty = false;
        }
        out.push(cur.trim_end().to_string());
    }
    out.join("\n")
}

/// A number for display: enough digits to be useful, no noise.
fn number(v: f64) -> String {
    let a = v.abs();
    if !v.is_finite() || a >= 1e15 || (a > 0.0 && a < 1e-9) {
        return format!("{v:e}");
    }
    let decimals = match a {
        _ if a >= 1000.0 => 2,
        _ if a >= 1.0 => 4,
        _ if a == 0.0 => 0,
        _ => (5 - a.log10().floor() as i32) as usize,
    };
    let s = format!("{v:.decimals$}");
    if s.contains('.') {
        s.trim_end_matches('0').trim_end_matches('.').to_string()
    } else {
        s
    }
}

struct Col {
    cells: Vec<String>, // header first
    right: bool,
    width: usize,
}

/// A plain table at most `width` columns wide. Numbers are rounded for
/// display. Long text is cut with `…`; if that isn't enough, the remaining
/// columns follow in further blocks that repeat the leading key columns.
pub fn table(batches: &[RecordBatch], width: usize) -> Result<String> {
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::{DataType, Float64Type};
    use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
    if batches.iter().all(|b| b.num_rows() == 0) {
        return Ok("(no rows)".into());
    }
    let schema = batches[0].schema();
    let mut cols: Vec<Col> = vec![];
    for (i, f) in schema.fields().iter().enumerate() {
        let ty = f.data_type();
        let mut cells = vec![f.name().replace('\n', " ")];
        for b in batches {
            let a = b.column(i);
            if ty.is_floating() {
                let a = cast(a, &DataType::Float64)?;
                let a = a.as_primitive::<Float64Type>();
                cells.extend(a.iter().map(|v| v.map(number).unwrap_or_default()));
                continue;
            }
            let opts = FormatOptions::default().with_display_error(true);
            let fmt = ArrayFormatter::try_new(a.as_ref(), &opts)?;
            cells.extend((0..a.len()).map(|r| fmt.value(r).to_string().replace(['\n', '\r'], " ")));
        }
        if matches!(ty, DataType::Timestamp(..)) {
            let short = |c: &str| c.replacen('T', " ", 1).trim_end_matches('Z').to_string();
            let mut v: Vec<String> = cells[1..].iter().map(|c| short(c)).collect();
            if v.iter().all(|c| c.is_empty() || (c.len() == 19 && c.ends_with(":00"))) {
                v.iter_mut().for_each(|c| c.truncate(16));
            }
            cells.splice(1.., v);
        }
        let w = cells.iter().map(|c| c.chars().count()).max().unwrap_or(0);
        cols.push(Col { cells, right: ty.is_numeric(), width: w });
    }
    const MIN_TEXT: usize = 16;
    let total = |c: &[Col]| c.iter().map(|c| c.width + 2).sum::<usize>().saturating_sub(2);
    let shrunk: usize =
        cols.iter().map(|c| 2 + if c.right { c.width } else { c.width.min(MIN_TEXT) }).sum();
    if shrunk.saturating_sub(2) <= width {
        while total(&cols) > width {
            match cols.iter_mut().filter(|c| !c.right).max_by_key(|c| c.width) {
                Some(c) => c.width -= 1,
                None => break,
            }
        }
    } else {
        // text at most half a line, so that a block holds several columns
        for c in cols.iter_mut().filter(|c| !c.right) {
            c.width = c.width.min(width / 2);
        }
    }
    let is_key = |i: usize| {
        let n = cols[i].cells[0].as_str();
        (i == 0 && cols[i].width <= 24)
            || (i == 1 && matches!(n, "date" | "window_start" | "published_utc" | "ticker"))
    };
    let keys: Vec<usize> =
        (0..cols.len().min(2)).take_while(|i| is_key(*i)).filter(|_| cols.len() > 2).collect();
    let key_width: usize = keys.iter().map(|i| cols[*i].width + 2).sum();
    let mut blocks: Vec<Vec<usize>> = vec![keys.clone()];
    let mut used = key_width;
    for (i, c) in cols.iter().enumerate().skip(keys.len()) {
        let last = blocks.last_mut().unwrap();
        if last.len() > keys.len() && used + c.width > width {
            blocks.push(keys.iter().copied().chain([i]).collect());
            used = key_width + c.width + 2;
        } else {
            last.push(i);
            used += c.width + 2;
        }
    }
    let mut out = String::new();
    for (b, block) in blocks.iter().enumerate() {
        if b > 0 {
            out.push('\n');
        }
        for row in 0..cols[0].cells.len() {
            let mut line = String::new();
            for i in block {
                let c = &cols[*i];
                let mut s = c.cells[row].clone();
                if s.chars().count() > c.width {
                    s = s.chars().take(c.width.saturating_sub(1)).collect::<String>() + "…";
                }
                let w = c.width;
                line += &if c.right { format!("{s:>w$}  ") } else { format!("{s:<w$}  ") };
            }
            out.push_str(line.trim_end());
            out.push('\n');
            if row == 0 {
                let rule: Vec<String> = block.iter().map(|i| "-".repeat(cols[*i].width)).collect();
                out.push_str(&rule.join("  "));
                out.push('\n');
            }
        }
    }
    out.pop();
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Float64Array, StringArray};
    use std::sync::Arc;

    #[test]
    fn wraps_at_spaces_and_keeps_long_words() {
        assert_eq!(wrap("aaa bbb ccc", 7, 2), "aaa bbb\n  ccc");
        assert_eq!(wrap("x\n  y zzzzzzzzzzzz", 6, 0), "x\n  y\n  zzzzzzzzzzzz");
        assert_eq!(wrap("short", 80, 2), "short");
    }

    #[test]
    fn numbers_are_readable() {
        for (v, s) in [
            (2787380.403755, "2787380.4"),
            (172.0, "172"),
            (46.08162796, "46.0816"),
            (0.000012345678, "0.0000123457"),
            (-0.5, "-0.5"),
            (100.0, "100"),
            (0.0, "0"),
        ] {
            assert_eq!(number(v), s);
        }
    }

    #[test]
    fn tables_never_exceed_the_width() {
        let text: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(200), "é".into()]));
        let num: ArrayRef = Arc::new(Float64Array::from(vec![Some(123456.789), None]));
        for n in [1, 3, 8, 30] {
            let cols = (0..n).map(|i| {
                (format!("c{i}"), if i % 3 == 1 { text.clone() } else { num.clone() }, true)
            });
            let b = RecordBatch::try_from_iter_with_nullable(cols).unwrap();
            let t = table(&[b], 80).unwrap();
            assert!(t.lines().all(|l| l.chars().count() <= 80), "{t}");
            // no column is lost
            for i in 0..n {
                assert!(t.contains(&format!("c{i}")), "{t}");
            }
        }
        assert_eq!(table(&[], 80).unwrap(), "(no rows)");
    }
}
