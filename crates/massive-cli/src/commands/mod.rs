//! One module per subcommand.

pub mod analyze;
pub mod backfill;
pub mod config;
pub mod datasets;
pub mod doctor;
pub mod export;
pub mod indicators;
pub mod live;
pub mod market;
pub mod model;
pub mod prune;
pub mod query;
pub mod storage;
pub mod sync;
pub mod tickers;
pub mod verify;

use chrono::NaiveDate;

pub(crate) fn parse_date(s: &str) -> Result<NaiveDate, String> {
    massive_core::input::date(s, chrono::Utc::now().date_naive())
}

/// Print a note to stderr, wrapped.
pub(crate) fn note(text: &str) {
    eprintln!("{}", massive_core::format::wrap(text, massive_core::format::WIDTH, 2));
}

/// Print query results; a table gets its final line break.
pub(crate) fn print_rows(
    batches: &[massive_core::datafusion::arrow::array::RecordBatch],
    format: massive_core::format::TextFormat,
) -> anyhow::Result<()> {
    let text = massive_core::format::render(batches, format)?;
    print!("{text}");
    if !text.is_empty() && !text.ends_with('\n') {
        println!();
    }
    Ok(())
}

/// 151620269974 -> 151.6 B
pub(crate) fn short_count(n: u64) -> String {
    match n {
        0..=999_999 => thousands(n),
        1_000_000..=999_949_999 => format!("{:.1} M", n as f64 / 1e6),
        _ => format!("{:.1} B", n as f64 / 1e9),
    }
}

/// 1234567 -> 1,234,567
pub(crate) fn thousands(n: u64) -> String {
    let s = n.to_string();
    let mut out = String::new();
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (s.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

pub(crate) fn human_bytes(b: u64) -> String {
    const U: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = b as f64;
    let mut i = 0;
    while v >= 1024.0 && i < U.len() - 1 {
        v /= 1024.0;
        i += 1;
    }
    format!("{v:.1} {}", U[i])
}

#[cfg(test)]
mod tests {
    #[test]
    fn thousands_are_grouped() {
        for (n, s) in [(0, "0"), (999, "999"), (1000, "1,000"), (1234567, "1,234,567")] {
            assert_eq!(super::thousands(n), s);
        }
        assert_eq!(super::short_count(465889), "465,889");
        assert_eq!(super::short_count(151620269974), "151.6 B");
        assert_eq!(super::short_count(999_950_000), "1.0 B");
    }
}
