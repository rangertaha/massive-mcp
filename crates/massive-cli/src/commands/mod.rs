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
pub mod prune;
pub mod query;
pub mod storage;
pub mod sync;
pub mod verify;

use chrono::NaiveDate;

pub(crate) fn parse_date(s: &str) -> Result<NaiveDate, String> {
    NaiveDate::parse_from_str(s, "%Y-%m-%d").map_err(|_| format!("expected YYYY-MM-DD, got `{s}`"))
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
