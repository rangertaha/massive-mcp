//! Which datasets and date ranges the configured Massive plan can read.
//!
//! Massive plans differ by asset class and history depth, and answer HTTP 403
//! outside them. [`probe`] finds, per dataset prefix, whether the newest file
//! is readable and where readable history starts — using 1-byte ranged GETs
//! and binary search (about 15 requests per dataset). The result is cached in
//! `state/access.json`; history windows are rolling, so the cached start date
//! moves forward with the days elapsed since the probe.

use std::path::PathBuf;

use anyhow::Result;
use chrono::{DateTime, Datelike, NaiveDate, Utc};
use futures::{stream, StreamExt};
use serde::{Deserialize, Serialize};

use crate::flatfiles::{FlatFiles, RemoteFile};
use crate::lake::Lake;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum Access {
    /// Every file is readable.
    Full,
    /// Files from `first_readable` on are readable (a rolling history window).
    /// `last_denied` is the newest unreadable file before it; the window's true
    /// start lies in between (non-trading days hide it).
    Window {
        first_readable: NaiveDate,
        #[serde(default)]
        last_denied: Option<NaiveDate>,
    },
    /// Nothing is readable (dataset not in the plan).
    None,
    /// The probe failed (network, ...).
    Unknown { error: String },
    /// The dataset has no files.
    Empty,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DatasetAccess {
    pub prefix: String,
    pub first_file: Option<NaiveDate>,
    pub last_file: Option<NaiveDate>,
    pub access: Access,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccessReport {
    pub checked_at: DateTime<Utc>,
    pub datasets: Vec<DatasetAccess>,
}

impl AccessReport {
    pub fn get(&self, prefix: &str) -> Option<&DatasetAccess> {
        self.datasets.iter().find(|d| d.prefix == prefix)
    }

    /// First date worth fetching for `prefix` as of `today`: windows roll
    /// forward by the days since the probe. Errs on the side of fetching: the
    /// start is the day after the last denied file (rolled forward), so a
    /// readable day at the edge is never skipped. `None` = no restriction known.
    pub fn first_readable(&self, prefix: &str, today: NaiveDate) -> Option<FirstReadable> {
        let d = self.get(prefix)?;
        match &d.access {
            Access::None => Some(FirstReadable::Never),
            Access::Window { first_readable, last_denied } => {
                let elapsed = (today - self.checked_at.date_naive()).num_days().max(0) as u64;
                let start = match last_denied {
                    Some(d) => (*d + chrono::Days::new(1)).min(*first_readable),
                    None => *first_readable,
                };
                Some(FirstReadable::From(start + chrono::Days::new(elapsed)))
            }
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FirstReadable {
    Never,
    From(NaiveDate),
}

fn path(lake: &Lake) -> PathBuf {
    lake.root().join("state").join("access.json")
}

/// Cached report, if any.
pub fn load(lake: &Lake) -> Option<AccessReport> {
    let s = std::fs::read_to_string(path(lake)).ok()?;
    serde_json::from_str(&s).ok()
}

pub fn save(lake: &Lake, r: &AccessReport) -> Result<()> {
    crate::lake::write_atomic(&path(lake), &serde_json::to_vec_pretty(r)?)
}

/// First index in `files` that is readable, assuming readability is
/// monotonic (unreadable ... readable). The last file must be readable.
async fn first_readable_index(ff: &FlatFiles, files: &[RemoteFile]) -> Result<usize> {
    let (mut lo, mut hi) = (0usize, files.len() - 1);
    while lo < hi {
        let mid = (lo + hi) / 2;
        if ff.can_read(&files[mid].key).await? {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    Ok(lo)
}

async fn probe_one(ff: &FlatFiles, prefix: &str) -> Result<DatasetAccess> {
    let years = ff.years(prefix).await?;
    let mut out = DatasetAccess {
        prefix: prefix.into(),
        first_file: None,
        last_file: None,
        access: Access::Empty,
    };
    let (Some(&first_year), Some(&last_year)) = (years.first(), years.last()) else {
        return Ok(out);
    };
    let last_files = ff.files_in_year(prefix, last_year).await?;
    let first_files = if first_year == last_year {
        last_files.clone()
    } else {
        ff.files_in_year(prefix, first_year).await?
    };
    let (Some(newest), Some(oldest)) = (last_files.last(), first_files.first()) else {
        return Ok(out);
    };
    out.first_file = Some(oldest.date);
    out.last_file = Some(newest.date);
    if !ff.can_read(&newest.key).await? {
        out.access = Access::None;
        return Ok(out);
    }
    if ff.can_read(&oldest.key).await? {
        out.access = Access::Full;
        return Ok(out);
    }
    // Binary search the first year whose first file is readable, then the
    // first readable file within the year before it.
    let mut firsts: Vec<RemoteFile> = vec![];
    for y in &years {
        let files = if *y == last_year {
            last_files.clone()
        } else if *y == first_year {
            first_files.clone()
        } else {
            ff.files_in_year(prefix, *y).await?
        };
        if let Some(f) = files.first() {
            firsts.push(f.clone());
        }
    }
    firsts.push(newest.clone()); // readable sentinel
    let yi = first_readable_index(ff, &firsts).await?;
    if yi == 0 {
        // the oldest file was denied a moment ago and readable now: flaky,
        // report it rather than guess
        out.access = Access::Unknown { error: "inconsistent answers; probe again".into() };
        return Ok(out);
    }
    let boundary_year = firsts[yi - 1].date.year();
    let mut files = ff.files_in_year(prefix, boundary_year).await?;
    files.push(firsts[yi].clone());
    let fi = first_readable_index(ff, &files).await?;
    let last_denied = Some(if fi > 0 { files[fi - 1].date } else { firsts[yi - 1].date });
    out.access = Access::Window { first_readable: files[fi].date, last_denied };
    Ok(out)
}

/// Probe every prefix (concurrently) and return the report.
pub async fn probe(ff: &FlatFiles, prefixes: &[String], concurrency: usize) -> AccessReport {
    let datasets = stream::iter(prefixes.iter().cloned())
        .map(|p| async move {
            match probe_one(ff, &p).await {
                Ok(d) => d,
                Err(e) => DatasetAccess {
                    prefix: p,
                    first_file: None,
                    last_file: None,
                    access: Access::Unknown { error: crate::sync::summarize_error(&e) },
                },
            }
        })
        .buffered(concurrency.max(1))
        .collect()
        .await;
    AccessReport { checked_at: Utc::now(), datasets }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn windows_roll_forward() {
        let checked = NaiveDate::from_ymd_opt(2026, 11, 20).unwrap();
        let r = AccessReport {
            checked_at: checked.and_hms_opt(12, 0, 0).unwrap().and_utc(),
            datasets: vec![
                DatasetAccess {
                    prefix: "a".into(),
                    first_file: None,
                    last_file: None,
                    access: Access::Window {
                        first_readable: NaiveDate::from_ymd_opt(2021, 11, 22).unwrap(),
                        // Fri; the weekend hides where the window starts
                        last_denied: Some(NaiveDate::from_ymd_opt(2021, 11, 19).unwrap()),
                    },
                },
                DatasetAccess {
                    prefix: "b".into(),
                    first_file: None,
                    last_file: None,
                    access: Access::None,
                },
                DatasetAccess {
                    prefix: "c".into(),
                    first_file: None,
                    last_file: None,
                    access: Access::Full,
                },
            ],
        };
        let today = checked + chrono::Days::new(5);
        assert_eq!(
            r.first_readable("a", today),
            Some(FirstReadable::From(NaiveDate::from_ymd_opt(2021, 11, 25).unwrap()))
        );
        assert_eq!(r.first_readable("b", today), Some(FirstReadable::Never));
        assert_eq!(r.first_readable("c", today), None);
        assert_eq!(r.first_readable("zzz", today), None);
    }
}
