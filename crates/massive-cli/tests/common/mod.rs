//! Harness for end-to-end tests against **real Massive data**.
//!
//! - Credentials: your normal configuration (user config or `MASSIVE_*` env
//!   vars) — exactly what the CLI uses.
//! - Isolation: every test gets its own temporary lake (`MASSIVE_DATA_DIR`)
//!   and working directory, so your real lake and `./massive.toml` are never
//!   touched.
//! - These tests are `#[ignore]`d: `cargo test` (and CI) skip them. Run them
//!   locally with `cargo test -p massive-cli -- --ignored` or
//!   `scripts/e2e.sh`.

#![allow(dead_code)]

pub mod mcp;

use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::Once;

use chrono::{Datelike, NaiveDate};

pub const BIN: &str = env!("CARGO_BIN_EXE_massive");

/// A recent, fully published trading week (Mon..Fri) inside every plan's
/// history window.
pub const WEEK: [&str; 5] = ["2026-11-16", "2026-11-17", "2026-11-18", "2026-11-19", "2026-11-20"];

pub fn ymd(s: &str) -> NaiveDate {
    NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap()
}

/// Fail early, with instructions, when no Flat Files credentials are configured.
pub fn require_credentials() {
    static CHECK: Once = Once::new();
    CHECK.call_once(|| {
        let tmp = tempfile::tempdir().unwrap();
        let out = Command::new(BIN)
            .args(["config", "show"])
            .current_dir(tmp.path())
            .output()
            .expect("run massive");
        let text = String::from_utf8_lossy(&out.stdout);
        let has = |key: &str, env: &str| {
            text.lines().any(|l| l.starts_with(key)) || std::env::var_os(env).is_some()
        };
        assert!(
            has("s3_access_key", "MASSIVE_S3_ACCESS_KEY")
                && has("s3_secret_key", "MASSIVE_S3_SECRET_KEY"),
            "end-to-end tests need Massive Flat Files credentials:\n  \
             massive config set --user s3_access_key <ACCESS_KEY_ID>\n  \
             massive config set --user s3_secret_key <SECRET_ACCESS_KEY>\n\
             (or set MASSIVE_S3_ACCESS_KEY / MASSIVE_S3_SECRET_KEY)"
        );
        // MASSIVE_DATA_DIR overrides a storage.url in the config file, but
        // not one in the environment: the tests would write to that lake.
        assert!(
            std::env::var_os("MASSIVE_STORAGE_URL").is_none(),
            "end-to-end tests must not run against a cloud lake: unset MASSIVE_STORAGE_URL"
        );
    });
}

pub struct Env {
    _dir: tempfile::TempDir,
    pub root: PathBuf,
    pub data: PathBuf,
}

impl Env {
    /// Real credentials, temporary lake.
    pub fn new() -> Self {
        require_credentials();
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let data = root.join("data");
        std::fs::create_dir_all(&data).unwrap();
        Self { _dir: dir, root, data }
    }

    /// A `massive` command using your credentials and this test's lake.
    pub fn cmd(&self) -> Command {
        let mut c = Command::new(BIN);
        c.env("MASSIVE_DATA_DIR", &self.data).env_remove("RUST_LOG").current_dir(&self.root);
        c
    }

    pub fn run(&self, args: &[&str]) -> Output {
        self.cmd().args(args).output().expect("run massive")
    }

    /// Run, assert success, return stdout.
    pub fn ok(&self, args: &[&str]) -> String {
        let out = self.run(args);
        assert!(
            out.status.success(),
            "`massive {}` failed ({}):\nstdout: {}\nstderr: {}",
            args.join(" "),
            out.status,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    }

    /// Run, assert exit code 1, return stderr.
    pub fn fails(&self, args: &[&str]) -> String {
        let out = self.run(args);
        assert_eq!(out.status.code(), Some(1), "`massive {}` should fail", args.join(" "));
        String::from_utf8(out.stderr).unwrap()
    }

    /// Sync a dataset/date range (asserts success); returns stderr (the plan/report).
    pub fn sync(&self, dataset: &str, from: &str, to: &str) -> String {
        let out = self.run(&["sync", dataset, "--from", from, "--to", to, "-y"]);
        let stderr = String::from_utf8_lossy(&out.stderr).to_string();
        assert!(out.status.success(), "sync {dataset} {from}..{to} failed:\n{stderr}");
        stderr
    }

    /// CSV rows of a query (header removed). Use SQL whose values contain no commas.
    pub fn rows(&self, sql: &str) -> Vec<Vec<String>> {
        let out = self.ok(&["query", "-f", "csv", "-l", "0", sql]);
        // A NULL in a single-column CSV is written as `""` (so the line isn't blank).
        let cell = |c: &str| if c == "\"\"" { String::new() } else { c.to_string() };
        out.lines().skip(1).map(|l| l.split(',').map(cell).collect()).collect()
    }

    pub fn scalar(&self, sql: &str) -> String {
        self.rows(sql).remove(0).remove(0)
    }

    pub fn int(&self, sql: &str) -> i64 {
        self.scalar(sql).parse().unwrap()
    }

    pub fn partition(&self, table: &str, date: &str) -> PathBuf {
        let d = ymd(date);
        self.data
            .join("lake")
            .join(table)
            .join(format!("year={}", d.year()))
            .join(format!("month={:02}", d.month()))
            .join(format!("date={d}"))
    }

    /// Files left in the lake's tmp/ (should be none after a run).
    pub fn tmp_leftovers(&self) -> Vec<PathBuf> {
        let mut out = vec![];
        if let Ok(rd) = std::fs::read_dir(self.data.join("tmp")) {
            for table in rd.flatten() {
                if let Ok(rd) = std::fs::read_dir(table.path()) {
                    out.extend(rd.flatten().map(|e| e.path()));
                }
            }
        }
        out
    }
}
