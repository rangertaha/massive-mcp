//! End-to-end tests of the `massive` binary on **real Massive data**, using
//! your credentials and a temporary lake per test.
//!
//! Skipped by `cargo test` / CI. Run locally after cloning:
//!   cargo test -p massive-cli -- --ignored        (or scripts/e2e.sh)

mod common;

use common::*;

#[test]
#[ignore = "end-to-end: real Massive data; run with --ignored"]
fn sync_real_week_then_resync_is_a_noop() {
    let env = Env::new();
    let plan = env.run(&["sync", "stocks_day", "--from", WEEK[0], "--to", WEEK[4], "--dry-run"]);
    assert!(String::from_utf8_lossy(&plan.stderr).contains("5 to fetch"));
    assert!(!env.data.join("lake").exists(), "dry run must not write");

    env.sync("stocks_day", WEEK[0], WEEK[4]);
    assert!(env.tmp_leftovers().is_empty(), "tmp leftovers: {:?}", env.tmp_leftovers());
    assert_eq!(env.int("SELECT count(DISTINCT date) FROM stocks_day"), 5);
    let rows = env.int("SELECT count(*) FROM stocks_day");
    assert!(rows > 5 * 8_000, "a US stock day has >8k tickers; got {rows} rows");
    assert_eq!(env.int("SELECT count(DISTINCT date) FROM stocks_day WHERE ticker = 'AAPL'"), 5);

    // sanity of the real values and of the conversion
    assert_eq!(env.int("SELECT count(*) FROM stocks_day WHERE high < low"), 0);
    assert_eq!(
        env.int("SELECT count(*) FROM stocks_day WHERE CAST(window_start AS DATE) <> date"),
        0
    );
    assert_eq!(env.int("SELECT count(*) FROM stocks_day WHERE close IS NULL OR ticker IS NULL"), 0);
    let meta = std::fs::read_to_string(env.data.join("lake/stocks_day/_table.json")).unwrap();
    assert!(meta.contains("window_start"), "aggregates declare (ticker, ts) order: {meta}");

    let ds = env.ok(&["datasets"]);
    assert!(ds.contains("stocks_day") && ds.contains(WEEK[0]) && ds.contains(WEEK[4]), "{ds}");

    let again = env.sync("stocks_day", WEEK[0], WEEK[4]);
    assert!(again.contains("0 to fetch"), "{again}");
}

#[test]
#[ignore = "end-to-end: real Massive data; run with --ignored"]
fn indicators_match_recomputation_from_real_closes() {
    let env = Env::new();
    env.sync("stocks_day", WEEK[0], WEEK[4]);

    let closes: Vec<f64> = env
        .rows("SELECT close FROM stocks_day WHERE ticker = 'AAPL' ORDER BY window_start")
        .into_iter()
        .map(|r| r[0].parse().unwrap())
        .collect();
    assert_eq!(closes.len(), 5);

    // SQL SMA(3) per ticker == SMA recomputed here from the same real closes
    let sma: Vec<String> = env
        .rows(
            "SELECT s FROM (SELECT ticker, window_start,
                 sma(close, 3) OVER (PARTITION BY ticker ORDER BY window_start) AS s
               FROM stocks_day) WHERE ticker = 'AAPL' ORDER BY window_start",
        )
        .into_iter()
        .map(|mut r| r.remove(0))
        .collect();
    assert!(sma[0].is_empty() && sma[1].is_empty(), "warm-up is NULL: {sma:?}");
    for i in 2..5 {
        let want = (closes[i - 2] + closes[i - 1] + closes[i]) / 3.0;
        let got: f64 = sma[i].parse().unwrap();
        assert!((got - want).abs() < 1e-9, "day {i}: {got} vs {want}");
    }

    // bars: --from trims rows but indicators warm up on earlier days
    let out = env.ok(&[
        "bars",
        "AAPL",
        "MSFT",
        "--from",
        WEEK[2],
        "-i",
        "sma(close,3)",
        "-i",
        "bbands(close,3)",
        "-f",
        "csv",
    ]);
    let mut lines = out.lines();
    let header: Vec<&str> = lines.next().unwrap().split(',').collect();
    let rows: Vec<Vec<&str>> = lines.map(|l| l.split(',').collect()).collect();
    assert_eq!(rows.len(), 2 * 3, "2 tickers x 3 days");
    let col = header.iter().position(|h| *h == "sma_3").unwrap();
    let first_aapl: f64 = rows[0][col].parse().unwrap();
    assert!((first_aapl - (closes[0] + closes[1] + closes[2]) / 3.0).abs() < 1e-9);
    assert!(header.contains(&"bbands_upper_3") && header.contains(&"bbands_lower_3"));

    // a whole-market indicator screen runs and returns sane values
    let n = env.int(
        "SELECT count(*) FROM (SELECT rsi(close, 3) OVER (PARTITION BY ticker ORDER BY window_start) AS r
         FROM stocks_day) WHERE r < 0 OR r > 100",
    );
    assert_eq!(n, 0, "RSI must stay within 0..100");

    let err = env.fails(&["bars", "AAPL", "-i", "rsx(close)"]);
    assert!(err.contains("did you mean") && err.contains("rsi"), "{err}");
    let err = env.fails(&["query", "DROP TABLE stocks_day"]);
    assert!(err.to_lowercase().contains("not supported"), "{err}");
}

#[test]
#[ignore = "end-to-end: real Massive data; run with --ignored"]
fn backfill_fills_a_hole_and_catches_up() {
    let env = Env::new();
    env.sync("stocks_day", WEEK[0], WEEK[2]);
    let day1 = format!("SELECT count(*) FROM stocks_day WHERE date = DATE '{}'", WEEK[1]);
    let before = env.int(&day1);
    std::fs::remove_dir_all(env.partition("stocks_day", WEEK[1])).unwrap();

    let plan = env.ok(&["backfill", "--to", WEEK[4], "--dry-run"]);
    assert!(plan.contains("3 file(s) missing"), "{plan}"); // the hole + 2 newer days
    assert!(plan.contains(WEEK[1]), "{plan}");

    env.ok(&["backfill", "--to", WEEK[4], "-y"]);
    assert_eq!(env.int("SELECT count(DISTINCT date) FROM stocks_day"), 5);
    assert_eq!(env.int(&day1), before, "re-downloaded day is identical");
    assert!(env.ok(&["backfill", "--to", WEEK[4], "--dry-run"]).contains("0 file(s) missing"));
    assert!(env.tmp_leftovers().is_empty());
}

#[test]
#[ignore = "end-to-end: real Massive data; run with --ignored"]
fn minute_bars_day() {
    let env = Env::new();
    env.sync("stocks_minute", WEEK[4], WEEK[4]);
    let rows = env.int("SELECT count(*) FROM stocks_minute");
    assert!(rows > 500_000, "a US minute-bar day has >500k bars; got {rows}");
    // every bar starts within the trading day's UTC window (pre- to after-hours)
    let outside = env.int(&format!(
        "SELECT count(*) FROM stocks_minute
         WHERE window_start < TIMESTAMP '{d}T00:00:00Z'
            OR window_start >= TIMESTAMP '{d}T00:00:00Z' + INTERVAL '2 days'",
        d = WEEK[4]
    ));
    assert_eq!(outside, 0);
    let out = env.ok(&[
        "bars",
        "AAPL",
        "-t",
        "stocks_minute",
        "-i",
        "vwap(high,low,close,volume)",
        "-f",
        "csv",
        "-l",
        "5",
    ]);
    assert!(out.lines().next().unwrap().ends_with(",vwap"), "{out}");
}

#[test]
#[ignore = "end-to-end: real Massive data; run with --ignored"]
fn tick_data_crypto_trades_day() {
    let env = Env::new();
    // ~50 MB gzip, ~4M trades: streamed and parsed in chunks on several threads
    env.sync("crypto_trades", WEEK[2], WEEK[2]);
    let rows = env.int("SELECT count(*) FROM crypto_trades");
    assert!(rows > 1_000_000, "{rows} trades");
    assert!(env.int("SELECT count(DISTINCT ticker) FROM crypto_trades") > 50);
    assert_eq!(env.int("SELECT count(*) FROM crypto_trades WHERE price <= 0 OR size <= 0"), 0);
    let off_day = env.int(&format!(
        "SELECT count(*) FROM crypto_trades WHERE CAST(participant_timestamp AS DATE) <> DATE '{}'",
        WEEK[2]
    ));
    assert_eq!(off_day, 0, "timestamps decoded in the right unit");
    // Massive's crypto trades are ordered by (ticker, time): detected and declared
    let meta = std::fs::read_to_string(env.data.join("lake/crypto_trades/_table.json")).unwrap();
    assert!(meta.contains("participant_timestamp"), "sortedness detected: {meta}");
    assert!(env.tmp_leftovers().is_empty());
}

#[test]
#[ignore = "end-to-end: real Massive data; run with --ignored"]
fn backup_restore_and_drive_guards() {
    let env = Env::new();
    env.sync("stocks_day", WEEK[0], WEEK[2]);
    let total = env.int("SELECT count(*) FROM stocks_day");
    let bk = env.root.join("backup");
    env.ok(&["backup", bk.to_str().unwrap()]);
    assert!(bk.join("massive-backup.json").exists());

    std::fs::remove_dir_all(env.partition("stocks_day", WEEK[1])).unwrap();
    assert!(env.int("SELECT count(*) FROM stocks_day") < total);
    // restoring over a lake that has data needs --force (it replaces the manifest)
    let err = env.fails(&["restore", bk.to_str().unwrap()]);
    assert!(err.contains("--force"), "{err}");
    env.ok(&["restore", "--force", bk.to_str().unwrap()]);
    assert_eq!(env.int("SELECT count(*) FROM stocks_day"), total);

    // storage move can't take effect while MASSIVE_DATA_DIR overrides the config
    let err = env.fails(&["storage", "move", env.root.join("elsewhere").to_str().unwrap()]);
    assert!(err.contains("MASSIVE_DATA_DIR"), "{err}");

    // an empty "data dir" (unmounted drive) can never wipe the backup
    let empty = env.root.join("empty");
    std::fs::create_dir_all(&empty).unwrap();
    let out = env
        .cmd()
        .env("MASSIVE_DATA_DIR", &empty)
        .args(["backup", "--delete", bk.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(bk.join("lake/stocks_day").exists());

    // an explicit data dir that doesn't exist is refused, not created
    let missing = env.root.join("unmounted").join("massive");
    let out = env.cmd().env("MASSIVE_DATA_DIR", &missing).arg("datasets").output().unwrap();
    assert!(!out.status.success() && !missing.exists());
}

#[test]
#[ignore = "end-to-end: real Massive data; run with --ignored"]
fn query_formats_and_exports() {
    let env = Env::new();
    env.sync("stocks_day", WEEK[0], WEEK[0]);

    let json = env.ok(&[
        "query",
        "-f",
        "json",
        "SELECT ticker, close FROM stocks_day WHERE ticker = 'AAPL'",
    ]);
    let row: serde_json::Value = serde_json::from_str(json.lines().next().unwrap()).unwrap();
    assert_eq!(row["ticker"], "AAPL");
    assert!(row["close"].as_f64().unwrap() > 0.0);

    let limited = env.run(&["query", "-f", "csv", "-l", "2", "SELECT ticker FROM stocks_day"]);
    assert_eq!(String::from_utf8_lossy(&limited.stdout).lines().count(), 3);
    assert!(String::from_utf8_lossy(&limited.stderr).contains("more available"));

    let out = env.root.join("out.parquet");
    env.ok(&["query", "-o", out.to_str().unwrap(), "SELECT * FROM stocks_day"]);
    assert!(std::fs::metadata(&out).unwrap().len() > 100_000);
}

/// Backfill with an empty lake is an error, not a silent success. No data needed.
#[test]
fn backfill_without_local_data_fails() {
    let dir = tempfile::tempdir().unwrap();
    let out = std::process::Command::new(BIN)
        .args(["backfill", "stocks_day", "--dry-run"])
        .env("MASSIVE_CONFIG", dir.path().join("c.toml"))
        .env("MASSIVE_DATA_DIR", dir.path())
        .env("MASSIVE_S3_ACCESS_KEY", "unused")
        .env("MASSIVE_S3_SECRET_KEY", "unused")
        .current_dir(dir.path())
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("pass --from"));
}

/// Config commands need no market data and no credentials: runs in CI too.
#[test]
fn config_commands() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("config.toml");
    let run = |args: &[&str]| {
        std::process::Command::new(BIN)
            .args(args)
            .env("MASSIVE_CONFIG", &cfg)
            .env("MASSIVE_DATA_DIR", dir.path())
            .env_remove("MASSIVE_API_KEY")
            .env_remove("MASSIVE_S3_ACCESS_KEY")
            .env_remove("MASSIVE_S3_SECRET_KEY")
            .current_dir(dir.path())
            .output()
            .unwrap()
    };
    let ok = |args: &[&str]| {
        let o = run(args);
        assert!(o.status.success(), "{args:?}: {}", String::from_utf8_lossy(&o.stderr));
        String::from_utf8(o.stdout).unwrap()
    };
    ok(&["config", "set", "api_key", "secret-value-1234"]);
    let show = ok(&["config", "show"]);
    assert!(show.contains("****1234") && !show.contains("secret-value"), "{show}");

    assert_eq!(run(&["config", "set", "download.retries", "5000000000"]).status.code(), Some(1));
    ok(&["config", "show"]); // still loads

    ok(&["config", "set", "query.max_rows", "50"]);
    assert!(ok(&["config", "show"]).contains("max_rows = 50"));
    ok(&["config", "set", "query.max_rows", ""]);
    assert!(ok(&["config", "show"]).contains("max_rows = 200"));
    assert_eq!(run(&["config", "set", "nope.key", "1"]).status.code(), Some(1));
}
