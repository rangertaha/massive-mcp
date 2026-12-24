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
    assert!(String::from_utf8_lossy(&limited.stderr).contains("for more use --limit"));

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

#[test]
#[ignore = "end-to-end: real Massive data; run with --ignored"]
fn market_screen_and_analyze_on_real_data() {
    let env = Env::new();
    env.sync("stocks_day", WEEK[0], WEEK[4]);

    let m = env.ok(&["market", "--date", WEEK[4], "-n", "3", "-f", "csv"]);
    for title in ["Top gainers", "Top losers", "Most active", "Unusual volume"] {
        assert!(m.contains(title), "{m}");
    }
    assert!(m.matches("ticker,close,change_pct").count() >= 3, "{m}");

    // screen matches the same condition written in SQL
    let out = env.ok(&[
        "screen",
        "close > open",
        "volume > 1000000",
        "--date",
        WEEK[4],
        "-n",
        "10000",
        "-f",
        "csv",
    ]);
    let want = env.int(&format!(
        "SELECT count(*) FROM stocks_day WHERE date = DATE '{}' AND close > open
           AND volume > 1000000 AND close >= 1",
        WEEK[4]
    ));
    assert_eq!(out.lines().skip(1).count() as i64, want);
    // with an indicator, sorted by it
    let out = env.ok(&[
        "screen",
        "rsi(close,3) > 0",
        "--date",
        WEEK[4],
        "--sort",
        "rsi(close,3)",
        "--desc",
        "-n",
        "5",
        "-f",
        "csv",
    ]);
    let rsi: Vec<f64> =
        out.lines().skip(1).map(|l| l.rsplit(',').next().unwrap().parse().unwrap()).collect();
    assert_eq!(rsi.len(), 5);
    assert!(rsi.windows(2).all(|w| w[0] >= w[1]), "{rsi:?}");
    let err = env.fails(&["screen", "close > 1; DROP TABLE stocks_day"]);
    assert!(err.contains("unexpected"), "{err}");
    let err = env.fails(&["screen", "rsx(close) < 3"]);
    assert!(err.contains("did you mean"), "{err}");

    // analyze: total return equals last/first close
    let closes: Vec<f64> = env
        .rows("SELECT close FROM stocks_day WHERE ticker = 'AAPL' ORDER BY window_start")
        .into_iter()
        .map(|r| r[0].parse().unwrap())
        .collect();
    let json: serde_json::Value =
        serde_json::from_str(&env.ok(&["analyze", "AAPL", "MSFT", "--json"])).unwrap();
    let aapl = &json["stats"][0];
    assert_eq!(aapl["bars"], 5);
    let want = closes[4] / closes[0] - 1.0;
    assert!((aapl["total_return"].as_f64().unwrap() - want).abs() < 1e-12, "{aapl}");
    assert!(aapl["beta"].is_number(), "SPY is in stocks_day: {aapl}");
    assert_eq!(json["tickers"], serde_json::json!(["AAPL", "MSFT"]));
    let table = env.ok(&["analyze", "AAPL", "MSFT"]);
    assert!(table.contains("correlation of daily returns"), "{table}");
    assert!(table.lines().all(|l| l.chars().count() <= 80), "80 columns:\n{table}");
}

#[test]
#[ignore = "end-to-end: real Massive data; run with --ignored"]
fn verify_finds_and_repairs_damage() {
    let env = Env::new();
    env.sync("stocks_day", WEEK[0], WEEK[2]);
    let rows = env.int("SELECT count(*) FROM stocks_day");
    assert!(env.ok(&["verify", "--deep"]).contains("no problems found"));

    // remove one day's files, corrupt another's
    let gone = env.partition("stocks_day", WEEK[0]);
    std::fs::remove_dir_all(&gone).unwrap();
    let bad = env.partition("stocks_day", WEEK[1]);
    for f in std::fs::read_dir(&bad).unwrap().flatten() {
        std::fs::write(f.path(), b"garbage").unwrap();
    }
    let out = env.run(&["verify", "--deep"]);
    assert_eq!(out.status.code(), Some(1));
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("missing") && text.contains(WEEK[0]), "{text}");
    assert!(text.contains("unreadable") && text.contains(WEEK[1]), "{text}");

    let fixed = env.ok(&["verify", "--repair", "-y"]);
    assert!(fixed.contains("repaired"), "{fixed}");
    assert_eq!(env.int("SELECT count(*) FROM stocks_day"), rows);
    assert!(env.ok(&["verify", "--deep"]).contains("no problems found"));
}

#[test]
#[ignore = "end-to-end: real Massive data; run with --ignored"]
fn doctor_and_plan_aware_sync() {
    let env = Env::new();
    let out = env.ok(&["doctor"]);
    assert!(out.contains("[ ok ] flat files connection"), "{out}");
    assert!(out.contains("plan access"), "{out}");

    let json: serde_json::Value =
        serde_json::from_str(&env.ok(&["doctor", "--access", "--json"])).unwrap();
    assert_eq!(json["access_probed"], true);
    assert!(env.data.join("state/access.json").exists(), "probe is cached");
    let datasets = json["access"]["datasets"].as_array().unwrap();
    assert!(datasets.len() > 10, "{datasets:?}");
    let stocks =
        datasets.iter().find(|d| d["prefix"] == "us_stocks_sip/day_aggs_v1").expect("stocks day");
    // the latest stock days are readable on every plan that has stocks
    assert!(["full", "window"].contains(&stocks["access"]["kind"].as_str().unwrap()), "{stocks}");

    // If history is limited, a sync before it skips those days with a note
    // instead of failing on HTTP 403.
    if let Some(first) = stocks["access"]["first_readable"].as_str() {
        let first = ymd(first);
        let (from, to) = (first - chrono::Days::new(20), first - chrono::Days::new(10));
        let out = env.run(&[
            "sync",
            "stocks_day",
            "--from",
            &from.to_string(),
            "--to",
            &to.to_string(),
            "--dry-run",
        ]);
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{err}");
        assert!(err.contains("0 to fetch") && err.contains("skipped"), "{err}");
    }
}

#[test]
#[ignore = "end-to-end: real Massive data; run with --ignored"]
fn prune_retention_and_drop() {
    let env = Env::new();
    env.sync("stocks_day", WEEK[0], WEEK[4]);
    env.sync("indices_day", WEEK[3], WEEK[4]);
    std::fs::create_dir_all(env.data.join("exports")).unwrap();
    let export = env.data.join("exports/aapl.csv");
    env.ok(&[
        "query",
        "-o",
        export.to_str().unwrap(),
        "SELECT * FROM stocks_day WHERE ticker = 'AAPL'",
    ]);
    assert!(export.exists());

    // dry run deletes nothing
    let out = env.ok(&["prune", "--before", WEEK[2], "--dry-run"]);
    assert!(out.contains("days") && out.contains("total"), "{out}");
    assert_eq!(env.int("SELECT count(DISTINCT date) FROM stocks_day"), 5);

    // retention on one table only
    let out = env.ok(&["prune", "--before", WEEK[2], "-t", "stocks_day", "-y"]);
    assert!(out.contains("freed"), "{out}");
    assert_eq!(env.scalar("SELECT min(date) FROM stocks_day"), WEEK[2]);
    assert_eq!(env.int("SELECT count(DISTINCT date) FROM stocks_day"), 3);
    assert!(!env.partition("stocks_day", WEEK[0]).exists());
    assert!(env.ok(&["verify", "--deep"]).contains("no problems found"));
    // backfill doesn't re-download what was pruned
    let plan = env.run(&["backfill", "--to", WEEK[4], "--dry-run"]);
    let text =
        String::from_utf8_lossy(&plan.stdout).to_string() + &String::from_utf8_lossy(&plan.stderr);
    assert!(!text.contains(WEEK[0]), "{text}");

    // drop a table and the exports
    env.ok(&["prune", "--drop", "indices_day", "--exports", "-y"]);
    assert!(!env.data.join("lake/indices_day").exists());
    assert!(!env.data.join("exports/aapl.csv").exists());
    assert!(!env.ok(&["datasets"]).contains("indices_day"));
    assert!(env.ok(&["prune"]).contains("nothing to prune"));
    env.fails(&["prune", "--drop", "nope"]);
}

#[test]
#[ignore = "end-to-end: needs Massive credentials"]
fn tickers_snapshot_joins_to_prices() {
    let env = Env::new();
    env.sync("stocks_day", WEEK[0], WEEK[0]);
    env.ok(&["sync", "tickers"]); // no --from: there is no history
    assert_eq!(env.scalar("SELECT name FROM tickers WHERE ticker = 'AAPL'"), "Apple Inc.");
    assert_eq!(env.int("SELECT count(*) - count(DISTINCT ticker) FROM tickers"), 0);
    assert_eq!(env.int("SELECT count(DISTINCT market) FROM tickers"), 4);
    assert!(env.int("SELECT count(*) FROM tickers WHERE NOT active") > 0);
    // nearly every traded stock has a name
    let named = env.int(
        "SELECT 100 * count(t.name) / count(*) FROM stocks_day s \
         LEFT JOIN tickers t ON s.ticker = t.ticker",
    );
    assert!(named >= 98, "only {named}% of stocks_day tickers are in `tickers`");
    // search by symbol and by name
    for q in ["aapl", "apple inc"] {
        let out = env.ok(&["tickers", q, "--market", "stocks", "-f", "csv"]);
        assert!(out.lines().nth(1).unwrap().starts_with("AAPL,Apple Inc."), "{out}");
    }
    assert!(env.ok(&["tickers", "bitcoin", "-m", "crypto"]).contains("X:BTC-USD"));

    // copy the lake to a "drive", switch to it, and work there
    let drive = env.root.join("drive");
    std::fs::create_dir(&drive).unwrap();
    let conf = env.root.join("config.toml");
    let on = |lake: Option<&std::path::Path>, args: &[&str]| {
        let mut c = env.cmd();
        c.env("MASSIVE_CONFIG", &conf).env_remove("MASSIVE_DATA_DIR");
        if let Some(l) = lake {
            c.arg("--data-dir").arg(l);
        }
        let o = c.args(args).output().unwrap();
        let err = String::from_utf8_lossy(&o.stderr).into_owned();
        assert!(o.status.success(), "{args:?}: {err}");
        String::from_utf8(o.stdout).unwrap() + &err
    };
    let dir = drive.to_str().unwrap();
    let out = on(Some(&env.data), &["export", dir, "--use"]);
    assert!(out.contains("now using") && out.contains(dir), "{out}");
    let count = "SELECT count(*) AS n FROM tickers";
    let n = env.int(count).to_string();
    let out = on(None, &["query", count, "-f", "csv"]);
    assert_eq!(out.lines().nth(1), Some(n.as_str()), "{out}");
    assert!(on(None, &["verify", "--deep"]).contains("no problems found"));
    assert!(on(Some(&env.data), &["export", dir]).contains("0 day(s)"));

    // a second backfill on the same day has nothing to do
    let out = env.ok(&["backfill", "tickers", "--dry-run"]);
    assert!(out.contains("0 file(s) missing"), "{out}");
    assert!(env.fails(&["sync", "stocks_day"]).contains("massive sync stocks_day --from"));
}

#[test]
#[ignore = "end-to-end: needs Massive credentials"]
fn splits_and_dividends_adjust_prices() {
    let env = Env::new();
    // NVDA split 10:1 on 2024-06-10
    env.sync("stocks_day", "2024-06-06", "2024-06-11");
    env.ok(&["sync", "splits"]);
    env.ok(&["sync", "dividends"]);
    assert!(env.int("SELECT count(*) FROM splits") > 28_000);
    assert!(env.int("SELECT count(*) FROM dividends") > 400_000);
    for t in ["splits", "dividends"] {
        assert_eq!(env.int(&format!("SELECT count(*) - count(DISTINCT id) FROM {t}")), 0);
    }
    let nvda = "ticker = 'NVDA' AND execution_date = DATE '2024-06-10'";
    assert_eq!(env.int(&format!("SELECT CAST(split_to AS INT) FROM splits WHERE {nvda}")), 10);
    // our factor is the publisher's, for every split of a few companies
    let off = "SELECT count(*) FROM (SELECT a.historical_adjustment_factor AS f, \
         exp(sum(ln(b.split_from / b.split_to))) AS g FROM splits a JOIN splits b \
         ON a.ticker = b.ticker AND b.execution_date >= a.execution_date \
         WHERE a.ticker IN ('NVDA', 'AAPL', 'TSLA', 'AMZN', 'GOOGL') \
         AND b.execution_date <= current_date() GROUP BY a.id, a.historical_adjustment_factor) \
         WHERE abs(f - g) > 0.00001";
    assert_eq!(env.int(off), 0);
    // the adjusted price doesn't jump
    let jump = "SELECT CAST(100 * max(abs(r)) AS BIGINT) FROM (SELECT p.close \
         * CASE WHEN p.date < s.execution_date THEN s.split_from / s.split_to ELSE 1 END \
         / lag(p.close * CASE WHEN p.date < s.execution_date THEN s.split_from / s.split_to ELSE 1 END) \
         OVER (ORDER BY p.date) - 1 AS r FROM stocks_day p JOIN splits s ON s.ticker = p.ticker \
         WHERE s.execution_date = DATE '2024-06-10' AND p.ticker = 'NVDA')";
    assert!(env.int(jump) < 10);
    assert!(env
        .ok(&["backfill", "splits", "dividends", "--dry-run"])
        .contains("0 file(s) missing"));
    // a table by day needs a start
    assert!(env.fails(&["sync", "etf_constituents"]).contains("--from"));
}
