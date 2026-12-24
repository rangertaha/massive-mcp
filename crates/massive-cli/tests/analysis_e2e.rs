//! What mathematicians, technical analysts and traders ask of market data,
//! run on **your configured lake** through the real MCP server and CLI.
//!
//! Read-only: nothing is downloaded, changed or deleted in the lake (one test
//! exports a day to a temporary folder). Expected values are recomputed here
//! from raw prices, or follow from an identity (put-call parity, triangular
//! exchange rates, minute bars adding up to the day bar, ...), so the tests
//! don't depend on hard-coded prices.
//!
//! Needs the days in [`FROM`]..=[`TO`]; a case whose table is missing is
//! skipped and listed. Run with:
//!   cargo test -p massive-cli --test analysis_e2e -- --ignored --nocapture
//! `MASSIVE_E2E_BIN` runs another binary, e.g. a release build.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::process::Command;
use std::time::{Duration, Instant};

use common::mcp::Mcp;
use serde_json::{json, Map, Value};

const FROM: &str = "2026-01-02";
const TO: &str = "2026-09-30";
/// `date` filter for the window above (about 187 trading days).
const W: &str = "date BETWEEN DATE '2026-01-02' AND DATE '2026-09-30'";
/// A regular trading day (Wednesday).
const DAY: &str = "2026-09-16";

type Row = Map<String, Value>;
type Check = Box<dyn Fn(&[Row]) -> Result<(), String>>;

fn bin() -> String {
    std::env::var("MASSIVE_E2E_BIN").unwrap_or_else(|_| common::BIN.to_string())
}

fn f(r: &Row, k: &str) -> f64 {
    r.get(k).and_then(Value::as_f64).unwrap_or(f64::NAN)
}

fn s<'a>(r: &'a Row, k: &str) -> &'a str {
    r.get(k).and_then(Value::as_str).unwrap_or("")
}

fn col(rows: &[Row], k: &str) -> Vec<f64> {
    rows.iter().map(|r| f(r, k)).collect()
}

fn near(a: f64, b: f64, tol: f64) -> bool {
    (a.is_nan() && b.is_nan()) || (a - b).abs() <= tol * a.abs().max(b.abs()).max(1.0)
}

/// One server on the configured lake.
struct Lake {
    mcp: Mcp,
    tables: BTreeSet<String>,
    slow: Vec<(f64, String)>,
    skipped: Vec<String>,
    failed: Vec<String>,
    passed: usize,
}

impl Lake {
    fn open() -> Self {
        let mut mcp = Mcp::start(Command::new(bin()));
        let (_, sc) = mcp.ok("list_datasets", json!({}));
        let names = sc["tables"].as_array().unwrap().iter();
        let tables: BTreeSet<String> =
            names.map(|t| t["name"].as_str().unwrap().to_string()).collect();
        assert!(!tables.is_empty(), "the configured lake is empty");
        Self { mcp, tables, slow: vec![], skipped: vec![], failed: vec![], passed: 0 }
    }

    fn call(&mut self, tool: &str, args: Value) -> Result<Value, String> {
        let t = Instant::now();
        let (err, text, sc) = self.mcp.call(tool, args.clone());
        let what = format!("{tool} {args}").chars().take(110).collect();
        self.slow.push((t.elapsed().as_secs_f64(), what));
        if err {
            Err(format!("{tool}: {text}"))
        } else {
            Ok(sc)
        }
    }

    fn sql(&mut self, sql: &str) -> Result<Vec<Row>, String> {
        let sc = self.call("query", json!({ "sql": sql }))?;
        if sc["result"]["truncated"] == true {
            return Err("result truncated: the test must fit the row cap".into());
        }
        Ok(rows(&sc))
    }

    /// Run one case; needs lists the tables it reads.
    fn case(
        &mut self,
        name: &str,
        needs: &[&str],
        body: impl FnOnce(&mut Self) -> Result<(), String>,
    ) {
        if let Some(t) = needs.iter().find(|t| !self.tables.contains(**t)) {
            self.skipped.push(format!("{name} (no table {t})"));
            return;
        }
        match body(self) {
            Ok(()) => self.passed += 1,
            Err(e) => self.failed.push(format!("{name}: {e}")),
        }
    }

    fn sql_cases(&mut self, needs: &[&str], cases: Vec<(&str, String, Check)>) {
        for (name, sql, check) in cases {
            self.case(name, needs, |l| {
                let r = l.sql(&sql).map_err(|e| format!("{e}\n    {sql}"))?;
                if r.is_empty() {
                    return Err(format!("no rows\n    {sql}"));
                }
                check(&r).map_err(|e| format!("{e}\n    {sql}"))
            });
        }
    }

    fn finish(mut self, group: &str) {
        self.slow.sort_by(|a, b| b.0.total_cmp(&a.0));
        eprintln!(
            "\n{group}: {} passed, {} failed, {} skipped",
            self.passed,
            self.failed.len(),
            self.skipped.len()
        );
        for x in &self.skipped {
            eprintln!("  skipped {x}");
        }
        for (t, x) in self.slow.iter().take(4) {
            eprintln!("  {t:5.1}s {x}");
        }
        assert!(self.failed.is_empty(), "{group}:\n  {}", self.failed.join("\n  "));
    }
}

fn rows(sc: &Value) -> Vec<Row> {
    let r = sc["result"]["rows"].as_array().cloned().unwrap_or_default();
    r.into_iter().map(|x| x.as_object().unwrap().clone()).collect()
}

/// Every row has `a` == `b` (relative tolerance).
fn same(tol: f64) -> Check {
    Box::new(move |rows| {
        for r in rows {
            if !near(f(r, "a"), f(r, "b"), tol) || f(r, "a").is_nan() {
                return Err(format!("a != b in {r:?}"));
            }
        }
        Ok(())
    })
}

/// Every value of `k` is within `lo..=hi`.
fn within(k: &'static str, lo: f64, hi: f64) -> Check {
    Box::new(move |rows| match rows.iter().find(|r| !(lo..=hi).contains(&f(r, k))) {
        Some(r) => Err(format!("{k} outside {lo}..{hi}: {r:?}")),
        None => Ok(()),
    })
}

fn check(ok: bool, why: impl Into<String>) -> Result<(), String> {
    if ok {
        Ok(())
    } else {
        Err(why.into())
    }
}

/// `WITH r AS (...)`: simple (r) and log (lr) daily returns.
fn returns(table: &str, tickers: &str) -> String {
    format!(
        "WITH r AS (SELECT ticker, date, close, \
           close / lag(close) OVER w - 1 AS r, ln(close / lag(close) OVER w) AS lr \
         FROM {table} WHERE ticker IN ({tickers}) AND {W} \
         WINDOW w AS (PARTITION BY ticker ORDER BY window_start)) "
    )
}

// ---- reference implementations, straight from the textbook ----

fn mean(x: &[f64]) -> f64 {
    x.iter().sum::<f64>() / x.len() as f64
}

fn var(x: &[f64]) -> f64 {
    let m = mean(x);
    x.iter().map(|v| (v - m).powi(2)).sum::<f64>() / (x.len() - 1) as f64
}

fn cov(x: &[f64], y: &[f64]) -> f64 {
    let (mx, my) = (mean(x), mean(y));
    x.iter().zip(y).map(|(a, b)| (a - mx) * (b - my)).sum::<f64>() / (x.len() - 1) as f64
}

fn rets(c: &[f64]) -> Vec<f64> {
    c.windows(2).map(|w| w[1] / w[0] - 1.0).collect()
}

fn sma(x: &[f64], n: usize) -> Vec<f64> {
    (0..x.len()).map(|i| if i + 1 < n { f64::NAN } else { mean(&x[i + 1 - n..=i]) }).collect()
}

/// Seeded with the SMA of the first `n` values.
fn ema(x: &[f64], n: usize) -> Vec<f64> {
    let k = 2.0 / (n as f64 + 1.0);
    let mut out = vec![f64::NAN; x.len()];
    out[n - 1] = mean(&x[..n]);
    for i in n..x.len() {
        out[i] = x[i] * k + out[i - 1] * (1.0 - k);
    }
    out
}

/// Wilder's smoothing.
fn wilder(x: &[f64], n: usize) -> Vec<f64> {
    let mut out = vec![mean(&x[..n])];
    for v in &x[n..] {
        out.push((out.last().unwrap() * (n - 1) as f64 + v) / n as f64);
    }
    out
}

fn last(x: &[f64]) -> f64 {
    *x.last().unwrap()
}

// ---- every function ----

/// All indicators: `build_indicator_sql` + `query` on the lake gives the same
/// series as `compute_indicator` on the raw bars.
#[test]
#[ignore = "end-to-end: reads your configured lake; run with --ignored"]
fn every_indicator_agrees_between_sql_and_arrays() {
    let mut l = Lake::open();
    let cat = l.call("list_indicators", json!({})).unwrap();
    let names: Vec<String> = cat["indicators"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["name"].as_str().unwrap().to_string())
        .collect();
    assert!(names.len() >= 300, "{} indicators", names.len());
    let raw = l
        .sql(&format!(
            "SELECT open, high, low, close, volume FROM stocks_day \
             WHERE ticker = 'AAPL' AND {W} ORDER BY window_start"
        ))
        .unwrap();
    assert!(raw.len() > 150, "{} bars", raw.len());
    let series: BTreeMap<&str, Vec<f64>> =
        ["open", "high", "low", "close", "volume"].map(|c| (c, col(&raw, c))).into();
    let mut empty = vec![];
    for chunk in names.chunks(16) {
        // inputs: the default column, or `open` for a second series
        let mut specs = vec![];
        let mut arrays = vec![];
        for (i, n) in chunk.iter().enumerate() {
            let d = l.call("describe_indicator", json!({ "name": n })).unwrap();
            let mut cols = Map::new();
            let mut data = Map::new();
            for x in d["inputs"].as_array().unwrap() {
                let name = x["name"].as_str().unwrap();
                let c = x["default_column"].as_str().unwrap_or("open");
                cols.insert(name.into(), json!(c));
                data.insert(name.into(), json!(series[c]));
            }
            assert!(!d["description"].as_str().unwrap().is_empty(), "{n}");
            specs.push(json!({"name": n, "inputs": cols, "alias": format!("x{i}")}));
            arrays.push((n.clone(), format!("x{i}"), data));
        }
        let built = l.call("build_indicator_sql", json!({ "indicators": specs })).unwrap();
        let select: Vec<&str> = built["expressions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["select"].as_str().unwrap())
            .collect();
        let got = l.sql(&format!(
            "SELECT {} FROM stocks_day WHERE ticker = 'AAPL' AND {W} ORDER BY window_start",
            select.join(", ")
        ));
        for (n, alias, data) in arrays {
            let got = got.clone();
            l.case(&n, &["stocks_day"], |l| {
                let got = got?;
                let want = l.call("compute_indicator", json!({"name": n, "inputs": data}))?;
                let outputs = want["outputs"].as_object().unwrap();
                for (o, v) in outputs {
                    let c = if outputs.len() == 1 { alias.clone() } else { format!("{alias}_{o}") };
                    check(got[0].contains_key(&c), format!("no column {c}: {:?}", got[0].keys()))?;
                    let v = v.as_array().unwrap();
                    let mut defined = 0;
                    for (i, x) in v.iter().enumerate() {
                        let (a, b) = (x.as_f64().unwrap_or(f64::NAN), f(&got[i], &c));
                        check(near(a, b, 1e-9), format!("{o}[{i}]: array {a}, SQL {b}"))?;
                        defined += usize::from(!a.is_nan());
                    }
                    if defined == 0 {
                        empty.push(format!("{n}.{o}"));
                    }
                }
                Ok(())
            });
        }
    }
    eprintln!("no value in {} bars (long periods): {}", raw.len(), empty.join(", "));
    assert!(empty.len() < names.len() / 20, "too many indicators without a value: {empty:?}");
    l.finish("indicators");
}

/// Every read-only tool answers, with the output its caller relies on.
#[test]
#[ignore = "end-to-end: reads your configured lake; run with --ignored"]
fn every_read_only_tool_answers() {
    let mut l = Lake::open();
    let day = &["stocks_day"][..];
    l.case("describe_table", day, |l| {
        let r = l.call("describe_table", json!({"table": "stocks_day", "sample_rows": 3}))?;
        check(r["sample"]["row_count"] == 3, r["sample"].to_string())
    });
    for t in l.tables.clone() {
        l.case(&format!("describe {t}"), &[], |l| {
            let r = l.call("describe_table", json!({"table": t, "sample_rows": 1}))?;
            let cols = r["columns"].to_string();
            check(cols.contains("\"date\""), cols.clone())?;
            check(r["sample"]["row_count"] == 1, "no sample row")
        });
    }
    for topic in ["guide", "schema", "indicators", "functions", "access"] {
        l.case(topic, &[], |l| {
            let r = l.call("guide", json!({ "topic": topic }))?;
            check(r["text"].as_str().unwrap_or("").len() > 100, "too short")
        });
    }
    l.case("doctor", &[], |l| {
        let r = l.call("doctor", json!({}))?;
        check(r["status"] != "fail", r["checks"].to_string())
    });
    l.case("verify_lake", &[], |l| {
        let r = l.call("verify_lake", json!({}))?;
        check(r["days"].as_u64() > Some(0), r.to_string())
    });
    l.case("find_gaps", day, |l| {
        let a = json!({"datasets": ["stocks_day"], "from": FROM, "to": TO});
        let r = l.call("find_gaps", a)?;
        check(r.to_string().contains("stocks_day"), r.to_string())
    });
    l.case("sync_plan has nothing to do for days we have", day, |l| {
        let r = l.call("sync_plan", json!({"dataset": "stocks_day", "from": DAY, "to": DAY}))?;
        check(r["files_to_fetch"] == 0, r.to_string())
    });
    for t in ["list_remote_datasets", "sync_status", "export_status", "live_status"] {
        l.case(t, &[], |l| l.call(t, json!({})).map(drop));
    }
    for (t, a) in
        [("sync_cancel", json!({"job_id": "none"})), ("export_cancel", json!({"job_id": "none"}))]
    {
        l.case(t, &[], |l| match l.call(t, a) {
            Err(e) => check(e.contains("none"), e),
            Ok(r) => Err(format!("cancelled a job that doesn't exist: {r}")),
        });
    }
    l.finish("tools");
}

// ---- mathematician ----

#[test]
#[ignore = "end-to-end: reads your configured lake; run with --ignored"]
fn mathematician() {
    let mut l = Lake::open();
    let day = &["stocks_day"][..];
    let r = returns("stocks_day", "'AAPL','MSFT','SPY'");
    let one =
        format!("{r}, x AS (SELECT r, lr, date FROM r WHERE ticker = 'AAPL' AND r IS NOT NULL) ");
    let pair = format!(
        "{r}, p AS (SELECT a.date, a.r AS x, b.r AS y FROM r a JOIN r b ON a.date = b.date \
         WHERE a.ticker = 'SPY' AND b.ticker = 'AAPL' AND a.r IS NOT NULL) "
    );
    l.sql_cases(day, vec![
        ("variance = E[x^2] - E[x]^2",
         format!("{one} SELECT var_pop(r) AS a, avg(r*r) - avg(r)*avg(r) AS b FROM x"), same(1e-9)),
        ("sample vs population variance",
         format!("{one} SELECT var_samp(r)*(count(*)-1) AS a, var_pop(r)*count(*) AS b FROM x"), same(1e-9)),
        ("standard deviation squared",
         format!("{one} SELECT power(stddev(r),2) AS a, var_samp(r) AS b FROM x"), same(1e-9)),
        ("log returns add up",
         format!("{one} SELECT sum(lr) AS a, (SELECT ln(last_value(close ORDER BY date)/first_value(close ORDER BY date)) FROM r WHERE ticker='AAPL') AS b FROM x"), same(1e-9)),
        ("growth factors multiply",
         format!("{one} SELECT exp(sum(ln(1+r))) AS a, exp(sum(lr)) AS b FROM x"), same(1e-9)),
        ("log return <= simple return",
         format!("{one} SELECT count(*) AS n FROM x WHERE lr > r + 1e-15"), within("n", 0.0, 0.0)),
        ("skewness is finite and moderate",
         format!("{one}, m AS (SELECT avg(r) mu, stddev_pop(r) sd FROM x) SELECT avg(power((r-mu)/sd,3)) AS skew FROM x, m"), within("skew", -10.0, 10.0)),
        ("kurtosis >= 1 + skewness^2",
         format!("{one}, m AS (SELECT avg(r) mu, stddev_pop(r) sd FROM x), z AS (SELECT avg(power((r-mu)/sd,3)) s, avg(power((r-mu)/sd,4)) k FROM x, m) SELECT k - 1 - s*s AS gap FROM z"), within("gap", 0.0, 1e3)),
        ("z-scores have mean 0 and variance 1",
         format!("{one}, m AS (SELECT avg(r) mu, stddev(r) sd FROM x) SELECT 1 + avg((r-mu)/sd) AS a, var_samp((r-mu)/sd) AS b FROM x, m"), same(1e-9)),
        ("Chebyshev: at most 1/4 beyond 2 sd",
         format!("{one}, m AS (SELECT avg(r) mu, stddev_pop(r) sd FROM x) SELECT avg(CASE WHEN abs(r-mu) >= 2*sd THEN 1.0 ELSE 0.0 END) AS p FROM x, m"), within("p", 0.0, 0.25)),
        ("median splits the sample",
         format!("{one}, m AS (SELECT median(r) md FROM x) SELECT sum(CASE WHEN r < md THEN 1 ELSE 0 END) - sum(CASE WHEN r > md THEN 1 ELSE 0 END) AS d FROM x, m"), within("d", -1.0, 1.0)),
        ("percentiles are ordered",
         format!("{one} SELECT approx_percentile_cont(r, 0.75) - approx_percentile_cont(r, 0.25) AS iqr FROM x"), within("iqr", 0.0, 1.0)),
        ("histogram adds up",
         format!("{one}, h AS (SELECT floor(r/0.005) b, count(*) n FROM x GROUP BY 1) SELECT sum(n) AS a, (SELECT count(*) FROM x) AS b FROM h"), same(0.0)),
        ("empirical CDF reaches 1",
         format!("{one} SELECT max(c) AS a, 1.0 AS b FROM (SELECT cume_dist() OVER (ORDER BY r) c FROM x)"), same(1e-12)),
        ("deciles are even",
         format!("{one}, q AS (SELECT ntile(10) OVER (ORDER BY r) d FROM x), c AS (SELECT d, count(*) n FROM q GROUP BY 1) SELECT max(n) - min(n) AS d FROM c"), within("d", 0.0, 1.0)),
        ("covariance identity",
         format!("{pair} SELECT covar_pop(x,y) AS a, avg(x*y) - avg(x)*avg(y) AS b FROM p"), same(1e-9)),
        ("correlation = cov / (sd sd)",
         format!("{pair} SELECT corr(x,y) AS a, covar_samp(x,y)/(stddev(x)*stddev(y)) AS b FROM p"), same(1e-9)),
        ("Cauchy-Schwarz",
         format!("{pair} SELECT abs(corr(x,y)) AS c FROM p"), within("c", 0.0, 1.0)),
        ("OLS slope = cov / var",
         format!("{pair} SELECT regr_slope(y,x) AS a, covar_samp(x,y)/var_samp(x) AS b FROM p"), same(1e-9)),
        ("R^2 = corr^2",
         format!("{pair} SELECT regr_r2(y,x) AS a, power(corr(x,y),2) AS b FROM p"), same(1e-9)),
        ("OLS passes through the means",
         format!("{pair} SELECT regr_intercept(y,x) + regr_slope(y,x)*avg(x) AS a, avg(y) AS b FROM p"), same(1e-9)),
        ("residuals are orthogonal to x",
         format!("{pair}, b AS (SELECT regr_slope(y,x) s, regr_intercept(y,x) i FROM p) SELECT 1 + sum(y-i-s*x) AS a, 1 + sum((y-i-s*x)*x) AS b FROM p, b"), same(1e-9)),
        ("total = explained + residual variance",
         format!("{pair}, b AS (SELECT regr_slope(y,x) s, regr_intercept(y,x) i FROM p) SELECT var_pop(y) AS a, var_pop(i+s*x) + var_pop(y-i-s*x) AS b FROM p, b"), same(1e-9)),
        ("portfolio variance is bilinear",
         format!("{pair} SELECT var_samp(0.6*x+0.4*y) AS a, 0.36*var_samp(x)+0.16*var_samp(y)+0.48*covar_samp(x,y) AS b FROM p"), same(1e-9)),
        ("diversification: portfolio sd <= weighted sd",
         format!("{pair} SELECT 0.6*stddev(x)+0.4*stddev(y)-stddev(0.6*x+0.4*y) AS d FROM p"), within("d", 0.0, 1.0)),
        ("minimum-variance hedge leaves less variance",
         format!("{pair}, b AS (SELECT regr_slope(y,x) s FROM p) SELECT var_samp(y) - var_samp(y-s*x) AS d FROM p, b"), within("d", 0.0, 1.0)),
        ("lag-1 autocorrelation",
         format!("{one} SELECT abs(corr(r, p)) AS c FROM (SELECT r, lag(r) OVER (ORDER BY date) p FROM x)"), within("c", 0.0, 0.5)),
        ("volatility clusters: |r| autocorrelation is a correlation",
         format!("{one} SELECT corr(abs(r), abs(p)) AS c FROM (SELECT r, lag(r) OVER (ORDER BY date) p FROM x)"), within("c", -1.0, 1.0)),
        ("variance ratio of 5-day returns is near 1",
         format!("{one}, k AS (SELECT lr, CASE WHEN count(*) OVER w = 5 THEN sum(lr) OVER w END AS l5 FROM x WINDOW w AS (ORDER BY date ROWS 4 PRECEDING)) SELECT var_samp(l5)/(5*var_samp(lr)) AS v FROM k"), within("v", 0.2, 3.0)),
        ("running sum telescopes",
         format!("{one}, c AS (SELECT date, sum(lr) OVER (ORDER BY date) s FROM x) SELECT last_value(s ORDER BY date) AS a, (SELECT sum(lr) FROM x) AS b FROM c"), same(1e-9)),
        ("discrete derivative and integral cancel",
         format!("{r} SELECT first_value(close ORDER BY date) + sum(d) AS a, last_value(close ORDER BY date) AS b FROM (SELECT date, close, close - lag(close) OVER (ORDER BY date) d FROM r WHERE ticker='SPY')"), same(1e-9)),
        ("rank correlation is a correlation",
         format!("{pair} SELECT corr(rx, ry) AS c FROM (SELECT CAST(rank() OVER (ORDER BY x) AS DOUBLE) rx, CAST(rank() OVER (ORDER BY y) AS DOUBLE) ry FROM p)"), within("c", 0.0, 1.0)),
        ("entropy of the return histogram is bounded by ln(bins)",
         format!("{one}, h AS (SELECT floor(r/0.005) b, count(*) n FROM x GROUP BY 1), t AS (SELECT CAST(sum(n) AS DOUBLE) s, CAST(count(*) AS DOUBLE) k FROM h) SELECT max(ln(k)) + sum(n/s*ln(n/s)) AS d FROM h, t"), within("d", 0.0, 20.0)),
        ("the whole market: mean of means equals the weighted mean",
         format!("WITH g AS (SELECT substr(ticker,1,1) k, count(*) n, avg(close) m FROM stocks_day WHERE date = DATE '{DAY}' GROUP BY 1) SELECT sum(n*m)/sum(n) AS a, (SELECT avg(close) FROM stocks_day WHERE date = DATE '{DAY}') AS b FROM g"), same(1e-9)),
    ]);
    l.case("SQL statistics equal textbook formulas", day, |l| {
        let q = |t: &str| {
            format!("SELECT close FROM stocks_day WHERE ticker='{t}' AND {W} ORDER BY date")
        };
        let (x, y) = (rets(&col(&l.sql(&q("SPY"))?, "close")), rets(&col(&l.sql(&q("AAPL"))?, "close")));
        let r = l.sql(&format!(
            "{pair} SELECT avg(x) m, var_samp(x) v, covar_samp(x,y) c, regr_slope(y,x) s, corr(x,y) r FROM p"
        ))?;
        let beta = cov(&x, &y) / var(&x);
        for (k, want) in [
            ("m", mean(&x)),
            ("v", var(&x)),
            ("c", cov(&x, &y)),
            ("s", beta),
            ("r", cov(&x, &y) / (var(&x) * var(&y)).sqrt()),
        ] {
            check(near(f(&r[0], k), want, 1e-9), format!("{k}: {} != {want}", f(&r[0], k)))?;
        }
        // and analyze_tickers agrees
        let a = l.call(
            "analyze_tickers",
            json!({"tickers": ["AAPL"], "from": FROM, "to": TO, "benchmark": "SPY"}),
        )?;
        let b = a["stats"][0]["beta"].as_f64().unwrap_or(f64::NAN);
        check(near(b, beta, 1e-9), format!("beta {b} != {beta}"))
    });
    l.case("correlation matrix: symmetric, unit diagonal, positive semidefinite", day, |l| {
        let t = ["AAPL", "MSFT", "NVDA", "KO", "PEP", "XLE", "TLT", "GLD"];
        let a = l.call("analyze_tickers", json!({"tickers": t, "from": FROM, "to": TO}))?;
        let n = a["tickers"].as_array().unwrap().len();
        check(n == t.len(), format!("{n} tickers"))?;
        let m = |i: usize, j: usize| a["correlation"][i][j].as_f64().unwrap_or(f64::NAN);
        // Cholesky succeeds only for a positive definite matrix
        let mut c = vec![vec![0.0f64; n]; n];
        for i in 0..n {
            check(m(i, i) == 1.0, "diagonal")?;
            for j in 0..=i {
                check(near(m(i, j), m(j, i), 1e-12), "symmetry")?;
                let s: f64 = (0..j).map(|k| c[i][k] * c[j][k]).sum();
                if i == j {
                    check(m(i, i) - s > -1e-9, "not positive semidefinite")?;
                    c[i][i] = (m(i, i) - s).max(1e-12).sqrt();
                } else {
                    c[i][j] = (m(i, j) - s) / c[j][j];
                }
            }
        }
        Ok(())
    });
    l.finish("mathematician");
}

// ---- technical analyst ----

/// Indicators by the book, from raw bars, against `get_bars` on the lake.
#[test]
#[ignore = "end-to-end: reads your configured lake; run with --ignored"]
fn technical_analyst() {
    let mut l = Lake::open();
    let day = &["stocks_day"][..];
    l.case("indicators equal textbook formulas", day, |l| {
        // the first bars of the table, so that nothing precedes them
        let first = l.sql(&format!(
            "SELECT CAST(min(date) AS VARCHAR) d, CAST(max(date) AS VARCHAR) e FROM (SELECT date \
             FROM stocks_day WHERE ticker='MSFT' AND {W} ORDER BY date LIMIT 180)"
        ))?;
        let range = format!(
            "ticker = 'MSFT' AND date BETWEEN DATE '{}' AND DATE '{}'",
            s(&first[0], "d"),
            s(&first[0], "e")
        );
        let r = l.sql(&format!(
            "SELECT high, low, close, volume, sma(close,20) OVER w sma, ema(close,12) OVER w ema, \
             rsi(close,14) OVER w rsi, atr(high,low,close,14) OVER w atr, obv(close,volume) OVER w obv, \
             macd_macd(close,12,26,9) OVER w macd, roc(close,10) OVER w roc, mom(close,10) OVER w mom, \
             bbands_upper(close,20) OVER w up, bbands_lower(close,20) OVER w lo, \
             willr(high,low,close,14) OVER w willr, max(high) OVER (ORDER BY window_start ROWS 19 PRECEDING) hh \
             FROM stocks_day WHERE {range} WINDOW w AS (PARTITION BY ticker ORDER BY window_start) \
             ORDER BY window_start"
        ))?;
        let (h, lo, c, v) = (col(&r, "high"), col(&r, "low"), col(&r, "close"), col(&r, "volume"));
        let n = c.len();
        let end = &r[n - 1];
        let m20 = last(&sma(&c, 20));
        let sd = (c[n - 20..].iter().map(|x| (x - m20).powi(2)).sum::<f64>() / 20.0).sqrt();
        let d: Vec<f64> = c.windows(2).map(|w| w[1] - w[0]).collect();
        let up = last(&wilder(&d.iter().map(|x| x.max(0.0)).collect::<Vec<_>>(), 14));
        let dn = last(&wilder(&d.iter().map(|x| (-x).max(0.0)).collect::<Vec<_>>(), 14));
        let tr: Vec<f64> = (1..n)
            .map(|i| (h[i] - lo[i]).max((h[i] - c[i - 1]).abs()).max((lo[i] - c[i - 1]).abs()))
            .collect();
        let (hh, ll) = (
            h[n - 14..].iter().copied().fold(f64::MIN, f64::max),
            lo[n - 14..].iter().copied().fold(f64::MAX, f64::min),
        );
        let obv: f64 = (1..n).map(|i| v[i] * (c[i] - c[i - 1]).partial_cmp(&0.0).unwrap() as i8 as f64).sum();
        for (k, want, tol) in [
            ("sma", m20, 1e-9),
            ("ema", last(&ema(&c, 12)), 1e-9),
            ("rsi", 100.0 * up / (up + dn), 1e-9),
            ("atr", last(&wilder(&tr, 14)), 1e-9),
            ("roc", 100.0 * (c[n - 1] / c[n - 11] - 1.0), 1e-9),
            ("mom", c[n - 1] - c[n - 11], 1e-9),
            ("up", m20 + 2.0 * sd, 1e-9),
            ("lo", m20 - 2.0 * sd, 1e-9),
            ("willr", -100.0 * (hh - c[n - 1]) / (hh - ll), 1e-9),
            // the seeds of the two averages differ by convention and fade
            ("macd", last(&ema(&c, 12)) - last(&ema(&c, 26)), 1e-4),
        ] {
            check(near(f(end, k), want, tol), format!("{k}: {} != {want}", f(end, k)))?;
        }
        // OBV may start at 0 or at the first volume
        let o = f(end, "obv");
        check(near(o, obv, 1e-9) || near(o, obv + v[0], 1e-9), format!("obv: {o} != {obv}"))
    });
    l.case("get_bars warms up: a later start gives the same values", day, |l| {
        let ind = json!(["rsi(close, 14)", "ema(close, 20)", "macd", "atr", "adx", "bbands"]);
        let get = |l: &mut Lake, from: &str| -> Result<Row, String> {
            let a = json!({"table": "stocks_day", "tickers": ["MSFT"], "from": from,
                           "to": "2026-08-14", "indicators": ind});
            Ok(rows(&l.call("get_bars", a)?).pop().ok_or("no bars")?)
        };
        let (long, short) = (get(l, "2026-01-05")?, get(l, "2026-08-12")?);
        for (k, v) in &long {
            if let Some(a) = v.as_f64() {
                check(near(a, f(&short, k), 1e-7), format!("{k}: {a} != {}", f(&short, k)))?;
            }
        }
        Ok(())
    });
    l.case("screen = the same conditions in SQL", day, |l| {
        for (cond, sql) in [
            ("rsi(close, 14) < 30", "rsi < 30"),
            ("close > sma(close, 50) AND sma(close, 20) > sma(close, 50)", "close > s50 AND s20 > s50"),
            ("close < bbands_lower(close, 20)", "close < lo"),
        ] {
            let a = json!({"conditions": [cond], "date": DAY, "min_price": 20, "min_volume": 3000000,
                           "limit": 200});
            let got = l.call("screen", a)?;
            let want = l.sql(&format!(
                "SELECT ticker FROM (SELECT ticker, date, close, volume, rsi(close,14) OVER w rsi, \
                 sma(close,20) OVER w s20, sma(close,50) OVER w s50, bbands_lower(close,20) OVER w lo \
                 FROM stocks_day WHERE date BETWEEN DATE '2025-09-01' AND DATE '{DAY}' \
                 WINDOW w AS (PARTITION BY ticker ORDER BY window_start)) \
                 WHERE date = DATE '{DAY}' AND close >= 20 AND volume >= 3000000 AND {sql} \
                 ORDER BY ticker LIMIT 200"
            ))?;
            let names = |r: &[Row]| r.iter().map(|x| s(x, "ticker").to_string()).collect::<Vec<_>>();
            let (g, w) = (names(&rows(&got)), names(&want));
            // a borderline RSI may differ in the last digits of the warm-up
            let d = g.iter().filter(|t| !w.contains(t)).count() + w.iter().filter(|t| !g.contains(t)).count();
            check(d <= 1 + w.len() / 50, format!("{cond}: screen {g:?}, SQL {w:?}"))?;
        }
        Ok(())
    });
    let ta = |select: &str, rest: &str| {
        format!(
            "WITH b AS (SELECT ticker, date, window_start, open, high, low, close, volume, {select} FROM stocks_day \
             WHERE ticker = 'SPY' AND {W} WINDOW w AS (PARTITION BY ticker ORDER BY window_start)) {rest}"
        )
    };
    l.sql_cases(day, vec![
        ("RSI stays in 0..100", ta("rsi(close,14) OVER w x", "SELECT min(x) lo, max(x) x FROM b"), within("x", 0.0, 100.0)),
        ("stochastic %K stays in 0..100", ta("stoch_k(high,low,close) OVER w x", "SELECT max(x) x FROM b"), within("x", 0.0, 100.0)),
        ("ADX stays in 0..100", ta("adx(high,low,close,14) OVER w x", "SELECT max(x) x FROM b"), within("x", 0.0, 100.0)),
        ("MFI stays in 0..100", ta("mfi(high,low,close,volume,14) OVER w x", "SELECT max(x) x FROM b"), within("x", 0.0, 100.0)),
        ("MACD histogram = MACD - signal", ta("macd_macd(close) OVER w m, macd_signal(close) OVER w s, macd_histogram(close) OVER w h", "SELECT h AS a, m - s AS b FROM b WHERE h IS NOT NULL"), same(1e-9)),
        ("Bollinger bands are centred on the SMA", ta("bbands_upper(close,20) OVER w u, bbands_lower(close,20) OVER w l, sma(close,20) OVER w m", "SELECT (u+l)/2 AS a, m AS b FROM b WHERE m IS NOT NULL"), same(1e-9)),
        ("SMA = window average", ta("sma(close,50) OVER w s, avg(close) OVER (PARTITION BY ticker ORDER BY window_start ROWS 49 PRECEDING) g", "SELECT s AS a, g AS b FROM b WHERE s IS NOT NULL"), same(1e-9)),
        ("true range >= high - low", ta("trange(high,low,close) OVER w t", "SELECT min(t-(high-low)) AS d FROM b WHERE t IS NOT NULL"), within("d", -1e-9, 1e9)),
        ("moving average crossovers alternate", ta("sma(close,10) OVER w f, sma(close,30) OVER w s", ", c AS (SELECT date, CASE WHEN f > s THEN 1 ELSE -1 END g FROM b WHERE s IS NOT NULL), x AS (SELECT g, lag(g) OVER (ORDER BY date) p, date FROM c), e AS (SELECT g, lag(g) OVER (ORDER BY date) q FROM x WHERE p <> g) SELECT count(*) n FROM e WHERE q = g"), within("n", 0.0, 0.0)),
        ("Donchian breakout: close above the prior 20-day high", ta("max(high) OVER (PARTITION BY ticker ORDER BY window_start ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING) hh", "SELECT count(*) n FROM b WHERE close > hh AND high <= hh"), within("n", 0.0, 0.0)),
        ("distance from the 52-week high is never positive", "SELECT max(close/hh-1) AS d FROM (SELECT date, close, max(high) OVER (PARTITION BY ticker ORDER BY window_start ROWS 251 PRECEDING) hh FROM stocks_day WHERE ticker IN ('SPY','AAPL','XLE') AND date BETWEEN DATE '2025-01-02' AND DATE '2026-09-30')".to_string(), within("d", -1.0, 1e-9)),
        ("candlestick patterns are -200..200 in steps of 100", ta("cdlhammer(open,high,low,close) OVER w h, cdlengulfing(open,high,low,close) OVER w e, cdldoji(open,high,low,close) OVER w d", "SELECT sum(CASE WHEN h IN (0,100,-100) AND e IN (0,100,-100,80,-80) AND d IN (0,100,-100) THEN 0 ELSE 1 END) n FROM b WHERE h IS NOT NULL AND e IS NOT NULL AND d IS NOT NULL"), within("n", 0.0, 0.0)),
        ("weekly bars from daily bars", format!("WITH k AS (SELECT date_trunc('week', window_start) wk, first_value(open ORDER BY date) o, max(high) h, min(low) l, last_value(close ORDER BY date) c, sum(volume) v, count(*) n FROM stocks_day WHERE ticker='SPY' AND {W} GROUP BY 1) SELECT count(*) - sum(CASE WHEN l <= least(o,c) AND h >= greatest(o,c) AND n BETWEEN 1 AND 5 THEN 1 ELSE 0 END) AS bad FROM k"), within("bad", 0.0, 0.0)),
        ("Heikin-Ashi close is the bar average", ta("(open+high+low+close)/4 AS x", "SELECT count(*) n FROM b WHERE x > high OR x < low"), within("n", 0.0, 0.0)),
        ("pivot: S1 <= P <= R1", ta("(high+low+close)/3 AS p", "SELECT count(*) n FROM b WHERE 2*p-low < p OR 2*p-high > p"), within("n", 0.0, 0.0)),
        ("breadth: share of liquid stocks above their 50-day average", format!("SELECT avg(CASE WHEN close > s THEN 1.0 ELSE 0.0 END) AS x, count(*) n FROM (SELECT ticker, date, close, volume, sma(close,50) OVER (PARTITION BY ticker ORDER BY window_start) s FROM stocks_day WHERE date BETWEEN DATE '2026-06-15' AND DATE '{DAY}') WHERE date = DATE '{DAY}' AND volume > 1000000 AND s IS NOT NULL"), within("x", 0.0, 1.0)),
        ("advance / decline / unchanged adds up", format!("WITH d AS (SELECT ticker, date, close, lag(close) OVER (PARTITION BY ticker ORDER BY window_start) p FROM stocks_day WHERE date BETWEEN DATE '2026-09-15' AND DATE '{DAY}') SELECT sum(CASE WHEN close>p THEN 1 ELSE 0 END)+sum(CASE WHEN close<p THEN 1 ELSE 0 END)+sum(CASE WHEN close=p THEN 1 ELSE 0 END) AS a, count(p) AS b FROM d WHERE date = DATE '{DAY}'"), same(0.0)),
        ("new highs and lows are disjoint", format!("SELECT count(*) n FROM (SELECT date, close, max(close) OVER w h, min(close) OVER w l FROM stocks_day WHERE date BETWEEN DATE '2026-08-03' AND DATE '{DAY}' WINDOW w AS (PARTITION BY ticker ORDER BY window_start)) WHERE date = DATE '{DAY}' AND close = h AND close = l AND h > l"), within("n", 0.0, 0.0)),
    ]);
    l.finish("technical analyst");
}

// ---- trader ----

#[test]
#[ignore = "end-to-end: reads your configured lake; run with --ignored"]
fn trader() {
    let mut l = Lake::open();
    let day = &["stocks_day"][..];
    let min = &["stocks_day", "stocks_minute"][..];
    l.case("market_overview = SQL", day, |l| {
        let m = l.call("market_overview", json!({"date": DAY, "top": 5}))?;
        let w = l.sql(&format!(
            "WITH d AS (SELECT ticker, date, close, volume, lag(close) OVER (PARTITION BY ticker ORDER BY window_start) p \
             FROM stocks_day WHERE date BETWEEN DATE '2026-09-15' AND DATE '{DAY}') \
             SELECT ticker, 100*(close/p-1) c FROM d WHERE date = DATE '{DAY}' AND close >= 1 AND volume >= 100000 \
             AND p > 0 ORDER BY c DESC LIMIT 5"
        ))?;
        for (i, r) in w.iter().enumerate() {
            let g = &m["gainers"]["rows"][i];
            check(g["ticker"] == r["ticker"], format!("{g} != {r:?}"))?;
            check((g["change_pct"].as_f64().unwrap() - f(r, "c")).abs() < 0.006, format!("{g} != {r:?}"))?;
        }
        Ok(())
    });
    l.case("analyze_tickers = textbook return, volatility, Sharpe, drawdown", day, |l| {
        let a = l.call("analyze_tickers", json!({"tickers": ["XLE"], "from": FROM, "to": TO}))?;
        let q = format!("SELECT close FROM stocks_day WHERE ticker='XLE' AND {W} ORDER BY date");
        let c = col(&l.sql(&q)?, "close");
        let r = rets(&c);
        let (mut peak, mut dd) = (f64::MIN, 0.0f64);
        for x in &c {
            peak = peak.max(*x);
            dd = dd.min(x / peak - 1.0);
        }
        let vol = var(&r).sqrt() * 252f64.sqrt();
        let st = &a["stats"][0];
        for (k, want) in [
            ("total_return", last(&c) / c[0] - 1.0),
            ("volatility", vol),
            ("sharpe", mean(&r) * 252.0 / vol),
            ("max_drawdown", dd),
            ("best_day_return", r.iter().copied().fold(f64::MIN, f64::max)),
            ("worst_day_return", r.iter().copied().fold(f64::MAX, f64::min)),
        ] {
            let got = st[k].as_f64().unwrap_or(f64::NAN);
            check(near(got, want, 1e-9), format!("{k}: {got} != {want}"))?;
        }
        Ok(())
    });
    l.case("SMA crossover backtest: signals from get_bars, P&L here and in SQL", day, |l| {
        let a = json!({"table": "stocks_day", "tickers": ["QQQ"], "from": FROM, "to": TO,
                       "indicators": "sma(close, 10), sma(close, 30)", "max_rows": 200});
        let b = rows(&l.call("get_bars", a)?);
        let (c, x, y) = (col(&b, "close"), col(&b, "sma_10"), col(&b, "sma_30"));
        // yesterday's signal earns today's return: no look-ahead
        let pnl: f64 = (1..c.len()).filter(|i| x[i - 1] > y[i - 1]).map(|i| (c[i] / c[i - 1]).ln()).sum();
        let w = l.sql(&format!(
            "WITH b AS (SELECT date, close, sma(close,10) OVER w f, sma(close,30) OVER w s FROM stocks_day \
             WHERE ticker='QQQ' AND date BETWEEN DATE '2025-10-01' AND DATE '{TO}' \
             WINDOW w AS (PARTITION BY ticker ORDER BY window_start)), \
             p AS (SELECT ln(close/lag(close) OVER (ORDER BY date)) lr, lag(f > s) OVER (ORDER BY date) hold FROM b WHERE {W}) \
             SELECT sum(CASE WHEN hold THEN lr ELSE 0 END) x FROM p"
        ))?;
        check(near(f(&w[0], "x"), pnl, 1e-9), format!("{} != {pnl}", f(&w[0], "x")))
    });
    l.case("opening range, VWAP and close from minute bars", min, |l| {
        let r = l.sql(&format!(
            "WITH m AS (SELECT *, to_char(window_start, '%H:%M') t FROM stocks_minute WHERE ticker='AAPL' AND date = DATE '{DAY}') \
             SELECT max(CASE WHEN t BETWEEN '13:30' AND '13:59' THEN high END) orh, \
             min(CASE WHEN t BETWEEN '13:30' AND '13:59' THEN low END) orl, \
             sum((high+low+close)/3*volume)/sum(volume) vwap, max(high) h, min(low) l, count(*) n FROM m"
        ))?;
        let r = &r[0];
        let (h, lo, v) = (f(r, "h"), f(r, "l"), f(r, "vwap"));
        check(f(r, "n") >= 390.0, format!("{r:?}"))?;
        check(f(r, "orl") >= lo && f(r, "orh") <= h && v > lo && v < h, format!("{r:?}"))
    });
    let r = returns("stocks_day", "'SPY','KO','PEP','AAPL'");
    let one = format!("{r}, x AS (SELECT r, date FROM r WHERE ticker='SPY' AND r IS NOT NULL) ");
    l.sql_cases(day, vec![
        ("overnight and intraday returns compound to the daily return", format!("SELECT (open/p)*(close/open) AS a, close/p AS b FROM (SELECT open, close, lag(close) OVER (ORDER BY date) p FROM stocks_day WHERE ticker='AAPL' AND {W}) WHERE p IS NOT NULL"), same(1e-12)),
        ("gaps: a filled gap-up traded at the prior close", format!("SELECT count(*) n FROM (SELECT open, low, lag(close) OVER (ORDER BY date) p FROM stocks_day WHERE ticker='AAPL' AND {W}) WHERE open > p*1.005 AND low <= p AND low > open"), within("n", 0.0, 0.0)),
        ("biggest gaps of the day", format!("SELECT ticker, abs(open/p-1) g FROM (SELECT ticker, date, open, volume, lag(close) OVER (PARTITION BY ticker ORDER BY window_start) p FROM stocks_day WHERE date BETWEEN DATE '2026-09-15' AND DATE '{DAY}') WHERE date = DATE '{DAY}' AND volume > 1000000 AND p > 5 ORDER BY g DESC LIMIT 10"), within("g", 0.0, 100.0)),
        ("historical VaR: 5% of days are worse", format!("{one}, q AS (SELECT approx_percentile_cont(r, 0.05) v FROM x) SELECT avg(CASE WHEN r <= v THEN 1.0 ELSE 0.0 END) p FROM x, q"), within("p", 0.03, 0.07)),
        ("expected shortfall is worse than VaR", format!("{one}, q AS (SELECT approx_percentile_cont(r, 0.05) v FROM x) SELECT max(v) - avg(r) AS d FROM x, q WHERE r <= v"), within("d", 0.0, 1.0)),
        ("Sortino uses only the downside", format!("{one} SELECT sqrt(avg(power(least(r,0),2))) AS dn, stddev_pop(r) sd, sqrt(avg(r*r)) - sqrt(avg(power(least(r,0),2))) AS d FROM x"), within("d", 0.0, 1.0)),
        ("win rate and payoff give the mean", format!("{one} SELECT avg(r) AS a, sum(CASE WHEN r>0 THEN r ELSE 0 END)/count(*) + sum(CASE WHEN r<=0 THEN r ELSE 0 END)/count(*) AS b FROM x"), same(1e-9)),
        ("Kelly fraction = mean / variance is finite", format!("{one} SELECT avg(r)/var_samp(r) AS k FROM x"), within("k", -100.0, 100.0)),
        ("position size from ATR risks 1%", format!("SELECT 1000.0 AS a, floor_shares*2*atr AS b FROM (SELECT atr(high,low,close,14) OVER (PARTITION BY ticker ORDER BY window_start) atr, date, 1000/(2*atr(high,low,close,14) OVER (PARTITION BY ticker ORDER BY window_start)) floor_shares FROM stocks_day WHERE ticker='AAPL' AND {W}) WHERE date = DATE '{DAY}'"), same(1e-9)),
        ("pairs: KO/PEP spread z-score is standardised", format!("{r}, p AS (SELECT a.date, ln(a.close)-ln(b.close) s FROM r a JOIN r b ON a.date=b.date WHERE a.ticker='KO' AND b.ticker='PEP'), m AS (SELECT avg(s) mu, stddev(s) sd FROM p) SELECT var_samp((s-mu)/sd) AS a, 1.0 AS b FROM p, m"), same(1e-9)),
        ("relative strength vs SPY", format!("{r}, e AS (SELECT ticker, last_value(close ORDER BY date)/first_value(close ORDER BY date) g FROM r GROUP BY 1) SELECT ticker, g/(SELECT g FROM e WHERE ticker='SPY') rs FROM e WHERE ticker='SPY'"), within("rs", 1.0, 1.0)),
        ("day-of-week effect covers Monday to Friday", format!("{one}, k AS (SELECT date_part('dow', date) d, avg(r) m, count(*) n FROM x GROUP BY 1) SELECT count(*) n, min(d) lo, max(d) d FROM k"), within("n", 5.0, 5.0)),
        ("monthly returns compound to the period return", format!("{one}, k AS (SELECT date_trunc('month', date) m, sum(ln(1+r)) g FROM x GROUP BY 1) SELECT sum(g) AS a, (SELECT sum(ln(1+r)) FROM x) AS b FROM k"), same(1e-9)),
        ("equity curve and drawdown in SQL", format!("{one}, e AS (SELECT date, exp(sum(ln(1+r)) OVER (ORDER BY date)) v FROM x), d AS (SELECT v/max(v) OVER (ORDER BY date) - 1 dd FROM e) SELECT min(dd) dd FROM d"), within("dd", -1.0, 0.0)),
        ("equal-weight portfolio return is the average return", format!("{r} SELECT avg(m) AS a, sum(t)/sum(n) AS b FROM (SELECT date, avg(r) m, sum(r) t, count(r) n FROM r WHERE r IS NOT NULL GROUP BY date)"), same(1e-9)),
        ("liquidity: top 10 by dollar volume are sorted", format!("SELECT min(d) d FROM (SELECT lag(v) OVER (ORDER BY v DESC) - v AS d FROM (SELECT ticker, close*volume v FROM stocks_day WHERE date = DATE '{DAY}' ORDER BY v DESC LIMIT 10))"), within("d", 0.0, 1e13)),
        ("momentum 12-1 ranks the market", "WITH e AS (SELECT ticker, max(CASE WHEN date=DATE '2025-09-16' THEN close END) a, max(CASE WHEN date=DATE '2026-08-14' THEN close END) b, max(CASE WHEN date=DATE '2026-09-16' THEN close*volume END) v FROM stocks_day WHERE date IN (DATE '2025-09-16', DATE '2026-08-14', DATE '2026-09-16') GROUP BY 1) SELECT ticker, b/a-1 AS m FROM e WHERE a > 5 AND v > 1e8 ORDER BY m DESC LIMIT 20".into(), within("m", 0.0, 1e4)),
    ]);
    l.sql_cases(min, vec![
        // auctions and late prints count in the day bar only, trades nearly all in both
        ("minute bars hold the day's trades, and no more than its volume", format!("WITH m AS (SELECT ticker, sum(volume) v, sum(transactions) n FROM stocks_minute WHERE date = DATE '{DAY}' AND ticker IN ('AAPL','SPY','KO') GROUP BY 1) SELECT m.n*1.0/d.transactions AS x, m.v/d.volume AS v FROM m JOIN stocks_day d ON d.ticker=m.ticker WHERE d.date = DATE '{DAY}' AND m.v <= d.volume*1.001"), within("x", 0.97, 1.001)),
        ("resample 1 -> 5 minutes keeps volume, high and low", format!("WITH m AS (SELECT * FROM stocks_minute WHERE date = DATE '{DAY}' AND ticker='AAPL'), k AS (SELECT date_bin(INTERVAL '5 minutes', window_start) t, max(high) h, min(low) l, sum(volume) v FROM m GROUP BY 1) SELECT sum(v)+max(h)+min(l) AS a, (SELECT sum(volume)+max(high)+min(low) FROM m) AS b FROM k"), same(1e-12)),
        ("volume profile: value area holds 70%", format!("WITH p AS (SELECT round(close,0) px, sum(volume) v FROM stocks_minute WHERE date = DATE '{DAY}' AND ticker='AAPL' GROUP BY 1), c AS (SELECT v, sum(v) OVER (ORDER BY v DESC, px) s, sum(v) OVER () t FROM p) SELECT max(s/t) x FROM c WHERE s - v < 0.7*t"), within("x", 0.7, 1.0)),
        ("intraday volume is U-shaped: first and last half hour beat midday", format!("SELECT sum(CASE WHEN t < '14:00' OR t >= '19:30' THEN volume ELSE 0 END)/sum(CASE WHEN t >= '16:00' AND t < '17:00' THEN volume ELSE 0 END) x FROM (SELECT volume, to_char(window_start,'%H:%M') t FROM stocks_minute WHERE date = DATE '{DAY}' AND ticker='SPY') WHERE t >= '13:30' AND t < '20:00'"), within("x", 1.0, 100.0)),
        ("realised volatility from minutes is plausible", format!("SELECT sqrt(252*sum(lr*lr)) x FROM (SELECT ln(close/lag(close) OVER (ORDER BY window_start)) lr FROM stocks_minute WHERE date = DATE '{DAY}' AND ticker='SPY')"), within("x", 0.01, 2.0)),
    ]);
    l.finish("trader");
}

// ---- options, futures, currencies, crypto, indices, news ----

#[test]
#[ignore = "end-to-end: reads your configured lake; run with --ignored"]
fn derivatives_and_macro() {
    let mut l = Lake::open();
    // O:SPY261218C00650000 -> expiry, type, strike
    let chain = format!(
        "WITH o AS (SELECT substr(ticker, length(ticker)-14, 6) ex, substr(ticker, length(ticker)-8, 1) cp, \
         CAST(substr(ticker, length(ticker)-7) AS DOUBLE)/1000 k, close, volume FROM options_day \
         WHERE date = DATE '{DAY}' AND ticker LIKE 'O:SPY26%' AND length(ticker) = 20), \
         u AS (SELECT close s FROM stocks_day WHERE date = DATE '{DAY}' AND ticker='SPY') "
    );
    l.sql_cases(&["options_day", "stocks_day"], vec![
        ("put-call parity near the money", format!("{chain}, p AS (SELECT c.ex, c.k, c.close - p.close AS syn, s FROM o c JOIN o p ON c.ex=p.ex AND c.k=p.k, u WHERE c.cp='C' AND p.cp='P' AND abs(c.k/s-1) < 0.01 AND c.volume > 500 AND p.volume > 500) SELECT median((syn + k)/s) x FROM p"), within("x", 0.98, 1.03)),
        ("calls get cheaper as strikes rise", format!("{chain}, c AS (SELECT ex, k, close, lag(close) OVER (PARTITION BY ex ORDER BY k) p FROM o, u WHERE cp='C' AND volume > 1000 AND abs(k/s-1) < 0.05) SELECT avg(CASE WHEN close <= p THEN 1.0 ELSE 0.0 END) x FROM c WHERE p IS NOT NULL"), within("x", 0.85, 1.0)),
        ("put/call volume ratio", format!("{chain} SELECT sum(CASE WHEN cp='P' THEN volume ELSE 0 END)/sum(CASE WHEN cp='C' THEN volume ELSE 0 END) x FROM o"), within("x", 0.1, 10.0)),
        ("at-the-money straddle implies a sane move", format!("{chain}, a AS (SELECT c.ex, (c.close+p.close)/s m, row_number() OVER (PARTITION BY c.ex ORDER BY abs(c.k-s)) n FROM o c JOIN o p ON c.ex=p.ex AND c.k=p.k, u WHERE c.cp='C' AND p.cp='P') SELECT ex, m FROM a WHERE n = 1 AND ex > '261001' ORDER BY ex LIMIT 10"), within("m", 0.001, 0.5)),
        ("no call trades below intrinsic value by much", format!("{chain} SELECT avg(CASE WHEN close < (s-k)*0.97 - 1 THEN 1.0 ELSE 0.0 END) x FROM o, u WHERE cp='C' AND volume > 100"), within("x", 0.0, 0.05)),
        ("most active strikes", format!("{chain} SELECT k, sum(volume) v FROM o GROUP BY k ORDER BY v DESC LIMIT 10"), within("v", 1.0, 1e9)),
        ("butterflies are not negative (convexity)", format!("{chain}, c AS (SELECT ex, k, close, lag(close) OVER w a, lead(close) OVER w b, lag(k) OVER w ka, lead(k) OVER w kb FROM o, u WHERE cp='C' AND volume > 2000 AND abs(k/s-1) < 0.03 WINDOW w AS (PARTITION BY ex ORDER BY k)) SELECT avg(CASE WHEN a+b-2*close > -0.35 THEN 1.0 ELSE 0.0 END) x FROM c WHERE kb-k = k-ka"), within("x", 0.8, 1.0)),
    ]);
    l.sql_cases(&["us_futures_nymex_session_aggs"], vec![
        ("crude: a calendar spread trades near the difference of its legs", format!("WITH f AS (SELECT ticker, close, volume FROM us_futures_nymex_session_aggs WHERE date = DATE '{DAY}'), s AS (SELECT split_part(ticker,'-',1) a, split_part(ticker,'-',2) b, close FROM f WHERE ticker LIKE 'CL__-CL__' AND volume > 2000) SELECT s.close - (x.close - y.close) AS d FROM s JOIN f x ON x.ticker=s.a JOIN f y ON y.ticker=s.b"), within("d", -1.0, 1.0)),
        ("crude term structure has a year of contracts", format!("SELECT count(*) n FROM us_futures_nymex_session_aggs WHERE date = DATE '{DAY}' AND ticker LIKE 'CL__' AND volume > 0"), within("n", 8.0, 200.0)),
        ("settlement lies near the close", format!("SELECT ticker, settlement_price/close x FROM us_futures_nymex_session_aggs WHERE date = DATE '{DAY}' AND ticker LIKE 'CL__' AND volume > 20000"), within("x", 0.95, 1.05)),
        ("front month by volume", format!("SELECT count(DISTINCT ticker) n FROM (SELECT date, ticker, row_number() OVER (PARTITION BY date ORDER BY volume DESC) r FROM us_futures_nymex_session_aggs WHERE {W} AND ticker LIKE 'CL__') WHERE r = 1"), within("n", 6.0, 12.0)),
    ]);
    l.sql_cases(&["us_futures_cme_session_aggs", "indices_day"], vec![
        ("S&P futures basis is small", format!("SELECT f.close/i.close x FROM (SELECT close FROM us_futures_cme_session_aggs WHERE date = DATE '{DAY}' AND ticker LIKE 'ES__' ORDER BY volume DESC LIMIT 1) f, (SELECT close FROM indices_day WHERE date = DATE '{DAY}' AND ticker='I:SPX') i"), within("x", 0.97, 1.03)),
    ]);
    l.sql_cases(&["forex_day"], vec![
        ("triangular rates: EUR/USD x USD/JPY = EUR/JPY", format!("SELECT x.close*y.close AS a, z.close AS b FROM forex_day x JOIN forex_day y ON x.date=y.date JOIN forex_day z ON x.date=z.date WHERE x.ticker='C:EUR-USD' AND y.ticker='C:USD-JPY' AND z.ticker='C:EUR-JPY' AND x.date = DATE '{DAY}' AND y.date = DATE '{DAY}' AND z.date = DATE '{DAY}'"), same(0.003)),
        ("inverse pairs multiply to 1", format!("SELECT x.close*y.close AS a, 1.0 AS b FROM forex_day x, forex_day y WHERE x.ticker='C:EUR-USD' AND y.ticker='C:USD-EUR' AND x.date = DATE '{DAY}' AND y.date = DATE '{DAY}'"), same(0.003)),
        ("major pairs move a few percent a month", format!("SELECT ticker, stddev(lr)*sqrt(260) x FROM (SELECT ticker, ln(close/lag(close) OVER (PARTITION BY ticker ORDER BY window_start)) lr FROM forex_day WHERE ticker IN ('C:EUR-USD','C:GBP-USD','C:USD-CHF') AND {W}) GROUP BY 1"), within("x", 0.01, 0.4)),
    ]);
    l.sql_cases(&["crypto_day"], vec![
        ("ETH/BTC cross = ETH/USD / BTC/USD", format!("SELECT x.close/y.close AS a, z.close AS b FROM crypto_day x, crypto_day y, crypto_day z WHERE x.ticker='X:ETH-USD' AND y.ticker='X:BTC-USD' AND z.ticker='X:ETH-BTC' AND x.date = DATE '{DAY}' AND y.date = DATE '{DAY}' AND z.date = DATE '{DAY}'"), same(0.01)),
        ("crypto trades every day of the week", format!("SELECT count(DISTINCT date_part('dow', date)) n, count(*) d FROM crypto_day WHERE ticker='X:BTC-USD' AND {W}"), within("n", 7.0, 7.0)),
        ("bitcoin volatility exceeds currencies", format!("SELECT stddev(lr)*sqrt(365) x FROM (SELECT ln(close/lag(close) OVER (ORDER BY date)) lr FROM crypto_day WHERE ticker='X:BTC-USD' AND {W})"), within("x", 0.1, 3.0)),
    ]);
    l.sql_cases(&["crypto_minute", "crypto_day"], vec![
        ("crypto minutes add up to the day", format!("WITH m AS (SELECT sum(volume) v, max(high) h FROM crypto_minute WHERE date = DATE '{DAY}' AND ticker='X:BTC-USD') SELECT m.v AS a, d.volume AS b FROM m, crypto_day d WHERE d.date = DATE '{DAY}' AND d.ticker='X:BTC-USD'"), same(0.02)),
    ]);
    l.sql_cases(&["crypto_trades", "crypto_minute"], vec![
        ("trades rebuild a minute bar", format!("WITH t AS (SELECT price, size FROM crypto_trades WHERE date = DATE '{DAY}' AND ticker='X:BTC-USD' AND participant_timestamp >= TIMESTAMP '{DAY}T15:00:00Z' AND participant_timestamp < TIMESTAMP '{DAY}T16:00:00Z') SELECT sum(size) AS a, (SELECT sum(volume) FROM crypto_minute WHERE date = DATE '{DAY}' AND ticker='X:BTC-USD' AND window_start >= TIMESTAMP '{DAY}T15:00:00Z' AND window_start < TIMESTAMP '{DAY}T16:00:00Z') AS b FROM t"), same(0.05)),
    ]);
    l.sql_cases(&["forex_quotes"], vec![
        ("quotes: bid <= ask and a tight spread", format!("SELECT median(ask_price-bid_price)/median(bid_price)*1e4 bps, count(*) n FROM forex_quotes WHERE date = DATE '{DAY}' AND ticker='C:EUR-USD' AND participant_timestamp >= TIMESTAMP '{DAY}T15:00:00Z' AND participant_timestamp < TIMESTAMP '{DAY}T15:10:00Z'"), within("bps", 0.0, 10.0)),
    ]);
    let ix = returns("indices_day", "'I:SPX','I:VIX','I:NDX'");
    l.sql_cases(&["indices_day", "stocks_day"], vec![
        ("VIX moves against the S&P 500", format!("{ix} SELECT corr(a.r,b.r) c FROM r a JOIN r b ON a.date=b.date WHERE a.ticker='I:SPX' AND b.ticker='I:VIX'"), within("c", -1.0, -0.4)),
        ("S&P 500 and Nasdaq 100 move together", format!("{ix} SELECT corr(a.r,b.r) c FROM r a JOIN r b ON a.date=b.date WHERE a.ticker='I:SPX' AND b.ticker='I:NDX'"), within("c", 0.7, 1.0)),
        ("SPY tracks the index", format!("{ix}, e AS (SELECT date, close/lag(close) OVER (ORDER BY date)-1 r FROM stocks_day WHERE ticker='SPY' AND {W}) SELECT corr(a.r,e.r) c FROM r a JOIN e ON a.date=e.date WHERE a.ticker='I:SPX'"), within("c", 0.95, 1.0)),
        ("implied exceeds realised volatility on average", format!("{ix} SELECT avg(close)/(SELECT stddev(r)*sqrt(252)*100 FROM r WHERE ticker='I:SPX') x FROM r WHERE ticker='I:VIX'"), within("x", 0.5, 4.0)),
    ]);
    l.sql_cases(&["us_indices_values", "indices_minute"], vec![
        ("index values rebuild minute highs", format!("WITH v AS (SELECT date_bin(INTERVAL '1 minute', timestamp) t, max(value) h FROM us_indices_values WHERE date = DATE '{DAY}' AND ticker='I:SPX' GROUP BY 1) SELECT median(v.h) AS a, median(m.high) AS b FROM v JOIN indices_minute m ON m.window_start=v.t WHERE m.date = DATE '{DAY}' AND m.ticker='I:SPX'"), same(1e-3)),
    ]);
    l.sql_cases(&["news"], vec![
        ("sentiment labels", "SELECT count(DISTINCT x['sentiment']) n FROM (SELECT unnest(insights) x FROM news WHERE date BETWEEN DATE '2026-09-01' AND DATE '2026-09-30')".into(), within("n", 2.0, 5.0)),
        ("most mentioned tickers", "SELECT t, count(*) n FROM (SELECT unnest(tickers) t FROM news WHERE date BETWEEN DATE '2026-09-01' AND DATE '2026-09-30') GROUP BY 1 ORDER BY 2 DESC LIMIT 10".into(), within("n", 5.0, 1e5)),
    ]);
    l.sql_cases(&["news", "stocks_day"], vec![
        ("news sentiment vs next-day return", "WITH n AS (SELECT date, x['ticker'] t, avg(CASE x['sentiment'] WHEN 'positive' THEN 1.0 WHEN 'negative' THEN -1.0 ELSE 0.0 END) s FROM (SELECT date, unnest(insights) x FROM news WHERE date BETWEEN DATE '2026-08-03' AND DATE '2026-09-30') GROUP BY 1, 2), p AS (SELECT ticker, date, lead(close) OVER (PARTITION BY ticker ORDER BY window_start)/close-1 f FROM stocks_day WHERE date BETWEEN DATE '2026-08-03' AND DATE '2026-10-02' AND close > 5) SELECT corr(s, f) c, count(*) n FROM n JOIN p ON n.t=p.ticker AND n.date=p.date".to_string(), within("c", -0.3, 0.3)),
    ]);
    l.finish("derivatives and macro");
}

// ---- the added SQL functions, on market data ----

/// Daily returns of four funds, one row per day: a matrix for `array_agg`.
fn four_returns() -> String {
    format!(
        "{}, m AS (SELECT date, max(CASE WHEN ticker='SPY' THEN r END) a, \
         max(CASE WHEN ticker='TLT' THEN r END) b, max(CASE WHEN ticker='GLD' THEN r END) c, \
         max(CASE WHEN ticker='XLE' THEN r END) d FROM r WHERE r IS NOT NULL GROUP BY date), \
         k AS (SELECT cov_matrix(array_agg([a,b,c,d])) k, array_agg([a,b,c,d] ORDER BY date) x FROM m) ",
        returns("stocks_day", "'SPY','TLT','GLD','XLE'")
    )
}

#[test]
#[ignore = "end-to-end: reads your configured lake; run with --ignored"]
fn sql_functions_on_market_data() {
    let mut l = Lake::open();
    let day = &["stocks_day"][..];
    let four = four_returns();
    let one = format!(
        "{}, x AS (SELECT date, close, r FROM r WHERE r IS NOT NULL) ",
        returns("stocks_day", "'SPY'")
    );
    l.sql_cases(day, vec![
        ("eigenvalues add up to the total variance", format!("{four} SELECT vec_sum(eigenvalues(k)) AS a, mat_trace(k) AS b FROM k"), same(1e-9)),
        ("determinant = product of the eigenvalues", format!("{four} SELECT mat_det(k)*1e16 AS a, 1e16*exp(vec_sum([ln(eigenvalues(k)[1]), ln(eigenvalues(k)[2]), ln(eigenvalues(k)[3]), ln(eigenvalues(k)[4])])) AS b FROM k"), same(1e-6)),
        ("C v = lambda v", format!("{four} SELECT 1 + vec_distance(mat_vec(k, eigenvector(k)), vec_scale(eigenvector(k), eigenvalues(k)[1])) AS a, 1.0 AS b FROM k"), same(1e-12)),
        ("covariance matrix = covar_samp", format!("{four} SELECT k[1][2]*1e4 AS a, (SELECT covar_samp(a,b)*1e4 FROM m) AS b FROM k"), same(1e-9)),
        ("variance explained by components adds up to 1", format!("{four} SELECT vec_sum(pca_variance(x)) AS a, 1.0 AS b FROM k"), same(1e-9)),
        ("inverse", format!("{four} SELECT mat_trace(mat_mul(k, mat_inverse(k))) AS a, 4.0 AS b FROM k"), same(1e-6)),
        ("minimum-variance weights beat equal weights", format!("{four} SELECT portfolio_variance([0.25,0.25,0.25,0.25], k)/portfolio_variance(min_variance_weights(k), k) AS x FROM k"), within("x", 1.0, 1e3)),
        ("their variance is what the portfolio really had", format!("{four}, w AS (SELECT min_variance_weights(k) w, k FROM k) SELECT 1e4*portfolio_variance(any_value(w), any_value(k)) AS a, 1e4*var_samp(vec_dot([a,b,c,d], w)) AS b FROM m, w"), same(1e-9)),
        ("least squares = regr_slope", format!("{four} SELECT mat_lstsq(array_agg([1.0, a]), array_agg(d))[2] AS a, regr_slope(d, a) AS b FROM m"), same(1e-9)),
        ("describe = the built-in functions", format!("{one} SELECT describe(r)['mean'] + describe(r)['stddev'] + describe(r)['count'] AS a, avg(r) + stddev(r) + count(r) AS b FROM x"), same(1e-9)),
        ("fat tails: daily returns are not normal", "SELECT excess_kurtosis(r) AS k FROM (SELECT close/lag(close) OVER (ORDER BY date)-1 r FROM stocks_day WHERE ticker='SPY' AND date >= DATE '2022-01-03')".to_string(), within("k", 0.5, 100.0)),
        ("describe a whole market day by type of price", format!("SELECT describe(close)['median'] AS a, median(close) AS b FROM stocks_day WHERE date = DATE '{DAY}'"), same(1e-9)),
        ("dollar volume is concentrated", format!("SELECT gini(close*volume) AS x FROM stocks_day WHERE date = DATE '{DAY}'"), within("x", 0.8, 1.0)),
        ("differences add up", format!("{one}, d AS (SELECT date, close, difference(close) OVER (ORDER BY date) d, cumulative_sum(r) OVER (ORDER BY date) c FROM x) SELECT sum(d) AS a, last_value(close ORDER BY date) - first_value(close ORDER BY date) AS b FROM d"), same(1e-9)),
        ("moving_average = sma", format!("{one} SELECT m AS a, s AS b FROM (SELECT date, moving_average(close, 20) OVER (ORDER BY date) m, sma(close, 20) OVER (ORDER BY date) s FROM x) WHERE s IS NOT NULL"), same(1e-9)),
        ("selector_max finds the high", format!("SELECT selector_max(high, window_start)['value'] AS a, max(high) AS b FROM stocks_day WHERE ticker='SPY' AND {W}"), same(0.0)),
        ("time-weighted price is inside the range", format!("SELECT (time_weighted_avg(close, window_start)-min(close))/(max(close)-min(close)) AS x FROM stocks_day WHERE ticker='SPY' AND {W}"), within("x", 0.0, 1.0)),
        ("runs of up days", format!("{one} SELECT max(n) AS n FROM (SELECT state_count(r > 0) OVER (ORDER BY date) n FROM x)"), within("n", 2.0, 30.0)),
        ("t_test = mean / standard error", format!("{one} SELECT t_test(array_agg(r))[1] AS a, avg(r)/std_error(r) AS b FROM x"), same(1e-9)),
        ("prices have a unit root, returns do not", format!("{one} SELECT dickey_fuller(array_agg(r ORDER BY date)) - dickey_fuller(array_agg(close ORDER BY date)) AS d FROM x"), within("d", -100.0, -3.0)),
        ("probability of a loss from the normal distribution", format!("{one} SELECT normal_cdf(0, avg(r), stddev(r)) - avg(CASE WHEN r < 0 THEN 1.0 ELSE 0.0 END) AS d FROM x"), within("d", -0.15, 0.15)),
        ("polyfit = regression on time", format!("{one}, n AS (SELECT close, CAST(row_number() OVER (ORDER BY date) AS DOUBLE) i FROM x) SELECT polyfit(array_agg(i), array_agg(close), 1)[2] AS a, regr_slope(close, i) AS b FROM n"), same(1e-7)),
        ("k-means splits calm from wild days", format!("{one} SELECT abs(kmeans(array_agg([abs(r)]), 2)[1][1] - kmeans(array_agg([abs(r)]), 2)[2][1]) AS d FROM x"), within("d", 0.002, 0.2)),
        ("Holt-Winters continues near the last price", format!("{one} SELECT holt_winters(array_agg(close ORDER BY date), 5)[1]/last_value(close ORDER BY date) AS x FROM x"), within("x", 0.95, 1.05)),
    ]);
    let chain = format!(
        "WITH o AS (SELECT CASE substr(ticker, length(ticker)-8, 1) WHEN 'C' THEN 'call' ELSE 'put' END cp, \
         (to_date('20' || substr(ticker, length(ticker)-14, 6), '%Y%m%d') - DATE '{DAY}')/365.0 y, \
         CAST(substr(ticker, length(ticker)-7) AS DOUBLE)/1000 k, close, volume FROM options_day \
         WHERE date = DATE '{DAY}' AND ticker LIKE 'O:SPY26%' AND length(ticker) = 20), \
         u AS (SELECT close s FROM stocks_day WHERE date = DATE '{DAY}' AND ticker='SPY'), \
         v AS (SELECT cp, y, k, s, close, implied_volatility(close, s, k, y, 0.035, cp) iv FROM o, u \
         WHERE volume > 500 AND y > 0.03 AND abs(k/s-1) < 0.1) "
    );
    l.sql_cases(&["options_day", "stocks_day"], vec![
        ("implied volatility gives the price back", format!("{chain} SELECT median(bs_price(s, k, y, 0.035, iv, cp)) AS a, median(close) AS b FROM v WHERE iv IS NOT NULL"), same(1e-6)),
        ("implied volatility of the S&P 500 is plausible", format!("{chain} SELECT median(iv) AS x FROM v WHERE abs(k/s-1) < 0.02"), within("x", 0.05, 0.8)),
        ("volatility skew: low strikes cost more", format!("{chain} SELECT median(CASE WHEN k/s < 0.95 THEN iv END) - median(CASE WHEN k/s > 1.03 THEN iv END) AS d FROM v"), within("d", 0.0, 0.5)),
        ("the volatility surface fits, and slopes down in strike", format!("{chain}, f AS (SELECT surface_fit(array_agg([k/s, y, iv])) c FROM v WHERE iv IS NOT NULL AND y < 0.3) SELECT surface_gradient(c, 0.97, 0.15)[1] AS d, surface_z(c, 1.0, 0.15) AS z FROM f"), within("d", -10.0, 0.0)),
    ]);
    l.sql_cases(&["news"], vec![
        ("word-list sentiment agrees with the publisher's", "WITH n AS (SELECT sentiment_score(title || '. ' || description) s, unnest(insights) i FROM news WHERE date BETWEEN DATE '2026-09-01' AND DATE '2026-09-30') SELECT avg(CASE WHEN i['sentiment']='positive' THEN s END) - avg(CASE WHEN i['sentiment']='negative' THEN s END) AS d FROM n".into(), within("d", 0.1, 2.0)),
        ("most used words", "SELECT w, count(*) n FROM (SELECT unnest(keywords(title)) w FROM news WHERE date BETWEEN DATE '2026-09-01' AND DATE '2026-09-07') GROUP BY 1 ORDER BY 2 DESC LIMIT 10".into(), within("n", 5.0, 1e6)),
        ("readability of descriptions", "SELECT median(flesch_kincaid_grade(description)) AS g FROM news WHERE date BETWEEN DATE '2026-09-01' AND DATE '2026-09-07'".into(), within("g", 6.0, 25.0)),
    ]);
    l.finish("SQL functions");
}

/// Every query that agents are given as an example works, and answers.
#[test]
#[ignore = "end-to-end: reads your configured lake; run with --ignored"]
fn recipes_for_agents_work() {
    let mut l = Lake::open();
    let text = l.call("guide", json!({"topic": "recipes"})).unwrap()["text"].to_string();
    let text: String = serde_json::from_str(&text).unwrap();
    let mut n = 0;
    for part in text.split("\n## ").skip(1) {
        let title = part.lines().next().unwrap().to_string();
        let Some(sql) = part.split("```sql\n").nth(1).and_then(|s| s.split("```").next()) else {
            continue;
        };
        n += 1;
        let known = ["stocks_day", "options_day", "news", "splits", "dividends"];
        let needs: Vec<&str> = known.into_iter().filter(|t| sql.contains(t)).collect();
        l.case(&title, &needs, |l| {
            let r = l.sql(sql)?;
            check(!r.is_empty(), "no rows")?;
            // a recipe whose answer is NULL teaches nothing
            let nulls: Vec<&String> =
                r[0].iter().filter(|(_, v)| v.is_null()).map(|(k, _)| k).collect();
            check(nulls.is_empty(), format!("NULL: {nulls:?}"))
        });
    }
    assert!(n >= 12, "{n} recipes");
    let found = l.call("guide", json!({"topic": "functions", "search": "eigen"})).unwrap();
    let found = found["text"].as_str().unwrap().to_string();
    assert!(found.contains("eigenvectors(a[][])") && !found.contains("sentiment"), "{found}");
    l.finish("recipes");
}

/// Query -> train -> list -> predict -> the same in SQL -> score -> delete.
/// Models go to a temporary folder next to a small copy of the lake.
#[test]
#[ignore = "end-to-end: reads your configured lake; run with --ignored"]
fn model_and_polars_workflows() {
    let mut l = Lake::open();
    let day = &["stocks_day"][..];
    l.case("export -> train -> predict -> evaluate -> delete", day, |l| {
        let dir = tempfile::tempdir().unwrap();
        let args = json!({"dir": dir.path(), "tables": ["stocks_day"], "from": FROM, "to": TO});
        l.call("export_start", args)?;
        let done = (0..240).any(|_| {
            std::thread::sleep(Duration::from_millis(500));
            l.call("export_status", json!({})).is_ok_and(|r| r["jobs"][0]["state"] == "done")
        });
        check(done, "export did not finish")?;
        let mut c = Command::new(bin());
        c.arg("--data-dir").arg(dir.path());
        let mut m = Mcp::start(c);
        let w = "WINDOW w AS (PARTITION BY ticker ORDER BY window_start)";
        // volatility does persist, so a model must find something; and tomorrow's
        // direction does not, so a good score there would mean a look-ahead
        let features = "ticker, date, ln(1 + stddev(r) OVER (PARTITION BY ticker ORDER BY date ROWS 9 PRECEDING)) AS vol, abs(r) AS size, rsi";
        let sql = format!(
            "SELECT * FROM (SELECT {features}, lead(abs(r)) OVER (PARTITION BY ticker ORDER BY date) AS next_size, \
             CASE WHEN lead(r) OVER (PARTITION BY ticker ORDER BY date) > 0 THEN 1 ELSE 0 END AS up \
             FROM (SELECT ticker, date, close/lag(close) OVER w - 1 AS r, rsi(close, 14) OVER w AS rsi \
             FROM stocks_day WHERE ticker IN (SELECT ticker FROM stocks_day WHERE date = DATE '{DAY}' ORDER BY close*volume DESC LIMIT 300) {w}))"
        );
        for kind in ["linear", "boost", "neural"] {
            let a = json!({"name": kind, "kind": kind, "sql": sql, "target": "next_size",
                           "features": ["vol", "size", "rsi"], "epochs": 5});
            let (_, t) = m.ok("train_model", a);
            let r2 = t["model"]["test_metrics"]["r2"].as_f64().unwrap_or(f64::NAN);
            check(r2 > 0.02 && r2 < 0.8, format!("{kind}: R2 {r2}"))?;
        }
        let a = json!({"name": "up", "kind": "logistic", "sql": sql, "target": "up", "features": "vol,size,rsi"});
        let (_, t) = m.ok("train_model", a);
        let auc = t["model"]["test_metrics"]["auc"].as_f64().unwrap_or(f64::NAN);
        check((0.4..0.6).contains(&auc), format!("predicting direction: AUC {auc}"))?;
        let (_, all) = m.ok("list_models", json!({}));
        check(all["models"].as_array().unwrap().len() == 4, all.to_string())?;
        // the tool, predict() in SQL, and a score computed in SQL agree
        let q = format!("SELECT * FROM ({sql}) WHERE date = DATE '{DAY}' AND ticker = 'AAPL'");
        let (_, p) = m.ok("predict", json!({"model": "boost", "sql": q}));
        let (_, d) = m.ok("query", json!({"sql": format!("SELECT predict('boost', [vol, size, rsi]) p FROM ({q})")}));
        check(p["result"]["rows"][0]["prediction"] == d["result"]["rows"][0]["p"], format!("{p} {d}"))?;
        let (_, d) = m.ok("query", json!({"sql": format!(
            "SELECT r2_score(array_agg(next_size), array_agg(predict('boost', [vol, size, rsi]))) r FROM ({sql}) \
             WHERE date > DATE '2026-08-15' AND next_size IS NOT NULL")}));
        let r = d["result"]["rows"][0]["r"].as_f64().unwrap_or(f64::NAN);
        check(r > 0.0, format!("R2 in SQL {r}"))?;
        m.ok("delete_model", json!({"name": "up"}));
        let (err, text, _) = m.call("predict", json!({"model": "up", "sql": q}));
        check(err && text.contains("saved: boost, linear, neural"), text)
    });
    l.case("lake -> Polars SQL = DataFusion", day, |l| {
        let lake =
            format!("SELECT ticker, date, close, volume FROM stocks_day WHERE date = DATE '{DAY}'");
        let q = "SELECT COUNT(*) AS n, SUM(close) AS s, MAX(volume) AS v FROM lake";
        let p = rows(&l.call("polars_query", json!({"lake_sql": lake, "sql": q}))?);
        let d = l.sql(&q.replace("lake", &format!("({lake})")))?;
        for k in ["n", "s", "v"] {
            check(near(f(&p[0], k), f(&d[0], k), 1e-9), format!("{p:?} != {d:?}"))?;
        }
        Ok(())
    });
    l.finish("models and Polars");
}

// ---- is the data fit for analysis? ----

#[test]
#[ignore = "end-to-end: reads your configured lake; run with --ignored"]
fn data_quality() {
    let mut l = Lake::open();
    for t in ["stocks_day", "options_day", "crypto_day", "forex_day", "indices_day"] {
        l.sql_cases(&[t], vec![
            ("one bar per ticker and day", format!("SELECT count(*) - count(DISTINCT ticker) n FROM {t} WHERE date = DATE '{DAY}'"), within("n", 0.0, 0.0)),
            ("high and low enclose open and close", format!("SELECT avg(CASE WHEN high < greatest(open,close)*(1-1e-9) OR low > least(open,close)*(1+1e-9) THEN 1.0 ELSE 0.0 END) x FROM {t} WHERE date BETWEEN DATE '2026-09-14' AND DATE '2026-09-18' AND close > 0"), within("x", 0.0, 0.001)),
            ("prices are numbers", format!("SELECT count(*) n FROM {t} WHERE date = DATE '{DAY}' AND (close IS NULL OR isnan(close))"), within("n", 0.0, 0.0)),
            ("rows belong to their day", format!("SELECT count(*) n FROM {t} WHERE date = DATE '{DAY}' AND abs(date_part('epoch', window_start) - date_part('epoch', CAST(date AS TIMESTAMP))) > 86400"), within("n", 0.0, 0.0)),
        ]);
    }
    l.sql_cases(&["stocks_day"], vec![
        ("no weekend sessions", format!("SELECT count(DISTINCT date) n FROM stocks_day WHERE {W} AND date_part('dow', date) IN (0, 6)"), within("n", 0.0, 0.0)),
        ("no missing sessions", format!("SELECT count(DISTINCT date) n FROM stocks_day WHERE {W} AND ticker='SPY'"), within("n", 185.0, 190.0)),
        ("possible splits are rare", "SELECT avg(CASE WHEN close/p > 1.9 OR close/p < 0.53 THEN 1.0 ELSE 0.0 END) x FROM (SELECT close, volume, lag(close) OVER (PARTITION BY ticker ORDER BY window_start) p FROM stocks_day WHERE date BETWEEN DATE '2026-09-01' AND DATE '2026-09-30') WHERE p > 5".to_string(), within("x", 0.0, 0.002)),
    ]);
    l.sql_cases(&["tickers", "stocks_day"], vec![
        ("traded stocks have a name", format!("SELECT avg(CASE WHEN t.name IS NULL THEN 0.0 ELSE 1.0 END) x FROM stocks_day d LEFT JOIN tickers t ON d.ticker=t.ticker WHERE d.date = DATE '{DAY}'"), within("x", 0.98, 1.0)),
    ]);
    l.finish("data quality");
}

// ---- several steps, each using the previous answer ----

#[test]
#[ignore = "end-to-end: reads your configured lake; run with --ignored"]
fn multi_step_workflows() {
    let mut l = Lake::open();
    let day = &["stocks_day"][..];
    l.case("screen -> analyze -> least correlated pair -> spread", day, |l| {
        let a = json!({"conditions": ["close > sma(close, 50)", "rsi(close, 14) < 65"], "date": DAY,
                       "min_price": 50, "min_volume": 5000000, "sort": "volume", "descending": true, "limit": 8});
        let picks: Vec<String> =
            rows(&l.call("screen", a)?).iter().map(|r| s(r, "ticker").to_string()).collect();
        check(picks.len() >= 3, format!("{picks:?}"))?;
        let st = l.call("analyze_tickers", json!({"tickers": picks, "from": "2026-03-02", "to": DAY}))?;
        let names: Vec<&str> = st["tickers"].as_array().unwrap().iter().filter_map(Value::as_str).collect();
        let mut best = (2.0, 0, 0);
        for i in 0..names.len() {
            for j in 0..i {
                let c = st["correlation"][i][j].as_f64().unwrap_or(2.0);
                if c < best.0 {
                    best = (c, i, j);
                }
            }
        }
        let r = l.sql(&format!(
            "SELECT corr(x, y) c FROM (SELECT date, max(CASE WHEN ticker='{0}' THEN r END) x, max(CASE WHEN ticker='{1}' THEN r END) y \
             FROM (SELECT ticker, date, close/lag(close) OVER (PARTITION BY ticker ORDER BY window_start)-1 r FROM stocks_day \
             WHERE ticker IN ('{0}','{1}') AND date BETWEEN DATE '2026-03-02' AND DATE '{DAY}') GROUP BY date)",
            names[best.1], names[best.2]
        ))?;
        check(near(f(&r[0], "c"), best.0, 1e-6), format!("{} != {best:?}", f(&r[0], "c")))
    });
    l.case("market day -> top gainer -> its bars -> its news", &["stocks_day", "news"], |l| {
        let m = l.call("market_overview", json!({"date": DAY, "top": 1, "min_price": 5, "min_volume": 1000000}))?;
        let g = &m["gainers"]["rows"][0];
        let t = g["ticker"].as_str().ok_or("no gainer")?.to_string();
        let b = rows(&l.call("get_bars", json!({"table": "stocks_day", "symbol": t, "from": "2026-09-10", "to": DAY}))?);
        let n = b.len();
        let c = 100.0 * (f(&b[n - 1], "close") / f(&b[n - 2], "close") - 1.0);
        check((c - g["change_pct"].as_f64().unwrap()).abs() < 0.006, format!("{t}: {c} != {g}"))?;
        l.sql(&format!("SELECT title FROM news WHERE date BETWEEN DATE '2026-09-14' AND DATE '{DAY}' AND array_has(tickers, '{t}') LIMIT 5")).map(drop)
    });
    l.case("name -> symbol -> bars", &["tickers", "stocks_day"], |l| {
        let r = l.call("find_tickers", json!({"query": "nvidia corp", "market": "stocks"}))?;
        let t = rows(&r)[0]["ticker"].clone();
        check(t == "NVDA", t.to_string())?;
        let b = l.call(
            "get_bars",
            json!({"table": "stocks_day", "tickers": [t], "from": DAY, "to": DAY}),
        )?;
        check(b["result"]["row_count"] == 1, b.to_string())
    });
    l.case("bars -> arrays -> compute_indicator -> same signal as SQL", day, |l| {
        let q = format!("SELECT close, rsi(close,14) OVER (PARTITION BY ticker ORDER BY window_start) x FROM stocks_day WHERE ticker='GLD' AND {W} ORDER BY window_start");
        let r = l.sql(&q)?;
        let c = l.call("compute_indicator", json!({"name": "rsi", "inputs": {"values": col(&r, "close")}}))?;
        let got = c["last"]["value"].as_f64().unwrap_or(f64::NAN);
        check(near(got, last(&col(&r, "x")), 1e-9), format!("{got}"))
    });
    l.case("no dates: the latest bars, not the oldest", day, |l| {
        let r = l.call("get_bars", json!({"table": "stocks_day", "ticker": "SPY"}))?;
        let b = rows(&r);
        let end = l.sql(
            "SELECT CAST(max(date) AS VARCHAR) d FROM stocks_day WHERE date >= DATE '2026-09-01'",
        )?;
        let day = s(&end[0], "d").to_string();
        check(
            s(&b[b.len() - 1], "window_start").starts_with(&day),
            format!("{:?} vs {day}", b.last()),
        )
    });
    l.case("summary = the rows it summarises", day, |l| {
        let a = |sum: bool| {
            json!({"table": "stocks_day", "tickers": ["TLT"], "from": FROM, "to": TO,
                                   "indicators": ["rsi"], "summary": sum})
        };
        let all = rows(&l.call("get_bars", a(false))?);
        let sum = rows(&l.call("get_bars", a(true))?);
        check(f(&sum[0], "rows") == all.len() as f64, format!("{:?}", sum[0]))?;
        let hi = col(&all, "close").into_iter().fold(f64::MIN, f64::max);
        let k = sum[0].keys().find(|k| k.contains("close") && k.contains("max")).ok_or("no max")?;
        check(near(f(&sum[0], k), hi, 1e-9), format!("{} != {hi}", f(&sum[0], k)))
    });
    l.case("export a day to a drive, then analyse the copy", day, |l| {
        let dir = tempfile::tempdir().unwrap();
        let args = json!({"dir": dir.path(), "tables": ["stocks_day"], "from": "2026-09-14", "to": DAY});
        let p = l.call("export_plan", args.clone())?;
        check(p["days"] == 3 && p["fits"] == true, p.to_string())?;
        l.call("export_start", args)?;
        let done = (0..120).any(|_| {
            std::thread::sleep(Duration::from_millis(500));
            l.call("export_status", json!({})).is_ok_and(|r| r["jobs"][0]["state"] == "done")
        });
        check(done, "export did not finish")?;
        let sql = format!("SELECT count(*) n, sum(close) c FROM stocks_day WHERE date BETWEEN DATE '2026-09-14' AND DATE '{DAY}'");
        let want = l.sql(&sql)?;
        let mut copy = Command::new(bin());
        copy.arg("--data-dir").arg(dir.path());
        let (_, sc) = Mcp::start(copy).ok("query", json!({ "sql": sql }));
        let got = rows(&sc);
        check(got[0]["n"] == want[0]["n"], format!("{got:?} != {want:?}"))?;
        check(near(f(&got[0], "c"), f(&want[0], "c"), 1e-9), format!("{got:?} != {want:?}"))
    });
    l.finish("workflows");
}

/// The analysis commands on the terminal: same numbers, at most 80 columns.
#[test]
#[ignore = "end-to-end: reads your configured lake; run with --ignored"]
fn command_line() {
    let run = |args: &[&str]| -> (bool, String) {
        let o = Command::new(bin()).args(args).output().unwrap();
        let t = String::from_utf8_lossy(&o.stdout) + String::from_utf8_lossy(&o.stderr);
        (o.status.success(), t.into_owned())
    };
    let ok: &[(&[&str], &str)] = &[
        (&["datasets"], "stocks_day"),
        (&["bars", "AAPL", "msft", "--from", DAY, "--to", DAY, "-i", "rsi(close,14)", "-i", "macd(close)", "-i", "bbands(close,20)"], "bbands_upper_20"),
        (&["bars", "SPY"], "use --from for more history"),
        (&["bars", "btc-usd", "-t", "crypto_day", "--from", DAY, "--to", DAY], "X:BTC-USD"),
        (&["bars", "EURUSD", "-t", "forex_day", "--from", DAY, "--to", DAY], "C:EUR-USD"),
        (&["screen", "rsi(close,14) < 30", "--date", DAY, "-n", "5"], "match(es)"),
        (&["market", "--date", DAY, "-n", "3"], "Top gainers"),
        (&["analyze", "AAPL", "MSFT", "KO", "--from", FROM, "--to", TO], "correlation"),
        (&["analyze", "btcusd", "eth-usd", "-t", "crypto_day", "--from", FROM, "--to", TO, "--benchmark", "none", "--periods-per-year", "365"], "X:ETH-USD"),
        (&["indicators"], "indicator(s)"),
        (&["indicators", "macd"], "histogram"),
        (&["functions", "eigen"], "eigenvectors(a[][])"),
        (&["functions"], "integral_of("),
        (&["polars", "SELECT ticker, close FROM stocks_day WHERE date = DATE '2026-09-16'", "SELECT COUNT(*) AS n FROM lake"], "n"),
        (&["storage", "show"], "tables"),
        (&["query", "SELECT ticker, close FROM stocks_day WHERE date = DATE '2026-09-16' AND ticker = 'KO'"], "KO"),
    ];
    let bad: &[(&[&str], &str)] = &[
        (&["bars", "AAPL", "-i", "rsx(close)"], "did you mean"),
        (&["bars", "NOSUCHTICKER", "--from", DAY, "--to", DAY], "no bars for"),
        (&["bars", "AAPL", "--from", TO, "--to", FROM], "after the last day"),
        (&["query", "SELECT nope FROM stocks_day"], "unknown column"),
        (&["query", "SELECT * FROM nope"], "unknown table"),
        (&["query", "SELECT rsi(close) FROM stocks_day"], "needs a window"),
        (&["screen", "close >"], "not a complete"),
        (&["market", "--date", "2026-09-13"], "no data for"),
        (&["query", "SELECT deriv('foo(x)', 1)"], "unknown function `foo`"),
        (&["query", "SELECT eigenvalues([1, 2])"], "use eigenvalues(a[][])"),
        (&["model", "show", "no-such-model"], "no model `no-such-model`"),
        (&["model", "train", "t", "SELECT 1 AS x"], "needs a target"),
    ];
    let mut wrong = vec![];
    for (args, want) in ok.iter().chain(bad) {
        let expect_ok = ok.iter().any(|o| o.0 == *args);
        let (success, t) = run(args);
        // a word that doesn't fit, such as a long path, may stick out
        let wide = t.lines().find(|l| l.chars().count() > 80 && l.trim().contains(' '));
        let flat = t.split_whitespace().collect::<Vec<_>>().join(" ");
        if success != expect_ok || !flat.contains(want) || wide.is_some() {
            wrong.push(format!("{args:?} (want `{want}`), too wide: {wide:?}\n{t}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
