//! End-to-end tests of the MCP server: the real `massive mcp` process driven
//! over stdio with JSON-RPC, exactly like an agent client.
//!
//! Tests marked `#[ignore]` use real Massive data and your credentials; run
//! them locally with `cargo test -p massive-cli -- --ignored`. The rest need
//! no data or credentials and also run in CI.

mod common;

use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use common::*;
use serde_json::{json, Value};

struct Mcp {
    child: Child,
    stdin: ChildStdin,
    lines: mpsc::Receiver<String>,
    next_id: u64,
    /// `instructions` from initialize.
    instructions: String,
}

impl Mcp {
    fn start(mut cmd: Command) -> Self {
        let mut child = cmd
            .arg("mcp")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn massive mcp");
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        let mut mcp = Self { child, stdin, lines, next_id: 0, instructions: String::new() };
        let init = mcp.request(
            "initialize",
            json!({"protocolVersion": "2025-06-18", "capabilities": {},
                   "clientInfo": {"name": "e2e", "version": "0"}}),
        );
        assert_eq!(init["serverInfo"]["name"], "massive");
        mcp.instructions = init["instructions"].as_str().unwrap_or_default().to_string();
        assert!(init["capabilities"]["prompts"].is_object(), "{init}");
        mcp.send(json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
        mcp
    }

    fn send(&mut self, msg: Value) {
        writeln!(self.stdin, "{msg}").unwrap();
        self.stdin.flush().unwrap();
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        self.next_id += 1;
        let id = self.next_id;
        self.send(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}));
        loop {
            let line = self
                .lines
                .recv_timeout(Duration::from_secs(300))
                .unwrap_or_else(|_| panic!("no response to {method}"));
            let msg: Value = serde_json::from_str(&line).unwrap();
            if msg["id"] == json!(id) {
                assert!(msg.get("error").is_none(), "{method} protocol error: {msg}");
                return msg["result"].clone();
            }
        }
    }

    /// Call a tool; returns (is_error, text content, structuredContent).
    fn call(&mut self, name: &str, args: Value) -> (bool, String, Value) {
        let r = self.request("tools/call", json!({"name": name, "arguments": args}));
        let text = r["content"][0]["text"].as_str().unwrap_or_default().to_string();
        (r["isError"] == json!(true), text, r["structuredContent"].clone())
    }

    fn ok(&mut self, name: &str, args: Value) -> (String, Value) {
        let (err, text, sc) = self.call(name, args.clone());
        assert!(!err, "{name}({args}) failed: {text}");
        (text, sc)
    }
}

impl Drop for Mcp {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
#[ignore = "end-to-end: real Massive data; run with --ignored"]
fn tools_and_queries_on_real_data() {
    let env = Env::new();
    env.sync("stocks_day", WEEK[0], WEEK[4]);
    // reference values via the CLI on the same lake
    let aapl_close: f64 = env
        .scalar(&format!(
            "SELECT close FROM stocks_day WHERE ticker = 'AAPL' AND date = DATE '{}'",
            WEEK[2]
        ))
        .parse()
        .unwrap();
    let closes: Vec<f64> = env
        .rows("SELECT close FROM stocks_day WHERE ticker = 'AAPL' ORDER BY window_start")
        .into_iter()
        .map(|r| r[0].parse().unwrap())
        .collect();
    let total = env.int("SELECT count(*) FROM stocks_day");
    let mut mcp = Mcp::start(env.cmd());

    // every tool publishes an output schema
    let tools = mcp.request("tools/list", json!({}))["tools"].as_array().unwrap().clone();
    assert_eq!(tools.len(), 20);
    assert!(tools.iter().all(|t| t["outputSchema"].is_object()));
    // ... and annotations: read-only tools are marked, downloads are not
    let tool = |n: &str| tools.iter().find(|t| t["name"] == n).unwrap().clone();
    for t in &tools {
        assert!(t["annotations"]["title"].is_string(), "{}", t["name"]);
    }
    assert_eq!(tool("query")["annotations"]["readOnlyHint"], true);
    assert_eq!(tool("sync_start")["annotations"]["readOnlyHint"], false);
    assert_eq!(tool("sync_start")["annotations"]["openWorldHint"], true);
    // constrained inputs and enum outputs are in the schemas
    assert_eq!(tool("market_overview")["inputSchema"]["properties"]["top"]["maximum"], 100);
    let doctor = tool("doctor")["outputSchema"].to_string();
    assert!(doctor.contains("\"warn\"") && doctor.contains("\"limited\""), "{doctor}");

    // the instructions carry a live snapshot of the lake and the guards
    assert!(mcp.instructions.contains("stocks_day:"), "{}", mcp.instructions);
    assert!(mcp.instructions.contains("Downloads:"), "{}", mcp.instructions);
    // ... and what the data covers (US markets; crypto/forex global; proxies)
    assert!(mcp.instructions.contains("US markets only"), "{}", mcp.instructions);
    let guide = mcp.request("resources/read", json!({"uri": "massive://guide"}));
    let guide = guide["contents"][0]["text"].as_str().unwrap().to_string();
    assert!(guide.contains("## Coverage") && guide.contains("EWJ"), "{guide}");
    let (_, sc) = mcp.ok("list_remote_datasets", json!({}));
    assert!(sc["coverage"].as_str().unwrap().contains("US markets only"));
    let ds = sc["datasets"].as_array().unwrap();
    let stocks = ds.iter().find(|d| d["prefix"] == "us_stocks_sip/day_aggs_v1").unwrap();
    assert_eq!(
        (stocks["asset_class"].as_str(), stocks["market"].as_str()),
        (Some("stocks"), Some("us"))
    );
    assert!(ds.iter().any(|d| d["asset_class"] == "forex" && d["market"] == "global"));

    // prompts
    let prompts = mcp.request("prompts/list", json!({}))["prompts"].as_array().unwrap().clone();
    let names: Vec<&str> = prompts.iter().map(|p| p["name"].as_str().unwrap()).collect();
    assert_eq!(names.len(), 3, "{names:?}");
    for n in ["market_brief", "research_tickers", "data_health"] {
        assert!(names.contains(&n), "{names:?}");
    }
    let p = mcp.request(
        "prompts/get",
        json!({"name": "research_tickers", "arguments": {"tickers": "aapl, msft"}}),
    );
    let text = p["messages"][0]["content"]["text"].as_str().unwrap();
    assert!(text.contains(r#"["AAPL", "MSFT"]"#) && text.contains("analyze_tickers"), "{text}");

    // agent context resources
    assert_eq!(mcp.request("resources/list", json!({}))["resources"].as_array().unwrap().len(), 4);
    let tpl = mcp.request("resources/templates/list", json!({}));
    assert_eq!(tpl["resourceTemplates"][0]["uriTemplate"], "massive://table/{name}");
    let t = mcp.request("resources/read", json!({"uri": "massive://table/stocks_day"}));
    let t = t["contents"][0]["text"].as_str().unwrap();
    assert!(t.contains("## Columns") && t.contains("window_start") && t.contains("```csv"), "{t}");
    let a = mcp.request("resources/read", json!({"uri": "massive://access"}));
    assert!(a["contents"][0]["text"].as_str().unwrap().contains("Plan access"));
    let schema = mcp.request("resources/read", json!({"uri": "massive://schema"}));
    assert!(schema["contents"][0]["text"].as_str().unwrap().contains("stocks_day"));

    let (_, sc) = mcp.ok("list_datasets", json!({}));
    assert_eq!(sc["tables"][0]["name"], "stocks_day");
    assert_eq!(sc["tables"][0]["rows"], total);

    // query: CSV text for the agent, typed rows in structuredContent; MCP == CLI
    let sql = format!(
        "SELECT ticker, close FROM stocks_day WHERE ticker = 'AAPL' AND date = DATE '{}'",
        WEEK[2]
    );
    let (text, sc) = mcp.ok("query", json!({"sql": sql}));
    assert!(text.contains("ticker,close\nAAPL,"), "{text}");
    assert_eq!(sc["result"]["rows"][0]["close"].as_f64().unwrap(), aapl_close);

    // row cap from config cannot be lifted by the agent
    let (_, sc) =
        mcp.ok("query", json!({"sql": "SELECT ticker FROM stocks_day", "max_rows": 1_000_000}));
    assert_eq!(sc["result"]["row_count"], 200);
    assert_eq!(sc["result"]["truncated"], true);
    assert!(sc["next_steps"][0].as_str().unwrap().contains("export"), "{sc}");

    // summary over ALL rows
    let (_, sc) =
        mcp.ok("query", json!({"sql": "SELECT ticker, close FROM stocks_day", "summary": true}));
    assert_eq!(sc["result"]["rows"][0]["rows"], total);

    // get_bars with indicator specs == recomputation from the real closes
    let (_, sc) = mcp.ok(
        "get_bars",
        json!({"table": "stocks_day", "tickers": ["AAPL"], "from": WEEK[2],
               "indicators": [{"name": "sma", "params": {"period": 3}},
                              {"name": "bbands", "params": {"period": 3}, "outputs": ["upper"]}]}),
    );
    let first = &sc["result"]["rows"][0];
    let want = (closes[0] + closes[1] + closes[2]) / 3.0;
    assert!((first["sma_3"].as_f64().unwrap() - want).abs() < 1e-9, "{first}");
    assert!(first["bbands_upper_3"].as_f64().unwrap() >= first["sma_3"].as_f64().unwrap());

    let (_, sc) = mcp.ok(
        "get_bars",
        json!({"table": "stocks_day", "tickers": ["AAPL", "MSFT"], "summary": true,
               "indicators": [{"name": "rsi", "params": {"period": 3}}]}),
    );
    assert_eq!(sc["mode"], "summary");
    assert_eq!(sc["result"]["rows"].as_array().unwrap().len(), 2);

    let (_, sc) = mcp.ok("describe_table", json!({"table": "stocks_day", "sample_rows": 2}));
    assert_eq!(sc["sample"]["row_count"], 2);

    // market overview: gainers sorted down, losers up, all four lists filled
    let (text, sc) = mcp.ok("market_overview", json!({"date": WEEK[4], "top": 3}));
    assert_eq!(sc["date"], WEEK[4]);
    assert_eq!(sc["prev_date"], WEEK[3]);
    // a day without data is an error naming the nearest earlier day
    let (err, msg, _) = mcp.call("market_overview", json!({"date": "2026-11-22"}));
    assert!(err && msg.contains(WEEK[4]), "{msg}");
    for list in ["gainers", "losers", "most_active"] {
        assert_eq!(sc[list]["row_count"], 3, "{list}: {text}");
    }
    // a week of history is too little for relative volume: empty, and said so
    assert_eq!(sc["unusual_volume"]["row_count"], 0);
    assert!(sc["warnings"][0].as_str().unwrap().contains("10 earlier"), "{sc}");
    let pct = |l: &str, i: usize| sc[l]["rows"][i]["change_pct"].as_f64().unwrap();
    assert!(pct("gainers", 0) >= pct("gainers", 2) && pct("losers", 0) <= pct("losers", 2));
    assert!(pct("gainers", 2) > pct("losers", 2));

    // screen == the same condition in plain SQL
    let (_, sc) = mcp.ok(
        "screen",
        json!({"conditions": ["close > sma(close, 3)"], "date": WEEK[4],
               "min_price": 0, "min_volume": 0, "limit": 200}),
    );
    let want = env.int(&format!(
        "SELECT count(*) FROM (SELECT date, close,
             sma(close, 3) OVER (PARTITION BY ticker ORDER BY window_start) AS s FROM stocks_day)
         WHERE date = DATE '{}' AND close > s",
        WEEK[4]
    ));
    assert_eq!(sc["result"]["row_count"].as_i64().unwrap(), want.min(200));
    assert!(sc["sql"].as_str().unwrap().contains("sma(close, 3)"));
    // only a week of history: long indicators come with a warning
    let (_, sc) =
        mcp.ok("screen", json!({"conditions": ["close > sma(close, 50)"], "date": WEEK[4]}));
    assert_eq!(sc["result"]["row_count"], 0);
    assert!(sc["warnings"][0].as_str().unwrap().contains("history"), "{sc}");
    assert!(!sc["next_steps"].as_array().unwrap().is_empty());
    let (err, text, _) = mcp.call("screen", json!({"conditions": ["close > 1; DROP TABLE x"]}));
    assert!(err && text.contains("unexpected"), "{text}");

    // analyze_tickers: total return from the real closes; AAPL vs itself
    let (_, sc) =
        mcp.ok("analyze_tickers", json!({"tickers": ["AAPL", "MSFT"], "benchmark": "AAPL"}));
    let s0 = &sc["stats"][0];
    assert_eq!(s0["ticker"], "AAPL");
    assert_eq!(s0["bars"], 5);
    let want = closes[4] / closes[0] - 1.0;
    assert!((s0["total_return"].as_f64().unwrap() - want).abs() < 1e-12, "{s0}");
    assert!((s0["beta"].as_f64().unwrap() - 1.0).abs() < 1e-9);
    assert_eq!(sc["correlation"][0][0], 1.0);
    assert!(sc["correlation"][0][1].as_f64().unwrap().abs() <= 1.0);

    // health tools
    let (_, sc) = mcp.ok("verify_lake", json!({"deep": true}));
    assert_eq!(sc["ok"], true, "{sc}");
    assert_eq!(sc["days"], 5);
    assert_eq!(sc["rows"], total);
    let (_, sc) = mcp.ok("doctor", json!({}));
    assert!(["ok", "warn"].contains(&sc["status"].as_str().unwrap()), "{sc}");
    let checks = sc["checks"].as_array().unwrap();
    let status = |n: &str| checks.iter().find(|c| c["name"] == n).unwrap()["status"].clone();
    assert_eq!(status("flat files connection"), "ok");
    assert_eq!(status("lake"), "ok");
}

#[test]
#[ignore = "end-to-end: real Massive data; run with --ignored"]
fn agent_backfill_job_on_real_data() {
    let env = Env::new();
    env.sync("stocks_day", WEEK[0], WEEK[2]);
    let mut mcp = Mcp::start(env.cmd());
    let days = |mcp: &mut Mcp| {
        let (_, sc) =
            mcp.ok("query", json!({"sql": "SELECT count(DISTINCT date) AS n FROM stocks_day"}));
        sc["result"]["rows"][0]["n"].as_i64().unwrap()
    };
    assert_eq!(days(&mut mcp), 3);

    let (_, sc) = mcp.ok("find_gaps", json!({"to": WEEK[4]}));
    assert_eq!(sc["total_files_to_fetch"], 2);
    let (_, sc) =
        mcp.ok("sync_plan", json!({"dataset": "stocks_day", "from": WEEK[0], "to": WEEK[4]}));
    assert_eq!(sc["files_to_fetch"], 2);
    assert_eq!(sc["within_cap"], true);

    let (_, sc) = mcp.ok("backfill_start", json!({"to": WEEK[4]}));
    let job = sc["jobs"][0]["id"].as_str().expect("job started").to_string();
    let mut state = String::new();
    for _ in 0..600 {
        let (_, sc) = mcp.ok("sync_status", json!({"job_id": job}));
        state = sc["jobs"][0]["state"].as_str().unwrap().to_string();
        if state != "running" {
            break;
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    assert_eq!(state, "done");

    // the running server sees the new days without a restart
    assert_eq!(days(&mut mcp), 5);
    let (_, sc) = mcp.ok("find_gaps", json!({"to": WEEK[4]}));
    assert_eq!(sc["total_files_to_fetch"], 0);
    let (_, sc) =
        mcp.ok("sync_start", json!({"dataset": "stocks_day", "from": WEEK[0], "to": WEEK[4]}));
    assert_eq!(sc["up_to_date"], json!(["stocks_day"]));
}

/// Agent mistakes come back as tool errors and never take the server down.
/// Needs no market data or credentials: runs in CI too.
#[test]
fn agent_errors_are_tool_errors_not_crashes() {
    let dir = tempfile::tempdir().unwrap();
    let mut cmd = Command::new(BIN);
    cmd.env("MASSIVE_CONFIG", dir.path().join("config.toml"))
        .env("MASSIVE_DATA_DIR", dir.path())
        .env_remove("MASSIVE_S3_ACCESS_KEY")
        .env_remove("MASSIVE_S3_SECRET_KEY")
        .current_dir(dir.path());
    let mut mcp = Mcp::start(cmd);

    let cases = [
        (
            "get_bars",
            json!({"table": "stocks_day", "indicators": [{"name": "rsx"}]}),
            "did you mean",
        ),
        ("query", json!({"sql": "DROP TABLE x"}), "not supported"),
        ("query", json!({"sql": "SELECT * FROM no_such_table"}), "no_such_table"),
        ("describe_table", json!({"table": "x -- y"}), "unknown table"),
        (
            "compute_indicator",
            json!({"name": "alma", "inputs": {"values": [1, 2]}, "params": {"window": 1e15}}),
            "within",
        ),
        (
            "get_bars",
            json!({"table": "stocks_day", "indicators": [{"name": "rsi", "inputs": {"values": "(select 1)"}}]}),
            "not allowed",
        ),
        ("sync_start", json!({"dataset": "stocks_trades", "from": "2025-01-06"}), "tick data"),
        ("list_remote_datasets", json!({}), "access key"),
        ("market_overview", json!({}), "unknown table"),
        ("screen", json!({"conditions": ["rsi(close) < 30"]}), "unknown table"),
        ("analyze_tickers", json!({"tickers": ["AAPL"]}), "unknown table"),
    ];
    for (tool, args, expect) in cases {
        let (err, text, _) = mcp.call(tool, args.clone());
        assert!(err, "{tool}({args}) should be a tool error, got: {text}");
        assert!(
            text.to_lowercase().contains(&expect.to_lowercase()),
            "{tool}: `{text}` lacks `{expect}`"
        );
    }
    // a huge period inside raw SQL doesn't kill the server
    let (err, text, _) = mcp.call(
        "query",
        json!({"sql": "SELECT alma(x, 1e15) OVER (ORDER BY x) FROM (VALUES (1.0), (2.0)) t(x)"}),
    );
    assert!(!err, "{text}");
    // indicator tools work without any data
    let (_, sc) = mcp.ok(
        "compute_indicator",
        json!({"name": "sma", "inputs": {"values": [1, 2, 3, 4]}, "params": {"period": 2}}),
    );
    assert_eq!(sc["outputs"]["value"], json!([null, 1.5, 2.5, 3.5]));
    let (_, sc) = mcp.ok("describe_indicator", json!({"name": "macd"}));
    assert_eq!(sc["outputs"], json!(["macd", "signal", "histogram"]));
    mcp.ok("query", json!({"sql": "SELECT 1 AS ok"}));
}
