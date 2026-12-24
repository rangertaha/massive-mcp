# massive

Download market data from [Massive](https://massive.com) (formerly
Polygon.io) into a local Parquet lake, and analyze it with fast SQL and 307
technical indicators — from the command line, from Rust, or from AI agents
over MCP.

**[Documentation](https://rangertaha.github.io/massive-mcp/)** ·
[Releases](https://github.com/rangertaha/massive-mcp/releases)

- Stocks, options, futures, indices, crypto and forex: daily and minute
  bars, trades and quotes
- News articles, and ticker names, types and exchanges
- Streamed straight to Parquet, resumable, parallel; backfill fills any gaps
- SQL with [DataFusion](https://datafusion.apache.org) plus 307 indicators
  (RSI, MACD, Bollinger, candlestick patterns, …)
- SQL functions for statistics, tests, matrices and eigenvalues, calculus,
  probability, option pricing, 3D, text and sentiment
- Train, save and run models: linear, boosted trees, neural network, k-means
- Polars and Python: any query as a DataFrame
- MCP server for Claude and other agents
- One binary for Linux, macOS and Windows

## Install

Set `VERSION` to the [latest release](https://github.com/rangertaha/massive-mcp/releases).

**Linux** (x86_64 or ARM64):

```sh
VERSION=0.0.4
NAME=massive-$VERSION-$(uname -m)-unknown-linux-gnu
curl -sSL https://github.com/rangertaha/massive-mcp/releases/download/v$VERSION/$NAME.tar.gz | tar xz
mkdir -p ~/.local/bin && mv $NAME/massive ~/.local/bin/ && rm -rf $NAME
massive --version
```

If `massive` isn't found, add `~/.local/bin` to your PATH:
`echo 'export PATH="$HOME/.local/bin:$PATH"' >> ~/.bashrc` and open a new terminal.

**Windows** (PowerShell):

```powershell
$Version = "0.0.4"
$Name = "massive-$Version-x86_64-pc-windows-msvc"
$Dir = "$env:LOCALAPPDATA\Programs\massive"
Invoke-WebRequest "https://github.com/rangertaha/massive-mcp/releases/download/v$Version/$Name.zip" -OutFile "$env:TEMP\$Name.zip"
Expand-Archive "$env:TEMP\$Name.zip" "$env:TEMP" -Force
New-Item -ItemType Directory -Force $Dir | Out-Null
Copy-Item "$env:TEMP\$Name\massive.exe" $Dir -Force
$Path = [Environment]::GetEnvironmentVariable("Path", "User")
if ($Path -notlike "*$Dir*") { [Environment]::SetEnvironmentVariable("Path", "$Path;$Dir", "User") }
```

Open a new terminal, then run `massive --version`.

**macOS** and others: download from
[Releases](https://github.com/rangertaha/massive-mcp/releases), or build from
source with Rust 1.95+:

```sh
cargo install --git https://github.com/rangertaha/massive-mcp massive-cli
```

## Quick start

Add your keys from the [Massive dashboard](https://massive.com/dashboard/keys):

```sh
massive config set --user s3_access_key YOUR_ACCESS_KEY_ID
massive config set --user s3_secret_key YOUR_SECRET_ACCESS_KEY
massive config set --user api_key       YOUR_API_KEY
```

Check the setup, and see which datasets your plan includes:

```sh
massive doctor --access
```

Download data and query it:

```sh
massive sync stocks_day --from 2025-01-01
massive bars AAPL MSFT -i "rsi(close,14)" -i "bbands(close,20)"
massive query "SELECT ticker, close FROM stocks_day
               WHERE date = DATE '2025-06-02' ORDER BY volume DESC LIMIT 5"
massive backfill            # keep every table up to date
```

Market views and analysis:

```sh
massive market                                   # gainers, losers, most active
massive screen "rsi(close,14) < 30" "close > sma(close,200)"
massive analyze AAPL MSFT NVDA --from 2025-01-01 # return, risk, beta, correlation
massive verify --deep                            # check the lake's integrity
massive prune --keep 730 --dry-run               # free space: keep two years
```

Connect an AI agent:

```sh
claude mcp add massive -- massive mcp
```

## Learn more

| | |
|---|---|
| [Using the CLI](https://rangertaha.github.io/massive-mcp/guide/cli.html) | Recipes: history, daily updates, screens, exports |
| [Indicators](https://rangertaha.github.io/massive-mcp/guide/indicators.html) | Using indicators in SQL; [full catalog](https://rangertaha.github.io/massive-mcp/reference/indicator-catalog.html) |
| [MCP server](https://rangertaha.github.io/massive-mcp/mcp/setup.html) | Setup, tools, agent tips |
| [Rust library](https://rangertaha.github.io/massive-mcp/library/overview.html) | Use the crates in your own code |
| [Configuration](https://rangertaha.github.io/massive-mcp/guide/configuration.html) | Every setting |
| [Development](https://rangertaha.github.io/massive-mcp/development/building.html) | Building, releasing, adding indicators |

## License

[GPL-3.0-or-later](LICENSE)
