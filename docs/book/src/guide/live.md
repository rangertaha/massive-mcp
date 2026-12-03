# Live feeds

`massive live` connects to Massive's WebSocket feeds and writes what arrives
into the same tables the flat files fill, so today's data is queryable like
any other day.

| Feed | Subscription | Table | Day boundary |
|---|---|---|---|
| `stocks_minute` | `AM.*` | `stocks_minute` | US/Eastern trading day |
| `crypto_minute` | `XA.*` | `crypto_minute` | UTC day |
| `forex_minute` | `CA.*` | `forex_minute` | UTC day |
| `indices_values` | `V.*` (≈3,000 values/s) | `us_indices_values` | US/Eastern trading day |

```sh
massive live feeds                 # feeds, and real-time vs delayed for your plan
massive live run                   # ingest until Ctrl-C (writes buffered rows on exit)
massive live run --feed crypto_minute --flush-secs 60
massive live status                # per feed: connected, rows written/buffered, errors
```

## How it writes

- Rows are buffered and written every `live.flush_secs` (default 900 s), or
  sooner when `live.max_buffer_rows` are waiting, as extra Parquet part files
  of the day. With a bucket (`storage.url`) they are uploaded and committed
  like any sync; queries see them after the write.
- Live data only fills days without a flat file. When the next day's flat
  file arrives (`massive backfill`), it replaces the day: the complete record,
  with `transactions` and any minutes missed during reconnects, wins.
- Disconnects reconnect automatically with backoff. Only one consumer can run
  per data dir.

## Run it as a service (systemd)

```sh
massive live install-service       # writes ~/.config/systemd/user/massive-live.service, enables and starts it
massive live status
journalctl --user -u massive-live -f
massive live uninstall-service
```

User services stop when you log out unless lingering is enabled:

```sh
loginctl enable-linger $USER       # keep running without a login session, start at boot
```

`systemctl --user stop massive-live` writes buffered rows before exiting
(up to 3 minutes).

## Configuration

```toml
[live]
feeds = ["stocks_minute", "crypto_minute", "forex_minute", "indices_values"]
flush_secs = 900
max_buffer_rows = 2000000
delayed = ["stocks", "indices"]     # markets your plan only has 15-minute delayed access to
# realtime_url = "wss://socket.massive.com"
# delayed_url = "wss://delayed.massive.com"
```

If a feed reports "You don't have access real-time data", add its market to
`live.delayed`. Agents can start, stop and inspect the consumer with the MCP
tools `live_start`, `live_stop` and `live_status` (`mcp.allow_live`).
