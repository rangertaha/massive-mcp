# MCP setup

`massive mcp` runs a [Model Context Protocol](https://modelcontextprotocol.io)
server on stdio. It uses the same config and lake as the CLI.

## Claude Code

```sh
claude mcp add massive -- massive mcp
```

## Claude Desktop and other clients

Add to the client's MCP config (for Claude Desktop: `claude_desktop_config.json`):

```json
{
  "mcpServers": {
    "massive": {
      "command": "massive",
      "args": ["mcp"]
    }
  }
}
```

Use the full path to the binary if it isn't on the client's `PATH`. To use a
lake or keys other than your user config, add an `env` block
(`MASSIVE_DATA_DIR`, `MASSIVE_CONFIG`, …).

## What agents may do

Queries are always read-only. Downloads are controlled by config:

| Setting | Default | Effect |
|---|---|---|
| `mcp.allow_sync` | `true` | Agents may start downloads at all |
| `mcp.max_sync_gb` | `50` | Total download cap, counting running jobs |
| `mcp.sync_allowlist` | all | Restrict which datasets agents may fetch |
| `mcp.allow_tick_data` | `false` | Trades/quotes (GBs per day) need explicit opt-in |
| `query.max_rows` | `200` | Rows returned inline per call (agents can ask for fewer, not more) |

To make the server strictly read-only: `massive config set mcp.allow_sync false`.
