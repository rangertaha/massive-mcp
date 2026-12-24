# Configuration reference

Set keys with `massive config set [--user|--local] <key> <value>`; an empty
value removes the key. `massive config show` prints the effective
configuration (secrets masked) and the files it came from.

| Key | Default | Description |
|---|---|---|
| `api_key` | — | Massive REST API key (`MASSIVE_API_KEY`) |
| `s3_access_key` | — | Flat Files Access Key ID (`MASSIVE_S3_ACCESS_KEY`) |
| `s3_secret_key` | — | Flat Files Secret Access Key (`MASSIVE_S3_SECRET_KEY`) |
| `s3_endpoint` | `https://files.massive.com` | Flat Files endpoint, or `file:///path/to/mirror` to read the same `<prefix>/YYYY/MM/YYYY-MM-DD.csv.gz` layout from a local directory (no keys needed) |
| `s3_bucket` | `flatfiles` | Flat Files bucket |
| `rest_base_url` | `https://api.massive.com` | REST API base URL |
| `data_dir` | platform data dir | Lake location (`MASSIVE_DATA_DIR`); must exist if set |
| `storage.url` | empty | Keep the lake in a bucket: `gs://…`, `s3://…`, `az://…` (`MASSIVE_STORAGE_URL`); see [Storage](storage.md#cloud-storage-gcs-s3-azure) |
| `storage.options.*` | none | object_store options, e.g. `google_service_account`, `aws_region`, `aws_endpoint` |
| `download.s3_jobs` | `8` | Files downloaded at once |
| `download.convert_jobs` | `0` (= CPU count) | CPU slots for parsing |
| `download.rest_rps` | `5.0` | REST requests per second |
| `download.retries` | `5` | Consecutive failures before a file gives up |
| `query.memory_limit_mb` | `4096` | DataFusion memory pool (0 = unbounded) |
| `storage.cache_mb` | `4096` | Disk cache for a bucket lake's small files and footers, in MiB (0 = off) |
| `query.timeout_secs` | `60` | Query timeout (exports get 10×) |
| `query.max_rows` | `200` | Max rows an MCP tool returns inline |
| `mcp.allow_sync` | `true` | Let agents start downloads |
| `mcp.max_sync_gb` | `50` | Download cap for agents, across running jobs |
| `mcp.sync_allowlist` | `[]` (all) | Datasets agents may download |
| `mcp.allow_tick_data` | `false` | Let agents download trades/quotes (GBs per day) |

Example `config.toml`:

```toml
s3_access_key = "…"
s3_secret_key = "…"
api_key = "…"
data_dir = "/mnt/external/massive"

[download]
s3_jobs = 16

[mcp]
max_sync_gb = 10
sync_allowlist = ["stocks_day", "stocks_minute"]
```
