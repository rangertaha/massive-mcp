# Configure

You need a [Massive](https://massive.com) account. Your keys are on the
[dashboard keys page](https://massive.com/dashboard/keys):

- **API key** — for the REST API.
- **Flat Files (S3)** — an *Access Key ID* and a *Secret Access Key*
  (the secret is the same value as your API key).

The first run creates a commented config file. Store your keys there:

```sh
massive config set --user s3_access_key  YOUR_ACCESS_KEY_ID
massive config set --user s3_secret_key  YOUR_SECRET_ACCESS_KEY
massive config set --user api_key        YOUR_API_KEY
massive config show        # effective settings, secrets masked
```

Or use environment variables instead: `MASSIVE_S3_ACCESS_KEY`,
`MASSIVE_S3_SECRET_KEY`, `MASSIVE_API_KEY`.

## Where things live

| | Linux | macOS | Windows |
|---|---|---|---|
| User config | `~/.config/massive/config.toml` | `~/Library/Application Support/massive/config.toml` | `%APPDATA%\massive\config.toml` |
| Data (the lake) | `~/.local/share/massive` | `~/Library/Application Support/massive` | `%LOCALAPPDATA%\massive` |

Move the lake anywhere — e.g. a large or external disk — with
[`massive storage move`](../guide/storage.md).

## Layered configuration

Settings are layered; each layer overrides only the keys it sets:

1. built-in defaults
2. user config (above)
3. `./massive.toml` in the current directory — create with `massive config init`
4. environment variables

`MASSIVE_CONFIG=<file>` replaces layers 2 and 3. A relative `data_dir` is
resolved against the directory of the file that sets it. Setting a key to an
empty value (`massive config set download.s3_jobs ""`) removes it again.

All keys are listed in the [configuration reference](../guide/configuration.md).

## What your plan includes

Massive plans differ in history depth and in access to trades and quotes.
Requests outside your plan fail with HTTP 403 ("You are not entitled to this
data"). `massive sync --dry-run` lists what exists; the download reports which
days were refused.
