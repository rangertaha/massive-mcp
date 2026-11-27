#!/usr/bin/env bash
# End-to-end tests against real Massive data, using your credentials.
#
#   git clone https://github.com/rangertaha/massive-mcp && cd massive-mcp
#   massive config set --user s3_access_key <ACCESS_KEY_ID>      # or export
#   massive config set --user s3_secret_key <SECRET_ACCESS_KEY>  # MASSIVE_S3_*
#   scripts/e2e.sh                 # all end-to-end tests
#   scripts/e2e.sh minute          # only tests whose name contains "minute"
#
# Each test uses a temporary lake; your real lake and config are not modified.
# Downloads roughly 100 MB (a week of daily bars, one minute-bar day, one
# crypto-trades day).
set -euo pipefail
cd "$(dirname "$0")/.."

cargo build -q -p massive-cli
if ! { target/debug/massive config show 2>/dev/null | grep -q '^s3_access_key' || [ -n "${MASSIVE_S3_ACCESS_KEY:-}" ]; }; then
  echo "No Massive Flat Files credentials configured. Set them with:" >&2
  echo "  massive config set --user s3_access_key <ACCESS_KEY_ID>" >&2
  echo "  massive config set --user s3_secret_key <SECRET_ACCESS_KEY>" >&2
  exit 1
fi

exec cargo test -p massive-cli --tests -- --ignored --test-threads 2 "$@"
