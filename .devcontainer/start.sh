#!/bin/bash
set -euo pipefail

cd "$(dirname "$0")/.."

docker build -t openwebrx-demo:local .
docker rm -f openwebrx-demo >/dev/null 2>&1 || true
docker run -d \
  --name openwebrx-demo \
  --restart unless-stopped \
  -e PORT=8073 \
  -p 8073:8073 \
  openwebrx-demo:local

# Make the forwarded port public so visitors do not need a GitHub login.
# devcontainer.json asks for this too; this is a fallback for older clients.
if command -v gh >/dev/null 2>&1 && [ -n "${CODESPACE_NAME:-}" ]; then
  for _ in 1 2 3 4 5; do
    gh codespace ports visibility 8073:public -c "$CODESPACE_NAME" && break
    sleep 2
  done || true
fi
