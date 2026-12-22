#!/bin/bash
set -euo pipefail

cd "$(dirname "$0")/.."

# The base image has no GitHub CLI. Install it to make the forwarded port public.
GH_VERSION="2.87.3"
GH_DIR="/tmp/gh_${GH_VERSION}_linux_amd64"
if ! command -v gh >/dev/null 2>&1; then
  if [ ! -x "$GH_DIR/bin/gh" ]; then
    curl -fsSL "https://github.com/cli/cli/releases/download/v${GH_VERSION}/gh_${GH_VERSION}_linux_amd64.tar.gz" | tar -xz -C /tmp
  fi
  export PATH="$GH_DIR/bin:$PATH"
fi

docker build -t openwebrx-demo:local .
docker rm -f openwebrx-demo >/dev/null 2>&1 || true
docker run -d \
  --name openwebrx-demo \
  --restart unless-stopped \
  -e PORT=8073 \
  -p 8073:8073 \
  openwebrx-demo:local

# Wait for OpenWebRX to answer on the local port before sharing it.
for _ in $(seq 1 20); do
  if curl -fsS -m 5 -o /dev/null http://127.0.0.1:8073/; then
    break
  fi
  sleep 2
done

# GitHub resets a forwarded port to private on each start, so set it each time.
if [ -n "${CODESPACE_NAME:-}" ]; then
  for _ in $(seq 1 20); do
    if GH_PROMPT_DISABLED=1 timeout 25 gh codespace ports visibility 8073:public -c "$CODESPACE_NAME"; then
      break
    fi
    sleep 3
  done || true
fi
