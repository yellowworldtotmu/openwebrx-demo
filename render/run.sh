#!/bin/bash

# Run OpenWebRX and the synthetic rtl_tcp source in one container.
# OpenWebRX normally listens on 8073; Render provides the port in PORT.
set -euo pipefail

cd /opt/openwebrx
mkdir -p /etc/openwebrx/openwebrx.conf.d /var/lib/openwebrx /tmp/openwebrx

port="${PORT:-8073}"
if ! [[ "$port" =~ ^[0-9]+$ ]]; then
  echo "Invalid PORT value: $port" >&2
  exit 1
fi

cat > /etc/openwebrx/openwebrx.conf.d/10-port.conf <<EOF
[web]
port = $port
EOF

if [[ ! -f /etc/openwebrx/openwebrx.conf.d/20-temporary-directory.conf ]]; then
  cat > /etc/openwebrx/openwebrx.conf.d/20-temporary-directory.conf <<EOF
[core]
temporary_directory = /tmp/openwebrx
EOF
fi

if [[ ! -f /etc/openwebrx/bands.json ]]; then
  cp bands.json /etc/openwebrx/
fi
if [[ ! -f /etc/openwebrx/openwebrx.conf ]]; then
  cp openwebrx.conf /etc/openwebrx/
fi

# The container filesystem is ephemeral on Render's free plan. Seed the demo
# settings on each start so the SDR profiles are always available.
if [[ ! -f /var/lib/openwebrx/settings.json ]]; then
  cp /opt/demo/settings.sim.json /var/lib/openwebrx/settings.json
  chmod 600 /var/lib/openwebrx/settings.json
fi

if [[ -n "${OPENWEBRX_ADMIN_USER:-}" && -n "${OPENWEBRX_ADMIN_PASSWORD:-}" ]]; then
  if ! python3 openwebrx.py admin --silent hasuser "${OPENWEBRX_ADMIN_USER}"; then
    OWRX_PASSWORD="${OPENWEBRX_ADMIN_PASSWORD}" python3 openwebrx.py admin --noninteractive adduser "${OPENWEBRX_ADMIN_USER}"
  fi
fi

python3 -u /opt/demo/rtl_tcp_sim.py --host 127.0.0.1 --port 1234 --rate 256000 &
sim_pid=$!

python3 openwebrx.py "$@" &
receiver_pid=$!

shutdown() {
  kill -TERM "$receiver_pid" "$sim_pid" 2>/dev/null || true
}
trap shutdown SIGTERM SIGINT

# If either process exits, stop the other and let s6 restart the container.
status=0
wait -n "$receiver_pid" "$sim_pid" || status=$?
shutdown
wait || true
exit "$status"
