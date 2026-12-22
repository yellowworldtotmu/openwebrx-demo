#!/bin/bash

# Run OpenWebRX, the synthetic rtl_tcp source and the microphone gateway in
# one container. The host provides the public port in PORT. The gateway owns
# PORT: /mic, /api/mic/ and /ws/mic are handled by the microphone service,
# and all other paths pass through to OpenWebRX on a private local port.
set -euo pipefail

cd /opt/openwebrx
mkdir -p /etc/openwebrx/openwebrx.conf.d /var/lib/openwebrx /tmp/openwebrx

port="${PORT:-8080}"
if ! [[ "$port" =~ ^[0-9]+$ ]] || (( port < 1 || port > 65535 )); then
  echo "Invalid PORT value: $port" >&2
  exit 1
fi

openwebrx_port=18073

cat > /etc/openwebrx/openwebrx.conf.d/10-port.conf <<EOF
[web]
port = $openwebrx_port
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

# The container filesystem is ephemeral on free hosts. Seed the demo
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

python3 -u /opt/demo/rtl_tcp_sim.py --host 127.0.0.1 --port 1234 --rate 200000 --mic-ring /tmp/openwebrx/mic_ring.bin &
sim_pid=$!

python3 openwebrx.py "$@" &
receiver_pid=$!

HOST=0.0.0.0 \
PORT="$port" \
OPENWEBRX_HOST=127.0.0.1 \
OPENWEBRX_PORT="$openwebrx_port" \
MIC_RING_PATH=/tmp/openwebrx/mic_ring.bin \
MIC_PASSWORD="${MIC_PASSWORD:-}" \
python3 -u /opt/demo/mic/mic_service.py &
mic_pid=$!

shutdown() {
  kill -TERM "$mic_pid" "$receiver_pid" "$sim_pid" 2>/dev/null || true
}
trap shutdown SIGTERM SIGINT

# If any process exits, stop the others and exit the container.
status=0
wait -n "$receiver_pid" "$sim_pid" "$mic_pid" || status=$?
shutdown
wait || true
exit "$status"
