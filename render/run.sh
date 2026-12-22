#!/bin/bash

# Run OpenWebRX, the synthetic rtl_tcp source (which also hosts the
# microphone WebSocket bridge) and the public gateway in one container.
# The host provides the public port in PORT. The gateway owns PORT: /mic,
# /api/mic/ and /ws/mic are served by the microphone page/bridge, and all
# other paths pass through to OpenWebRX on a private local port.
set -euo pipefail

cd /opt/openwebrx
mkdir -p /etc/openwebrx/openwebrx.conf.d /var/lib/openwebrx /tmp/openwebrx

port="${PORT:-8080}"
if ! [[ "$port" =~ ^[0-9]+$ ]] || (( port < 1 || port > 65535 )); then
  echo "Invalid PORT value: $port" >&2
  exit 1
fi

openwebrx_port=18073
rtl_tcp_port=1234
mic_port=1235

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
# settings and the 198 kHz bookmark on each start. A demo settings file
# from the old 100.036 MHz version is upgraded automatically.
python3 - <<'PY'
import json
import os
import shutil

DATA = "/var/lib/openwebrx"
SETTINGS = os.path.join(DATA, "settings.json")
BOOKMARKS = os.path.join(DATA, "bookmarks.json")


def read_json(path, default):
    try:
        with open(path, "r", encoding="utf-8") as handle:
            return json.load(handle)
    except (OSError, ValueError):
        return default


current = read_json(SETTINGS, None)
replace_settings = current is None
if isinstance(current, dict):
    sim = current.get("sdrs", {}).get("sim", {})
    profile = sim.get("profiles", {}).get("mic", {}) if isinstance(sim, dict) else {}
    if (
        isinstance(sim, dict)
        and sim.get("type") == "rtl_tcp"
        and sim.get("remote") == "localhost:1234"
        and (
            not isinstance(profile, dict)
            or not profile
            or profile.get("center_freq") != 198000
            or profile.get("start_freq") != 198000
            or profile.get("samp_rate") != 250000
            or profile.get("start_mod") != "am"
        )
    ):
        replace_settings = True
if replace_settings:
    shutil.copyfile("/opt/demo/settings.sim.json", SETTINGS)
os.chmod(SETTINGS, 0o600)

wanted = read_json("/opt/demo/bookmarks.json", [])
bookmarks = read_json(BOOKMARKS, [])
if not isinstance(bookmarks, list):
    bookmarks = []
changed = not os.path.exists(BOOKMARKS)
for entry in wanted:
    present = any(
        isinstance(item, dict)
        and item.get("frequency") == entry.get("frequency")
        and item.get("modulation") == entry.get("modulation")
        for item in bookmarks
    )
    if not present:
        bookmarks.append(entry)
        changed = True
if changed:
    with open(BOOKMARKS, "w", encoding="utf-8") as handle:
        json.dump(bookmarks, handle, indent=2)
        handle.write("\n")
os.chmod(BOOKMARKS, 0o644)
PY

if [[ -n "${OPENWEBRX_ADMIN_USER:-}" && -n "${OPENWEBRX_ADMIN_PASSWORD:-}" ]]; then
  if ! python3 openwebrx.py admin --silent hasuser "${OPENWEBRX_ADMIN_USER}"; then
    OWRX_PASSWORD="${OPENWEBRX_ADMIN_PASSWORD}" python3 openwebrx.py admin --noninteractive adduser "${OPENWEBRX_ADMIN_USER}"
  fi
fi

# One process: rtl_tcp I/Q output on rtl_tcp_port and the microphone
# WebSocket bridge on mic_port. It outputs 8-bit unsigned I/Q at 250 kS/s
# with the carrier at 198 kHz (0.198 MHz) plus a weak white noise floor.
MIC_PASSWORD="${MIC_PASSWORD:-}" python3 -u /opt/demo/rtl_tcp_sim.py \
  --host 127.0.0.1 --port "$rtl_tcp_port" --rate 250000 --center 198000 \
  --mic-host 127.0.0.1 --mic-port "$mic_port" &
sim_pid=$!

python3 openwebrx.py "$@" &
receiver_pid=$!

HOST=0.0.0.0 \
PORT="$port" \
OPENWEBRX_HOST=127.0.0.1 \
OPENWEBRX_PORT="$openwebrx_port" \
MIC_HOST=127.0.0.1 \
MIC_PORT="$mic_port" \
python3 -u /opt/demo/mic/mic_service.py &
gateway_pid=$!

shutdown() {
  kill -TERM "$gateway_pid" "$receiver_pid" "$sim_pid" 2>/dev/null || true
}
trap shutdown SIGTERM SIGINT

# If any process exits, stop the others and exit the container.
status=0
wait -n "$receiver_pid" "$sim_pid" "$gateway_pid" || status=$?
shutdown
wait || true
exit "$status"
