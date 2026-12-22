#!/usr/bin/env python3
"""Small synthetic rtl_tcp server for demoing OpenWebRX without radio hardware.

It speaks enough of the rtl_tcp protocol for OpenWebRX's rtl_tcp connector:
a 12-byte "RTL0" header, then a continuous stream of unsigned 8-bit I/Q
samples. A few generated stations (FM, AM, narrowband FM and a CW carrier)
sit around 100 MHz.

All station and audio frequencies are multiples of 20 Hz. The deterministic
signal therefore repeats after rate / gcd(rate, 20) samples. We build one
second of the signal, add a few seconds of noise and convert it to 8-bit I/Q
bytes once per sample rate. The stream loop then only sends precomputed
slices. This keeps CPU use low enough for small cloud hosts.
"""

import argparse
import math
import socket
import struct
import threading
import time

import numpy as np


FREQUENCY_GRANULARITY_HZ = 20
CACHE_SECONDS = 2
CHUNK_BYTES = 16384
NOISE_SIGMA = 1.7


def build_default_stations():
    return [
        {
            "kind": "fm",
            "offset": -20_000.0,
            "amplitude": 32.0,
            "tones": [(440.0, 35_000.0), (660.0, 12_000.0)],
        },
        {
            "kind": "am",
            "offset": 60_000.0,
            "amplitude": 20.0,
            "tones": [(1000.0, 0.7), (400.0, 0.25)],
        },
        {
            "kind": "am",
            "offset": 78_000.0,
            "amplitude": 8.0,
            "tones": [(600.0, 0.8)],
        },
        {
            "kind": "fm",
            "offset": 100_000.0,
            "amplitude": 14.0,
            "tones": [(800.0, 3_000.0)],
        },
        {
            "kind": "cw",
            "offset": 116_000.0,
            "amplitude": 16.0,
            "tones": [],
        },
    ]


def build_signal_cycle(sample_rate, stations):
    """Return one second of the noise-free complex baseband."""
    rate = int(round(sample_rate))
    period = rate // math.gcd(rate, FREQUENCY_GRANULARITY_HZ)
    t = np.arange(period, dtype=np.float64) / sample_rate
    w = 2.0 * np.pi * t
    iq = np.zeros(period, dtype=np.complex128)

    for station in stations:
        if abs(station["offset"]) >= sample_rate / 2.0:
            continue
        carrier_phase = w * station["offset"]
        amp = station["amplitude"]
        kind = station["kind"]
        tones = station["tones"]

        if kind == "cw":
            iq += amp * np.exp(1j * carrier_phase)
        elif kind == "am":
            envelope = np.ones(period, dtype=np.float64)
            for index, (audio_hz, depth) in enumerate(tones):
                envelope += depth * np.sin(w * audio_hz + 0.7 * index)
            iq += amp * envelope * np.exp(1j * carrier_phase)
        else:
            phase = carrier_phase.copy()
            for index, (audio_hz, deviation_hz) in enumerate(tones):
                beta = deviation_hz / audio_hz
                phase += beta * np.sin(w * audio_hz + 0.4 * index)
            iq += amp * np.exp(1j * phase)

    repeats = max(1, rate // period)
    return np.tile(iq, repeats).astype(np.complex64)


def build_payload(sample_rate, stations):
    """Precompute several seconds of 8-bit I/Q bytes for one sample rate."""
    signal = build_signal_cycle(sample_rate, stations)
    rng = np.random.default_rng(20261222)
    blocks = []
    for _ in range(CACHE_SECONDS):
        noise = NOISE_SIGMA * (
            rng.standard_normal(len(signal)) + 1j * rng.standard_normal(len(signal))
        ).astype(np.complex64)
        iq = signal + noise
        payload = np.empty(len(signal) * 2, dtype=np.uint8)
        payload[0::2] = np.clip(128.0 + iq.real, 0.0, 255.0).astype(np.uint8)
        payload[1::2] = np.clip(128.0 + iq.imag, 0.0, 255.0).astype(np.uint8)
        blocks.append(payload)
    return np.concatenate(blocks).tobytes()


def command_reader(conn, state, stop_event):
    buf = b""
    try:
        while not stop_event.is_set():
            chunk = conn.recv(4096)
            if not chunk:
                break
            buf += chunk
            while len(buf) >= 5:
                command = buf[0]
                param = struct.unpack(">I", buf[1:5])[0]
                buf = buf[5:]
                if command == 0x02 and 225_001 <= param <= 3_200_000:
                    state["sample_rate"] = float(param)
        print("rtl_tcp client disconnected", flush=True)
    except OSError:
        pass
    finally:
        stop_event.set()
        try:
            conn.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


def stream_samples(conn, state, stop_event, stations):
    cached_rate = None
    payload = b""
    offset = 0
    next_deadline = time.monotonic()

    while not stop_event.is_set():
        rate = state["sample_rate"]
        if rate != cached_rate:
            cached_rate = rate
            payload = build_payload(rate, stations)
            offset = 0
            next_deadline = time.monotonic()
            print(
                f"generating for {rate:.0f} S/s, payload {len(payload)} bytes",
                flush=True,
            )

        chunk = payload[offset : offset + CHUNK_BYTES]
        if len(chunk) < CHUNK_BYTES:
            chunk += payload[: CHUNK_BYTES - len(chunk)]
        offset = (offset + CHUNK_BYTES) % len(payload)

        try:
            conn.sendall(chunk)
        except OSError:
            break

        next_deadline += (CHUNK_BYTES / 2) / rate
        delay = next_deadline - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        elif delay < -0.5:
            next_deadline = time.monotonic()


def serve_client(conn, default_rate, stations):
    conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    state = {"sample_rate": float(default_rate)}
    stop_event = threading.Event()
    reader = threading.Thread(
        target=command_reader, args=(conn, state, stop_event), daemon=True
    )
    reader.start()

    # Magic, R820T tuner type, 29 gain steps (big-endian, like rtl_tcp).
    conn.sendall(b"RTL0" + struct.pack(">II", 5, 29))
    stream_samples(conn, state, stop_event, stations)

    stop_event.set()
    try:
        conn.close()
    except OSError:
        pass


def main():
    parser = argparse.ArgumentParser(
        description="Synthetic rtl_tcp server for OpenWebRX demos"
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=1234)
    parser.add_argument("--rate", type=int, default=256_000)
    args = parser.parse_args()

    stations = build_default_stations()
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((args.host, args.port))
    server.listen(4)
    print(
        f"synthetic rtl_tcp server listening on {args.host}:{args.port} "
        f"at {args.rate} S/s",
        flush=True,
    )

    try:
        while True:
            conn, addr = server.accept()
            print(f"rtl_tcp client connected from {addr[0]}:{addr[1]}", flush=True)
            try:
                serve_client(conn, args.rate, stations)
            except Exception as exc:  # keep serving future connections
                print(f"rtl_tcp client ended with error: {exc}", flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        server.close()


if __name__ == "__main__":
    main()
