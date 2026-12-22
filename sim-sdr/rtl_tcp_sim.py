#!/usr/bin/env python3
"""Small synthetic rtl_tcp server for demoing OpenWebRX without radio hardware.

It speaks enough of the rtl_tcp protocol for OpenWebRX's rtl_tcp connector:
a 12-byte "RTL0" header, then a continuous stream of unsigned 8-bit I/Q
samples. A few generated stations (FM, AM, narrowband FM and a CW carrier)
sit around 100 MHz. A reserved slot at +36 kHz (100.036 MHz) carries live
microphone audio when the microphone service publishes it.

All station and audio frequencies are multiples of 20 Hz. The deterministic
signal therefore repeats after rate / gcd(rate, 20) samples. We build two
seconds of the signal plus noise once per sample rate. Without a live
microphone the stream loop only sends precomputed 8-bit I/Q slices. With a
live speaker it mixes the voice into each 40 ms chunk before sending.
"""

import argparse
import math
import mmap
import os
import socket
import struct
import threading
import time

import numpy as np


FREQUENCY_GRANULARITY_HZ = 20
CACHE_SECONDS = 2
# 16,000 bytes = 8,000 complex samples = 40 ms at 200 kS/s. This also matches
# exactly 640 audio samples at 16 kHz, the microphone stream rate.
CHUNK_BYTES = 16000
CHUNK_SAMPLES = CHUNK_BYTES // 2
LIVE_RATE = 200_000.0
NOISE_SIGMA = 1.7

MIC_OFFSET = 36_000.0
MIC_AMPLITUDE = 22.0
MIC_AM_DEPTH = 0.8
MIC_SAMPLE_RATE = 16000
MIC_FRAME_SAMPLES = 640
MIC_RING_FRAMES = 250
MIC_FRAME_BYTES = MIC_FRAME_SAMPLES * 2
MIC_HEADER_SIZE = 64
MIC_HEADER = struct.Struct("<8sIIIIQII")
MIC_MAGIC = b"OWRXMIC1"
MIC_RING_SIZE = MIC_HEADER_SIZE + MIC_RING_FRAMES * MIC_FRAME_BYTES
DEFAULT_MIC_RING = "/tmp/openwebrx/mic_ring.bin"

# Jitter buffer, counted in 40 ms frames.
MIC_TARGET_FRAMES = 8  # start 320 ms behind the newest frame
MIC_MAX_FRAMES = 20  # drop back to the target above 800 ms
MIC_UNDERRUN_HOLD = 8  # reuse the last frame for 320 ms, then silence
MIC_FADE_CHUNKS = 3  # 120 ms fade in and out


def build_default_stations():
    return [
        {
            "kind": "fm",
            "offset": -30_000.0,
            "amplitude": 32.0,
            "tones": [(440.0, 35_000.0), (660.0, 12_000.0)],
        },
        {
            "kind": "am",
            "offset": 20_000.0,
            "amplitude": 20.0,
            "tones": [(1000.0, 0.7), (400.0, 0.25)],
        },
        # +36 kHz is reserved for the live microphone channel.
        {
            "kind": "fm",
            "offset": 52_000.0,
            "amplitude": 14.0,
            "tones": [(800.0, 3_000.0)],
        },
        {
            "kind": "cw",
            "offset": 70_000.0,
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


def build_base_iq(sample_rate, stations):
    """Return CACHE_SECONDS of complex baseband with noise (no microphone)."""
    signal = build_signal_cycle(sample_rate, stations)
    rng = np.random.default_rng(20261222)
    blocks = []
    for _ in range(CACHE_SECONDS):
        noise = NOISE_SIGMA * (
            rng.standard_normal(len(signal))
            + 1j * rng.standard_normal(len(signal))
        ).astype(np.complex64)
        blocks.append((signal + noise).astype(np.complex64))
    return np.concatenate(blocks)


def quantize_iq(iq):
    """Convert complex baseband into interleaved unsigned 8-bit I/Q bytes."""
    iq = np.asarray(iq, dtype=np.complex64)
    payload = np.empty(len(iq) * 2, dtype=np.uint8)
    payload[0::2] = np.clip(128.0 + iq.real, 0.0, 255.0).astype(np.uint8)
    payload[1::2] = np.clip(128.0 + iq.imag, 0.0, 255.0).astype(np.uint8)
    return payload.tobytes()


def build_payload(sample_rate, stations):
    """Precompute several seconds of 8-bit I/Q bytes for one sample rate."""
    return quantize_iq(build_base_iq(sample_rate, stations))


class MicrophoneRing:
    """Read live 16 kHz mono audio from the microphone service's ring file."""

    def __init__(self, path):
        self.path = str(path)
        self._fd = None
        self._mm = None
        self._next_open_attempt = 0.0

        self._live_active = False
        self._read_seq = None
        self._underruns = 0
        self._gain = 0.0
        self._last_frame = np.zeros(MIC_FRAME_SAMPLES, dtype=np.float32)
        self._zeros = np.zeros(MIC_FRAME_SAMPLES, dtype=np.float32)

        # Resample 640 audio samples at 16 kHz to 8000 samples at 200 kHz.
        source = np.arange(CHUNK_SAMPLES, dtype=np.float64) / (
            LIVE_RATE / MIC_SAMPLE_RATE
        )
        base = np.floor(source)
        self._i0 = np.minimum(base.astype(np.int32), MIC_FRAME_SAMPLES - 1)
        self._i1 = np.minimum(self._i0 + 1, MIC_FRAME_SAMPLES - 1)
        frac = (source - base).astype(np.float32)
        self._w0 = (1.0 - frac).astype(np.float32)
        self._w1 = frac

        # +36 kHz at 200 kHz repeats every 50 samples, and 8000 is a multiple
        # of 50, so one carrier table is valid for every chunk at any offset.
        n = np.arange(CHUNK_SAMPLES, dtype=np.float64)
        self._carrier = np.exp(
            2j * np.pi * (MIC_OFFSET / LIVE_RATE) * n
        ).astype(np.complex64)

    def _try_open(self):
        if self._mm is not None:
            return
        now = time.monotonic()
        if now < self._next_open_attempt:
            return
        fd = None
        try:
            fd = os.open(self.path, os.O_RDONLY)
            mm = mmap.mmap(fd, MIC_RING_SIZE, access=mmap.ACCESS_READ)
        except (OSError, ValueError):
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
            self._next_open_attempt = now + 1.0
            return
        self._fd = fd
        self._mm = mm

    def _read_state(self):
        if self._mm is None:
            return False, 0
        try:
            (
                magic,
                version,
                sample_rate,
                frame_samples,
                ring_frames,
                write_seq,
                active,
                _,
            ) = MIC_HEADER.unpack_from(self._mm, 0)
        except (ValueError, struct.error):
            return False, 0
        if (
            magic != MIC_MAGIC
            or version != 1
            or sample_rate != MIC_SAMPLE_RATE
            or frame_samples != MIC_FRAME_SAMPLES
            or ring_frames != MIC_RING_FRAMES
        ):
            return False, 0
        return bool(active), int(write_seq)

    def next_signal(self):
        """Return the mic waveform for the next 40 ms chunk, or None."""
        self._try_open()
        active, write_seq = self._read_state()

        have_frame = False
        audio = self._zeros

        if active:
            if not self._live_active:
                self._live_active = True
                self._read_seq = None
                self._underruns = 0
                print("live mic audio active", flush=True)

            # A new speaker restarts the ring at frame zero.
            if self._read_seq is not None and (
                self._read_seq > write_seq
                or write_seq - self._read_seq > MIC_RING_FRAMES
            ):
                self._read_seq = None

            if self._read_seq is None:
                if write_seq >= MIC_TARGET_FRAMES:
                    self._read_seq = write_seq - MIC_TARGET_FRAMES

            if self._read_seq is not None:
                delay = write_seq - self._read_seq
                if delay > MIC_MAX_FRAMES:
                    self._read_seq = write_seq - MIC_TARGET_FRAMES

                if write_seq > self._read_seq:
                    index = self._read_seq % MIC_RING_FRAMES
                    offset = MIC_HEADER_SIZE + index * MIC_FRAME_BYTES
                    raw = self._mm[offset : offset + MIC_FRAME_BYTES]
                    frame = (
                        np.frombuffer(raw, dtype="<i2").astype(np.float32)
                        / 32768.0
                    )
                    self._read_seq += 1
                    self._last_frame = frame
                    self._underruns = 0
                    audio = frame
                    have_frame = True
                else:
                    self._underruns += 1
                    if self._underruns <= MIC_UNDERRUN_HOLD:
                        audio = self._last_frame
                    else:
                        audio = self._zeros
        elif not self._live_active:
            return None

        if not active:
            # The speaker stopped: fade the last frame out, then stop mixing.
            if self._gain > 0.0:
                self._gain = max(0.0, self._gain - 1.0 / MIC_FADE_CHUNKS)
                audio = self._last_frame
            if self._gain <= 0.0:
                self._live_active = False
                self._read_seq = None
                self._last_frame = self._zeros
                self._underruns = 0
                print("live mic audio stopped", flush=True)
                return None
        else:
            if have_frame:
                self._gain = min(1.0, self._gain + 1.0 / MIC_FADE_CHUNKS)
            elif self._gain <= 0.0:
                # Wait for the jitter buffer to fill before fading in.
                return None

        if self._gain <= 0.0:
            return None

        audio_up = audio[self._i0] * self._w0 + audio[self._i1] * self._w1
        envelope = 1.0 + MIC_AM_DEPTH * np.clip(audio_up, -1.0, 1.0)
        signal = (MIC_AMPLITUDE * self._gain) * envelope * self._carrier
        return signal.astype(np.complex64, copy=False)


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
                if command == 0x02 and 100_000 <= param <= 3_200_000:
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


def stream_samples(conn, state, stop_event, stations, mic_ring_path):
    cached_rate = None
    payload = b""
    base_iq = None
    live_supported = False
    offset = 0
    next_deadline = time.monotonic()
    mic = MicrophoneRing(mic_ring_path)

    while not stop_event.is_set():
        rate = state["sample_rate"]
        if rate != cached_rate:
            cached_rate = rate
            live_supported = abs(rate - LIVE_RATE) < 0.5
            if live_supported:
                base_iq = build_base_iq(rate, stations)
                if len(base_iq) % CHUNK_SAMPLES != 0:
                    live_supported = False
                    base_iq = None
                    payload = build_payload(rate, stations)
                else:
                    payload = quantize_iq(base_iq)
            else:
                base_iq = None
                payload = build_payload(rate, stations)
            offset = 0
            next_deadline = time.monotonic()
            extra = " (live mic ready)" if live_supported else ""
            print(
                f"generating for {rate:.0f} S/s, payload {len(payload)} bytes{extra}",
                flush=True,
            )

        mic_signal = mic.next_signal() if live_supported else None
        if mic_signal is not None and base_iq is not None:
            sample_offset = offset // 2
            chunk_iq = (
                base_iq[sample_offset : sample_offset + len(mic_signal)]
                + mic_signal
            )
            chunk = quantize_iq(chunk_iq)
            if len(chunk) < CHUNK_BYTES:
                chunk += payload[: CHUNK_BYTES - len(chunk)]
        else:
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


def serve_client(conn, default_rate, stations, mic_ring_path):
    conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    state = {"sample_rate": float(default_rate)}
    stop_event = threading.Event()
    reader = threading.Thread(
        target=command_reader, args=(conn, state, stop_event), daemon=True
    )
    reader.start()

    # Magic, R820T tuner type, 29 gain steps (big-endian, like rtl_tcp).
    conn.sendall(b"RTL0" + struct.pack(">II", 5, 29))
    stream_samples(conn, state, stop_event, stations, mic_ring_path)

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
    parser.add_argument("--rate", type=int, default=200_000)
    parser.add_argument(
        "--mic-ring",
        default=os.environ.get("MIC_RING_PATH", DEFAULT_MIC_RING),
        help="shared ring file written by the microphone service",
    )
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
                serve_client(conn, args.rate, stations, args.mic_ring)
            except Exception as exc:  # keep serving future connections
                print(f"rtl_tcp client ended with error: {exc}", flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        server.close()


if __name__ == "__main__":
    main()
