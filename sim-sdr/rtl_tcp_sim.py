#!/usr/bin/env python3
"""Synthetic rtl_tcp server with a live AM microphone channel.

The rtl_tcp listener (default 127.0.0.1:1234) behaves like an RTL-SDR
dongle: it sends a 12-byte "RTL0" header, then a continuous stream of
unsigned 8-bit I/Q samples at 250000 samples per second. The simulated
receiver sits at 198 kHz (0.198 MHz). A weak white noise floor makes the
waterfall look alive.

A second listener (default 127.0.0.1:1235) is the microphone bridge. The
web page opens ``/ws/mic``, proves the password and sends raw 16 kHz mono
16-bit little-endian PCM. Those samples are mixed in AM onto a carrier at
the center of the I/Q stream. ``/api/mic/status`` reports the bridge state.

The public port of the app belongs to ``mic/mic_service.py``. It serves the
microphone page and forwards ``/ws/mic`` and ``/api/mic/status`` here.
Only the Python standard library and numpy (already present in the
OpenWebRX image) are used.
"""

import argparse
import asyncio
import base64
import hashlib
import hmac
import json
import os
import socket
import struct
import threading
import time
from collections import deque

import numpy as np

DEFAULT_CENTER_FREQUENCY = 198_000
DEFAULT_SAMPLE_RATE = 250_000
DEFAULT_MIC_PORT = 1235

LIVE_RATE = float(DEFAULT_SAMPLE_RATE)
# 16,000 bytes was 40 ms at 200 kS/s. At 250 kS/s, 40 ms is 10,000 complex
# samples, which is 20,000 bytes and exactly 640 audio samples at 16 kHz.
CHUNK_SAMPLES = int(LIVE_RATE * 0.04)
CHUNK_BYTES = CHUNK_SAMPLES * 2
CACHE_SECONDS = 2
NOISE_SIGMA = 1.7

AUDIO_RATE = 16_000
AUDIO_FRAME_SAMPLES = 640
AUDIO_FRAME_BYTES = AUDIO_FRAME_SAMPLES * 2
RING_FRAMES = 250
MIC_AMPLITUDE = 22.0
MIC_AM_DEPTH = 0.8

# Jitter buffer, counted in 40 ms frames.
MIC_TARGET_FRAMES = 8  # start 320 ms behind the newest frame
MIC_MAX_FRAMES = 20  # drop back to the target above 800 ms
MIC_UNDERRUN_HOLD = 8  # reuse the last frame for 320 ms, then silence
MIC_FADE_CHUNKS = 3  # 120 ms fade in and out

MAX_MESSAGE_BYTES = 6400  # 200 ms of 16 kHz 16-bit mono audio
MIN_MESSAGE_BYTES = 2
AUTH_TIMEOUT = 5.0
MAX_FAILURES = 5
FAILURE_WINDOW = 60.0
MAX_TRACKED_CLIENTS = 500
HEARTBEAT_SECONDS = 20.0

MAX_HEADER_BYTES = 16 * 1024
HEADER_TIMEOUT = 15.0
WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

STATUS_TEXT = {
    200: "OK",
    400: "Bad Request",
    404: "Not Found",
    405: "Method Not Allowed",
    431: "Request Header Fields Too Large",
}


def build_noise_iq(sample_rate, seconds=CACHE_SECONDS):
    """Return cached complex baseband noise for one sample rate."""
    count = int(round(sample_rate)) * seconds
    rng = np.random.default_rng(20261222)
    noise = NOISE_SIGMA * (
        rng.standard_normal(count) + 1j * rng.standard_normal(count)
    ).astype(np.complex64)
    return noise.astype(np.complex64)


def quantize_iq(iq):
    """Convert complex baseband into interleaved unsigned 8-bit I/Q bytes."""
    iq = np.asarray(iq, dtype=np.complex64)
    payload = np.empty(len(iq) * 2, dtype=np.uint8)
    payload[0::2] = np.clip(np.rint(128.0 + iq.real), 0.0, 255.0).astype(np.uint8)
    payload[1::2] = np.clip(np.rint(128.0 + iq.imag), 0.0, 255.0).astype(np.uint8)
    return payload.tobytes()


class MicRing:
    """Thread-safe ring of 40 ms PCM frames shared by WebSocket and modulator."""

    def __init__(self):
        self._lock = threading.Lock()
        self._frames = [None] * RING_FRAMES
        self._write_seq = 0
        self._active = False
        self._pending = bytearray()

    def start(self):
        with self._lock:
            self._frames = [None] * RING_FRAMES
            self._pending.clear()
            self._write_seq = 0
            self._active = True

    def stop(self):
        with self._lock:
            self._active = False

    def push(self, data):
        with self._lock:
            self._pending.extend(data)
            while len(self._pending) >= AUDIO_FRAME_BYTES:
                frame = bytes(self._pending[:AUDIO_FRAME_BYTES])
                del self._pending[:AUDIO_FRAME_BYTES]
                self._frames[self._write_seq % RING_FRAMES] = frame
                self._write_seq += 1

    def state(self):
        with self._lock:
            return self._active, self._write_seq

    def read(self, seq):
        with self._lock:
            if seq >= self._write_seq or seq < self._write_seq - RING_FRAMES:
                return None
            return self._frames[seq % RING_FRAMES]


class MicModulator:
    """Turn the latest 16 kHz audio frame into an AM signal at the center."""

    def __init__(self, ring):
        self._ring = ring
        self._live_active = False
        self._read_seq = None
        self._underruns = 0
        self._gain = 0.0
        self._last_frame = np.zeros(AUDIO_FRAME_SAMPLES, dtype=np.float32)
        self._zeros = np.zeros(AUDIO_FRAME_SAMPLES, dtype=np.float32)

        # Resample 640 audio samples at 16 kHz to 10000 samples at 250 kHz.
        source = np.arange(CHUNK_SAMPLES, dtype=np.float64) / (
            LIVE_RATE / AUDIO_RATE
        )
        base = np.floor(source)
        self._i0 = np.minimum(base.astype(np.int32), AUDIO_FRAME_SAMPLES - 1)
        self._i1 = np.minimum(self._i0 + 1, AUDIO_FRAME_SAMPLES - 1)
        frac = (source - base).astype(np.float32)
        self._w0 = (1.0 - frac).astype(np.float32)
        self._w1 = frac

    def next_signal(self):
        """Return the mic waveform for the next 40 ms chunk, or None."""
        active, write_seq = self._ring.state()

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
                or write_seq - self._read_seq > RING_FRAMES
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
                    raw = self._ring.read(self._read_seq)
                    if raw is not None:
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
        # The carrier sits at the center frequency (zero baseband offset).
        signal = (MIC_AMPLITUDE * self._gain) * envelope
        return signal.astype(np.complex64)


class WebSocketClosed(Exception):
    """The peer closed the WebSocket or sent invalid frames."""


class WebSocket:
    """Minimal server-side WebSocket connection for one browser client."""

    def __init__(self, reader, writer):
        self.reader = reader
        self.writer = writer
        self.closed = False
        self._send_lock = asyncio.Lock()
        self._frag_opcode = None
        self._frag_data = bytearray()

    async def _read_exact(self, count):
        try:
            return await self.reader.readexactly(count)
        except (asyncio.IncompleteReadError, ConnectionError, OSError):
            raise WebSocketClosed()

    async def _send_frame(self, opcode, payload=b""):
        if self.closed and opcode != 0x8:
            return
        header = bytearray([0x80 | (opcode & 0x0F)])
        length = len(payload)
        if length < 126:
            header.append(length)
        elif length < 65536:
            header.append(126)
            header.extend(struct.pack("!H", length))
        else:
            header.append(127)
            header.extend(struct.pack("!Q", length))
        async with self._send_lock:
            self.writer.write(bytes(header) + payload)
            await self.writer.drain()

    async def send_json(self, payload):
        data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        if self.closed:
            return False
        try:
            await self._send_frame(0x1, data)
            return True
        except (ConnectionError, OSError, RuntimeError):
            return False

    async def send_ping(self):
        if self.closed:
            return
        try:
            await self._send_frame(0x9, b"")
        except (ConnectionError, OSError, RuntimeError):
            pass

    async def close(self, code=1000, reason=""):
        if self.closed:
            return
        self.closed = True
        payload = struct.pack("!H", int(code)) + reason.encode("utf-8")[:123]
        try:
            await self._send_frame(0x8, payload)
        except (ConnectionError, OSError, RuntimeError):
            pass
        try:
            self.writer.close()
        except (OSError, RuntimeError):
            pass

    async def _fail(self, code, reason):
        await self.close(code, reason)
        raise WebSocketClosed()

    async def _read_frame(self):
        head = await self._read_exact(2)
        first, second = head[0], head[1]
        fin = bool(first & 0x80)
        opcode = first & 0x0F
        masked = bool(second & 0x80)
        length = second & 0x7F
        if length == 126:
            length = struct.unpack("!H", await self._read_exact(2))[0]
        elif length == 127:
            length = struct.unpack("!Q", await self._read_exact(8))[0]
        if opcode >= 0x8:
            if not fin or length > 125:
                await self._fail(1002, "bad control frame")
        if length > MAX_MESSAGE_BYTES:
            await self._fail(1009, "message too big")
        if not masked:
            await self._fail(1002, "client frames must be masked")
        mask = await self._read_exact(4)
        payload = bytearray(await self._read_exact(length))
        for index in range(length):
            payload[index] ^= mask[index & 3]
        return fin, opcode, bytes(payload)

    async def recv(self):
        """Return (opcode, payload) for one text or binary message."""
        while True:
            fin, opcode, payload = await self._read_frame()

            if opcode == 0x8:
                if not self.closed:
                    self.closed = True
                    try:
                        await self._send_frame(0x8, payload[:125])
                    except (ConnectionError, OSError, RuntimeError):
                        pass
                raise WebSocketClosed()
            if opcode == 0x9:
                try:
                    await self._send_frame(0xA, payload)
                except (ConnectionError, OSError, RuntimeError):
                    raise WebSocketClosed()
                continue
            if opcode == 0xA:
                continue
            if opcode in (0x1, 0x2):
                if self._frag_opcode is not None:
                    await self._fail(1002, "bad fragment sequence")
                if fin:
                    return opcode, payload
                self._frag_opcode = opcode
                self._frag_data = bytearray(payload)
                continue
            if opcode == 0x0:
                if self._frag_opcode is None:
                    await self._fail(1002, "unexpected continuation")
                self._frag_data.extend(payload)
                if len(self._frag_data) > MAX_MESSAGE_BYTES:
                    await self._fail(1009, "message too big")
                if fin:
                    result_opcode = self._frag_opcode
                    data = bytes(self._frag_data)
                    self._frag_opcode = None
                    self._frag_data = bytearray()
                    return result_opcode, data
                continue
            await self._fail(1002, "unknown opcode")


class MicState:
    def __init__(self, ring, password):
        self.ring = ring
        self.password = password
        self.speaker = None
        self.failures = {}

    def is_live(self):
        return self.speaker is not None and not self.speaker.closed


async def send_http(writer, status, content_type, body, extra_headers=None):
    lines = [
        "HTTP/1.1 %d %s" % (status, STATUS_TEXT.get(status, "OK")),
        "Content-Type: %s" % content_type,
        "Content-Length: %d" % len(body),
        "Cache-Control: no-store",
        "Connection: close",
    ]
    if extra_headers:
        lines.extend(extra_headers)
    head = ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1")
    try:
        writer.write(head + body)
        await writer.drain()
    except (ConnectionError, OSError, RuntimeError):
        pass


def parse_headers(lines):
    headers = {}
    for line in lines:
        if not line:
            continue
        name, separator, value = line.partition(b":")
        if not separator:
            continue
        key = name.decode("latin-1").strip().lower()
        headers[key] = value.decode("latin-1").strip()
    return headers


def peer_ip_of(writer):
    peer = writer.get_extra_info("peername")
    if isinstance(peer, tuple) and peer:
        return str(peer[0])
    return "unknown"


def client_ip(request_headers, peer_ip):
    # The gateway sets X-Mic-Client-IP from the last X-Forwarded-For hop.
    # Fall back to the last X-Forwarded-For entry for direct local tests.
    dedicated = request_headers.get("x-mic-client-ip", "").strip()
    if dedicated:
        return dedicated
    forwarded = request_headers.get("x-forwarded-for", "")
    if forwarded:
        return forwarded.split(",")[-1].strip()
    return peer_ip


def too_many_failures(state, ip):
    now = time.monotonic()
    entries = state.failures.get(ip)
    if not entries:
        return False
    while entries and now - entries[0] > FAILURE_WINDOW:
        entries.popleft()
    if not entries:
        state.failures.pop(ip, None)
        return False
    return len(entries) >= MAX_FAILURES


def record_failure(state, ip):
    now = time.monotonic()
    entries = state.failures.setdefault(ip, deque())
    entries.append(now)
    if len(state.failures) > MAX_TRACKED_CLIENTS:
        cutoff = now - FAILURE_WINDOW
        for key in list(state.failures):
            fresh = deque(t for t in state.failures[key] if t > cutoff)
            if fresh:
                state.failures[key] = fresh
            else:
                del state.failures[key]
        if len(state.failures) > MAX_TRACKED_CLIENTS:
            state.failures.clear()


async def accept_websocket(reader, writer, request_headers):
    upgrade = request_headers.get("upgrade", "").lower()
    connection = request_headers.get("connection", "").lower()
    key = request_headers.get("sec-websocket-key", "")
    if "websocket" not in upgrade or "upgrade" not in connection or not key:
        await send_http(
            writer, 400, "text/plain; charset=utf-8", b"WebSocket upgrade required.\n"
        )
        return None
    accept = base64.b64encode(
        hashlib.sha1((key + WS_GUID).encode("ascii")).digest()
    ).decode("ascii")
    response = (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        "Sec-WebSocket-Accept: %s\r\n"
        "\r\n" % accept
    )
    try:
        writer.write(response.encode("ascii"))
        await writer.drain()
    except (ConnectionError, OSError, RuntimeError):
        return None
    return WebSocket(reader, writer)


async def heartbeat_loop(ws):
    while not ws.closed:
        await asyncio.sleep(HEARTBEAT_SECONDS)
        if ws.closed:
            break
        await ws.send_ping()


async def handle_mic_http(method, path, writer, state):
    if method != "GET":
        await send_http(
            writer,
            405,
            "text/plain; charset=utf-8",
            b"Method not allowed.\n",
            ["Allow: GET"],
        )
        return
    if path == "/api/mic/status":
        body = json.dumps(
            {
                "enabled": bool(state.password),
                "live": state.is_live(),
                "sample_rate": AUDIO_RATE,
            }
        ).encode("utf-8")
        # The microphone page may be previewed from another address (for
        # example a Freebuff Sites preview that talks to this app).
        await send_http(
            writer,
            200,
            "application/json",
            body,
            ["Access-Control-Allow-Origin: *"],
        )
        return
    if path == "/healthz":
        await send_http(writer, 200, "application/json", b'{"ok":true}')
        return
    await send_http(writer, 404, "text/plain; charset=utf-8", b"Not found.\n")


async def mic_websocket(ws, ip, state):
    if not state.password:
        await ws.send_json(
            {
                "type": "error",
                "message": (
                    "Microphone is off. Set MIC_PASSWORD in the app "
                    "environment and restart the app."
                ),
            }
        )
        await ws.close(4003, "disabled")
        return

    if too_many_failures(state, ip):
        await ws.send_json(
            {
                "type": "error",
                "message": "Too many wrong passwords. Wait one minute and try again.",
            }
        )
        await ws.close(4008, "rate limited")
        return

    try:
        opcode, data = await asyncio.wait_for(ws.recv(), timeout=AUTH_TIMEOUT)
    except asyncio.TimeoutError:
        await ws.close(4008, "auth timeout")
        return
    except WebSocketClosed:
        return

    supplied = None
    if opcode == 0x1:
        try:
            message = json.loads(data.decode("utf-8", "replace"))
            if isinstance(message, dict):
                supplied = message.get("password")
        except (TypeError, ValueError):
            supplied = None

    valid = isinstance(supplied, str) and hmac.compare_digest(
        supplied.encode("utf-8"), state.password.encode("utf-8")
    )
    if not valid:
        record_failure(state, ip)
        await ws.send_json({"type": "error", "message": "Wrong password."})
        await ws.close(4003, "wrong password")
        return

    if state.is_live():
        await ws.send_json(
            {
                "type": "busy",
                "message": "Someone else is speaking right now. Try again when they stop.",
            }
        )
        await ws.close(4001, "busy")
        return

    state.speaker = ws
    state.ring.start()
    print("live speaker started (%s)" % ip, flush=True)
    await ws.send_json(
        {
            "type": "ready",
            "sample_rate": AUDIO_RATE,
            "frame_samples": AUDIO_FRAME_SAMPLES,
        }
    )

    heartbeat = asyncio.create_task(heartbeat_loop(ws))
    audio_bytes = 0
    try:
        while True:
            opcode, data = await ws.recv()
            if opcode == 0x2:
                if (
                    len(data) < MIN_MESSAGE_BYTES
                    or len(data) > MAX_MESSAGE_BYTES
                    or len(data) % 2
                ):
                    await ws.send_json(
                        {"type": "error", "message": "Bad audio chunk size."}
                    )
                    await ws.close(4004, "bad chunk")
                    break
                state.ring.push(data)
                audio_bytes += len(data)
            elif opcode == 0x1:
                try:
                    command = json.loads(data.decode("utf-8", "replace"))
                except (TypeError, ValueError):
                    continue
                if isinstance(command, dict) and command.get("type") == "stop":
                    break
    except WebSocketClosed:
        pass
    finally:
        heartbeat.cancel()
        try:
            await heartbeat
        except asyncio.CancelledError:
            pass
        except Exception:
            pass
        if state.speaker is ws:
            state.speaker = None
            state.ring.stop()
            print(
                "live speaker stopped (%s, %d bytes of audio)" % (ip, audio_bytes),
                flush=True,
            )

    if not ws.closed:
        await ws.send_json({"type": "stopped"})
        await ws.close(1000)


async def handle_mic_client(reader, writer, state):
    peer_ip = peer_ip_of(writer)
    try:
        try:
            client_sock = writer.get_extra_info("socket")
            if client_sock is not None:
                client_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        try:
            raw = await asyncio.wait_for(
                reader.readuntil(b"\r\n\r\n"), timeout=HEADER_TIMEOUT
            )
        except asyncio.LimitOverrunError:
            await send_http(
                writer,
                431,
                "text/plain; charset=utf-8",
                b"Request headers too large.\n",
            )
            return
        except (
            asyncio.TimeoutError,
            asyncio.IncompleteReadError,
            ConnectionError,
            OSError,
        ):
            return

        if len(raw) > MAX_HEADER_BYTES:
            await send_http(
                writer,
                431,
                "text/plain; charset=utf-8",
                b"Request headers too large.\n",
            )
            return

        head, _, _ = raw.partition(b"\r\n\r\n")
        lines = head.split(b"\r\n")
        parts = lines[0].decode("latin-1").split(" ")
        if len(parts) != 3:
            await send_http(
                writer, 400, "text/plain; charset=utf-8", b"Bad request.\n"
            )
            return
        method, target, _version = parts
        path = target.split("?", 1)[0] or "/"
        request_headers = parse_headers(lines[1:])

        if path == "/ws/mic":
            ws = await accept_websocket(reader, writer, request_headers)
            if ws is not None:
                try:
                    await mic_websocket(
                        ws, client_ip(request_headers, peer_ip), state
                    )
                except (ConnectionError, OSError, WebSocketClosed):
                    pass
            return

        await handle_mic_http(method, path, writer, state)
    except asyncio.CancelledError:
        raise
    except Exception:
        print("mic bridge connection error", flush=True)
    finally:
        try:
            if not writer.is_closing():
                writer.close()
        except (OSError, RuntimeError):
            pass
        try:
            await writer.wait_closed()
        except (ConnectionError, OSError, RuntimeError):
            pass


async def run_mic_server(host, port, state):
    server = await asyncio.start_server(
        lambda reader, writer: handle_mic_client(reader, writer, state),
        host,
        port,
        limit=MAX_HEADER_BYTES * 2,
        reuse_address=True,
    )
    print(
        "microphone WebSocket server listening on ws://%s:%d/ws/mic"
        % (host, port),
        flush=True,
    )
    async with server:
        await server.serve_forever()


def start_mic_server_thread(host, port, state):
    def run():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(run_mic_server(host, port, state))
        except Exception as exc:
            print("microphone WebSocket server failed: %s" % exc, flush=True)
        finally:
            loop.close()

    thread = threading.Thread(target=run, name="mic-websocket", daemon=True)
    thread.start()
    return thread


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
                if command == 0x01:
                    if param != state.get("center_freq"):
                        state["center_freq"] = param
                        print("rtl_tcp center frequency set to %d Hz" % param, flush=True)
                elif command == 0x02 and 100_000 <= param <= 3_200_000:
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


def stream_samples(conn, state, stop_event, mic_ring):
    cached_rate = None
    payload = b""
    base_iq = None
    live_supported = False
    offset = 0
    next_deadline = time.monotonic()
    mic = MicModulator(mic_ring)

    while not stop_event.is_set():
        rate = state["sample_rate"]
        if rate != cached_rate:
            cached_rate = rate
            noise = build_noise_iq(rate)
            live_supported = (
                abs(rate - LIVE_RATE) < 0.5 and len(noise) % CHUNK_SAMPLES == 0
            )
            base_iq = noise if live_supported else None
            payload = quantize_iq(noise)
            offset = 0
            next_deadline = time.monotonic()
            extra = " (live mic ready)" if live_supported else ""
            print(
                "generating for %.0f S/s, 8-bit I/Q, payload %d bytes%s"
                % (rate, len(payload), extra),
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


def serve_client(conn, default_rate, center_freq, mic_ring):
    conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    state = {"sample_rate": float(default_rate), "center_freq": center_freq}
    stop_event = threading.Event()
    reader = threading.Thread(
        target=command_reader, args=(conn, state, stop_event), daemon=True
    )
    reader.start()

    # Magic, R820T tuner type, 29 gain steps (big-endian, like rtl_tcp).
    try:
        conn.sendall(b"RTL0" + struct.pack(">II", 5, 29))
        stream_samples(conn, state, stop_event, mic_ring)
    except OSError:
        pass

    stop_event.set()
    try:
        conn.close()
    except OSError:
        pass


def handle_connection(conn, default_rate, center_freq, mic_ring):
    try:
        serve_client(conn, default_rate, center_freq, mic_ring)
    except Exception as exc:  # keep serving future connections
        print("rtl_tcp client ended with error: %s" % exc, flush=True)
        try:
            conn.close()
        except OSError:
            pass


def main():
    parser = argparse.ArgumentParser(
        description="Synthetic rtl_tcp server with a live AM microphone channel"
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=1234)
    parser.add_argument("--rate", type=int, default=DEFAULT_SAMPLE_RATE)
    parser.add_argument(
        "--center",
        type=int,
        default=DEFAULT_CENTER_FREQUENCY,
        help="simulated center frequency in Hz (default 198000)",
    )
    parser.add_argument("--mic-host", default="127.0.0.1")
    parser.add_argument(
        "--mic-port",
        type=int,
        default=int(os.environ.get("MIC_WS_PORT", str(DEFAULT_MIC_PORT))),
    )
    args = parser.parse_args()

    mic_ring = MicRing()
    mic_state = MicState(mic_ring, os.environ.get("MIC_PASSWORD", ""))
    if not mic_state.password:
        print(
            "MIC_PASSWORD is not set; the microphone bridge is disabled",
            flush=True,
        )
    start_mic_server_thread(args.mic_host, args.mic_port, mic_state)

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((args.host, args.port))
    server.listen(4)
    print(
        "synthetic rtl_tcp server listening on %s:%d at %d S/s, center %d Hz"
        % (args.host, args.port, args.rate, args.center),
        flush=True,
    )

    try:
        while True:
            conn, addr = server.accept()
            print(
                "rtl_tcp client connected from %s:%d" % (addr[0], addr[1]),
                flush=True,
            )
            threading.Thread(
                target=handle_connection,
                args=(conn, args.rate, args.center, mic_ring),
                name="rtl-tcp-client",
                daemon=True,
            ).start()
    except KeyboardInterrupt:
        pass
    finally:
        server.close()


if __name__ == "__main__":
    main()
