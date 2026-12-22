#!/usr/bin/env python3
"""Live microphone page and gateway for the OpenWebRX demo.

One small asyncio process owns the public PORT:

* ``/mic``, ``/mic/``, ``/api/mic/status`` and ``/ws/mic`` are handled here.
* Everything else (OpenWebRX pages and its ``/ws/`` WebSocket) is passed
  through to OpenWebRX on a private local port.

Microphone audio arrives as 16 kHz mono 16-bit PCM over ``/ws/mic``. This
service writes 40 ms frames into a memory-mapped ring file. The synthetic
rtl_tcp simulator reads that ring and adds the voice as an AM signal at
100.036 MHz. No audio is saved to disk.

Only the Python standard library is used, so the container needs no extra
packages. The files were written for Python 3.9 and newer.
"""

import asyncio
import base64
import hashlib
import hmac
import json
import logging
import mmap
import os
import socket
import struct
import time
from collections import deque
from pathlib import Path
from urllib.parse import urlsplit

# Shared ring layout. Keep these values in sync with sim-sdr/rtl_tcp_sim.py.
MAGIC = b"OWRXMIC1"
VERSION = 1
SAMPLE_RATE = 16000
FRAME_SAMPLES = 640
RING_FRAMES = 250
FRAME_BYTES = FRAME_SAMPLES * 2
HEADER_SIZE = 64
HEADER = struct.Struct("<8sIIIIQII")
RING_SIZE = HEADER_SIZE + RING_FRAMES * FRAME_BYTES

MAX_MESSAGE_BYTES = 6400  # 200 ms of 16 kHz 16-bit mono audio
MIN_MESSAGE_BYTES = 2
AUTH_TIMEOUT = 5.0
MAX_FAILURES = 5
FAILURE_WINDOW = 60.0
MAX_TRACKED_CLIENTS = 500
HEARTBEAT_SECONDS = 20.0

MAX_HEADER_BYTES = 16 * 1024
HEADER_TIMEOUT = 15.0
UPSTREAM_TIMEOUT = 10.0
READ_SIZE = 65536

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

INDEX_HTML = Path(__file__).with_name("index.html")
log = logging.getLogger("mic_service")


class WebSocketClosed(Exception):
    """The peer closed the WebSocket or sent invalid frames."""


class RingPublisher:
    """Write PCM frames to the shared ring that the simulator reads."""

    def __init__(self, path):
        self.path = str(path)
        parent = os.path.dirname(self.path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            os.ftruncate(fd, RING_SIZE)
            self.mm = mmap.mmap(fd, RING_SIZE)
        finally:
            os.close(fd)
        self.mm[:] = b"\x00" * RING_SIZE
        self.write_seq = 0
        self.pending = bytearray()
        self._publish(active=False)

    def _publish(self, active):
        updated_ms = int(time.monotonic() * 1000) & 0xFFFFFFFF
        header = HEADER.pack(
            MAGIC,
            VERSION,
            SAMPLE_RATE,
            FRAME_SAMPLES,
            RING_FRAMES,
            self.write_seq,
            1 if active else 0,
            updated_ms,
        )
        self.mm[0 : HEADER.size] = header

    def start(self):
        self.write_seq = 0
        self.pending.clear()
        self._publish(active=True)

    def stop(self):
        self._publish(active=False)

    def push(self, data):
        self.pending.extend(data)
        while len(self.pending) >= FRAME_BYTES:
            frame = bytes(self.pending[:FRAME_BYTES])
            del self.pending[:FRAME_BYTES]
            offset = HEADER_SIZE + (self.write_seq % RING_FRAMES) * FRAME_BYTES
            self.mm[offset : offset + FRAME_BYTES] = frame
            self.write_seq += 1
            self._publish(active=True)


class MicState:
    def __init__(self, ring, password):
        self.ring = ring
        self.password = password
        self.speaker = None
        self.failures = {}

    def is_live(self):
        return self.speaker is not None and not self.speaker.closed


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


STATUS_TEXT = {
    200: "OK",
    302: "Found",
    400: "Bad Request",
    404: "Not Found",
    405: "Method Not Allowed",
    431: "Request Header Fields Too Large",
    502: "Bad Gateway",
}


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
    forwarded = request_headers.get("x-forwarded-for", "")
    if forwarded:
        return forwarded.split(",")[0].strip()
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


async def handle_mic_http(method, path, writer, state, index_html):
    if method != "GET":
        await send_http(
            writer,
            405,
            "text/plain; charset=utf-8",
            b"Method not allowed.\n",
            ["Allow: GET"],
        )
        return
    if path == "/mic":
        await send_http(writer, 302, "text/plain", b"", ["Location: /mic/"])
        return
    if path == "/mic/":
        await send_http(writer, 200, "text/html; charset=utf-8", index_html)
        return
    if path == "/api/mic/status":
        body = json.dumps(
            {
                "enabled": bool(state.password),
                "live": state.is_live(),
                "sample_rate": SAMPLE_RATE,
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
    log.info("live speaker started (%s)", ip)
    await ws.send_json(
        {
            "type": "ready",
            "sample_rate": SAMPLE_RATE,
            "frame_samples": FRAME_SAMPLES,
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
            log.info("live speaker stopped (%s, %d bytes of audio)", ip, audio_bytes)

    if not ws.closed:
        await ws.send_json({"type": "stopped"})
        await ws.close(1000)


async def pipe(src, dst):
    try:
        while True:
            data = await src.read(READ_SIZE)
            if not data:
                break
            dst.write(data)
            await dst.drain()
    except (ConnectionError, OSError, RuntimeError):
        pass
    finally:
        try:
            if dst.can_write_eof():
                dst.write_eof()
        except (ConnectionError, OSError, RuntimeError, AttributeError):
            pass


async def proxy_to_openwebrx(
    reader, client_writer, request_line, header_lines, upstream_host, upstream_port
):
    try:
        up_reader, up_writer = await asyncio.wait_for(
            asyncio.open_connection(
                upstream_host, upstream_port, limit=READ_SIZE
            ),
            timeout=UPSTREAM_TIMEOUT,
        )
    except (OSError, asyncio.TimeoutError):
        await send_http(
            client_writer,
            502,
            "text/plain; charset=utf-8",
            b"OpenWebRX is still starting. Try again in a few seconds.\n",
        )
        return

    try:
        upstream_sock = up_writer.get_extra_info("socket")
        if upstream_sock is not None:
            upstream_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except OSError:
        pass

    try:
        up_writer.write(b"\r\n".join([request_line] + header_lines) + b"\r\n\r\n")
        await up_writer.drain()
    except (ConnectionError, OSError, RuntimeError):
        up_writer.close()
        return

    to_upstream = asyncio.create_task(pipe(reader, up_writer))
    to_client = asyncio.create_task(pipe(up_reader, client_writer))
    try:
        done, pending = await asyncio.wait(
            {to_upstream, to_client}, return_when=asyncio.FIRST_COMPLETED
        )
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
    finally:
        for task in (to_upstream, to_client):
            if not task.done():
                task.cancel()
        await asyncio.gather(to_upstream, to_client, return_exceptions=True)
        try:
            up_writer.close()
        except (OSError, RuntimeError):
            pass
        try:
            await up_writer.wait_closed()
        except (ConnectionError, OSError, RuntimeError):
            pass


async def handle_client(
    reader, writer, state, index_html, upstream_host, upstream_port
):
    peer_ip = peer_ip_of(writer)
    try:
        client_sock = writer.get_extra_info("socket")
        if client_sock is not None:
            client_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except OSError:
        pass

    try:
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
        path = urlsplit(target).path or "/"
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

        if (
            path == "/mic"
            or path.startswith("/mic/")
            or path.startswith("/api/mic/")
            or path == "/healthz"
        ):
            await handle_mic_http(method, path, writer, state, index_html)
            return

        # Pass everything else to OpenWebRX. Add the client address to
        # X-Forwarded-For when an outer proxy has not already set it.
        header_lines = []
        has_forwarded_for = False
        for line in lines[1:]:
            if not line:
                continue
            name, separator, value = line.partition(b":")
            if separator and name.strip().lower() == b"x-forwarded-for":
                existing = value.strip().decode("latin-1")
                header_lines.append(
                    b"X-Forwarded-For: "
                    + (existing + ", " + peer_ip).encode("latin-1", "replace")
                )
                has_forwarded_for = True
            else:
                header_lines.append(line)
        if not has_forwarded_for:
            header_lines.append(b"X-Forwarded-For: " + peer_ip.encode("latin-1"))

        await proxy_to_openwebrx(
            reader,
            writer,
            lines[0],
            header_lines,
            upstream_host,
            upstream_port,
        )
    except asyncio.CancelledError:
        raise
    except Exception:
        log.exception("gateway connection error")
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


async def run_gateway():
    port = int(os.environ.get("PORT", "8080"))
    host = os.environ.get("HOST", "0.0.0.0")
    upstream_host = os.environ.get("OPENWEBRX_HOST", "127.0.0.1")
    upstream_port = int(os.environ.get("OPENWEBRX_PORT", "18073"))
    ring_path = os.environ.get(
        "MIC_RING_PATH", "/tmp/openwebrx/mic_ring.bin"
    )
    password = os.environ.get("MIC_PASSWORD", "")
    state = MicState(RingPublisher(ring_path), password)
    index_html = INDEX_HTML.read_bytes()

    async def on_client(reader, writer):
        await handle_client(
            reader, writer, state, index_html, upstream_host, upstream_port
        )

    server = await asyncio.start_server(
        on_client,
        host,
        port,
        limit=MAX_HEADER_BYTES * 2,
        reuse_address=True,
    )
    addresses = ", ".join(
        "%s:%s" % sock.getsockname()[:2] for sock in (server.sockets or [])
    )
    log.info(
        "gateway listening on %s; OpenWebRX upstream %s:%d",
        addresses,
        upstream_host,
        upstream_port,
    )
    if not password:
        log.warning("MIC_PASSWORD is not set; microphone is disabled")
    async with server:
        await server.serve_forever()


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="[mic] %(asctime)s %(levelname)s %(message)s",
    )
    try:
        asyncio.run(run_gateway())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
