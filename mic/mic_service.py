#!/usr/bin/env python3
"""Public gateway for the OpenWebRX demo.

One small asyncio process owns the public PORT:

* ``/mic``, ``/mic/`` and ``/healthz`` are handled here.
* ``/ws/mic`` and ``/api/mic/*`` go to the microphone bridge that runs
  inside the synthetic rtl_tcp simulator (MIC_HOST:MIC_PORT). The browser
  sends raw PCM over ``/ws/mic``; the simulator turns it into an AM signal
  at 198 kHz.
* Everything else (OpenWebRX pages and its ``/ws/`` WebSocket) is passed
  through to OpenWebRX on a private local port.

Only the Python standard library is used. The file works on Python 3.9+.
"""

import asyncio
import logging
import os
import socket
from pathlib import Path
from urllib.parse import urlsplit

MAX_HEADER_BYTES = 16 * 1024
HEADER_TIMEOUT = 15.0
UPSTREAM_TIMEOUT = 10.0
READ_SIZE = 65536

INDEX_HTML = Path(__file__).with_name("index.html")
log = logging.getLogger("gateway")

STATUS_TEXT = {
    200: "OK",
    302: "Found",
    400: "Bad Request",
    404: "Not Found",
    405: "Method Not Allowed",
    431: "Request Header Fields Too Large",
    502: "Bad Gateway",
}

OPENWEBRX_DOWN = b"OpenWebRX is still starting. Try again in a few seconds.\n"
MIC_DOWN = b"The microphone service is still starting. Try again in a few seconds.\n"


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


def peer_ip_of(writer):
    peer = writer.get_extra_info("peername")
    if isinstance(peer, tuple) and peer:
        return str(peer[0])
    return "unknown"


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


async def proxy_upstream(
    reader,
    client_writer,
    request_line,
    header_lines,
    upstream_host,
    upstream_port,
    unavailable_message,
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
            unavailable_message,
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
        _done, pending = await asyncio.wait(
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
    reader, writer, index_html, openwebrx_addr, mic_addr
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

        if path == "/mic" or path == "/mic/":
            if method != "GET":
                await send_http(
                    writer,
                    405,
                    "text/plain; charset=utf-8",
                    b"Method not allowed.\n",
                    ["Allow: GET"],
                )
            elif path == "/mic":
                await send_http(
                    writer, 302, "text/plain", b"", ["Location: /mic/"]
                )
            else:
                await send_http(
                    writer, 200, "text/html; charset=utf-8", index_html
                )
            return

        if path == "/healthz":
            if method != "GET":
                await send_http(
                    writer,
                    405,
                    "text/plain; charset=utf-8",
                    b"Method not allowed.\n",
                    ["Allow: GET"],
                )
            else:
                await send_http(
                    writer, 200, "application/json", b'{"ok":true}'
                )
            return

        is_mic = path == "/ws/mic" or path.startswith("/api/mic/")
        if is_mic:
            upstream_host, upstream_port = mic_addr
            unavailable_message = MIC_DOWN
        else:
            upstream_host, upstream_port = openwebrx_addr
            unavailable_message = OPENWEBRX_DOWN

        # Pass the request to the right local service. Add the client address
        # to X-Forwarded-For when an outer proxy has not already set it.
        header_lines = []
        has_forwarded_for = False
        incoming_forwarded = ""
        for line in lines[1:]:
            if not line:
                continue
            name, separator, value = line.partition(b":")
            lower_name = name.strip().lower() if separator else b""
            if is_mic and lower_name == b"x-mic-client-ip":
                # Only this gateway may tell the microphone bridge who the
                # client is; never pass through a client-supplied value.
                continue
            if separator and lower_name == b"x-forwarded-for":
                existing = value.strip().decode("latin-1")
                incoming_forwarded = existing
                header_lines.append(
                    b"X-Forwarded-For: "
                    + (existing + ", " + peer_ip).encode("latin-1", "replace")
                )
                has_forwarded_for = True
            else:
                header_lines.append(line)
        if not has_forwarded_for:
            header_lines.append(b"X-Forwarded-For: " + peer_ip.encode("latin-1"))
        if is_mic:
            # Use the last hop in X-Forwarded-For (added by the closest
            # proxy), not the first entry, which a client can set freely.
            last_hop = incoming_forwarded.split(",")[-1].strip()
            mic_client_ip = last_hop or peer_ip
            mic_client_ip = "".join(
                ch
                for ch in mic_client_ip
                if ch.isprintable() and ch not in "\r\n"
            )[:64] or peer_ip
            header_lines.append(
                b"X-Mic-Client-IP: " + mic_client_ip.encode("latin-1", "replace")
            )

        await proxy_upstream(
            reader,
            writer,
            lines[0],
            header_lines,
            upstream_host,
            upstream_port,
            unavailable_message,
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
    openwebrx_addr = (
        os.environ.get("OPENWEBRX_HOST", "127.0.0.1"),
        int(os.environ.get("OPENWEBRX_PORT", "18073")),
    )
    mic_addr = (
        os.environ.get("MIC_HOST", "127.0.0.1"),
        int(os.environ.get("MIC_PORT", "1235")),
    )
    index_html = INDEX_HTML.read_bytes()

    async def on_client(reader, writer):
        await handle_client(
            reader, writer, index_html, openwebrx_addr, mic_addr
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
        "gateway listening on %s; OpenWebRX upstream %s:%d; mic upstream %s:%d",
        addresses,
        openwebrx_addr[0],
        openwebrx_addr[1],
        mic_addr[0],
        mic_addr[1],
    )
    async with server:
        await server.serve_forever()


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="[gateway] %(asctime)s %(levelname)s %(message)s",
    )
    try:
        asyncio.run(run_gateway())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
