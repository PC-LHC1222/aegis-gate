"""Native asyncio HTTP/1.1 + HTTPS client with real chunked/SSE streaming support."""

from __future__ import annotations

import asyncio
import contextlib
import ssl
from collections.abc import AsyncIterator
from dataclasses import dataclass
from urllib.parse import urlsplit


class UpstreamConnectionError(Exception):
    """Raised when connecting to or reading from an upstream fails."""


class UpstreamTimeoutError(UpstreamConnectionError):
    """Raised when an upstream request exceeds its configured timeout."""


@dataclass
class UpstreamResponse:
    """Non-streaming upstream HTTP response."""

    status_code: int
    headers: dict[str, str]
    body: bytes


@dataclass
class StreamingUpstreamResponse:
    """Open upstream HTTP stream yielding decoded body chunks (handles chunked transfer)."""

    status_code: int
    headers: dict[str, str]
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    timeout: float

    async def iter_chunks(self) -> AsyncIterator[bytes]:
        transfer_encoding = self.headers.get("transfer-encoding", "").lower()
        content_length_raw = self.headers.get("content-length")

        try:
            if "chunked" in transfer_encoding:
                while True:
                    size_line = await asyncio.wait_for(self.reader.readline(), timeout=self.timeout)
                    if not size_line:
                        break
                    size_str = size_line.split(b";", 1)[0].strip()
                    if not size_str:
                        continue
                    chunk_size = int(size_str, 16)
                    if chunk_size == 0:
                        # Consume trailing CRLF / trailer headers
                        while True:
                            trailer = await asyncio.wait_for(
                                self.reader.readline(), timeout=self.timeout
                            )
                            if trailer in (b"", b"\r\n", b"\n"):
                                break
                        break
                    data = await asyncio.wait_for(
                        self.reader.readexactly(chunk_size), timeout=self.timeout
                    )
                    # Trailing CRLF after chunk payload
                    await asyncio.wait_for(self.reader.readline(), timeout=self.timeout)
                    yield data
            elif content_length_raw is not None:
                remaining = int(content_length_raw)
                while remaining > 0:
                    chunk = await asyncio.wait_for(
                        self.reader.read(min(remaining, 16384)), timeout=self.timeout
                    )
                    if not chunk:
                        break
                    remaining -= len(chunk)
                    yield chunk
            else:
                while True:
                    chunk = await asyncio.wait_for(self.reader.read(8192), timeout=self.timeout)
                    if not chunk:
                        break
                    yield chunk
        except TimeoutError as exc:
            raise UpstreamTimeoutError("Upstream stream timed out") from exc
        except (OSError, asyncio.IncompleteReadError, ValueError) as exc:
            raise UpstreamConnectionError(f"Upstream stream read failed: {exc}") from exc
        finally:
            await self.close()

    async def read_all(self) -> bytes:
        parts: list[bytes] = []
        async for chunk in self.iter_chunks():
            parts.append(chunk)
        return b"".join(parts)

    async def close(self) -> None:
        with contextlib.suppress(OSError):
            self.writer.close()
            await self.writer.wait_closed()


async def open_http_stream(
    method: str,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    body: bytes = b"",
    timeout: float = 60.0,
) -> StreamingUpstreamResponse:
    """Open an async HTTP/1.1 or HTTPS connection and parse response status & headers."""
    parsed = urlsplit(url)
    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https"):
        raise UpstreamConnectionError(f"Unsupported URL scheme: {scheme}")

    host = parsed.hostname
    if not host:
        raise UpstreamConnectionError(f"Invalid upstream URL: {url}")
    port = parsed.port or (443 if scheme == "https" else 80)
    path = parsed.path or "/"
    if parsed.query:
        path = f"{path}?{parsed.query}"

    ssl_ctx = ssl.create_default_context() if scheme == "https" else None
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port, ssl=ssl_ctx),
            timeout=timeout,
        )
    except TimeoutError as exc:
        raise UpstreamTimeoutError(f"Connection to {host}:{port} timed out") from exc
    except OSError as exc:
        raise UpstreamConnectionError(f"Failed to connect to {host}:{port}: {exc}") from exc

    req_headers: dict[str, str] = {
        "Host": f"{host}:{port}" if parsed.port else host,
        "Connection": "close",
        "Accept-Encoding": "identity",
        "User-Agent": "aegis-gate/1.0.1",
    }
    if body:
        req_headers["Content-Length"] = str(len(body))
    if headers:
        for k, v in headers.items():
            req_headers[k] = v

    head_lines = [f"{method.upper()} {path} HTTP/1.1"]
    for k, v in req_headers.items():
        head_lines.append(f"{k}: {v}")
    raw_request = ("\r\n".join(head_lines) + "\r\n\r\n").encode("utf-8") + body

    try:
        writer.write(raw_request)
        await asyncio.wait_for(writer.drain(), timeout=timeout)

        status_line = await asyncio.wait_for(reader.readline(), timeout=timeout)
        if not status_line:
            raise UpstreamConnectionError("Upstream closed connection before response status")
        parts = status_line.decode("latin-1").strip().split(" ", 2)
        if len(parts) < 2:
            raise UpstreamConnectionError(f"Malformed HTTP status line: {status_line!r}")
        status_code = int(parts[1])

        resp_headers: dict[str, str] = {}
        while True:
            hdr_line = await asyncio.wait_for(reader.readline(), timeout=timeout)
            if hdr_line in (b"", b"\r\n", b"\n"):
                break
            decoded = hdr_line.decode("latin-1").strip()
            if ":" in decoded:
                hk, hv = decoded.split(":", 1)
                resp_headers[hk.strip().lower()] = hv.strip()

        return StreamingUpstreamResponse(
            status_code=status_code,
            headers=resp_headers,
            reader=reader,
            writer=writer,
            timeout=timeout,
        )
    except TimeoutError as exc:
        writer.close()
        raise UpstreamTimeoutError(f"Timed out waiting for response from {url}") from exc
    except BaseException:
        writer.close()
        raise


async def http_request(
    method: str,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    body: bytes = b"",
    timeout: float = 60.0,
) -> UpstreamResponse:
    """Perform a complete async HTTP/1.1 request and buffer the full response body."""
    stream = await open_http_stream(method, url, headers=headers, body=body, timeout=timeout)
    data = await stream.read_all()
    return UpstreamResponse(status_code=stream.status_code, headers=stream.headers, body=data)
