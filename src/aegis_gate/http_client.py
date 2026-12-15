"""Native asyncio HTTP/1.1 + HTTPS client with proxy tunneling, gzip/deflate, and SSE streaming."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import os
import ssl
import zlib
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass
from urllib.parse import unquote, urlsplit

from aegis_gate import __version__

_DEFAULT_SSL_CONTEXT: ssl.SSLContext | None = None


def _get_default_ssl_context() -> ssl.SSLContext:
    """Return a shared default SSLContext to avoid reloading CA bundles per request."""
    global _DEFAULT_SSL_CONTEXT
    if _DEFAULT_SSL_CONTEXT is None:
        _DEFAULT_SSL_CONTEXT = ssl.create_default_context()
    return _DEFAULT_SSL_CONTEXT


def _host_matches_no_proxy(host: str, port: int, no_proxy_raw: str) -> bool:
    """Check whether `host:port` should bypass configured HTTP/HTTPS proxies."""
    host_l = host.lower().strip(".")
    for raw_entry in no_proxy_raw.split(","):
        entry = raw_entry.strip().lower()
        if not entry:
            continue
        if entry == "*":
            return True
        entry_host = entry
        entry_port: int | None = None
        if ":" in entry and not entry.startswith("["):
            h_part, p_part = entry.rsplit(":", 1)
            if p_part.isdigit():
                entry_host = h_part
                entry_port = int(p_part)
        if entry_port is not None and entry_port != port:
            continue
        entry_host = entry_host.lstrip(".")
        if host_l == entry_host or host_l.endswith(f".{entry_host}"):
            return True
    return False


def resolve_proxy_url(target_url: str, environ: Mapping[str, str] | None = None) -> str | None:
    """Resolve HTTP_PROXY / HTTPS_PROXY / NO_PROXY for `target_url`."""
    env = os.environ if environ is None else environ
    parsed = urlsplit(target_url)
    scheme = parsed.scheme.lower()
    host = parsed.hostname
    if not host:
        return None
    port = parsed.port or (443 if scheme == "https" else 80)

    no_proxy = env.get("NO_PROXY") or env.get("no_proxy") or ""
    if no_proxy and _host_matches_no_proxy(host, port, no_proxy):
        return None

    candidates = (
        ("HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy")
        if scheme == "https"
        else ("HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy")
    )
    for key in candidates:
        val = env.get(key, "").strip()
        if val:
            if "://" not in val:
                return f"http://{val}"
            return val
    return None


def _proxy_auth_header(proxy_url: str) -> str | None:
    parsed = urlsplit(proxy_url)
    if parsed.username is None:
        return None
    user = unquote(parsed.username)
    pwd = unquote(parsed.password or "")
    token = base64.b64encode(f"{user}:{pwd}".encode()).decode("ascii")
    return f"Basic {token}"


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
    """Open upstream HTTP stream yielding decoded body chunks (handles chunked & gzip/deflate)."""

    status_code: int
    headers: dict[str, str]
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    timeout: float

    async def _iter_raw_chunks(self) -> AsyncIterator[bytes]:
        transfer_encoding = self.headers.get("transfer-encoding", "").lower()
        content_length_raw = self.headers.get("content-length")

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

    async def iter_chunks(self) -> AsyncIterator[bytes]:
        content_encoding = self.headers.get("content-encoding", "").lower().strip()
        decompressor: zlib._Decompress | None = None
        is_deflate = False
        deflate_tried_raw = False
        if content_encoding in ("gzip", "x-gzip"):
            decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
        elif content_encoding == "deflate":
            decompressor = zlib.decompressobj(zlib.MAX_WBITS)
            is_deflate = True

        try:
            async for raw in self._iter_raw_chunks():
                if decompressor is None:
                    yield raw
                else:
                    try:
                        out = decompressor.decompress(raw)
                    except zlib.error:
                        if is_deflate and not deflate_tried_raw:
                            deflate_tried_raw = True
                            decompressor = zlib.decompressobj(-zlib.MAX_WBITS)
                            out = decompressor.decompress(raw)
                        else:
                            raise
                    if out:
                        yield out
            if decompressor is not None:
                tail = decompressor.flush()
                if tail:
                    yield tail
        except TimeoutError as exc:
            raise UpstreamTimeoutError("Upstream stream timed out") from exc
        except (OSError, asyncio.IncompleteReadError, ValueError, zlib.error) as exc:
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
    ssl_context: ssl.SSLContext | None = None,
) -> StreamingUpstreamResponse:
    """Open an async HTTP/1.1 or HTTPS connection (with proxy CONNECT support) and parse headers."""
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

    proxy_url = resolve_proxy_url(url)
    proxy_auth = _proxy_auth_header(proxy_url) if proxy_url else None
    use_http_proxy_forward = False

    ssl_ctx = (
        (ssl_context if ssl_context is not None else _get_default_ssl_context())
        if scheme == "https"
        else None
    )

    if proxy_url:
        p_parsed = urlsplit(proxy_url)
        p_host = p_parsed.hostname
        if not p_host:
            raise UpstreamConnectionError(f"Invalid proxy URL: {proxy_url}")
        p_port = p_parsed.port or (443 if p_parsed.scheme.lower() == "https" else 8080)
        p_ssl = _get_default_ssl_context() if p_parsed.scheme.lower() == "https" else None
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(p_host, p_port, ssl=p_ssl),
                timeout=timeout,
            )
        except TimeoutError as exc:
            raise UpstreamTimeoutError(f"Connection to proxy {p_host}:{p_port} timed out") from exc
        except OSError as exc:
            raise UpstreamConnectionError(
                f"Failed to connect to proxy {p_host}:{p_port}: {exc}"
            ) from exc

        if scheme == "https":
            # RFC 9110 HTTP CONNECT tunnel followed by TLS upgrade
            connect_lines = [
                f"CONNECT {host}:{port} HTTP/1.1",
                f"Host: {host}:{port}",
            ]
            if proxy_auth:
                connect_lines.append(f"Proxy-Authorization: {proxy_auth}")
            connect_req = ("\r\n".join(connect_lines) + "\r\n\r\n").encode("utf-8")
            try:
                writer.write(connect_req)
                await asyncio.wait_for(writer.drain(), timeout=timeout)
                status_line = await asyncio.wait_for(reader.readline(), timeout=timeout)
                if not status_line:
                    raise UpstreamConnectionError("Proxy closed connection during CONNECT")
                status_parts = status_line.decode("latin-1").strip().split(" ", 2)
                if len(status_parts) < 2:
                    raise UpstreamConnectionError(
                        f"Malformed proxy CONNECT status line: {status_line!r}"
                    )
                connect_code = int(status_parts[1])
                while True:
                    hdr = await asyncio.wait_for(reader.readline(), timeout=timeout)
                    if hdr in (b"", b"\r\n", b"\n"):
                        break
                if not (200 <= connect_code < 300):
                    raise UpstreamConnectionError(
                        f"Proxy CONNECT to {host}:{port} rejected with HTTP {connect_code}"
                    )
                assert ssl_ctx is not None
                await asyncio.wait_for(
                    writer.start_tls(ssl_ctx, server_hostname=host),
                    timeout=timeout,
                )
            except TimeoutError as exc:
                writer.close()
                raise UpstreamTimeoutError(
                    f"Proxy CONNECT tunnel to {host}:{port} timed out"
                ) from exc
            except BaseException:
                writer.close()
                raise
        else:
            use_http_proxy_forward = True
    else:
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
        "User-Agent": f"aegis-gate/{__version__}",
    }
    if use_http_proxy_forward and proxy_auth:
        req_headers["Proxy-Authorization"] = proxy_auth
    if body:
        req_headers["Content-Length"] = str(len(body))
    if headers:
        for k, v in headers.items():
            req_headers[k] = v

    request_target = url if use_http_proxy_forward else path
    head_lines = [f"{method.upper()} {request_target} HTTP/1.1"]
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
    ssl_context: ssl.SSLContext | None = None,
) -> UpstreamResponse:
    """Perform a complete async HTTP/1.1 request and buffer the full response body."""
    stream = await open_http_stream(
        method, url, headers=headers, body=body, timeout=timeout, ssl_context=ssl_context
    )
    data = await stream.read_all()
    return UpstreamResponse(status_code=stream.status_code, headers=stream.headers, body=data)
