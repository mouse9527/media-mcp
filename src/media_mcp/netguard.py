"""Outbound isolation for requests media-mcp itself makes to download sources (M-864 review R1 #5).

Host-name checks alone are not enough: a public-looking name can resolve to a private address, and
a redirect can point anywhere. `public_transport()` returns an httpx transport whose network backend
resolves every host itself, refuses the connection unless *all* resolved addresses are global
unicast, and then connects to the vetted IP literal (TLS still verifies the original host name via
SNI). Every hop of a redirect chain goes through the same backend.

aria2 runs in its own Pod and resolves names itself; media-mcp cannot police those connections.
That path is isolated by the downloader's egress NetworkPolicy, which the deployment must confirm
with MEDIA_MCP_DOWNLOADER_EGRESS_ISOLATED=true (see pipeline.py / README).
"""

from __future__ import annotations

import ipaddress
import socket
import typing

import anyio
import httpcore
import httpx

from .errors import MediaMCPError


class PrivateTargetError(MediaMCPError):
    """A source resolved to (or is) a non-public address."""


def check_ip(value: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address:
    ip = ipaddress.ip_address(value.split("%", 1)[0])
    mapped = getattr(ip, "ipv4_mapped", None)
    if mapped is not None:
        ip = mapped
    if not ip.is_global or ip.is_multicast:
        raise PrivateTargetError(f"source resolves to a non-public address ({ip})")
    return ip


async def resolve_public(host: str, port: int) -> list[str]:
    host = host.strip("[]")
    try:
        return [str(check_ip(host))]
    except ValueError:
        pass
    try:
        infos = await anyio.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except OSError as exc:
        raise MediaMCPError(f"cannot resolve source host {host!r}") from exc
    addrs = list(dict.fromkeys(str(info[4][0]) for info in infos))
    if not addrs:
        raise MediaMCPError(f"cannot resolve source host {host!r}")
    return [str(check_ip(a)) for a in addrs]  # every address must be public, not just one


class PublicOnlyBackend(httpcore.AsyncNetworkBackend):
    def __init__(self, inner: httpcore.AsyncNetworkBackend | None = None, resolver=resolve_public) -> None:
        self._inner = inner or httpcore.AnyIOBackend()
        self._resolve = resolver

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: typing.Iterable[typing.Any] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        addrs = await self._resolve(host, port)
        last: Exception | None = None
        for addr in addrs:
            try:
                return await self._inner.connect_tcp(
                    addr, port, timeout=timeout, local_address=local_address, socket_options=socket_options
                )
            except (httpcore.ConnectError, httpcore.ConnectTimeout) as exc:
                last = exc
        raise last or httpcore.ConnectError(f"cannot connect to {host}")

    async def connect_unix_socket(self, path: str, timeout: float | None = None, socket_options=None):  # type: ignore[override]
        raise PrivateTargetError("unix sockets are not allowed as download sources")

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)


class PublicOnlyTransport(httpx.AsyncHTTPTransport):
    """httpx transport whose connection pool uses PublicOnlyBackend (no proxies, no env config)."""

    def __init__(self, resolver=resolve_public) -> None:
        super().__init__()
        # httpx does not expose the network backend; replace the pool it built with an equivalent one.
        self._pool = httpcore.AsyncConnectionPool(
            ssl_context=httpx.create_ssl_context(),
            network_backend=PublicOnlyBackend(resolver=resolver),
        )

    @property
    def network_backend(self) -> PublicOnlyBackend:
        return self._pool._network_backend  # type: ignore[attr-defined,no-any-return]
