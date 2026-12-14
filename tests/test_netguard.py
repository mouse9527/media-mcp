import httpx
import pytest

from media_mcp.errors import MediaMCPError
from media_mcp.netguard import PrivateTargetError, PublicOnlyBackend, PublicOnlyTransport, check_ip, resolve_public


@pytest.mark.parametrize("ip", ["10.1.2.3", "127.0.0.1", "192.168.10.24", "169.254.1.1", "100.64.0.1", "::1",
                                "fd00::1", "::ffff:10.0.0.1", "0.0.0.0", "224.0.0.1"])
def test_private_addresses_refused(ip):
    with pytest.raises(PrivateTargetError):
        check_ip(ip)


def test_public_address_ok():
    assert str(check_ip("93.184.216.34")) == "93.184.216.34"


async def test_localhost_name_refused_after_resolving():
    with pytest.raises(PrivateTargetError):
        await resolve_public("localhost", 80)


async def test_every_resolved_address_must_be_public():
    async def mixed(host, port):
        return [str(check_ip(a)) for a in ("93.184.216.34", "10.0.0.7")]

    backend = PublicOnlyBackend(resolver=mixed)
    with pytest.raises(PrivateTargetError):
        await backend.connect_tcp("rebind.example.org", 443)


class _Inner:
    def __init__(self):
        self.calls = []

    async def connect_tcp(self, host, port, **kw):
        self.calls.append((host, port))
        raise RuntimeError("stop here")


async def test_backend_connects_to_the_vetted_ip_only():
    async def public(host, port):
        return ["93.184.216.34"]

    inner = _Inner()
    backend = PublicOnlyBackend(inner=inner, resolver=public)
    with pytest.raises(RuntimeError):
        await backend.connect_tcp("files.example.org", 443)
    assert inner.calls == [("93.184.216.34", 443)]


async def test_transport_refuses_private_resolution_through_httpx():
    async def private(host, port):
        return [str(check_ip("10.0.0.5"))]

    transport = PublicOnlyTransport(resolver=private)
    assert isinstance(transport.network_backend, PublicOnlyBackend)
    async with httpx.AsyncClient(transport=transport) as client:
        with pytest.raises(MediaMCPError, match="non-public"):
            await client.head("http://looks-public.example.org/x.mkv")
