import httpx
import pytest


@pytest.fixture
def recorder():
    """Collects requests seen by a MockTransport handler."""
    calls: list = []
    return calls
