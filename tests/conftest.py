import json

import httpx
import pytest


def json_body(request: httpx.Request):
    return json.loads(request.content or b"{}")


@pytest.fixture
def recorder():
    """Collects requests seen by a MockTransport handler."""
    calls: list[httpx.Request] = []
    return calls
