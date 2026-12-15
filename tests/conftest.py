from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


def load(name: str) -> dict[str, Any]:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


class FakeResponse:
    def __init__(self, payload: Any, status: int = 200, url: str = "https://example"):
        self._payload = payload
        self.status_code = status
        self.url = url
        self.text = json.dumps(payload)

    def json(self) -> Any:
        return self._payload


class FakeSession:
    """Returns queued payloads in order and records every call (no network)."""

    def __init__(self, payloads: list[Any]):
        self.payloads = list(payloads)
        self.calls: list[tuple[str, dict[str, Any] | None]] = []

    def get(
        self, url: str, params: dict[str, Any] | None = None, timeout: float = 0
    ) -> FakeResponse:
        self.calls.append((url, dict(params) if params else None))
        payload = self.payloads.pop(0)
        status = payload.get("status", 200) if isinstance(payload, dict) else 200
        return FakeResponse(payload, status=status, url=url)


@pytest.fixture
def fixture():
    return load
