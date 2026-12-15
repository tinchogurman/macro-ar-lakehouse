"""datos.gob.ar Series de Tiempo API client.

Docs: https://apis.datos.gob.ar/series/api/series/  (ids, start_date, start, limit<=1000)
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date
from typing import Any

import requests

from .http import build_session, get_json

BASE_URL = "https://apis.datos.gob.ar/series/api/series/"
PAGE_LIMIT = 1000


def parse_series(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """`{"data": [["2024-01-01", 123.4], ...]}` -> [{date, value}] (nulls dropped)."""
    rows = []
    for row in payload.get("data") or []:
        if len(row) < 2 or row[0] is None or row[1] is None:
            continue
        rows.append({"date": date.fromisoformat(str(row[0])[:10]), "value": float(row[1])})
    return rows


class DatosGobClient:
    def __init__(self, session: requests.Session | None = None, base_url: str = BASE_URL):
        self.session = session or build_session()
        self.base_url = base_url

    def series_pages(
        self, series_id: str, start: date | None = None, limit: int = PAGE_LIMIT
    ) -> Iterator[tuple[dict[str, Any], dict[str, Any]]]:
        offset = 0
        while True:
            params: dict[str, Any] = {
                "ids": series_id,
                "format": "json",
                "metadata": "simple",
                "limit": limit,
                "start": offset,
                "sort": "asc",
            }
            if start:
                params["start_date"] = start.isoformat()
            payload = get_json(self.session, self.base_url, params=params)
            data = payload.get("data") or []
            if not data:
                return
            yield {"url": self.base_url, "params": params}, payload
            offset += len(data)
            total = payload.get("count")
            if len(data) < limit or (total is not None and offset >= total):
                return
