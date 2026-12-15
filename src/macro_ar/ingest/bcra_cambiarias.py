"""BCRA Estadísticas Cambiarias v1.0 client.

Docs: https://www.bcra.gob.ar/documentacion-apis/?fileName=estadisticascambiarias-v1
- GET /Maestros/Divisas                       -> currency master
- GET /Cotizaciones/{moneda}?fechadesde&fechahasta&limit&offset -> daily history
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date
from typing import Any

import requests

from .http import ApiError, build_session, get_json

BASE_URL = "https://api.bcra.gob.ar/estadisticascambiarias/v1.0"
PAGE_LIMIT = 500  # docs: must be > 10 and < 1000


def _check(payload: dict[str, Any]) -> dict[str, Any]:
    if payload.get("status", 200) != 200:
        raise ApiError(f"BCRA cambiarias error: {payload.get('errorMessages')}")
    return payload


def parse_currencies(payload: dict[str, Any]) -> list[dict[str, str]]:
    """`/Maestros/Divisas` -> [{currency_code, currency_name}]."""
    out = []
    for item in _check(payload).get("results") or []:
        code = (item.get("codigo") or "").strip().upper()
        if code:
            name = (item.get("denominacion") or "").strip()
            out.append({"currency_code": code, "currency_name": name})
    return out


def parse_quotes(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """`/Cotizaciones/{moneda}` page -> flat rows, one per (currency, date)."""
    rows: list[dict[str, Any]] = []
    results = _check(payload).get("results") or []
    if isinstance(results, dict):  # /Cotizaciones?fecha= returns a single object
        results = [results]
    for day in results:
        fecha = day.get("fecha")
        if not fecha:
            continue
        for d in day.get("detalle") or []:
            rows.append(
                {
                    "date": date.fromisoformat(fecha[:10]),
                    "currency_code": (d.get("codigoMoneda") or "").strip().upper(),
                    "currency_name": (d.get("descripcion") or "").strip(),
                    "fx_ars": d.get("tipoCotizacion"),
                    "usd_cross": d.get("tipoPase"),
                }
            )
    return rows


class CambiariasClient:
    def __init__(self, session: requests.Session | None = None, base_url: str = BASE_URL):
        self.session = session or build_session()
        self.base_url = base_url.rstrip("/")

    def currencies(self) -> tuple[dict[str, Any], dict[str, Any]]:
        url = f"{self.base_url}/Maestros/Divisas"
        return {"url": url, "params": {}}, _check(get_json(self.session, url))

    def quote_pages(
        self, currency: str, start: date, end: date, limit: int = PAGE_LIMIT
    ) -> Iterator[tuple[dict[str, Any], dict[str, Any]]]:
        """Yield (request, raw_payload) for every page in [start, end]."""
        url = f"{self.base_url}/Cotizaciones/{currency.upper()}"
        offset = 0
        while True:
            params = {
                "fechadesde": start.isoformat(),
                "fechahasta": end.isoformat(),
                "limit": limit,
                "offset": offset,
            }
            payload = _check(get_json(self.session, url, params=params))
            results = payload.get("results") or []
            if not results:
                return
            yield {"url": url, "params": params}, payload
            count = (payload.get("metadata") or {}).get("resultset", {}).get("count")
            offset += len(results)
            if len(results) < limit or (count is not None and offset >= count):
                return
