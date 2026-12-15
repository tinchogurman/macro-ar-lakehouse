"""BCRA Estadísticas Monetarias v4.0 client (v3 is deprecated).

Docs: https://www.bcra.gob.ar/documentacion-apis/?fileName=estadisticas-monetarias-v4
- GET /monetarias                      -> variables catalog (offset/limit)
- GET /monetarias/{id}?desde&hasta&offset&limit (limit max 3000) -> history
"""

from __future__ import annotations

import logging
import unicodedata
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import date
from typing import Any

import requests

from ..config import VariableSpec
from .http import ApiError, build_session, get_json

log = logging.getLogger(__name__)

BASE_URL = "https://api.bcra.gob.ar/estadisticas/v4.0"
CATALOG_LIMIT = 1000
SERIES_LIMIT = 3000


@dataclass(frozen=True)
class Variable:
    id: int
    description: str
    category: str | None = None
    periodicity: str | None = None
    unit: str | None = None
    first_date: date | None = None
    last_date: date | None = None


def _check(payload: dict[str, Any]) -> dict[str, Any]:
    if payload.get("status", 200) != 200:
        raise ApiError(f"BCRA monetarias error: {payload.get('errorMessages')}")
    return payload


def _d(value: Any) -> date | None:
    return date.fromisoformat(str(value)[:10]) if value else None


def normalize(text: str) -> str:
    """Casefold and strip accents: 'Política' -> 'politica'."""
    nfkd = unicodedata.normalize("NFKD", text or "")
    return "".join(c for c in nfkd if not unicodedata.combining(c)).casefold()


def parse_variables(payload: dict[str, Any]) -> list[Variable]:
    out = []
    for item in _check(payload).get("results") or []:
        out.append(
            Variable(
                id=int(item["idVariable"]),
                description=(item.get("descripcion") or "").strip(),
                category=item.get("categoria"),
                periodicity=item.get("periodicidad"),
                unit=item.get("unidadExpresion"),
                first_date=_d(item.get("primerFechaInformada")),
                last_date=_d(item.get("ultFechaInformada")),
            )
        )
    return out


def parse_series(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """`/monetarias/{id}` page -> [{variable_id, date, value}]."""
    rows = []
    for res in _check(payload).get("results") or []:
        vid = int(res["idVariable"])
        for d in res.get("detalle") or []:
            if d.get("fecha") is None:
                continue
            rows.append({"variable_id": vid, "date": _d(d["fecha"]), "value": d.get("valor")})
    return rows


def resolve_variables(
    catalog: Iterable[Variable], specs: Iterable[VariableSpec]
) -> dict[str, Variable]:
    """Map config keys to catalog variables by pinned id or by name terms.

    Ties are broken by preferring daily series, then the shortest description.
    """
    catalog = list(catalog)
    by_id = {v.id: v for v in catalog}
    resolved: dict[str, Variable] = {}
    for spec in specs:
        if spec.id is not None:
            if spec.id not in by_id:
                raise LookupError(f"{spec.key}: pinned id {spec.id} not in BCRA catalog")
            resolved[spec.key] = by_id[spec.id]
            continue
        inc = [normalize(t) for t in spec.match]
        exc = [normalize(t) for t in spec.exclude]
        candidates = [
            v
            for v in catalog
            if all(t in normalize(v.description) for t in inc)
            and not any(t in normalize(v.description) for t in exc)
        ]
        if not candidates:
            raise LookupError(f"{spec.key}: no BCRA variable matches {spec.match} / {spec.exclude}")
        candidates.sort(key=lambda v: (v.periodicity != "D", len(v.description), v.id))
        chosen = candidates[0]
        if len(candidates) > 1:
            others = ", ".join(f"{v.id}:{v.description[:50]}" for v in candidates[1:4])
            log.warning(
                "%s: %d matches, chose %s (others: %s)",
                spec.key,
                len(candidates),
                chosen.id,
                others,
            )
        resolved[spec.key] = chosen
    return resolved


class MonetariasClient:
    def __init__(self, session: requests.Session | None = None, base_url: str = BASE_URL):
        self.session = session or build_session()
        self.base_url = base_url.rstrip("/")

    def catalog_pages(self) -> Iterator[tuple[dict[str, Any], dict[str, Any]]]:
        url = f"{self.base_url}/monetarias"
        offset = 0
        while True:
            params = {"offset": offset, "limit": CATALOG_LIMIT}
            payload = _check(get_json(self.session, url, params=params))
            results = payload.get("results") or []
            if not results:
                return
            yield {"url": url, "params": params}, payload
            offset += len(results)
            if len(results) < CATALOG_LIMIT:
                return

    def series_pages(
        self, variable_id: int, start: date, end: date, limit: int = SERIES_LIMIT
    ) -> Iterator[tuple[dict[str, Any], dict[str, Any]]]:
        url = f"{self.base_url}/monetarias/{variable_id}"
        offset = 0
        while True:
            params = {
                "desde": start.isoformat(),
                "hasta": end.isoformat(),
                "offset": offset,
                "limit": limit,
            }
            payload = _check(get_json(self.session, url, params=params))
            n = sum(len(r.get("detalle") or []) for r in payload.get("results") or [])
            if n == 0:
                return
            yield {"url": url, "params": params}, payload
            offset += n
            if n < limit:
                return
