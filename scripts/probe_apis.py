"""Smoke-test the three APIs and show how config/variables.yml resolves (truncated output).

Run: uv run python scripts/probe_apis.py
"""

from __future__ import annotations

import json
from datetime import date, timedelta

from macro_ar.config import load_config
from macro_ar.ingest import bcra_cambiarias, bcra_monetarias, datos_gob
from macro_ar.ingest.http import ca_bundle_path


def short(obj: object, n: int = 300) -> str:
    return json.dumps(obj, ensure_ascii=False, default=str)[:n]


def main() -> None:
    cfg = load_config()
    print("CA bundle:", ca_bundle_path())
    today = date.today()

    camb = bcra_cambiarias.CambiariasClient()
    _, divisas = camb.currencies()
    print("Divisas:", len(bcra_cambiarias.parse_currencies(divisas)), "currencies")
    for _, page in camb.quote_pages("USD", today - timedelta(days=7), today):
        print("USD last 7d:", short(bcra_cambiarias.parse_quotes(page)[:2]))

    mon = bcra_monetarias.MonetariasClient()
    catalog = [v for _, p in mon.catalog_pages() for v in bcra_monetarias.parse_variables(p)]
    print("BCRA v4 catalog:", len(catalog), "variables")
    for key, var in bcra_monetarias.resolve_variables(catalog, cfg.variables).items():
        print(f"  {key:14s} -> {var.id:>4} {var.periodicity} {var.description[:70]}")

    datos = datos_gob.DatosGobClient()
    for s in cfg.datos_series:
        rows = [r for _, p in datos.series_pages(s.id) for r in datos_gob.parse_series(p)]
        print(f"IPC {s.id}: {len(rows)} rows, last {short(rows[-1:])}")


if __name__ == "__main__":
    main()
