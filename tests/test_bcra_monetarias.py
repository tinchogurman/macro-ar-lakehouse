from datetime import date

import pytest

from macro_ar.config import VariableSpec, load_config
from macro_ar.ingest import bcra_monetarias as bm

from conftest import FakeSession, load


@pytest.fixture
def catalog():
    return bm.parse_variables(load("bcra_monetarias_catalog.json"))


def test_parse_variables(catalog):
    assert len(catalog) == 8
    reserves = next(v for v in catalog if v.id == 1)
    assert reserves.periodicity == "D"
    assert reserves.last_date == date(2024, 1, 4)


def test_normalize_strips_accents():
    assert bm.normalize("Tasa de Política Monetaria") == "tasa de politica monetaria"


def test_resolve_with_repo_config(catalog):
    cfg = load_config()
    resolved = bm.resolve_variables(catalog, cfg.variables)
    assert {k: v.id for k, v in resolved.items()} == {
        "reserves": 1,
        "monetary_base": 15,
        "policy_rate": 160,
        "a3500": 5,
        "inflation_mom": 27,
        "inflation_yoy": 28,
    }
    assert next(v for v in catalog if v.id == 27).periodicity == "M"


def test_resolve_pinned_id_and_errors(catalog):
    assert bm.resolve_variables(catalog, [VariableSpec("x", id=74)])["x"].id == 74
    with pytest.raises(LookupError):
        bm.resolve_variables(catalog, [VariableSpec("x", id=9999)])
    with pytest.raises(LookupError):
        bm.resolve_variables(catalog, [VariableSpec("x", match=("no existe",))])


def test_resolve_tie_break_prefers_shorter_description(catalog):
    spec = VariableSpec("reserves", match=("reservas internacionales",))
    assert bm.resolve_variables(catalog, [spec])["reserves"].id == 74  # shorter wins w/o exclude


def test_parse_series():
    rows = bm.parse_series(load("bcra_monetarias_series.json"))
    assert rows[0] == {"variable_id": 1, "date": date(2024, 1, 4), "value": 23083.0}
    assert len(rows) == 3


def test_series_pages_offset_pagination():
    full = load("bcra_monetarias_series.json")
    tail = {
        "status": 200,
        "results": [{"idVariable": 1, "detalle": [{"fecha": "2024-01-01", "valor": 1.0}]}],
    }
    session = FakeSession([full, tail])
    client = bm.MonetariasClient(session=session)
    pages = list(client.series_pages(1, date(2024, 1, 1), date(2024, 1, 4), limit=3))
    assert len(pages) == 2
    assert [c[1]["offset"] for c in session.calls] == [0, 3]
    assert session.calls[0][0].endswith("/estadisticas/v4.0/monetarias/1")


def test_catalog_pages_single_page():
    session = FakeSession([load("bcra_monetarias_catalog.json")])
    pages = list(bm.MonetariasClient(session=session).catalog_pages())
    assert len(pages) == 1


def test_parse_monthly_series_keeps_month_end_dates_and_percent_values():
    rows = bm.parse_series(load("bcra_monetarias_inflation.json"))
    assert [r["date"] for r in rows] == [date(2023, 12, 31), date(2023, 11, 30), date(2023, 10, 31)]
    assert rows[0] == {"variable_id": 27, "date": date(2023, 12, 31), "value": 25.5}  # percent
