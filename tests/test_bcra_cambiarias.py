from datetime import date

import pytest

from macro_ar.ingest import bcra_cambiarias as bc
from macro_ar.ingest.http import ApiError

from conftest import FakeSession, load


def test_parse_currencies_normalizes_codes_and_names():
    rows = bc.parse_currencies(load("bcra_divisas.json"))
    assert {"currency_code": "BRL", "currency_name": "REAL"} in rows
    assert [r["currency_code"] for r in rows] == ["ARS", "BRL", "EUR", "USD"]


def test_parse_quotes_flattens_days():
    rows = bc.parse_quotes(load("bcra_cotizaciones_usd.json"))
    assert len(rows) == 3
    first = rows[0]
    assert first["date"] == date(2024, 1, 4)
    assert first["currency_code"] == "USD"
    assert first["fx_ars"] == pytest.approx(810.6667)
    assert first["usd_cross"] == 1.0


def test_parse_quotes_accepts_single_day_object():
    payload = {
        "status": 200,
        "results": {
            "fecha": "2024-01-04",
            "detalle": [
                {
                    "codigoMoneda": "eur",
                    "descripcion": "EURO",
                    "tipoPase": 1.09,
                    "tipoCotizacion": 885.0,
                }
            ],
        },
    }
    rows = bc.parse_quotes(payload)
    assert rows == [
        {
            "date": date(2024, 1, 4),
            "currency_code": "EUR",
            "currency_name": "EURO",
            "fx_ars": 885.0,
            "usd_cross": 1.09,
        }
    ]


def test_parse_quotes_empty_and_null_date():
    assert bc.parse_quotes(load("bcra_cotizaciones_empty.json")) == []
    assert bc.parse_quotes({"status": 200, "results": {"fecha": None, "detalle": []}}) == []


def test_error_envelope_raises():
    with pytest.raises(ApiError):
        bc.parse_quotes(load("bcra_error.json"))


def test_quote_pages_paginates_until_short_page():
    page = load("bcra_cotizaciones_usd.json")
    page["metadata"]["resultset"]["count"] = 5
    second = {
        "status": 200,
        "metadata": {"resultset": {"count": 5}},
        "results": page["results"][:2],
    }
    session = FakeSession([page, second])
    client = bc.CambiariasClient(session=session)
    pages = list(client.quote_pages("usd", date(2024, 1, 1), date(2024, 1, 10), limit=3))
    assert len(pages) == 2
    assert [c[1]["offset"] for c in session.calls] == [0, 3]
    assert session.calls[0][0].endswith("/Cotizaciones/USD")
    assert session.calls[0][1]["fechadesde"] == "2024-01-01"


def test_quote_pages_stops_on_empty():
    session = FakeSession([load("bcra_cotizaciones_empty.json")])
    client = bc.CambiariasClient(session=session)
    assert list(client.quote_pages("BRL", date(2024, 1, 1), date(2024, 1, 2))) == []
