from datetime import date

from macro_ar.ingest import datos_gob

from conftest import FakeSession, load


def test_parse_series_drops_nulls():
    rows = datos_gob.parse_series(load("datos_ipc.json"))
    assert rows == [
        {"date": date(2023, 11, 1), "value": 1531.4},
        {"date": date(2023, 12, 1), "value": 1924.1},
        {"date": date(2024, 1, 1), "value": 2335.9},
    ]


def test_series_pages_params_and_stop():
    session = FakeSession([load("datos_ipc.json")])
    client = datos_gob.DatosGobClient(session=session)
    pages = list(client.series_pages("148.3_INIVELNAL_DICI_M_26", start=date(2023, 11, 1)))
    assert len(pages) == 1
    params = session.calls[0][1]
    assert params["ids"] == "148.3_INIVELNAL_DICI_M_26"
    assert params["start_date"] == "2023-11-01"
    assert params["start"] == 0
