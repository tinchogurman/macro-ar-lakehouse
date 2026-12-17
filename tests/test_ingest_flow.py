"""End-to-end ingestion with fake clients: landing layout, watermarks, run log."""

import json
from datetime import date, datetime, timedelta

from macro_ar.config import load_config
from macro_ar.ingest import main
from macro_ar.ingest.landing import Lander, landing_path
from macro_ar.ingest.state import LocalStateStore, plan_start

from conftest import load


class FakeCambiarias:
    def __init__(self):
        self.calls = []

    def currencies(self):
        return {"url": "divisas"}, load("bcra_divisas.json")

    def quote_pages(self, ccy, start, end):
        self.calls.append((ccy, start, end))
        if ccy == "USD":
            yield {"url": "usd", "params": {}}, load("bcra_cotizaciones_usd.json")


class FakeMonetarias:
    def __init__(self):
        self.calls = []

    def catalog_pages(self):
        yield {"url": "catalog"}, load("bcra_monetarias_catalog.json")

    def series_pages(self, vid, start, end):
        self.calls.append((vid, start, end))
        if vid == 1:
            yield {"url": "s1"}, load("bcra_monetarias_series.json")
        if vid == 27:
            yield {"url": "s27"}, load("bcra_monetarias_inflation.json")


class FakeDatos:
    def series_pages(self, sid):
        yield {"url": "ipc"}, load("datos_ipc.json")


class BrokenDatos:
    def series_pages(self, sid):
        raise RuntimeError("boom")
        yield  # pragma: no cover


class BrokenMonetarias(FakeMonetarias):
    def catalog_pages(self):
        raise RuntimeError("BCRA down")
        yield  # pragma: no cover


def _run(tmp_path, datos=None, backfill=None, today=date(2024, 1, 5), mon=None):
    state = LocalStateStore(tmp_path / "state.json")
    lander = Lander(tmp_path / "raw", "abcdef1234", clock=lambda: datetime(2024, 1, 5, 12, 0, 0))
    camb, mon = FakeCambiarias(), mon or FakeMonetarias()
    clients = main.Clients(cambiarias=camb, monetarias=mon, datos=datos or FakeDatos())
    results = main.run_ingestion(
        load_config(),
        clients,
        lander,
        state,
        run_id="abcdef1234",
        backfill_from=backfill,
        today=today,
    )
    return results, state, camb, mon


def test_plan_start():
    d0 = date(2024, 1, 1)
    assert plan_start(None, None, d0) == d0
    assert plan_start(date(2024, 3, 10), None, d0) == date(2024, 3, 11)
    assert plan_start(date(2024, 3, 10), None, d0, lookback_days=3) == date(2024, 3, 8)
    assert plan_start(date(2024, 3, 10), date(2023, 6, 1), d0, 3) == date(2023, 6, 1)


def test_landing_path_layout():
    p = landing_path(
        "/Volumes/workspace/macro_ar/raw",
        "bcra_cambiarias",
        "USD",
        date(2024, 1, 5),
        datetime(2024, 1, 5, 9, 8, 7),
        "abcdef1234",
        3,
    )
    assert p.as_posix() == (
        "/Volumes/workspace/macro_ar/raw/bcra_cambiarias/ingest_date=2024-01-05/"
        "USD__090807_abcdef12_0003.json"
    )


def test_full_run_lands_files_and_sets_watermarks(tmp_path):
    results, state, camb, _ = _run(tmp_path)
    by_key = {(r.source, r.series_key): r for r in results}
    assert by_key[("bcra_cambiarias", "USD")].rows == 3
    assert by_key[("bcra_cambiarias", "EUR")].status == "NO_DATA"
    assert by_key[("bcra_monetarias", "reserves")].max_date == date(2024, 1, 4)
    assert by_key[("datos_gob_ipc", "ipc_nacional")].rows == 3
    assert all(r.status != "FAILED" for r in results)

    assert state.get_watermark("bcra_cambiarias", "USD") == date(2024, 1, 4)
    assert state.get_watermark("bcra_cambiarias", "EUR") is None
    assert state.get_watermark("datos_gob_ipc", "ipc_nacional") == date(2024, 1, 1)

    files = sorted((tmp_path / "raw").rglob("*.json"))
    assert not list((tmp_path / "raw").rglob("*.tmp"))
    sources = {f.relative_to(tmp_path / "raw").parts[0] for f in files}
    assert sources == {"bcra_divisas", "bcra_cambiarias", "bcra_monetarias", "datos_gob_ipc"}
    env = json.loads(files[0].read_text(encoding="utf-8"))
    assert set(env) == {
        "source",
        "series_key",
        "run_id",
        "fetched_at",
        "ingest_date",
        "request",
        "payload",
    }
    assert all(f.parent.name == "ingest_date=2024-01-05" for f in files)

    # first run starts at the configured default (2024-01-01)
    assert camb.calls[0] == ("USD", date(2024, 1, 1), date(2024, 1, 5))


def test_incremental_run_uses_watermark_with_lookback(tmp_path):
    _run(tmp_path)
    _, _, camb, mon = _run(tmp_path, today=date(2024, 1, 10))
    usd = next(c for c in camb.calls if c[0] == "USD")
    assert usd[1] == date(2024, 1, 4) + timedelta(days=1 - 3)
    reserves = next(c for c in mon.calls if c[0] == 1)
    assert reserves[1] == date(2024, 1, 4) + timedelta(days=1 - 7)


def test_backfill_overrides_and_never_moves_watermark_back(tmp_path):
    _run(tmp_path)
    state = LocalStateStore(tmp_path / "state.json")
    state.set_watermark("bcra_cambiarias", "USD", date(2024, 6, 1))
    _, state, camb, _ = _run(tmp_path, backfill=date(2023, 1, 1))
    assert camb.calls[0][1] == date(2023, 1, 1)
    assert state.get_watermark("bcra_cambiarias", "USD") == date(2024, 6, 1)


def test_monetary_variable_with_no_new_data_skips_request(tmp_path):
    state = LocalStateStore(tmp_path / "state.json")
    state.set_watermark("bcra_monetarias", "monetary_base", date(2024, 1, 20))
    _, _, _, mon = _run(tmp_path)
    assert 15 not in [c[0] for c in mon.calls]  # last_date 2024-01-03 < planned start


def test_failure_is_logged_and_isolated(tmp_path):
    results, state, _, _ = _run(tmp_path, datos=BrokenDatos())
    failed = [r for r in results if r.status == "FAILED"]
    assert [(r.source, r.series_key) for r in failed] == [("datos_gob_ipc", "ipc_nacional")]
    assert "boom" in failed[0].error
    runs = json.loads((tmp_path / "state.json").read_text())["runs"]
    assert len(runs) == len(results)
    assert state.get_watermark("bcra_cambiarias", "USD") == date(2024, 1, 4)


def test_monthly_variable_uses_own_lookback_and_gets_month_end_value(tmp_path):
    # Watermark at Nov 30 (month end); next run must still fetch the Dec 31 value.
    state = LocalStateStore(tmp_path / "state.json")
    state.set_watermark("bcra_monetarias", "inflation_mom", date(2023, 11, 30))
    results, state, _, mon = _run(tmp_path)
    call = next(c for c in mon.calls if c[0] == 27)
    assert call[1] == date(2023, 11, 30) + timedelta(days=1 - 62)  # per-variable lookback
    assert call[2] == date(2023, 12, 31)  # capped at the catalog's last reported date
    infl = next(r for r in results if r.series_key == "inflation_mom")
    assert infl.status == "SUCCESS" and infl.max_date == date(2023, 12, 31)
    assert state.get_watermark("bcra_monetarias", "inflation_mom") == date(2023, 12, 31)


def test_non_critical_failure_does_not_fail_the_run(tmp_path):
    results, _, _, _ = _run(tmp_path, datos=BrokenDatos())
    assert any(r.status == "FAILED" for r in results)  # still logged in ops_run_log
    assert main.blocking_failures(load_config(), results) == []


def test_critical_failure_fails_the_run(tmp_path):
    results, _, _, _ = _run(tmp_path, mon=BrokenMonetarias())
    assert main.blocking_failures(load_config(), results) == ["bcra_monetarias/_catalog"]
