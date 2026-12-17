from pathlib import Path

import certifi
import pytest

from macro_ar.config import parse_config
from macro_ar.ingest import http

from conftest import FakeSession


def test_ca_bundle_defaults_to_certifi(tmp_path):
    assert http.ca_bundle_path(tmp_path / "nope") == certifi.where()


def test_ca_bundle_appends_extra_pems(tmp_path):
    extra = "-----BEGIN CERTIFICATE-----\nFAKEINTERMEDIATE\n-----END CERTIFICATE-----"
    (tmp_path / "x.pem").write_text(extra, encoding="utf-8")
    path = http.ca_bundle_path(tmp_path)
    content = Path(path).read_text(encoding="utf-8")
    assert content.endswith(extra + "\n")
    assert len(content) > len(extra) + 1000  # certifi roots kept


def test_session_verifies_tls_and_retries():
    s = http.build_session(total_retries=3)
    assert s.verify  # never False
    retry = s.get_adapter("https://api.bcra.gob.ar").max_retries
    assert retry.total == 3
    assert retry.connect == 3 and retry.read == 3  # timeouts / dropped connections


def test_retries_only_server_errors_not_4xx():
    retry = http.build_session().get_adapter("https://apis.datos.gob.ar").max_retries
    assert retry.is_retry("GET", 503)
    assert not retry.is_retry("GET", 403)  # e.g. Cloudflare challenge: fail fast
    assert not retry.is_retry("GET", 404)
    assert all(code >= 500 for code in retry.status_forcelist)


def test_get_json_raises_on_http_error():
    session = FakeSession([{"status": 404, "errorMessages": ["not found"]}])
    with pytest.raises(http.ApiError, match="404"):
        http.get_json(session, "https://x")


def test_config_validation():
    with pytest.raises(ValueError, match="Duplicate"):
        parse_config(
            {"bcra_monetarias": {"variables": [{"key": "a", "id": 1}, {"key": "a", "id": 2}]}}
        )
    with pytest.raises(ValueError, match="needs either"):
        parse_config({"bcra_monetarias": {"variables": [{"key": "a"}]}})
    cfg = parse_config({"bcra_cambiarias": {"currencies": ["usd"]}})
    assert cfg.currencies == ("USD",)


def test_variable_lookback_and_critical_flags():
    cfg = parse_config(
        {
            "bcra_monetarias": {
                "lookback_days": 7,
                "variables": [{"key": "a", "id": 1}, {"key": "m", "id": 27, "lookback_days": 62}],
            },
            "datos_gob": {"critical": False},
        }
    )
    assert cfg.variable_lookback("a") == 7
    assert cfg.variable_lookback("m") == 62
    assert cfg.is_critical("bcra_monetarias") is True
    assert cfg.is_critical("datos_gob") is False
