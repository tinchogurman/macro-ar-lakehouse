"""Shared HTTP session: retries with exponential backoff and a verified CA bundle.

TLS: we always verify. Some gov.ar servers have historically served an
incomplete certificate chain (missing intermediate). Python does not do AIA
fetching, so instead of `verify=False` we build a bundle = certifi roots +
any extra PEM files shipped in `macro_ar/ingest/certs/` (public intermediates
only). See DECISIONS.md.
"""

from __future__ import annotations

import functools
import hashlib
import logging
import tempfile
from pathlib import Path
from typing import Any

import certifi
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

log = logging.getLogger(__name__)

CERTS_DIR = Path(__file__).parent / "certs"
USER_AGENT = "macro-ar-lakehouse/0.1 (portfolio project; python-requests)"
# Retry only transient server errors (plus connect/read timeouts, see build_session).
# 4xx (e.g. a Cloudflare 403 challenge) won't fix itself on retry, so fail fast.
RETRY_STATUSES = (500, 502, 503, 504)


class ApiError(RuntimeError):
    """Raised when an API answers with a non-success status or envelope."""


@functools.lru_cache(maxsize=4)
def ca_bundle_path(certs_dir: Path = CERTS_DIR) -> str:
    """Return certifi's bundle, extended with any `*.pem` in `certs_dir`."""
    extras = sorted(certs_dir.glob("*.pem")) if certs_dir.exists() else []
    if not extras:
        return certifi.where()
    parts = [Path(certifi.where()).read_text(encoding="utf-8")]
    parts += [p.read_text(encoding="utf-8").strip() + "\n" for p in extras]
    content = "\n".join(parts)
    digest = hashlib.sha256(content.encode()).hexdigest()[:12]
    bundle = Path(tempfile.gettempdir()) / f"macro_ar_ca_{digest}.pem"
    if not bundle.exists():
        bundle.write_text(content, encoding="utf-8")
    log.info("Using CA bundle %s (certifi + %d extra cert file(s))", bundle, len(extras))
    return str(bundle)


def build_session(total_retries: int = 5, backoff_factor: float = 1.0) -> requests.Session:
    retry = Retry(
        total=total_retries,
        connect=total_retries,
        read=total_retries,
        status=total_retries,
        backoff_factor=backoff_factor,
        status_forcelist=RETRY_STATUSES,
        allowed_methods=frozenset({"GET"}),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    session = requests.Session()
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})
    session.verify = ca_bundle_path()
    return session


def get_json(
    session: requests.Session,
    url: str,
    params: dict[str, Any] | None = None,
    timeout: float = 30.0,
) -> dict[str, Any]:
    resp = session.get(url, params=params, timeout=timeout)
    if resp.status_code >= 400:
        snippet = resp.text[:300].replace("\n", " ")
        raise ApiError(f"GET {resp.url} -> HTTP {resp.status_code}: {snippet}")
    try:
        return resp.json()
    except ValueError as exc:
        raise ApiError(f"GET {resp.url} returned non-JSON body") from exc
