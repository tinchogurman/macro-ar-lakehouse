"""Write raw API responses to the landing zone (UC Volume or a local folder).

Layout: {base}/{source}/ingest_date=YYYY-MM-DD/{series_key}__{HHMMSS}_{run}_{n}.json
Each file is ONE single-line JSON envelope; the API body is kept verbatim in
`payload` so bronze is a faithful copy of what the source returned.
"""

from __future__ import annotations

import json
import re
from datetime import date, datetime
from pathlib import Path
from typing import Any

_SAFE = re.compile(r"[^A-Za-z0-9_.-]+")


def landing_path(
    base: str | Path,
    source: str,
    series_key: str,
    ingest_date: date,
    ts: datetime,
    run_id: str,
    seq: int,
) -> Path:
    name = f"{_SAFE.sub('_', series_key)}__{ts:%H%M%S}_{run_id[:8]}_{seq:04d}.json"
    return Path(base) / source / f"ingest_date={ingest_date.isoformat()}" / name


def make_envelope(
    source: str,
    series_key: str,
    request: dict[str, Any],
    payload: Any,
    fetched_at: datetime,
    ingest_date: date,
    run_id: str,
) -> dict[str, Any]:
    return {
        "source": source,
        "series_key": series_key,
        "run_id": run_id,
        "fetched_at": fetched_at.isoformat(),
        "ingest_date": ingest_date.isoformat(),
        "request": request,
        "payload": payload,
    }


class Lander:
    def __init__(self, base: str | Path, run_id: str, clock=datetime.now):
        self.base = Path(base)
        self.run_id = run_id
        self.clock = clock
        self._seq = 0

    def write(
        self,
        source: str,
        series_key: str,
        request: dict[str, Any],
        payload: Any,
        ingest_date: date,
    ) -> Path:
        now = self.clock()
        self._seq += 1
        path = landing_path(self.base, source, series_key, ingest_date, now, self.run_id, self._seq)
        path.parent.mkdir(parents=True, exist_ok=True)
        env = make_envelope(source, series_key, request, payload, now, ingest_date, self.run_id)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(env, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        tmp.replace(path)  # atomic rename so Auto Loader never sees partial files
        return path
