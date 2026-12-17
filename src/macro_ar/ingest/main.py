"""Ingestion entry point (`ingest` console script / Databricks python_wheel_task).

Databricks:  ingest --catalog workspace --schema macro_ar --volume raw [--backfill-from 2024-01-01]
Local:       ingest --local-dir .local [--backfill-from 2024-01-01]
"""

from __future__ import annotations

import argparse
import logging
import sys
import uuid
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from ..config import Config, load_config
from . import bcra_cambiarias, bcra_monetarias, datos_gob
from .landing import Lander
from .state import DeltaStateStore, LocalStateStore, RunResult, StateStore, plan_start

log = logging.getLogger("macro_ar.ingest")
AR_TZ = ZoneInfo("America/Argentina/Buenos_Aires")

SRC_FX = "bcra_cambiarias"
SRC_CURRENCIES = "bcra_divisas"
SRC_MONETARY = "bcra_monetarias"
SRC_IPC = "datos_gob_ipc"
ALL_SOURCES = (SRC_CURRENCIES, SRC_FX, SRC_MONETARY, SRC_IPC)
# Ingestion source -> config block that holds its `critical` flag.
SOURCE_BLOCK = {
    SRC_CURRENCIES: "bcra_cambiarias",
    SRC_FX: "bcra_cambiarias",
    SRC_MONETARY: "bcra_monetarias",
    SRC_IPC: "datos_gob",
}

Page = tuple[dict[str, Any], dict[str, Any]]


@dataclass
class Clients:
    cambiarias: Any
    monetarias: Any
    datos: Any


def _now() -> datetime:
    return datetime.now(AR_TZ)


def ingest_series(
    *,
    source: str,
    series_key: str,
    pages: Callable[[], Iterable[Page]],
    parse: Callable[[dict[str, Any]], list[dict[str, Any]]],
    lander: Lander,
    state: StateStore,
    run_id: str,
    job_run_id: str | None,
    today: date,
    start: date | None,
    end: date | None,
    update_watermark: bool = True,
) -> RunResult:
    """Fetch all pages, land each raw page, update the watermark, log the run."""
    res = RunResult(
        run_id=run_id,
        job_run_id=job_run_id,
        source=source,
        series_key=series_key,
        status="RUNNING",
        start_date=start,
        end_date=end,
        started_at=_now(),
    )
    try:
        for request, payload in pages():
            lander.write(source, series_key, request, payload, ingest_date=today)
            rows = parse(payload)
            res.files += 1
            res.rows += len(rows)
            dates = [r["date"] for r in rows if r.get("date")]
            if dates:
                res.max_date = max([*dates, res.max_date] if res.max_date else dates)
        res.status = "SUCCESS" if res.rows else "NO_DATA"
        if update_watermark and res.max_date:
            current = state.get_watermark(source, series_key)
            if current is None or res.max_date > current:
                state.set_watermark(source, series_key, res.max_date)
    except Exception as exc:
        res.status = "FAILED"
        res.error = f"{type(exc).__name__}: {exc}"
        log.exception("%s/%s failed", source, series_key)
    res.finished_at = _now()
    state.log_run(res)
    log.info(
        "%s/%s %s rows=%d files=%d max_date=%s",
        source,
        series_key,
        res.status,
        res.rows,
        res.files,
        res.max_date,
    )
    return res


def run_ingestion(
    cfg: Config,
    clients: Clients,
    lander: Lander,
    state: StateStore,
    *,
    run_id: str,
    job_run_id: str | None = None,
    backfill_from: date | None = None,
    today: date | None = None,
    sources: Iterable[str] = ALL_SOURCES,
) -> list[RunResult]:
    today = today or _now().date()
    sources = set(sources)
    common = {
        "lander": lander,
        "state": state,
        "run_id": run_id,
        "job_run_id": job_run_id,
        "today": today,
    }
    results: list[RunResult] = []

    if SRC_CURRENCIES in sources:
        results.append(
            ingest_series(
                source=SRC_CURRENCIES,
                series_key="currencies",
                pages=lambda: [clients.cambiarias.currencies()],
                parse=bcra_cambiarias.parse_currencies,
                start=None,
                end=None,
                update_watermark=False,
                **common,
            )
        )

    if SRC_FX in sources:
        for ccy in cfg.currencies:
            start = plan_start(
                state.get_watermark(SRC_FX, ccy),
                backfill_from,
                cfg.default_start,
                cfg.fx_lookback_days,
            )
            results.append(
                ingest_series(
                    source=SRC_FX,
                    series_key=ccy,
                    pages=lambda c=ccy, s=start: clients.cambiarias.quote_pages(c, s, today),
                    parse=bcra_cambiarias.parse_quotes,
                    start=start,
                    end=today,
                    **common,
                )
            )

    if SRC_MONETARY in sources:
        try:
            catalog: list[bcra_monetarias.Variable] = []
            for request, payload in clients.monetarias.catalog_pages():
                lander.write(SRC_MONETARY, "_catalog", request, payload, ingest_date=today)
                catalog.extend(bcra_monetarias.parse_variables(payload))
            resolved = bcra_monetarias.resolve_variables(catalog, cfg.variables)
        except Exception as exc:
            log.exception("BCRA monetary catalog failed")
            failed = RunResult(
                run_id=run_id,
                job_run_id=job_run_id,
                source=SRC_MONETARY,
                series_key="_catalog",
                status="FAILED",
                error=f"{type(exc).__name__}: {exc}",
                started_at=_now(),
                finished_at=_now(),
            )
            state.log_run(failed)
            results.append(failed)
            resolved = {}
        for key, var in resolved.items():
            log.info("Resolved %s -> id %s (%s)", key, var.id, var.description[:80])
            start = plan_start(
                state.get_watermark(SRC_MONETARY, key),
                backfill_from,
                cfg.default_start,
                cfg.variable_lookback(key),
            )
            end = min(today, var.last_date) if var.last_date else today
            if var.last_date and start > var.last_date:
                pages: Callable[[], Iterable[Page]] = list  # nothing new published
            else:
                pages = lambda v=var.id, s=start, e=end: clients.monetarias.series_pages(v, s, e)  # noqa: E731
            results.append(
                ingest_series(
                    source=SRC_MONETARY,
                    series_key=key,
                    pages=pages,
                    parse=bcra_monetarias.parse_series,
                    start=start,
                    end=end,
                    **common,
                )
            )

    if SRC_IPC in sources:
        for s in cfg.datos_series:
            # Monthly and tiny (~120 rows): always re-read the full series so INDEC
            # revisions and y/y windows are complete; watermark kept for observability.
            results.append(
                ingest_series(
                    source=SRC_IPC,
                    series_key=s.key,
                    pages=lambda sid=s.id: clients.datos.series_pages(sid),
                    parse=datos_gob.parse_series,
                    start=None,
                    end=None,
                    **common,
                )
            )
    return results


def blocking_failures(cfg: Config, results: Iterable[RunResult]) -> list[str]:
    """Failed series whose source is critical (these must fail the task)."""
    return [
        f"{r.source}/{r.series_key}"
        for r in results
        if r.status == "FAILED" and cfg.is_critical(SOURCE_BLOCK.get(r.source, r.source))
    ]


def _parse_date(value: str | None) -> date | None:
    value = (value or "").strip()
    return date.fromisoformat(value) if value else None


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="ingest", description=__doc__)
    p.add_argument("--catalog", default="workspace")
    p.add_argument("--schema", default="macro_ar")
    p.add_argument("--volume", default="raw")
    p.add_argument("--backfill-from", default="", help="YYYY-MM-DD; empty = incremental")
    p.add_argument("--sources", default=",".join(ALL_SOURCES))
    p.add_argument("--job-run-id", default="")
    p.add_argument("--local-dir", default="", help="Run without Spark: land + state locally")
    p.add_argument("--config", default=None)
    return p


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = build_parser().parse_args(argv)
    cfg = load_config(args.config)
    run_id = uuid.uuid4().hex
    backfill = _parse_date(args.backfill_from)
    sources = [s.strip() for s in args.sources.split(",") if s.strip()]
    unknown = set(sources) - set(ALL_SOURCES)
    if unknown:
        raise SystemExit(f"Unknown sources: {sorted(unknown)}")

    state: StateStore
    if args.local_dir:
        base = Path(args.local_dir)
        lander = Lander(base / "raw", run_id)
        state = LocalStateStore(base / "state.json")
    else:
        from pyspark.sql import SparkSession  # provided by Databricks runtime

        spark = SparkSession.builder.getOrCreate()
        lander = Lander(f"/Volumes/{args.catalog}/{args.schema}/{args.volume}", run_id)
        state = DeltaStateStore(spark, args.catalog, args.schema)

    clients = Clients(
        cambiarias=bcra_cambiarias.CambiariasClient(),
        monetarias=bcra_monetarias.MonetariasClient(),
        datos=datos_gob.DatosGobClient(),
    )
    results = run_ingestion(
        cfg,
        clients,
        lander,
        state,
        run_id=run_id,
        job_run_id=args.job_run_id or None,
        backfill_from=backfill,
        sources=sources,
    )
    failed = [f"{r.source}/{r.series_key}" for r in results if r.status == "FAILED"]
    blocking = blocking_failures(cfg, results)
    total = sum(r.rows for r in results)
    log.info("run %s done: %d series, %d rows, %d failed", run_id, len(results), total, len(failed))
    tolerated = sorted(set(failed) - set(blocking))
    if tolerated:
        log.warning("Non-critical sources failed (logged, task not failed): %s", tolerated)
    if blocking:
        # python_wheel_task ignores return values: raise so the task is marked FAILED.
        # Successful series were already landed; the pipeline task runs with run_if=ALL_DONE.
        raise SystemExit(f"Failed critical series: {', '.join(blocking)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
