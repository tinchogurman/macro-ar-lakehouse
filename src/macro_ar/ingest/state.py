"""Incremental state (watermarks) and run log.

- `DeltaStateStore`: Unity Catalog Delta tables `ops_watermarks` / `ops_run_log`
  (used in the Databricks job).
- `LocalStateStore`: a JSON file (local runs and tests, no Spark needed).
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol


@dataclass
class RunResult:
    run_id: str
    job_run_id: str | None
    source: str
    series_key: str
    status: str  # SUCCESS | NO_DATA | FAILED
    rows: int = 0
    files: int = 0
    start_date: date | None = None
    end_date: date | None = None
    max_date: date | None = None
    error: str | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None


class StateStore(Protocol):
    def get_watermark(self, source: str, series_key: str) -> date | None: ...
    def set_watermark(self, source: str, series_key: str, last_date: date) -> None: ...
    def log_run(self, result: RunResult) -> None: ...


def plan_start(
    watermark: date | None,
    backfill_from: date | None,
    default_start: date,
    lookback_days: int = 0,
) -> date:
    """First date to request.

    backfill wins; else (watermark + 1 - lookback); else the configured default.
    """
    if backfill_from is not None:
        return backfill_from
    if watermark is not None:
        return watermark + timedelta(days=1 - lookback_days)
    return default_start


def _json_default(o: Any) -> str:
    if isinstance(o, date | datetime):
        return o.isoformat()
    raise TypeError(type(o))


class LocalStateStore:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if not self.path.exists():
            self._save({"watermarks": {}, "runs": []})

    def _load(self) -> dict[str, Any]:
        return json.loads(self.path.read_text(encoding="utf-8"))

    def _save(self, data: dict[str, Any]) -> None:
        self.path.write_text(json.dumps(data, indent=2, default=_json_default), encoding="utf-8")

    def get_watermark(self, source: str, series_key: str) -> date | None:
        v = self._load()["watermarks"].get(f"{source}/{series_key}")
        return date.fromisoformat(v) if v else None

    def set_watermark(self, source: str, series_key: str, last_date: date) -> None:
        data = self._load()
        data["watermarks"][f"{source}/{series_key}"] = last_date.isoformat()
        self._save(data)

    def log_run(self, result: RunResult) -> None:
        data = self._load()
        data["runs"].append(asdict(result))
        self._save(data)


RUN_LOG_DDL = """
run_id STRING, job_run_id STRING, source STRING, series_key STRING, status STRING,
rows BIGINT, files INT, start_date DATE, end_date DATE, max_date DATE, error STRING,
started_at TIMESTAMP, finished_at TIMESTAMP
"""


class DeltaStateStore:
    """Watermarks and run log as Delta tables in `<catalog>.<schema>`."""

    def __init__(self, spark: Any, catalog: str, schema: str):
        self.spark = spark
        self.wm = f"`{catalog}`.`{schema}`.ops_watermarks"
        self.log = f"`{catalog}`.`{schema}`.ops_run_log"
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {self.wm} (source STRING NOT NULL, "
            "series_key STRING NOT NULL, last_date DATE, updated_at TIMESTAMP) "
            "COMMENT 'Last loaded observation date per source/series (incremental ingestion)'"
        )
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {self.log} ({RUN_LOG_DDL}) "
            "COMMENT 'One row per ingestion attempt per source/series'"
        )

    def get_watermark(self, source: str, series_key: str) -> date | None:
        rows = self.spark.sql(
            f"SELECT last_date FROM {self.wm} WHERE source = :source AND series_key = :key",
            args={"source": source, "key": series_key},
        ).collect()
        return rows[0][0] if rows else None

    def set_watermark(self, source: str, series_key: str, last_date: date) -> None:
        self.spark.sql(
            f"""
            MERGE INTO {self.wm} t
            USING (SELECT :source AS source, :key AS series_key, CAST(:d AS DATE) AS last_date) s
            ON t.source = s.source AND t.series_key = s.series_key
            WHEN MATCHED THEN UPDATE SET last_date = s.last_date, updated_at = current_timestamp()
            WHEN NOT MATCHED THEN INSERT (source, series_key, last_date, updated_at)
              VALUES (s.source, s.series_key, s.last_date, current_timestamp())
            """,
            args={"source": source, "key": series_key, "d": last_date.isoformat()},
        )

    def log_run(self, result: RunResult) -> None:
        row = asdict(result)
        if row["error"]:
            row["error"] = row["error"][:2000]
        df = self.spark.createDataFrame([row], schema=RUN_LOG_DDL)
        df.write.mode("append").saveAsTable(self.log.replace("`", ""))
