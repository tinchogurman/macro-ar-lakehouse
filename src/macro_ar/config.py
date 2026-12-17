"""Load `config/variables.yml` (packaged in the wheel, or from the repo in dev)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import date
from importlib import resources
from pathlib import Path
from typing import Any

import yaml


@dataclass(frozen=True)
class VariableSpec:
    key: str
    match: tuple[str, ...] = ()
    exclude: tuple[str, ...] = ()
    id: int | None = None
    lookback_days: int | None = None  # overrides the block default when set


@dataclass(frozen=True)
class SeriesSpec:
    key: str
    id: str


@dataclass(frozen=True)
class Config:
    default_start: date
    currencies: tuple[str, ...]
    fx_lookback_days: int
    variables: tuple[VariableSpec, ...]
    monetary_lookback_days: int
    datos_series: tuple[SeriesSpec, ...] = field(default_factory=tuple)
    # Config block name -> critical flag. Failures of non-critical sources are
    # logged but don't fail the ingestion task.
    critical: dict[str, bool] = field(default_factory=dict)

    def variable_lookback(self, key: str) -> int:
        spec = next((v for v in self.variables if v.key == key), None)
        if spec is not None and spec.lookback_days is not None:
            return spec.lookback_days
        return self.monetary_lookback_days

    def is_critical(self, block: str) -> bool:
        return self.critical.get(block, True)


def _read_raw(path: str | os.PathLike[str] | None = None) -> dict[str, Any]:
    if path is None:
        path = os.environ.get("MACRO_AR_CONFIG")
    if path:
        return yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    packaged = resources.files("macro_ar").joinpath("config/variables.yml")
    if packaged.is_file():
        return yaml.safe_load(packaged.read_text(encoding="utf-8"))
    repo_file = Path(__file__).resolve().parents[2] / "config" / "variables.yml"
    return yaml.safe_load(repo_file.read_text(encoding="utf-8"))


def parse_config(raw: dict[str, Any]) -> Config:
    camb = raw.get("bcra_cambiarias", {})
    mon = raw.get("bcra_monetarias", {})
    datos = raw.get("datos_gob", {})
    variables = tuple(
        VariableSpec(
            key=v["key"],
            match=tuple(v.get("match") or ()),
            exclude=tuple(v.get("exclude") or ()),
            id=int(v["id"]) if v.get("id") is not None else None,
            lookback_days=(int(v["lookback_days"]) if v.get("lookback_days") is not None else None),
        )
        for v in mon.get("variables", [])
    )
    keys = [v.key for v in variables]
    if len(keys) != len(set(keys)):
        raise ValueError(f"Duplicate variable keys in config: {keys}")
    for v in variables:
        if v.id is None and not v.match:
            raise ValueError(f"Variable '{v.key}' needs either `id` or `match` terms")
    return Config(
        default_start=date.fromisoformat(str(raw.get("default_start", "2024-01-01"))),
        currencies=tuple(c.upper() for c in camb.get("currencies", ["USD"])),
        fx_lookback_days=int(camb.get("lookback_days", 0)),
        variables=variables,
        monetary_lookback_days=int(mon.get("lookback_days", 0)),
        datos_series=tuple(SeriesSpec(key=s["key"], id=s["id"]) for s in datos.get("series", [])),
        critical={
            "bcra_cambiarias": bool(camb.get("critical", True)),
            "bcra_monetarias": bool(mon.get("critical", True)),
            "datos_gob": bool(datos.get("critical", False)),
        },
    )


def load_config(path: str | os.PathLike[str] | None = None) -> Config:
    return parse_config(_read_raw(path))
