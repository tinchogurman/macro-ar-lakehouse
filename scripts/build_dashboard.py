"""Generate dashboards/macro_ar.lvdash.json (AI/BI dashboard) from a compact spec.

Run: uv run python scripts/build_dashboard.py
"""

from __future__ import annotations

import json
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "dashboards" / "macro_ar.lvdash.json"

DATASETS = {
    "fx": ("FX daily", "SELECT date, currency_code, fx_ars FROM fx_daily"),
    "kpi": (
        "Latest KPIs",
        "SELECT\n"
        "  (SELECT max_by(fx_ars, date) FROM fx_daily WHERE currency_code = 'USD') AS usd_last,\n"
        "  (SELECT max_by(inflation_mom, month) * 100 FROM macro_monthly"
        " WHERE inflation_mom IS NOT NULL) AS inflation_mom_last,\n"
        "  (SELECT max_by(inflation_yoy, month) * 100 FROM macro_monthly"
        " WHERE inflation_yoy IS NOT NULL) AS inflation_yoy_last,\n"
        "  (SELECT max_by(value, date) FROM bcra_variables_daily"
        " WHERE variable_key = 'reserves') AS reserves_last",
    ),
    "infl_vs_fx": (
        "Inflation vs FX change (monthly)",
        "SELECT month, 'Inflation m/m (IPC)' AS metric, inflation_mom * 100 AS pct\n"
        "FROM macro_monthly WHERE inflation_mom IS NOT NULL\n"
        "UNION ALL\n"
        "SELECT month, 'USD change m/m (end of month)' AS metric, fx_change_mom * 100 AS pct\n"
        "FROM macro_monthly WHERE fx_change_mom IS NOT NULL",
    ),
    "real_fx": (
        "Real FX index",
        "SELECT month, real_fx_index FROM macro_monthly WHERE real_fx_index IS NOT NULL",
    ),
    "reserves": (
        "BCRA reserves",
        "SELECT date, value AS reserves_musd FROM bcra_variables_daily"
        " WHERE variable_key = 'reserves'",
    ),
}


def dataset(name: str) -> dict:
    display, sql = DATASETS[name]
    lines = sql.split("\n")
    return {
        "name": name,
        "displayName": display,
        "queryLines": [ln + ("\n" if i < len(lines) - 1 else "") for i, ln in enumerate(lines)],
    }


def fields(*names: str) -> list[dict]:
    return [{"name": n, "expression": f"`{n}`"} for n in names]


def line(name, ds, x, y, title, color=None, x_title=None, y_title=None, pos=(0, 0, 6, 6)):
    enc = {
        "x": {"fieldName": x, "scale": {"type": "temporal"}, "displayName": x_title or x},
        "y": {"fieldName": y, "scale": {"type": "quantitative"}, "displayName": y_title or y},
    }
    cols = [x, y]
    if color:
        enc["color"] = {"fieldName": color, "scale": {"type": "categorical"}, "displayName": color}
        cols.append(color)
    return widget(name, ds, cols, "line", enc, title, pos)


def counter(name, ds, field, title, pos):
    enc = {"value": {"fieldName": field, "displayName": title}}
    return widget(name, ds, [field], "counter", enc, title, pos)


def widget(name, ds, cols, wtype, enc, title, pos):
    x, y, w, h = pos
    return {
        "widget": {
            "name": name,
            "queries": [
                {
                    "name": "main_query",
                    "query": {"datasetName": ds, "fields": fields(*cols), "disaggregated": True},
                }
            ],
            "spec": {
                "version": 2 if wtype == "counter" else 3,
                "widgetType": wtype,
                "encodings": enc,
                "frame": {"showTitle": True, "title": title},
            },
        },
        "position": {"x": x, "y": y, "width": w, "height": h},
    }


def text(name, md, pos):
    x, y, w, h = pos
    return {
        "widget": {"name": name, "multilineTextboxSpec": {"lines": md}},
        "position": {"x": x, "y": y, "width": w, "height": h},
    }


def build() -> dict:
    layout = [
        text(
            "title",
            [
                "## Argentina Macro Monitor\n",
                "BCRA official FX & monetary variables, INDEC CPI. Source tables: "
                "`fx_daily`, `macro_monthly`, `bcra_variables_daily`.",
            ],
            (0, 0, 6, 2),
        ),
        counter("kpi_usd", "kpi", "usd_last", "USD official (ARS)", (0, 2, 2, 3)),
        counter("kpi_infl_mom", "kpi", "inflation_mom_last", "Inflation m/m (%)", (2, 2, 1, 3)),
        counter("kpi_infl_yoy", "kpi", "inflation_yoy_last", "Inflation y/y (%)", (3, 2, 1, 3)),
        counter("kpi_reserves", "kpi", "reserves_last", "Reserves (USD M)", (4, 2, 2, 3)),
        line(
            "fx_trend",
            "fx",
            "date",
            "fx_ars",
            "Official FX: ARS per unit",
            color="currency_code",
            x_title="Date",
            y_title="ARS",
            pos=(0, 5, 6, 7),
        ),
        line(
            "infl_vs_fx",
            "infl_vs_fx",
            "month",
            "pct",
            "Monthly inflation vs USD change (%)",
            color="metric",
            x_title="Month",
            y_title="%",
            pos=(0, 12, 3, 7),
        ),
        line(
            "real_fx",
            "real_fx",
            "month",
            "real_fx_index",
            "Real FX index (USD / IPC, first month = 100)",
            x_title="Month",
            y_title="Index",
            pos=(3, 12, 3, 7),
        ),
        line(
            "reserves",
            "reserves",
            "date",
            "reserves_musd",
            "BCRA gross reserves (USD M)",
            x_title="Date",
            y_title="USD M",
            pos=(0, 19, 6, 6),
        ),
    ]
    return {
        "datasets": [dataset(n) for n in DATASETS],
        "pages": [
            {
                "name": "overview",
                "displayName": "Overview",
                "pageType": "PAGE_TYPE_CANVAS",
                "layout": layout,
            }
        ],
    }


if __name__ == "__main__":
    OUT.write_text(json.dumps(build(), indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"wrote {OUT}")
