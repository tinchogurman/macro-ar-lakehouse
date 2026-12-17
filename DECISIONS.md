# Decisions

Decisions taken without asking, with the reasoning. Newest at the bottom.

## Sources and APIs
1. **BCRA Monetarias v4.0** (`https://api.bcra.gob.ar/estadisticas/v4.0`), as v3 is deprecated.
   Catalog `/monetarias` (limit 1000), history `/monetarias/{id}?desde&hasta&offset&limit`
   (limit max 3000). Checked against the official v4 manual.
2. **BCRA Cambiarias v1.0** (`/estadisticascambiarias/v1.0`): `/Cotizaciones/{moneda}` with
   `fechadesde/fechahasta`, paginated with limit 500 (the docs require 10 < limit < 1000).
   `tipoCotizacion` = ARS per unit, `tipoPase` = units per USD.
3. **IPC series id `148.3_INIVELNAL_DICI_M_26` confirmed**: "IPC Nacional, nivel general,
   base diciembre 2016", monthly, starting 2016-12-01 (INDEC via datos.gob.ar).
4. **IPC is always re-read in full** (~120 monthly rows). That is cheap, it picks up INDEC
   revisions, and it keeps the y/y window complete even when FX backfill starts in 2024.
   The watermark is still written, for observability.
5. **Variables are resolved by name** (`match`/`exclude` terms, accent- and case-insensitive).
   Ties go to the daily series, then the shortest description, and are logged. An optional `id:`
   pins a variable. The starting terms (reserves / monetary base / policy rate / A3500) follow
   the catalog wording in the v4 manual. **Verify them with `scripts/probe_apis.py`** (see Limitations).
6. **macro_monthly uses the BCRA Cambiarias USD quote** as "FX". The A3500 wholesale rate is
   still available in `bcra_variables_daily` for comparison.

## TLS
7. TLS verification is always on. The session verifies against **certifi + any PEM in
   `src/macro_ar/ingest/certs/`** (shipped in the wheel). That covers the gov.ar servers that
   have historically sent an incomplete chain (missing intermediate): the fix is to add that
   public intermediate there, never `verify=False`. No extra cert is bundled today, because
   I could not reach the hosts from the build environment to inspect the chain. See
   `certs/README.md` for the procedure.

## Ingestion
8. Landing format: **one single-line JSON envelope per API page**
   (`source, series_key, run_id, fetched_at, ingest_date, request, payload`). The payload is
   kept verbatim. Files are written to `*.tmp`, then renamed atomically, and Auto Loader
   only reads `*.json`.
9. Incremental start = `watermark + 1 day - lookback`: 3 days for FX, 7 for monetary (reserves are
   provisional). `--backfill-from` overrides it. Watermarks **never move backwards**.
   With no state, the start is `default_start: 2024-01-01`.
10. Each series is fetched, landed, watermarked and logged **independently**. A failure is recorded in
    `ops_run_log` with `status=FAILED` and does not stop the other series. The task then raises
    `SystemExit` so the job shows as failed. The pipeline task uses `run_if: ALL_DONE`.
11. A monetary variable whose `ultFechaInformada` is earlier than the planned start is skipped
    without a request (some BCRA endpoints return errors for empty ranges).
12. Ops tables are created by the ingestion task (`CREATE TABLE IF NOT EXISTS`), not by the
    pipeline, so the pipeline can be fully refreshed without losing state.
13. Retries use urllib3 `Retry`: 5 attempts, exponential backoff, on 429/5xx, honoring
    `Retry-After`, GET only. The task also has `max_retries: 1` at the job level.

## Pipeline
14. **Bronze is one table per source**, read by Auto Loader with an explicit envelope schema
    (`payload` as STRING keeps the raw JSON). This avoids schema inference and schema-location state.
15. **Silver uses AUTO CDC (SCD type 1)** keyed on (series, date) and sequenced by `fetched_at`.
    Deduplication and revisions are then declarative. Expectations live on the source views:
    `expect_or_drop` for keys, valid dates and positive FX/IPC, but only `expect` (warn) for
    positivity of BCRA variables, which can legitimately be ≤ 0.
16. Gold uses SQL materialized views. `bcra_variables_daily` is in **long** format (series ×
    date) so new variables need config only, with no SQL change.
17. The real FX index base is the **first month that has both FX and IPC** (`FIRST_VALUE … IGNORE NULLS`).
    The current month appears with FX before IPC is published (IPC columns are null).
18. New Lakeflow Python API (`from pyspark import pipelines as dp`), not legacy `import dlt`.

## Bundle / ops
19. The bundle manages the **schema and the `raw` Volume**. In `dev` (development mode) the
    Databricks CLI prefixes them (for example `dev_<user>_macro_ar`), so every reference uses
    `${resources.schemas.macro_ar.name}`. `prod` uses `workspace.macro_ar` exactly.
20. Ingestion runs as a **python_wheel_task** on a serverless environment (`environment_version: "4"`).
    The wheel is built by bundle artifacts with `uv build --wheel`. `config/variables.yml` is
    force-included in the wheel.
21. Schedule `0 0 18 ? * MON-FRI` America/Argentina/Buenos_Aires (BCRA publishes the day's quote
    between 16:00 and 18:00). Enabled; development mode pauses it in `dev`.
22. The dashboard uses unqualified table names and the bundle's `dataset_catalog`/`dataset_schema`,
    so the same JSON works in dev and prod. It is generated from `scripts/build_dashboard.py`.
    The warehouse is looked up by name ("Serverless Starter Warehouse", the Free Edition default).
23. CI: lint (`ruff check` + `ruff format --check`) + pytest on PRs and pushes. On push to
    `main`: `bundle validate` + `deploy -t prod` with `DATABRICKS_HOST` / `DATABRICKS_TOKEN`,
    inside a GitHub `prod` environment (lets you add approvals).

## Limitations of this build session
24. The build sandbox could not reach `api.bcra.gob.ar`, `apis.datos.gob.ar` or your Databricks
    workspace. Its network allowlist blocked them. As a result:
    - Endpoints and params were verified against the **official docs and manuals**, not live calls.
    - Test fixtures are **small hand-written samples that follow the documented response shapes**,
      not recordings. Replace them with real truncated responses after the first run if you want.
    - `bundle validate/deploy` and the backfill run were **not executed by me**. See the README
      commands, or the summary I gave you.

## Inflation source change (Dec 2026)
25. **datos.gob.ar is blocked from Databricks**: since 2026-12-16 it answers HTTP 403 with a
    Cloudflare "Just a moment..." challenge to serverless IPs (it still works from a home PC).
    We don't try to bypass it (no fake browser user-agent).
26. **Inflation now comes from BCRA** Estadísticas Monetarias v4.0: id 27 (m/m %) and id 28
    (y/y %), percent values dated at month end. They match INDEC (Sep-2026: 1.9% vs 1.93%).
    In `macro_monthly` they are divided by 100 and mapped to the first day of the month; the
    IPC-derived values are a fallback (`inflation_source` says which one was used).
27. **Monthly series in the daily ingestion**: month-end dates work with the watermark
    (the next value is always after it). They use a per-variable `lookback_days: 62` so a
    revision of the previous month is re-read. `bcra_variables_daily` excludes them.
28. **real_fx_index no longer needs the IPC index**: a `price_index` chains monthly inflation
    (exp of cumulative sum of ln(1 + m/m)), first month = 100. Months without inflation yet
    (current month) get null price/real index instead of a stale level. `ipc_index` stays as
    an optional column.
29. **Critical vs non-critical sources** (`critical:` per config block). BCRA blocks are
    critical; `datos_gob` is not. Non-critical failures are logged in `ops_run_log` but the
    task exits 0, so Databricks doesn't retry the whole ingestion (that caused 3 attempts x
    9 series on 2026-12-16).
30. **HTTP retries only on 5xx and connect/read timeouts**. 429 was dropped too: the APIs we
    use don't rate-limit at our volume; add it back with `Retry-After` if that changes.
