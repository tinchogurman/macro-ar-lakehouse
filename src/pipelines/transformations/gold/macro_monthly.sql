-- Gold: monthly macro panel. FX = BCRA official USD quote (Estadísticas Cambiarias).
-- Inflation: BCRA series 27 (m/m %) and 28 (y/y %), dated at month end -> first day of
-- month. Fallback: values derived from the INDEC IPC index (datos.gob.ar), which is
-- optional because datos.gob.ar blocks Databricks IPs (HTTP 403).
-- real_fx_index = USD avg / price index, where the price index chains monthly inflation
-- (so it does not depend on datos.gob.ar); rebased to 100 at the first month with both
-- (higher = real depreciation of the peso). Simplified: no foreign inflation.
CREATE OR REFRESH MATERIALIZED VIEW macro_monthly (
  month DATE COMMENT 'First day of month',
  usd_avg DOUBLE COMMENT 'Average daily USD quote in the month (ARS)',
  usd_eom DOUBLE COMMENT 'Last available USD quote in the month (ARS)',
  fx_days INT COMMENT 'Number of quote days in the month',
  ipc_index DOUBLE COMMENT 'IPC nivel general nacional (dic-2016 = 100); null if datos.gob.ar is unavailable',
  inflation_mom DOUBLE COMMENT 'CPI month-over-month change (0.019 = 1.9%)',
  inflation_yoy DOUBLE COMMENT 'CPI year-over-year change',
  inflation_source STRING COMMENT 'bcra | ipc (which source provided inflation_mom)',
  price_index DOUBLE COMMENT 'Chained CPI from inflation_mom, first month with data = 100',
  fx_change_mom DOUBLE COMMENT 'End-of-month USD change vs previous month',
  fx_avg_change_mom DOUBLE COMMENT 'Average USD change vs previous month',
  real_fx_index DOUBLE COMMENT 'Real FX index (USD avg / price_index), base first month = 100'
)
COMMENT 'Monthly FX, inflation and real FX index'
AS
WITH fx AS (
  SELECT
    CAST(date_trunc('MONTH', obs_date) AS DATE) AS month,
    AVG(fx_ars) AS usd_avg,
    MAX_BY(fx_ars, obs_date) AS usd_eom,
    CAST(COUNT(*) AS INT) AS fx_days
  FROM silver_fx_quotes
  WHERE currency_code = 'USD'
  GROUP BY 1
),
bcra AS (
  SELECT
    CAST(date_trunc('MONTH', obs_date) AS DATE) AS month,
    MAX_BY(value, obs_date) FILTER (WHERE variable_key = 'inflation_mom') / 100 AS mom,
    MAX_BY(value, obs_date) FILTER (WHERE variable_key = 'inflation_yoy') / 100 AS yoy
  FROM silver_bcra_variables
  WHERE variable_key IN ('inflation_mom', 'inflation_yoy')
  GROUP BY 1
),
ipc AS (
  SELECT
    obs_date AS month,
    ipc_index,
    ipc_index / LAG(ipc_index) OVER (ORDER BY obs_date) - 1 AS mom,
    ipc_index / LAG(ipc_index, 12) OVER (ORDER BY obs_date) - 1 AS yoy
  FROM silver_ipc
  WHERE series_key = 'ipc_nacional'
),
joined AS (
  SELECT
    fx.month, fx.usd_avg, fx.usd_eom, fx.fx_days,
    ipc.ipc_index,
    COALESCE(bcra.mom, ipc.mom) AS inflation_mom,
    COALESCE(bcra.yoy, ipc.yoy) AS inflation_yoy,
    CASE WHEN bcra.mom IS NOT NULL THEN 'bcra' WHEN ipc.mom IS NOT NULL THEN 'ipc' END
      AS inflation_source,
    fx.usd_eom / LAG(fx.usd_eom) OVER (ORDER BY fx.month) - 1 AS fx_change_mom,
    fx.usd_avg / LAG(fx.usd_avg) OVER (ORDER BY fx.month) - 1 AS fx_avg_change_mom
  FROM fx
  LEFT JOIN bcra ON bcra.month = fx.month
  LEFT JOIN ipc ON ipc.month = fx.month
),
chained AS (
  SELECT
    *,
    -- cumulative product of (1 + m/m) via exp(sum(ln)); null when the month has no data yet
    CASE WHEN inflation_mom IS NOT NULL THEN
      EXP(SUM(LN(1 + inflation_mom)) OVER (ORDER BY month ROWS UNBOUNDED PRECEDING))
    END AS chain
  FROM joined
),
indexed AS (
  SELECT
    *,
    100 * chain / FIRST_VALUE(chain, TRUE) OVER (
      ORDER BY month ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    ) AS price_index
  FROM chained
)
SELECT
  month, usd_avg, usd_eom, fx_days, ipc_index, inflation_mom, inflation_yoy, inflation_source,
  price_index, fx_change_mom, fx_avg_change_mom,
  100 * (usd_avg / price_index) / FIRST_VALUE(usd_avg / price_index, TRUE) OVER (
    ORDER BY month ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
  ) AS real_fx_index
FROM indexed;
