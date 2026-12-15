-- Gold: monthly macro panel. FX = BCRA official USD quote (Estadísticas Cambiarias).
-- inflation_* from INDEC IPC; real_fx_index = (USD avg / IPC) rebased to 100 at the
-- first month that has both FX and IPC (higher = real depreciation of the peso).
CREATE OR REFRESH MATERIALIZED VIEW macro_monthly (
  month DATE COMMENT 'First day of month',
  usd_avg DOUBLE COMMENT 'Average daily USD quote in the month (ARS)',
  usd_eom DOUBLE COMMENT 'Last available USD quote in the month (ARS)',
  fx_days INT COMMENT 'Number of quote days in the month',
  ipc_index DOUBLE COMMENT 'IPC nivel general nacional (dic-2016 = 100)',
  inflation_mom DOUBLE COMMENT 'IPC month-over-month change',
  inflation_yoy DOUBLE COMMENT 'IPC year-over-year change',
  fx_change_mom DOUBLE COMMENT 'End-of-month USD change vs previous month',
  fx_avg_change_mom DOUBLE COMMENT 'Average USD change vs previous month',
  real_fx_index DOUBLE COMMENT 'Real FX index (USD avg / IPC), base first month = 100'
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
ipc AS (
  SELECT
    obs_date AS month,
    ipc_index,
    ipc_index / LAG(ipc_index) OVER (ORDER BY obs_date) - 1 AS inflation_mom,
    ipc_index / LAG(ipc_index, 12) OVER (ORDER BY obs_date) - 1 AS inflation_yoy
  FROM silver_ipc
  WHERE series_key = 'ipc_nacional'
),
joined AS (
  SELECT
    fx.month, fx.usd_avg, fx.usd_eom, fx.fx_days,
    ipc.ipc_index, ipc.inflation_mom, ipc.inflation_yoy,
    fx.usd_eom / LAG(fx.usd_eom) OVER (ORDER BY fx.month) - 1 AS fx_change_mom,
    fx.usd_avg / LAG(fx.usd_avg) OVER (ORDER BY fx.month) - 1 AS fx_avg_change_mom,
    fx.usd_avg / ipc.ipc_index AS real_ratio
  FROM fx
  LEFT JOIN ipc ON ipc.month = fx.month
)
SELECT
  month, usd_avg, usd_eom, fx_days, ipc_index, inflation_mom, inflation_yoy,
  fx_change_mom, fx_avg_change_mom,
  100 * real_ratio / FIRST_VALUE(real_ratio, TRUE) OVER (
    ORDER BY month ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
  ) AS real_fx_index
FROM joined;
