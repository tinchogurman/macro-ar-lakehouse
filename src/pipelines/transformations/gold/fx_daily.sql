-- Gold: daily FX quotes (ARS per unit) for configured currencies, with d/d change.
CREATE OR REFRESH MATERIALIZED VIEW fx_daily (
  date DATE COMMENT 'Quote date',
  currency_code STRING COMMENT 'ISO currency code (USD, EUR, BRL)',
  currency_name STRING,
  fx_ars DOUBLE COMMENT 'ARS per 1 unit of currency (BCRA tipoCotizacion)',
  usd_cross DOUBLE COMMENT 'Units of currency per USD (BCRA tipoPase)',
  pct_change_d DOUBLE COMMENT 'Change vs previous available quote',
  CONSTRAINT fx_positive EXPECT (fx_ars > 0)
)
COMMENT 'Daily BCRA FX quotes, one row per (date, currency_code)'
AS
SELECT
  q.obs_date AS date,
  q.currency_code,
  COALESCE(c.currency_name, q.currency_name) AS currency_name,
  q.fx_ars,
  q.usd_cross,
  q.fx_ars / LAG(q.fx_ars) OVER (PARTITION BY q.currency_code ORDER BY q.obs_date) - 1
    AS pct_change_d
FROM silver_fx_quotes q
LEFT JOIN silver_currencies c ON c.currency_code = q.currency_code;
