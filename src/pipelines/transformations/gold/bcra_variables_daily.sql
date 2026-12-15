-- Gold: BCRA monetary variables in long format (reserves, monetary base, policy rate, A3500).
CREATE OR REFRESH MATERIALIZED VIEW bcra_variables_daily (
  date DATE,
  variable_key STRING COMMENT 'Config key from config/variables.yml',
  variable_id BIGINT COMMENT 'BCRA v4.0 idVariable',
  description STRING,
  unit STRING,
  value DOUBLE,
  pct_change_d DOUBLE COMMENT 'Change vs previous available observation'
)
COMMENT 'Daily BCRA monetary variables, one row per (date, variable_key)'
AS
SELECT
  v.obs_date AS date,
  v.variable_key,
  v.variable_id,
  cat.description,
  cat.unit,
  v.value,
  v.value / NULLIF(LAG(v.value) OVER (PARTITION BY v.variable_key ORDER BY v.obs_date), 0) - 1
    AS pct_change_d
FROM silver_bcra_variables v
LEFT JOIN silver_bcra_variable_catalog cat ON cat.variable_id = v.variable_id;
