# Row counts for gold + ops tables via the SQL Statement API (truncated output).
# Usage: .\scripts\check_counts.ps1 [-Target dev] [-DbProfile macro-ar]
param(
    [string]$Target = "dev",
    [string]$DbProfile = "macro-ar",
    [string]$Warehouse = "Serverless Starter Warehouse"
)
$ErrorActionPreference = "Stop"

$summary = databricks bundle summary -t $Target -p $DbProfile -o json | ConvertFrom-Json
$catalog = $summary.resources.schemas.macro_ar.catalog_name
$schema = $summary.resources.schemas.macro_ar.name
$fq = "``$catalog``.``$schema``"
$wh = (databricks warehouses list -p $DbProfile -o json | ConvertFrom-Json) |
    Where-Object { $_.name -eq $Warehouse } | Select-Object -First 1
if (-not $wh) { throw "Warehouse '$Warehouse' not found" }

$sql = @"
SELECT 'fx_daily' AS t, count(*) AS n, CAST(max(date) AS STRING) AS max_d FROM $fq.fx_daily
UNION ALL SELECT 'macro_monthly', count(*), CAST(max(month) AS STRING) FROM $fq.macro_monthly
UNION ALL SELECT 'bcra_variables_daily', count(*), CAST(max(date) AS STRING) FROM $fq.bcra_variables_daily
UNION ALL SELECT concat('run_log:', status), count(*), CAST(max(finished_at) AS STRING)
  FROM $fq.ops_run_log GROUP BY status
"@

$tmp = Join-Path $env:TEMP "macro_ar_stmt.json"
@{ warehouse_id = $wh.id; statement = $sql; wait_timeout = "50s" } |
    ConvertTo-Json -Compress | Out-File -Encoding ascii $tmp
$res = databricks api post /api/2.0/sql/statements -p $DbProfile --json "@$tmp" | ConvertFrom-Json

Write-Host "schema: $catalog.$schema  state: $($res.status.state)"
if ($res.status.error) { Write-Host $res.status.error.message.Substring(0, [Math]::Min(500, $res.status.error.message.Length)) }
$res.result.data_array | ForEach-Object { $_ -join "`t" }
