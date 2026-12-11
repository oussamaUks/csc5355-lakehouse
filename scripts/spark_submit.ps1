# Runs a PySpark job of spark/jobs on the Spark standalone cluster.
# The driver runs inside spark-master (client mode); executors run on spark-worker1/2.
# Usage:  .\scripts\spark_submit.ps1 bronze_inspect.py
#         .\scripts\spark_submit.ps1 silver_merge.py [--full]
#         .\scripts\spark_submit.ps1 lake_maintenance.py [--layer bronze|silver]
param(
    [Parameter(Mandatory = $true, Position = 0)][string]$Job,
    [Parameter(ValueFromRemainingArguments = $true)]$JobArgs
)
$ErrorActionPreference = "Continue"
[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new()
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)   Job: $Job $JobArgs" -ForegroundColor Cyan
Write-Host "Spark master UI: http://localhost:8090   running job UI: http://localhost:4040" -ForegroundColor DarkGray
$t0 = Get-Date
$cmd = @("exec", "spark-master", "/opt/spark/bin/spark-submit",
         "--py-files", "/opt/spark/jobs/lake_common.py", "/opt/spark/jobs/$Job")
if ($JobArgs) { $cmd += $JobArgs }
& docker @cmd 2>&1 | ForEach-Object { "$_" }
$code = $LASTEXITCODE
$secs = [math]::Round(((Get-Date) - $t0).TotalSeconds, 1)
if ($code -eq 0) { Write-Host "`n$Job finished OK in $secs s" -ForegroundColor Green }
else             { Write-Host "`n$Job FAILED (exit code $code) after $secs s" -ForegroundColor Red }
exit $code
