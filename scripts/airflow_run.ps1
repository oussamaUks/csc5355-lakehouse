# Triggers a DAG now and follows it until it finishes, showing the state of every task.
# Usage:  .\scripts\airflow_run.ps1 lakehouse_bronze_to_silver
#         .\scripts\airflow_run.ps1 lakehouse_maintenance
#         .\scripts\airflow_run.ps1 lakehouse_silver_to_gold -NoWait
param([Parameter(Mandatory = $true, Position = 0)][string]$Dag, [switch]$NoWait, [int]$TimeoutMin = 30)
. "$PSScriptRoot\cdc_common.ps1"
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan
$runId = "manual__" + (Get-Date).ToUniversalTime().ToString("yyyyMMdd'T'HHmmss")

Step "Triggering $Dag  (run_id $runId)"
docker exec airflow airflow dags unpause $Dag 2>$null | Out-Null
docker exec airflow airflow dags trigger $Dag -r $runId 2>&1 | Select-String -NotMatch "^\s*$" | ForEach-Object { "$_" }
if ($NoWait) { exit 0 }

$t0 = Get-Date; $state = ""
while (((Get-Date) - $t0).TotalMinutes -lt $TimeoutMin) {
    Start-Sleep -Seconds 20
    $state = ((docker exec airflow airflow dags state $Dag $runId 2>$null) | Where-Object { "$_".Trim() } | Select-Object -Last 1)
    $state = "$state".Trim()
    Write-Host ("  [{0:HH:mm:ss}] run state: {1}" -f (Get-Date), $state)
    if ($state -in "success", "failed") { break }
}

Step "Task states of $runId"
docker exec airflow airflow tasks states-for-dag-run $Dag $runId -o table 2>$null | ForEach-Object { "$_" }
$secs = [math]::Round(((Get-Date) - $t0).TotalSeconds)
if ($state -eq "success") { Write-Host "`n$Dag finished: SUCCESS (about $secs s)" -ForegroundColor Green }
elseif ($state -eq "failed") { Write-Host "`n$Dag FAILED - open http://localhost:8080 -> the red task -> Logs" -ForegroundColor Red }
else { Write-Host "`n$Dag still '$state' after $TimeoutMin min (it keeps running in Airflow)" -ForegroundColor Yellow }
