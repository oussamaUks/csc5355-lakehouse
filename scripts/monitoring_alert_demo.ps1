# Fault-injection demo for observability: stops one component, measures how long until Prometheus
# FIRES the matching alert, restarts it, measures how long until the alert RESOLVES.
# Usage:  .\scripts\monitoring_alert_demo.ps1                 (kafka2 -> KafkaBrokerDown)
#         .\scripts\monitoring_alert_demo.ps1 -Target minio3  (MinioDriveOffline)
#         .\scripts\monitoring_alert_demo.ps1 -Target spark-worker2 (SparkWorkersMissing)
param([ValidateSet("kafka2", "minio3", "spark-worker2")][string]$Target = "kafka2")
. "$PSScriptRoot\cdc_common.ps1"
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan
$alert = @{ "kafka2" = "KafkaBrokerDown"; "minio3" = "MinioDriveOffline"; "spark-worker2" = "SparkWorkersMissing" }[$Target]

function Get-AlertState {
    $a = (Invoke-RestMethod "http://localhost:9090/api/v1/alerts" -TimeoutSec 10).data.alerts |
         Where-Object { $_.labels.alertname -eq $alert } | Select-Object -First 1
    if ($a) { return $a.state } else { return "inactive" }
}

Step "1. Before: $alert is $(Get-AlertState)  (open Grafana http://localhost:3000 to watch)"
Step "2. Stopping $Target"
docker stop $Target | Out-Null
$t0 = Get-Date; $state = ""
while (((Get-Date) - $t0).TotalSeconds -lt 240) {
    Start-Sleep -Seconds 10
    $state = Get-AlertState
    Write-Host ("  +{0,4:N0} s  {1} = {2}" -f ((Get-Date) - $t0).TotalSeconds, $alert, $state)
    if ($state -eq "firing") { break }
}
$detect = [math]::Round(((Get-Date) - $t0).TotalSeconds)

Step "3. Restarting $Target"
docker start $Target | Out-Null
$t1 = Get-Date
while (((Get-Date) - $t1).TotalSeconds -lt 300) {
    Start-Sleep -Seconds 10
    $state = Get-AlertState
    Write-Host ("  +{0,4:N0} s  {1} = {2}" -f ((Get-Date) - $t1).TotalSeconds, $alert, $state)
    if ($state -eq "inactive") { break }
}
$resolve = [math]::Round(((Get-Date) - $t1).TotalSeconds)
Write-Host "`nDetected in ~$detect s (scrape 15 s + 'for' window), resolved ~$resolve s after the restart." -ForegroundColor Green
