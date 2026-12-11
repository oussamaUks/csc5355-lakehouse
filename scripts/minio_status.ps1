# MinIO cluster status: nodes, drives, erasure coding, bucket contents, Iceberg catalog.
# Usage:  .\scripts\minio_status.ps1
$ErrorActionPreference = "Continue"
. "$PSScriptRoot\minio_common.ps1"
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan
foreach ($n in "minio1", "minio2", "minio3", "minio-lb", "iceberg-rest") {
    if (Test-Running $n) { "{0,-13} UP" -f $n } else { "{0,-13} DOWN" -f $n }
}
Write-Host "`nCluster health (through the load balancer):" -ForegroundColor Cyan
try { $r = Invoke-WebRequest -UseBasicParsing -Uri http://localhost:9000/minio/health/cluster -TimeoutSec 5
      "write quorum OK (HTTP $($r.StatusCode))" }
catch { Write-Host "cluster NOT healthy: $($_.Exception.Message)" -ForegroundColor Red }

Write-Host "`nCluster info (servers, drives, erasure set):" -ForegroundColor Cyan
Mc admin info lake

Write-Host "`nBuckets and usage:" -ForegroundColor Cyan
Mc ls lake
Mc du --depth 2 lake/warehouse

Write-Host "`nIceberg REST catalog (http://localhost:8181):" -ForegroundColor Cyan
try {
    $ns = Invoke-RestMethod -Uri http://localhost:8181/v1/namespaces -TimeoutSec 5
    "namespaces: " + (($ns.namespaces | ForEach-Object { $_ -join "." }) -join ", ")
} catch { Write-Host "catalog not reachable: $($_.Exception.Message)" -ForegroundColor Red }
