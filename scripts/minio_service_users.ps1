# Least privilege for object storage: one MinIO service account per component, each limited to the
# "warehouse" bucket (policy minio/warehouse-rw-policy.json) instead of everyone using the root account.
#   svc-iceberg-sink     Kafka Connect Iceberg sink (writes bronze data files)
#   svc-iceberg-catalog  Iceberg REST catalog (writes table metadata)
#   svc-spark            Spark jobs (Phase 5)
#   svc-trino            Trino queries (Phase 6)
# Then proves the restriction: a service account can write in warehouse but cannot create another bucket.
# Usage:  .\scripts\minio_service_users.ps1
. "$PSScriptRoot\minio_common.ps1"
$ErrorActionPreference = "Continue"
function Step($t) { Write-Host "`n=== $t  [$(Get-Date -Format HH:mm:ss)]" -ForegroundColor Yellow }
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan

Step "1. Creating the policy 'warehouse-rw' (all S3 actions, ONLY on bucket warehouse)"
McWithDir "$PWD\minio" admin policy create lake warehouse-rw /work/warehouse-rw-policy.json

Step "2. Creating the service accounts and attaching the policy"
$users = @(
    @{ u = $envVars.MINIO_SINK_USER;    p = $envVars.MINIO_SINK_PASSWORD },
    @{ u = $envVars.MINIO_CATALOG_USER; p = $envVars.MINIO_CATALOG_PASSWORD },
    @{ u = $envVars.MINIO_SPARK_USER;   p = $envVars.MINIO_SPARK_PASSWORD },
    @{ u = $envVars.MINIO_TRINO_USER;   p = $envVars.MINIO_TRINO_PASSWORD }
)
foreach ($x in $users) {
    if (-not $x.u -or -not $x.p) { Write-Host "missing user/password in .env" -ForegroundColor Red; exit 1 }
    Mc admin user add lake $x.u $x.p | Out-Null
    Mc admin policy attach lake warehouse-rw --user $x.u 2>&1 | Where-Object { $_ -notmatch "already" } | Out-Null
    "  $($x.u)  -> policy warehouse-rw"
}
Mc admin user list lake

Step "3. Proof of least privilege (as $($envVars.MINIO_SINK_USER))"
$svc = "http://$($envVars.MINIO_SINK_USER):$($envVars.MINIO_SINK_PASSWORD)@minio-lb:9000"
function McAs { docker run --rm --user 0:0 --network lakehouse-net -e "MC_HOST_svc=$svc" $MCIMG @args 2>&1 }
"list warehouse (allowed):"
McAs ls svc/warehouse | Select-Object -First 5
"create bucket 'forbidden-bucket' (must be DENIED):"
McAs mb svc/forbidden-bucket
Write-Host "`nNext: switch the catalog and the sink to their service accounts (see README / steps)." -ForegroundColor Green
