# Creates the medallion namespaces (bronze, silver, gold) in the Iceberg REST catalog,
# then runs an end-to-end smoke test: create a table (metadata file written to MinIO), list it, drop it.
# Usage:  .\scripts\iceberg_init.ps1
$ErrorActionPreference = "Continue"
. "$PSScriptRoot\minio_common.ps1"
$CAT = "http://localhost:8181/v1"
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan

Write-Host "`nCreating the 'warehouse' bucket in MinIO:" -ForegroundColor Cyan
for ($i = 1; $i -le 10; $i++) {
    $out = Mc mb --ignore-existing lake/warehouse
    if ($LASTEXITCODE -eq 0) { $out; break }
    Write-Host "  MinIO not ready yet, retrying in 5 s ($i/10)..."; Start-Sleep -Seconds 5
}
Mc ls lake

Write-Host "`nCatalog config:" -ForegroundColor Cyan
Invoke-RestMethod "$CAT/config" | ConvertTo-Json -Depth 5

Write-Host "`nCreating namespaces:" -ForegroundColor Cyan
foreach ($ns in "bronze", "silver", "gold") {
    try {
        Invoke-RestMethod -Method Post -Uri "$CAT/namespaces" -ContentType "application/json" `
            -Body (@{ namespace = @($ns); properties = @{ layer = $ns } } | ConvertTo-Json) | Out-Null
        "  $ns  created"
    } catch {
        if ($_.Exception.Response.StatusCode.value__ -eq 409) { "  $ns  already exists" }
        else { Write-Host "  $ns  ERROR: $($_.Exception.Message)" -ForegroundColor Red }
    }
}
$list = Invoke-RestMethod "$CAT/namespaces"
"Namespaces now: " + (($list.namespaces | ForEach-Object { $_ -join "." }) -join ", ")

Write-Host "`nSmoke test: create table bronze.smoke_test" -ForegroundColor Cyan
$schema = @{
    name   = "smoke_test"
    schema = @{ type = "struct"; "schema-id" = 0; fields = @(
        @{ id = 1; name = "id";   required = $true;  type = "long" },
        @{ id = 2; name = "note"; required = $false; type = "string" }
    ) }
    properties = @{ "write.format.default" = "parquet"; "write.parquet.compression-codec" = "zstd" }
} | ConvertTo-Json -Depth 6
try {
    $t = Invoke-RestMethod -Method Post -Uri "$CAT/namespaces/bronze/tables" -ContentType "application/json" -Body $schema
    "  created, metadata file: $($t.'metadata-location')"
} catch { Write-Host "  ERROR: $($_.Exception.Message)" -ForegroundColor Red }

Write-Host "`nMetadata file in MinIO:" -ForegroundColor Cyan
Mc ls -r lake/warehouse/bronze/

Write-Host "`nDropping bronze.smoke_test (purge):" -ForegroundColor Cyan
try { Invoke-RestMethod -Method Delete -Uri "$CAT/namespaces/bronze/tables/smoke_test?purgeRequested=true" | Out-Null; "  dropped" }
catch { Write-Host "  ERROR: $($_.Exception.Message)" -ForegroundColor Red }
Write-Host "`nIceberg catalog ready: bronze / silver / gold" -ForegroundColor Green
