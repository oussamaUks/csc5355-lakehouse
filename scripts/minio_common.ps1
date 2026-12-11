# Shared helpers for the MinIO scripts (dot-sourced).
# mc runs in its own container (the MinIO server image has no shell / mc inside).
# mc prints UTF-8 (box drawing, bullets): decode it as UTF-8 so it displays correctly.
[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new()
$OutputEncoding = [System.Text.UTF8Encoding]::new()
$envVars = @{}
Get-Content .env | Where-Object { $_ -match "^\s*([A-Z_]+)=([^#\s]*)" } | ForEach-Object { $envVars[$Matches[1]] = $Matches[2] }
$MCIMG = $envVars.MC_IMAGE
$MCURL = "http://$($envVars.MINIO_ROOT_USER):$($envVars.MINIO_ROOT_PASSWORD)@minio-lb:9000"
function Mc { docker run --rm --user 0:0 --network lakehouse-net -e "MC_HOST_lake=$MCURL" $MCIMG @args 2>&1 }
function McWithDir($dir) {   # same, with a Windows folder mounted at /work
    docker run --rm --user 0:0 --network lakehouse-net -e "MC_HOST_lake=$MCURL" -v "${dir}:/work" $MCIMG @args 2>&1
}
function Test-Running($name) {
    $s = docker inspect -f "{{.State.Running}}" $name 2>&1
    return ($LASTEXITCODE -eq 0 -and "$s".Trim() -eq "true")
}
