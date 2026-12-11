# Re-joins a FAILED former primary as a replica of the new primary (run after pg_failover.ps1).
#  1. find the current primary
#  2. create a replication slot for the returning node on the new primary
#  3. pg_rewind the old data directory against the new primary (one-off container on its volume):
#     only blocks changed since the divergence are copied; writes never replicated are discarded
#  4. start the node -> it streams from the new primary as a hot standby
# Usage:  .\scripts\pg_rejoin.ps1 [-Node pg-primary]
param([string]$Node = "pg-primary")
$ErrorActionPreference = "Continue"
$envVars = @{}; Get-Content .env | Where-Object { $_ -match "^\s*([A-Z_]+)=([^#\s]*)" } | ForEach-Object { $envVars[$Matches[1]] = $Matches[2] }
function Step($t) { Write-Host "`n=== $t  [$(Get-Date -Format HH:mm:ss)]" -ForegroundColor Yellow }
function Test-Running($name) {
    $s = docker inspect -f "{{.State.Running}}" $name 2>&1
    return ($LASTEXITCODE -eq 0 -and "$s".Trim() -eq "true")
}
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan

Step "1. Finding the current primary"
$newPrimary = $null
foreach ($n in "pg-primary", "pg-replica1", "pg-replica2") {
    if ($n -ne $Node -and (Test-Running $n)) {
        if ((docker exec $n psql -U postgres -At -c "SELECT pg_is_in_recovery()") -eq "f") { $newPrimary = $n; break }
    }
}
if (-not $newPrimary) { Write-Host "No running primary found - run pg_failover.ps1 first." -ForegroundColor Red; exit 1 }
Write-Host "Current primary: $newPrimary   Node to re-join: $Node"
if (Test-Running $Node) {
    if ((docker exec $Node psql -U postgres -At -c "SELECT pg_is_in_recovery()") -eq "t") { Write-Host "$Node is already a replica - nothing to do." -ForegroundColor Green; exit 0 }
    Write-Host "$Node is running as a SECOND PRIMARY (split brain!) - stopping it." -ForegroundColor Red
    docker stop $Node | Out-Null
}

$slot = ($Node -replace "-", "_") + "_slot"
Step "2. Creating replication slot $slot on $newPrimary"
docker exec $newPrimary psql -U postgres -At -c "SELECT pg_create_physical_replication_slot('$slot') WHERE NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '$slot');" | Out-Null
docker exec $newPrimary psql -U postgres -c "SELECT slot_name, slot_type, active FROM pg_replication_slots;"

Step "3. pg_rewind of $Node against $newPrimary"
docker stop $Node 2>$null | Out-Null
# read the mounts as JSON (PowerShell 5.1 strips inner double quotes from native-command arguments)
$mounts = docker inspect $Node --format "{{json .Mounts}}" | ConvertFrom-Json
$vol = ($mounts | Where-Object { $_.Destination -eq "/var/lib/postgresql/data" }).Name
if (-not $vol) { Write-Host "Could not find the data volume of $Node." -ForegroundColor Red; exit 1 }
Write-Host "Data volume: $vol"
docker run --rm --network lakehouse-net --entrypoint bash `
    -v "${vol}:/var/lib/postgresql/data" -v "${PWD}\postgres\replica:/replica:ro" `
    -e NEW_PRIMARY=$newPrimary -e SLOT_NAME=$slot -e POSTGRES_DB=$($envVars.POSTGRES_DB) `
    -e ADMIN_PASSWORD=$($envVars.POSTGRES_ADMIN_PASSWORD) -e REPLICATION_PASSWORD=$($envVars.REPLICATION_PASSWORD) `
    "postgres:$($envVars.POSTGRES_VERSION)" /replica/rejoin.sh
if ($LASTEXITCODE -ne 0) { Write-Host "pg_rewind failed - see the messages above." -ForegroundColor Red; exit 1 }

Step "4. Starting $Node as a standby of $newPrimary"
docker start $Node | Out-Null
for ($i = 1; $i -le 30; $i++) {
    Start-Sleep -Seconds 2
    if ((docker exec $Node pg_isready -U postgres 2>$null) -match "accepting") { break }
}
Start-Sleep -Seconds 5

Step "5. Protecting the failover slot: synchronized_standby_slots on $newPrimary"
$phys = (docker exec $newPrimary psql -U postgres -At -c "SELECT string_agg(slot_name, ',' ORDER BY slot_name) FROM pg_replication_slots WHERE slot_type = 'physical' AND active") -join ""
if ($phys) {
    docker exec $newPrimary psql -U postgres -q -c "ALTER SYSTEM SET synchronized_standby_slots = '$phys';" -c "SELECT pg_reload_conf();" | Out-Null
    Write-Host ("synchronized_standby_slots on {0} = {1}" -f $newPrimary, $phys)
}

Step "6. Cluster state after re-join"
& "$PSScriptRoot\pg_status.ps1"
