# Airflow: containers, login, DAGs, pool, last runs of each DAG.
# Usage:  .\scripts\airflow_status.ps1
. "$PSScriptRoot\cdc_common.ps1"
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan
$DAGS = "lakehouse_bronze_to_silver", "lakehouse_silver_to_gold", "lakehouse_maintenance"

Step "Containers"
foreach ($c in "airflow", "docker-proxy", "dbt-worker") {
    $s = docker ps -a --filter "name=^$c$" --format "{{.Status}}"
    "{0,-13} {1}" -f $c, $(if ($s) { $s } else { "not created" })
}
if (-not (Test-Running "airflow")) { Write-Host "airflow is not running" -ForegroundColor Red; exit 1 }

Step "Web UI  http://localhost:8080   (user: admin)"
$pw = docker exec airflow cat /opt/airflow/state/passwords.json 2>$null
if ($pw) { "password file: $pw" } else { "password not generated yet (Airflow still starting)" }

Step "DAGs"
docker exec airflow airflow dags list -o table --columns dag_id,is_paused 2>$null | ForEach-Object { "$_" }
docker exec airflow airflow dags list-import-errors 2>$null | ForEach-Object { "$_" }

Step "Pools"
docker exec airflow airflow pools list -o table 2>$null | ForEach-Object { "$_" }

foreach ($d in $DAGS) {
    Step "Last runs of $d"
    docker exec airflow airflow dags list-runs $d --limit 5 -o table 2>$null | ForEach-Object { "$_" }
}
