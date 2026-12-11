# State of the Spark standalone cluster (master REST/JSON endpoint).
# Usage:  .\scripts\spark_status.ps1
$ErrorActionPreference = "Continue"
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan
try { $m = Invoke-RestMethod "http://localhost:8090/json/" -TimeoutSec 10 }
catch { Write-Host "Spark master not reachable on http://localhost:8090" -ForegroundColor Red; exit 1 }
"master  : {0}   status: {1}" -f $m.url, $m.status
"workers : {0} alive   cores {1} (used {2})   memory {3} MB (used {4} MB)" -f $m.aliveworkers, $m.cores, $m.coresused, $m.memory, $m.memoryused
"`n{0,-16} {1,-8} {2,6} {3,10}" -f "worker", "state", "cores", "memory MB"
foreach ($w in $m.workers) { "{0,-16} {1,-8} {2,6} {3,10}" -f $w.host, $w.state, $w.cores, $w.memory }
"`nrunning applications: {0}" -f @($m.activeapps).Count
foreach ($a in $m.activeapps) { "  {0}  {1}  cores={2}" -f $a.id, $a.name, $a.cores }
"completed applications (last 5):"
foreach ($a in (@($m.completedapps) | Select-Object -First 5)) {
    "  {0,-28} {1,-18} {2,8:N1} s" -f $a.id, $a.name, ($a.duration / 1000)
}
