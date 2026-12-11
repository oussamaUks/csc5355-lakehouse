# MinIO node failover demo (erasure coding EC:3 on 6 drives).
#  1. upload a 20 MB test file through the load balancer, record its SHA-256
#  2. crash minio3 (2 of 6 drives gone)
#  3. read the file back -> identical hash (rebuilt from the remaining shards)
#  4. upload a NEW file while minio3 is down -> accepted (write quorum = 4 drives)
#  5. restart minio3 -> it rejoins and heals the missing shards, all 6 drives online again
# Usage:  .\scripts\minio_failover.ps1
$ErrorActionPreference = "Continue"
. "$PSScriptRoot\minio_common.ps1"
$DIR = "lake/warehouse/_failover-test"
function Step($t) { Write-Host "`n=== $t  [$(Get-Date -Format HH:mm:ss)]" -ForegroundColor Yellow }
function Drives { Mc admin info lake | Select-String -Pattern "minio\d|Drives|online|offline" }

$tmp = Join-Path $env:TEMP "minio-failover"; New-Item -ItemType Directory -Force $tmp | Out-Null
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan

Step "1. Uploading a 20 MB random file through minio-lb"
$bytes = New-Object byte[] (20MB); (New-Object Random).NextBytes($bytes)
[IO.File]::WriteAllBytes("$tmp\test1.bin", $bytes)
$hash1 = (Get-FileHash "$tmp\test1.bin" -Algorithm SHA256).Hash
McWithDir $tmp cp --quiet /work/test1.bin "$DIR/test1.bin"
Write-Host "SHA-256 original : $hash1"
Drives

Step "2. Crashing node minio3 (docker kill) -> 2 of 6 drives offline"
docker kill minio3 | Out-Null
Start-Sleep -Seconds 15
Drives

Step "3. Reading test1.bin back while minio3 is down"
Remove-Item "$tmp\back1.bin" -ErrorAction SilentlyContinue
McWithDir $tmp cp --quiet "$DIR/test1.bin" /work/back1.bin
$hashBack = (Get-FileHash "$tmp\back1.bin" -Algorithm SHA256).Hash
Write-Host "SHA-256 read back: $hashBack"
if ($hashBack -eq $hash1) { Write-Host "IDENTICAL -> object rebuilt from the remaining erasure-code shards" -ForegroundColor Green }
else                      { Write-Host "MISMATCH!" -ForegroundColor Red }

Step "4. Writing a NEW file while minio3 is down (write quorum = 4 of 6 drives)"
$bytes2 = New-Object byte[] (5MB); (New-Object Random).NextBytes($bytes2)
[IO.File]::WriteAllBytes("$tmp\test2.bin", $bytes2)
McWithDir $tmp cp --quiet /work/test2.bin "$DIR/test2.bin"
Mc ls $DIR

Step "5. Restarting minio3 (it rejoins and heals the missing shards)"
docker start minio3 | Out-Null
Write-Host "Waiting 30 s for minio3 to rejoin..."
Start-Sleep -Seconds 30
Mc admin heal -r lake/warehouse | Select-Object -Last 5
Drives

Step "6. Cleaning up the test files"
Mc rm --recursive --force $DIR
Write-Host "Remaining objects under _failover-test (should be empty):"
Mc ls --recursive $DIR
Remove-Item -Recurse -Force $tmp
Write-Host "Done." -ForegroundColor Green
