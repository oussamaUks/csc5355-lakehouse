# Renders docs/architecture/architecture.py (diagrams + Graphviz) inside a throw-away Python container.
# Output: docs/architecture/architecture.png (high resolution) and architecture.pdf (for LaTeX)
# Usage:  .\scripts\make_diagram.ps1
$ErrorActionPreference = "Continue"
$dir = Join-Path (Split-Path $PSScriptRoot -Parent) "docs\architecture"
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)   rendering $dir\architecture.py" -ForegroundColor Cyan
docker run --rm -v "${dir}:/out" -w /out python:3.12-slim bash -c "apt-get update -qq && apt-get install -y -qq graphviz fonts-dejavu-core > /dev/null && pip install -q --root-user-action=ignore diagrams && python architecture.py && ls -l architecture.*" 2>&1 | ForEach-Object { "$_" }
if (Test-Path "$dir\architecture.png") {
    Write-Host "`nDone: $dir\architecture.png" -ForegroundColor Green
    Start-Process "$dir\architecture.png"
} else { Write-Host "`nNo image produced - see the messages above" -ForegroundColor Red }
