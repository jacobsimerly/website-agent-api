<#
Local dev runner for sales-agent-api.

- Ensures a venv exists at .venv
- Installs requirements
- Runs uvicorn with reload

Usage:
  .\scripts\dev.ps1
#>

$ErrorActionPreference = "Stop"

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot ".."))
Set-Location $repoRoot

$venvPython = Join-Path $repoRoot ".venv\Scripts\python.exe"

if (-not (Test-Path $venvPython)) {
  Write-Host "Creating venv..." -ForegroundColor Cyan
  python -m venv .venv
}

Write-Host "Installing requirements..." -ForegroundColor Cyan
& $venvPython -m pip install -r requirements.txt | Out-Null

Write-Host "Starting API on http://127.0.0.1:8001 (also reachable from WSL via Windows host IP)" -ForegroundColor Green
& $venvPython -m uvicorn app.main:app --reload --host 0.0.0.0 --port 8001
