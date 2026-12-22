# One-command build script: builds Vue frontend, runs Go tests, and embeds frontend into fomo.exe
$ErrorActionPreference = "Stop"

$env:Path = [System.Environment]::GetEnvironmentVariable('Path','Machine') + ';' + [System.Environment]::GetEnvironmentVariable('Path','User')

Write-Host "[1/3] Building Vue frontend..." -ForegroundColor Cyan
Push-Location web
try {
    if (-not (Test-Path node_modules)) {
        npm install --no-audit --no-fund
    }
    npm run build
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
} finally {
    Pop-Location
}

Write-Host "[2/3] Running Go unit tests..." -ForegroundColor Cyan
go test ./...
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "[3/3] Building single-binary fomo.exe..." -ForegroundColor Cyan
go build -o fomo.exe ./cmd/fomo
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

$bin = Get-Item fomo.exe
Write-Host ("Done! Built {0} ({1:N2} MB)" -f $bin.Name, ($bin.Length / 1MB)) -ForegroundColor Green
