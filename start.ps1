param(
    [string]$Config = "configs/config.yaml",
    [switch]$Build
)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

# 1. Check if already running
$running = Get-Process -Name "fomo" -ErrorAction SilentlyContinue
if ($running) {
    Write-Host ("[WARN] 检测到 fomo.exe 已在运行 (PID: {0})，请先停止旧进程再启动。" -f (($running.Id) -join ", ")) -ForegroundColor Yellow
    exit 1
}

# 2. Ensure config file exists
if (-not (Test-Path $Config)) {
    $example = "configs/config.example.yaml"
    if (Test-Path $example) {
        Copy-Item $example $Config
        Write-Host "[WARN] 未找到 $Config，已从 $example 自动复制，请按需修改代理/API/密码等配置。" -ForegroundColor Yellow
    } else {
        Write-Host "[ERROR] 未找到配置文件 $Config，且模板 $example 不存在。" -ForegroundColor Red
        exit 1
    }
}

# 3. Ensure data directory exists
if (-not (Test-Path "data")) {
    New-Item -ItemType Directory -Path "data" | Out-Null
}

# 4. Build if requested or binary is missing
if ($Build -or -not (Test-Path "fomo.exe")) {
    if (Test-Path "build.ps1") {
        Write-Host "[INFO] 正在执行 build.ps1 构建 fomo.exe..." -ForegroundColor Cyan
        & "$PSScriptRoot\build.ps1"
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } else {
        Write-Host "[INFO] 正在编译 fomo.exe..." -ForegroundColor Cyan
        go build -o fomo.exe ./cmd/fomo
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    }
}

# 5. Start engine in foreground (Ctrl+C to gracefully stop)
Write-Host "[INFO] 正在启动 FOMO 交易引擎 (config: $Config)..." -ForegroundColor Green
Write-Host "[INFO] Web 控制台默认地址: http://127.0.0.1:8080 (按 Ctrl+C 停止)" -ForegroundColor Cyan
& "$PSScriptRoot\fomo.exe" -config $Config
exit $LASTEXITCODE
