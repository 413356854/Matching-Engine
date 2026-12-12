# 停止由 start-service.ps1 启动的服务（按 logs/pids.txt）
$ErrorActionPreference = 'Stop'
$ws = Split-Path $PSScriptRoot -Parent
$pidFile = Join-Path $ws 'logs\pids.txt'
if (-not (Test-Path $pidFile)) {
    Write-Host "没有 pids.txt，跳过。"
    exit 0
}
$lines = Get-Content $pidFile
foreach ($line in $lines) {
    $parts = $line.Split('=', 2)
    if ($parts.Count -eq 2) {
        $service = $parts[0]
        $processId = [int]$parts[1]
        $proc = Get-Process -Id $processId -ErrorAction SilentlyContinue
        if ($proc) {
            Stop-Process -Id $processId -Force
            Write-Host "已停止 $service (PID=$processId)"
        }
    }
}
Remove-Item $pidFile -Force