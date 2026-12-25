# 停止本项目专用的 QuestDB 实例（按 data/questdb/questdb.pid，且校验命令行包含该数据目录，
# 避免误杀机器上 9000/8812/9009 的既有实例）。
$ErrorActionPreference = 'Stop'
$ws = Split-Path $PSScriptRoot -Parent
$dataDir = Join-Path $ws 'data\questdb'
$pidFile = Join-Path $dataDir 'questdb.pid'

if (-not (Test-Path $pidFile)) {
    Write-Host "没有 questdb.pid，跳过。"
    exit 0
}
$processId = [int](Get-Content $pidFile -Raw).Trim()
$proc = Get-CimInstance Win32_Process -Filter "ProcessId=$processId" -ErrorAction SilentlyContinue
if (-not $proc) {
    Write-Host "PID=$processId 已不存在，清理 pid 文件。"
    Remove-Item $pidFile -Force
    exit 0
}
if ($proc.CommandLine -notlike "*$dataDir*") {
    throw "PID=$processId 的命令行未包含 $dataDir，拒绝停止（避免误杀其他实例）：$($proc.CommandLine)"
}
Stop-Process -Id $processId -Force
Remove-Item $pidFile -Force
Write-Host "已停止 QuestDB（PID=$processId）"
