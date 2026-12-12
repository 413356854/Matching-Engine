# 停止本地 Kafka（优先 pids 文件，其次 kafka-server-stop）。
param([string]$KafkaHome = $env:KAFKA_HOME)
$ErrorActionPreference = 'Stop'
$ws = Split-Path $PSScriptRoot -Parent
$pidFile = Join-Path $ws 'logs\kafka\kafka.pid'
if (Test-Path $pidFile) {
    $processId = [int]((Get-Content $pidFile) -replace 'KAFKA_PID=','')
    Stop-Process -Id $processId -Force -ErrorAction SilentlyContinue
    Remove-Item $pidFile -Force
    Write-Host "Kafka 已停止 (PID=$processId)"
    exit 0
}
if (-not $KafkaHome) { $KafkaHome = "C:\Users\ljf\tools\kafka\kafka_2.13-4.4.0" }
$serverStop = Join-Path $KafkaHome "bin\windows\kafka-server-stop.bat"
if (Test-Path $serverStop) {
    & $serverStop
    Write-Host "已发送 Kafka 停止命令。"
} else {
    Write-Warning "找不到 kafka-server-stop.bat，请手工停止 Kafka 进程。"
}