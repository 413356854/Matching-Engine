# 停止本地 Kafka（按 9092 监听进程识别；谨慎使用）。
param([string]$KafkaHome = $env:KAFKA_HOME)
$ErrorActionPreference = 'Stop'
if (-not $KafkaHome) { $KafkaHome = "C:\Users\ljf\tools\kafka\kafka_2.13-4.4.0" }
$serverStop = Join-Path $KafkaHome "bin\windows\kafka-server-stop.bat"
if (Test-Path $serverStop) {
    & $serverStop
    Write-Host "已发送 Kafka 停止命令。"
} else {
    Write-Warning "找不到 kafka-server-stop.bat，请手工停止 Kafka 进程。"
}