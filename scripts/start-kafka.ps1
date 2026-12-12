# 启动本地 Kafka 4.x（KRaft），低堆参数，日志写入 logs/kafka。
param(
    [string]$KafkaHome = $env:KAFKA_HOME,
    [string]$Config = "config\server.properties"
)
$ErrorActionPreference = 'Stop'
if (-not $KafkaHome) { $KafkaHome = "C:\Users\ljf\tools\kafka\kafka_2.13-4.4.0" }
$serverStart = Join-Path $KafkaHome "bin\windows\kafka-server-start.bat"
if (-not (Test-Path $serverStart)) { throw "找不到 Kafka 启动脚本：$serverStart" }
$logs = Join-Path (Split-Path (Get-Location) -Parent) "Matching Flash\logs\kafka"
New-Item -ItemType Directory -Force -Path $logs | Out-Null
$env:KAFKA_HEAP_OPTS = "-Xms128m -Xmx384m -XX:+UseSerialGC"
$logFile = Join-Path $logs "kafka.out.log"
Start-Process -FilePath "cmd.exe" -ArgumentList "/c `"$serverStart`" `"$Config`" > `"$logFile`" 2>&1" -WindowStyle Hidden
Write-Host "Kafka 启动中（日志：$logFile）"
Write-Host "健康检查：kafka-topics.bat --bootstrap-server localhost:9092 --list"