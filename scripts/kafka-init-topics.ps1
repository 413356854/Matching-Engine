# 创建本项目 Kafka 主题（幂等）；主题规范 mftp.<module>.<name>，见编码开发计划 §4.8。
param(
    [string]$KafkaHome = $env:KAFKA_HOME,
    [string]$BootstrapServers = "localhost:9092",
    [int]$Partitions = 3,
    [int]$ReplicationFactor = 1,
    [switch]$ValidateOnly
)

$ErrorActionPreference = 'Stop'

if (-not $KafkaHome) {
    $KafkaHome = "C:\Users\ljf\tools\kafka\kafka_2.13-4.4.0"
}

$topics = @(
    "mftp.trade.fills",
    "mftp.order.events",
    "mftp.marketdata.depth",
    "mftp.audit.operations",
    "mftp.admin.dlq"
)
$allowed = '^mftp\.(account|order|trade|marketdata|audit|admin)\.[a-z0-9]+(\.[a-z0-9]+)*$'
foreach ($topic in $topics) {
    if ($topic -notmatch $allowed) {
        throw "主题不符合 mftp.<module>.<name> 规范：$topic"
    }
}

$kafkaTopics = Join-Path $KafkaHome "bin\windows\kafka-topics.bat"
if (-not (Test-Path $kafkaTopics)) {
    throw "找不到 kafka-topics.bat：$kafkaTopics（请设置 KAFKA_HOME）"
}

Write-Host "Kafka: $KafkaHome"
Write-Host "Bootstrap: $BootstrapServers"
Write-Host "主题: $($topics -join ', ')"
if ($ValidateOnly) {
    Write-Host "ValidateOnly: 主题命名与 Kafka 安装校验通过（未创建主题）"
    exit 0
}

foreach ($topic in $topics) {
    & $kafkaTopics --bootstrap-server $BootstrapServers --create --if-not-exists `
        --topic $topic --partitions $Partitions --replication-factor $ReplicationFactor
    if ($LASTEXITCODE -ne 0) {
        throw "创建主题失败：$topic"
    }
}
& $kafkaTopics --bootstrap-server $BootstrapServers --list
Write-Host "Kafka 主题初始化完成。"