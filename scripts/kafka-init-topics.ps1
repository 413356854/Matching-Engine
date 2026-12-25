# 创建本项目 Kafka 主题（幂等）；直接调用 Kafka 工具类，避免 Windows 批处理命令行过长问题。
param(
    [string]$KafkaHome = $env:KAFKA_HOME,
    [string]$BootstrapServers = "localhost:9092",
    [int]$Partitions = 3,
    [int]$ReplicationFactor = 1,
    [string]$JavaExecutable = "",
    [switch]$ValidateOnly
)
$ErrorActionPreference = 'Stop'
if (-not $KafkaHome) { $KafkaHome = "C:\Users\ljf\tools\kafka\kafka_2.13-4.4.0" }
if (-not $JavaExecutable) {
    if ($env:JAVA_HOME) { $JavaExecutable = Join-Path $env:JAVA_HOME 'bin\java.exe' }
    else { $JavaExecutable = "C:\Java\jdk-21.0.9\bin\java.exe" }
}
$topics = @(
    "mftp.trade.fills",
    "mftp.order.events",
    "mftp.history.events",
    "mftp.marketdata.depth",
    "mftp.audit.operations",
    "mftp.admin.dlq"
)
$allowed = '^mftp\.(account|order|trade|marketdata|audit|history|admin)\.[a-z0-9]+(\.[a-z0-9]+)*$'
foreach ($topic in $topics) {
    if ($topic -notmatch $allowed) { throw "主题不符合 mftp.<module>.<name> 规范：$topic" }
}
$libs = Join-Path $KafkaHome 'libs'
if (-not (Test-Path $libs)) { throw "找不到 Kafka libs：$libs（请设置 KAFKA_HOME）" }
if (-not (Test-Path $JavaExecutable)) { throw "找不到 java：$JavaExecutable" }
$classpath = "$libs\*"

Write-Host "Kafka: $KafkaHome"
Write-Host "Bootstrap: $BootstrapServers"
Write-Host "主题: $($topics -join ', ')"
if ($ValidateOnly) {
    Write-Host "ValidateOnly: 主题命名/Java/Kafka 安装校验通过（未创建主题）"
    exit 0
}

foreach ($topic in $topics) {
    & $JavaExecutable -Xms32m -Xmx128m -XX:+UseG1GC -cp $classpath org.apache.kafka.tools.TopicCommand `
        --bootstrap-server $BootstrapServers --create --if-not-exists `
        --topic $topic --partitions $Partitions --replication-factor $ReplicationFactor
    if ($LASTEXITCODE -ne 0) { throw "创建主题失败：$topic" }
}
& $JavaExecutable -Xms32m -Xmx128m -XX:+UseG1GC -cp $classpath org.apache.kafka.tools.TopicCommand `
    --bootstrap-server $BootstrapServers --list
Write-Host "Kafka 主题初始化完成。"
