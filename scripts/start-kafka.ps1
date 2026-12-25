# 启动本地 Kafka 4.x（KRaft，单节点），低堆参数；直接调用 Java 避免批处理命令行过长。
param(
    [string]$KafkaHome = $env:KAFKA_HOME,
    [string]$JavaExecutable = "",
    [switch]$FormatIfNeeded
)
$ErrorActionPreference = 'Stop'
if (-not $KafkaHome) { $KafkaHome = "C:\Users\ljf\tools\kafka\kafka_2.13-4.4.0" }
if (-not $JavaExecutable) {
    if ($env:JAVA_HOME) { $JavaExecutable = Join-Path $env:JAVA_HOME 'bin\java.exe' }
    else { $JavaExecutable = "C:\Java\jdk-21.0.9\bin\java.exe" }
}
$ws = Split-Path $PSScriptRoot -Parent
$config = Join-Path $KafkaHome 'config\server.properties'
$libs = Join-Path $KafkaHome 'libs'
$classpath = "$libs\*"
$logs = Join-Path $ws 'logs\kafka'
New-Item -ItemType Directory -Force -Path $logs | Out-Null

if (-not (Test-Path (Join-Path $libs 'kafka_2.13-4.4.0.jar'))) {
    throw "Kafka libs 不完整：$libs"
}

$dataDir = 'C:\tmp\kraft-combined-logs'
if (-not (Test-Path (Join-Path $dataDir 'meta.properties'))) {
    if (-not $FormatIfNeeded) {
        throw "Kafka 存储未格式化：$dataDir；请使用 -FormatIfNeeded 首次初始化，或检查 config\server.properties 的 log.dirs。"
    }
    $raw = & $JavaExecutable -Xms32m -Xmx128m -XX:+UseG1GC -cp $classpath kafka.tools.StorageTool random-uuid 2>&1
    $clusterId = (($raw | Out-String).Trim() -split "`r?`n" | Where-Object { $_ -match '^[A-Za-z0-9_-]{16,}$' } | Select-Object -Last 1)
    if (-not $clusterId) { throw "生成 clusterId 失败：$raw" }
    & $JavaExecutable -Xms32m -Xmx128m -XX:+UseG1GC -cp $classpath kafka.tools.StorageTool format `
        -t $clusterId -c $config --standalone
    if ($LASTEXITCODE -ne 0) { throw "Kafka 存储格式化失败" }
}

$outLog = Join-Path $logs 'server.out.log'
$errLog = Join-Path $logs 'server.err.log'
$javaArgs = @(
    '-Xms96m', '-Xmx256m', '-XX:+UseG1GC',
    ('-Dkafka.logs.dir="' + $logs + '"'),
    '-cp', ('"' + $classpath + '"'),
    'kafka.Kafka', ('"' + $config + '"')
)
$process = Start-Process -FilePath $JavaExecutable -ArgumentList $javaArgs `
    -RedirectStandardOutput $outLog -RedirectStandardError $errLog -PassThru -WindowStyle Hidden
$deadline = (Get-Date).AddSeconds(90)
while ((Get-Date) -lt $deadline) {
    Start-Sleep -Seconds 2
    if (Get-NetTCPConnection -LocalPort 9092 -State Listen -ErrorAction SilentlyContinue) {
        "KAFKA_PID=$($process.Id)" | Out-File (Join-Path $logs 'kafka.pid') -Encoding ascii
        Write-Host "Kafka 已启动，PID=$($process.Id)，日志：$outLog"
        exit 0
    }
    if ($process.HasExited) { break }
}
Get-Content $outLog -Tail 40 -ErrorAction SilentlyContinue
throw "Kafka 启动失败"
