# 以独立进程启动 bootstrap 服务：wal/account/order/gateway/shadow/marketdata/websocket/history/dev
# （wal 服务内嵌 Aeron MediaDriver，随 wal 启停；不再有独立 driver 进程）
param(
    [ValidateSet('wal','account','order','gateway','shadow','marketdata','websocket','history','dev')]
    [string]$Service = 'dev',
    [switch]$Build,
    # 本机内存紧张：默认 384MB 堆，端到端脚本可下调
    [int]$MaxHeapMb = 384,
    # GC 策略：项目默认统一 G1GC；serial/parallel 仅保留用于显式 GC 对照
    [ValidateSet('serial','g1','parallel')]
    [string]$Gc = 'g1',
    # 额外的 JVM 参数，如 -JvmArg '-Dhistory.enabled=false'
    [string[]]$JvmArg = @()
)
$ErrorActionPreference = 'Stop'
$ws = Split-Path $PSScriptRoot -Parent
Set-Location $ws
. .\scripts\env.ps1

if ($Build) {
    & mvn -B -ntp -pl exchange-bootstrap -am package -DskipTests
    if ($LASTEXITCODE -ne 0) { throw "bootstrap 构建失败" }
}

$cp = "exchange-bootstrap\target\classes;exchange-bootstrap\target\dist\lib\*"
$java = "C:\Java\jdk-21.0.9\bin\java.exe"
$logs = Join-Path $ws "logs"
New-Item -ItemType Directory -Force -Path $logs | Out-Null

$gcArgs = switch ($Gc) {
    'serial' { @('-XX:+UseSerialGC') }
    'g1' { @('-XX:+UseG1GC') }
    'parallel' { @('-XX:+UseParallelGC') }
}
$baseArgs = @(
    '--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED',
    '--add-opens=java.base/sun.nio.ch=ALL-UNNAMED',
    '--add-opens=java.base/java.lang=ALL-UNNAMED',
    '--add-opens=java.base/java.util.zip=ALL-UNNAMED',
    '-Xms64m', "-Xmx${MaxHeapMb}m", '-XX:MaxMetaspaceSize=192m'
)
$tailArgs = @(
    '-cp', $cp,
    'com.exchange.bootstrap.Bootstrap', "--service=$Service"
)
$javaArgs = $baseArgs + $gcArgs + $JvmArg + $tailArgs

$outLog = Join-Path $logs "$Service.out.log"
$errLog = Join-Path $logs "$Service.err.log"
$process = Start-Process -FilePath $java -ArgumentList $javaArgs -WorkingDirectory $ws `
    -RedirectStandardOutput $outLog -RedirectStandardError $errLog -PassThru -WindowStyle Hidden

$pidFile = Join-Path $logs 'pids.txt'
"$Service=$($process.Id)" | Out-File -Append -Encoding utf8 $pidFile
Write-Host "启动 $Service，PID=$($process.Id)"
Write-Host "日志：$outLog / $errLog"
return $process
