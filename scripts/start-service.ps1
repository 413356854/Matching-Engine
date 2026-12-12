# 以独立进程启动 bootstrap 服务：driver/account/order/gateway/shadow/marketdata/dev
param(
    [ValidateSet('driver','account','order','gateway','shadow','marketdata','dev')]
    [string]$Service = 'dev',
    [switch]$Build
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

$javaArgs = @(
    '--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED',
    '--add-opens=java.base/sun.nio.ch=ALL-UNNAMED',
    '--add-opens=java.base/java.lang=ALL-UNNAMED',
    '--add-opens=java.base/java.util.zip=ALL-UNNAMED',
    '-Xms64m', '-Xmx384m', '-XX:+UseSerialGC',
    '-cp', $cp,
    'com.exchange.bootstrap.Bootstrap', "--service=$Service"
)
$outLog = Join-Path $logs "$Service.out.log"
$errLog = Join-Path $logs "$Service.err.log"
$process = Start-Process -FilePath $java -ArgumentList $javaArgs -WorkingDirectory $ws `
    -RedirectStandardOutput $outLog -RedirectStandardError $errLog -PassThru -WindowStyle Hidden

$pidFile = Join-Path $logs 'pids.txt'
"$Service=$($process.Id)" | Out-File -Append -Encoding utf8 $pidFile
Write-Host "启动 $Service，PID=$($process.Id)"
Write-Host "日志：$outLog / $errLog"