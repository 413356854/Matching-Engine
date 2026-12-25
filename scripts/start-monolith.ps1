# 构建并启动开发用单体（所有原服务在同一 JVM）。
# 默认构建 -> 启动 -> 等 Admin 就绪并打开监控中心；无桌面/CI 场景显式传 -SkipOpenMonitor。
# 额外 JVM 参数示例（调整 WAL 数据目录，避免加载旧压测 WAL）：
#   .\scripts\start-monolith.ps1 -JvmArg '-Dwal.dir=./data/wal-dev'
param(
    [switch]$SkipBuild,
    [switch]$SkipOpenMonitor,
    [string]$AdminUrl = 'http://127.0.0.1:8081',
    # 内存紧张：单 JVM 默认 768MB 堆；可下调做冒烟，压测按需上调
    [int]$MaxHeapMb = 768,
    [string[]]$JvmArg = @()
)
$ErrorActionPreference = 'Stop'
$ws = Split-Path $PSScriptRoot -Parent
Set-Location $ws
. .\scripts\env.ps1

if (-not $SkipBuild) {
    & mvn -B -ntp package -DskipTests
    if ($LASTEXITCODE -ne 0) { throw '单体构建失败' }
}

$jarRelative = 'target\exchange-monolith-1.0.0-SNAPSHOT.jar'
$jar = Join-Path $ws $jarRelative
if (-not (Test-Path -LiteralPath $jar)) {
    throw "找不到单体包：$jar（请去掉 -SkipBuild 重新构建）"
}

$javaArgs = @(
    # Aeron/Agrona 在 JDK 21 下需要这些 add-opens（与 start-service.ps1 一致）
    '--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED',
    '--add-opens=java.base/sun.nio.ch=ALL-UNNAMED',
    '--add-opens=java.base/java.lang=ALL-UNNAMED',
    '--add-opens=java.base/java.util.zip=ALL-UNNAMED',
    '-Xms64m', "-Xmx${MaxHeapMb}m", '-XX:MaxMetaspaceSize=192m', '-XX:+UseG1GC',
    '-Dfile.encoding=UTF-8', '-Dstdout.encoding=UTF-8', '-Dstderr.encoding=UTF-8'
) + $JvmArg + @('-jar', $jarRelative)

$process = Start-Process -FilePath 'C:\Java\jdk-21.0.9\bin\java.exe' `
    -ArgumentList $javaArgs -WorkingDirectory $ws -NoNewWindow -PassThru
if (-not $SkipOpenMonitor) {
    & (Join-Path $PSScriptRoot 'open-monitor-center.ps1') `
        -AdminUrl $AdminUrl -WaitSeconds 150
}
$process.WaitForExit()
exit $process.ExitCode
