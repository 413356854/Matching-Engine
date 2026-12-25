# 启动本项目专用的 QuestDB 实例（历史库）。
# 数据目录、端口均与机器上既有实例隔离：HTTP 19000 / PG 18812 / ILP 19009。
#
# 用法：
#   .\scripts\start-questdb.ps1              # 后台启动并等待就绪
#   .\scripts\start-questdb.ps1 -Foreground  # 前台运行（Ctrl+C 停止）
param(
    [string]$QuestDbHome = $env:QUESTDB_HOME,
    [string]$DataDir = $env:QUESTDB_DATA,
    [switch]$Foreground
)

$ErrorActionPreference = 'Stop'
$ws = Split-Path $PSScriptRoot -Parent
if (-not $DataDir) { $DataDir = Join-Path $ws 'data\questdb' }

# 1) 定位 QuestDB 发行包（含 bin\java.exe 的运行时镜像）
if (-not $QuestDbHome) {
    $toolsRoot = 'C:\Users\ljf\tools\questdb'
    $found = Get-ChildItem $toolsRoot -Directory -Filter 'questdb-*' -ErrorAction SilentlyContinue |
        Where-Object { Test-Path (Join-Path $_.FullName 'bin\java.exe') } |
        Sort-Object Name -Descending | Select-Object -First 1
    if ($found) { $QuestDbHome = $found.FullName }
}
if (-not $QuestDbHome -or -not (Test-Path (Join-Path $QuestDbHome 'bin\java.exe'))) {
    throw "找不到 QuestDB 发行包；请设置 `$env:QUESTDB_HOME 指向解压目录（含 bin\java.exe）"
}

# 2) 数据目录与配置（首次运行时把仓库内模板复制进去）
New-Item -ItemType Directory -Force (Join-Path $DataDir 'conf') | Out-Null
$confFile = Join-Path $DataDir 'conf\server.conf'
if (-not (Test-Path $confFile)) {
    Copy-Item (Join-Path $ws 'config\questdb-server.conf') $confFile
    Write-Host "已生成实例配置：$confFile"
}

# 3) 已在运行则直接返回
$listening = Get-NetTCPConnection -LocalPort 19000 -State Listen -ErrorAction SilentlyContinue
if ($listening) {
    Write-Host "QuestDB 已在运行（19000 已监听，PID=$($listening[0].OwningProcess)），跳过启动。"
    exit 0
}

$java = Join-Path $QuestDbHome 'bin\java.exe'
$jvmArgs = @(
    '-ea', '-Dnoebug',
    '-XX:+UseG1GC',
    '-Xms64m', '-Xmx512m',
    '--sun-misc-unsafe-memory-access=allow',
    '--enable-native-access=io.questdb',
    '--add-opens=java.base/java.lang=io.questdb',
    '--add-opens=java.base/java.lang.reflect=io.questdb',
    '--add-opens=java.base/java.nio=io.questdb',
    '--add-opens=java.base/java.time.zone=io.questdb',
    '--add-exports=java.base/jdk.internal.vm=io.questdb',
    '-m', 'io.questdb/io.questdb.ServerMain',
    '-d', "`"$DataDir`""
)

if ($Foreground) {
    Write-Host "QuestDB 前台运行：$DataDir"
    & $java @jvmArgs
    exit $LASTEXITCODE
}

$stdout = Join-Path $DataDir 'console.out.log'
$stderr = Join-Path $DataDir 'console.err.log'
$process = Start-Process -FilePath $java -ArgumentList $jvmArgs -PassThru -WindowStyle Hidden `
    -RedirectStandardOutput $stdout -RedirectStandardError $stderr
Set-Content -Path (Join-Path $DataDir 'questdb.pid') -Value $process.Id -Encoding ascii

# 4) 等待 HTTP 就绪（最多 30 秒）
$deadline = (Get-Date).AddSeconds(30)
$ready = $false
while ((Get-Date) -lt $deadline) {
    if ($process.HasExited) { break }
    try {
        $null = Invoke-WebRequest 'http://localhost:19000/exec?query=select%201' -TimeoutSec 2 -UseBasicParsing
        $ready = $true
        break
    } catch {
        Start-Sleep -Milliseconds 500
    }
}
if (-not $ready) {
    Write-Host "QuestDB 未在 30 秒内就绪，日志：$stdout / $stderr"
    Get-Content $stderr -Tail 20 -ErrorAction SilentlyContinue
    exit 1
}

Write-Host "QuestDB 已启动（PID=$($process.Id)）"
Write-Host "  Web Console : http://localhost:19000"
Write-Host "  PG (JDBC)   : jdbc:postgresql://localhost:18812/qdb_matching_flash   (admin/quest)"
Write-Host "  ILP/TCP     : localhost:19009"
Write-Host "  数据目录    : $DataDir"
