# ============================================================================
# 端到端冒烟：admin 新增用户 -> admin 充值 -> Gateway 下单（BTC-USDT / ETH-USDT）-> 撮合成交
#
# 链路：WAL（内嵌 Aeron driver）+ Account + Order + Gateway + Admin（5 个 JVM）
#   1. POST /api/admin/users            新增买方/卖方（冒烟脚本显式关闭 JWT 鉴权，免登录取用）
#   2. POST /api/admin/users/{id}/deposit  充值 USDT / BTC / ETH（Aeron RPC -> 账户服务）
#   3. TCP 9090 下单：卖方挂单 + 买方吃单，校验 accepted/trade/update 帧
#
# 用法：
#   .\scripts\e2e-order-flow.ps1                 # 启动全部进程 -> 冒烟 -> 停止
#   .\scripts\e2e-order-flow.ps1 -KeepRunning    # 冒烟后保留进程（便于手工继续测试）
#   .\scripts\e2e-order-flow.ps1 -SkipStart      # 复用已经启动的集群 + admin
#   .\scripts\e2e-order-flow.ps1 -Build          # 先构建 bootstrap/admin
#   .\scripts\e2e-order-flow.ps1 -SkipOpenMonitor  # 无桌面环境不打开监控中心
# ============================================================================
param(
    [switch]$SkipStart,
    [switch]$KeepRunning,
    [switch]$Build,
    # 默认 admin 就绪后自动打开监控中心页面；仅无桌面/CI 场景显式跳过。
    [switch]$SkipOpenMonitor,
    [int]$MaxHeapMb = 256,
    [string]$AdminUrl = 'http://127.0.0.1:8081',
    [string]$GatewayHost = '127.0.0.1',
    [int]$GatewayPort = 9090,
    # 顺序必须与 config/market.properties 的 market.symbols 一致（symbolId = 下标 + 1）
    [string[]]$Pair = @('BTC-USDT:100:10', 'ETH-USDT:20:5')
)
$ErrorActionPreference = 'Stop'
$ws = Split-Path $PSScriptRoot -Parent
Set-Location $ws
. .\scripts\env.ps1

$logs = Join-Path $ws 'logs'
New-Item -ItemType Directory -Force -Path $logs | Out-Null
$started = [System.Collections.ArrayList]::new()

function Wait-Tcp {
    param([string]$TargetHost, [int]$Port, [string]$Name, [int]$TimeoutSeconds = 90)
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        $client = $null
        try {
            $client = [System.Net.Sockets.TcpClient]::new()
            $client.Connect($TargetHost, $Port)
            if ($client.Connected) {
                Write-Host "[ready] $Name ($TargetHost`:$Port)"
                return
            }
        } catch {
            # 未就绪，继续等待
        } finally {
            if ($null -ne $client) { $client.Dispose() }
        }
        Start-Sleep -Milliseconds 500
    }
    throw "等待 $Name ($TargetHost`:$Port) 超时（${TimeoutSeconds}s）"
}

function Wait-Http {
    param([string]$Url, [string]$Name, [int]$TimeoutSeconds = 150)
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        try {
            $response = Invoke-WebRequest -Uri $Url -UseBasicParsing -TimeoutSec 3
            if ($response.StatusCode -eq 200) {
                Write-Host "[ready] $Name ($Url)"
                return
            }
        } catch {
            # 未就绪，继续等待
        }
        Start-Sleep -Milliseconds 750
    }
    throw "等待 $Name ($Url) 超时（${TimeoutSeconds}s）"
}

function Start-BootstrapService {
    param([string]$Service, [string[]]$JvmArgs)
    $process = & (Join-Path $PSScriptRoot 'start-service.ps1') `
        -Service $Service -MaxHeapMb $MaxHeapMb -JvmArg $JvmArgs | Select-Object -Last 1
    if ($null -eq $process) { throw "启动 $Service 失败" }
    [void]$started.Add($process)
    return $process
}

$java = 'C:\Java\jdk-21.0.9\bin\java.exe'
$serviceJvmArgs = @('-Dhistory.enabled=false')

try {
    if ($Build -or -not (Test-Path 'exchange-bootstrap\target\dist\lib') -or
        -not (Test-Path 'exchange-admin\target\exchange-admin-1.0.0-SNAPSHOT.jar')) {
        & mvn -B -ntp -pl exchange-bootstrap,exchange-admin -am package -DskipTests
        if ($LASTEXITCODE -ne 0) { throw '构建失败' }
    }

    if (-not $SkipStart) {
        Write-Host '启动 WAL(Aeron driver) / History / Account / MarketData / Order / Gateway / Admin ...'
        Start-BootstrapService -Service 'wal' -JvmArgs $serviceJvmArgs | Out-Null
        Start-Sleep -Seconds 2
        # History 消费 order-slot-N-history-aeron；e2e 当前只排空不写 QuestDB（history.enabled=false）
        Start-BootstrapService -Service 'history' -JvmArgs $serviceJvmArgs | Out-Null
        Wait-Http -Url 'http://127.0.0.1:9106/health' -Name 'history'
        Start-BootstrapService -Service 'account' -JvmArgs $serviceJvmArgs | Out-Null
        Wait-Http -Url 'http://127.0.0.1:9103/health' -Name 'account'
        # MarketData 消费 Order update 线程发送的聚合行情队列；先于下单就绪，避免行情出站背压
        Start-BootstrapService -Service 'marketdata' -JvmArgs $serviceJvmArgs | Out-Null
        Wait-Http -Url 'http://127.0.0.1:9107/health' -Name 'marketdata'
        Start-BootstrapService -Service 'order' -JvmArgs $serviceJvmArgs | Out-Null
        Wait-Http -Url 'http://127.0.0.1:9102/health' -Name 'order'
        Start-BootstrapService -Service 'gateway' -JvmArgs $serviceJvmArgs | Out-Null
        Wait-Tcp -TargetHost $GatewayHost -Port $GatewayPort -Name 'gateway'

        # 冒烟场景显式关闭 JWT 鉴权（exchange.admin.security-enabled=false）；Kafka 审计本次关闭
        $adminArgs = @(
            '-Xms32m', "-Xmx${MaxHeapMb}m", '-XX:MaxMetaspaceSize=192m', '-XX:+UseG1GC',
            # Aeron client（充值 RPC）需要访问 jdk.internal.misc（Agrona Unsafe）
            '--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED',
            '--add-opens=java.base/sun.nio.ch=ALL-UNNAMED',
            '--add-opens=java.base/java.lang=ALL-UNNAMED',
            '-Dexchange.admin.security-enabled=false',
            '-Dexchange.kafka.enabled=false',
            '-jar', 'exchange-admin\target\exchange-admin-1.0.0-SNAPSHOT.jar'
        )
        $admin = Start-Process -FilePath $java -ArgumentList $adminArgs -WorkingDirectory $ws `
            -RedirectStandardOutput (Join-Path $logs 'admin.e2e.out.log') `
            -RedirectStandardError (Join-Path $logs 'admin.e2e.err.log') `
            -PassThru -WindowStyle Hidden
        [void]$started.Add($admin)
        Wait-Http -Url "$AdminUrl/actuator/health" -Name 'admin'
    }

    if (-not $SkipOpenMonitor) {
        & (Join-Path $PSScriptRoot 'open-monitor-center.ps1') -AdminUrl $AdminUrl
    }

    Write-Host '新增用户 / 充值 / 下单 ...'
    $cp = 'exchange-bootstrap\target\classes;exchange-bootstrap\target\dist\lib\*'
    $pairArgs = $Pair | ForEach-Object { "--pair=$_" }
    # 冒烟客户端走 Agrona/SBE 组帧，需要与核心服务相同的 add-opens
    & $java -XX:+UseG1GC --add-opens=java.base/jdk.internal.misc=ALL-UNNAMED `
        --add-opens=java.base/sun.nio.ch=ALL-UNNAMED `
        -cp $cp com.exchange.bootstrap.tools.AdminOrderFlowMain `
        "--admin=$AdminUrl" "--host=$GatewayHost" "--port=$GatewayPort" @pairArgs
    if ($LASTEXITCODE -ne 0) { throw "端到端下单冒烟失败（exit=$LASTEXITCODE）" }
    Write-Host '端到端冒烟通过：新增用户 -> 充值 -> BTC-USDT / ETH-USDT 请求受理入队（真实成交状态待后续回推）'
} finally {
    if (-not $KeepRunning -and -not $SkipStart) {
        foreach ($process in $started) {
            if ($null -ne $process -and -not $process.HasExited) {
                Stop-Process -Id $process.Id -Force -ErrorAction SilentlyContinue
            }
        }
        Write-Host '已停止本次启动的进程（-KeepRunning 可保留现场）'
    }
}
