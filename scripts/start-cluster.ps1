# 启动集群：WAL（内嵌 Aeron driver）-> History -> Account -> MarketData -> WebSocket -> Order -> Gateway（各自独立 JVM 进程）
param([switch]$Build)
$ErrorActionPreference = 'Stop'
$scripts = $PSScriptRoot
if ($Build) {
    & (Join-Path $scripts 'start-service.ps1') -Service wal -Build
} else {
    & (Join-Path $scripts 'start-service.ps1') -Service wal
}
Start-Sleep -Seconds 2
& (Join-Path $scripts 'start-service.ps1') -Service history
& (Join-Path $scripts 'start-service.ps1') -Service account
# 行情模块消费 Order update 线程的聚合行情队列（marketdata-tick-aeron 1700），需在成交前就绪
& (Join-Path $scripts 'start-service.ps1') -Service marketdata
# 盘口推送模块消费 Order update 线程的盘口快照队列（orderbook-aeron 1800）
& (Join-Path $scripts 'start-service.ps1') -Service websocket
& (Join-Path $scripts 'start-service.ps1') -Service order
Start-Sleep -Seconds 2
& (Join-Path $scripts 'start-service.ps1') -Service gateway
Write-Host "集群启动完成：Gateway=9090，WebSocket=9108(/ws/orderbook)，日志见 logs\\*.log"
