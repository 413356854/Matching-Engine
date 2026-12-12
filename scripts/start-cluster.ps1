# 启动远程 RPC 集群：Aeron driver -> Account -> Order -> Gateway（各自独立 JVM 进程）
param([switch]$Build)
$ErrorActionPreference = 'Stop'
$scripts = Split-Path $PSScriptRoot
if ($Build) {
    & (Join-Path $scripts 'start-service.ps1') -Service driver -Build
} else {
    & (Join-Path $scripts 'start-service.ps1') -Service driver
}
Start-Sleep -Seconds 2
& (Join-Path $scripts 'start-service.ps1') -Service account
& (Join-Path $scripts 'start-service.ps1') -Service order
Start-Sleep -Seconds 2
& (Join-Path $scripts 'start-service.ps1') -Service gateway
Write-Host "集群启动完成：Gateway=9090，日志见 logs\\*.log"