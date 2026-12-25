# ============================================================================
# 程序/管理后台启动并就绪后，用系统默认浏览器打开监控中心页面。
# 默认使用 admin 的实时监控入口：http://127.0.0.1:8081/admin/
#
# 用法：
#   .\scripts\open-monitor-center.ps1
#   .\scripts\open-monitor-center.ps1 -AdminUrl http://127.0.0.1:8081
#   .\scripts\open-monitor-center.ps1 -WhatIf      # 只打印将要打开的 URL，不启动浏览器
#
# 说明：等待页面 HTTP 200 后再打开；浏览器无法启动时只告警，不阻断服务/压测。
# 无桌面/CI 场景由调用方显式传 -SkipOpenMonitor，避免自动打开浏览器。
# ============================================================================
[CmdletBinding(SupportsShouldProcess = $true)]
param(
    [string]$AdminUrl = 'http://127.0.0.1:8081',
    [int]$WaitSeconds = 30
)

$ErrorActionPreference = 'Stop'
if ($WaitSeconds -lt 0) {
    throw "WaitSeconds 必须 >= 0：$WaitSeconds"
}
$uri = $null
if (-not [Uri]::TryCreate($AdminUrl, [UriKind]::Absolute, [ref]$uri) -or
    ($uri.Scheme -ne 'http' -and $uri.Scheme -ne 'https')) {
    throw "AdminUrl 必须是 http/https 地址：$AdminUrl"
}
$monitorUrl = $AdminUrl.TrimEnd('/') + '/admin/'

if (-not $WhatIfPreference) {
    $deadline = (Get-Date).AddSeconds($WaitSeconds)
    $ready = $false
    while ($true) {
        try {
            $response = Invoke-WebRequest -Uri $monitorUrl -UseBasicParsing -TimeoutSec 3
            if ($response.StatusCode -eq 200) {
                $ready = $true
                break
            }
        } catch {
            # admin 可能仍在启动，继续等到截止时间。
        }
        if ((Get-Date) -ge $deadline) {
            break
        }
        Start-Sleep -Milliseconds 500
    }
    if (-not $ready) {
        Write-Warning "监控中心在 ${WaitSeconds}s 内未就绪，无法打开页面：$monitorUrl"
        exit 1
    }
}

if ($PSCmdlet.ShouldProcess($monitorUrl, '使用默认浏览器打开监控中心页面')) {
    try {
        Start-Process -FilePath $monitorUrl
        Write-Host "[monitor] 已打开监控中心页面：$monitorUrl"
    } catch {
        Write-Warning "打开监控中心页面失败（$monitorUrl）：$($_.Exception.Message)"
        exit 1
    }
}
exit 0
