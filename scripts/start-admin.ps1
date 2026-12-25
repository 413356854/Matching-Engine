# 启动 admin（Spring Boot，8081）。默认开启 JWT 登录鉴权（exchange.admin.security-enabled=true）：
# 先用 sys_user 账号密码 POST /api/auth/login 获取 Bearer Token（管理后台内置账号 admin / admin，
# 由 Flyway V4 写入，登录框默认填充；首次登录后请修改密码）；生产用 EXCHANGE_ADMIN_JWT_SECRET 覆盖 jwt.secret。
# 本地免登陆调试可手动加 JVM 参数 -Dexchange.admin.security-enabled=false。
param(
    [string]$AdminUrl = 'http://127.0.0.1:8081',
    # 无桌面/CI 场景可显式跳过；默认就绪后打开监控中心页面。
    [switch]$SkipOpenMonitor
)
$ErrorActionPreference = 'Stop'
$ws = Split-Path $PSScriptRoot -Parent
Set-Location $ws
. .\scripts\env.ps1
& mvn -B -ntp -pl exchange-admin -am package -DskipTests
if ($LASTEXITCODE -ne 0) { throw 'exchange-admin 构建失败' }

$javaArgs = @(
    '--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED',
    '--add-opens=java.base/sun.nio.ch=ALL-UNNAMED',
    '--add-opens=java.base/java.lang=ALL-UNNAMED',
    '--add-opens=java.base/java.util.zip=ALL-UNNAMED',
    '-Xms64m', '-Xmx384m', '-XX:+UseG1GC',
    '-jar', 'exchange-admin\target\exchange-admin-1.0.0-SNAPSHOT.jar'
)
$admin = Start-Process -FilePath 'C:\Java\jdk-21.0.9\bin\java.exe' `
    -ArgumentList $javaArgs -WorkingDirectory $ws -NoNewWindow -PassThru
if (-not $SkipOpenMonitor) {
    & (Join-Path $PSScriptRoot 'open-monitor-center.ps1') `
        -AdminUrl $AdminUrl -WaitSeconds 120
}
$admin.WaitForExit()
exit $admin.ExitCode
