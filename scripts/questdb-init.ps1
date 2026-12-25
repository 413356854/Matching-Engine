# 初始化历史库表结构（幂等）：mf_trade / mf_order / order_history / mf_reject / mf_funds_flow /
# mf_kline / mf_kline_anchor + mf_kline_1m 视图。
# 前置：已执行 .\scripts\start-questdb.ps1，且 exchange-bootstrap 已构建。
$ErrorActionPreference = 'Stop'
$ws = Split-Path $PSScriptRoot -Parent
Set-Location $ws

$cp = "exchange-bootstrap\target\classes;exchange-bootstrap\target\dist\lib\*"
if (-not (Test-Path 'exchange-bootstrap\target\classes')) {
    throw "exchange-bootstrap 尚未构建，请先执行：. .\scripts\env.ps1; mvn -B -ntp -pl exchange-bootstrap -am package -DskipTests"
}

. .\scripts\env.ps1
& "$env:JAVA_HOME\bin\java.exe" -Xms32m -Xmx256m -XX:+UseG1GC -cp $cp `
    com.exchange.bootstrap.Bootstrap --service=history-init
exit $LASTEXITCODE
