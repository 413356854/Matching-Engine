# 构建并启动 dev 全链路（Gateway + Order + Account，单进程）。
$ErrorActionPreference = 'Stop'
$ws = Split-Path $PSScriptRoot -Parent
Set-Location $ws
. .\scripts\env.ps1
& mvn -B -ntp -pl exchange-bootstrap -am package -DskipTests
$cp = "exchange-bootstrap\target\classes;exchange-bootstrap\target\dist\lib\*"
& "C:\Java\jdk-21.0.9\bin\java.exe" --add-opens=java.base/jdk.internal.misc=ALL-UNNAMED `
    --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED `
    -Xms64m -Xmx384m -cp $cp com.exchange.bootstrap.Bootstrap --service=dev