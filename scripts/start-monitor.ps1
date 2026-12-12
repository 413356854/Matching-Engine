# 启动 monitor（Spring Boot，8082，Prometheus）。
$ErrorActionPreference = 'Stop'
$ws = Split-Path $PSScriptRoot -Parent
Set-Location $ws
. .\scripts\env.ps1
& mvn -B -ntp -pl exchange-monitor -am package -DskipTests
& "C:\Java\jdk-21.0.9\bin\java.exe" -Xms64m -Xmx384m -XX:+UseSerialGC `
    -jar exchange-monitor\target\exchange-monitor-1.0.0-SNAPSHOT.jar