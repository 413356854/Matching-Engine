# 启动 admin（Spring Boot，8081）。默认开发 token：dev-admin-token。
$ErrorActionPreference = 'Stop'
$ws = Split-Path $PSScriptRoot -Parent
Set-Location $ws
. .\scripts\env.ps1
& mvn -B -ntp -pl exchange-admin -am package -DskipTests
& "C:\Java\jdk-21.0.9\bin\java.exe" `
    --add-opens=java.base/jdk.internal.misc=ALL-UNNAMED `
    --add-opens=java.base/sun.nio.ch=ALL-UNNAMED `
    --add-opens=java.base/java.lang=ALL-UNNAMED `
    --add-opens=java.base/java.util.zip=ALL-UNNAMED `
    -Xms64m -Xmx384m -XX:+UseSerialGC `
    -jar exchange-admin\target\exchange-admin-1.0.0-SNAPSHOT.jar