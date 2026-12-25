# Matching Flash - 阶段 0 统一环境（Oracle JDK 21.0.9 + Apache Maven 3.9.11）
# 用法：. .\scripts\env.ps1
$env:JAVA_HOME = 'C:\Java\jdk-21.0.9'
$mavenHome = 'C:\Users\ljf\Documents\apache-maven-3.9.11'
if ($env:Path -notlike "*$mavenHome\bin*") {
    $env:Path = "$mavenHome\bin;$env:Path"
}
if ($env:Path -notlike "*$env:JAVA_HOME\bin*") {
    $env:Path = "$env:JAVA_HOME\bin;$env:Path"
}

# 本机 7.9 GB 内存 + 8 GB 页面文件，且常驻 IDEA/浏览器/QuestDB；Maven 默认堆会因提交内存
# 不足崩溃（实测 hs_err: Native memory allocation (malloc) failed）。这里给 Maven JVM 限堆，
# 并统一使用 G1GC（覆盖旧终端里之前加载的 SerialGC 值）。
$env:MAVEN_OPTS = '--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED -Xms64m -Xmx384m -XX:MaxMetaspaceSize=192m -XX:ReservedCodeCacheSize=64m -XX:+UseG1GC'
