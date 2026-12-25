# ============================================================================
# 清理旧的本地核心业务数据，供压测/测试从空白状态启动：
#   data\wal      WAL 模块的队列消息 WAL（Order/Account 序列号会从 1 重新开始）
#   data\order    旧 Order/Shadow WAL 数据目录（OrderService 已不再直接读写 WAL）
#   data\shadow   Shadow 快照等派生状态
#   data\aeron\publications  Aeron IPC 发布端日志缓冲（*.logbuffer）
#   可选 -IncludeQuestDb 时同时清理本项目 data\questdb 历史库目录
#
# 不清理：
#   data\aeron 下除 publications 外的其余文件（WAL 启动时自身会重建 / 运行时生成）、
#   logs、Admin MySQL、Kafka 存储。这些不是 Order/Account 本次压测的内存/文件业务状态；
#   压测默认关闭历史与 Admin Kafka。
#
# 安全约束：
#   - 只能在相关服务已停止时执行；使用默认 data 根目录时会检查项目 Java 进程（含单体）。
#   - 只删除 DataRoot 下的固定子目录；拒绝清理带 ReparsePoint 的目录链接。
#   - 支持 PowerShell 通用参数 -WhatIf，只打印将删除的目录，不改动文件。
#
# 用法：
#   .\scripts\clean-business-data.ps1
#   .\scripts\clean-business-data.ps1 -WhatIf
#   .\scripts\clean-business-data.ps1 -IncludeQuestDb
#   .\scripts\clean-business-data.ps1 -DataRoot C:\temp\matching-flash-data
# ============================================================================
[CmdletBinding(SupportsShouldProcess = $true, ConfirmImpact = 'Medium')]
param(
    [string]$DataRoot = '',
    # 默认不清历史库；需要连 data\questdb 一起清理时显式指定，且须先停止 QuestDB。
    [switch]$IncludeQuestDb
)

$ErrorActionPreference = 'Stop'
$ws = Split-Path $PSScriptRoot -Parent
$defaultDataRoot = [IO.Path]::GetFullPath((Join-Path $ws 'data'))
if ([string]::IsNullOrWhiteSpace($DataRoot)) {
    $DataRoot = $defaultDataRoot
}
$dataRootFull = [IO.Path]::GetFullPath($DataRoot)
if (-not (Test-Path -LiteralPath $dataRootFull -PathType Container)) {
    Write-Host "[clean] 数据根目录不存在，无需清理：$dataRootFull"
    exit 0
}
$dataRootItem = Get-Item -LiteralPath $dataRootFull -Force
if (($dataRootItem.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) {
    throw "拒绝把 ReparsePoint 目录链接作为数据根目录：$($dataRootItem.FullName)"
}
if ($dataRootItem.FullName -eq [IO.Path]::GetPathRoot($dataRootItem.FullName)) {
    throw "拒绝把磁盘根目录作为 DataRoot：$($dataRootItem.FullName)"
}
$dataRootFull = $dataRootItem.FullName.TrimEnd('\', '/')
$dataPrefix = $dataRootFull + [IO.Path]::DirectorySeparatorChar

if ($IncludeQuestDb) {
    # QuestDB 通常由独立发行包进程运行；检查命令行明确指向待清理目录的进程。
    $escapedRoot = [regex]::Escape($dataRootFull)
    $questDbProcesses = @(Get-CimInstance Win32_Process -Filter "Name='java.exe'" `
        -ErrorAction SilentlyContinue | Where-Object {
            $_.CommandLine -and $_.CommandLine -match 'io\.questdb\.ServerMain' `
                -and $_.CommandLine -match $escapedRoot
        })
    if ($questDbProcesses.Count -gt 0) {
        $ids = ($questDbProcesses | ForEach-Object { $_.ProcessId }) -join ', '
        throw "QuestDB 正在使用 $dataRootFull（PID=$ids）；请先执行 stop-questdb.ps1 再清理。"
    }
}

if ($dataRootFull.Equals($defaultDataRoot.TrimEnd('\', '/'), [StringComparison]::OrdinalIgnoreCase)) {
    # 项目任何服务/压测单体正在使用默认 data 目录时禁止删除，避免把运行中的状态删掉。
    $projectOwners = @(Get-CimInstance Win32_Process -Filter "Name='java.exe'" `
        -ErrorAction SilentlyContinue | Where-Object {
            $_.CommandLine -and $_.CommandLine -match 'exchange-monolith|com\.exchange\.'
        })
    if ($projectOwners.Count -gt 0) {
        $ids = ($projectOwners | ForEach-Object { $_.ProcessId }) -join ', '
        throw "检测到项目服务进程正在运行（PID=$ids）；请先停止项目服务（stop-cluster.ps1 或压测单体）再清理旧业务数据。"
    }
}

$targets = @(
    [pscustomobject]@{ Name = '队列消息 WAL'; Relative = 'wal' },
    [pscustomobject]@{ Name = '旧 Order/Shadow WAL 目录'; Relative = 'order' },
    [pscustomobject]@{ Name = 'Shadow 派生态'; Relative = 'shadow' },
    [pscustomobject]@{ Name = 'Aeron publications'; Relative = 'aeron\publications' }
)
if ($IncludeQuestDb) {
    $targets += [pscustomobject]@{ Name = 'QuestDB 历史库'; Relative = 'questdb' }
}

$totalBytes = [long]0
$removedCount = 0
foreach ($target in $targets) {
    $path = [IO.Path]::GetFullPath((Join-Path $dataRootFull $target.Relative))
    if (-not $path.StartsWith($dataPrefix, [StringComparison]::OrdinalIgnoreCase)) {
        throw "拒绝清理 data 根目录之外的路径：$path"
    }
    if (-not (Test-Path -LiteralPath $path)) {
        Write-Host "[clean][skip] $($target.Name)：不存在 $path"
        continue
    }
    $item = Get-Item -LiteralPath $path -Force
    if (($item.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) {
        throw "拒绝清理 ReparsePoint 目录链接：$path"
    }
    $measured = Get-ChildItem -LiteralPath $path -Recurse -Force -File -ErrorAction SilentlyContinue |
        Measure-Object -Property Length -Sum
    $bytes = if ($null -eq $measured.Sum) { [long]0 } else { [long]$measured.Sum }
    $fileCount = if ($null -eq $measured.Count) { 0 } else { [int]$measured.Count }
    if ($PSCmdlet.ShouldProcess($path, "递归删除旧数据（$($target.Name)）")) {
        Remove-Item -LiteralPath $path -Recurse -Force
        # Windows 上大目录删除后目录项可能短暂滞后可见，轮询等待后再判定失败。
        $deadline = (Get-Date).AddSeconds(5)
        while ((Test-Path -LiteralPath $path) -and (Get-Date) -lt $deadline) {
            Start-Sleep -Milliseconds 100
        }
        if (Test-Path -LiteralPath $path) {
            Remove-Item -LiteralPath $path -Recurse -Force -ErrorAction SilentlyContinue
            if (Test-Path -LiteralPath $path) {
                throw "清理失败，目录仍存在：$path"
            }
        }
        $totalBytes += $bytes
        $removedCount++
        Write-Host ("[clean] 已删除 {0}：{1} 个文件，{2:F1} MiB，路径={3}" -f
            $target.Name, $fileCount, ($bytes / 1MB), $path)
    }
}

if ($WhatIfPreference) {
    Write-Host "[clean] -WhatIf 预演完成；未删除任何数据。数据根目录：$dataRootFull"
} else {
    Write-Host ("[clean] 清理完成：删除 {0} 个目录，释放 {1:F1} MiB。数据根目录：{2}" -f
        $removedCount, ($totalBytes / 1MB), $dataRootFull)
}
exit 0
