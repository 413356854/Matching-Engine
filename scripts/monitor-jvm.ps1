# ============================================================================
# JVM CPU / jstack 诊断采样器
#
#   -Mode cpu    ：每 IntervalSeconds 采集一次系统 CPU 与 WAL/Account/Order/Gateway
#                  进程 CPU，写入 cpu.csv。
#   -Mode jstack ：每 IntervalSeconds 执行一次 jstack，默认按 WAL/Account/Order/Gateway
#                  轮转；-JstackAllServices 时每个采样点对 4 个服务全部执行。
#                  写入 jstack-<service>.log 与 jstack-samples.csv。
#
# 单体模式：传 -Services monolith，会按 exchange-monolith*.jar 命令行匹配单个单体 JVM，
# CPU/jstack 的 service 列记为 monolith。默认 -Services 仍保持原四个 bootstrap 服务。
#
# 结束条件：StopFile 出现，或 ParentPid 对应进程退出。
#
# 用法：
#   .\scripts\monitor-jvm.ps1 -Mode cpu -IntervalSeconds 2 -OutDir logs\jvm-diag
#   .\scripts\monitor-jvm.ps1 -Mode jstack -IntervalSeconds 2 -OutDir logs\jvm-diag
#   .\scripts\monitor-jvm.ps1 -Mode cpu -Services monolith -OutDir logs\jvm-diag
#
# 脚本本身不负责启动/停止集群，由压测脚本或人工启动。
# ============================================================================
param(
    [ValidateSet('cpu', 'jstack')]
    [string]$Mode = 'cpu',
    [int]$IntervalSeconds = 2,
    [string]$OutDir = 'logs\jvm-diag',
    [string]$StopFile = '',
    [int]$ParentPid = 0,
    [string[]]$Services = @('wal', 'account', 'order', 'gateway'),
    [switch]$JstackAllServices,
    [int]$JstackTimeoutSeconds = 5
)
$ErrorActionPreference = 'Stop'
$ws = Split-Path $PSScriptRoot -Parent
Set-Location $ws
. .\scripts\env.ps1

if ($IntervalSeconds -le 0) { throw 'IntervalSeconds must be > 0' }
if ($Mode -eq 'jstack' -and $JstackTimeoutSeconds -le 0) {
    throw 'JstackTimeoutSeconds must be > 0'
}

$diagDir = if ([IO.Path]::IsPathRooted($OutDir)) { $OutDir } else { Join-Path $ws $OutDir }
New-Item -ItemType Directory -Force -Path $diagDir | Out-Null
foreach ($readyName in 'cpu.ready', 'jstack.ready') {
    Remove-Item -LiteralPath (Join-Path $diagDir $readyName) -Force -ErrorAction SilentlyContinue
}
$logical = [Environment]::ProcessorCount
$startedAt = Get-Date -Format 'yyyy-MM-ddTHH:mm:ss.fffzzz'

function Test-ShouldStop {
    if ($StopFile -and (Test-Path -LiteralPath $StopFile)) { return $true }
    if ($ParentPid -gt 0 -and -not (Get-Process -Id $ParentPid -ErrorAction SilentlyContinue)) {
        return $true
    }
    return $false
}

function Get-JvmServiceProcess {
    param([string[]]$Names)
    $hitsByService = @{}
    $processes = Get-CimInstance Win32_Process -Filter "Name='java.exe'" -ErrorAction SilentlyContinue
    foreach ($proc in $processes) {
        $commandLine = $proc.CommandLine
        if (-not $commandLine) { continue }
        $service = $null
        if ($commandLine -match 'com\.exchange\.bootstrap\.Bootstrap\s+--service=(\w+)') {
            $service = $Matches[1]
        } elseif ($Names -contains 'monolith' -and
            $commandLine -match '(?:^|\s)-jar\s+.*exchange-monolith[^\s"]*\.jar') {
            $service = 'monolith'
        }
        if ($null -eq $service -or $Names -notcontains $service) { continue }
        if (-not $hitsByService.ContainsKey($service)) {
            $hitsByService[$service] = @()
        }
        $hitsByService[$service] += [pscustomobject]@{
            Service = $service
            ProcessId = [int]$proc.ProcessId
        }
    }
    $result = @()
    foreach ($name in $Names) {
        if (-not $hitsByService.ContainsKey($name)) { continue }
        $hits = @($hitsByService[$name])
        $result += $hits[0]
        if ($hits.Count -gt 1) {
            Write-Warning "多个 $name 进程（$($hits.ProcessId -join ', ')），仅采样 PID=$($hits[0].ProcessId)"
        }
    }
    return $result
}

$serviceProcesses = @(Get-JvmServiceProcess -Names $Services)
$missing = @($Services | Where-Object { $serviceProcesses.Service -notcontains $_ })
if ($missing.Count -gt 0) {
    throw ("未找到服务 JVM：{0}" -f ($missing -join ', '))
}

$serviceSummary = (($serviceProcesses | ForEach-Object { "$($_.Service):$($_.ProcessId)" }) -join ',')
$metaLines = @(
    "mode=$Mode",
    "started_at=$startedAt",
    "interval_seconds=$IntervalSeconds",
    "out_dir=$diagDir",
    "logical_processors=$logical",
    "parent_pid=$ParentPid",
    "stop_file=$StopFile",
    "services=$serviceSummary"
)
$metaLines | Set-Content -Path (Join-Path $diagDir "$Mode.meta.txt") -Encoding utf8

if ($Mode -eq 'cpu') {
    $csvPath = Join-Path $diagDir 'cpu.csv'
    $writer = [IO.StreamWriter]::new($csvPath, $false, [Text.UTF8Encoding]::new($false))
    $writer.AutoFlush = $true
    $counter = $null
    try {
        $writer.WriteLine('timestamp,elapsed_s,scope,service,pid,cpu_core_pct,cpu_total_pct,working_set_mb')
        $invariant = [Globalization.CultureInfo]::InvariantCulture
        function Format-Num {
            param([double]$Value, [string]$Format = '0.00')
            return $Value.ToString($Format, $invariant)
        }

        $previousCpuMs = @{}
        foreach ($entry in $serviceProcesses) {
            $process = Get-Process -Id $entry.ProcessId -ErrorAction Stop
            $previousCpuMs[$entry.Service] = [double]$process.TotalProcessorTime.TotalMilliseconds
        }

        $counter = New-Object System.Diagnostics.PerformanceCounter('Processor', '% Processor Time', '_Total')
        $null = $counter.NextValue()

        $stopwatch = [Diagnostics.Stopwatch]::StartNew()
        Set-Content -Path (Join-Path $diagDir 'cpu.ready') -Value 'ready' -Encoding utf8
        $previousElapsed = 0.0
        $nextTick = [double]$IntervalSeconds
        while (-not (Test-ShouldStop)) {
            while (-not (Test-ShouldStop) -and $stopwatch.Elapsed.TotalSeconds -lt $nextTick) {
                $waitMs = [int](($nextTick - $stopwatch.Elapsed.TotalSeconds) * 1000)
                if ($waitMs -gt 250) { $waitMs = 250 }
                if ($waitMs -gt 0) { Start-Sleep -Milliseconds $waitMs }
            }
            if (Test-ShouldStop) { break }

            $elapsed = $stopwatch.Elapsed.TotalSeconds
            $intervalMs = [Math]::Max(1.0, ($elapsed - $previousElapsed) * 1000.0)
            $timestamp = Get-Date -Format 'yyyy-MM-ddTHH:mm:ss.fffzzz'
            $systemCpu = [double]$counter.NextValue()
            $systemCorePct = $systemCpu * $logical
            $writer.WriteLine(('{0},{1},{2},{3},{4},{5},{6},{7}' -f
                $timestamp,
                (Format-Num $elapsed '0.000'),
                'system',
                'system',
                0,
                (Format-Num $systemCorePct),
                (Format-Num $systemCpu),
                ''))

            foreach ($entry in $serviceProcesses) {
                $process = Get-Process -Id $entry.ProcessId -ErrorAction SilentlyContinue
                if ($null -eq $process) { continue }
                $cpuMs = [double]$process.TotalProcessorTime.TotalMilliseconds
                if (-not $previousCpuMs.ContainsKey($entry.Service)) {
                    $previousCpuMs[$entry.Service] = $cpuMs
                    continue
                }
                $deltaMs = $cpuMs - $previousCpuMs[$entry.Service]
                $corePct = $deltaMs / $intervalMs * 100.0
                $totalPct = $corePct / $logical
                $writer.WriteLine(('{0},{1},{2},{3},{4},{5},{6},{7}' -f
                    $timestamp,
                    (Format-Num $elapsed '0.000'),
                    'service',
                    $entry.Service,
                    $entry.ProcessId,
                    (Format-Num $corePct),
                    (Format-Num $totalPct),
                    (Format-Num ($process.WorkingSet64 / 1MB) '0.0')))
                $previousCpuMs[$entry.Service] = $cpuMs
            }

            $previousElapsed = $elapsed
            $nextTick = $nextTick + $IntervalSeconds
            if ($nextTick -lt $stopwatch.Elapsed.TotalSeconds) {
                $nextTick = $stopwatch.Elapsed.TotalSeconds + $IntervalSeconds
            }
        }
    } finally {
        if ($null -ne $writer) { $writer.Dispose() }
        if ($null -ne $counter) { $counter.Dispose() }
    }
} else {
    $jstack = Join-Path $env:JAVA_HOME 'bin\jstack.exe'
    if (-not (Test-Path -LiteralPath $jstack)) {
        throw "找不到 jstack：$jstack"
    }
    $metaLines += "jstack=$jstack"
    $metaLines += "jstack_timeout_seconds=$JstackTimeoutSeconds"
    $metaLines += "jstack_all_services=$JstackAllServices"
    $metaLines | Set-Content -Path (Join-Path $diagDir "$Mode.meta.txt") -Encoding utf8

    $tmpDir = Join-Path $diagDir '.jstack-tmp'
    if (Test-Path -LiteralPath $tmpDir) {
        Remove-Item -LiteralPath $tmpDir -Recurse -Force
    }
    New-Item -ItemType Directory -Force -Path $tmpDir | Out-Null
    foreach ($entry in $serviceProcesses) {
        $serviceLog = Join-Path $diagDir ("jstack-{0}.log" -f $entry.Service)
        Remove-Item -LiteralPath $serviceLog -Force -ErrorAction SilentlyContinue
    }

    $samplesPath = Join-Path $diagDir 'jstack-samples.csv'
    $writer = [IO.StreamWriter]::new($samplesPath, $false, [Text.UTF8Encoding]::new($false))
    $writer.AutoFlush = $true
    try {
        $writer.WriteLine('sample,timestamp,elapsed_s,service,pid,status,exit_code,batch_duration_ms,output_bytes')
        $invariant = [Globalization.CultureInfo]::InvariantCulture
        function Format-Num {
            param([double]$Value, [string]$Format = '0.00')
            return $Value.ToString($Format, $invariant)
        }

        $stopwatch = [Diagnostics.Stopwatch]::StartNew()
        $nextTick = 0.0
        $sample = 0
        $serviceIndex = 0
        Set-Content -Path (Join-Path $diagDir 'jstack.ready') -Value 'ready' -Encoding utf8
        while (-not (Test-ShouldStop)) {
            while (-not (Test-ShouldStop) -and $stopwatch.Elapsed.TotalSeconds -lt $nextTick) {
                $waitMs = [int](($nextTick - $stopwatch.Elapsed.TotalSeconds) * 1000)
                if ($waitMs -gt 200) { $waitMs = 200 }
                if ($waitMs -gt 0) { Start-Sleep -Milliseconds $waitMs }
            }
            if (Test-ShouldStop) { break }

            $sample++
            $sampleStart = $stopwatch.Elapsed.TotalSeconds
            $timestamp = Get-Date -Format 'yyyy-MM-ddTHH:mm:ss.fffzzz'
            if ($JstackAllServices) {
                $targets = @($serviceProcesses)
            } else {
                $targets = @($serviceProcesses[$serviceIndex % $serviceProcesses.Count])
                $serviceIndex++
            }
            $runs = @()
            foreach ($entry in $targets) {
                $stdout = Join-Path $tmpDir ("{0}-{1}.out" -f $sample, $entry.Service)
                $stderr = Join-Path $tmpDir ("{0}-{1}.err" -f $sample, $entry.Service)
                try {
                    $process = Start-Process -FilePath $jstack -ArgumentList @([string]$entry.ProcessId) `
                        -WorkingDirectory $ws -RedirectStandardOutput $stdout -RedirectStandardError $stderr `
                        -PassThru -WindowStyle Hidden
                    $runs += [pscustomobject]@{
                        Service = $entry.Service
                        ProcessId = $entry.ProcessId
                        Process = $process
                        Stdout = $stdout
                        Stderr = $stderr
                        Status = 'running'
                        ExitCode = $null
                    }
                } catch {
                    $runs += [pscustomobject]@{
                        Service = $entry.Service
                        ProcessId = $entry.ProcessId
                        Process = $null
                        Stdout = $stdout
                        Stderr = $stderr
                        Status = 'start_failed'
                        ExitCode = $null
                    }
                }
            }

            $deadline = [DateTime]::UtcNow.AddSeconds($JstackTimeoutSeconds)
            foreach ($run in $runs) {
                if ($null -eq $run.Process) { continue }
                if (-not $run.Process.HasExited) {
                    $remainingMs = [int]($deadline - [DateTime]::UtcNow).TotalMilliseconds
                    if ($remainingMs -gt 0) {
                        [void]$run.Process.WaitForExit($remainingMs)
                    }
                }
                if ($run.Process.HasExited) {
                    $run.Status = 'ok'
                    $run.ExitCode = $run.Process.ExitCode
                } else {
                    try { $run.Process.Kill() } catch { }
                    try { [void]$run.Process.WaitForExit(500) } catch { }
                    $run.Status = 'timeout'
                }
            }
            $batchDurationMs = ($stopwatch.Elapsed.TotalSeconds - $sampleStart) * 1000.0

            foreach ($run in $runs) {
                $serviceLog = Join-Path $diagDir ("jstack-{0}.log" -f $run.Service)
                $outputBytes = 0
                if (Test-Path -LiteralPath $run.Stdout) {
                    $outputBytes = (Get-Item -LiteralPath $run.Stdout).Length
                }
                $exitText = if ($null -eq $run.ExitCode) { '' } else { [string]$run.ExitCode }
                $header = '# JSTACK sample={0} time={1} elapsed_s={2} service={3} pid={4} status={5} exit={6} batch_duration_ms={7}' -f
                    $sample, $timestamp, (Format-Num $sampleStart '0.000'), $run.Service,
                    $run.ProcessId, $run.Status, $exitText, (Format-Num $batchDurationMs '0.0')
                Add-Content -Path $serviceLog -Value $header -Encoding utf8
                if (Test-Path -LiteralPath $run.Stdout) {
                    $text = Get-Content -LiteralPath $run.Stdout -Raw -ErrorAction SilentlyContinue
                    if ($text) { Add-Content -Path $serviceLog -Value $text -Encoding utf8 -NoNewline }
                }
                if (Test-Path -LiteralPath $run.Stderr) {
                    $errText = Get-Content -LiteralPath $run.Stderr -Raw -ErrorAction SilentlyContinue
                    if ($errText -and $errText.Trim().Length -gt 0) {
                        Add-Content -Path $serviceLog -Value ("# STDERR`n" + $errText) -Encoding utf8
                    }
                }
                $writer.WriteLine(('{0},{1},{2},{3},{4},{5},{6},{7},{8}' -f
                    $sample, $timestamp, (Format-Num $sampleStart '0.000'), $run.Service,
                    $run.ProcessId, $run.Status, $exitText,
                    (Format-Num $batchDurationMs '0.0'), $outputBytes))
            }

            foreach ($run in $runs) {
                foreach ($path in @($run.Stdout, $run.Stderr)) {
                    if (Test-Path -LiteralPath $path) {
                        Remove-Item -LiteralPath $path -Force -ErrorAction SilentlyContinue
                    }
                }
            }

            $nextTick = $nextTick + $IntervalSeconds
            while ($nextTick -lt $stopwatch.Elapsed.TotalSeconds) {
                $nextTick += $IntervalSeconds
            }
        }
    } finally {
        if ($null -ne $writer) { $writer.Dispose() }
        if (Test-Path -LiteralPath $tmpDir) {
            Remove-Item -LiteralPath $tmpDir -Recurse -Force -ErrorAction SilentlyContinue
        }
    }
}
