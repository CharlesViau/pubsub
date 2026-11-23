[CmdletBinding(PositionalBinding = $false)]
param(
    [ValidateNotNullOrEmpty()]
    [string] $OutputDirectory = 'target/benchmarks',

    [string] $BenchmarkExecutable,

    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]] $BenchmarkArguments = @()
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$invariantCulture = [Globalization.CultureInfo]::InvariantCulture
$repositoryRoot = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '../..'))

function Read-SharedText {
    param([string] $Path)

    $stream = [IO.File]::Open($Path, [IO.FileMode]::Open, [IO.FileAccess]::Read, [IO.FileShare]::ReadWrite)
    $reader = [IO.StreamReader]::new($stream)
    try { return $reader.ReadToEnd() }
    finally { $reader.Dispose() }
}

function Write-ResourceSample {
    param($Process, $Clock, $Writer, [double] $PreviousCpuSeconds, [string] $Scope)

    try {
        $Process.Refresh()
        $cpuSeconds = $Process.TotalProcessorTime.TotalSeconds
        $userCpuSeconds = $Process.UserProcessorTime.TotalSeconds
        $kernelCpuSeconds = $Process.PrivilegedProcessorTime.TotalSeconds
        $workingSet = $Process.WorkingSet64
        $privateMemory = $Process.PrivateMemorySize64
    }
    catch {
        if ($Process.HasExited) { return $null }
        throw
    }

    $fields = @(
        $Scope
        $Process.Id
        $Clock.Elapsed.TotalSeconds.ToString('F6', $invariantCulture)
        ($cpuSeconds - $PreviousCpuSeconds).ToString('F6', $invariantCulture)
        $cpuSeconds.ToString('F6', $invariantCulture)
        $workingSet
        $privateMemory
        $userCpuSeconds.ToString('F6', $invariantCulture)
        $kernelCpuSeconds.ToString('F6', $invariantCulture)
    )
    $Writer.WriteLine(($fields -join ','))
    $Writer.Flush()
    return $cpuSeconds
}

function Invoke-CapturedProcess {
    param(
        [string] $Executable,
        [string[]] $ProcessArguments,
        [string] $StandardOutputPath,
        [string] $StandardErrorPath,
        [string] $SamplesPath
    )

    $process = [Diagnostics.Process]::new()
    $process.StartInfo.FileName = $Executable
    $process.StartInfo.WorkingDirectory = $repositoryRoot
    $process.StartInfo.UseShellExecute = $false
    $process.StartInfo.CreateNoWindow = $true
    $process.StartInfo.RedirectStandardOutput = $true
    $process.StartInfo.RedirectStandardError = $true
    foreach ($argument in $ProcessArguments) {
        $process.StartInfo.ArgumentList.Add($argument)
    }

    $outputStream = $null
    $errorStream = $null
    $sampleWriter = $null
    $outputCopy = $null
    $errorCopy = $null
    $serverProcess = $null
    $started = $false
    try {
        $outputStream = [IO.File]::Open($StandardOutputPath, [IO.FileMode]::CreateNew)
        $errorStream = [IO.FileStream]::new($StandardErrorPath, [IO.FileMode]::CreateNew, [IO.FileAccess]::Write, [IO.FileShare]::ReadWrite, 1)
        if ($SamplesPath) {
            $sampleStream = [IO.File]::Open($SamplesPath, [IO.FileMode]::CreateNew)
            $sampleWriter = [IO.StreamWriter]::new($sampleStream, [Text.UTF8Encoding]::new($false))
            $sampleWriter.WriteLine('scope,pid,elapsed_s,cpu_seconds_delta,cpu_seconds_total,working_set_bytes,private_memory_bytes,user_cpu_seconds_total,kernel_cpu_seconds_total')
        }

        $clock = [Diagnostics.Stopwatch]::StartNew()
        $started = $process.Start()
        if (-not $started) { throw "Could not start $Executable" }
        $outputCopy = $process.StandardOutput.BaseStream.CopyToAsync($outputStream)
        $errorCopy = $process.StandardError.BaseStream.CopyToAsync($errorStream)
        $previousCpuSeconds = 0.0
        $previousServerCpuSeconds = 0.0
        $isolatedServer = $ProcessArguments -contains '--isolated-server'
        $scope = if ($isolatedServer) { 'clients' } else { 'whole_harness' }
        while (-not $process.HasExited) {
            if ($sampleWriter) {
                $cpuSeconds = Write-ResourceSample $process $clock $sampleWriter $previousCpuSeconds $scope
                if ($null -ne $cpuSeconds) { $previousCpuSeconds = $cpuSeconds }
                if ($isolatedServer -and $null -eq $serverProcess) {
                    $stderr = Read-SharedText $StandardErrorPath
                    if ($stderr -match '(?m)^server_pid=(\d+)\r?$') {
                        try { $serverProcess = [Diagnostics.Process]::GetProcessById([int] $Matches[1]) }
                        catch [ArgumentException] { }
                    }
                }
                if ($null -ne $serverProcess -and -not $serverProcess.HasExited) {
                    $serverCpu = Write-ResourceSample $serverProcess $clock $sampleWriter $previousServerCpuSeconds 'server'
                    if ($null -ne $serverCpu) { $previousServerCpuSeconds = $serverCpu }
                }
            }
            [void] $process.WaitForExit(1000)
        }

        $process.WaitForExit()
        $clock.Stop()
        [void] $outputCopy.GetAwaiter().GetResult()
        [void] $errorCopy.GetAwaiter().GetResult()
        return [pscustomobject] @{
            ExitCode = $process.ExitCode
            ProcessId = $process.Id
            ElapsedSeconds = $clock.Elapsed.TotalSeconds
            CpuSeconds = $process.TotalProcessorTime.TotalSeconds
        }
    }
    finally {
        if ($started) {
            try {
                if (-not $process.HasExited) { $process.Kill($true) }
            }
            catch {
                if (-not $process.HasExited) { throw }
            }
            finally { $process.WaitForExit() }
        }
        foreach ($copy in @($outputCopy, $errorCopy)) {
            if ($null -ne $copy) {
                try { [void] $copy.GetAwaiter().GetResult() } catch { }
            }
        }
        if ($sampleWriter) { $sampleWriter.Dispose() }
        if ($outputStream) { $outputStream.Dispose() }
        if ($errorStream) { $errorStream.Dispose() }
        if ($serverProcess) { $serverProcess.Dispose() }
        $process.Dispose()
    }
}

function Get-BenchmarkExecutable {
    param([string] $BuildOutputPath)

    $artifacts = @(Get-Content -LiteralPath $BuildOutputPath | ForEach-Object {
        $message = $_ | ConvertFrom-Json
        if ($message.reason -eq 'compiler-artifact' -and
            $message.target.name -eq 'quic_load' -and
            $message.target.kind -contains 'bench' -and
            $message.executable) {
            $message.executable
        }
    } | Select-Object -Unique)
    if ($artifacts.Count -ne 1 -or -not (Test-Path -LiteralPath $artifacts[0] -PathType Leaf)) {
        throw "Expected one quic_load executable in $BuildOutputPath; found $($artifacts.Count)"
    }
    return $artifacts[0]
}

$exitCode = 1
try {
    if ($PSVersionTable.PSEdition -ne 'Core' -or $PSVersionTable.PSVersion.Major -lt 7) {
        throw 'Run this script with PowerShell 7 or later.'
    }
    if (-not [IO.Path]::IsPathRooted($OutputDirectory)) {
        $OutputDirectory = Join-Path $repositoryRoot $OutputDirectory
    }
    $OutputDirectory = [IO.Path]::GetFullPath($OutputDirectory)
    [void] [IO.Directory]::CreateDirectory($OutputDirectory)
    $runName = [DateTime]::UtcNow.ToString('yyyyMMddTHHmmssfffZ', $invariantCulture) + '-' + [Guid]::NewGuid().ToString('N')
    $prefix = Join-Path $OutputDirectory $runName
    $buildOutput = "$prefix.build.jsonl"
    $buildError = "$prefix.build.stderr.log"
    $terminalReport = $BenchmarkArguments -contains '--terminal'
    $reportPath = if ($terminalReport) { "$prefix.report.txt" } else { "$prefix.report.csv" }
    $samplesPath = "$prefix.process.csv"
    $errorPath = "$prefix.stderr.log"
    $metadataPath = "$prefix.metadata.json"

    if ($BenchmarkExecutable) {
        $executable = (Resolve-Path -LiteralPath $BenchmarkExecutable).Path
    }
    else {
        $cargo = (Get-Command cargo -CommandType Application).Source
        $buildArguments = @('bench', '-p', 'pubsub', '--bench', 'quic_load', '--no-run', '--locked', '--offline', '--message-format=json')
        $build = Invoke-CapturedProcess $cargo $buildArguments $buildOutput $buildError
        if ($build.ExitCode -ne 0) {
            $exitCode = $build.ExitCode
            throw "Benchmark build failed with exit code $exitCode. See $buildError"
        }
        $executable = Get-BenchmarkExecutable $buildOutput
    }
    $startedAt = [DateTime]::UtcNow
    $benchmark = Invoke-CapturedProcess $executable $BenchmarkArguments $reportPath $errorPath $samplesPath
    $exitCode = $benchmark.ExitCode
    $metadata = [ordered] @{
        scope = if ($BenchmarkArguments -contains '--isolated-server') { 'separate_client_and_server_samples_including_all_phases' } else { 'whole_harness_including_setup_warmup_measurement_drain_and_cleanup' }
        started_at_utc = $startedAt.ToString('O', $invariantCulture)
        executable = $executable
        executable_sha256 = (Get-FileHash -LiteralPath $executable -Algorithm SHA256).Hash
        arguments = $BenchmarkArguments
        process_id = $benchmark.ProcessId
        exit_code = $benchmark.ExitCode
        elapsed_seconds = $benchmark.ElapsedSeconds
        cpu_seconds_total = $benchmark.CpuSeconds
        cpu_seconds_scope = if ($BenchmarkArguments -contains '--isolated-server') { 'client_process_only' } else { 'whole_harness' }
        logical_processors = [Environment]::ProcessorCount
        processor = $env:PROCESSOR_IDENTIFIER
        architecture = $env:PROCESSOR_ARCHITECTURE
        process_csv = $samplesPath
        stderr_log = $errorPath
    }
    $reportField = if ($terminalReport) { 'report_text' } else { 'report_csv' }
    $metadata[$reportField] = $reportPath
    $metadataStream = [IO.File]::Open($metadataPath, [IO.FileMode]::CreateNew)
    $metadataWriter = [IO.StreamWriter]::new($metadataStream, [Text.UTF8Encoding]::new($false))
    try { $metadataWriter.Write(($metadata | ConvertTo-Json -Depth 4)) }
    finally { $metadataWriter.Dispose() }

    Write-Output "Report: $reportPath"
    Write-Output "Process samples: $samplesPath"
    Write-Output "Benchmark stderr: $errorPath"
    Write-Output "Metadata: $metadataPath"
}
catch {
    if ($exitCode -eq 0) { $exitCode = 1 }
    [Console]::Error.WriteLine($_.Exception.Message)
}
exit $exitCode
